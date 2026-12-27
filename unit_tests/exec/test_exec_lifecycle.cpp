/*
 * Copyright 2016 CUBRID Corporation
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 */

/*
 * test_exec_lifecycle.cpp - the execution context and the life cycle of row sources (CBRD-28930)
 *
 * Lifecycle: qexec_ctx_init () allocates once and links the states as the plan's tree; a re-execution after
 * qexec_ctx_reuse_reset () allocates nothing; a source opened again needs no close between its passes; close_pass
 * closes the open children and keeps what a pass allocated, and release frees it; a swapped next_fn is called from
 * then on until the reset; an error, an early end or a failed open still closes every open node and releases every node
 * on the release list once, children first.
 * SharedPlan: threads that execute one plan, each in its own context, never write the plan.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"

#include <sys/mman.h>
#include <sys/resource.h>

#include <atomic>
#include <cstring>
#include <thread>
#include <vector>

#include "dbtype.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "qexec_ctx.h"
#include "xasl_plan_blob.h"

using namespace exec_test;

namespace
{
  plan_node values (uint32_t rows, uint32_t first_value = 0, mock_values_spec spec = {})
  {
    spec.rows = rows;
    spec.first_value = first_value;
    return node (RS_MOCK_VALUES, {}, spec_bytes (spec), mock_out ());
  }

  // its children return batches of the same cap
  plan_node capture (std::vector<plan_node> children, uint16_t cap = 1)
  {
    for (plan_node &child : children)
      {
	child.out.cap = cap;
      }
    return node (RS_MOCK_CAPTURE, std::move (children), {}, mock_out (cap));
  }

  // node ids: 0 capture (1 values 3 rows from 10, 2 capture (3 values 2 rows from 20, 4 values 1 row from 30))
  plan_node sample_tree (mock_values_spec spec = {})
  {
    return capture ({ values (3, 10, spec), capture ({ values (2, 20, spec), values (1, 30, spec) }) });
  }

  struct run_result
  {
    RS_STATUS end = RS_MORE;
    uint32_t rows = 0;
    int64_t sum = 0;
  };

  // opens the root and pulls batches of up to batch rows until it has max_rows rows or the pass ends; RS_MORE
  // means it stopped there
  run_result run (QUERY_EXEC_CTX *ctx, uint32_t max_rows = UINT32_MAX, uint32_t batch = 1)
  {
    run_result result;
    if (qexec_rs_open (nullptr, ctx, ctx->root) != NO_ERROR)
      {
	result.end = RS_ERROR;
	return result;
      }
    while (result.rows < max_rows)
      {
	result.end = qexec_rs_next (nullptr, ctx, ctx->root, batch);
	if (result.end == RS_ERROR)
	  {
	    break;
	  }
	for (uint32_t row = 0; row < ctx->root->out->cnt; row++)
	  {
	    result.sum += mock_row_value (ctx->root->out, row);
	  }
	result.rows += ctx->root->out->cnt;
	if (result.end == RS_EOF)
	  {
	    break;
	  }
      }
    return result;
  }

  ROW_SOURCE_STATE *state_of (QUERY_EXEC_CTX *ctx, plan_blob &plan, uint32_t node_id)
  {
    return static_cast<ROW_SOURCE_STATE *> (qexec_ctx_slot (ctx, plan.node (node_id)->state_slot));
  }

  // as a hash join: it reads its first child to the end in its first pass and keeps the sum, and opens its second child
  // for every pass. It leaves the first child open, and its open stops where one of the two fails
  struct build_state
  {
    ROW_SOURCE_STATE base;
    bool built;
    int64_t sum;
  };

  int build_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    build_state *s = reinterpret_cast<build_state *> (state);
    ROW_SOURCE_STATE *input = state->first_child;

    mock_log_event ('o', state);
    EXPECT_EQ ((state->state_flags & RS_STATE_OPEN) != 0, s->built) << "open sees whether it is the first pass";
    if (!s->built)
      {
	const int error = qexec_rs_open (thread_p, ctx, input);
	if (error != NO_ERROR)
	  {
	    return error;
	  }
	RS_STATUS status;
	do
	  {
	    status = qexec_rs_next (thread_p, ctx, input, 1);
	    if (status == RS_ERROR)
	      {
		return er_errid ();
	      }
	    s->sum += mock_row_value (input->out, 0);
	  }
	while (status == RS_MORE);
	s->built = true;
      }
    return qexec_rs_open (thread_p, ctx, input->next_sibling);
  }

  RS_STATUS build_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    ROW_SOURCE_STATE *child = state->first_child->next_sibling;
    const RS_STATUS status = qexec_rs_next (thread_p, ctx, child, max_rows);

    if (status != RS_ERROR)
      {
	mock_copy_batch (state->out, child->out);
      }
    return status;
  }

  int build_close_pass (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    mock_log_event ('c', state);
    return NO_ERROR;
  }

  const ROW_SOURCE_VTABLE build_vtable = { build_open, build_next, build_close_pass, qexec_rs_release_nothing, &qexec_No_trace };

  class Lifecycle : public ::testing::Test
  {
    protected:
      void TearDown () override
      {
	register_mocks ();
      }
      void SetUp () override
      {
	mock_log_clear ();
	er_clear ();
      }
  };
}

TEST_F (Lifecycle, InitAllocatesOnceAndLinksTheStates)
{
  plan_blob plan = build_plan (sample_tree ());
  QUERY_EXEC_CTX *ctx = nullptr;

  const uint64_t heap_before = heap_alloc_count;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  EXPECT_EQ (heap_alloc_count - heap_before, 1u);

  EXPECT_EQ ((uintptr_t) ctx->segs[0] % plan.seg (0)->align, 0u);
  ASSERT_EQ (ctx->root, state_of (ctx, plan, 0));
  for (uint32_t id = 0; id < plan.head ()->node_cnt; id++)
    {
      ROW_SOURCE_STATE *state = state_of (ctx, plan, id);
      const ROW_SOURCE *node = plan.node (id);
      uint32_t state_size, spec_size;
      ASSERT_TRUE (xasl_plan_rs_size (node->type, &state_size, &spec_size));
      ASSERT_GE ((char *) state, ctx->segs[0]);
      ASSERT_LE ((char *) state + state_size, ctx->segs[0] + plan.seg (0)->byte_size);
      EXPECT_EQ (state->plan, node);
      EXPECT_EQ (state->vtbl, qexec_rs_vtable (node->type));
      EXPECT_EQ ((void *) state->next_fn, (void *) state->vtbl->default_next);
      EXPECT_EQ (state->state_flags, 0u);
    }
  ROW_SOURCE_STATE *s[5];
  for (uint32_t id = 0; id < 5; id++)
    {
      s[id] = state_of (ctx, plan, id);
    }
  EXPECT_EQ (s[0]->parent, nullptr);
  EXPECT_EQ (s[0]->first_child, s[1]);
  EXPECT_EQ (s[0]->next_sibling, nullptr);
  EXPECT_EQ (s[1]->parent, s[0]);
  EXPECT_EQ (s[1]->next_sibling, s[2]);
  EXPECT_EQ (s[1]->first_child, nullptr);
  EXPECT_EQ (s[2]->first_child, s[3]);
  EXPECT_EQ (s[2]->next_sibling, nullptr);
  EXPECT_EQ (s[3]->parent, s[2]);
  EXPECT_EQ (s[3]->next_sibling, s[4]);
  EXPECT_EQ (s[4]->next_sibling, nullptr);

  // the values nodes have a release, the capture nodes have none
  ASSERT_EQ (ctx->close_cnt, 3u);
  EXPECT_EQ (ctx->close_nodes[0], s[1]);
  EXPECT_EQ (ctx->close_nodes[1], s[3]);
  EXPECT_EQ (ctx->close_nodes[2], s[4]);

  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ReexecutionAllocatesNothing)
{
  plan_blob plan = build_plan (sample_tree ());
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  char *const segment = ctx->segs[0];

  ASSERT_EQ (run (ctx).sum, 10 + 11 + 12 + 20 + 21 + 30);
  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);

  exec_test_reset_counts ();
  const uint64_t heap_before = heap_alloc_count;
  for (int i = 0; i < 100; i++)
    {
      qexec_ctx_reuse_reset (nullptr, 0, ctx);
      const run_result result = run (ctx);
      ASSERT_EQ (result.end, RS_EOF);
      ASSERT_EQ (result.rows, 6u);
      ASSERT_EQ (result.sum, 10 + 11 + 12 + 20 + 21 + 30);
      ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
    }
  EXPECT_EQ (heap_alloc_count - heap_before, 0u);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 0u);
  EXPECT_EQ (ctx->segs[0], segment);

  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, OutputRowsetsAreLaidOutOnceAndKept)
{
  plan_blob plan = build_plan (capture ({ values (3, 10), values (2, 20) }, ROWSET_DEFAULT_CAP));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  ASSERT_EQ (plan.head ()->seg_cnt, 2u);

  ROWSET *outs[3];
  for (uint32_t id = 0; id < 3; id++)
    {
      const ROWSET_DESC *desc = plan.out_desc (id);
      outs[id] = state_of (ctx, plan, id)->out;
      ASSERT_EQ ((char *) outs[id], ctx->segs[1] + desc->byte_offset);
      EXPECT_EQ ((uintptr_t) outs[id] % ROWSET_ARRAY_ALIGN, 0u);
      EXPECT_EQ (outs[id]->cap, desc->cap);
      EXPECT_EQ (outs[id]->cols[0]->type_id, DB_TYPE_BIGINT);
      EXPECT_LE ((char *) outs[id] + rowset_layout (desc, nullptr), ctx->segs[1] + plan.seg (1)->byte_size);
    }
  EXPECT_EQ (outs[0]->cap, ROWSET_DEFAULT_CAP);
  // only a rowset that can hold values is reset at the end of an execution
  EXPECT_EQ (ctx->clear_rowset_cnt, 0u);

  const run_result first = run (ctx, UINT32_MAX, ROWSET_DEFAULT_CAP);
  void *data = outs[0]->cols[0]->data;
  qexec_ctx_reuse_reset (nullptr, 0, ctx);
  const run_result second = run (ctx, UINT32_MAX, ROWSET_DEFAULT_CAP);
  EXPECT_EQ (first.rows, 5u);
  EXPECT_EQ (second.rows, first.rows);
  EXPECT_EQ (second.sum, first.sum);
  EXPECT_EQ (outs[0]->cols[0]->data, data);
  EXPECT_EQ (state_of (ctx, plan, 0)->out, outs[0]);
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ReleaseResetsTheRowsetsThatHoldValues)
{
  plan_node root = capture ({ values (1) });
  root.out = out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR }, 4);
  plan_blob plan = build_plan (root);
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  ASSERT_EQ (ctx->clear_rowset_cnt, 1u);
  ASSERT_EQ (ctx->clear_rowsets[0], ctx->root->out);

  // a value of the last batch in an overflow chunk (the rowset has no slab)
  const uint64_t frees_before = heap_free_count;
  ASSERT_NE (rowset_arena_alloc (&ctx->root->out->arena, 100), nullptr);
  ASSERT_NE (ctx->root->out->arena.overflow, nullptr);
  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->root->out->arena.overflow, nullptr);
  EXPECT_EQ (heap_free_count - frees_before, 1u);

  // a re-execution releases the one before it the same way
  ASSERT_NE (rowset_arena_alloc (&ctx->root->out->arena, 100), nullptr);
  ctx->released = false;
  qexec_ctx_reuse_reset (nullptr, 0, ctx);
  EXPECT_EQ (ctx->root->out->arena.overflow, nullptr);
  EXPECT_EQ (heap_free_count - frees_before, 2u);
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, BatchesFillTheRowsetUpToMaxRows)
{
  plan_blob plan = build_plan (capture ({ values (600, 1) }, ROWSET_DEFAULT_CAP));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  ROWSET *out = ctx->root->out;

  ASSERT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), NO_ERROR);
  std::vector<uint32_t> batches;
  int64_t expect = 1;
  RS_STATUS status;
  do
    {
      status = qexec_rs_next (nullptr, ctx, ctx->root, ROWSET_DEFAULT_CAP);
      ASSERT_NE (status, RS_ERROR);
      batches.push_back (out->cnt);
      EXPECT_TRUE (rowset_all_active (out));
      for (uint32_t row = 0; row < out->cnt; row++, expect++)
	{
	  ASSERT_FALSE (rowset_is_null (out->cols[0], row));
	  ASSERT_EQ (mock_row_value (out, row), expect);
	}
    }
  while (status == RS_MORE);
  // the end comes with the last rows: 600 rows are three calls
  EXPECT_EQ (batches, (std::vector<uint32_t> { 256, 256, 88 }));
  EXPECT_EQ (mock_trace ("n"), "n1 n1 n1");

  // a parent that asks for fewer rows than the rowset holds gets no more
  qexec_ctx_reuse_reset (nullptr, 0, ctx);
  EXPECT_EQ (run (ctx, 10, 7).rows, 14u);
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ClosePassKeepsTheBufferAndReleaseFreesIt)
{
  mock_values_spec spec = {};
  spec.use_buffer = 1;
  plan_blob plan = build_plan (capture ({ values (2, 0, spec) }));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  ROW_SOURCE_STATE *inner = state_of (ctx, plan, 1);

  // the inner side of a nested loop: opened and read once per outer row, closed after the last
  for (int pass = 0; pass < 3; pass++)
    {
      ASSERT_EQ (qexec_rs_open (nullptr, ctx, inner), NO_ERROR);
      EXPECT_TRUE (inner->state_flags & RS_STATE_OPEN);
      EXPECT_EQ (qexec_rs_next (nullptr, ctx, inner, 1), RS_MORE) << "pass " << pass;
      EXPECT_EQ (inner->out->cnt, 1u);
      EXPECT_EQ (qexec_rs_next (nullptr, ctx, inner, 1), RS_EOF);
      EXPECT_EQ (inner->out->cnt, 1u);
    }
  ASSERT_EQ (qexec_rs_close_pass (nullptr, ctx, inner), NO_ERROR);
  EXPECT_FALSE (inner->state_flags & RS_STATE_OPEN);
  EXPECT_EQ (mock_buffer_allocs, 1u);
  EXPECT_EQ (mock_buffer_frees, 0u);
  EXPECT_NE (reinterpret_cast<mock_values_state *> (inner)->buffer, nullptr);

  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (mock_buffer_frees, 1u);
  EXPECT_EQ (mock_trace ("ocx"), "o1 o1 o1 c1 x1");

  // the context is released already: destroying it releases nothing again
  qexec_ctx_destroy (nullptr, ctx);
  EXPECT_EQ (mock_trace ("x"), "x1");
}

TEST_F (Lifecycle, NextFnSwapsOnceAndResetRestoresIt)
{
  mock_values_spec spec = {};
  spec.swap_after = 1;
  plan_blob plan = build_plan (values (3, 0, spec));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  ASSERT_EQ (run (ctx).rows, 3u);
  EXPECT_EQ (mock_trace ("nf"), "n0 f0 f0");
  EXPECT_EQ ((void *) ctx->root->next_fn, (void *) mock_values_next_fast);

  qexec_ctx_reuse_reset (nullptr, 0, ctx);
  EXPECT_EQ ((void *) ctx->root->next_fn, (void *) mock_values_next);
  mock_log_clear ();
  ASSERT_EQ (run (ctx).rows, 3u);
  EXPECT_EQ (mock_trace ("nf"), "n0 f0 f0");

  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ErrorReleasesEveryNodeOnce)
{
  mock_values_spec fails = {};
  fails.fail_at_row = 2;
  plan_blob plan = build_plan (capture ({ values (3, 10), capture ({ values (2, 20, fails), values (1, 30) }) }));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  const run_result result = run (ctx);
  EXPECT_EQ (result.end, RS_ERROR);
  EXPECT_EQ (result.rows, 4u);
  EXPECT_EQ (er_errid (), ER_GENERIC_ERROR);

  // node 3 failed while open and node 1 ended its pass before; then children first, also node 4, which was never opened
  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (mock_trace ("ocx"), "o0 o1 c1 o2 o3 c0 c2 c3 x4 x3 x1");
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, TheReleaseForgetsTheBindValues)
{
  plan_blob plan = build_plan (values (1));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  EXPECT_EQ (ctx->dbvals, nullptr);

  for (int execution = 0; execution < 2; execution++)
    {
      DB_VALUE value;
      db_make_int (&value, execution);
      ctx->dbvals = &value;
      ctx->dbval_cnt = 1;
      EXPECT_EQ (run (ctx).end, RS_EOF);
      ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
      EXPECT_EQ (ctx->dbvals, nullptr);
      EXPECT_EQ (ctx->dbval_cnt, 0u);
      qexec_ctx_reuse_reset (nullptr, 0, ctx);
      EXPECT_EQ (ctx->dbvals, nullptr);
    }
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ASourceWithNothingMoreGivesAnEmptyBatch)
{
  plan_blob plan = build_plan (values (3));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  ASSERT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), NO_ERROR);
  ASSERT_EQ (qexec_rs_next (nullptr, ctx, ctx->root, 1), RS_MORE);
  ASSERT_EQ (ctx->root->out->cnt, 1u);
  ctx->root->next_fn = qexec_rs_next_eof;
  EXPECT_EQ (qexec_rs_next (nullptr, ctx, ctx->root, 1), RS_EOF);
  EXPECT_EQ (ctx->root->out->cnt, 0u) << "the rows of the batch before are not given again";
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, AnErrorAfterRowsOfABatchGivesNone)
{
  mock_values_spec fails = {};
  fails.fail_at_row = 3;
  plan_blob plan = build_plan (capture ({ values (4, 10, fails) }, 4));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  const run_result result = run (ctx, UINT32_MAX, 4);
  EXPECT_EQ (state_of (ctx, plan, 1)->out->cnt, 2u) << "the rows before the error lie in the batch";
  EXPECT_EQ (result.end, RS_ERROR);
  EXPECT_EQ (result.rows, 0u);
  qexec_ctx_destroy (nullptr, ctx);
}

#if !defined (NDEBUG)
// a parent that asks again after the end, and one that asks a closed source, stop in the driver
TEST_F (Lifecycle, ADebugBuildStopsAWrongCall)
{
  plan_blob plan = build_plan (values (1));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  const auto ask = [ctx]
  {
    const rlimit no_core = { 0, 0 };
    (void) setrlimit (RLIMIT_CORE, &no_core);
    (void) qexec_rs_next (nullptr, ctx, ctx->root, 1);
  };

  EXPECT_DEATH (ask (), "state_flags & 0x1");
  ASSERT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), NO_ERROR);
  ASSERT_EQ (qexec_rs_next (nullptr, ctx, ctx->root, 1), RS_EOF);
  EXPECT_DEATH (ask (), "state_flags & 0x2");
  ASSERT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), NO_ERROR);
  EXPECT_EQ (qexec_rs_next (nullptr, ctx, ctx->root, 1), RS_EOF);
  qexec_ctx_destroy (nullptr, ctx);
}
#endif

TEST_F (Lifecycle, EarlyEndReleasesEveryNodeOnce)
{
  plan_blob plan = build_plan (sample_tree ());
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  // a LIMIT above the root stops after 2 rows and leaves node 1 open
  EXPECT_EQ (run (ctx, 2).end, RS_MORE);
  qexec_ctx_destroy (nullptr, ctx);
  EXPECT_EQ (mock_trace ("ocx"), "o0 o1 c0 c1 x4 x3 x1");
}

TEST_F (Lifecycle, FailedOpenIsClosedWithWhatItOpened)
{
  mock_values_spec fails = {};
  fails.fail_open = 1;
  plan_blob plan = build_plan (capture ({ capture ({ values (1, 0, fails) }) }));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  EXPECT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), ER_GENERIC_ERROR);
  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (mock_trace ("ocx"), "o0 o1 o2 c0 c1 c2 x2");
  for (uint32_t id = 0; id < 3; id++)
    {
      EXPECT_FALSE (state_of (ctx, plan, id)->state_flags & RS_STATE_OPEN) << id;
    }
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ASecondOpenKeepsWhatTheFirstBuilt)
{
  exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &build_vtable);
  exec_test_set_rs_size (RS_MOCK_CAPTURE, sizeof (build_state), 0);
  plan_blob plan = build_plan (capture ({ values (3, 10), values (2, 20) }));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  for (int pass = 0; pass < 3; pass++)
    {
      EXPECT_EQ (run (ctx).sum, 20 + 21) << "pass " << pass;
      EXPECT_EQ (reinterpret_cast<build_state *> (ctx->root)->sum, 10 + 11 + 12);
      // the driver leaves the children of a source opened again as they are
      EXPECT_TRUE (state_of (ctx, plan, 1)->state_flags & RS_STATE_OPEN);
    }
  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (mock_trace ("ocx"), "o0 o1 o2 o0 o2 o0 o2 c0 c1 c2 x2 x1");
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, AFailedOpenOfTheSecondChildIsClosedInAnyPass)
{
  exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &build_vtable);
  exec_test_set_rs_size (RS_MOCK_CAPTURE, sizeof (build_state), 0);
  const char *traces[] = { "o0 o1 o2 c0 c1 c2 x2 x1", "o0 o1 o2 o0 o2 c0 c1 c2 x2 x1" };

  for (uint32_t pass = 1; pass <= 2; pass++)
    {
      mock_values_spec fails = {};
      fails.fail_open = pass;
      plan_blob plan = build_plan (capture ({ values (3, 10), values (2, 20, fails) }));
      QUERY_EXEC_CTX *ctx = nullptr;
      ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
      mock_log_clear ();

      for (uint32_t i = 1; i < pass; i++)
	{
	  EXPECT_EQ (run (ctx).end, RS_EOF);
	}
      EXPECT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), ER_GENERIC_ERROR);
      ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
      EXPECT_EQ (mock_trace ("ocx"), traces[pass - 1]);
      for (uint32_t id = 0; id < 3; id++)
	{
	  EXPECT_FALSE (state_of (ctx, plan, id)->state_flags & RS_STATE_OPEN) << id;
	}

      // the context runs again
      qexec_ctx_reuse_reset (nullptr, 0, ctx);
      if (pass == 2)
	{
	  EXPECT_EQ (run (ctx).sum, 20 + 21);
	}
      qexec_ctx_destroy (nullptr, ctx);
    }
}

TEST (SharedPlan, ThreadsExecuteOneReadOnlyPlan)
{
  plan_blob built = build_plan (sample_tree ());
  const size_t page = 4096;
  const size_t map_size = (built.bytes + page - 1) / page * page;
  void *map = mmap (nullptr, map_size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
  ASSERT_NE (map, MAP_FAILED);
  memcpy (map, built.data (), built.bytes);
  // from here on a write into the plan stops the test with SIGSEGV
  ASSERT_EQ (mprotect (map, map_size, PROT_READ), 0);
  const XASL_PLAN_BLOB *plan = static_cast<const XASL_PLAN_BLOB *> (map);
  const uint32_t checksum = xasl_plan_checksum (plan);

  constexpr int threads = 8;
  constexpr int executions = 200;
  std::atomic<int> failures { 0 };
  std::vector<std::thread> workers;
  for (int t = 0; t < threads; t++)
    {
      workers.emplace_back ([&] ()
      {
	QUERY_EXEC_CTX *ctx = nullptr;
	if (qexec_ctx_init (nullptr, 0, plan, nullptr, &ctx) != NO_ERROR)
	  {
	    failures++;
	    return;
	  }
	for (int i = 0; i < executions; i++)
	  {
	    qexec_ctx_reuse_reset (nullptr, 0, ctx);
	    const run_result result = run (ctx);
	    if (result.end != RS_EOF || result.sum != 10 + 11 + 12 + 20 + 21 + 30
		|| qexec_ctx_release (nullptr, ctx) != NO_ERROR)
	      {
		failures++;
	      }
	  }
	qexec_ctx_destroy (nullptr, ctx);
      });
    }
  for (std::thread &worker : workers)
    {
      worker.join ();
    }

  EXPECT_EQ (failures.load (), 0);
  EXPECT_EQ (xasl_plan_checksum (plan), checksum);
  EXPECT_EQ (memcmp (plan, built.data (), built.bytes), 0);
  EXPECT_EQ (munmap (map, map_size), 0);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  if (er_init (nullptr, ER_NEVER_EXIT) != NO_ERROR)
    {
      return 1;
    }
  register_mocks ();
  const int result = RUN_ALL_TESTS ();
  er_final (ER_ALL_FINAL);
  return result;
}
