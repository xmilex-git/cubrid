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
 * qexec_ctx_reuse_reset () allocates nothing; close_pass keeps what a pass allocated and release frees it; a swapped
 * next_fn is called from then on until the reset; an error, an early end or a failed open still releases every node
 * on the release list once, children first; a nested save and the save of the whole tree save each state once.
 * SharedPlan: threads that execute one plan, each in its own context, never write the plan.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"

#include <sys/mman.h>

#include <atomic>
#include <cstring>
#include <thread>
#include <vector>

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

  plan_node capture (std::vector<plan_node> children, uint16_t cap = 1)
  {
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

  // opens the root and pulls batches of up to batch rows into its output rowset until it has max_rows rows; RS_MORE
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
	result.end = ctx->root->next_fn (nullptr, ctx, ctx->root, ctx->root->out, batch);
	if (result.end != RS_MORE)
	  {
	    break;
	  }
	for (uint32_t row = 0; row < ctx->root->out->cnt; row++)
	  {
	    result.sum += mock_row_value (ctx->root->out, row);
	  }
	result.rows += ctx->root->out->cnt;
      }
    return result;
  }

  ROW_SOURCE_STATE *state_of (QUERY_EXEC_CTX *ctx, plan_blob &plan, uint32_t node_id)
  {
    return static_cast<ROW_SOURCE_STATE *> (qexec_ctx_slot (ctx, plan.node (node_id)->state_slot));
  }

  class Lifecycle : public ::testing::Test
  {
    protected:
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
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);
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
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);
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
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);
  ASSERT_EQ (plan.head ()->seg_cnt, 2u);

  ROWSET *outs[3];
  for (uint32_t id = 0; id < 3; id++)
    {
      const ROWSET_DESC *desc = plan.out_desc (id);
      outs[id] = state_of (ctx, plan, id)->out;
      ASSERT_EQ ((char *) outs[id], ctx->segs[1] + desc->byte_offset);
      EXPECT_EQ ((uintptr_t) outs[id] % ROWSET_ARRAY_ALIGN, 0u);
      EXPECT_EQ (outs[id]->cap, desc->cap);
      EXPECT_EQ (outs[id]->cols[0].type_id, DB_TYPE_BIGINT);
      EXPECT_LE ((char *) outs[id] + rowset_layout (desc, nullptr), ctx->segs[1] + plan.seg (1)->byte_size);
    }
  EXPECT_EQ (outs[0]->cap, ROWSET_DEFAULT_CAP);
  // only a rowset that can hold values is reset at the end of an execution
  EXPECT_EQ (ctx->clear_rowset_cnt, 0u);

  const run_result first = run (ctx, UINT32_MAX, ROWSET_DEFAULT_CAP);
  void *data = outs[0]->cols[0].data;
  qexec_ctx_reuse_reset (nullptr, 0, ctx);
  const run_result second = run (ctx, UINT32_MAX, ROWSET_DEFAULT_CAP);
  EXPECT_EQ (first.rows, 5u);
  EXPECT_EQ (second.rows, first.rows);
  EXPECT_EQ (second.sum, first.sum);
  EXPECT_EQ (outs[0]->cols[0].data, data);
  EXPECT_EQ (state_of (ctx, plan, 0)->out, outs[0]);
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ReleaseResetsTheRowsetsThatHoldValues)
{
  plan_node root = capture ({ values (1) });
  root.out = out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR }, 4);
  plan_blob plan = build_plan (root);
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);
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
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);
  ROWSET *out = ctx->root->out;

  ASSERT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), NO_ERROR);
  std::vector<uint32_t> batches;
  int64_t expect = 1;
  while (ctx->root->next_fn (nullptr, ctx, ctx->root, out, ROWSET_DEFAULT_CAP) == RS_MORE)
    {
      batches.push_back (out->cnt);
      EXPECT_TRUE (rowset_all_active (out));
      for (uint32_t row = 0; row < out->cnt; row++, expect++)
	{
	  ASSERT_FALSE (rowset_is_null (&out->cols[0], row));
	  ASSERT_EQ (mock_row_value (out, row), expect);
	}
    }
  EXPECT_EQ (batches, (std::vector<uint32_t> { 256, 256, 88 }));
  EXPECT_EQ (out->cnt, 0u) << "RS_EOF carries no rows";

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
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);
  ROW_SOURCE_STATE *inner = state_of (ctx, plan, 1);

  // the inner side of a nested loop: opened, read and closed once per outer row
  for (int pass = 0; pass < 3; pass++)
    {
      ASSERT_EQ (qexec_rs_open (nullptr, ctx, inner), NO_ERROR);
      while (inner->next_fn (nullptr, ctx, inner, inner->out, 1) == RS_MORE)
	{
	}
      ASSERT_EQ (qexec_rs_close_pass (nullptr, ctx, inner), NO_ERROR);
      EXPECT_FALSE (inner->state_flags & RS_STATE_OPEN);
    }
  EXPECT_EQ (mock_buffer_allocs, 1u);
  EXPECT_EQ (mock_buffer_frees, 0u);
  EXPECT_NE (reinterpret_cast<mock_values_state *> (inner)->buffer, nullptr);

  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (mock_buffer_frees, 1u);
  EXPECT_EQ (mock_trace ("ocx"), "o1 c1 o1 c1 o1 c1 x1");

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
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);

  ASSERT_EQ (run (ctx).rows, 3u);
  EXPECT_EQ (mock_trace ("nf"), "n0 f0 f0 f0");
  EXPECT_EQ ((void *) ctx->root->next_fn, (void *) mock_values_next_fast);

  qexec_ctx_reuse_reset (nullptr, 0, ctx);
  EXPECT_EQ ((void *) ctx->root->next_fn, (void *) mock_values_next);
  mock_log_clear ();
  ASSERT_EQ (run (ctx).rows, 3u);
  EXPECT_EQ (mock_trace ("nf"), "n0 f0 f0 f0");

  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, ErrorReleasesEveryNodeOnce)
{
  mock_values_spec fails = {};
  fails.fail_at_row = 2;
  plan_blob plan = build_plan (capture ({ values (3, 10), capture ({ values (2, 20, fails), values (1, 30) }) }));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);

  const run_result result = run (ctx);
  EXPECT_EQ (result.end, RS_ERROR);
  EXPECT_EQ (result.rows, 4u);
  EXPECT_EQ (er_errid (), ER_GENERIC_ERROR);

  // children first: node 4 was never opened, node 3 failed while open, node 1 ended its pass before
  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (mock_trace ("ocx"), "o0 o1 c1 o2 o3 x4 c3 x3 x1");
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, EarlyEndReleasesEveryNodeOnce)
{
  plan_blob plan = build_plan (sample_tree ());
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);

  // a LIMIT above the root stops after 2 rows and leaves node 1 open
  EXPECT_EQ (run (ctx, 2).end, RS_MORE);
  qexec_ctx_destroy (nullptr, ctx);
  EXPECT_EQ (mock_trace ("ocx"), "o0 o1 x4 x3 c1 x1");
}

TEST_F (Lifecycle, FailedOpenLeavesTheNodeClosed)
{
  mock_values_spec fails = {};
  fails.fail_open = 1;
  plan_blob plan = build_plan (capture ({ values (1, 0, fails) }));
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);

  EXPECT_EQ (qexec_rs_open (nullptr, ctx, ctx->root), ER_GENERIC_ERROR);
  EXPECT_FALSE (ctx->root->state_flags & RS_STATE_OPEN);
  EXPECT_FALSE (state_of (ctx, plan, 1)->state_flags & RS_STATE_OPEN);
  ASSERT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (mock_trace ("ocx"), "o0 o1 x1");
  qexec_ctx_destroy (nullptr, ctx);
}

TEST_F (Lifecycle, NestedSaveSavesEachStateOnce)
{
  plan_blob plan = build_plan (sample_tree ());
  QUERY_EXEC_CTX *ctx = nullptr;
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), &ctx), NO_ERROR);
  ROW_SOURCE_STATE *s[5];
  for (uint32_t id = 0; id < 5; id++)
    {
      s[id] = state_of (ctx, plan, id);
    }
  // a capture opens its first child: nodes 0 to 3 are open, node 4 is not
  ASSERT_EQ (qexec_rs_open (nullptr, ctx, s[0]), NO_ERROR);
  ASSERT_EQ (qexec_rs_open (nullptr, ctx, s[2]), NO_ERROR);
  mock_log_clear ();

  // node 2 calls a nested statement: its subtree saves, and so does the whole tree when the cursor is suspended
  ASSERT_EQ (qexec_rs_save_cursor (nullptr, ctx, s[2]), NO_ERROR);
  EXPECT_EQ (mock_trace ("sr"), "s3");
  ASSERT_EQ (qexec_rs_save_cursor (nullptr, ctx, ctx->root), NO_ERROR);
  EXPECT_EQ (mock_trace ("sr"), "s3 s1");
  for (uint32_t id = 0; id < 4; id++)
    {
      EXPECT_TRUE (s[id]->state_flags & RS_STATE_SAVED) << id;
    }
  EXPECT_FALSE (s[4]->state_flags & RS_STATE_SAVED);

  ASSERT_EQ (qexec_rs_restore_cursor (nullptr, ctx, ctx->root), NO_ERROR);
  EXPECT_EQ (mock_trace ("sr"), "s3 s1 r1 r3");
  ASSERT_EQ (qexec_rs_restore_cursor (nullptr, ctx, s[2]), NO_ERROR);
  EXPECT_EQ (mock_trace ("sr"), "s3 s1 r1 r3");
  for (uint32_t id = 0; id < 5; id++)
    {
      EXPECT_FALSE (s[id]->state_flags & RS_STATE_SAVED) << id;
    }
  qexec_ctx_destroy (nullptr, ctx);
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
	if (qexec_ctx_init (nullptr, 0, plan, &ctx) != NO_ERROR)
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
