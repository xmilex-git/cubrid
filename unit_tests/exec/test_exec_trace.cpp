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
 * test_exec_trace.cpp - what the trace of an execution counts for each node (CBRD-28964)
 */

#include "gtest/gtest.h"

#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"
#include "exec_test_hooks.h"

#include <cstdint>
#include <string>
#include <vector>

#include "page_buffer.h"
#include "qexec_ctx.h"
#include "qexec_trace.h"
#include "temp_spill.h"
#include "thread_entry.hpp"
#include "thread_manager.hpp"

using namespace exec_test;

namespace
{
  plan_node values (uint32_t rows, uint32_t swap_after = 0, uint32_t fail_at_row = 0, uint32_t fail_open = 0)
  {
    mock_values_spec spec = {};
    spec.rows = rows;
    spec.first_value = 1;
    spec.swap_after = swap_after;
    spec.fail_at_row = fail_at_row;
    spec.fail_open = fail_open;
    return node (RS_MOCK_VALUES, {}, spec_bytes (spec), mock_out (2));
  }

  plan_node capture (std::vector<plan_node> children)
  {
    return node (RS_MOCK_CAPTURE, std::move (children), {}, mock_out (2));
  }

  // three levels: 0 (1 (2: 5 rows, 3: none), 4: 3 rows, its next_fn changes after the second)
  plan_blob three_levels (uint32_t fail_at_row = 0)
  {
    return build_plan (capture ({ capture ({ values (5), values (0) }), values (3, 2, fail_at_row) }));
  }

  // an execution a thread is in, with the trace of the thread on or off
  class execution
  {
    public:
      execution (plan_blob &plan, bool on_trace)
      {
	thread_p = thread_get_thread_entry_info ();
	m_old_trace = thread_p->on_trace;
	thread_p->on_trace = on_trace;
	EXPECT_EQ (qexec_ctx_init (thread_p, 0, plan.head (), nullptr, &ctx), NO_ERROR);
	qexec_ctx_enter (thread_p, ctx);
	EXPECT_EQ (qexec_trace_begin (thread_p, ctx), NO_ERROR);
      }
      ~execution ()
      {
	(void) qexec_ctx_release (thread_p, ctx);
	qexec_trace_end (ctx);
	qexec_ctx_leave (thread_p, ctx);
	qexec_ctx_destroy (thread_p, ctx);
	thread_p->on_trace = m_old_trace;
      }
      execution (const execution &) = delete;
      execution &operator= (const execution &) = delete;

      RS_STATUS run_pass (uint32_t max_rows = 2)
      {
	RS_STATUS status;
	if (qexec_rs_open (thread_p, ctx, ctx->root) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	do
	  {
	    status = qexec_rs_next (thread_p, ctx, ctx->root, max_rows);
	  }
	while (status == RS_MORE);
	return status;
      }

      // "starts calls batches rows" of a node
      std::string counts (uint32_t node_id) const
      {
	const QEXEC_NODE_STATS &s = ctx->trace->nodes[node_id];
	return std::to_string (s.starts) + " " + std::to_string (s.calls) + " " + std::to_string (s.batches) + " "
	       + std::to_string (s.rows);
      }

      QUERY_EXEC_CTX *ctx = nullptr;

      THREAD_ENTRY *thread_p;

    private:
      bool m_old_trace;
  };
}

TEST (Trace, CountsStartsCallsBatchesAndRowsOfEachNode)
{
  plan_blob plan = three_levels ();
  execution run (plan, true);

  ASSERT_EQ (run.run_pass (), RS_EOF);
  EXPECT_EQ (run.counts (0), "1 5 5 8");
  EXPECT_EQ (run.counts (1), "1 4 3 5");	// its last batch, the end of node 3, is empty
  EXPECT_EQ (run.counts (2), "1 3 3 5");	// the end comes with the last row
  EXPECT_EQ (run.counts (3), "1 1 0 0");
  EXPECT_EQ (run.counts (4), "1 2 2 3");	// the second call goes to the function the node stored
  EXPECT_EQ (mock_trace ("f"), "f4");
}

namespace
{
  // batches of 4 rows, of which 3, 1 and none are active
  RS_STATUS filter_next (THREAD_ENTRY *, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t)
  {
    const uint32_t call = (uint32_t) ctx->trace->nodes[state->plan->node_id].calls;
    const uint32_t active[] = { 3, 1, 0 };

    rowset_reset (state->out);
    state->out->cnt = 4;
    rowset_mask_fill (state->out);
    for (uint32_t row = active[call]; row < 4; row++)
      {
	rowset_mask_exclude (state->out, row);
      }
    return call < 2 ? RS_MORE : RS_EOF;
  }

  const ROW_SOURCE_VTABLE filter_vtable = { nullptr, filter_next, nullptr, nullptr, nullptr };
}

TEST (Trace, CountsOnlyTheActiveRows)
{
  exec_test_set_rs_vtable (RS_MOCK_VALUES, &filter_vtable);
  {
    plan_blob plan = build_plan (node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}), mock_out (4)));
    execution run (plan, true);
    ASSERT_EQ (run.run_pass (4), RS_EOF);
    EXPECT_EQ (run.counts (0), "1 3 2 4");
  }
  register_mocks ();
}

TEST (Trace, AnotherOpenIsAnotherStart)
{
  plan_blob plan = three_levels ();
  execution run (plan, true);

  ASSERT_EQ (run.run_pass (), RS_EOF);
  ASSERT_EQ (run.run_pass (), RS_EOF);
  EXPECT_EQ (run.counts (0), "2 10 10 16");
  EXPECT_EQ (run.counts (3), "2 2 0 0");
  EXPECT_EQ (run.counts (4), "2 4 4 6");
}

TEST (Trace, AnErrorCountsACallAndNoRow)
{
  plan_blob plan = three_levels (3);
  execution run (plan, true);

  ASSERT_EQ (run.run_pass (), RS_ERROR);
  EXPECT_EQ (run.counts (4), "1 2 1 2");
  EXPECT_EQ (run.counts (0), "1 5 4 7");
  er_clear ();
}

TEST (Trace, AnOpenThatFailsIsAStart)
{
  plan_blob plan = build_plan (capture ({ values (1, 0, 0, 1) }));
  execution run (plan, true);

  ASSERT_EQ (run.run_pass (), RS_ERROR);
  EXPECT_EQ (run.counts (0), "1 0 0 0");
  EXPECT_EQ (run.counts (1), "1 0 0 0");
  er_clear ();
}

TEST (Trace, TheTimeOfAParentHoldsThatOfItsChildren)
{
  plan_blob plan = three_levels ();
  execution run (plan, true);

  for (int pass = 0; pass < 1000; pass++)
    {
      ASSERT_EQ (run.run_pass (), RS_EOF);
    }
  const QEXEC_NODE_STATS *s = run.ctx->trace->nodes;
  // each interval is rounded to a microsecond, right on average: 1,000 passes give a sum to compare
  EXPECT_GT (s[0].time_us, 0u);
  EXPECT_GE (s[0].time_us, s[1].time_us);
  EXPECT_GE (s[1].time_us + s[1].calls, s[2].time_us + s[3].time_us);
}

namespace
{
  // a leaf that fixes the first page of the database's first volume three times in its open and five times in its next
  void fix_pages (THREAD_ENTRY *thread_p, int count)
  {
    const VPID vpid = { 0, 0 };
    for (int i = 0; i < count; i++)
      {
	PAGE_PTR page = pgbuf_fix (thread_p, &vpid, OLD_PAGE, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
	ASSERT_NE (page, nullptr) << er_msg ();
	pgbuf_unfix (thread_p, page);
      }
  }

  int pages_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *)
  {
    fix_pages (thread_p, 3);
    return NO_ERROR;
  }

  RS_STATUS pages_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    fix_pages (thread_p, 5);
    return qexec_rs_next_eof (thread_p, ctx, state, max_rows);
  }

  const ROW_SOURCE_VTABLE pages_vtable = { pages_open, pages_next, nullptr, nullptr, nullptr };
}

TEST (Trace, BuffersOfAParentHoldThoseOfItsChildren)
{
  exec_test_set_rs_vtable (RS_MOCK_VALUES, &pages_vtable);
  {
    plan_blob plan = build_plan (capture ({ capture ({ values (0) }), values (0) }));
    execution run (plan, true);
    ASSERT_EQ (run.run_pass (), RS_EOF);
    EXPECT_EQ (run.ctx->trace->nodes[2].buffers, 8u);
    EXPECT_EQ (run.ctx->trace->nodes[1].buffers, 8u);
    EXPECT_EQ (run.ctx->trace->nodes[3].buffers, 8u);
    EXPECT_EQ (run.ctx->trace->nodes[0].buffers, 16u);
    EXPECT_LE (run.ctx->trace->nodes[0].reads, 1u);
  }
  register_mocks ();
}

TEST (TraceOff, NoClockNoBlockAndTheSameRows)
{
  plan_blob plan = three_levels ();
  exec_test_reset_counts ();
  {
    execution run (plan, false);
    EXPECT_EQ (run.ctx->trace, nullptr);
    ASSERT_EQ (run.run_pass (), RS_EOF);
  }
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_TRACE_CLOCK), 0u);

  exec_test_reset_counts ();
  {
    execution run (plan, true);
    ASSERT_EQ (run.run_pass (), RS_EOF);
  }
  // two for each open, next and close_pass of a node: 5 + 15 + 5
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_TRACE_CLOCK), 50u);
}

TEST (TraceOff, AContextOfABridgeHasNoBlock)
{
  plan_blob plan = build_plan (bridge_node ());
  execution run (plan, true);
  EXPECT_EQ (run.ctx->trace, nullptr);
}

namespace
{
  // a node with a work area and a spill, which its parent gives back
  struct holder_state
  {
    ROW_SOURCE_STATE base;
    workmem_area_t area;
    TEMP_SPILL spill;
  };

  const size_t MB = 1024 * 1024;

  holder_state *holder_of (ROW_SOURCE_STATE *state)
  {
    return reinterpret_cast<holder_state *> (state);
  }

  int holder_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    holder_state *s = holder_of (state);
    exec_mem_area_acquire (ctx, &s->area, true, 0, 64 * MB);
    (void) workmem_area_set_used (&s->area, 3 * MB);
    (void) workmem_area_set_used (&s->area, 1 * MB);
    return NO_ERROR;
  }

  RS_STATUS holder_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    QEXEC_TRACE_ADD (ctx, state, 1, 7);
    QEXEC_TRACE_ADD (ctx, state, 1, 4);
    return qexec_rs_next_eof (thread_p, ctx, state, max_rows);
  }

  int giver_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    return qexec_rs_open (thread_p, ctx, state->first_child);
  }

  RS_STATUS giver_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    rowset_reset (state->out);
    return qexec_rs_next (thread_p, ctx, state->first_child, max_rows);
  }

  // the parent gives the area of its child back
  void giver_release (THREAD_ENTRY *, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    workmem_area_t *area = &holder_of (state->first_child)->area;
    if (area->registered)
      {
	(void) workmem_area_set_used (area, 5 * MB);	// also what it still takes while it is given back
	(void) workmem_area_set_used (area, 0);
      }
    exec_mem_area_release (ctx, area);
  }

  const char *const holder_stats[] = { "first", "second" };
  const RS_TRACE_DESC holder_desc = { holder_stats, 2 };
  const ROW_SOURCE_VTABLE holder_vtable = { holder_open, holder_next, nullptr, nullptr, &holder_desc };
  const ROW_SOURCE_VTABLE giver_vtable = { giver_open, giver_next, nullptr, giver_release, nullptr };
}

TEST (TraceMemory, GoesToTheNodeThatAcquiredTheAreaWhoeverGivesItBack)
{
  exec_test_set_rs_vtable (RS_MOCK_VALUES, &holder_vtable);
  exec_test_set_rs_size (RS_MOCK_VALUES, sizeof (holder_state), sizeof (mock_values_spec));
  exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &giver_vtable);
  {
    plan_blob plan = build_plan (capture ({ values (0) }));
    execution run (plan, true);
    ASSERT_EQ (run.run_pass (), RS_EOF);
    EXPECT_EQ (run.ctx->trace->nodes[1].memory_bytes, 3 * MB);
    EXPECT_EQ (qexec_ctx_release (run.thread_p, run.ctx), NO_ERROR);
    EXPECT_EQ (run.ctx->trace->nodes[1].memory_bytes, 5 * MB);
    EXPECT_EQ (run.ctx->trace->nodes[0].memory_bytes, 0u);
    // the numbers of the type's own
    EXPECT_EQ (run.ctx->trace->nodes[1].own[0], 0u);
    EXPECT_EQ (run.ctx->trace->nodes[1].own[1], 11u);
    EXPECT_EQ (run.ctx->trace->nodes[0].own, nullptr);
  }
  {
    // off: nothing is written anywhere
    plan_blob plan = build_plan (capture ({ values (0) }));
    execution run (plan, false);
    ASSERT_EQ (run.run_pass (), RS_EOF);
    EXPECT_EQ (holder_of (run.ctx->root->first_child)->area.trace_peak, nullptr);
  }
  register_mocks ();
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  register_mocks ();
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
