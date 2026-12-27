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

#include "json_builder.h"
#include "language_support.h"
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

  const ROW_SOURCE_VTABLE filter_vtable = { qexec_rs_open_nothing, filter_next, qexec_rs_close_nothing, qexec_rs_release_nothing, &qexec_No_trace };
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

namespace
{
  // an error comes when the batch has two rows already
  RS_STATUS broken_next (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state, uint32_t)
  {
    rowset_reset (state->out);
    state->out->cnt = 2;
    rowset_mask_fill (state->out);
    (void) mock_fail ();
    return RS_ERROR;
  }

  const ROW_SOURCE_VTABLE broken_vtable = { qexec_rs_open_nothing, broken_next, qexec_rs_close_nothing, qexec_rs_release_nothing, &qexec_No_trace };
}

TEST (Trace, RowsThatAnErrorLeavesInTheBatchAreNotCounted)
{
  exec_test_set_rs_vtable (RS_MOCK_VALUES, &broken_vtable);
  {
    plan_blob plan = build_plan (values (1));
    execution run (plan, true);
    ASSERT_EQ (run.run_pass (), RS_ERROR);
    EXPECT_EQ (run.counts (0), "1 1 0 0");
  }
  er_clear ();
  register_mocks ();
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

  const ROW_SOURCE_VTABLE pages_vtable = { pages_open, pages_next, qexec_rs_close_nothing, qexec_rs_release_nothing, &qexec_No_trace };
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

  const RS_TRACE_STAT holder_stats[] = { { "First", false }, { "Second", false } };
  const RS_TRACE_DESC holder_desc = { holder_stats, 2, nullptr };
  const ROW_SOURCE_VTABLE holder_vtable = { holder_open, holder_next, qexec_rs_close_nothing, qexec_rs_release_nothing, &holder_desc };
  const ROW_SOURCE_VTABLE giver_vtable = { giver_open, giver_next, qexec_rs_close_nothing, giver_release, &qexec_No_trace };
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

namespace
{
  const RS_TRACE_STAT reader_stats[] = { { "Rows Read", false }, { "Total Size of (Pages)", true } };

  void reader_name (THREAD_ENTRY *, const QUERY_EXEC_CTX *, const ROW_SOURCE *node, char *name, size_t size)
  {
    snprintf (name, size, "%s", node->node_id == 2 ? "dba.t" : "dba.\xea\xb0\x80\xeb\x82\x98");
  }

  const RS_TRACE_DESC reader_desc = { reader_stats, 2, reader_name };
  const ROW_SOURCE_VTABLE reader_vtable = { qexec_rs_open_nothing, qexec_rs_next_eof, qexec_rs_close_nothing, qexec_rs_release_nothing, &reader_desc };

  std::string text_of (const execution &run)
  {
    string_buffer out;
    qexec_trace_print_text (run.thread_p, run.ctx, out);
    return out.get_buffer ();
  }

  std::string json_of (const execution &run)
  {
    string_buffer out;
    qexec_trace_print_json (run.thread_p, run.ctx, out);
    return out.get_buffer ();
  }

  // 1 (2 (3, 4), 5): the numbers of the nodes are set, nothing runs
  class TraceOutput : public ::testing::Test
  {
    protected:
      void SetUp () override
      {
	register_mocks ();
	exec_test_set_rs_vtable (RS_MOCK_VALUES, &reader_vtable);
	m_codeset = lang_charset ();
	(void) lang_set_charset (INTL_CODESET_UTF8);
      }
      void TearDown () override
      {
	(void) lang_set_charset (m_codeset);
	register_mocks ();
      }

    private:
      INTL_CODESET m_codeset;
  };

  plan_blob output_plan ()
  {
    return build_plan (explained (capture ({ capture ({ explained (values (1), 12500, "[t].[a]= ?:0 ", "[t].[s]<>'\"\\'"),
					   values (1) }), explained (values (1), 0.5, "", "[u].[b]>1") }), 151000));
  }

  void set (execution &run, uint32_t node_id, std::vector<uint64_t> n)
  {
    QEXEC_NODE_STATS &s = run.ctx->trace->nodes[node_id];
    n.resize (11);
    s.starts = n[0];
    s.rows = n[1];
    s.time_us = n[2];
    s.buffers = n[3];
    s.reads = n[4];
    s.memory_bytes = n[5];
    s.temp_bytes = n[6];
    s.calls = n[7];
    s.batches = n[8];
    if (s.own != nullptr)
      {
	s.own[0] = n[9];
	s.own[1] = n[10];
      }
  }
}

TEST_F (TraceOutput, TextIsATableWithConditionsAndTuningInfoBelow)
{
  plan_blob plan = output_plan ();
  execution run (plan, true);
  set (run, 0, { 1, 306999, 980000, 8241, 3, 2193 * 1024, 9437184 });
  set (run, 1, { 1, 1122000, 970000, 8131, 3, 2048 });
  set (run, 2, { 1, 12500, 4000, 110, 0, 0, 0, 14, 13, 50000, 983040 });
  set (run, 3, { 299, 0, 4000, 9 });
  set (run, 4, { 0, 0, 0, 0, 0, 0, 0, 0, 0, 1234567 });
  EXPECT_EQ (text_of (run),
	     "---------------------------------------------------------------------------------------------------------------------\n"
	     "| Id  | Operation        | Name     | Starts | E-Rows | A-Rows |   A-Time   | Buffers | Reads  | Used-Mem | Used-Tmp|\n"
	     "---------------------------------------------------------------------------------------------------------------------\n"
	     "|   0 | SELECT STATEMENT |          |      1 |        |    306K|00:00:00.98 |    8241 |      3 |          |         |\n"
	     "|   1 |  CAPTURE         |          |      1 |    151K|    306K|00:00:00.98 |    8241 |      3 | 2193K    |    9216K|\n"
	     "|   2 |   CAPTURE        |          |      1 |        |   1122K|00:00:00.97 |    8131 |      3 | 2048     |         |\n"
	     "|*  3 |    MOCK VALUES   | dba.t    |      1 |  12500 |  12500 |00:00:00.01 |     110 |      0 |          |         |\n"
	     "|   4 |    MOCK VALUES   | dba.\xea\xb0\x80\xeb\x82\x98 |    299 |        |      0 |00:00:00.01 |       9 |"
	     "      0 |          |         |\n"
	     "|*  5 |   MOCK VALUES    | dba.\xea\xb0\x80\xeb\x82\x98 |      0 |      1 |      0 |00:00:00.01 |       0 |"
	     "      0 |          |         |\n"
	     "---------------------------------------------------------------------------------------------------------------------\n"
	     "\n"
	     "Predicate Information (identified by operation id):\n"
	     "---------------------------------------------------\n"
	     "\n"
	     "   3 - access([t].[a]= ?:0 )\n"
	     "       filter([t].[s]<>'\"\\')\n"
	     "   5 - filter([u].[b]>1)\n"
	     "\n"
	     "Tuning Info (identified by operation id):\n"
	     "==================================================================\n"
	     "|  Id |  Operation  |   Name   |       Statistic       |  Value  |\n"
	     "==================================================================\n"
	     "|   3 | MOCK VALUES | dba.t    | Rows Read             |   50000 |\n"
	     "|     |             |          | Total Size of (Pages) |     960K|\n"
	     "|   5 | MOCK VALUES | dba.\xea\xb0\x80\xeb\x82\x98 | Rows Read             |    1234K|\n"
	     "==================================================================\n");
}

TEST_F (TraceOutput, AColumnWithoutANumberAndASectionWithoutALineAreLeftOut)
{
  register_mocks ();	// no name and no numbers of their own
  plan_blob plan = build_plan (values (1));
  execution run (plan, true);
  set (run, 0, { 1, 0, 1500 });
  EXPECT_EQ (text_of (run),
	     "----------------------------------------------------------------\n"
	     "| Id  | Operation        | Name | Starts | A-Rows |   A-Time   |\n"
	     "----------------------------------------------------------------\n"
	     "|   0 | SELECT STATEMENT |      |      1 |      0 |00:00:00.01 |\n"
	     "|   1 |  MOCK VALUES     |      |      1 |      0 |00:00:00.01 |\n"
	     "----------------------------------------------------------------\n");
}

// where a unit ends: cut for a count and a size, rounded for the time
TEST_F (TraceOutput, NumbersAreShort)
{
  const struct
  {
    uint64_t number;
    const char *count, *size, *time;
  } cases[] =
  {
    { 1, "1 ", "1 ", "00:00:00.01" },
    { 1024, "1024 ", "1024 ", "00:00:00.01" },
    { 99999, "99999 ", "99999 ", "00:00:00.10" },
    { 100000, "100K", "97K", "00:00:00.10" },
    { 100501, "100K", "98K", "00:00:00.10" },
    { 999999, "999K", "976K", "00:00:01.00" },
    { 1023999, "1023K", "999K", "00:00:01.02" },
    { 1048576, "1048K", "1024K", "00:00:01.05" },
    { 9999999, "9999K", "9765K", "00:00:10.00" },
    { 10000000, "10M", "9765K", "00:00:10.00" },
    { 10485759, "10M", "9M", "00:00:10.49" },
    { 10485760, "10M", "10M", "00:00:10.49" },
    { 104857600, "104M", "100M", "00:01:44.86" },
    { 1048576000, "1048M", "1000M", "00:17:28.58" },
    { 9999999999, "9999M", "9536M", "02:46:40.00" },
    { 10000000000, "10G", "9536M", "02:46:40.00" },
    { 10737418240, "10G", "10G", "02:58:57.42" },
    { 102400000000, "102G", "95G", "28:26:40.00" },
    { 1099511627776, "1099G", "1024G", "305:25:11.63" },
    { 10995116277760, "10T", "10T", nullptr },
  };
  plan_blob plan = build_plan (values (1));
  execution run (plan, true);
  for (const auto &c : cases)
    {
      const std::string count = std::string (7 - std::string (c.count).size () + 1, ' ') + c.count + "|";
      const uint64_t n = c.number;
      set (run, 0, { n, n, n, n, n, n, n });
      const std::string text = text_of (run);
      const std::string line = text.substr (text.find ("|   1 |"));
      EXPECT_NE (line.find ("|" + count + count), std::string::npos) << n << "\n" << line;
      if (c.time != nullptr)
	{
	  EXPECT_NE (line.find (std::string ("|") + c.time), std::string::npos) << n << "\n" << line;
	}
      EXPECT_NE (line.find (std::string (c.size) + "    |"), std::string::npos) << n << "\n" << line;
      EXPECT_NE (line.find (" " + std::string (c.size) + "|\n"), std::string::npos) << n << "\n" << line;
    }
}

TEST_F (TraceOutput, JsonHasEveryNumberAndIsValid)
{
  plan_blob plan = output_plan ();
  execution run (plan, true);
  set (run, 0, { 1, 306999, 980000, 8241, 3, 2245632, 9437184, 5, 4 });
  set (run, 2, { 1, 12500, 4000, 110, 0, 0, 0, 14, 13, 50000, 0 });
  const std::string text = json_of (run);

  trace_json_t *parsed = trace_json_loads (text.c_str ());
  ASSERT_NE (parsed, nullptr) << text;
  trace_json_decref (parsed);
  EXPECT_EQ (
	  text.find ("{\n  \"id\": 0,\n  \"operation\": \"SELECT STATEMENT\",\n  \"starts\": 1,\n  \"a_rows\": 306999,"), 0u)
      << text;
  for (const char *part :
       {
	       "\"id\": 1,\n      \"operation\": \"CAPTURE\",\n      \"e_rows\": 151000,\n      \"starts\": 1,\n"
	       "      \"a_rows\": 306999,\n      \"calls\": 5,\n      \"batches\": 4,\n      \"a_time_us\": 980000,\n"
	       "      \"buffers\": 8241,\n      \"reads\": 3,\n      \"used_mem\": 2245632,\n      \"used_tmp\": 9437184,\n"
	       "      \"children\": [",
	       "\"operation\": \"MOCK\",", "\"options\": \"VALUES\",", "\"object_name\": \"dba.t\",",
	       "\"access_predicates\": \"[t].[a]= ?:0 \",", "\"filter_predicates\": \"[t].[s]<>'\\\"\\\\'\",",
	       "\"tuning_info\": {", "\"rows_read\": 50000,", "\"total_size_of_pages\": 0\n", "\"reads\": 0,"
       })
    {
      EXPECT_NE (text.find (part), std::string::npos) << part << "\nis not in\n" << text;
    }
  // every line one time, in pre-order
  size_t at = 0;
  for (int id = 0; id <= 5; id++)
    {
      at = text.find ("\"id\": " + std::to_string (id) + ",", at);
      ASSERT_NE (at, std::string::npos) << id << "\n" << text;
    }
}

TEST_F (TraceOutput, JsonLeavesOutATextThatIsNoUtf8)
{
  plan_blob plan = build_plan (explained (values (1), 0, "a='\xb0\xa1'", "tab\there"));
  execution run (plan, true);
  const std::string text = json_of (run);
  trace_json_t *parsed = trace_json_loads (text.c_str ());
  ASSERT_NE (parsed, nullptr) << text;
  trace_json_decref (parsed);
  EXPECT_EQ (text.find ("access_predicates"), std::string::npos);
  EXPECT_NE (text.find ("\"filter_predicates\": \"tab\\u0009here\""), std::string::npos) << text;
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  register_mocks ();
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
