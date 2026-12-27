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
 * test_exec_stop.cpp - an interrupt, query_timeout and runtime_memory_limit end an execution of row sources (CBRD-28985)
 *
 * The input never ends (it gives up some seconds after the stop was asked for, so that a look that is missing fails the test
 * and does not hang it). Over it stands an operator that returns none of its rows: it drops them, writes them to a spill,
 * or walks rows in memory without asking for a batch.
 * Stop.EveryReasonEndsEveryOperator: each of the three ends with ER_INTERRUPTED soon after it was asked for. The release
 * fixes pages and gets its memory while the reason still stands, and leaves no temp file, no work area and no byte in the
 * account. The context then runs again and returns every row.
 * Stop.TheLookLeavesTheInterrupt: a second look, as another worker of the statement makes one, finds the interrupt too, but
 * not in work that may not be interrupted.
 * Stop.ARefusedValueEndsTheStatement: a value that got no memory ends the statement at the next look.
 * Stop.AnErrorFromBelowEndsTheStatement: a list page finds the interrupt and clears it. The operators above hand the
 * error on, though a look finds nothing any more.
 * Stop.AFailedCloseGivesTheCheckBack: the thread checks for interrupts again after a release whose close_pass failed.
 */

#include "gtest/gtest.h"

#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_query.hpp"
#include "exec_server_mode_env.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <functional>
#include <thread>

#include "exec_mem_mgr.h"
#include "file_manager.h"
#include "log_impl.h"
#include "log_manager.h"
#include "object_domain.h"
#include "qexec_ctx.h"
#include "temp_spill.h"

using namespace exec_test;

namespace
{
  using steady = std::chrono::steady_clock;

  const size_t BLOCK = 64 * 1024;
  const int GIVE_UP_MSEC = 3000;
  const int SOON_MSEC = 1000;

  enum reason { NO_STOP, INTERRUPT, TIMEOUT, LIMIT };
  const char *const reason_names[] = { "none", "interrupt", "query_timeout", "runtime_memory_limit" };
  enum op_mode { DROP, SPILL, WALK };
  const char *const mode_names[] = { "drops rows", "spills", "walks memory" };

  struct op_spec
  {
    uint32_t mode;
  };

  struct op_state
  {
    ROW_SOURCE_STATE base;
    TEMP_SPILL spill;
    workmem_area_t area;
    char *blocks;		// each begins with the address of the one before
    uint32_t batches;
    uint32_t walked;
  };

  // one run at a time
  uint32_t input_batches;	// 0 for an input that never ends
  reason asked;
  bool interrupt_in_spill;	// the operator that spills interrupts itself, before a write
  bool fail_close;
  rtmem_query_account_t *account;
  std::atomic<int> victim { -1 };	// the transaction the other thread interrupts
  std::atomic<int64_t> asked_at { 0 };	// steady_clock; 0 before

  int64_t now_usec ()
  {
    return std::chrono::duration_cast<std::chrono::microseconds> (steady::now ().time_since_epoch ()).count ();
  }

  bool gives_up ()
  {
    return asked_at.load () != 0 && now_usec () > asked_at.load () + GIVE_UP_MSEC * 1000LL;
  }

  // the input: rows of one BIGINT
  RS_STATUS input_next (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    mock_values_state *s = reinterpret_cast<mock_values_state *> (state);
    ROWSET *out = state->out;

    rowset_reset (out);
    if ((input_batches != 0 && s->emitted == input_batches) || gives_up ())
      {
	return RS_EOF;
      }
    for (uint32_t r = 0; r < max_rows; r++)
      {
	static_cast<int64_t *> (out->cols[0]->data)[r] = r;
	out->cols[0]->null_bits[r / 64] &= ~ ((uint64_t) 1 << (r % 64));
      }
    out->cnt = (uint16_t) max_rows;
    rowset_mask_fill (out);
    s->emitted++;
    return RS_MORE;
  }

  const ROW_SOURCE_VTABLE input_vtable = { mock_values_open, input_next, qexec_rs_close_nothing, qexec_rs_release_nothing, &qexec_No_trace };

  int op_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    static TP_DOMAIN *domains[1];
    static QFILE_TUPLE_VALUE_TYPE_LIST types;
    op_state *s = reinterpret_cast<op_state *> (state);

    exec_mem_area_acquire (ctx, &s->area, true, MB, 8 * MB);
    if (static_cast<const op_spec *> (qexec_rs_spec (ctx, state))->mode == SPILL)
      {
	domains[0] = &tp_Bigint_domain;
	types.type_cnt = 1;
	types.domp = domains;
	const int error = temp_spill_open (thread_p, &s->spill, ctx->query_id, ctx->heap_id, &types, 1, &s->area);
	if (error != NO_ERROR)
	  {
	    return error;
	  }
      }
    return qexec_rs_open (thread_p, ctx, state->first_child);
  }

  // the statement grows by small blocks, which the limit does not refuse, until the limit asks it to end
  void op_grow (QUERY_EXEC_CTX *ctx, op_state *s)
  {
    if (asked_at.load () == 0)
      {
	char *block = static_cast<char *> (rtmem_alloc (ctx->heap_id, BLOCK));
	ASSERT_NE (block, nullptr);
	memcpy (block, &s->blocks, sizeof (char *));
	s->blocks = block;
	if (rtmem_account_is_aborted (account))
	  {
	    asked_at = now_usec ();
	  }
      }
  }

  // what an operator does with a batch or, in memory, with as many rows
  int op_take (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, op_state *s, uint32_t mode, const ROWSET *in)
  {
    s->batches++;
    if (asked == INTERRUPT && s->batches == 50)
      {
	victim = LOG_FIND_THREAD_TRAN_INDEX (thread_p);
      }
    if (asked == LIMIT)
      {
	op_grow (ctx, s);
      }
    if (mode != SPILL)
      {
	return NO_ERROR;
      }
    if (interrupt_in_spill && s->batches == 50)
      {
	logtb_set_tran_index_interrupt (thread_p, LOG_FIND_THREAD_TRAN_INDEX (thread_p), true);
      }
    return temp_spill_write_rowset (thread_p, &s->spill, 0, in);
  }

  RS_STATUS op_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t)
  {
    op_state *s = reinterpret_cast<op_state *> (state);
    ROW_SOURCE_STATE *child = state->first_child;
    const uint32_t mode = static_cast<const op_spec *> (qexec_rs_spec (ctx, state))->mode;
    RS_STATUS status = RS_MORE;

    rowset_reset (state->out);
    if (mode == WALK)
      {
	// ROWSET_MAX_CAP rows of a table in memory at a time
	while (!gives_up () && (input_batches == 0 || s->batches < input_batches))
	  {
	    volatile uint32_t *walked = &s->walked;
	    for (uint32_t r = 0; r < ROWSET_MAX_CAP; r++)
	      {
		*walked += r;
	      }
	    if (qexec_check_stop (thread_p, ctx) != NO_ERROR || op_take (thread_p, ctx, s, mode, nullptr) != NO_ERROR)
	      {
		return RS_ERROR;
	      }
	  }
	return RS_EOF;
      }
    // the last batch of the input is empty
    while ((status = qexec_rs_next (thread_p, ctx, child, child->out->cap)) == RS_MORE)
      {
	if (op_take (thread_p, ctx, s, mode, child->out) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
      }
    return status;
  }

  int op_close_pass (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *)
  {
    return fail_close ? mock_fail () : NO_ERROR;
  }

  void op_release (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    op_state *s = reinterpret_cast<op_state *> (state);

    if (s->spill.parts != nullptr)
      {
	QFILE_LIST_ID *list = bridge_temp_spill_part_list (&s->spill, 0);
	if (list != nullptr && !VFID_ISNULL (&list->tfile_vfid->temp_vfid))
	  {
	    TDE_ALGORITHM algo;
	    EXPECT_EQ (file_get_tde_algorithm (thread_p, &list->tfile_vfid->temp_vfid, PGBUF_UNCONDITIONAL_LATCH, &algo),
		       NO_ERROR) << "a page fix of the release failed: " << er_msg ();
	  }
	void *block = rtmem_alloc (ctx->heap_id, 2 * MB);
	EXPECT_NE (block, nullptr) << "a block of the release was refused";
	(void) rtmem_free (ctx->heap_id, block);
      }
    temp_spill_destroy (thread_p, &s->spill);
    while (s->blocks != nullptr)
      {
	char *block = s->blocks;
	memcpy (&s->blocks, block, sizeof (char *));
	(void) rtmem_free (ctx->heap_id, block);
      }
    exec_mem_area_release (ctx, &s->area);
  }

  const ROW_SOURCE_VTABLE op_vtable = { op_open, op_next, op_close_pass, op_release, &qexec_No_trace };

  void register_ops ()
  {
    register_mocks ();
    exec_test_set_rs_vtable (RS_MOCK_VALUES, &input_vtable);
    exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &op_vtable);
    exec_test_set_rs_size (RS_MOCK_CAPTURE, sizeof (op_state), sizeof (op_spec));
    // the server has one session, that of the test, which the limit may end
    rtmem_set_session_callbacks ([] (int, uint32_t)
    {
      return true;
    }, false);
  }

  plan_node input ()
  {
    return node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}), mock_out (1024));
  }

  plan_node op (op_mode mode, plan_node child)
  {
    return node (RS_MOCK_CAPTURE, { std::move (child) }, spec_bytes (op_spec { (uint32_t) mode }), mock_out (1024));
  }

  // runs ctx in a query of its own until its end, which is error; at_end looks at it before the release
  void run (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, reason why, uint32_t batches, int error,
	    const std::function<void ()> &at_end = [] {})
  {
    LOG_TDES *tdes = LOG_FIND_CURRENT_TDES (thread_p);

    with_query (thread_p, [&] (QUERY_ID query_id, rtmem_query_ctx_t *qctx)
    {
      asked = why;
      asked_at = 0;
      input_batches = batches;
      account = rtmem_qctx_get_account (qctx);
      er_clear ();
      qexec_ctx_reuse_reset (thread_p, rtmem_qctx_to_heap_id (qctx), ctx);
      ctx->query_id = query_id;
      if (why == TIMEOUT)
	{
	  tdes->query_timeout = log_get_clock_msec () + 100;
	  asked_at = now_usec () + 100 * 1000;
	}

      RS_STATUS status = qexec_rs_open (thread_p, ctx, ctx->root) == NO_ERROR ? RS_MORE : RS_ERROR;
      while (status == RS_MORE)
	{
	  status = qexec_rs_next (thread_p, ctx, ctx->root, ctx->root->out->cap);
	}
      const int64_t ended_at = now_usec ();
      EXPECT_EQ (status, error == NO_ERROR ? RS_EOF : RS_ERROR);
      EXPECT_EQ (er_errid (), error) << er_msg ();
      if (why != NO_STOP)
	{
	  ASSERT_NE (asked_at.load (), 0) << "nothing asked it to stop";
	  EXPECT_LT (ended_at - asked_at.load (), SOON_MSEC * 1000LL);
	  printf ("  %s, operator %s: %.3f ms from the request to the error\n", reason_names[why],
		  mode_names[static_cast<const op_spec *> (qexec_rs_spec (ctx, ctx->root))->mode],
		  (double) (ended_at - asked_at.load ()) / 1000);
	}
      if (why == LIMIT)
	{
	  // the account knows that the statement ends, also if others give memory back before it does
	  EXPECT_TRUE (rtmem_account_must_fail (account));
	  // and work that may not be interrupted ends for the limit too
	  const bool old = logtb_set_check_interrupt (thread_p, false);
	  EXPECT_EQ (qexec_check_stop (thread_p, ctx), ER_INTERRUPTED);
	  (void) logtb_set_check_interrupt (thread_p, old);
	}
      at_end ();

      const int closed = qexec_ctx_release (thread_p, ctx);
      EXPECT_EQ (closed, fail_close ? ER_GENERIC_ERROR : NO_ERROR);
      EXPECT_TRUE (logtb_get_check_interrupt (thread_p));
      EXPECT_EQ (bridge_qmgr_query_temp_file_count (thread_p, query_id), 0);
      EXPECT_EQ (file_get_tran_num_temp_files (thread_p), 0);
      EXPECT_EQ (ctx->live_area_cnt, 0U);
      tdes->query_timeout = 0;
      if (why == LIMIT)
	{
	  rtmem_qctx_mark_abnormal (qctx);
	}
      er_clear ();
    });
  }

  // body with a context of plan; the server's second thread interrupts the transaction that asks for it
  void with_ctx (plan_blob &plan, const std::function<void (THREAD_ENTRY *, QUERY_EXEC_CTX *)> &body)
  {
    std::atomic<bool> done { false };

    run_together (2, [&] (THREAD_ENTRY *thread_p, int index)
    {
      if (index == 1)
	{
	  while (!done.load ())
	    {
	      const int tran_index = victim.exchange (-1);
	      if (tran_index != -1)
		{
		  asked_at = now_usec ();
		  (void) logtb_set_tran_index_interrupt (thread_p, tran_index, true);
		}
	      std::this_thread::sleep_for (std::chrono::microseconds (100));
	    }
	  return;
	}
      rtmem_arena_t *arena = rtmem_arena_create (qexec_ctx_block_size (plan.head ()));
      QUERY_EXEC_CTX *ctx = nullptr;
      EXPECT_NE (arena, nullptr);
      EXPECT_EQ (qexec_ctx_init (thread_p, rtmem_arena_to_heap_id (arena), plan.head (), nullptr, &ctx), NO_ERROR);
      rtmem_arena_close (arena);
      if (ctx != nullptr)
	{
	  // made and not run: its release is that of an execution that ended before its open
	  EXPECT_EQ (qexec_ctx_release (thread_p, ctx), NO_ERROR);
	  body (thread_p, ctx);
	}
      rtmem_arena_destroy (arena);
      done = true;
    });
  }
}

TEST (Stop, EveryReasonEndsEveryOperator)
{
  register_ops ();
  for (op_mode mode :
       {
	       DROP, SPILL, WALK
       })
    {
      plan_blob plan = build_plan (op (mode, input ()));
      ASSERT_EQ (plan.validate (), NO_ERROR);
      with_ctx (plan, [&] (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx)
      {
	const auto runs_well = [&]
	{
	  run (thread_p, ctx, NO_STOP, 200, NO_ERROR, [&]
	  {
	    const op_state *s = reinterpret_cast<const op_state *> (ctx->root);
	    EXPECT_EQ (s->batches, 200u);
	    if (mode == SPILL)
	      {
		EXPECT_EQ (temp_spill_part_rows (&s->spill, 0), 200u * 1024);
	      }
	  });
	};
	runs_well ();
	for (reason why :
	     {
		     INTERRUPT, TIMEOUT, LIMIT
	     })
	  {
	    if (why == LIMIT && !heaps_are_counted ())
	      {
		continue;		// the limit counts nothing there
	      }
	    {
	      memory_param limit (PRM_ID_RUNTIME_MEMORY_LIMIT,
				  why == LIMIT ? 64 * MB : prm_get_bigint_value (PRM_ID_RUNTIME_MEMORY_LIMIT));
	      run (thread_p, ctx, why, 0, ER_INTERRUPTED);
	    }
	    runs_well ();
	  }
      });
    }
}

TEST (Stop, TheLookLeavesTheInterrupt)
{
  register_ops ();
  plan_blob plan = build_plan (op (DROP, input ()));
  ASSERT_EQ (plan.validate (), NO_ERROR);
  with_ctx (plan, [&] (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx)
  {
    run (thread_p, ctx, INTERRUPT, 0, ER_INTERRUPTED, [&]
    {
      er_clear ();
      EXPECT_EQ (qexec_check_stop (thread_p, ctx), ER_INTERRUPTED);
      EXPECT_EQ (er_errid (), ER_INTERRUPTED);
      // work that may not be interrupted goes on
      const bool old = logtb_set_check_interrupt (thread_p, false);
      EXPECT_EQ (qexec_check_stop (thread_p, ctx), NO_ERROR);
      (void) logtb_set_check_interrupt (thread_p, old);
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_INTERRUPTED, 0);
    });
  });
}

TEST (Stop, ARefusedValueEndsTheStatement)
{
  register_ops ();
  plan_blob plan = build_plan (op (DROP, input ()));
  ASSERT_EQ (plan.validate (), NO_ERROR);
  with_ctx (plan, [&] (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx)
  {
    run (thread_p, ctx, NO_STOP, 200, NO_ERROR, [&]
    {
      EXPECT_EQ (qexec_check_stop (thread_p, ctx), NO_ERROR);
      // a function that cannot return an error found no memory for a value
      rtmem_set_no_memory (ctx->heap_id);
      EXPECT_EQ (qexec_check_stop (thread_p, ctx), ER_INTERRUPTED);
    });
  });
}

TEST (Stop, AnErrorFromBelowEndsTheStatement)
{
  register_ops ();
  plan_blob plan = build_plan (op (DROP, op (DROP, op (SPILL, input ()))));
  ASSERT_EQ (plan.validate (), NO_ERROR);
  with_ctx (plan, [&] (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx)
  {
    interrupt_in_spill = true;
    run (thread_p, ctx, NO_STOP, 200, ER_INTERRUPTED, [&]
    {
      const op_state *spiller = reinterpret_cast<const op_state *> (ctx->root->first_child->first_child);
      EXPECT_LT (spiller->batches, 60u);
      EXPECT_EQ (LOG_FIND_CURRENT_TDES (thread_p)->interrupt, 0) << "the list page left the interrupt set";
      EXPECT_EQ (qexec_check_stop (thread_p, ctx), NO_ERROR);
    });
    interrupt_in_spill = false;
  });
}

TEST (Stop, AFailedCloseGivesTheCheckBack)
{
  register_ops ();
  plan_blob plan = build_plan (op (SPILL, input ()));
  ASSERT_EQ (plan.validate (), NO_ERROR);
  with_ctx (plan, [&] (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx)
  {
    fail_close = true;
    run (thread_p, ctx, NO_STOP, 200, NO_ERROR);
    run (thread_p, ctx, TIMEOUT, 0, ER_INTERRUPTED);
    fail_close = false;
  });
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
