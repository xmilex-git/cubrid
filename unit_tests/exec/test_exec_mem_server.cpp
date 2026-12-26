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
 * test_exec_mem_server.cpp - the work memory of a statement against the server's (CBRD-28932)
 *
 * MemServer.AShareThatDropsMakesTheOperatorSpill: an operator that holds rows (hold_*) keeps them all while it has the
 * server for itself; when other operators start and its share drops below what it holds, it writes them to a spill at the
 * next rowset and goes on in its share. Every row comes back in both runs.
 * MemServer.AShareThatComesBackEndsTheSpill: when those others end again, the operator gets more than their short stay had
 * left it and writes nothing out any more.
 * MemServer.EveryEndLeavesTheAccountAtZero: an execution that ends normally, with an error of its spill or by an
 * interrupt leaves no byte in the account of its query, and no temp file.
 * MemServer.AKeptContextRunsAgainAfterAnErrorOrAnInterrupt: a context in the memory of a plan's clone serves one query
 * after another; one that ends in the middle leaves it no work area, no block and no arena chunk, and the next returns
 * every row.
 * MemServer.TwoWorkersCountInOneAccount: what two workers hold, in work buffers, contexts and rowset values, is the sum
 * in the account of their query while they run, and leaves it with them.
 * MemServer.ARefusedBlockEndsTheStatement: over runtime_memory_limit a value of the arena is refused with
 * ER_OUT_OF_VIRTUAL_MEMORY and the limit named, and the release gives everything back.
 */

#include "gtest/gtest.h"

#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_mode_env.hpp"

#include <atomic>
#include <string>
#include <thread>
#include <vector>

#include "exec_mem_mgr.h"
#include "exec_test_hooks.h"
#include "log_impl.h"
#include "object_domain.h"
#include "qexec_ctx.h"
#include "query_manager.h"
#include "rowset.h"
#include "runtime_memory.h"
#include "temp_spill.h"
#include "work_memory.h"
#include "xserver_interface.h"

using namespace exec_test;

namespace
{
  const size_t MB = 1024 * 1024;

  // use_system_malloc (the _mc items of a debug build) takes what the runtime heaps give from malloc and counts nothing
  bool heaps_are_counted ()
  {
#if defined (NDEBUG)
    return true;
#else
    return !prm_get_bool_value (PRM_ID_USE_SYSTEM_MALLOC);
#endif
  }

  // a memory parameter for one test, applied as a change of it by a session is
  class memory_param
  {
    public:
      memory_param (PARAM_ID id, size_t bytes)
	: m_id (id)
	, m_old (prm_get_bigint_value (id))
      {
	set (bytes);
      }
      ~memory_param ()
      {
	set (m_old);
      }

    private:
      void set (UINT64 bytes)
      {
	// as the server does it: a parameter that was not in the conf is no longer at its default (a limit of its own)
	SYSPRM_ASSIGN_VALUE assignment = {};
	assignment.prm_id = m_id;
	assignment.value.bi = bytes;
	sysprm_change_parameter_values (&assignment, false, true);
      }

      PARAM_ID m_id;
      UINT64 m_old;
  };

  // RS_MOCK_CAPTURE as an operator that holds the rows of its child, 8,192 to a block of 64 KB, and returns them
  const uint32_t HOLD_ROWS = 8192;
  const size_t HOLD_BLOCK = HOLD_ROWS * sizeof (int64_t);
  // of a target of 64 MB: the bound is made again only when the number of areas has changed by a quarter
  const size_t SHARE_OF_64 = 64 * MB / 52;
  const size_t HOLD_FLOOR = 512 * 1024;	// one block and the buffers of its spill

  struct hold_state
  {
    ROW_SOURCE_STATE base;
    workmem_area_t area;
    TEMP_SPILL spill;
    int64_t *blocks[1024];
    uint32_t block_cnt;
    uint32_t last_rows;		// in the last block
    uint32_t emitted;		// of the rows in the blocks
    uint32_t spills;
    uint32_t spills_with_others;	// of these, before the others ended
    size_t max_after_drop;	// the most it held at a rowset after others took a share
  };

  std::vector<workmem_area_t> others;	// the operators that start while it runs
  uint32_t others_at_block;		// at its block of this number; 0 for never
  uint32_t others_end_at_block;		// and these end at its block of this number; 0 for its end
  uint32_t interrupt_at_block;		// the session is interrupted there; 0 for never

  void end_others ()
  {
    for (workmem_area_t &other : others)
      {
	workmem_area_release (&other);
      }
    others.clear ();
  }

  int hold_write_out (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, hold_state *s)
  {
    static TP_DOMAIN *domains[1];
    static QFILE_TUPLE_VALUE_TYPE_LIST types;
    ROWSET *rs = s->base.out;
    int error = NO_ERROR;

    if (s->spill.parts == nullptr)
      {
	domains[0] = &tp_Bigint_domain;
	types.type_cnt = 1;
	types.domp = domains;
	error = temp_spill_open (thread_p, &s->spill, ctx->query_id, ctx->heap_id, &types, 1, &s->area);
      }
    for (uint32_t b = 0; b < s->block_cnt && error == NO_ERROR; b++)
      {
	const uint32_t rows = b + 1 < s->block_cnt ? HOLD_ROWS : s->last_rows;
	for (uint32_t first = 0; first < rows && error == NO_ERROR; first += rs->cnt)
	  {
	    rowset_reset (rs);
	    rs->cnt = (uint16_t) std::min<uint32_t> (rs->cap, rows - first);
	    memcpy (rs->cols[0].data, s->blocks[b] + first, rs->cnt * sizeof (int64_t));
	    memset (rs->cols[0].null_bits, 0, (rs->cap + 63) / 64 * sizeof (uint64_t));
	    rowset_mask_fill (rs);
	    error = temp_spill_write_rowset (thread_p, &s->spill, 0, rs);
	  }
      }
    for (uint32_t b = 0; b < s->block_cnt; b++)
      {
	(void) rtmem_free (ctx->heap_id, s->blocks[b]);
	(void) workmem_area_add_used (&s->area, - (int64_t) HOLD_BLOCK);
      }
    s->block_cnt = 0;
    s->spills++;
    return error;
  }

  int hold_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    hold_state *s = reinterpret_cast<hold_state *> (state);
    ROW_SOURCE_STATE *child = state->first_child;
    ROWSET *in = child->out;
    RS_STATUS status;
    uint32_t blocks = 0;
    int error;

    exec_mem_area_acquire (ctx, &s->area, true, HOLD_FLOOR, 32 * MB);
    error = qexec_rs_open (thread_p, ctx, child);
    if (error != NO_ERROR)
      {
	return error;
      }
    s->last_rows = HOLD_ROWS;
    while ((status = child->next_fn (thread_p, ctx, child, in, in->cap)) == RS_MORE)
      {
	if (s->last_rows == HOLD_ROWS && ++blocks == others_at_block)
	  {
	    others.assign (63, {});
	    for (workmem_area_t &other : others)
	      {
		(void) workmem_area_acquire (&other, true, false, 0, 32 * MB, nullptr);
	      }
	  }
	if (s->last_rows == HOLD_ROWS && blocks == others_end_at_block)
	  {
	    end_others ();
	    s->spills_with_others = s->spills;
	  }
	if (s->last_rows == HOLD_ROWS && blocks == interrupt_at_block)
	  {
	    logtb_set_tran_index_interrupt (thread_p, LOG_FIND_THREAD_TRAN_INDEX (thread_p), true);
	  }
	bool more;
	if (s->last_rows == HOLD_ROWS && logtb_is_interrupted (thread_p, true, &more))
	  {
	    er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_INTERRUPTED, 0);
	    return ER_INTERRUPTED;
	  }
	if (!exec_mem_area_has_room (&s->area, s->last_rows == HOLD_ROWS ? HOLD_BLOCK : 0) && s->block_cnt > 0)
	  {
	    error = hold_write_out (thread_p, ctx, s);
	    if (error != NO_ERROR)
	      {
		return error;
	      }
	    s->last_rows = HOLD_ROWS;
	  }
	if (s->last_rows == HOLD_ROWS)
	  {
	    s->blocks[s->block_cnt] = static_cast<int64_t *> (rtmem_alloc (ctx->heap_id, HOLD_BLOCK));
	    if (s->blocks[s->block_cnt] == nullptr)
	      {
		return er_errid ();
	      }
	    s->block_cnt++;
	    s->last_rows = 0;
	    (void) workmem_area_add_used (&s->area, HOLD_BLOCK);
	  }
	EXPECT_EQ (in->cnt, in->cap);	// a block is a whole number of rowsets
	memcpy (s->blocks[s->block_cnt - 1] + s->last_rows, in->cols[0].data, in->cnt * sizeof (int64_t));
	s->last_rows += in->cnt;
	if (!others.empty ())
	  {
	    s->max_after_drop = std::max (s->max_after_drop, s->area.used_bytes);
	  }
      }
    return status == RS_EOF ? qexec_rs_close_pass (thread_p, ctx, child) : er_errid ();
  }

  RS_STATUS hold_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state, ROWSET *out, uint32_t max_rows)
  {
    hold_state *s = reinterpret_cast<hold_state *> (state);
    const uint32_t rows = s->block_cnt == 0 ? 0 : (s->block_cnt - 1) * HOLD_ROWS + s->last_rows;

    rowset_reset (out);
    if (s->spill.parts != nullptr)
      {
	if (temp_spill_read_rowset (thread_p, &s->spill, 0, out, max_rows) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	if (out->cnt > 0)
	  {
	    return RS_MORE;
	  }
      }
    for (; s->emitted < rows && out->cnt < max_rows; s->emitted++, out->cnt++)
      {
	static_cast<int64_t *> (out->cols[0].data)[out->cnt] = s->blocks[s->emitted / HOLD_ROWS][s->emitted % HOLD_ROWS];
	out->cols[0].null_bits[out->cnt / 64] &= ~ ((uint64_t) 1 << (out->cnt % 64));
      }
    rowset_mask_fill (out);
    return out->cnt > 0 ? RS_MORE : RS_EOF;
  }

  void hold_release (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    hold_state *s = reinterpret_cast<hold_state *> (state);

    temp_spill_destroy (thread_p, &s->spill);
    for (; s->block_cnt > 0; s->block_cnt--)
      {
	(void) rtmem_free (ctx->heap_id, s->blocks[s->block_cnt - 1]);
	(void) workmem_area_add_used (&s->area, - (int64_t) HOLD_BLOCK);
      }
    if (s->area.registered)
      {
	EXPECT_EQ (s->area.used_bytes, 0U);
      }
    exec_mem_area_release (ctx, &s->area);
  }

  const ROW_SOURCE_VTABLE hold_vtable = { hold_open, hold_next, nullptr, nullptr, nullptr, hold_release };

  void register_hold ()
  {
    register_mocks ();
    exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &hold_vtable);
    exec_test_set_rs_size (RS_MOCK_CAPTURE, sizeof (hold_state), 0);
  }

  // runs body with a query of the thread's transaction, whose context is attached as an execution attaches it; the
  // account of the query holds nothing after its end
  template <typename Body>
  void with_query (THREAD_ENTRY *thread_p, const Body &body)
  {
    QUERY_ID query_id;
    ASSERT_EQ (bridge_qmgr_add_test_query (thread_p, false, &query_id), NO_ERROR);
    rtmem_query_ctx_t *qctx = qmgr_get_query_ctx (thread_p, query_id);
    ASSERT_NE (qctx, nullptr);
    rtmem_query_account_t *acc = rtmem_qctx_get_account (qctx);
    rtmem_account_ref (acc);
    {
      rtmem_worker_guard guard (thread_p->private_heap_id, acc, qctx);
      body (query_id, qctx);
    }
    EXPECT_EQ (xqmgr_end_query (thread_p, query_id), NO_ERROR);
    EXPECT_EQ (acc->untunable_bytes, 0);
    EXPECT_EQ (acc->tunable_bytes, 0);
    rtmem_account_unref (acc);
  }

  plan_blob hold_plan (uint32_t rows)
  {
    mock_values_spec spec = {};
    spec.rows = rows;
    spec.first_value = 1;
    return build_plan (node (RS_MOCK_CAPTURE, { node (RS_MOCK_VALUES, {}, spec_bytes (spec), mock_out (1024)) }, {},
			     mock_out (1024)));
  }

  // the hold operator over rows numbered rows, up to its end or to the error it is to fail with; its state is left in
  // out before the release. A kept context (of hold_plan (rows)) is used again and stays
  void run_hold (THREAD_ENTRY *thread_p, uint32_t rows, uint32_t drop_at_block, hold_state *out, int error = NO_ERROR,
		 QUERY_EXEC_CTX *kept = nullptr)
  {
    plan_blob plan = hold_plan (rows);
    ASSERT_EQ (plan.validate (), NO_ERROR);

    with_query (thread_p, [&] (QUERY_ID query_id, rtmem_query_ctx_t *qctx)
    {
      QUERY_EXEC_CTX *ctx = kept;
      uint64_t cnt = 0, sum = 0;
      RS_STATUS status;

      if (kept != nullptr)
	{
	  qexec_ctx_reuse_reset (thread_p, rtmem_qctx_to_heap_id (qctx), kept);
	}
      else
	{
	  ASSERT_EQ (qexec_ctx_init (thread_p, rtmem_qctx_to_heap_id (qctx), plan.head (), &ctx), NO_ERROR);
	}
      ctx->query_id = query_id;
      others_at_block = drop_at_block;
      er_clear ();
      status = qexec_rs_open (thread_p, ctx, ctx->root) == NO_ERROR ? RS_MORE : RS_ERROR;
      while (status == RS_MORE
	     && (status = ctx->root->next_fn (thread_p, ctx, ctx->root, ctx->root->out, 1000)) == RS_MORE)
	{
	  for (uint32_t r = 0; r < ctx->root->out->cnt; r++, cnt++)
	    {
	      sum += (uint64_t) mock_row_value (ctx->root->out, r);
	    }
	}
      EXPECT_EQ (status, error == NO_ERROR ? RS_EOF : RS_ERROR) << er_msg ();
      EXPECT_EQ (er_errid (), error) << er_msg ();
      if (error == NO_ERROR)
	{
	  EXPECT_EQ (cnt, rows);
	  EXPECT_EQ (sum, (uint64_t) rows * (rows + 1) / 2);
	}
      *out = *reinterpret_cast<hold_state *> (ctx->root);
      EXPECT_EQ (qexec_ctx_release (thread_p, ctx), NO_ERROR);
      EXPECT_EQ (bridge_qmgr_query_temp_file_count (thread_p, query_id), 0);
      EXPECT_EQ (ctx->live_area_cnt, 0U);
      if (kept == nullptr)
	{
	  qexec_ctx_destroy (thread_p, ctx);
	}
      end_others ();
    });
  }
}

TEST (MemServer, AShareThatDropsMakesTheOperatorSpill)
{
  memory_param target (PRM_ID_RUNTIME_MEMORY_TARGET, 64 * MB);

  register_hold ();
  run_together (1, [&] (THREAD_ENTRY *thread_p, int)
  {
    hold_state alone = {}, crowded = {};

    // 8 MB of rows and a maximum of 32 MB: nothing to spill
    run_hold (thread_p, 1024 * 1024, 0, &alone);
    EXPECT_EQ (alone.spills, 0U);
    EXPECT_EQ (alone.area.used_bytes, 8 * MB);

    // at its 65th block it holds 4 MB, and 63 others start: 1 MB of the target is its share
    run_hold (thread_p, 1024 * 1024, 65, &crowded);
    EXPECT_GE (crowded.spills, 2U);
    EXPECT_LE (crowded.max_after_drop, SHARE_OF_64);
    EXPECT_LE (crowded.area.grant_bytes, SHARE_OF_64);
  });
}

TEST (MemServer, AShareThatComesBackEndsTheSpill)
{
  memory_param target (PRM_ID_RUNTIME_MEMORY_TARGET, 64 * MB);

  register_hold ();
  run_together (1, [&] (THREAD_ENTRY *thread_p, int)
  {
    hold_state end = {};

    // the others start at its 65th block and end at the 90th of 128
    others_end_at_block = 90;
    run_hold (thread_p, 1024 * 1024, 65, &end);
    others_end_at_block = 0;
    EXPECT_GE (end.spills_with_others, 2U);
    EXPECT_EQ (end.spills, end.spills_with_others);
    EXPECT_GE (end.area.used_bytes, 2 * MB);
    EXPECT_GT (end.area.grant_bytes, SHARE_OF_64);
  });
}

TEST (MemServer, EveryEndLeavesTheAccountAtZero)
{
  memory_param target (PRM_ID_RUNTIME_MEMORY_TARGET, 64 * MB);

  register_hold ();
  run_together (1, [&] (THREAD_ENTRY *thread_p, int)
  {
    hold_state end = {};

    run_hold (thread_p, 1024 * 1024, 0, &end);
    run_hold (thread_p, 1024 * 1024, 65, &end);

    // while it writes its first block, with 4 MB in memory, and while it reads the spill back
    exec_test_fail_after (EXEC_TEST_FAIL_SPILL_WRITE, 3000);
    run_hold (thread_p, 1024 * 1024, 65, &end, ER_GENERIC_ERROR);
    exec_test_disarm (EXEC_TEST_FAIL_SPILL_WRITE);
    EXPECT_EQ (end.spills, 1U);
    exec_test_fail_after (EXEC_TEST_FAIL_SPILL_READ, 300000);
    run_hold (thread_p, 1024 * 1024, 65, &end, ER_GENERIC_ERROR);
    exec_test_disarm (EXEC_TEST_FAIL_SPILL_READ);
    EXPECT_GE (end.spills, 2U);

    // before its share drops, with rows in memory only, and after, with a spill too
    interrupt_at_block = 60;
    run_hold (thread_p, 1024 * 1024, 65, &end, ER_INTERRUPTED);
    EXPECT_EQ (end.spills, 0U);
    EXPECT_GE (end.area.used_bytes, 3 * MB);
    interrupt_at_block = 90;
    run_hold (thread_p, 1024 * 1024, 65, &end, ER_INTERRUPTED);
    EXPECT_GE (end.spills, 1U);
    interrupt_at_block = 0;
  });
}

TEST (MemServer, AKeptContextRunsAgainAfterAnErrorOrAnInterrupt)
{
  const uint32_t ROWS = 1024 * 1024;
  memory_param target (PRM_ID_RUNTIME_MEMORY_TARGET, 64 * MB);

  register_hold ();
  plan_blob rows = hold_plan (ROWS);
  ASSERT_EQ (rows.validate (), NO_ERROR);
  plan_blob values = build_plan (node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}),
				       out_of ({ DB_TYPE_VARCHAR }, 4, 256)));
  ASSERT_EQ (values.validate (), NO_ERROR);

  run_together (1, [&] (THREAD_ENTRY *thread_p, int)
  {
    // as xcache_get_clone () makes them
    rtmem_arena_t *arena = rtmem_arena_create (qexec_ctx_block_size (rows.head ()) + qexec_ctx_block_size (values.head ()));
    ASSERT_NE (arena, nullptr);
    QUERY_EXEC_CTX *kept = nullptr, *kept_values = nullptr;
    ASSERT_EQ (qexec_ctx_init (thread_p, rtmem_arena_to_heap_id (arena), rows.head (), &kept), NO_ERROR);
    ASSERT_EQ (qexec_ctx_init (thread_p, rtmem_arena_to_heap_id (arena), values.head (), &kept_values), NO_ERROR);
    rtmem_arena_close (arena);
    const size_t held = rtmem_arena_get_held_bytes (arena);
    hold_state end = {};
    // after each end in the middle: every row, with and without a spill
    const auto runs_well = [&]
    {
      run_hold (thread_p, ROWS, 0, &end, NO_ERROR, kept);
      EXPECT_EQ (end.spills, 0U);
      run_hold (thread_p, ROWS, 65, &end, NO_ERROR, kept);
      EXPECT_GE (end.spills, 2U);
    };

    exec_test_reset_counts ();
    runs_well ();
    exec_test_fail_after (EXEC_TEST_FAIL_SPILL_WRITE, 3000);
    run_hold (thread_p, ROWS, 65, &end, ER_GENERIC_ERROR, kept);
    exec_test_disarm (EXEC_TEST_FAIL_SPILL_WRITE);
    runs_well ();
    exec_test_fail_after (EXEC_TEST_FAIL_SPILL_READ, 300000);
    run_hold (thread_p, ROWS, 65, &end, ER_GENERIC_ERROR, kept);
    exec_test_disarm (EXEC_TEST_FAIL_SPILL_READ);
    runs_well ();
    for (uint32_t block :
	 {
		 60, 90
	 })
      {
	interrupt_at_block = block;
	run_hold (thread_p, ROWS, 65, &end, ER_INTERRUPTED, kept);
	interrupt_at_block = 0;
	EXPECT_GE (end.area.used_bytes + end.spills * MB, MB);
	runs_well ();
      }
    EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_CTX_INIT), 0u);

    // the chunk of a value is of the query that ended: the next query's value comes from its own memory
    for (int query = 0; query < 3; query++)
      {
	with_query (thread_p, [&] (QUERY_ID, rtmem_query_ctx_t *qctx)
	{
	  rtmem_query_account_t *acc = rtmem_qctx_get_account (qctx);
	  qexec_ctx_reuse_reset (thread_p, rtmem_qctx_to_heap_id (qctx), kept_values);
	  void *value = rowset_arena_alloc (&kept_values->root->out->arena, 3 * MB);
	  ASSERT_NE (value, nullptr);
	  memset (value, query, 3 * MB);
	  if (heaps_are_counted ())
	    {
	      EXPECT_GE (rtmem_account_get_used_bytes (acc), 3 * MB);
	    }
	  EXPECT_EQ (qexec_ctx_release (thread_p, kept_values), NO_ERROR);
	  EXPECT_LT (rtmem_account_get_used_bytes (acc), MB);
	});
      }
    EXPECT_EQ (rtmem_arena_get_held_bytes (arena), held);
    rtmem_arena_destroy (arena);
  });
}

TEST (MemServer, TwoWorkersCountInOneAccount)
{
  const int WORKERS = 2;
  std::atomic<int> holding { 0 }, left { 0 };
  std::atomic<bool> checked { false };
  rtmem_query_ctx_t *qctx = rtmem_qctx_create_with_account (0);
  ASSERT_NE (qctx, nullptr);
  rtmem_query_account_t *acc = rtmem_qctx_get_account (qctx);
  rtmem_account_ref (acc);		// it is read after the query's end

  register_mocks ();
  // a slab of 1 MB in each worker's context
  plan_blob plan = build_plan (node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}),
				     out_of ({ DB_TYPE_VARCHAR }, 4, MB)));
  ASSERT_EQ (plan.validate (), NO_ERROR);

  // the third thread looks, as another session does
  run_together (WORKERS + 1, [&] (THREAD_ENTRY *thread_p, int index)
  {
    if (index == WORKERS)
      {
	while (holding.load () < WORKERS)
	  {
	    std::this_thread::yield ();
	  }
	EXPECT_EQ (acc->tunable_bytes, (int64_t) (WORKERS * 2 * MB));
	if (heaps_are_counted ())
	  {
	    EXPECT_GE (rtmem_account_get_used_bytes (acc), WORKERS * (2 + 1 + 3) * MB);
	  }
	checked = true;
	return;
      }

    rtmem_worker_guard guard (thread_p->private_heap_id, acc, qctx);
    QUERY_EXEC_CTX *ctx = nullptr;
    workmem_area_t area = {};
    EXPECT_EQ (qexec_ctx_init (thread_p, rtmem_qctx_to_heap_id (qctx), plan.head (), &ctx), NO_ERROR);
    exec_mem_area_acquire (ctx, &area, false, 0, 8 * MB);
    void *buffer = workmem_buf_alloc (&area, 2 * MB);
    EXPECT_NE (buffer, nullptr);
    EXPECT_NE (rowset_arena_alloc (&ctx->root->out->arena, 3 * MB), nullptr);
    EXPECT_EQ (area.account, acc);
    holding++;
    while (!checked.load ())
      {
	std::this_thread::yield ();
      }
    workmem_buf_free (&area, buffer, 2 * MB);
    exec_mem_area_release (ctx, &area);
    qexec_ctx_destroy (thread_p, ctx);
    left++;
  });

  EXPECT_EQ (left.load (), WORKERS);
  EXPECT_EQ (acc->tunable_bytes, 0);
  EXPECT_LT (rtmem_account_get_used_bytes (acc), MB);
  // a debug build stops here if a worker gave something not back
  rtmem_qctx_destroy (qctx, false);
  EXPECT_EQ (rtmem_account_get_used_bytes (acc), 0U);
  rtmem_account_unref (acc);
}

TEST (MemServer, ARefusedBlockEndsTheStatement)
{
  // the server has one session, that of the test, which the limit may end
  rtmem_set_session_callbacks ([] (int, uint32_t)
  {
    return true;
  }, false);

  register_mocks ();
  plan_blob plan = build_plan (node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}),
				     out_of ({ DB_TYPE_VARCHAR }, 4, 256)));
  ASSERT_EQ (plan.validate (), NO_ERROR);

  run_together (1, [&] (THREAD_ENTRY *thread_p, int)
  {
    with_query (thread_p, [&] (QUERY_ID, rtmem_query_ctx_t *qctx)
    {
      memory_param limit (PRM_ID_RUNTIME_MEMORY_LIMIT, 64 * MB);
      rtmem_query_account_t *acc = rtmem_qctx_get_account (qctx);
      QUERY_EXEC_CTX *ctx = nullptr;
      int values = 0;

      ASSERT_EQ (qexec_ctx_init (thread_p, rtmem_qctx_to_heap_id (qctx), plan.head (), &ctx), NO_ERROR);
      er_clear ();
      // the values of one batch: none is given back before the limit
      while (values < 32 && rowset_arena_alloc (&ctx->root->out->arena, 4 * MB) != nullptr)
	{
	  values++;
	}
      if (heaps_are_counted ())
	{
	  EXPECT_GT (values, 4);
	  EXPECT_LE (values, 16);
	  EXPECT_EQ (er_errid (), ER_OUT_OF_VIRTUAL_MEMORY);
	  EXPECT_NE (std::string (er_msg ()).find ("runtime_memory_limit"), std::string::npos) << er_msg ();
	  EXPECT_TRUE (rtmem_account_must_fail (acc));
	  EXPECT_GE (rtmem_account_get_used_bytes (acc), values * 4 * MB);
	}
      qexec_ctx_destroy (thread_p, ctx);
      EXPECT_LT (rtmem_account_get_used_bytes (acc), MB);
      rtmem_qctx_mark_abnormal (qctx);
      er_clear ();
    });
  });
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
