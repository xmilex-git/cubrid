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
 * test_exec_mem_budget.cpp - the work memory budget of the row source executor (CBRD-28932)
 *
 * MemBudgetDefaults: every budget kind takes its ceiling from its existing parameter, with the value set now.
 * MemBudget: a budget's target is opt_bytes and never below min_bytes; should_spill turns on when used_bytes reaches
 * the target and off below it; the execution's handle counts the budgets and their targets and is back to 0 when each
 * is released; a second release, or the release of a budget never acquired, changes nothing.
 * MemBudgetContext: the operators of an execution give their budgets back by qexec_ctx_release, after an error too;
 * the rowset arenas count their slabs and overflow chunks in the context's untunable_bytes, and a chunk leaves it when
 * its batch is reset.
 */

#include "gtest/gtest.h"

#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"

#include "exec_mem_mgr.h"
#include "qexec_ctx.h"
#include "rowset.h"
#include "storage_common.h"
#include "system_parameter.h"

using namespace exec_test;

namespace
{
  // a parameter set for one test, put back when the test ends
  class param_guard
  {
    public:
      param_guard (PARAM_ID id, int64_t value, bool is_bigint)
	: m_id (id)
	, m_bigint (is_bigint)
	, m_old (is_bigint ? prm_get_bigint_value (id) : prm_get_integer_value (id))
      {
	set (value);
      }

      ~param_guard ()
      {
	set (m_old);
      }

    private:
      void set (int64_t value)
      {
	if (m_bigint)
	  {
	    prm_set_bigint_value (m_id, (UINT64) value);
	  }
	else
	  {
	    prm_set_integer_value (m_id, (int) value);
	  }
      }

      PARAM_ID m_id;
      bool m_bigint;
      int64_t m_old;
  };

  // pulls the root of ctx until it ends; the status it ended with
  RS_STATUS pull_all (QUERY_EXEC_CTX *ctx)
  {
    RS_STATUS status;

    if (qexec_rs_open (nullptr, ctx, ctx->root) != NO_ERROR)
      {
	return RS_ERROR;
      }
    do
      {
	status = ctx->root->next_fn (nullptr, ctx, ctx->root, ctx->root->out, ctx->root->out->cap);
      }
    while (status == RS_MORE);
    return status;
  }

  plan_node values (uint32_t rows, mock_values_spec spec)
  {
    spec.rows = rows;
    return node (RS_MOCK_VALUES, {}, spec_bytes (spec), mock_out ());
  }

  plan_node capture (std::vector<plan_node> children, out_shape out = mock_out ())
  {
    return node (RS_MOCK_CAPTURE, std::move (children), {}, std::move (out));
  }
}

// each value differs from every other, so a kind that read another kind's parameter would fail
TEST (MemBudgetDefaults, EachKindReadsItsParameter)
{
  param_guard hash_list (PRM_ID_MAX_HASH_LIST_SCAN_SIZE, 5 * 1024 * 1024, true);
  param_guard agg_hash (PRM_ID_MAX_AGG_HASH_SIZE, 3 * 1024 * 1024, true);
  param_guard sort_pages (PRM_ID_SR_NBUFFERS, 200, false);
  param_guard temp_pages (PRM_ID_TEMP_MEM_BUFFER_PAGES, 7, false);
  param_guard subquery_cache (PRM_ID_MAX_SUBQUERY_CACHE_SIZE, 6 * 1024 * 1024, true);

  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_HASH_JOIN), 5U * 1024 * 1024);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_HASH_AGG), 3U * 1024 * 1024);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_WINDOW), 3U * 1024 * 1024);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_SORT), 200U * DB_PAGESIZE);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_DML_IDX_SORT), 200U * DB_PAGESIZE);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_SET_OP), 200U * DB_PAGESIZE);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_MATERIALIZE), 7U * DB_PAGESIZE);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_PX_EXCHANGE_Q), 7U * DB_PAGESIZE);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_RECURSIVE_WORKQ), 7U * DB_PAGESIZE);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_SUBQUERY_CACHE), 6U * 1024 * 1024);
  EXPECT_EQ (exec_mem_budget_default_bytes (OP_BUDGET_RESULT_CACHE), 6U * 1024 * 1024);
}

TEST (MemBudget, TargetIsOptAndNeverBelowMin)
{
  EXEC_MEM_MGR mgr;
  OP_MEM_BUDGET hash = {}, sort = {}, never = {};

  exec_mem_mgr_init (&mgr);
  exec_mem_budget_acquire (&mgr, &hash, OP_BUDGET_HASH_JOIN, 64 * 1024, 1024 * 1024);
  EXPECT_EQ (hash.target_bytes, 1024U * 1024);
  EXPECT_EQ (hash.min_bytes, 64U * 1024);
  EXPECT_EQ (hash.used_bytes, 0U);
  EXPECT_EQ (hash.kind, (uint32_t) OP_BUDGET_HASH_JOIN);

  // an operator that cannot run with its parameter's value gets what it cannot run without
  exec_mem_budget_acquire (&mgr, &sort, OP_BUDGET_SORT, 2 * 1024 * 1024, 1024 * 1024);
  EXPECT_EQ (sort.target_bytes, 2U * 1024 * 1024);
  EXPECT_EQ (mgr.live_cnt, 2U);
  EXPECT_EQ (mgr.granted_bytes, 3U * 1024 * 1024);

  exec_mem_budget_release (&hash);
  EXPECT_EQ (mgr.live_cnt, 1U);
  EXPECT_EQ (mgr.granted_bytes, 2U * 1024 * 1024);
  exec_mem_budget_release (&hash);
  exec_mem_budget_release (&never);
  EXPECT_EQ (mgr.live_cnt, 1U);
  EXPECT_EQ (mgr.granted_bytes, 2U * 1024 * 1024);

  exec_mem_budget_release (&sort);
  EXPECT_EQ (mgr.live_cnt, 0U);
  EXPECT_EQ (mgr.granted_bytes, 0U);

  // a released budget can be acquired again
  exec_mem_budget_acquire (&mgr, &hash, OP_BUDGET_HASH_AGG, 0, 4096);
  EXPECT_EQ (mgr.granted_bytes, 4096U);
  exec_mem_budget_release (&hash);
  EXPECT_EQ (mgr.granted_bytes, 0U);
}

TEST (MemBudget, ShouldSpillAtTarget)
{
  EXEC_MEM_MGR mgr;
  OP_MEM_BUDGET budget = {};

  exec_mem_mgr_init (&mgr);
  exec_mem_budget_acquire (&mgr, &budget, OP_BUDGET_SORT, 100, 1000);
  EXPECT_FALSE (exec_mem_budget_should_spill (&budget));
  exec_mem_budget_charge (&budget, 999);
  EXPECT_FALSE (exec_mem_budget_should_spill (&budget));
  exec_mem_budget_charge (&budget, 1);
  EXPECT_TRUE (exec_mem_budget_should_spill (&budget));
  exec_mem_budget_charge (&budget, 500);
  EXPECT_TRUE (exec_mem_budget_should_spill (&budget));
  exec_mem_budget_uncharge (&budget, 501);
  EXPECT_FALSE (exec_mem_budget_should_spill (&budget));
  EXPECT_EQ (budget.used_bytes, 999U);
  exec_mem_budget_release (&budget);
}

TEST (MemBudgetContext, OperatorsGiveBudgetsBackAtRelease)
{
  mock_values_spec spec = {};
  QUERY_EXEC_CTX *ctx = nullptr;

  register_mocks ();
  spec.budget_bytes = 4096;
  // node ids: 0 capture (1 values 3 rows, 2 values 2 rows, 3 values 1 row)
  plan_blob plan = build_plan (capture ({ values (3, spec), values (2, spec), values (1, spec) }));
  ASSERT_EQ (plan.validate (), NO_ERROR);
  ASSERT_EQ (qexec_ctx_init (nullptr, plan.head (), &ctx), NO_ERROR);

  // the children open one after another and each keeps its budget until the end of the execution
  EXPECT_EQ (pull_all (ctx), RS_EOF);
  EXPECT_EQ (ctx->mem_mgr.live_cnt, 3U);
  EXPECT_EQ (ctx->mem_mgr.granted_bytes, 3U * 4096);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->mem_mgr.live_cnt, 0U);
  EXPECT_EQ (ctx->mem_mgr.granted_bytes, 0U);

  // the next execution of the prepared plan acquires them again
  qexec_ctx_reuse_reset (nullptr, ctx);
  EXPECT_EQ (pull_all (ctx), RS_EOF);
  EXPECT_EQ (ctx->mem_mgr.granted_bytes, 3U * 4096);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->mem_mgr.granted_bytes, 0U);
  qexec_ctx_destroy (nullptr, ctx);

  // an execution that fails in its second child: the first child's budget and the failing one's come back, the third
  // child never opened
  mock_values_spec fails = spec;
  fails.fail_at_row = 2;
  plan = build_plan (capture ({ values (3, spec), values (2, fails), values (1, spec) }));
  ASSERT_EQ (qexec_ctx_init (nullptr, plan.head (), &ctx), NO_ERROR);
  EXPECT_EQ (pull_all (ctx), RS_ERROR);
  EXPECT_EQ (ctx->mem_mgr.live_cnt, 2U);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->mem_mgr.live_cnt, 0U);
  EXPECT_EQ (ctx->mem_mgr.granted_bytes, 0U);
  qexec_ctx_destroy (nullptr, ctx);
}

TEST (MemBudgetContext, ArenaCountsSlabsAndChunks)
{
  QUERY_EXEC_CTX *ctx = nullptr;

  register_mocks ();
  // two rowsets that can hold strings: slabs of 512 and 256 bytes
  plan_blob plan = build_plan (capture ({ node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}),
					  out_of ({ DB_TYPE_VARCHAR }, 4, 256)) },
					out_of ({ DB_TYPE_VARCHAR }, 4, 512)));
  ASSERT_EQ (plan.validate (), NO_ERROR);
  ASSERT_EQ (qexec_ctx_init (nullptr, plan.head (), &ctx), NO_ERROR);
  EXPECT_EQ (ctx->mem_mgr.untunable_bytes, 768U);

  ROWSET *rs = ctx->root->out;
  ASSERT_EQ (rs->arena.mgr, &ctx->mem_mgr);
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 400), nullptr);
  EXPECT_EQ (ctx->mem_mgr.untunable_bytes, 768U);

  // past the slab: a chunk of at least 16 KB
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 400), nullptr);
  const uint64_t with_chunk = ctx->mem_mgr.untunable_bytes;
  EXPECT_GE (with_chunk, 768U + 16384);
  EXPECT_LE (with_chunk, 768U + 16384 + 64);
  // a value larger than a chunk gets a chunk of its own size
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 1024 * 1024), nullptr);
  EXPECT_GE (ctx->mem_mgr.untunable_bytes, with_chunk + 1024 * 1024);

  rowset_reset (rs);
  EXPECT_EQ (ctx->mem_mgr.untunable_bytes, 768U);

  // chunks of a batch left at the end of the execution leave with the release's reset
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 100 * 1024), nullptr);
  EXPECT_GT (ctx->mem_mgr.untunable_bytes, 768U);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->mem_mgr.untunable_bytes, 768U);
  qexec_ctx_destroy (nullptr, ctx);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
