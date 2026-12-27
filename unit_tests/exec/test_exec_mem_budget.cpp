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
 * test_exec_mem_budget.cpp - the work areas and the memory of an execution (CBRD-28932)
 *
 * MemBudgetDefaults: every budget kind takes its ceiling from its existing parameter, with the value set now.
 * MemArea: an operator is granted its maximum and never less than its floor; it has room up to that; a second release, or
 * the release of an area never acquired, changes nothing.
 * MemAreaContext: the operators of an execution give their areas back by qexec_ctx_release, after an error too. The
 * context and the overflow chunks of its arenas are from the heap of the query and counted in the query's account, a
 * chunk until its batch is reset; a context that stays for another execution takes its chunks from the next query.
 */

#include "gtest/gtest.h"

#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"

#include "exec_mem_mgr.h"
#include "qexec_ctx.h"
#include "query_manager.h"
#include "rowset.h"
#include "runtime_memory.h"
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
	status = qexec_rs_next (nullptr, ctx, ctx->root, ctx->root->out->cap);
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

TEST (MemArea, GrantIsTheMaximumAndNeverBelowTheFloor)
{
  QUERY_EXEC_CTX ctx = {};
  workmem_area_t hash = {}, sort = {}, never = {};

  exec_mem_area_acquire (&ctx, &hash, true, 64 * 1024, 1024 * 1024);
  EXPECT_EQ (hash.grant_bytes, 1024U * 1024);
  EXPECT_EQ (hash.floor_bytes, 64U * 1024);
  EXPECT_TRUE (exec_mem_area_has_room (&hash, 1024 * 1024));
  EXPECT_FALSE (exec_mem_area_has_room (&hash, 1024 * 1024 + 1));
  (void) workmem_area_add_used (&hash, 1000 * 1024);
  EXPECT_TRUE (exec_mem_area_has_room (&hash, 0));
  EXPECT_TRUE (exec_mem_area_has_room (&hash, 24 * 1024));
  EXPECT_FALSE (exec_mem_area_has_room (&hash, 24 * 1024 + 1));
  (void) workmem_area_add_used (&hash, -1000 * 1024);
  EXPECT_EQ (hash.used_bytes, 0U);

  // an operator that cannot run with its parameter's value gets what it cannot run without
  exec_mem_area_acquire (&ctx, &sort, true, 2 * 1024 * 1024, 1024 * 1024);
  EXPECT_EQ (sort.grant_bytes, 2U * 1024 * 1024);
  EXPECT_EQ (ctx.live_area_cnt, 2U);

  exec_mem_area_release (&ctx, &hash);
  exec_mem_area_release (&ctx, &hash);
  exec_mem_area_release (&ctx, &never);
  EXPECT_EQ (ctx.live_area_cnt, 1U);
  EXPECT_FALSE (hash.registered);

  // a released area can be acquired again
  exec_mem_area_acquire (&ctx, &hash, true, 0, 4096);
  EXPECT_EQ (hash.grant_bytes, 4096U);
  exec_mem_area_release (&ctx, &hash);
  exec_mem_area_release (&ctx, &sort);
  EXPECT_EQ (ctx.live_area_cnt, 0U);
}

TEST (MemAreaContext, OperatorsGiveAreasBackAtRelease)
{
  mock_values_spec spec = {};
  QUERY_EXEC_CTX *ctx = nullptr;

  register_mocks ();
  spec.area_bytes = 4096;
  // node ids: 0 capture (1 values 3 rows, 2 values 2 rows, 3 values 1 row)
  plan_blob plan = build_plan (capture ({ values (3, spec), values (2, spec), values (1, spec) }));
  ASSERT_EQ (plan.validate (), NO_ERROR);
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);

  // the children open one after another and each keeps its area until the end of the execution
  EXPECT_EQ (pull_all (ctx), RS_EOF);
  EXPECT_EQ (ctx->live_area_cnt, 3U);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->live_area_cnt, 0U);

  // the next execution of the prepared plan acquires them again
  qexec_ctx_reuse_reset (nullptr, 0, ctx);
  EXPECT_EQ (pull_all (ctx), RS_EOF);
  EXPECT_EQ (ctx->live_area_cnt, 3U);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->live_area_cnt, 0U);
  qexec_ctx_destroy (nullptr, ctx);

  // an execution that fails in its second child: the first child's area and the failing one's come back, the third
  // child never opened
  mock_values_spec fails = spec;
  fails.fail_at_row = 2;
  plan = build_plan (capture ({ values (3, spec), values (2, fails), values (1, spec) }));
  ASSERT_EQ (qexec_ctx_init (nullptr, 0, plan.head (), nullptr, &ctx), NO_ERROR);
  EXPECT_EQ (pull_all (ctx), RS_ERROR);
  EXPECT_EQ (ctx->live_area_cnt, 2U);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  EXPECT_EQ (ctx->live_area_cnt, 0U);
  qexec_ctx_destroy (nullptr, ctx);
}

TEST (MemAreaContext, TheQueryCountsTheContextAndItsChunks)
{
  const size_t MB = 1024 * 1024;
  // use_system_malloc (the _mc items of a debug build) counts nothing: the memory check looks for leaks there
#if defined (NDEBUG)
  const bool is_counted = true;
#else
  const bool is_counted = !prm_get_bool_value (PRM_ID_USE_SYSTEM_MALLOC);
#endif
  QUERY_EXEC_CTX *ctx = nullptr;

  register_mocks ();
  // the root's rowset has a slab of 3 MB, which lies in the context's block
  plan_blob plan = build_plan (capture ({ node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}),
					  out_of ({ DB_TYPE_VARCHAR }, 4, 256)) },
					out_of ({ DB_TYPE_VARCHAR }, 4, 3 * MB)));
  ASSERT_EQ (plan.validate (), NO_ERROR);

  rtmem_query_ctx_t *first = rtmem_qctx_create_with_account (0), *second = rtmem_qctx_create_with_account (0);
  ASSERT_TRUE (first != nullptr && second != nullptr);
  rtmem_query_account_t *first_acc = rtmem_qctx_get_account (first), *second_acc = rtmem_qctx_get_account (second);
  auto used = [] (rtmem_query_account_t *acc)
  {
    return rtmem_account_get_used_bytes (acc);
  };

  ASSERT_EQ (qexec_ctx_init (nullptr, rtmem_qctx_to_heap_id (first), plan.head (), nullptr, &ctx), NO_ERROR);
  const size_t with_block = used (first_acc);
  if (is_counted)
    {
      EXPECT_GE (with_block, 3 * MB);
    }

  // past the slab: a chunk for the value, until the batch is reset
  ROWSET *rs = ctx->root->out;
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 2 * MB), nullptr);
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 2 * MB), nullptr);
  ASSERT_NE (rs->arena.overflow, nullptr);
  if (is_counted)
    {
      EXPECT_GE (used (first_acc), with_block + 2 * MB);
    }
  rowset_reset (rs);
  if (is_counted)
    {
      EXPECT_EQ (used (first_acc), with_block);
    }

  // a chunk left at the end of the execution leaves with the release
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 3 * MB + 1), nullptr);
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  if (is_counted)
    {
      EXPECT_EQ (used (first_acc), with_block);
    }

  // the next execution belongs to another query: its chunks count there, the block where it was
  qexec_ctx_reuse_reset (nullptr, rtmem_qctx_to_heap_id (second), ctx);
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 3 * MB + 1), nullptr);
  if (is_counted)
    {
      EXPECT_GE (used (second_acc), 3 * MB);
      EXPECT_EQ (used (first_acc), with_block);
    }
  EXPECT_EQ (qexec_ctx_release (nullptr, ctx), NO_ERROR);
  rtmem_qctx_destroy (second, false);

  qexec_ctx_destroy (nullptr, ctx);
  if (is_counted)
    {
      EXPECT_LT (used (first_acc), MB);
    }
  // a debug build stops here if anything was not given back
  rtmem_qctx_destroy (first, false);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
