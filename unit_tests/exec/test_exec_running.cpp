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
 * test_exec_running.cpp - the node that a thread runs: right inside each call, put back after it, and the thread that has
 *			   left an execution knows nothing of it (CBRD-28964)
 */

#include "gtest/gtest.h"

#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_query.hpp"
#include "exec_server_mode_env.hpp"

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <string>

#include "qexec_ctx.h"

using namespace exec_test;

namespace
{
  // what each function of a node saw as the running node: "<kind><node_id>:<running node_id>"; capitals: after its child
  thread_local std::string seen;
  // runs once in the next of a leaf, and may set what the next one runs
  thread_local std::function<void (THREAD_ENTRY *)> inside_leaf;

  void see (char kind, const QUERY_EXEC_CTX *ctx, const ROW_SOURCE_STATE *state)
  {
    seen += (seen.empty () ? "" : " ") + std::string (1, kind) + std::to_string (state->plan->node_id) + ":"
	    + (ctx->running != nullptr ? std::to_string (ctx->running->plan->node_id) : "-");
  }

  int see_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    int error = NO_ERROR;

    see ('o', ctx, state);
    if (state->first_child != nullptr)
      {
	error = qexec_rs_open (thread_p, ctx, state->first_child);
	see ('O', ctx, state);
      }
    else if (mock_values_spec_of (ctx, state)->fail_open != 0)
      {
	error = mock_fail ();
      }
    return error;
  }

  RS_STATUS see_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    RS_STATUS status = RS_EOF;

    see ('n', ctx, state);
    rowset_reset (state->out);
    if (state->first_child != nullptr)
      {
	status = qexec_rs_next (thread_p, ctx, state->first_child, max_rows);
	see ('N', ctx, state);
      }
    else if (inside_leaf)
      {
	std::function<void (THREAD_ENTRY *)> body;
	body.swap (inside_leaf);
	body (thread_p);
      }
    else if (mock_values_spec_of (ctx, state)->fail_at_row != 0)
      {
	(void) mock_fail ();
	status = RS_ERROR;
      }
    return status;
  }

  int see_close (THREAD_ENTRY *, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    see ('c', ctx, state);
    return NO_ERROR;
  }

  void see_release (THREAD_ENTRY *, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    see ('x', ctx, state);
  }

  const ROW_SOURCE_VTABLE see_vtable = { see_open, see_next, see_close, see_release, &qexec_No_trace };

  // node 1 below node 0
  plan_blob two_nodes (uint32_t fail_open = 0, uint32_t fail_next = 0)
  {
    mock_values_spec spec = {};
    spec.fail_open = fail_open;
    spec.fail_at_row = fail_next;
    return build_plan (node (RS_MOCK_CAPTURE, { node (RS_MOCK_VALUES, {}, spec_bytes (spec), mock_out ()) }, {},
			     mock_out ()));
  }

  RS_STATUS run_pass (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx)
  {
    RS_STATUS status = qexec_rs_open (thread_p, ctx, ctx->root) == NO_ERROR ? RS_MORE : RS_ERROR;

    while (status == RS_MORE)
      {
	status = qexec_rs_next (thread_p, ctx, ctx->root, 1);
      }
    return status;
  }

  // body on a thread of the server that is in no execution, before and after it
  void on_a_thread (const std::function<void (THREAD_ENTRY *)> &body)
  {
    run_together (1, [&] (THREAD_ENTRY *thread_p, int)
    {
      EXPECT_EQ (thread_p->exec_ctx, nullptr);
      seen.clear ();
      body (thread_p);
      EXPECT_EQ (thread_p->exec_ctx, nullptr);
    });
  }

  class RunningNode : public ::testing::Test
  {
    protected:
      void SetUp () override
      {
	register_mocks ();
	exec_test_set_rs_vtable (RS_MOCK_VALUES, &see_vtable);
	exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &see_vtable);
      }
  };
}

TEST_F (RunningNode, IsRightInsideEachCallAndPutBackAfterIt)
{
  plan_blob plan = two_nodes ();
  on_a_thread ([&] (THREAD_ENTRY *thread_p)
  {
    QUERY_EXEC_CTX *ctx = nullptr;
    ASSERT_EQ (qexec_ctx_init (thread_p, 0, plan.head (), nullptr, &ctx), NO_ERROR);
    qexec_ctx_enter (thread_p, ctx);
    EXPECT_EQ (thread_p->exec_ctx, ctx);
    EXPECT_EQ (run_pass (thread_p, ctx), RS_EOF);
    EXPECT_EQ (ctx->running, nullptr);
    EXPECT_EQ (qexec_ctx_release (thread_p, ctx), NO_ERROR);
    EXPECT_EQ (thread_p->exec_ctx, ctx);
    EXPECT_EQ (seen, "o0:0 o1:1 O0:0 n0:0 n1:1 N0:0 c0:0 c1:1 x1:1 x0:0");
    qexec_ctx_leave (thread_p, ctx);
    qexec_ctx_destroy (thread_p, ctx);
  });
}

TEST_F (RunningNode, IsPutBackAfterAnErrorInOpenAndInNext)
{
  const struct
  {
    uint32_t fail_open, fail_next;
    const char *seen;
  } cases[] =
  {
    { 1, 0, "o0:0 o1:1 O0:0" },		// ends before the first next
    { 0, 1, "o0:0 o1:1 O0:0 n0:0 n1:1 N0:0" },
  };
  for (const auto &c : cases)
    {
      plan_blob plan = two_nodes (c.fail_open, c.fail_next);
      on_a_thread ([&] (THREAD_ENTRY *thread_p)
      {
	QUERY_EXEC_CTX *ctx = nullptr;
	ASSERT_EQ (qexec_ctx_init (thread_p, 0, plan.head (), nullptr, &ctx), NO_ERROR);
	qexec_ctx_enter (thread_p, ctx);
	EXPECT_EQ (run_pass (thread_p, ctx), RS_ERROR);
	EXPECT_EQ (ctx->running, nullptr);
	EXPECT_EQ (seen, c.seen);
	seen.clear ();
	EXPECT_EQ (qexec_ctx_release (thread_p, ctx), NO_ERROR);
	EXPECT_EQ (seen, "c0:0 c1:1 x1:1 x0:0");
	qexec_ctx_leave (thread_p, ctx);
	qexec_ctx_destroy (thread_p, ctx);
	er_clear ();
      });
    }
}

TEST_F (RunningNode, OfTheOuterStatementStaysBelowANestedOne)
{
  plan_blob outer_plan = two_nodes ();
  plan_blob inner_plan = two_nodes (0, 1);
  on_a_thread ([&] (THREAD_ENTRY *thread_p)
  {
    QUERY_EXEC_CTX *outer = nullptr, *inner = nullptr;
    ASSERT_EQ (qexec_ctx_init (thread_p, 0, outer_plan.head (), nullptr, &outer), NO_ERROR);
    ASSERT_EQ (qexec_ctx_init (thread_p, 0, inner_plan.head (), nullptr, &inner), NO_ERROR);
    outer->query_id = 7;
    inner->query_id = 8;
    std::string text;
    inside_leaf = [&] (THREAD_ENTRY *t)
    {
      qexec_ctx_enter (t, inner);
      EXPECT_EQ (inner->outer, outer);
      EXPECT_EQ (qexec_rs_open (t, inner, inner->root), NO_ERROR);
      inside_leaf = [&] (THREAD_ENTRY *)
      {
	// what a crash here would print
	char *buffer = nullptr;
	size_t size = 0;
	FILE *fp = open_memstream (&buffer, &size);
	qexec_print_running (fp);
	fclose (fp);
	text = buffer;
	(free) (buffer);
      };
      EXPECT_EQ (qexec_rs_next (t, inner, inner->root, 1), RS_EOF);
      EXPECT_EQ (qexec_ctx_release (t, inner), NO_ERROR);
      qexec_ctx_leave (t, inner);
      EXPECT_EQ (t->exec_ctx, outer);
      EXPECT_EQ (outer->running, outer->root->first_child);
    };
    qexec_ctx_enter (thread_p, outer);
    EXPECT_EQ (run_pass (thread_p, outer), RS_EOF);
    EXPECT_EQ (outer->running, nullptr);
    qexec_ctx_leave (thread_p, outer);
    EXPECT_EQ (text, "\nrunning node: query_id 8, 2 MOCK VALUES < 1 CAPTURE\n"
	       "\nbelow the execution: query_id 7, 2 MOCK VALUES < 1 CAPTURE\n");
    qexec_ctx_destroy (thread_p, inner);
    qexec_ctx_destroy (thread_p, outer);
  });
}

// an execution that one thread ran and another goes on with, ends or uses again, as the FETCH of a cursor and a context
// that stays with its plan do
TEST_F (RunningNode, AnExecutionThatGoesToAnotherThreadLeavesNothingAtTheFirst)
{
  plan_blob plan = two_nodes ();
  QUERY_EXEC_CTX *ctx = nullptr;

  on_a_thread ([&] (THREAD_ENTRY *thread_p)
  {
    ASSERT_EQ (qexec_ctx_init (thread_p, 0, plan.head (), nullptr, &ctx), NO_ERROR);
    qexec_ctx_enter (thread_p, ctx);
    EXPECT_EQ (qexec_rs_open (thread_p, ctx, ctx->root), NO_ERROR);
    qexec_ctx_leave (thread_p, ctx);
  });
  ASSERT_NE (ctx, nullptr);
  EXPECT_FALSE (ctx->entered);

  on_a_thread ([&] (THREAD_ENTRY *thread_p)
  {
    qexec_ctx_enter (thread_p, ctx);
    EXPECT_EQ (qexec_rs_next (thread_p, ctx, ctx->root, 1), RS_EOF);
    EXPECT_EQ (seen, "n0:0 n1:1 N0:0");
    qexec_ctx_leave (thread_p, ctx);
  });

  // the end on a third one, which was never in it: the release enters and leaves
  on_a_thread ([&] (THREAD_ENTRY *thread_p)
  {
    qexec_ctx_reuse_reset (thread_p, 0, ctx);
    EXPECT_EQ (seen, "c0:0 c1:1 x1:1 x0:0");
    EXPECT_FALSE (ctx->entered);
    qexec_ctx_enter (thread_p, ctx);
    EXPECT_EQ (run_pass (thread_p, ctx), RS_EOF);
    qexec_ctx_leave (thread_p, ctx);
  });

  on_a_thread ([&] (THREAD_ENTRY *thread_p)
  {
    qexec_ctx_destroy (thread_p, ctx);
    EXPECT_EQ (seen, "c0:0 c1:1 x1:1 x0:0");
  });
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
