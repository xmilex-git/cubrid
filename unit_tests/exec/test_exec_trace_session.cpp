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
 * test_exec_trace_session.cpp - what SHOW TRACE gets from an execution of row sources (CBRD-28964)
 *
 * A thread of an in-process server has a session, runs a plan of mock row sources as the server runs a statement, and reads
 * the trace back as SHOW TRACE does.
 */

#include "gtest/gtest.h"

#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_query.hpp"
#include "exec_server_mode_env.hpp"

#include <string>

#include "connection_sr.h"
#include "dbtype.h"
#include "object_primitive.h"
#include "qexec_ctx.h"
#include "qexec_trace.h"
#include "session.h"
#include "system_parameter.h"

using namespace exec_test;

namespace
{
  std::string shown (THREAD_ENTRY *thread_p)
  {
    DB_VALUE value;
    db_make_null (&value);
    EXPECT_EQ (session_get_trace_stats (thread_p, &value), NO_ERROR);
    const std::string text = db_value_is_null (&value) ? "" : std::string (db_get_string (&value),
			     (size_t) db_get_string_size (&value));
    pr_clear_value (&value);
    return text;
  }

  // a statement: the plan is run to its end, on every way out in the order that qexec_ctx.h and qexec_trace.h ask for
  void run_statement (THREAD_ENTRY *thread_p, plan_blob &plan)
  {
    with_query (thread_p, [&] (QUERY_ID, rtmem_query_ctx_t *query)
    {
      QUERY_EXEC_CTX *ctx = nullptr;
      ASSERT_EQ (qexec_ctx_init (thread_p, rtmem_qctx_to_heap_id (query), plan.head (), nullptr, &ctx), NO_ERROR);
      qexec_ctx_enter (thread_p, ctx);
      EXPECT_EQ (qexec_trace_begin (thread_p, ctx), NO_ERROR);
      RS_STATUS status = qexec_rs_open (thread_p, ctx, ctx->root) == NO_ERROR ? RS_MORE : RS_ERROR;
      while (status == RS_MORE)
	{
	  status = qexec_rs_next (thread_p, ctx, ctx->root, 64);
	}
      (void) qexec_ctx_release (thread_p, ctx);
      qexec_trace_to_session (thread_p, ctx);
      qexec_trace_end (ctx);
      qexec_ctx_leave (thread_p, ctx);
      qexec_ctx_destroy (thread_p, ctx);
    });
  }

  plan_blob values_plan (uint32_t rows, uint32_t fail_at_row = 0)
  {
    mock_values_spec spec = {};
    spec.rows = rows;
    spec.fail_at_row = fail_at_row;
    return build_plan (node (RS_MOCK_VALUES, {}, spec_bytes (spec), mock_out (64)));
  }
}

TEST (TraceSession, ShowTraceGetsTheTraceOfTheLastStatement)
{
  register_mocks ();
  plan_blob plan = values_plan (100), failing = values_plan (100, 70);
  run_together (1, [&] (THREAD_ENTRY *thread_p, int)
  {
    CSS_CONN_ENTRY *const conn = css_make_conn (INVALID_SOCKET);	// of no client
    CSS_CONN_ENTRY *const old_conn = thread_p->conn_entry;
    SESSION_ID id;
    char secret[SESSION_SECRET_SIZE];

    ASSERT_NE (conn, nullptr);
    css_insert_into_active_conn_list (conn);
    thread_p->conn_entry = conn;
    ASSERT_EQ (session_state_create (thread_p, &id, secret), NO_ERROR);
    thread_p->on_trace = true;
    EXPECT_EQ (shown (thread_p), "");

    // the texts of a statement of the row executor before it do not stay
    char before[] = "of the statement before";
    EXPECT_EQ (session_set_trace_plan_detail (thread_p, before), NO_ERROR);
    EXPECT_EQ (session_set_trace_stats (thread_p, before, QUERY_TRACE_TEXT), NO_ERROR);
    before[0] = 'O';		// the session has a copy
    EXPECT_NE (shown (thread_p).find ("Trace Statistics:\nof the statement before"), std::string::npos);

    thread_p->trace_format = QUERY_TRACE_TEXT;
    run_statement (thread_p, plan);
    std::string text = shown (thread_p);
    EXPECT_EQ (text.find ("\nTrace Statistics:\n------"), 0u) << text;
    EXPECT_NE (text.find ("|   1 |  MOCK VALUES     |      |      1 |    100 |"), std::string::npos) << text;
    EXPECT_EQ (text.find ("before"), std::string::npos) << text;

    // one that ends with an error has a trace too
    run_statement (thread_p, failing);
    text = shown (thread_p);
    EXPECT_NE (text.find ("|   1 |  MOCK VALUES     |      |      1 |     64 |"), std::string::npos) << text;
    er_clear ();

    thread_p->trace_format = QUERY_TRACE_JSON;
    run_statement (thread_p, plan);
    text = shown (thread_p);
    EXPECT_NE (text.find ("\"Trace Statistics\""), std::string::npos) << text;
    EXPECT_NE (text.find ("\"operation\": \"SELECT STATEMENT\""), std::string::npos) << text;
    EXPECT_NE (text.find ("\"a_rows\": 100"), std::string::npos) << text;

    // off: the trace of the last one stays
    thread_p->on_trace = false;
    run_statement (thread_p, failing);
    EXPECT_EQ (shown (thread_p), text);
    er_clear ();

    EXPECT_EQ (session_state_destroy (thread_p, id, false), NO_ERROR);
    thread_p->conn_entry = old_conn;
    css_free_conn (conn);
  });
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
