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
 * test_exec_stmt_const.cpp - the constants of an execution are taken once at its start, and both executors run on
 *			      them (CBRD-28984)
 *
 * qexec_stmt_const_take () takes the time and the unseeded RAND () and DRAND () always, the session's time zone and
 * the server's offset from UTC only when the plan's const_flags ask, and keeps a copy: a later SET TIME ZONE does not
 * change what it took. Under row_source_executor, the context the bridge runs in has the query_id and the constants
 * qexec_execute_query () took, the same ones the legacy evaluator returns as SYS_DATETIME, RAND () and DRAND ().
 */

#include "gtest/gtest.h"

#include "exec_diff.hpp"
#include "exec_server_env.hpp"

#include <cstring>
#include <ctime>

#include "db_date.h"
#include "dbi.h"
#include "qexec_ctx.h"
#include "query_executor.h"
#include "thread_manager.hpp"
#include "tz_support.h"
#include "xasl_plan_blob.h"

using namespace exec_test;

namespace
{
  constexpr unsigned char UNTOUCHED = 0xA5;

  bool untouched (const void *field, size_t size)
  {
    const unsigned char *bytes = static_cast<const unsigned char *> (field);
    for (size_t i = 0; i < size; i++)
      {
	if (bytes[i] != UNTOUCHED)
	  {
	    return false;
	  }
      }
    return true;
  }

  bool same_region (const TZ_REGION &a, const TZ_REGION &b)
  {
    return a.type == b.type && (a.type == TZ_REGION_OFFSET ? a.offset == b.offset : a.zone_id == b.zone_id);
  }

  void run_ok (const char *sql)
  {
    const sql_result result = run_sql (sql);
    ASSERT_EQ (result.error, NO_ERROR) << sql << ": " << er_msg ();
  }

  // what the bridge saw in its context, recorded by recording_next ()
  struct bridge_view
  {
    int runs = 0;
    QUERY_ID query_id = NULL_QUERY_ID;
    QUERY_ID state_query_id = NULL_QUERY_ID;
    STMT_CONST_SNAPSHOT stmt_const;
    VAL_DESCR vd;
    const DB_VALUE *dbvals = nullptr;
    uint32_t dbval_cnt = 0;
    std::vector<std::string> values;	// the bind values, as text
  };
  bridge_view seen;

  RS_STATUS recording_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
			    uint32_t max_rows)
  {
    seen.runs++;
    seen.query_id = ctx->query_id;
    seen.state_query_id = ctx->legacy_xasl_state->query_id;
    seen.stmt_const = ctx->stmt_const;
    seen.vd = ctx->legacy_xasl_state->vd;
    seen.dbvals = ctx->dbvals;
    seen.dbval_cnt = ctx->dbval_cnt;
    seen.values.clear ();
    for (uint32_t i = 0; i < ctx->dbval_cnt; i++)
      {
	seen.values.push_back (value_text (&ctx->dbvals[i]));
      }
    return rs_Legacy_bridge_vtable.default_next (thread_p, ctx, state, max_rows);
  }
}

TEST (StmtConst, TakesTheTimeAndRandAndNothingElseUnasked)
{
  STMT_CONST_SNAPSHOT taken;
  std::memset (&taken, UNTOUCHED, sizeof (taken));
  const time_t before = time (nullptr);
  ASSERT_EQ (qexec_stmt_const_take (thread_get_thread_entry_info (), 0, &taken), NO_ERROR);
  const time_t after = time (nullptr);

  EXPECT_GE ((time_t) taken.sys_epochtime, before);
  EXPECT_LE ((time_t) taken.sys_epochtime, after);
  // sys_datetime is the local time of sys_epochtime
  const time_t epoch = taken.sys_epochtime;
  struct tm local;
  ASSERT_NE (localtime_r (&epoch, &local), nullptr);
  int month, day, year, hour, minute, second, millisecond;
  db_datetime_decode (&taken.sys_datetime, &month, &day, &year, &hour, &minute, &second, &millisecond);
  EXPECT_EQ (year, local.tm_year + 1900);
  EXPECT_EQ (month, local.tm_mon + 1);
  EXPECT_EQ (day, local.tm_mday);
  EXPECT_EQ (hour * 3600 + minute * 60 + second, local.tm_hour * 3600 + local.tm_min * 60 + local.tm_sec);
  EXPECT_TRUE (taken.lrand >= 0 && taken.lrand < (1L << 31)) << taken.lrand;
  EXPECT_TRUE (taken.drand >= 0.0 && taken.drand < 1.0) << taken.drand;

  EXPECT_EQ (taken.taken, 0u);
  EXPECT_TRUE (untouched (&taken.session_tz_region, sizeof (taken.session_tz_region)));
  EXPECT_TRUE (untouched (&taken.sys_tz_offset_mins, sizeof (taken.sys_tz_offset_mins)));
}

TEST (StmtConst, TakesTheZoneAndOffsetWhenAskedAndKeepsThem)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  ASSERT_NO_FATAL_FAILURE (run_ok ("set time zone 'Asia/Seoul'"));
  TZ_REGION seoul;
  tz_get_session_tz_region (&seoul);

  STMT_CONST_SNAPSHOT taken;
  std::memset (&taken, UNTOUCHED, sizeof (taken));
  ASSERT_EQ (qexec_stmt_const_take (thread_p, XASL_PLAN_CONST_ALL, &taken), NO_ERROR);
  EXPECT_EQ (taken.taken, (uint32_t) XASL_PLAN_CONST_ALL);
  EXPECT_TRUE (same_region (taken.session_tz_region, seoul));
  DB_VALUE sys_tz;
  ASSERT_EQ (db_sys_timezone (&sys_tz), NO_ERROR);
  EXPECT_EQ (taken.sys_tz_offset_mins, db_get_int (&sys_tz));

  // a SET TIME ZONE after the start changes the session, not what the execution took
  ASSERT_NO_FATAL_FAILURE (run_ok ("set time zone 'America/New_York'"));
  TZ_REGION new_york;
  tz_get_session_tz_region (&new_york);
  ASSERT_FALSE (same_region (new_york, seoul));
  EXPECT_TRUE (same_region (taken.session_tz_region, seoul));

  // each one alone
  STMT_CONST_SNAPSHOT zone_only;
  std::memset (&zone_only, UNTOUCHED, sizeof (zone_only));
  ASSERT_EQ (qexec_stmt_const_take (thread_p, XASL_PLAN_CONST_SESSION_TZ, &zone_only), NO_ERROR);
  EXPECT_EQ (zone_only.taken, (uint32_t) XASL_PLAN_CONST_SESSION_TZ);
  EXPECT_TRUE (same_region (zone_only.session_tz_region, new_york));
  EXPECT_TRUE (untouched (&zone_only.sys_tz_offset_mins, sizeof (zone_only.sys_tz_offset_mins)));

  STMT_CONST_SNAPSHOT offset_only;
  std::memset (&offset_only, UNTOUCHED, sizeof (offset_only));
  ASSERT_EQ (qexec_stmt_const_take (thread_p, XASL_PLAN_CONST_SYS_TZ_OFFSET, &offset_only), NO_ERROR);
  EXPECT_EQ (offset_only.taken, (uint32_t) XASL_PLAN_CONST_SYS_TZ_OFFSET);
  EXPECT_EQ (offset_only.sys_tz_offset_mins, db_get_int (&sys_tz));
  EXPECT_TRUE (untouched (&offset_only.session_tz_region, sizeof (offset_only.session_tz_region)));

  ASSERT_NO_FATAL_FAILURE (run_ok ("set time zone 'Asia/Seoul'"));
}

// the bridge's context has the execution's query_id and the constants the legacy evaluator returns
TEST (StmtConst, TheBridgeRunsOnTheConstantsTheExecutionTook)
{
  ROW_SOURCE_VTABLE recording = rs_Legacy_bridge_vtable;
  recording.default_next = recording_next;
  exec_test_set_rs_vtable (RS_LEGACY_XASL_BRIDGE, &recording);
  ASSERT_NO_FATAL_FAILURE (run_ok (ARM_ROW_SOURCE_EXECUTOR));

  seen = bridge_view ();
  const sql_result result = run_sql ("select sys_datetime, rand (), drand (), sys_timestamp from db_root");
  exec_test_set_rs_vtable (RS_LEGACY_XASL_BRIDGE, nullptr);
  ASSERT_NO_FATAL_FAILURE (run_ok (ARM_LEGACY_EXECUTOR));

  ASSERT_EQ (result.error, NO_ERROR) << er_msg ();
  ASSERT_EQ (result.rows.size (), 1u);
  ASSERT_EQ (seen.runs, 1);
  EXPECT_NE (seen.query_id, NULL_QUERY_ID);
  EXPECT_EQ (seen.query_id, seen.state_query_id);
  EXPECT_EQ (seen.stmt_const.taken, 0u);
  EXPECT_EQ (seen.stmt_const.sys_datetime.date, seen.vd.sys_datetime.date);
  EXPECT_EQ (seen.stmt_const.sys_datetime.time, seen.vd.sys_datetime.time);
  EXPECT_EQ (seen.stmt_const.sys_epochtime, seen.vd.sys_epochtime);
  EXPECT_EQ (seen.stmt_const.lrand, seen.vd.lrand);
  EXPECT_EQ (seen.stmt_const.drand, seen.vd.drand);

  // what the statement returned is what the context holds
  DB_VALUE v;
  db_make_datetime (&v, &seen.stmt_const.sys_datetime);
  EXPECT_EQ (result.rows[0][0], value_text (&v));
  db_make_int (&v, (int) seen.stmt_const.lrand);
  EXPECT_EQ (result.rows[0][1], value_text (&v));
  db_make_double (&v, seen.stmt_const.drand);
  EXPECT_EQ (result.rows[0][2], value_text (&v));
}

// each execution of a plan has its own bind values in the context, those the legacy evaluator reads
TEST (StmtConst, TheBridgeRunsOnTheBindValuesOfItsExecution)
{
  ROW_SOURCE_VTABLE recording = rs_Legacy_bridge_vtable;
  recording.default_next = recording_next;
  exec_test_set_rs_vtable (RS_LEGACY_XASL_BRIDGE, &recording);
  ASSERT_NO_FATAL_FAILURE (run_ok (ARM_ROW_SOURCE_EXECUTOR));
  ASSERT_NO_FATAL_FAILURE (run_ok ("prepare bound from 'select cast(? as int) + cast(? as int) from db_root'"));

  for (int i = 1; i <= 3; i++)
    {
      seen = bridge_view ();
      const sql_result result = run_sql (("execute bound using " + std::to_string (i) + ", 40").c_str ());
      ASSERT_EQ (result.error, NO_ERROR) << er_msg ();
      ASSERT_EQ (result.rows.size (), 1u);
      EXPECT_EQ (result.rows[0][0], "integer " + std::to_string (40 + i));
      ASSERT_EQ (seen.runs, 1);
      EXPECT_EQ (seen.dbvals, seen.vd.dbval_ptr) << "the caller's values, not a copy";
      EXPECT_EQ (seen.dbval_cnt, (uint32_t) seen.vd.dbval_cnt);
      EXPECT_EQ (seen.values, (std::vector<std::string> { "integer " + std::to_string (i), "integer 40" }));
    }
  exec_test_set_rs_vtable (RS_LEGACY_XASL_BRIDGE, nullptr);
  ASSERT_NO_FATAL_FAILURE (run_ok (ARM_LEGACY_EXECUTOR));
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
