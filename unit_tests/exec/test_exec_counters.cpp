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
 * test_exec_counters.cpp - a statement raises the same statistics on both executors (CBRD-28985)
 *
 * Counters.StatementsRaiseTheSame: every counter of statdump about query execution, sorts and stored procedure calls, after
 * the second run of each statement on each executor (its plan is in the plan cache then, on both). Each statement names the
 * counters it is there for and what they grow by, which is what qexec_ctx.h asks of an operator; ANY is more than 0.
 */

#include "exec_diff.hpp"
#include "exec_server_env.hpp"

#include <map>
#include <string>
#include <vector>

#include "perf_monitor.h"
#include "system_parameter.h"
#include "thread_manager.hpp"
#include "xserver_interface.h"

using namespace exec_test;

namespace
{
  std::vector<PERF_STAT_ID> watched ()
  {
    std::vector<PERF_STAT_ID> ids = { PSTAT_BT_NUM_COVERED, PSTAT_BT_NUM_NONCOVERED, PSTAT_BT_NUM_MULTI_RANGE_OPT };
    for (int id = PSTAT_QM_NUM_SELECTS; id <= PSTAT_QM_NUM_OBJFETCHES; id++)
      {
	ids.push_back ((PERF_STAT_ID) id);
      }
    for (PERF_STAT_ID id :
	 {
		 PSTAT_SORT_NUM_IO_PAGES, PSTAT_SORT_NUM_DATA_PAGES, PSTAT_REGU_NUM_CALL_EVALS, PSTAT_REGU_NUM_FETCHES
	 })
      {
	ids.push_back (id);
      }
    return ids;
  }

  const UINT64 ANY = ~ (UINT64) 0;

  using counts = std::map<PERF_STAT_ID, UINT64>;

  counts read_counts ()
  {
    counts now;
    UINT64 *stats = perfmon_allocate_values ();
    xperfmon_server_copy_stats (thread_get_thread_entry_info (), stats, false);
    for (PERF_STAT_ID id : watched ())
      {
	now[id] = stats[pstat_Metadata[id].start_offset];
      }
    free (stats);
    return now;
  }

  // what the second run of sql adds; its changes are undone
  counts raised_by (const char *arm, const char *sql)
  {
    counts before, after;
    EXPECT_EQ (run_sql (arm).error, NO_ERROR);
    for (int i = 0; i < 2; i++)
      {
	before = read_counts ();
	EXPECT_EQ (run_sql (sql).error, NO_ERROR) << sql << ": " << er_msg ();
	after = read_counts ();
	EXPECT_EQ (db_abort_transaction (), NO_ERROR);
      }
    for (auto &count : after)
      {
	count.second -= before[count.first];
      }
    return after;
  }
}

TEST (Counters, StatementsRaiseTheSame)
{
  for (const char *sql :
       { "CREATE TABLE t (a INT PRIMARY KEY, b INT, s VARCHAR (100), INDEX i_b (b))",
	 "INSERT INTO t SELECT ROWNUM, MOD (ROWNUM, 100), RPAD (CAST (ROWNUM AS VARCHAR), 100, 'x')"
	 " FROM db_class x, db_class y, db_class z LIMIT 5000",
	 "CREATE TABLE u (a INT, c INT)", "INSERT INTO u SELECT a, b FROM t WHERE a <= 500",
	 "UPDATE STATISTICS ON t, u"
       })
    {
      ASSERT_EQ (run_sql (sql).error, NO_ERROR) << sql << ": " << er_msg ();
    }
  ASSERT_EQ (db_commit_transaction (), NO_ERROR);

  const struct
  {
    const char *sql;
    std::map<PERF_STAT_ID, UINT64> grows;
  } statements[] =
  {
    { "SELECT COUNT (*), MAX (s) FROM t WHERE s LIKE '1%'", { { PSTAT_QM_NUM_SELECTS, 1 }, { PSTAT_QM_NUM_SSCANS, 1 } } },
    { "SELECT s FROM t WHERE a = 5", { { PSTAT_QM_NUM_ISCANS, 2 }, { PSTAT_BT_NUM_NONCOVERED, ANY } } },
    { "SELECT a FROM t WHERE a BETWEEN 5 AND 50", { { PSTAT_QM_NUM_ISCANS, 2 }, { PSTAT_BT_NUM_COVERED, ANY } } },
    { "SELECT COUNT (*) FROM (SELECT DISTINCT b FROM t) x", { { PSTAT_QM_NUM_SELECTS, 2 }, { PSTAT_QM_NUM_LSCANS, 1 } } },
    { "SELECT x FROM TABLE ({1, 2, 3}) y (x)", { { PSTAT_QM_NUM_SETSCANS, 1 } } },
    {
      "SELECT /*+ ORDERED USE_NL */ COUNT (t.s) FROM u, t WHERE t.a = u.a AND u.c < 10",
      { { PSTAT_QM_NUM_NLJOINS, 1 }, { PSTAT_QM_NUM_ISCANS, 2 } }
    },
    { "SELECT /*+ USE_MERGE */ COUNT (t.s) FROM t, u WHERE t.a = u.a", { { PSTAT_QM_NUM_MJOINS, 1 } } },
    { "SELECT /*+ USE_HASH */ COUNT (u.a) FROM u, u v WHERE v.c = u.c", { { PSTAT_QM_NUM_HASHJOINS, 1 } } },
    { "SELECT /*+ USE_HASH */ COUNT (x.s) FROM t x, t y WHERE x.s = y.s", { { PSTAT_QM_NUM_HASHJOINS_PARTITIONED, 1 } } },
    { "SELECT a, s FROM t ORDER BY s", { { PSTAT_SORT_NUM_DATA_PAGES, ANY } } },
    {
      // 50 rows, thus 50 executions of the subquery's block
      "SELECT a, (SELECT COUNT (*) FROM u WHERE u.a = t.a + 1) FROM t WHERE b = 3",
      { { PSTAT_QM_NUM_SELECTS, 51 }, { PSTAT_QM_NUM_SSCANS, 50 } }
    },
    { "SELECT a FROM t WHERE b = 1 UNION ALL SELECT a FROM u", { { PSTAT_QM_NUM_SELECTS, 2 } } },
    { "SELECT b, ROW_NUMBER () OVER (ORDER BY s) FROM t", { { PSTAT_QM_NUM_SELECTS, 1 } } },
    { "INSERT INTO u SELECT a, b FROM t WHERE a < 100", { { PSTAT_QM_NUM_INSERTS, 1 } } },
    { "UPDATE t SET b = b + 1 WHERE a < 100", { { PSTAT_QM_NUM_UPDATES, 1 } } },
    { "DELETE FROM u WHERE a < 100", { { PSTAT_QM_NUM_DELETES, 1 } } },
    {
      "MERGE INTO u USING t ON (u.a = t.a) WHEN MATCHED THEN UPDATE SET u.c = 0 WHEN NOT MATCHED THEN INSERT VALUES (t.a, 1)",
      { { PSTAT_QM_NUM_INSERTS, 1 }, { PSTAT_QM_NUM_UPDATES, 1 } }
    },
  };

  const int sort_buffers = prm_get_integer_value (PRM_ID_SR_NBUFFERS);
  const UINT64 hash_bytes = prm_get_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE);
  prm_set_integer_value (PRM_ID_SR_NBUFFERS, 8);
  prm_set_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE, 128 * 1024);
  perfmon_start_watch (thread_get_thread_entry_info ());
  for (const auto &statement : statements)
    {
      counts legacy = raised_by (ARM_LEGACY_EXECUTOR, statement.sql);
      counts row_source = raised_by (ARM_ROW_SOURCE_EXECUTOR, statement.sql);
      for (const auto &count : legacy)
	{
	  EXPECT_EQ (count.second, row_source[count.first]) << pstat_Metadata[count.first].stat_name << ": " << statement.sql;
	}
      for (const auto &grows : statement.grows)
	{
	  EXPECT_TRUE (grows.second == ANY ? legacy[grows.first] > 0 : legacy[grows.first] == grows.second)
	      << pstat_Metadata[grows.first].stat_name << " grew by " << legacy[grows.first] << ": " << statement.sql;
	}
    }
  perfmon_stop_watch (thread_get_thread_entry_info ());
  prm_set_integer_value (PRM_ID_SR_NBUFFERS, sort_buffers);
  prm_set_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE, hash_bytes);
  EXPECT_EQ (run_sql (ARM_LEGACY_EXECUTOR).error, NO_ERROR);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
