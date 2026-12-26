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
 * test_exec_legacy_bridge.cpp - a statement run on the row source executor, where it runs under
 *				 RS_LEGACY_XASL_BRIDGE, returns what the legacy executor returns (CBRD-28930)
 *
 * Every statement runs once after each arm of exec_diff.hpp. The bridge counter proves which executor ran it: the
 * legacy arm never reaches the bridge, the row source arm reaches it for every execution.
 */

#include "exec_diff.hpp"
#include "exec_server_env.hpp"

#include "exec_test_hooks.h"

#include <vector>

using namespace exec_test;

namespace
{
  struct arm_run
  {
    sql_result result;
    uint64_t bridge_runs;
  };

  arm_run run_after (const char *arm, const char *sql)
  {
    arm_run run;
    EXPECT_EQ (run_sql (arm).error, NO_ERROR) << arm;
    exec_test_reset_counts ();
    run.result = run_sql (sql);
    run.bridge_runs = exec_test_get_count (EXEC_TEST_COUNTER_LEGACY_BRIDGE);
    return run;
  }

  // runs sql on both executors and checks the results match and the bridge ran on the row source arm only
  void expect_same (const char *sql, bool ordered = true)
  {
    const arm_run legacy = run_after (ARM_LEGACY_EXECUTOR, sql);
    const arm_run bridged = run_after (ARM_ROW_SOURCE_EXECUTOR, sql);
    EXPECT_EQ (diff (legacy.result, bridged.result, ordered), "") << sql;
    EXPECT_EQ (legacy.bridge_runs, 0u) << sql;
    EXPECT_GE (bridged.bridge_runs, 1u) << sql;
  }

  void must_run (const char *sql)
  {
    ASSERT_EQ (run_sql (sql).error, NO_ERROR) << sql;
  }

  class LegacyBridge : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	must_run ("CREATE TABLE rs_t (a INT PRIMARY KEY, b INT, s VARCHAR (10))");
	must_run ("INSERT INTO rs_t VALUES (1, 1, 'v1'), (2, 2, 'v2'), (3, 0, 'v3'), (4, 1, 'v4'), (5, 2, 'v5'),"
		  " (6, 0, 'v6'), (7, 1, 'v7'), (8, 2, 'v8'), (9, 0, 'v9'), (10, 1, NULL)");
	must_run ("CREATE TABLE rs_u (a INT, c INT)");
	must_run ("INSERT INTO rs_u VALUES (1, 10), (2, 20), (2, 21), (4, 40), (11, 110)");
	must_run ("CREATE TABLE rs_v (a INT)");
	must_run (ARM_LEGACY_EXECUTOR);
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }

      void TearDown () override
      {
	must_run (ARM_LEGACY_EXECUTOR);
      }
  };
}

TEST_F (LegacyBridge, QueriesReturnTheSameRows)
{
  expect_same ("SELECT a, b, s FROM rs_t ORDER BY a");
  expect_same ("SELECT COUNT (*), SUM (b), MAX (s), MIN (a) FROM rs_t");
  expect_same ("SELECT b, COUNT (*), GROUP_CONCAT (a ORDER BY a) FROM rs_t GROUP BY b ORDER BY b");
  expect_same ("SELECT x.a, y.c FROM rs_t x, rs_u y WHERE x.a = y.a ORDER BY 1, 2");
  expect_same ("SELECT x.a, y.c FROM rs_t x LEFT OUTER JOIN rs_u y ON x.a = y.a ORDER BY 1, 2");
  expect_same ("SELECT a FROM rs_t WHERE b IN (SELECT c / 10 FROM rs_u) ORDER BY a");
  expect_same ("SELECT a, (SELECT MAX (c) FROM rs_u WHERE rs_u.a = rs_t.a) FROM rs_t ORDER BY a");
  expect_same ("SELECT a FROM rs_t UNION ALL SELECT a FROM rs_u", false);
  expect_same ("SELECT a FROM rs_t INTERSECT SELECT a FROM rs_u", false);
  expect_same ("WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 5) SELECT n FROM r ORDER BY n");
  expect_same ("SELECT a, ROW_NUMBER () OVER (PARTITION BY b ORDER BY a DESC) FROM rs_t ORDER BY a");
  expect_same ("SELECT a FROM rs_t ORDER BY a DESC LIMIT 3");
  expect_same ("SELECT a FROM rs_t WHERE a > 100");
  expect_same ("SELECT DISTINCT b FROM rs_t ORDER BY b");
}

TEST_F (LegacyBridge, ErrorsAreTheSame)
{
  // the string of row 1 is not a number: the conversion fails while the query runs
  expect_same ("SELECT CAST (s AS INTEGER) FROM rs_t");
  expect_same ("SELECT a FROM rs_t WHERE a = (SELECT a FROM rs_u)");
}

TEST_F (LegacyBridge, PreparedStatementsReturnTheSameRows)
{
  // a prepared statement keeps the executor it was prepared for, so each arm prepares its own
  std::vector<arm_run> runs[2];
  for (int row_source = 0; row_source < 2; row_source++)
    {
      const char *const arm = row_source ? ARM_ROW_SOURCE_EXECUTOR : ARM_LEGACY_EXECUTOR;
      must_run (arm);
      must_run ("PREPARE rs_p FROM 'SELECT a, b FROM rs_t WHERE a > ? ORDER BY a'");
      for (const char *execute :
	   { "EXECUTE rs_p USING 3", "EXECUTE rs_p USING 8", "EXECUTE rs_p USING 3"
	   })
	{
	  runs[row_source].push_back (run_after (arm, execute));
	  EXPECT_EQ (runs[row_source].back ().bridge_runs, row_source ? 1u : 0u) << execute;
	}
      must_run ("DEALLOCATE PREPARE rs_p");
    }
  for (size_t i = 0; i < runs[0].size (); i++)
    {
      EXPECT_EQ (diff (runs[0][i].result, runs[1][i].result, true), "") << i;
    }
}

TEST_F (LegacyBridge, DmlChangesTheSameRows)
{
  // 4 rows per arm
  expect_same ("INSERT INTO rs_v SELECT a FROM rs_t WHERE b = 1");
  // each arm negates every row, so both change 8 and the rows end as they began
  expect_same ("UPDATE rs_v SET a = -a");
  expect_same ("SELECT a FROM rs_v ORDER BY a");
  // each arm deletes one of the two copies of 4
  expect_same ("DELETE FROM rs_v WHERE a = 4 LIMIT 1");
  expect_same ("SELECT a FROM rs_v ORDER BY a");
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
