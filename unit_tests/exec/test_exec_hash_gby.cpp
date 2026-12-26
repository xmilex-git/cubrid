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
 * test_exec_hash_gby.cpp - a hash GROUP BY whose work area is given less and more again while its table takes rows
 *			    (CBRD-28932)
 *
 * HashGby.ResultsStayWhenTheShareFalls: other work areas come and go while the table grows, so it gives work buffers back
 * again and again, in the page batch and in the row path; the rows are those of the same statement left alone.
 * HashGby.AnErrorWhileItShrinksLeavesNothing: a group that cannot be written out while buffers go back ends the
 * statement with that error; no work buffer is left, and the next statement returns its rows.
 */

#include "exec_diff.hpp"
#include "exec_server_env.hpp"

#include <vector>

#include "exec_test_hooks.h"
#include "runtime_memory.h"
#include "system_parameter.h"
#include "work_memory.h"

using namespace exec_test;

namespace
{
  const size_t MB = 1024 * 1024;

  std::vector<workmem_area_t> others;
  int falls;

  void end_others ()
  {
    for (workmem_area_t &other : others)
      {
	workmem_area_release (&other);
      }
    others.clear ();
  }

  uint64_t work_buffer_bytes ()
  {
    RTMEM_HELD_BYTES held;
    rtmem_get_held_bytes (&held);
    return held.work_buffer;
  }

  // others start when the table has work buffers of 1.75 MB, which leaves it 1.2 MB or less, and end when it has given back
  void others_start (size_t held)
  {
    if (others.empty () && held >= 7 * MB / 4)
      {
	others.assign (12 + falls++ % 3 * 6, {});
	for (workmem_area_t &other : others)
	  {
	    (void) workmem_area_acquire (&other, true, false, 0, 16 * MB, nullptr);
	  }
      }
  }

  // each second time while a row is in the row path, whose group is in the newest buffer
  void at_groups (size_t held)
  {
    if (falls % 2 == 0)
      {
	others_start (held);
      }
  }

  void at_ask (size_t held)
  {
    if (!others.empty () && held < 3 * MB / 2)
      {
	end_others ();
      }
    else if (falls % 2 == 1)
      {
	others_start (held);
      }
  }

  sql_result run_with_others (const char *sql)
  {
    falls = 0;
    exec_test_set_call (EXEC_TEST_CALL_HASH_GBY_GROUPS, at_groups);
    exec_test_set_call (EXEC_TEST_CALL_HASH_GBY_ASK, at_ask);
    const sql_result result = run_sql (sql);
    exec_test_set_call (EXEC_TEST_CALL_HASH_GBY_GROUPS, nullptr);
    exec_test_set_call (EXEC_TEST_CALL_HASH_GBY_ASK, nullptr);
    end_others ();
    return result;
  }

  void must_run (const char *sql)
  {
    ASSERT_EQ (run_sql (sql).error, NO_ERROR) << sql;
  }

  const char *STATEMENTS[] =
  {
    // the page batch, whose key index names the groups
    "SELECT k, COUNT (*), MAX (v), SUM (v) FROM hg_t GROUP BY k",
    "SELECT s, COUNT (*), MIN (v) FROM hg_t GROUP BY s",
    // a value that grows beside its group
    "SELECT k, COUNT (*), MAX (s), MIN (s) FROM hg_t GROUP BY k",
    // the row path, with keys outside of the blocks
    "SELECT CONCAT (REPEAT ('x', 200), k) kk, COUNT (*), SUM (v) FROM hg_t GROUP BY kk",
    // with the first row of each group
    "SELECT k + 1, COUNT (*), SUM (v) FROM hg_t GROUP BY k + 1 HAVING COUNT (*) > 1",
  };

  class HashGby : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	must_run ("CREATE TABLE hg_d (i INT)");
	must_run ("INSERT INTO hg_d VALUES (0), (1), (2), (3), (4), (5), (6), (7), (8), (9)");
	must_run ("CREATE TABLE hg_t (k INT, v INT, s VARCHAR (100))");
	// two rows of three are of a few groups, so that the table is not given up for its many groups
	must_run ("INSERT INTO hg_t SELECT IF (MOD (n, 3) = 0, MOD (n * 7, 18000), MOD (n, 300)), n,"
		  " CONCAT ('group ', IF (MOD (n, 3) = 0, MOD (n * 7, 16500), MOD (n, 200)), REPEAT ('z', 40))"
		  " FROM (SELECT a.i + b.i * 10 + c.i * 100 + d.i * 1000 + e.i * 10000 n"
		  " FROM hg_d a, hg_d b, hg_d c, hg_d d, hg_d e) x");
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
	set_target (16 * MB);
      }
      static void TearDownTestSuite ()
      {
	set_target (0);
      }
      static void set_target (UINT64 bytes)
      {
	SYSPRM_ASSIGN_VALUE assignment = {};
	assignment.prm_id = PRM_ID_RUNTIME_MEMORY_TARGET;
	assignment.value.bi = bytes;
	sysprm_change_parameter_values (&assignment, false, true);
      }
  };
}

TEST_F (HashGby, ResultsStayWhenTheShareFalls)
{
  for (const char *sql : STATEMENTS)
    {
      exec_test_reset_counts ();
      const sql_result alone = run_sql (sql);
      EXPECT_EQ (alone.error, NO_ERROR);
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_HASH_GBY_SHRINK), 0U) << sql;
      exec_test_reset_counts ();
      const sql_result with_others = run_with_others (sql);
      EXPECT_GE (exec_test_get_count (EXEC_TEST_COUNTER_HASH_GBY_SHRINK), 2U) << falls << " falls: " << sql;
      EXPECT_EQ (diff (alone, with_others, false), "") << sql;
    }
}

TEST_F (HashGby, AnErrorWhileItShrinksLeavesNothing)
{
  for (const char *sql : STATEMENTS)
    {
      const sql_result alone = run_sql (sql);
      const uint64_t before = work_buffer_bytes ();
      exec_test_reset_counts ();
      exec_test_fail_after (EXEC_TEST_FAIL_HASH_GBY_EVICT, 500);
      const sql_result failed = run_with_others (sql);
      exec_test_disarm (EXEC_TEST_FAIL_HASH_GBY_EVICT);
      EXPECT_EQ (failed.error, ER_GENERIC_ERROR) << sql;
      EXPECT_GE (exec_test_get_count (EXEC_TEST_COUNTER_HASH_GBY_SHRINK), 1U) << sql;
      EXPECT_LE (work_buffer_bytes (), before) << sql;
      EXPECT_EQ (diff (alone, run_sql (sql), false), "") << sql;
    }
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
