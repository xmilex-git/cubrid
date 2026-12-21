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
 * test_exec_harness.cpp - the unit_tests/exec harness checks itself (CBRD-28982)
 *
 * ExecDiff: the differential runner (common/exec_diff.hpp) passes a statement both arms answer alike and reports
 * each kind of difference. Until the executor has a second path, the arms that differ are SQL statements that change
 * what the session returns. ExecTestHooks: each counter of src/query/exec/exec_test_hooks.h goes from 0 to exactly
 * the number of events, and pgbuf_invalidate_all () evicts the pages a test needs evicted.
 */

#include "exec_diff.hpp"
#include "exec_server_env.hpp"

#include "exec_test_hooks.h"
#include "memory_alloc.h"
#include "page_buffer.h"
#include "thread_manager.hpp"

using exec_test::diff_run;

TEST (ExecDiff, SelectOneMatchesOnBothArms)
{
  EXPECT_EQ (diff_run ("SELECT 1", "", "", true), "");
}

TEST (ExecDiff, DifferentValueIsReported)
{
  EXPECT_EQ (diff_run ("SELECT @exec_diff_v", "SET @exec_diff_v = 1", "SET @exec_diff_v = 2", true),
	     "row 0: [integer 1] / [integer 2]");
}

TEST (ExecDiff, DifferentTypeOfEqualValueIsReported)
{
  EXPECT_EQ (diff_run ("SELECT @exec_diff_v", "SET @exec_diff_v = 1", "SET @exec_diff_v = CAST (1 AS BIGINT)", true),
	     "row 0: [integer 1] / [bigint 1]");
}

TEST (ExecDiff, DifferentColumnDomainIsReported)
{
  // the precision of a NUMERIC column shows in no value's text
  EXPECT_EQ (diff_run ("SELECT a FROM exec_diff_c", "CREATE TABLE exec_diff_c (a NUMERIC (10, 2))",
		       "ALTER TABLE exec_diff_c MODIFY a NUMERIC (12, 2)", true),
	     "columns [numeric(10,2,0)] / [numeric(12,2,0)]");
  EXPECT_EQ (exec_test::run_sql ("DROP TABLE exec_diff_c").error, NO_ERROR);
}

TEST (ExecDiff, ErrorCodesAreCompared)
{
  EXPECT_EQ (diff_run ("SELECT * FROM exec_diff_no_such_table", "", "", true), "");
  EXPECT_EQ (diff_run ("SELECT COUNT (*) FROM exec_diff_t", "CREATE TABLE exec_diff_t (a INT)", "DROP TABLE exec_diff_t",
		       true), "error 0 / " + std::to_string (ER_PT_SYNTAX));
}

TEST (ExecDiff, RowOrderCountsOnlyWhenOrdered)
{
  const char *sql = "SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2) t ORDER BY x * @exec_diff_dir";
  EXPECT_EQ (diff_run (sql, "SET @exec_diff_dir = 1", "SET @exec_diff_dir = -1", true),
	     "row 0: [integer 1] / [integer 2]");
  EXPECT_EQ (diff_run (sql, "SET @exec_diff_dir = 1", "SET @exec_diff_dir = -1", false), "");
}

TEST (ExecTestHooks, PrivateAllocCounterCountsEachAllocation)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();

  exec_test_reset_counts ();
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 0u);
  void *ptr = db_private_alloc (thread_p, 64);
  ASSERT_NE (ptr, nullptr);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 1u);
  ptr = db_private_realloc (thread_p, ptr, 128);
  ASSERT_NE (ptr, nullptr);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 2u);
  db_private_free_and_init (thread_p, ptr);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 2u);

  // a realloc of NULL is one allocation, though it reaches db_private_alloc
  ptr = db_private_realloc (thread_p, NULL, 32);
  ASSERT_NE (ptr, nullptr);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 3u);
  db_private_free_and_init (thread_p, ptr);
}

TEST (ExecTestHooks, PageFixCounterCountsEachFix)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  const VPID vpid = { 0, 0 };	// the first page of the first volume

  exec_test_reset_counts ();
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PAGE_FIX), 0u);
  PAGE_PTR page = pgbuf_fix (thread_p, &vpid, OLD_PAGE, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
  ASSERT_NE (page, nullptr);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PAGE_FIX), 1u);
  pgbuf_unfix_and_init (thread_p, page);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PAGE_FIX), 1u);
}

TEST (ExecTestHooks, InvalidateAllEvictsUnfixedPages)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  const VPID vpid = { 0, 0 };

  PAGE_PTR page = pgbuf_fix (thread_p, &vpid, OLD_PAGE, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
  ASSERT_NE (page, nullptr);
  pgbuf_unfix_and_init (thread_p, page);
  page = pgbuf_fix (thread_p, &vpid, OLD_PAGE_IF_IN_BUFFER, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
  ASSERT_NE (page, nullptr) << "the page left the buffer before the eviction";
  pgbuf_unfix_and_init (thread_p, page);

  ASSERT_EQ (pgbuf_invalidate_all (thread_p, NULL_VOLID), NO_ERROR);
  page = pgbuf_fix (thread_p, &vpid, OLD_PAGE_IF_IN_BUFFER, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
  EXPECT_EQ (page, nullptr);
  if (page != nullptr)
    {
      pgbuf_unfix_and_init (thread_p, page);
    }
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new exec_test::ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
