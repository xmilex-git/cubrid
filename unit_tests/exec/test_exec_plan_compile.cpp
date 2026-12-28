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
 * test_exec_plan_compile.cpp - every statement the client compiles becomes a plan that the server could check and run
 *				(CBRD-28962)
 *
 * Each statement runs with row_source_executor on, once prepared into the plan cache and once with the cache off, so
 * both ways a client sends each kind of statement are compiled: SELECT, INSERT, UPDATE and DELETE each have two, DO
 * has the second only. A MERGE has the first; with the cache off the client reads its rows with SELECTs, and only one
 * into a remote table is sent whole, which needs a second server and is not run here. The test takes the plan from xasl_plan_compile () and checks it, and compares the
 * result with the legacy executor's.
 */

#include "gtest/gtest.h"

#include "exec_diff.hpp"
#include "exec_plan_capture.hpp"
#include "exec_server_env.hpp"

#include <cstdlib>
#include <string>
#include <vector>

#include "db_query.h"
#include "db_session.h"
#include "dbi.h"
#include "object_domain.h"
#include "parse_tree.h"
#include "query_list.h"
#include "system_parameter.h"
#include "xasl_plan_blob.h"
#include "xasl_plan_link.h"

using namespace exec_test;

namespace
{
  void must_run (const std::string &sql)
  {
    ASSERT_EQ (run_sql (sql.c_str ()).error, NO_ERROR) << sql << ": " << er_msg ();
  }

  // max_plan_cache_entries=0 has the client send a statement without preparing it
  class cache_off
  {
    public:
      cache_off () : m_old (prm_get_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES))
      {
	prm_set_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES, 0);
      }
      ~cache_off ()
      {
	prm_set_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES, m_old);
      }

    private:
      int m_old;
  };

  std::string text_of (const TP_DOMAIN *domain)
  {
    return domain_text (domain);
  }

  // the domains of the plan's result columns, as the server links them
  std::vector<TP_DOMAIN *> result_domains (const captured_plan &plan)
  {
    std::vector<TP_DOMAIN *> domains;
    const XASL_PLAN_META *meta = xasl_plan_meta (plan.head ());
    XASL_PLAN_LINKED *linked = nullptr;
    EXPECT_EQ (xasl_plan_link (plan.head (), &linked), NO_ERROR) << er_msg ();
    if (linked == nullptr)
      {
	return domains;
      }
    const uint32_t *columns = reinterpret_cast<const uint32_t *> (plan.at (meta->out_domain_off));
    for (uint32_t i = 0; i < meta->out_col_cnt; i++)
      {
	domains.push_back (linked->domains[columns[i]]);
      }
    xasl_plan_unlink (linked);
    return domains;
  }

  // runs sql on the row source executor; the plan it ran (a statement may be compiled again before it runs), and the domains of its result's list file
  void run_compiled (const char *sql, captured_plan &plan, std::vector<TP_DOMAIN *> &list_domains)
  {
    SCOPED_TRACE (sql);
    plan_capture capture;
    DB_SESSION *session = db_open_buffer (sql);
    ASSERT_NE (session, nullptr) << er_msg ();
    const int stmt = db_compile_statement (session);
    DB_QUERY_RESULT *result = nullptr;
    const int rc = stmt > 0 ? db_execute_and_keep_statement (session, stmt, &result) : stmt;
    EXPECT_GE (rc, 0) << er_msg ();
    if (result != nullptr)
      {
	if (result->type == T_SELECT)
	  {
	    const QFILE_TUPLE_VALUE_TYPE_LIST &types = result->res.s.cursor_id.list_id.type_list;
	    list_domains.assign (types.domp, types.domp + types.type_cnt);
	  }
	db_query_end (result);
      }
    db_close_session (session);
    ASSERT_FALSE (capture.plans ().empty ());
    plan = capture.plans ().back ();
  }

  void expect_bridge_plan (const char *sql, const captured_plan &plan)
  {
    SCOPED_TRACE (sql);
    EXPECT_EQ (xasl_plan_validate (plan.head (), plan.head ()->total_bytes), NO_ERROR) << er_msg ();
    EXPECT_EQ (plan.head ()->node_cnt, 1u);
    EXPECT_EQ (plan.root ()->type, (uint32_t) RS_LEGACY_XASL_BRIDGE);
    EXPECT_FALSE (plan.stream ().empty ());
    ASSERT_NE (xasl_plan_meta (plan.head ()), nullptr);
    EXPECT_EQ (xasl_plan_meta (plan.head ())->const_flags, 0u);
  }

  void expect_list_domains (const char *sql, const captured_plan &plan, const std::vector<TP_DOMAIN *> &list_domains)
  {
    SCOPED_TRACE (sql);
    const std::vector<TP_DOMAIN *> domains = result_domains (plan);
    ASSERT_EQ (domains.size (), list_domains.size ());
    for (size_t i = 0; i < domains.size (); i++)
      {
	EXPECT_TRUE (tp_domain_match (domains[i], list_domains[i], TP_EXACT_MATCH))
	    << "column " << i << ": " << text_of (domains[i]) << " / " << text_of (list_domains[i]);
      }
  }

  class PlanCompile : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	ASSERT_NO_FATAL_FAILURE (must_run ("CREATE TABLE pc_t (a INT PRIMARY KEY, b INT, n NUMERIC (12, 3), s VARCHAR (10),"
					   " c CHAR (4), e ENUM ('x', 'y'), dt DATETIME, st SET (INT), v BIT VARYING (16))"));
	ASSERT_NO_FATAL_FAILURE (must_run ("INSERT INTO pc_t SELECT ROWNUM, MOD (ROWNUM, 3), ROWNUM / 8, 'v' || ROWNUM, 'c',"
					   " MOD (ROWNUM, 2) + 1, DATETIME'2026-12-22 10:00:00', {1, 2}, X'0f' FROM db_class LIMIT 12"));
	ASSERT_NO_FATAL_FAILURE (must_run ("CREATE TABLE pc_u (a INT, c BIGINT, p INT)"));
	ASSERT_NO_FATAL_FAILURE (must_run ("INSERT INTO pc_u VALUES (1, 10, NULL), (2, 20, 1), (3, 21, 1), (40, 40, 2)"));
	ASSERT_NO_FATAL_FAILURE (must_run ("CREATE TABLE pc_x (a INT) DONT_REUSE_OID"));
	ASSERT_NO_FATAL_FAILURE (must_run ("CREATE TABLE pc_y (a INT) DONT_REUSE_OID"));
	ASSERT_NO_FATAL_FAILURE (must_run ("INSERT INTO pc_x VALUES (1)"));
	ASSERT_NO_FATAL_FAILURE (must_run ("INSERT INTO pc_y VALUES (2)"));
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }
      void SetUp () override
      {
	ASSERT_NO_FATAL_FAILURE (must_run (ARM_ROW_SOURCE_EXECUTOR));
      }
      void TearDown () override
      {
	EXPECT_EQ (db_abort_transaction (), NO_ERROR);
	must_run (ARM_LEGACY_EXECUTOR);
      }
  };

  const char *const QUERIES[] =
  {
    "SELECT 1, 2.5, 'x', NULL",
    "SELECT * FROM pc_t ORDER BY a",
    "SELECT a FROM pc_t WHERE a > 3 ORDER BY b, a",	// b is a hidden column of the sort
    "SELECT /*+ RECOMPILE */ x.a, y.c, x.a + y.c FROM pc_t x, pc_u y WHERE x.a = y.a ORDER BY 1",
    "SELECT x.s, y.c FROM pc_t x LEFT OUTER JOIN pc_u y ON x.a = y.a ORDER BY 1, 2",
    "SELECT b, COUNT (*), SUM (n), AVG (a) FROM pc_t GROUP BY b WITH ROLLUP",
    "SELECT COUNT (*), MAX (s), SUM (n) FROM pc_t",
    "SELECT a, ROW_NUMBER () OVER (PARTITION BY b ORDER BY a), SUM (n) OVER (ORDER BY a) FROM pc_t ORDER BY a",
    "SELECT a, UPPER (s) || c FROM pc_t ORDER BY b, a LIMIT 5",
    "SELECT a, NULL FROM pc_t WHERE a < 3 UNION ALL SELECT pc_u.c, s FROM pc_t, pc_u WHERE pc_t.a = pc_u.a",
    "SELECT s, n FROM pc_t UNION ALL SELECT CAST ('w' AS VARCHAR (20)), CAST (1 AS NUMERIC (20, 1)) FROM pc_t",
    "SELECT CAST ('w' AS VARCHAR (20)), 'x' FROM pc_t UNION ALL SELECT s, e FROM pc_t",
    "SELECT a, s FROM pc_t INTERSECT SELECT a, 'v1' FROM pc_u",
    "SELECT pc_x FROM pc_x",
    "SELECT pc_x FROM pc_x UNION ALL SELECT pc_y FROM pc_y",	// objects of two classes
    "WITH RECURSIVE r (n, t) AS (SELECT 1, 'a' UNION ALL SELECT n + 1, t FROM r WHERE n < 5) SELECT n, t FROM r",
    "SELECT a, LEVEL FROM pc_u START WITH p IS NULL CONNECT BY PRIOR a = p ORDER BY a",
    "SELECT a, (SELECT MAX (c) FROM pc_u WHERE pc_u.a = pc_t.a) FROM pc_t ORDER BY a",
  };

  const char *const UPDATES[] =
  {
    "INSERT INTO pc_u VALUES (100, 100, NULL), (101, 101, NULL)",
    "INSERT INTO pc_u SELECT a, a, b FROM pc_t WHERE b = 1",
    "UPDATE pc_t SET b = b + 1, s = 'z' WHERE a > 2",
    "DELETE FROM pc_u WHERE a > 2",
  };

  const char *const MERGE =
	  "MERGE INTO pc_u u USING pc_t t ON (u.a = t.a) WHEN MATCHED THEN UPDATE SET c = t.b"
	  " WHEN NOT MATCHED THEN INSERT VALUES (t.a, 0, NULL)";
}

TEST_F (PlanCompile, EveryQueryBecomesAPlanWithTheDomainsOfItsList)
{
  for (const char *sql : QUERIES)
    {
      captured_plan plan;
      std::vector<TP_DOMAIN *> list_domains;
      ASSERT_NO_FATAL_FAILURE (run_compiled (sql, plan, list_domains));
      expect_bridge_plan (sql, plan);
      EXPECT_FALSE (list_domains.empty ()) << sql;
      expect_list_domains (sql, plan, list_domains);

      cache_off off;
      captured_plan sent;
      std::vector<TP_DOMAIN *> sent_domains;
      ASSERT_NO_FATAL_FAILURE (run_compiled (sql, sent, sent_domains));
      expect_bridge_plan (sql, sent);
      expect_list_domains (sql, sent, sent_domains);
    }
}

TEST_F (PlanCompile, EveryUpdateBecomesAPlanWithoutResultColumns)
{
  for (const char *sql : UPDATES)
    {
      for (int cached = 1; cached >= 0; cached--)
	{
	  captured_plan plan;
	  std::vector<TP_DOMAIN *> list_domains;
	  if (cached)
	    {
	      ASSERT_NO_FATAL_FAILURE (run_compiled (sql, plan, list_domains));
	    }
	  else
	    {
	      cache_off off;
	      ASSERT_NO_FATAL_FAILURE (run_compiled (sql, plan, list_domains));
	    }
	  ASSERT_EQ (db_abort_transaction (), NO_ERROR);
	  expect_bridge_plan (sql, plan);
	  EXPECT_EQ (xasl_plan_meta (plan.head ())->out_col_cnt, 0u) << sql;
	  EXPECT_GE (xasl_plan_meta (plan.head ())->class_cnt, 1u) << sql;
	}
    }

  captured_plan plan;
  std::vector<TP_DOMAIN *> list_domains;
  ASSERT_NO_FATAL_FAILURE (run_compiled (MERGE, plan, list_domains));
  ASSERT_EQ (db_abort_transaction (), NO_ERROR);
  expect_bridge_plan (MERGE, plan);
  EXPECT_EQ (xasl_plan_meta (plan.head ())->out_col_cnt, 0u);
  EXPECT_EQ (xasl_plan_meta (plan.head ())->class_cnt, 2u);

  ASSERT_NO_FATAL_FAILURE (run_compiled ("DO 1 + 2", plan, list_domains));
  expect_bridge_plan ("DO 1 + 2", plan);
}

TEST_F (PlanCompile, EveryPlanOfABridgeSaysWhy)
{
  const struct
  {
    const char *sql, *why;
  } cases[] =
  {
    { "SELECT a, s FROM pc_t WHERE b = 1", "a sequential scan" },
    { "SELECT 1", "a sequential scan" },	// of dual
    { "SELECT s FROM pc_t WHERE a = 3", "an index scan" },
    { "SELECT /*+ USE_NL */ x.b, y.c FROM pc_t x, pc_u y WHERE x.b = y.p", "a nested loop join" },
    { "SELECT /*+ USE_HASH */ x.b, y.c FROM pc_t x, pc_u y WHERE x.b = y.p", "a hash join" },
    { "SELECT /*+ USE_MERGE */ x.b, y.c FROM pc_t x, pc_u y WHERE x.b = y.p", "a merge join" },
    { "SELECT /*+ USE_MERGE */ x.b, y.c FROM pc_t x, pc_u y WHERE x.b = y.p ORDER BY y.c", "a merge join" },
    { "SELECT /*+ ORDERED USE_IDX */ y.c, x.s FROM pc_u y, pc_t x WHERE x.a = y.a", "a nested loop join over an index" },
    { "SELECT s FROM pc_t ORDER BY s", "ORDER BY" },
    { "SELECT a FROM pc_t WHERE a > 0 ORDER BY a", "ORDER BY" },	// in the order of the index
    { "SELECT s FROM pc_t LIMIT 3", "LIMIT or ROWNUM" },
    { "SELECT s FROM pc_t WHERE ROWNUM < 3", "LIMIT or ROWNUM" },
    { "SELECT ROWNUM, s FROM pc_t", "LIMIT or ROWNUM" },
    { "SELECT DISTINCT b FROM pc_t", "DISTINCT" },
    { "SELECT b, SUM (a) FROM pc_t GROUP BY b", "GROUP BY" },
    { "SELECT SUM (a) FROM pc_t", "an aggregate without GROUP BY" },
    { "SELECT a, SUM (a) OVER (PARTITION BY b) FROM pc_t", "a window function" },
    { "SELECT s FROM pc_t WHERE b = (SELECT MAX (c) FROM pc_u)", "a subquery" },
    { "SELECT s FROM pc_t WHERE b > (SELECT MAX (c) FROM pc_u WHERE pc_u.a = pc_t.a)", "a subquery" },
    { "SELECT a FROM pc_u START WITH p IS NULL CONNECT BY PRIOR a = p", "CONNECT BY" },
    { "SELECT a FROM pc_u FOR UPDATE", "rows that are locked or changed" },
    { "SELECT a FROM pc_t UNION ALL SELECT a FROM pc_u", "a set operation" },
    { "SHOW TABLES", nullptr },	// whatever it is written into, it says something
    { "INSERT INTO pc_u VALUES (100, 100, NULL)", "a statement that is no query block" },
    { "DO 1 + 2", "a statement that is no query block" },
  };

  for (const auto &one : cases)
    {
      SCOPED_TRACE (one.sql);
      for (int cached = 1; cached >= 0; cached--)
	{
	  captured_plan plan;
	  std::vector<TP_DOMAIN *> list_domains;
	  if (cached)
	    {
	      ASSERT_NO_FATAL_FAILURE (run_compiled (one.sql, plan, list_domains));
	    }
	  else
	    {
	      cache_off off;
	      ASSERT_NO_FATAL_FAILURE (run_compiled (one.sql, plan, list_domains));
	    }
	  ASSERT_EQ (db_abort_transaction (), NO_ERROR);
	  ASSERT_EQ (plan.root ()->type, (uint32_t) RS_LEGACY_XASL_BRIDGE);
	  ASSERT_NE (plan.root ()->access_off, XASL_PLAN_NULL_OFF);
	  if (one.why != nullptr)
	    {
	      EXPECT_STREQ (plan.at (plan.root ()->access_off), one.why);
	    }
	}
    }
}

TEST_F (PlanCompile, BothExecutorsReturnTheSame)
{
  std::vector<const char *> statements (std::begin (QUERIES), std::end (QUERIES));
  statements.insert (statements.end (), std::begin (UPDATES), std::end (UPDATES));
  statements.push_back (MERGE);
  for (const char *sql : statements)
    {
      for (int cached = 1; cached >= 0; cached--)
	{
	  sql_result results[2];
	  const char *const arms[] = { ARM_LEGACY_EXECUTOR, ARM_ROW_SOURCE_EXECUTOR };
	  for (int i = 0; i < 2; i++)
	    {
	      ASSERT_NO_FATAL_FAILURE (must_run (arms[i]));
	      if (cached)
		{
		  results[i] = run_sql (sql);
		}
	      else
		{
		  cache_off off;
		  results[i] = run_sql (sql);
		}
	      ASSERT_EQ (db_abort_transaction (), NO_ERROR);
	    }
	  EXPECT_EQ (results[0].error, NO_ERROR) << sql;
	  EXPECT_EQ (diff (results[0], results[1], false), "") << sql << (cached ? " (cached)" : " (sent)");
	}
    }
}

TEST_F (PlanCompile, NoPlanWithTheParameterOff)
{
  plan_capture capture;
  ASSERT_NO_FATAL_FAILURE (must_run (ARM_LEGACY_EXECUTOR));
  EXPECT_EQ (run_sql ("SELECT /*+ RECOMPILE */ a FROM pc_t WHERE a = 5").error, NO_ERROR);
  EXPECT_EQ (capture.plans ().size (), 0u);

  ASSERT_NO_FATAL_FAILURE (must_run (ARM_ROW_SOURCE_EXECUTOR));
  EXPECT_EQ (run_sql ("SELECT /*+ RECOMPILE */ a FROM pc_t WHERE a = 5").error, NO_ERROR);
  EXPECT_EQ (capture.plans ().size (), 1u);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
