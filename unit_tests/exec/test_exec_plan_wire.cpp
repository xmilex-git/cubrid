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
 * test_exec_plan_wire.cpp - the server takes the plan a client sends, keeps it in the plan cache and runs what the
 *			     cache holds (CBRD-28963)
 *
 * SA_MODE has both halves in one process: xasl_plan_compile () makes the bytes, and xqmgr_prepare_query () or
 * xqmgr_prepare_and_execute_query () receives a copy of them, as from the network. A test changes the bytes in
 * between through exec_test_Plan_compiled.
 */

#include "gtest/gtest.h"

#include "exec_diff.hpp"
#include "exec_plan_capture.hpp"
#include "exec_server_env.hpp"

#include <cstdio>
#include <cstdlib>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "compile_context.h"
#include "db_session.h"
#include "dbi.h"
#include "exec_test_hooks.h"
#include "memory_alloc.h"
#include "parse_tree.h"
#include "sha1.h"
#include "system_parameter.h"
#include "thread_manager.hpp"
#include "xasl.h"
#include "xasl_cache.h"
#include "xasl_plan_blob.h"
#include "xasl_plan_compile.h"
#include "xasl_plan_link.h"
#include "xserver_interface.h"

extern unsigned int db_on_server;

using namespace exec_test;

namespace
{
  void must_run (const std::string &sql)
  {
    ASSERT_EQ (run_sql (sql.c_str ()).error, NO_ERROR) << sql << ": " << er_msg ();
  }

  // the client's next plans are damaged before they are sent
  std::function<void (XASL_PLAN_BLOB *)> Damage;
  int Damaged;

  void damage_plan (const XASL_PLAN_BLOB *plan)
  {
    Damage (const_cast<XASL_PLAN_BLOB *> (plan));
    Damaged++;
  }

  void reseal (XASL_PLAN_BLOB *plan)
  {
    plan->checksum = xasl_plan_checksum (plan);
  }

  // a value of the statistics xcache_dump () prints
  long cache_stat (const char *name)
  {
    char *text = nullptr;
    size_t size = 0;
    FILE *fp = open_memstream (&text, &size);
    xcache_dump (thread_get_thread_entry_info (), fp);
    fclose (fp);
    const std::string dump (text, size);
    free (text);
    const size_t at = dump.find (name);
    EXPECT_NE (at, std::string::npos) << name;
    return at == std::string::npos ? -1 : atol (dump.c_str () + at + std::string (name).size ());
  }

  // a prepared statement of the host variables' interface
  class prepared
  {
    public:
      explicit prepared (const std::string &sql)
	: m_sql (sql)
      {
	m_session = db_open_buffer (m_sql.c_str ());
	EXPECT_NE (m_session, nullptr) << er_msg ();
	m_stmt = db_compile_statement (m_session);
	EXPECT_GT (m_stmt, 0) << sql << ": " << er_msg ();
      }
      ~prepared ()
      {
	db_close_session (m_session);
      }
      prepared (const prepared &) = delete;
      prepared &operator= (const prepared &) = delete;

      // executes with values bound; the rows returned or changed, or the error
      int run (std::vector<DB_VALUE> values)
      {
	if (!values.empty ())
	  {
	    EXPECT_EQ (db_push_values (m_session, (int) values.size (), values.data ()), NO_ERROR) << er_msg ();
	  }
	DB_QUERY_RESULT *result = nullptr;
	const int rc = db_execute_and_keep_statement (m_session, m_stmt, &result);
	if (result != nullptr)
	  {
	    db_query_end (result);
	  }
	return rc;
      }

      // the cache entry of the statement's plan, fixed; nullptr when it is not in the cache
      XASL_CACHE_ENTRY *fix_entry () const
      {
	const XASL_ID *xasl_id = m_session->statements[m_stmt - 1]->xasl_id;
	XASL_CACHE_ENTRY *entry = nullptr;
	if (xasl_id != nullptr)
	  {
	    EXPECT_EQ (xcache_find_sha1 (thread_get_thread_entry_info (), &xasl_id->sha1, XASL_CACHE_SEARCH_GENERIC, &entry,
					 nullptr), NO_ERROR);
	  }
	return entry;
      }

    private:
      const std::string m_sql;	// the session compiles it again for values of other types
      DB_SESSION *m_session;
      int m_stmt;
  };

  DB_VALUE int_value (int i)
  {
    DB_VALUE value;
    db_make_int (&value, i);
    return value;
  }

  DB_VALUE string_value (const char *s)
  {
    DB_VALUE value;
    db_make_string (&value, s);
    return value;
  }

  class PlanWire : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	ASSERT_NO_FATAL_FAILURE (must_run ("CREATE TABLE pw_t (a INT PRIMARY KEY, b INT, s VARCHAR (20))"));
	ASSERT_NO_FATAL_FAILURE (must_run ("INSERT INTO pw_t SELECT ROWNUM, MOD (ROWNUM, 7), 'v' || ROWNUM"
					   " FROM db_class x, db_class y LIMIT 1000"));
	ASSERT_NO_FATAL_FAILURE (must_run ("CREATE INDEX pw_i ON pw_t (b)"));
	ASSERT_NO_FATAL_FAILURE (must_run ("UPDATE STATISTICS ON pw_t WITH FULLSCAN"));
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }
      void SetUp () override
      {
	ASSERT_NO_FATAL_FAILURE (must_run (ARM_ROW_SOURCE_EXECUTOR));
      }
      void TearDown () override
      {
	exec_test_Plan_compiled = nullptr;
	EXPECT_EQ (db_abort_transaction (), NO_ERROR);
	must_run (ARM_LEGACY_EXECUTOR);
      }
  };
}

// each damage is one a different check refuses, and both ways a client sends a plan meet it. The length of the bytes
// received and a missing meta are broken in test_exec_plan_blob and test_exec_plan_link: the network layer takes the
// first, and the client itself reads the second before it sends the plan
TEST_F (PlanWire, ADamagedPlanIsAnErrorAndTheNextStatementRuns)
{
  const std::map<std::string, std::function<void (XASL_PLAN_BLOB *)>> damages =
  {
    {
      "checksum mismatch", [] (XASL_PLAN_BLOB *p)
      {
	reinterpret_cast<char *> (p)[p->total_bytes - 1] ^= 1;
      }
    },
    {
      "unknown version", [] (XASL_PLAN_BLOB *p)
      {
	p->version = XASL_PLAN_BLOB_VERSION + 1;
	reseal (p);
      }
    },
    {
      "no root", [] (XASL_PLAN_BLOB *p)
      {
	p->root_off = p->total_bytes;
	reseal (p);
      }
    },
    {
      "segment table out of range", [] (XASL_PLAN_BLOB *p)
      {
	p->seg_desc_off = 0xFFFFFFF8U;
	reseal (p);
      }
    },
    {
      "the bridge's stream out of range", [] (XASL_PLAN_BLOB *p)
      {
	RS_LEGACY_BRIDGE_SPEC *spec = reinterpret_cast<RS_LEGACY_BRIDGE_SPEC *> (reinterpret_cast<char *> (p)
	    + xasl_plan_node (p, p->root_off)->spec_off);
	spec->stream_size = p->total_bytes;
	reseal (p);
      }
    },
    {
      "not one domain", [] (XASL_PLAN_BLOB *p)
      {
	XASL_PLAN_DOMAIN *domain = reinterpret_cast<XASL_PLAN_DOMAIN *> (reinterpret_cast<char *> (p) + p->domain_off);
	domain->size += OR_INT_SIZE;
	reseal (p);
      }
    },
  };

  for (const auto &damage : damages)
    {
      for (int cached = 1; cached >= 0; cached--)
	{
	  SCOPED_TRACE (damage.first + (cached ? " (prepared)" : " (sent)"));
	  const std::string sql = "SELECT a, b FROM pw_t WHERE a < 4";
	  xcache_drop_all (thread_get_thread_entry_info ());
	  const int entries = prm_get_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES);
	  prm_set_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES, cached ? entries : 0);

	  Damage = damage.second;
	  Damaged = 0;
	  exec_test_Plan_compiled = damage_plan;
	  EXPECT_EQ (run_sql (sql.c_str ()).error, ER_QPROC_CORRUPT_PLAN_BLOB);
	  EXPECT_NE (std::string (er_msg ()).find (damage.first), std::string::npos) << er_msg ();
	  EXPECT_EQ (Damaged, 1);

	  exec_test_Plan_compiled = nullptr;
	  const sql_result good = run_sql (sql.c_str ());
	  EXPECT_EQ (good.error, NO_ERROR) << er_msg ();
	  EXPECT_EQ (good.rows.size (), 3u);
	  prm_set_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES, entries);
	}
    }
}

// too short for either, and a plan whose magic is damaged, which looks like an XASL stream: the readers of a stream's
// header would run past the bytes. The client reads its own bytes before it sends them, so these go to the server alone
TEST_F (PlanWire, BytesThatAreNoPlanAndNoStreamAreAnError)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  plan_capture capture;
  ASSERT_NO_FATAL_FAILURE (must_run ("SELECT a FROM pw_t WHERE a < 5"));
  ASSERT_FALSE (capture.plans ().empty ());
  const std::vector<uint64_t> &words = capture.plans ().back ().words;
  std::vector<char> plan (reinterpret_cast<const char *> (words.data ()),
			  reinterpret_cast<const char *> (words.data () + words.size ()));
  plan[0] ^= 1;

  for (const size_t size :
       {
	       (size_t) 1, (size_t) 2, (size_t) 7, (size_t) 8, plan.size ()
       })
    {
      SCOPED_TRACE (size);
      XASL_ID xasl_id;
      XASL_STREAM stream = { &xasl_id, nullptr, nullptr, (int) size, nullptr, nullptr };
      COMPILE_CONTEXT context = {};
      std::string text = "no plan " + std::to_string (size);
      context.sql_hash_text = const_cast<char *> (text.c_str ());
      ASSERT_EQ (SHA1Compute (reinterpret_cast<const unsigned char *> (text.data ()), text.size (), &context.sha1), NO_ERROR);
      stream.buffer = xcache_alloc_block (size);
      ASSERT_NE (stream.buffer, nullptr);
      std::memcpy (stream.buffer, plan.data (), size);

      er_clear ();
      db_on_server++;
      EXPECT_EQ (xqmgr_prepare_query (thread_p, &context, &stream), ER_QPROC_INVALID_XASLNODE);
      xcache_free_stream (&stream);
      QUERY_ID query_id = NULL_QUERY_ID;
      QUERY_FLAG flag = 0;
      er_clear ();
      EXPECT_EQ (xqmgr_prepare_and_execute_query (thread_p, plan.data (), (int) size, &query_id, 0, nullptr, &flag, 0),
		 nullptr);
      EXPECT_EQ (er_errid (), ER_QPROC_INVALID_XASLNODE) << er_msg ();
      db_on_server--;
    }
}

TEST_F (PlanWire, TheCacheKeepsThePlanAsItCame)
{
  plan_capture capture;
  prepared stmt ("SELECT a, s FROM pw_t WHERE b = ? ORDER BY a");
  ASSERT_GE (stmt.run ({ int_value (3) }), 0) << er_msg ();
  ASSERT_FALSE (capture.plans ().empty ());
  const captured_plan &sent = capture.plans ().back ();

  for (int i = 0; i < 50; i++)
    {
      EXPECT_EQ (stmt.run ({ int_value (i % 7) }), i % 7 == 0 ? 142 : 143);
    }
  XASL_CACHE_ENTRY *entry = stmt.fix_entry ();
  ASSERT_NE (entry, nullptr);
  ASSERT_EQ ((size_t) entry->stream.buffer_size, sent.words.size () * sizeof (uint64_t));
  EXPECT_EQ (std::memcmp (entry->stream.buffer, sent.words.data (), entry->stream.buffer_size), 0);
  ASSERT_NE (entry->stream.linked, nullptr);
  // a, s
  EXPECT_EQ (TP_DOMAIN_TYPE (entry->stream.linked->domains[0]), DB_TYPE_INTEGER);
  EXPECT_EQ (TP_DOMAIN_TYPE (entry->stream.linked->domains[1]), DB_TYPE_VARCHAR);
  xcache_unfix (thread_get_thread_entry_info (), entry);
}

// two sessions with different values of the parameter share an entry: what it holds runs, not what the session says
TEST_F (PlanWire, TheEntryPicksTheExecutor)
{
  const char *const arms[] = { ARM_ROW_SOURCE_EXECUTOR, ARM_LEGACY_EXECUTOR };
  for (int made = 0; made < 2; made++)
    {
      const std::string sql = "SELECT COUNT (*) FROM pw_t WHERE b = 2 AND a > " + std::to_string (-1 - made)
			      + " + 0 * ? /*+ made by */";
      SCOPED_TRACE (arms[made]);
      ASSERT_NO_FATAL_FAILURE (must_run (arms[made]));
      prepared stmt (sql + (made ? "" : " "));
      ASSERT_EQ (stmt.run ({ int_value (1) }), 1) << er_msg ();

      ASSERT_NO_FATAL_FAILURE (must_run (arms[1 - made]));
      const long inserts = cache_stat ("Inserts:");
      exec_test_reset_counts ();
      ASSERT_EQ (stmt.run ({ int_value (2) }), 1) << er_msg ();
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_LEGACY_BRIDGE), made == 0 ? 1u : 0u);
      EXPECT_EQ (cache_stat ("Inserts:"), inserts);

      XASL_CACHE_ENTRY *entry = stmt.fix_entry ();
      ASSERT_NE (entry, nullptr);
      EXPECT_EQ (entry->stream.linked != nullptr, made == 0);
      xcache_unfix (thread_get_thread_entry_info (), entry);
    }
}

// what makes a client compile a statement again is in the plan's meta as it was in the XASL stream: on both arms
// the same executions insert the same number of plans
// test_exec_plan_cache_server has no compiler: it runs this plan, which names no class of this database
TEST_F (PlanWire, WritesAPlanForTheServerTests)
{
  const char *path = getenv ("EXEC_PLAN_FILE");
  ASSERT_NE (path, nullptr);
  const plan_capture capture;
  prepared counts ("WITH RECURSIVE r (n) AS (SELECT CAST (? AS INTEGER) UNION ALL SELECT n + 1 + 0 * (1 / (n + 7)) FROM r"
		   " WHERE n + 0 < 20000) SELECT COUNT (*) FROM r");
  EXPECT_EQ (counts.run ({ int_value (19990) }), 1);
  ASSERT_FALSE (capture.plans ().empty ());
  // a constant compared with a column alone would become a second value to bind
  const XASL_PLAN_BLOB *plan = capture.plans ().back ().head ();
  EXPECT_EQ (xasl_plan_meta (plan)->dbval_cnt, 1);
  FILE *file = fopen (path, "wb");
  ASSERT_NE (file, nullptr) << path;
  EXPECT_EQ (fwrite (plan, 1, plan->total_bytes, file), plan->total_bytes);
  EXPECT_EQ (fclose (file), 0);
}

TEST_F (PlanWire, BothArmsCompileAsOften)
{
  struct step
  {
    const char *what;
    std::vector<DB_VALUE> values;
  };
  struct scenario
  {
    const char *sql;
    std::vector<step> steps;
  };
  const std::vector<scenario> scenarios =
  {
    {
      "SELECT a FROM pw_t WHERE b = ? AND s > 'a'",
      {	{ "INT", { int_value (3) } }, { "INT again", { int_value (4) } }, { "VARCHAR", { string_value ("5") } },
	{ "VARCHAR again", { string_value ("6") } }, { "INT after VARCHAR", { int_value (1) } }
      }
    },
    {
      "SELECT a FROM pw_t WHERE b > ? ORDER BY s LIMIT ?",
      {	{ "small", { int_value (1), int_value (5) } }, { "small again", { int_value (1), int_value (6) } },
	{ "large", { int_value (1), int_value (100000) } }, { "small after large", { int_value (2), int_value (3) } }
      }
    },
    {
      "SELECT x.a FROM pw_t x, pw_t y WHERE x.a = y.a AND x.a BETWEEN ? AND ?",
      {	{ "narrow", { int_value (1), int_value (2) } }, { "wide", { int_value (1), int_value (1000) } },
	{ "narrow again", { int_value (3), int_value (4) } }, { "wide again", { int_value (2), int_value (999) } }
      }
    },
  };

  for (const scenario &test : scenarios)
    {
      std::vector<std::string> trail[2];
      const char *const arms[] = { ARM_LEGACY_EXECUTOR, ARM_ROW_SOURCE_EXECUTOR };
      for (int arm = 0; arm < 2; arm++)
	{
	  ASSERT_NO_FATAL_FAILURE (must_run (arms[arm]));
	  xcache_drop_all (thread_get_thread_entry_info ());
	  prepared stmt (test.sql);
	  for (const step &one : test.steps)
	    {
	      const long inserts = cache_stat ("Inserts:"), recompiles = cache_stat ("Recompiles:");
	      const int rows = stmt.run (one.values);
	      trail[arm].push_back (std::string (one.what) + ": rows " + std::to_string (rows) + ", inserts "
				    + std::to_string (cache_stat ("Inserts:") - inserts) + ", recompiles "
				    + std::to_string (cache_stat ("Recompiles:") - recompiles));
	    }
	}
      EXPECT_EQ (trail[0], trail[1]) << test.sql;
    }
}

// the class grows tenfold: the next check of the sizes the plan was made for has it compiled again, on both arms
TEST_F (PlanWire, ATableTenTimesAsLargeIsCompiledForAgain)
{
  const char *const arms[] = { ARM_LEGACY_EXECUTOR, ARM_ROW_SOURCE_EXECUTOR };
  for (int arm = 0; arm < 2; arm++)
    {
      SCOPED_TRACE (arms[arm]);
      ASSERT_NO_FATAL_FAILURE (must_run (arms[arm]));
      ASSERT_NO_FATAL_FAILURE (must_run ("CREATE TABLE pw_g AS SELECT a, b FROM pw_t"));
      ASSERT_NO_FATAL_FAILURE (must_run ("UPDATE STATISTICS ON pw_g WITH FULLSCAN"));
      ASSERT_EQ (db_commit_transaction (), NO_ERROR);

      prepared stmt ("SELECT COUNT (*) FROM pw_g WHERE b >= ?");
      ASSERT_EQ (stmt.run ({ int_value (0) }), 1) << er_msg ();
      auto check_sizes_now = [&stmt] ()
      {
	XASL_CACHE_ENTRY *entry = stmt.fix_entry ();
	ASSERT_NE (entry, nullptr);
	entry->time_last_rt_check = 0;
	xcache_unfix (thread_get_thread_entry_info (), entry);
      };

      const long recompiles = cache_stat ("Recompiles:");
      ASSERT_NO_FATAL_FAILURE (check_sizes_now ());
      ASSERT_EQ (stmt.run ({ int_value (1) }), 1) << er_msg ();
      EXPECT_EQ (cache_stat ("Recompiles:"), recompiles);

      for (int i = 0; i < 9; i++)
	{
	  ASSERT_NO_FATAL_FAILURE (must_run ("INSERT INTO pw_g SELECT a, b FROM pw_t"));
	}
      ASSERT_NO_FATAL_FAILURE (must_run ("UPDATE STATISTICS ON pw_g WITH FULLSCAN"));
      ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      ASSERT_NO_FATAL_FAILURE (check_sizes_now ());
      ASSERT_EQ (stmt.run ({ int_value (0) }), 1) << er_msg ();
      EXPECT_EQ (cache_stat ("Recompiles:"), recompiles + 1);

      XASL_CACHE_ENTRY *entry = stmt.fix_entry ();
      ASSERT_NE (entry, nullptr);
      EXPECT_EQ (entry->stream.linked != nullptr, arm == 1);
      EXPECT_EQ (entry->related_objects[0].nrows, 10000);
      xcache_unfix (thread_get_thread_entry_info (), entry);
      ASSERT_NO_FATAL_FAILURE (must_run ("DROP TABLE pw_g"));
      ASSERT_EQ (db_commit_transaction (), NO_ERROR);
    }
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
