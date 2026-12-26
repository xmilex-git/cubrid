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
 * test_exec_plan_cache_server.cpp - many threads of a server register, use, invalidate and evict plans in the plan
 *				     cache: one plan of a statement stays, a plan in use is never touched, and every plan
 *				     and link table is freed exactly once (CBRD-28963)
 *
 * What was freed shows in the pool the cache takes its memory from: at the end it holds what it held at the start. A
 * block given back twice breaks the pool, or malloc's checks in the _mc items. The plans carry bytes that are not an
 * XASL tree, so they are looked up and read here, not executed. PlanCacheClone runs a real one, which the compiler of
 * test_exec_plan_wire wrote.
 */

#include "gtest/gtest.h"

#include "exec_pool_count.hpp"
#include "exec_server_mode_env.hpp"

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "compile_context.h"
#include "dbtype.h"
#include "exec_test_hooks.h"
#include "list_file.h"
#include "log_impl.h"
#include "object_domain.h"
#include "object_representation.h"
#include "object_primitive.h"
#include "qexec_ctx.h"
#include "qfile_tuple_layout.h"
#include "query_manager.h"
#include "sha1.h"
#include "xasl.h"
#include "xasl_blob_builder.h"
#include "xasl_cache.h"
#include "xasl_plan_blob.h"
#include "xasl_plan_link.h"
#include "xserver_interface.h"

namespace
{
  constexpr uint32_t TABLE_DOMAINS = 37;
}

using namespace exec_test;

namespace
{
  const OID CLASS_OID = { 7000, 7, 7 };	// a class no catalog has: only its OID is compared

  // a plan over stream_size bytes, which locks CLASS_OID
  std::vector<char> make_plan (size_t stream_size)
  {
    XASL_BLOB_BUILDER builder;
    XASL_PLAN_BLOB *built = nullptr;
    const std::vector<char> stream (stream_size, 's');
    RS_LEGACY_BRIDGE_SPEC spec;
    const int lock = IS_LOCK, tcard = XASL_CLASS_NO_TCARD;
    XASL_PLAN_META_SRC meta = {};

    xasl_blob_builder_init (&builder);
    spec.stream_off = xasl_blob_builder_put (&builder, stream.data (), stream.size ());
    spec.stream_size = (uint32_t) stream.size ();
    (void) xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_LEGACY_XASL_BRIDGE, &spec, nullptr);
    for (uint32_t i = 0; i < TABLE_DOMAINS; i++)
      {
	(void) xasl_blob_builder_domain (&builder, tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, i + 1, 0, nullptr, 0));
      }
    meta.class_cnt = 1;
    meta.class_oids = &CLASS_OID;
    meta.class_locks = &lock;
    meta.tcards = &tcard;
    EXPECT_EQ (xasl_blob_builder_finish (&builder, &meta, &built), NO_ERROR) << er_msg ();
    const std::vector<char> bytes (reinterpret_cast<char *> (built), reinterpret_cast<char *> (built) + built->total_bytes);
    db_private_free (nullptr, built);
    return bytes;
  }

  // what sqmgr_prepare_query () gives the cache: a plan of its own, checked and linked
  struct received
  {
    XASL_ID xasl_id;
    XASL_STREAM stream;
    COMPILE_CONTEXT context;
    std::string text;

    received (const std::vector<char> &plan, const std::string &statement, bool recompile)
      : text (statement)
    {
      std::memset (&stream, 0, sizeof (stream));
      std::memset (&context, 0, sizeof (context));
      XASL_ID_SET_NULL (&xasl_id);
      stream.xasl_id = &xasl_id;
      stream.buffer_size = (int) plan.size ();
      stream.buffer = xcache_alloc_block (plan.size ());
      std::memcpy (stream.buffer, plan.data (), plan.size ());
      context.sql_hash_text = const_cast<char *> (text.c_str ());
      context.recompile_xasl = recompile;
      EXPECT_EQ (SHA1Compute (reinterpret_cast<const unsigned char *> (text.data ()), text.size (), &context.sha1), NO_ERROR);
      EXPECT_EQ (xasl_plan_accept (xasl_plan_of (stream.buffer), plan.size (), &stream.linked), NO_ERROR) << er_msg ();
    }

    int insert (THREAD_ENTRY *thread_p, XASL_CACHE_ENTRY **entry)
    {
      const XASL_PLAN_BLOB *plan = xasl_plan_of (stream.buffer);
      const XASL_PLAN_META *meta = xasl_plan_meta (plan);
      *entry = nullptr;
      const int error = xcache_insert (thread_p, &context, &stream, (int) meta->class_cnt,
				       xasl_plan_meta_oids (plan, meta->class_oid_off),
				       xasl_plan_meta_ints (plan, meta->class_lock_off),
				       xasl_plan_meta_ints (plan, meta->tcard_off), entry);
      // the cache took or freed both
      EXPECT_EQ (stream.buffer, nullptr);
      EXPECT_EQ (stream.linked, nullptr);
      return error;
    }
  };

  // reads a fixed entry's plan and link table as an execution does
  ::testing::AssertionResult reads_well (const XASL_CACHE_ENTRY *entry, const std::vector<char> &plan)
  {
    if (entry->stream.linked == nullptr || entry->stream.linked->mem_bytes == 0)
      {
	return ::testing::AssertionFailure () << "no link table, or a freed one";
      }
    for (uint32_t i = 0; i < TABLE_DOMAINS; i++)
      {
	if (TP_DOMAIN_TYPE (entry->stream.linked->domains[i]) != DB_TYPE_NUMERIC
	    || entry->stream.linked->domains[i]->precision != (int) i + 1)
	  {
	    return ::testing::AssertionFailure () << "domain " << i;
	  }
      }
    if ((size_t) entry->stream.buffer_size != plan.size ()
	|| std::memcmp (entry->stream.buffer, plan.data (), plan.size ()) != 0)
      {
	return ::testing::AssertionFailure () << "the plan's bytes changed";
      }
    return ::testing::AssertionSuccess ();
  }

  void wait_for_all (std::atomic<int> &count, int all)
  {
    count++;
    while (count.load () < all)
      {
      }
  }

  class PlanCache : public ::testing::Test
  {
    protected:
      void SetUp () override
      {
	m_thread_p = thread_get_thread_entry_info ();
	empty_the_cache ();
	m_pool_before = pool_bytes_in_use ();
      }

      // every retired entry is given back too
      void empty_the_cache ()
      {
	xcache_drop_all (m_thread_p);
	EXPECT_EQ (xcache_get_entry_count (), 0);
	xcache_finalize (m_thread_p);
	ASSERT_EQ (xcache_initialize (m_thread_p), NO_ERROR);
      }

      void expect_everything_freed ()
      {
	if (pool_is_counted ())
	  {
	    EXPECT_GT (pool_bytes_in_use (), m_pool_before);
	  }
	empty_the_cache ();
	EXPECT_EQ (pool_bytes_in_use (), m_pool_before);
      }

      THREAD_ENTRY *m_thread_p;
      size_t m_pool_before;
  };
}

TEST_F (PlanCache, SixteenThreadsRegisterOnePlan)
{
  constexpr int THREADS = 16, ROUNDS = 300;
  const std::vector<char> plan = make_plan (2000);
  std::atomic<int> arrived { 0 }, registered { 0 }, looked { 0 }, lost { 0 };
  std::vector<const XASL_CACHE_ENTRY *> entries (THREADS * ROUNDS);

  run_together (THREADS, [&] (THREAD_ENTRY *thread_p, int me)
  {
    for (int round = 0; round < ROUNDS; round++)
      {
	received mine (plan, "statement " + std::to_string (round), false);
	char *const sent = mine.stream.buffer;
	XASL_CACHE_ENTRY *entry;
	// everyone has a plan of the statement before anyone registers one
	wait_for_all (arrived, THREADS * (round + 1));
	ASSERT_EQ (mine.insert (thread_p, &entry), NO_ERROR) << er_msg ();
	EXPECT_TRUE (reads_well (entry, plan));
	lost += entry->stream.buffer != sent;
	entries[round * THREADS + me] = entry;
	// nobody lets it go before everyone has one, so the cleanup of a full cache cannot take it between two of them
	wait_for_all (registered, THREADS * (round + 1));
	EXPECT_EQ (entry, entries[round * THREADS]) << "round " << round << " thread " << me;
	wait_for_all (looked, THREADS * (round + 1));
	xcache_unfix (thread_p, entry);
      }
  });

  EXPECT_EQ (lost.load (), (THREADS - 1) * ROUNDS);
  expect_everything_freed ();
}

TEST_F (PlanCache, EveryPlanIsFreedOnceAndNoneInUse)
{
  constexpr int THREADS = 16, ROUNDS = 3000, STATEMENTS = 40;
  // the cache holds 16 entries' worth of memory (main ()): 40 statements of these plans do not fit, so it evicts
  const std::vector<char> plan = make_plan (64 * 1024);
  std::atomic<long> found { 0 }, replaced { 0 };

  run_together (THREADS, [&] (THREAD_ENTRY *thread_p, int me)
  {
    unsigned int seed = me;
    for (int round = 0; round < ROUNDS; round++)
      {
	const std::string statement = "statement " + std::to_string (rand_r (&seed) % STATEMENTS);
	XASL_CACHE_ENTRY *entry = nullptr;
	switch (me)
	  {
	  case 0:		// a DDL on the class of every statement
	    if (round % 50 == 0)
	      {
		xcache_remove_by_oid (thread_p, &CLASS_OID);
	      }
	    continue;
	  case 1:		// DROP PLAN CACHE of one statement
	  {
	    SHA1Hash sha1;
	    char text[45];
	    (void) SHA1Compute (reinterpret_cast<const unsigned char *> (statement.data ()), statement.size (), &sha1);
	    snprintf (text, sizeof (text), "%08x %08x %08x %08x %08x", SHA1_AS_ARGS (&sha1));
	    xcache_remove_by_sha1 (thread_p, text);
	    continue;
	  }
	  case 2:		// a reader that fixes nothing
	    if (round % 20 == 0)
	      {
		FILE *null = fopen ("/dev/null", "w");
		xcache_dump (thread_p, null);
		fclose (null);
	      }
	    continue;
	  case 3:		// two recompilers
	  case 4:
	  {
	    received mine (plan, statement, true);
	    ASSERT_EQ (mine.insert (thread_p, &entry), NO_ERROR) << er_msg ();
	    replaced++;
	    break;
	  }
	  default:
	  {
	    SHA1Hash sha1;
	    (void) SHA1Compute (reinterpret_cast<const unsigned char *> (statement.data ()), statement.size (), &sha1);
	    ASSERT_EQ (xcache_find_sha1 (thread_p, &sha1, XASL_CACHE_SEARCH_GENERIC, &entry, nullptr), NO_ERROR);
	    if (entry != nullptr)
	      {
		found++;
	      }
	    else
	      {
		received mine (plan, statement, false);
		ASSERT_EQ (mine.insert (thread_p, &entry), NO_ERROR) << er_msg ();
	      }
	    break;
	  }
	  }
	ASSERT_NE (entry, nullptr);
	EXPECT_TRUE (reads_well (entry, plan)) << statement;
	xcache_unfix (thread_p, entry);
      }
  });

  EXPECT_GT (found.load (), 0);
  EXPECT_EQ (replaced.load (), 2 * ROUNDS);
  // it did evict: fewer are left than statements, though the last DDL was long ago
  EXPECT_LT (xcache_get_entry_count (), STATEMENTS);
  expect_everything_freed ();
}

namespace
{
  // COUNT (*) of the numbers from the bound one up to 20,000, and a division by zero on the way when -7 is among them
  // (PlanWire.WritesAPlanForTheServerTests)
  class PlanCacheClone : public PlanCache
  {
    protected:
      void SetUp () override
      {
	ASSERT_NO_FATAL_FAILURE (PlanCache::SetUp ());
	const char *path = getenv ("EXEC_PLAN_FILE");
	ASSERT_NE (path, nullptr);
	FILE *file = fopen (path, "rb");
	ASSERT_NE (file, nullptr) << path;
	char buffer[4096];
	for (size_t size; (size = fread (buffer, 1, sizeof (buffer), file)) > 0;)
	  {
	    m_plan.insert (m_plan.end (), buffer, buffer + size);
	  }
	fclose (file);
      }

      void register_plan (THREAD_ENTRY *thread_p)
      {
	received mine (m_plan, "statement", false);
	XASL_CACHE_ENTRY *entry;
	ASSERT_EQ (mine.insert (thread_p, &entry), NO_ERROR) << er_msg ();
	XASL_ID_COPY (&m_xasl_id, &entry->xasl_id);
	xcache_unfix (thread_p, entry);
      }

      // runs it as a client's request does; the count it returns, or -1 for an error
      int64_t run (THREAD_ENTRY *thread_p, int from)
      {
	DB_VALUE bind;
	int64_t count = -1;
	int size;
	bool is_null;
	QUERY_ID query_id;
	QUERY_FLAG flag = 0;
	CACHE_TIME client_time, server_time;
	XASL_CACHE_ENTRY *entry = nullptr;
	QFILE_LIST_SCAN_ID scan;
	QFILE_TUPLE_RECORD tuple = QFILE_TUPLE_RECORD_INITIALIZER;

	db_make_int (&bind, from);
	std::vector<char> data (OR_VALUE_ALIGNED_SIZE (&bind) + MAX_ALIGNMENT);
	(void) or_pack_db_value (PTR_ALIGN (data.data (), MAX_ALIGNMENT), &bind);
	CACHE_TIME_RESET (&client_time);
	CACHE_TIME_RESET (&server_time);
	er_clear ();
	QFILE_LIST_ID *list_id = xqmgr_execute_query (thread_p, &m_xasl_id, &query_id, 1,
				 PTR_ALIGN (data.data (), MAX_ALIGNMENT), &flag, &client_time, &server_time, -1,
				 &entry);
	if (entry != nullptr)
	  {
	    xcache_unfix (thread_p, entry);
	  }
	if (list_id == nullptr)
	  {
	    return -1;
	  }
	EXPECT_EQ (list_id->tuple_cnt, 1);
	EXPECT_EQ (qfile_open_list_scan (list_id, &scan), NO_ERROR);
	EXPECT_EQ (qfile_scan_list_next (thread_p, &scan, &tuple, PEEK), S_SUCCESS);
	const char *column = qfile_slot_get_column_data (&tuple, 0, &size, &is_null);
	EXPECT_FALSE (is_null);
	OR_BUF buf;
	DB_VALUE value;
	TP_DOMAIN *domain = list_id->type_list.domp[0];
	or_init (&buf, const_cast<char *> (column), size);
	EXPECT_EQ (domain->type->data_readval (&buf, &value, domain, size, false, nullptr, 0), NO_ERROR);
	count = DB_VALUE_TYPE (&value) == DB_TYPE_BIGINT ? db_get_bigint (&value) : db_get_int (&value);
	qfile_close_scan (thread_p, &scan);
	QFILE_FREE_AND_INIT_LIST_ID (list_id);
	EXPECT_EQ (xqmgr_end_query (thread_p, query_id), NO_ERROR);
	return count;
      }

      // the one clone of the plan, as the last execution left it
      void expect_kept (THREAD_ENTRY *thread_p)
      {
	XASL_CACHE_ENTRY *entry = nullptr;
	XASL_CLONE clone = XASL_CLONE_INITIALIZER;
	const uint64_t made = exec_test_get_count (EXEC_TEST_COUNTER_CTX_INIT);
	ASSERT_EQ (xcache_find_sha1 (thread_p, &m_xasl_id.sha1, XASL_CACHE_SEARCH_GENERIC, &entry, nullptr), NO_ERROR);
	ASSERT_NE (entry, nullptr);
	ASSERT_EQ (xcache_clone_fixed_entry (thread_p, entry, &clone), NO_ERROR);
	EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_CTX_INIT), made);
	ASSERT_NE (clone.ctx, nullptr);
	EXPECT_TRUE (clone.ctx->released);
	EXPECT_EQ (clone.ctx->live_area_cnt, 0U);
	xcache_retire_clone (thread_p, entry, &clone);
	EXPECT_EQ (clone.ctx, nullptr);	// it is the entry's again
	xcache_unfix (thread_p, entry);
	xcache_unfix (thread_p, entry);
      }

      std::vector<char> m_plan;
      XASL_ID m_xasl_id;
  };
}

TEST_F (PlanCacheClone, AnErrorOrAnInterruptLeavesTheContextForTheNextExecution)
{
  std::atomic<int> victim { NULL_TRAN_INDEX };

  run_together (2, [&] (THREAD_ENTRY *thread_p, int me)
  {
    if (me == 1)
      {
	// another session interrupts the long execution while it runs
	while (victim.load () == NULL_TRAN_INDEX)
	  {
	    std::this_thread::yield ();
	  }
	std::this_thread::sleep_for (std::chrono::milliseconds (100));
	(void) logtb_set_tran_index_interrupt (thread_p, victim.load (), true);
	return;
      }
    ASSERT_NO_FATAL_FAILURE (register_plan (thread_p));
    exec_test_reset_counts ();
    EXPECT_EQ (run (thread_p, 19990), 11) << er_msg ();
    expect_kept (thread_p);

    EXPECT_EQ (run (thread_p, -100), -1);
    EXPECT_EQ (er_errid (), ER_QPROC_ZERO_DIVIDE) << er_msg ();
    expect_kept (thread_p);
    EXPECT_EQ (run (thread_p, 19980), 21) << er_msg ();

    victim = LOG_FIND_THREAD_TRAN_INDEX (thread_p);
    EXPECT_EQ (run (thread_p, -900000), -1);
    EXPECT_EQ (er_errid (), ER_INTERRUPTED) << er_msg ();
    expect_kept (thread_p);
    EXPECT_EQ (run (thread_p, 19970), 31) << er_msg ();
    EXPECT_EQ (run (thread_p, 1), 20000) << er_msg ();

    EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_CTX_INIT), 1u);
    EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_LEGACY_BRIDGE), 6u);
    EXPECT_EQ (xtran_server_commit (thread_p, false), TRAN_UNACTIVE_COMMITTED);
  });
  expect_everything_freed ();
}

TEST_F (PlanCacheClone, NoMemoryForTheContextLeavesTheEntryAsItWas)
{
  run_together (1, [&] (THREAD_ENTRY *thread_p, int)
  {
    ASSERT_NO_FATAL_FAILURE (register_plan (thread_p));
    const size_t registered = pool_bytes_in_use ();
    exec_test_reset_counts ();

    // a statement, then a worker of one
    exec_test_fail_after (EXEC_TEST_FAIL_CTX_ALLOC, 0);
    EXPECT_EQ (run (thread_p, 19990), -1);
    EXPECT_NE (er_errid (), NO_ERROR);
    EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_CTX_INIT), 1u);
    EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_LEGACY_BRIDGE), 0u);
    EXPECT_EQ (pool_bytes_in_use (), registered);

    XASL_CACHE_ENTRY *entry = nullptr;
    XASL_CLONE clone = XASL_CLONE_INITIALIZER;
    ASSERT_EQ (xcache_find_sha1 (thread_p, &m_xasl_id.sha1, XASL_CACHE_SEARCH_GENERIC, &entry, nullptr), NO_ERROR);
    ASSERT_NE (entry, nullptr);
    exec_test_fail_after (EXEC_TEST_FAIL_CTX_ALLOC, 0);
    EXPECT_NE (xcache_clone_fixed_entry (thread_p, entry, &clone), NO_ERROR);
    EXPECT_EQ (clone.xasl, nullptr);
    EXPECT_EQ (clone.xasl_buf, nullptr);
    EXPECT_EQ (clone.ctx, nullptr);
    xcache_unfix (thread_p, entry);
    EXPECT_EQ (pool_bytes_in_use (), registered);

    // the same entry runs, and keeps its clone from here on
    EXPECT_EQ (run (thread_p, 19990), 11) << er_msg ();
    EXPECT_EQ (run (thread_p, 19980), 21) << er_msg ();
    EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_CTX_INIT), 3u);
    expect_kept (thread_p);
    EXPECT_EQ (xtran_server_commit (thread_p, false), TRAN_UNACTIVE_COMMITTED);
  });
  expect_everything_freed ();
}

int
main (int argc, char **argv)
{
  // the memory the cache may hold is this many entries of 128 KB
  setenv ("CUBRID_MAX_PLAN_CACHE_ENTRIES", "16", 1);
  // one execution of PlanCacheClone is to run until it is interrupted
  setenv ("CUBRID_CTE_MAX_RECURSIONS", "1000000", 1);
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
