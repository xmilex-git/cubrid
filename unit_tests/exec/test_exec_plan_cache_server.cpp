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
 * XASL tree, so they are looked up and read here, not executed.
 */

#include "gtest/gtest.h"

#include "exec_pool_count.hpp"
#include "exec_server_mode_env.hpp"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "compile_context.h"
#include "object_domain.h"
#include "sha1.h"
#include "xasl.h"
#include "xasl_blob_builder.h"
#include "xasl_cache.h"
#include "xasl_plan_blob.h"
#include "xasl_plan_link.h"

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

int
main (int argc, char **argv)
{
  // the memory the cache may hold is this many entries of 128 KB
  setenv ("CUBRID_MAX_PLAN_CACHE_ENTRIES", "16", 1);
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
