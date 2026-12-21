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
 * test_exec_plan_meta.cpp - the meta of a plan answers what the server reads from an XASL stream today (CBRD-28984)
 *
 * Each statement runs in SA_MODE and leaves its XASL stream in the plan cache. The test writes a plan whose meta has
 * the stream header's values, as a compiler wrapping the stream in a bridge node would, and compares what the meta
 * answers with what the legacy readers answer from the stream: the root's XASL_NODE_HEADER
 * (stx_map_stream_to_xasl_node_header ()), the statement information (xasl_stream_get_stmt_info ()) and the related
 * objects xcache_insert () made of the header (class, lock, tcard).
 *
 * Together the statements carry every header flag and value the recompilation contract reads that SA_MODE makes. The
 * optimizer marks a LIKE only on a NOT NULL column with a pattern that starts with a wildcard
 * (qo_check_like_recompile_candidate ()), and a SORT-LIMIT only where one class decides the order and the limit, as in
 * an outer join (qo_discover_sort_limit_nodes ()). A stored procedure call (XASL_STMT_HAS_SP_CALL, the read class
 * list) needs the PL server and is left to test_exec_plan_blob's PlanMeta.
 */

#include "gtest/gtest.h"

#include "exec_diff.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"

#include <string>
#include <vector>

#include "db_session.h"
#include "dbi.h"
#include "lock_table.h"
#include "object_representation.h"
#include "parse_tree.h"
#include "query_list.h"
#include "stream_to_xasl.h"
#include "thread_manager.hpp"
#include "xasl.h"
#include "xasl_cache.h"
#include "xasl_plan_blob.h"
#include "xasl_stream.hpp"

using namespace exec_test;

namespace
{
  // what the server reads from the stream of one statement
  struct legacy_plan
  {
    std::string sql;
    std::vector<char> stream;
    int dbval_cnt = 0;
    OID creator_oid = OID_INITIALIZER;
    std::vector<OID> classes;
    std::vector<int> locks;
    std::vector<int> tcards;
    int stmt_flags = 0;
    std::vector<OID> writes;
    std::vector<OID> reads;
    XASL_NODE_HEADER node_header;
    std::vector<XCACHE_RELATED_OBJECT> related;	// what xcache_insert () made of the class lists
  };

  // the header of an XASL stream, read the way xqmgr_prepare_query () reads it
  void read_header (legacy_plan &plan)
  {
    char *p = plan.stream.data ();
    int header_size, n;
    OID oid;

    p = or_unpack_int (p, &header_size);
    p = or_unpack_int (p, &plan.dbval_cnt);
    p = or_unpack_oid (p, &plan.creator_oid);
    p = or_unpack_int (p, &n);
    plan.classes.resize (n);
    plan.locks.resize (n);
    plan.tcards.resize (n);
    for (int i = 0; i < n; i++)
      {
	p = or_unpack_oid (p, &plan.classes[i]);
      }
    for (int i = 0; i < n; i++)
      {
	p = or_unpack_int (p, &plan.locks[i]);
      }
    for (int i = 0; i < n; i++)
      {
	p = or_unpack_int (p, &plan.tcards[i]);
      }
    p = or_unpack_int (p, &plan.stmt_flags);
    p = or_unpack_int (p, &n);
    for (int i = 0; i < n; i++)
      {
	p = or_unpack_oid (p, &oid);
	plan.writes.push_back (oid);
      }
    p = or_unpack_int (p, &n);
    for (int i = 0; i < n; i++)
      {
	p = or_unpack_oid (p, &oid);
	plan.reads.push_back (oid);
      }
  }

  // runs sql with values bound and takes what the plan cache keeps of it
  ::testing::AssertionResult run_and_take (const char *sql, std::vector<DB_VALUE> values, legacy_plan &plan)
  {
    plan.sql = sql;
    DB_SESSION *session = db_open_buffer (sql);
    if (session == nullptr)
      {
	return ::testing::AssertionFailure () << sql << ": " << er_msg ();
      }
    if (!values.empty () && db_push_values (session, (int) values.size (), values.data ()) != NO_ERROR)
      {
	db_close_session (session);
	return ::testing::AssertionFailure () << sql << ": push " << er_msg ();
      }
    const int stmt = db_compile_statement (session);
    DB_QUERY_RESULT *result = nullptr;
    const int rc = stmt > 0 ? db_execute_and_keep_statement (session, stmt, &result) : stmt;
    if (result != nullptr)
      {
	db_query_end (result);
      }
    if (rc < 0)
      {
	db_close_session (session);
	return ::testing::AssertionFailure () << sql << ": " << rc << " " << er_msg ();
      }
    const XASL_ID *xasl_id = session->statements[stmt - 1]->xasl_id;
    if (xasl_id == nullptr || XASL_ID_IS_NULL (xasl_id))
      {
	db_close_session (session);
	return ::testing::AssertionFailure () << sql << ": no XASL_ID";
      }

    THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
    XASL_CACHE_ENTRY *entry = nullptr;
    const SHA1Hash sha1 = xasl_id->sha1;
    db_close_session (session);
    if (xcache_find_sha1 (thread_p, &sha1, XASL_CACHE_SEARCH_GENERIC, &entry, nullptr) != NO_ERROR || entry == nullptr)
      {
	return ::testing::AssertionFailure () << sql << ": not in the plan cache";
      }
    plan.stream.assign (entry->stream.buffer, entry->stream.buffer + entry->stream.buffer_size);
    plan.related.assign (entry->related_objects, entry->related_objects + entry->n_related_objects);
    xcache_unfix (thread_p, entry);

    read_header (plan);
    if (stx_map_stream_to_xasl_node_header (thread_p, &plan.node_header, plan.stream.data ()) != NO_ERROR)
      {
	return ::testing::AssertionFailure () << sql << ": no node header";
      }
    return ::testing::AssertionSuccess ();
  }

  // the plan a compiler wrapping the stream would write: one bridge node and the stream header as its meta
  plan_blob meta_plan_of (const legacy_plan &plan)
  {
    XASL_PLAN_META_SRC src = {};
    src.xasl_flag = plan.node_header.xasl_flag;
    src.header_id = plan.node_header.id;
    src.stmt_flags = plan.stmt_flags;
    src.dbval_cnt = plan.dbval_cnt;
    src.creator_oid = plan.creator_oid;
    src.class_cnt = (int) plan.classes.size ();
    src.class_oids = plan.classes.data ();
    src.class_locks = plan.locks.data ();
    src.tcards = plan.tcards.data ();
    src.write_class_cnt = (int) plan.writes.size ();
    src.write_class_oids = plan.writes.data ();
    src.read_class_cnt = (int) plan.reads.size ();
    src.read_class_oids = plan.reads.data ();
    return build_plan (node (RS_LEGACY_XASL_BRIDGE), &src);
  }

  bool same_oids (const std::vector<OID> &a, const std::vector<OID> &b)
  {
    if (a.size () != b.size ())
      {
	return false;
      }
    for (size_t i = 0; i < a.size (); i++)
      {
	if (!OID_EQ (&a[i], &b[i]))
	  {
	    return false;
	  }
      }
    return true;
  }

  // the meta of plan answers as the legacy readers answer from its stream
  void expect_same_answers (const legacy_plan &legacy)
  {
    SCOPED_TRACE (legacy.sql);
    plan_blob plan = meta_plan_of (legacy);
    ASSERT_EQ (xasl_plan_validate (plan.head (), plan.bytes), NO_ERROR) << er_msg ();
    const XASL_PLAN_META *meta = xasl_plan_meta (plan.head ());

    EXPECT_EQ (meta->xasl_flag, legacy.node_header.xasl_flag);
    EXPECT_EQ (meta->header_id, legacy.node_header.id);
    EXPECT_EQ (meta->dbval_cnt, legacy.dbval_cnt);

    XASL_STMT_INFO from_stream, from_meta;
    xasl_stream_get_stmt_info (const_cast<char *> (legacy.stream.data ()), from_stream);
    xasl_plan_meta_stmt_info (plan.head (), &from_meta);
    EXPECT_EQ (from_meta.stmt_flags, from_stream.stmt_flags);
    EXPECT_TRUE (same_oids (from_meta.class_oids, from_stream.class_oids));
    EXPECT_TRUE (same_oids (from_meta.write_class_oids, from_stream.write_class_oids));

    ASSERT_EQ (meta->class_cnt, legacy.related.size ());
    const OID *classes = xasl_plan_meta_oids (plan.head (), meta->class_oid_off);
    const int32_t *locks = xasl_plan_meta_ints (plan.head (), meta->class_lock_off);
    const int32_t *tcards = xasl_plan_meta_ints (plan.head (), meta->tcard_off);
    for (uint32_t i = 0; i < meta->class_cnt; i++)
      {
	EXPECT_TRUE (OID_EQ (&classes[i], &legacy.related[i].oid)) << i;
	EXPECT_EQ (locks[i], (int) legacy.related[i].lock) << i;
	EXPECT_EQ (tcards[i], legacy.related[i].tcard) << i;
      }
  }

  DB_VALUE int_value (int i)
  {
    DB_VALUE v;
    db_make_int (&v, i);
    return v;
  }

  DB_VALUE string_value (const char *s)
  {
    DB_VALUE v;
    db_make_string (&v, s);
    return v;
  }

  void run_ok (const char *sql)
  {
    const sql_result result = run_sql (sql);
    ASSERT_EQ (result.error, NO_ERROR) << sql << ": " << er_msg ();
  }
}

TEST (PlanMetaLegacy, AnswersAsTheStreamDoes)
{
  ASSERT_NO_FATAL_FAILURE (run_ok ("create table p (id int primary key, v varchar(20))"));
  ASSERT_NO_FATAL_FAILURE (run_ok ("create table c (id int primary key, pid int, a int, b varchar(40) not null,"
				   " foreign key (pid) references p (id) on delete cascade)"));
  ASSERT_NO_FATAL_FAILURE (run_ok ("create index ic_ab on c (a, b)"));
  ASSERT_NO_FATAL_FAILURE (run_ok ("create index ic_b on c (b)"));
  ASSERT_NO_FATAL_FAILURE (run_ok ("create serial s1"));
  ASSERT_NO_FATAL_FAILURE (run_ok ("insert into p select rownum, 'p' || rownum from db_class limit 40"));
  ASSERT_NO_FATAL_FAILURE (run_ok ("insert into c select rownum, mod (rownum, 40) + 1, mod (rownum, 7), 'b' || rownum"
				   " from db_class a, db_class b limit 2000"));
  ASSERT_NO_FATAL_FAILURE (run_ok ("update statistics on p, c"));
  ASSERT_EQ (db_commit_transaction (), NO_ERROR);

  struct statement
  {
    const char *sql;
    std::vector<DB_VALUE> values;
  };
  const std::vector<statement> statements =
  {
    { "select c.a, p.v from c, p where c.pid = p.id and c.a > ?", { int_value (3) } },
    { "select id from c where b like ?", { string_value ("%b1") } },
    { "select c.id, p.v from c left outer join p on c.pid = p.id order by c.b limit ?", { int_value (5) } },
    { "select id from c where a in (1, 2, 3) order by b limit ?", { int_value (10) } },
    { "update c set a = a + 1 where id = ?", { int_value (7) } },
    { "delete from p where id = ?", { int_value (40) } },
    { "select id from c where id = ? for update", { int_value (8) } },
    { "insert into p (id, v) values (s1.next_value + 1000, ?)", { string_value ("s") } },
  };

  int flags = 0, stmt_flags = 0;
  bool ix_lock = false, serial_tcard = false, class_tcard = false, writes = false;
  for (const statement &s : statements)
    {
      legacy_plan legacy;
      ASSERT_TRUE (run_and_take (s.sql, s.values, legacy));
      expect_same_answers (legacy);

      flags |= legacy.node_header.xasl_flag;
      stmt_flags |= legacy.stmt_flags;
      for (size_t i = 0; i < legacy.classes.size (); i++)
	{
	  ix_lock |= legacy.locks[i] == IX_LOCK;
	  serial_tcard |= legacy.tcards[i] == XASL_SERIAL_OID_TCARD;
	  class_tcard |= legacy.tcards[i] > 0;
	}
      writes |= !legacy.writes.empty ();
    }
  ASSERT_EQ (db_commit_transaction (), NO_ERROR);

  // the statements carry what the client decides a recompilation by, and what the cache checks the classes by
  EXPECT_NE (flags & MRO_CANDIDATE, 0) << std::hex << flags;
  EXPECT_NE (flags & SORT_LIMIT_CANDIDATE, 0) << std::hex << flags;
  EXPECT_NE (flags & LIKE_RECOMPILE_CANDIDATE, 0) << std::hex << flags;
  EXPECT_NE (flags & BIND_WATCH_CANDIDATE, 0) << std::hex << flags;
  EXPECT_NE (stmt_flags & XASL_STMT_FOR_UPDATE, 0) << std::hex << stmt_flags;
  EXPECT_NE (stmt_flags & XASL_STMT_WRITE_CASCADES, 0) << std::hex << stmt_flags;
  EXPECT_TRUE (ix_lock);
  EXPECT_TRUE (serial_tcard);
  EXPECT_TRUE (class_tcard);
  EXPECT_TRUE (writes);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
