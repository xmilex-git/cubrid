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
 * test_exec_btree_scan.cpp - what a range scan of a B-tree gives to each of its users (CBRD-28990)
 *
 * BtreeScan.*: a statement that reads an index returns the rows of the statement that reads the heap, in the order of the
 * keys, and its plan says which kind of index scan it was. Each one runs with the OID buffer of the default size and with
 * one of 102 OIDs, so that a scan stops and goes on between two keys and inside the overflow pages of a key.
 * BtreeScanFk.*: the actions of a foreign key on many children, and the check of ALTER TABLE ... ADD FOREIGN KEY.
 * BtreeScanCheckdb.*: checkdb names the row without an index entry and the entry without a row.
 * BtreeScanArgs.*: the two ways of a reader that filters by itself. It takes a batch of objects with their keys and filters
 * it when the leaf is let go; or, for keys with many objects, it takes each key alone and reads the objects of the keys it
 * wants.
 */

#include "config.h"

#include "btree.h"
#include "locator_sr.h"
#if defined (_QUERY_EVALUATOR_H_) || defined (_SCAN_MANAGER_H_) || defined (_FETCH_H_) || defined (_QUERY_EXECUTOR_H_)
#error "the interface of the B-tree and of the locator needs no header of the row executor"
#endif

#include "exec_diff.hpp"
#include "exec_server_env.hpp"

#include <unistd.h>

#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "btree_load.h"
#include "heap_file.h"
#include "server_interface.h"
#include "system_parameter.h"
#include "thread_manager.hpp"
#include "work_space.h"
#include "xserver_interface.h"

using namespace exec_test;

namespace
{
  void run_all (const std::vector<const char *> &statements)
  {
    for (const char *sql : statements)
      {
	ASSERT_EQ (run_sql (sql).error, NO_ERROR) << sql << ": " << er_msg ();
      }
    ASSERT_EQ (db_commit_transaction (), NO_ERROR);
  }

  // 6,000 rows: a has 7 values and NULL, c has two forms that differ in case, e has 3 values, so a key of i_e has
  // overflow pages; the keys of i_dbc begin alike, so its leaves keep the common columns once
  void make_table ()
  {
    static bool made = false;
    if (made)
      {
	return;
      }
    made = true;
    run_all (
    {
      "CREATE TABLE t (id INT PRIMARY KEY, a INT, b INT, c VARCHAR (40) COLLATE utf8_en_cs, d VARCHAR (60), e INT, n NUMERIC (12, 2))",
      "CREATE INDEX i_dbc ON t (d, b, c, id)",
      "INSERT INTO t SELECT r, CASE WHEN MOD (r, 11) = 0 THEN NULL ELSE MOD (r, 7) END, MOD (r * 37, 500),"
      " CASE WHEN MOD (r, 13) = 0 THEN NULL WHEN MOD (r, 2) = 0 THEN 'Key ' || MOD (r, 90) ELSE 'KEY ' || MOD (r, 90) END,"
      " 'the same long beginning of each value ' || MOD (r, 5), MOD (r, 3), r / 4.0"
      " FROM (SELECT ROWNUM r FROM db_class x, db_class y, db_class z LIMIT 6000) s",
      "CREATE INDEX i_ab ON t (a, b, id)", "CREATE INDEX i_ad ON t (a DESC, b, id)", "CREATE INDEX i_b ON t (b)",
      "CREATE INDEX i_c ON t (c, id)", "CREATE INDEX i_c1 ON t (c)", "CREATE INDEX i_e ON t (e)", "CREATE INDEX i_n ON t (n)", "UPDATE STATISTICS ON t WITH FULLSCAN"
    });
  }

  struct scan_case
  {
    const char *index;		// the statement that reads the index
    const char *heap;		// the same rows from the heap, in the order of the keys
    std::vector<const char *> plan;	// what the plan of the first one says
  };

  // the plan of sql, as csql shows it
  std::string plan_of (const char *sql)
  {
    std::string file = "btree_scan_plan." + std::to_string (getpid ());	// other items run in the same directory
    char *name = &file[0];
    EXPECT_EQ (run_sql ("SET OPTIMIZATION LEVEL 258").error, NO_ERROR);	// the plan alone, no execution
    (void) std::remove (name);
    (void) db_query_plan_dump_file (name);
    (void) run_sql (sql);
    (void) db_query_plan_dump_file (nullptr);
    EXPECT_EQ (run_sql ("SET OPTIMIZATION LEVEL 1").error, NO_ERROR);
    std::ifstream in (name);
    std::stringstream text;
    text << in.rdbuf ();
    (void) std::remove (name);
    return text.str ();
  }

  void check (const std::vector<scan_case> &cases)
  {
    ASSERT_NO_FATAL_FAILURE (make_table ());
    const float pages = prm_get_float_value (PRM_ID_BT_OID_BUFFER_SIZE);
    for (const scan_case &c : cases)
      {
	const std::string plan = plan_of (c.index);
	for (const char *part : c.plan)
	  {
	    EXPECT_NE (plan.find (part), std::string::npos) << c.index << ": no \"" << part << "\" in " << plan;
	  }
	const sql_result heap = run_sql (c.heap);
	ASSERT_EQ (heap.error, NO_ERROR) << c.heap << ": " << er_msg ();
	EXPECT_GT (heap.rows.size (), 0U) << c.heap;
	// a bitmap heap scan gives the rows in the order of the heap; with an ORDER BY the index gives them in its own
	const std::string heap_sql = c.heap, index_sql = c.index;
	const size_t order = heap_sql.find (" ORDER BY");
	const bool sorted = order == std::string::npos || index_sql.find (" ORDER BY") != std::string::npos;
	const std::string ordered_sql = sorted ? index_sql : index_sql + heap_sql.substr (order);
	for (const float size :
	     {
		     pages, 0.05F
	     })
	  {
	    prm_set_float_value (PRM_ID_BT_OID_BUFFER_SIZE, size);
	    for (const std::string &sql :
		 {
			 index_sql, ordered_sql
		 })
	      {
		const bool in_order = sql == ordered_sql || plan.find ("bitmap") == std::string::npos;
		const sql_result index = run_sql (sql.c_str ());
		EXPECT_EQ (index.error, NO_ERROR) << sql << ": " << er_msg ();
		EXPECT_EQ (diff (index, heap, in_order), "") << sql << " with a buffer of " << size << " pages";
	      }
	  }
	prm_set_float_value (PRM_ID_BT_OID_BUFFER_SIZE, pages);
      }
  }
}

TEST (BtreeScan, RangesOfASingleColumn)
{
  check (
  {
    {
      "SELECT id, d FROM t WHERE id = 77 USING INDEX pk_t_id", "SELECT id, d FROM t WHERE id = 77 USING INDEX NONE",
      { "Index scan" }
    },
    {
      "SELECT id, d FROM t WHERE id > 100 AND id <= 1500 USING INDEX pk_t_id",
      "SELECT id, d FROM t WHERE id > 100 AND id <= 1500 USING INDEX NONE ORDER BY id", { "Index scan" }
    },
    {
      "SELECT /*+ USE_DESC_IDX */ id, d FROM t WHERE id >= 100 AND id < 1500 USING INDEX pk_t_id",
      "SELECT id, d FROM t WHERE id >= 100 AND id < 1500 USING INDEX NONE ORDER BY id DESC", { "Index scan" }
    },
    {
      "SELECT e, d, id FROM t WHERE e = 1 USING INDEX i_e", "SELECT e, d, id FROM t WHERE e = 1 USING INDEX NONE ORDER BY id",
      { "Index scan" }
    },
    {
      "SELECT n, id FROM t WHERE n BETWEEN 10.25 AND 300 USING INDEX i_n",
      "SELECT n, id FROM t WHERE n BETWEEN 10.25 AND 300 USING INDEX NONE ORDER BY n", { "Index scan" }
    },
    {
      "SELECT id, b FROM t WHERE id IN (5, 4000, 17, 5, 9999, 2500) USING INDEX pk_t_id",
      "SELECT id, b FROM t WHERE id IN (5, 4000, 17, 5, 9999, 2500) USING INDEX NONE ORDER BY id", { "Index scan" }
    }
  });
}

TEST (BtreeScan, RangesOfSeveralColumns)
{
  check (
  {
    {
      "SELECT a, b, id, d FROM t WHERE a = 3 AND b BETWEEN 100 AND 200 USING INDEX i_ab",
      "SELECT a, b, id, d FROM t WHERE a = 3 AND b BETWEEN 100 AND 200 USING INDEX NONE ORDER BY a, b, id", { "Index scan" }
    },
    {
      // a NULL in a later column of the range is no match; a itself is NULL for 545 rows
      "SELECT a, b, id, d FROM t WHERE a <= 2 USING INDEX i_ab",
      "SELECT a, b, id, d FROM t WHERE a <= 2 USING INDEX NONE ORDER BY a, b, id", { "Index scan" }
    },
    {
      "SELECT a, b, id, d FROM t WHERE a > 1 AND a < 5 USING INDEX i_ad",
      "SELECT a, b, id, d FROM t WHERE a > 1 AND a < 5 USING INDEX NONE ORDER BY a DESC, b, id", { "Index scan" }
    },
    {
      "SELECT /*+ USE_DESC_IDX */ a, b, id, d FROM t WHERE a > 1 AND a < 5 USING INDEX i_ad",
      "SELECT a, b, id, d FROM t WHERE a > 1 AND a < 5 USING INDEX NONE ORDER BY a, b DESC, id DESC", { "Index scan" }
    },
    {
      "SELECT d, b, c, id, n FROM t WHERE d = 'the same long beginning of each value 2' AND b > 50 USING INDEX i_dbc",
      "SELECT d, b, c, id, n FROM t WHERE d = 'the same long beginning of each value 2' AND b > 50 USING INDEX NONE ORDER BY d, b, c, id", { "Index scan" }
    }
  });
}

TEST (BtreeScan, CollationsAndNulls)
{
  check (
  {
    {
      "SELECT c, id, d FROM t WHERE c = 'Key 8' USING INDEX i_c",
      "SELECT c, id, d FROM t WHERE c = 'Key 8' USING INDEX NONE ORDER BY id", { "Index scan" }
    },
    {
      "SELECT c, id, d FROM t WHERE c BETWEEN 'KEY 2' AND 'key 30' USING INDEX i_c",
      "SELECT c, id, d FROM t WHERE c BETWEEN 'KEY 2' AND 'key 30' USING INDEX NONE ORDER BY c, id", { "Index scan" }
    },
    {
      // the key filter reads NULLs of the index
      "SELECT a, b, id, d FROM t WHERE a = 2 AND id > 0 AND (b IS NULL OR b < 30) USING INDEX i_ab",
      "SELECT a, b, id, d FROM t WHERE a = 2 AND id > 0 AND (b IS NULL OR b < 30) USING INDEX NONE ORDER BY a, b, id",
      { "Index scan" }
    },
    {
      "SELECT d, b, c, id FROM t WHERE d > 'the same' AND c IS NULL USING INDEX i_dbc",
      "SELECT d, b, c, id FROM t WHERE d > 'the same' AND c IS NULL USING INDEX NONE ORDER BY d, b, c, id",
      { "(covers)" }
    }
  });
}

TEST (BtreeScan, KeyFilters)
{
  check (
  {
    // the filter reads a column that a leaf keeps once for all its keys
    {
      "SELECT d, b, c, id FROM t WHERE d > 'the' AND SUBSTRING (d FROM CHAR_LENGTH (d)) <> '2' USING INDEX i_dbc",
      "SELECT d, b, c, id FROM t WHERE d > 'the' AND SUBSTRING (d FROM CHAR_LENGTH (d)) <> '2' USING INDEX NONE ORDER BY d, b, c, id", { "Index scan" }
    },
    {
      "SELECT a, b, id, d FROM t WHERE a BETWEEN 1 AND 4 AND MOD (b, 10) = 3 USING INDEX i_ab",
      "SELECT a, b, id, d FROM t WHERE a BETWEEN 1 AND 4 AND MOD (b, 10) = 3 USING INDEX NONE ORDER BY a, b, id",
      { "Index scan" }
    },
    {
      // no key passes until the last leaves
      "SELECT a, b, id, d FROM t WHERE a >= 0 AND id = 5999 USING INDEX i_ab",
      "SELECT a, b, id, d FROM t WHERE a >= 0 AND id = 5999 USING INDEX NONE", { "Index scan" }
    },
    {
      "SELECT /*+ USE_DESC_IDX */ d, b, c, id, n FROM t WHERE d >= 'the' AND c = 'Key 8' USING INDEX i_dbc",
      "SELECT d, b, c, id, n FROM t WHERE d >= 'the' AND c = 'Key 8' USING INDEX NONE ORDER BY d DESC, b DESC, id DESC",
      { "Index scan" }
    },
    {
      "SELECT c, id, d FROM t WHERE c > 'KEY' AND c LIKE '%5' USING INDEX i_c",
      "SELECT c, id, d FROM t WHERE c > 'KEY' AND c LIKE '%5' USING INDEX NONE ORDER BY c, id", { "Index scan" }
    }
  });
}

TEST (BtreeScan, AnErrorOfAKeyFilterEndsTheStatement)
{
  ASSERT_NO_FATAL_FAILURE (make_table ());
  // b is 0 for some rows of a = 1
  EXPECT_EQ (run_sql ("SELECT a, b, id, d FROM t WHERE a = 1 AND 100 / b > 3 USING INDEX i_ab").error,
	     ER_QPROC_ZERO_DIVIDE);
  EXPECT_EQ (run_sql ("SELECT a, b, id FROM t WHERE a = 1 AND 100 / b > 3 USING INDEX i_ab").error, ER_QPROC_ZERO_DIVIDE);
  EXPECT_EQ (run_sql ("SELECT a, b, id, d FROM t WHERE a = 1 AND b > 0 AND 100 / b > 3 USING INDEX i_ab").error,
	     NO_ERROR);
}

TEST (BtreeScan, CoveringScans)
{
  check (
  {
    // a unique key has one object, which ends the key and not the scan
    {
      "SELECT id FROM t WHERE id > 100 USING INDEX pk_t_id", "SELECT id FROM t WHERE id > 100 USING INDEX NONE ORDER BY id",
      { "(covers)" }
    },
    {
      "SELECT COUNT (*), SUM (id), MAX (id) FROM t WHERE id > 100 USING INDEX pk_t_id",
      "SELECT COUNT (*), SUM (id), MAX (id) FROM t WHERE id > 100 USING INDEX NONE", { "(covers)" }
    },
    {
      "SELECT id, COUNT (*) FROM t WHERE id > 100 GROUP BY id USING INDEX pk_t_id",
      "SELECT id, COUNT (*) FROM t WHERE id > 100 GROUP BY id USING INDEX NONE ORDER BY id", { "(covers)" }
    },
    {
      "SELECT a, b, id FROM t WHERE a BETWEEN 2 AND 5 USING INDEX i_ab",
      "SELECT a, b, id FROM t WHERE a BETWEEN 2 AND 5 USING INDEX NONE ORDER BY a, b, id", { "(covers)" }
    },
    {
      "SELECT e FROM t WHERE e >= 1 USING INDEX i_e", "SELECT e FROM t WHERE e >= 1 USING INDEX NONE ORDER BY e",
      { "(covers)" }
    },
    {
      "SELECT /*+ USE_DESC_IDX */ d, b, c, id FROM t WHERE d > 'the' AND MOD (id, 3) = 1 USING INDEX i_dbc",
      "SELECT d, b, c, id FROM t WHERE d > 'the' AND MOD (id, 3) = 1 USING INDEX NONE ORDER BY d DESC, b DESC, c DESC, id DESC",
      { "(covers)" }
    },
    {
      "SELECT COUNT (*), MIN (b), MAX (id) FROM t WHERE a = 4 AND b > 10 USING INDEX i_ab",
      "SELECT COUNT (*), MIN (b), MAX (id) FROM t WHERE a = 4 AND b > 10 USING INDEX NONE", { "(covers)" }
    }
  });
}

// a LIMIT becomes a limit of the keys that the scan reads
TEST (BtreeScan, KeyLimitsAndMultiRange)
{
  check (
  {
    {
      "SELECT a, b, id, d FROM t WHERE a = 5 USING INDEX i_ab ORDER BY a, b, id LIMIT 3, 150",
      "SELECT a, b, id, d FROM t WHERE a = 5 USING INDEX NONE ORDER BY a, b, id LIMIT 3, 150", { "Index scan" }
    },
    {
      "SELECT a, b, id FROM t WHERE a = 5 AND MOD (id, 2) = 0 USING INDEX i_ab ORDER BY a, b, id LIMIT 120",
      "SELECT a, b, id FROM t WHERE a = 5 AND MOD (id, 2) = 0 USING INDEX NONE ORDER BY a, b, id LIMIT 120",
      { "(covers)" }
    },
    {
      "SELECT a, b, id, d FROM t WHERE a IN (1, 3, 6) USING INDEX i_ab ORDER BY b, id LIMIT 7",
      "SELECT a, b, id, d FROM t WHERE a IN (1, 3, 6) USING INDEX NONE ORDER BY b, id LIMIT 7", { "(multi_range_opt)" }
    },
    {
      "SELECT a, b, id, d FROM t WHERE a IN (1, 3, 6) USING INDEX i_ab ORDER BY b DESC, id DESC LIMIT 7",
      "SELECT a, b, id, d FROM t WHERE a IN (1, 3, 6) USING INDEX NONE ORDER BY b DESC, id DESC LIMIT 7", { "(multi_range_opt)" }
    }
  });
}

TEST (BtreeScan, SkipAndLooseScans)
{
  check (
  {
    // the last value of the first column is NULL
    {
      "SELECT /*+ INDEX_SS */ a, b, id, d FROM t WHERE b = 111 USING INDEX i_ad",
      "SELECT a, b, id, d FROM t WHERE b = 111 USING INDEX NONE ORDER BY a DESC, b, id", { "(index skip scan)" }
    },
    {
      "SELECT /*+ INDEX_SS */ a, b, id, d FROM t WHERE b = 111 AND id > 0 USING INDEX i_ab",
      "SELECT a, b, id, d FROM t WHERE b = 111 AND id > 0 USING INDEX NONE ORDER BY a, b, id", { "(index skip scan)" }
    },
    {
      "SELECT /*+ INDEX_SS USE_DESC_IDX */ a, b, id, d FROM t WHERE b = 111 USING INDEX i_ad",
      "SELECT a, b, id, d FROM t WHERE b = 111 USING INDEX NONE ORDER BY a, b DESC, id DESC", { "(index skip scan)" }
    },
    {
      "SELECT /*+ INDEX_LS */ DISTINCT a FROM t WHERE a >= 0 USING INDEX i_ab",
      "SELECT DISTINCT a FROM t WHERE a >= 0 USING INDEX NONE ORDER BY a", { "(covers)", "(loose index scan" }
    },
    {
      "SELECT /*+ INDEX_LS */ DISTINCT a, b FROM t WHERE a > 0 AND b < 60 USING INDEX i_ab",
      "SELECT DISTINCT a, b FROM t WHERE a > 0 AND b < 60 USING INDEX NONE ORDER BY a, b", { "(loose index scan" }
    }
  });
}

TEST (BtreeScan, ASkipScanFindsAKeyWhoseFirstColumnTheLeafKeepsOnce)
{
  // the value n of the first column has 2 n + 1 keys, about 15 of which fill a leaf (a digest does not compress). Without the
  // first 40 keys, the first key of a value is in a leaf that had no other value, which keeps that value once
  auto text = [] (const std::string &n)
  {
    std::string sql = "LPAD (" + n + ", 3, '0')";
    for (int i = 0; i < 12; i++)
      {
	sql += " || SHA2 (" + n + " + " + std::to_string (1000 * i) + ", 512)";
      }
    return sql;
  };
  const std::string insert = "INSERT INTO l SELECT r, TRUNC (SQRT (r), 0), " +
			     text ("CAST (r - POWER (TRUNC (SQRT (r), 0), 2) AS INT)")
			     + " FROM (SELECT ROWNUM r FROM db_class x, db_class y, db_class z LIMIT 4000) s";
  run_all ({ "CREATE TABLE l (id INT, a INT, s VARCHAR (4000))", "CREATE INDEX i_l ON l (a, s)", insert.c_str (),
	     "DELETE FROM l WHERE s < '040'", "UPDATE STATISTICS ON l WITH FULLSCAN" });
  const std::string where = " a, id FROM l WHERE s = " + text ("40");
  const std::string with = "SELECT /*+ INDEX_SS */" + where + " USING INDEX i_l";
  EXPECT_NE (plan_of (with.c_str ()).find ("(index skip scan)"), std::string::npos) << plan_of (with.c_str ());
  const sql_result index = run_sql (with.c_str ());
  EXPECT_EQ (index.error, NO_ERROR) << er_msg ();
  EXPECT_EQ (index.rows.size (), 43U);
  EXPECT_EQ (diff (index, run_sql (("SELECT" + where + " USING INDEX NONE ORDER BY a").c_str ()), true), "");
}

TEST (BtreeScan, GroupsInTheOrderOfTheIndex)
{
  check (
  {
    {
      "SELECT a, COUNT (*), SUM (b) FROM t WHERE a >= 0 GROUP BY a USING INDEX i_ab",
      "SELECT a, COUNT (*), SUM (b) FROM t WHERE a >= 0 GROUP BY a USING INDEX NONE ORDER BY a", { "(covers)" }
    },
    {
      "SELECT a, COUNT (*), MAX (d) FROM t WHERE a >= 0 GROUP BY a USING INDEX i_ab",
      "SELECT a, COUNT (*), MAX (d) FROM t WHERE a >= 0 GROUP BY a USING INDEX NONE ORDER BY a", { "Index scan" }
    },
    {
      "SELECT e, COUNT (*), MAX (d) FROM t WHERE e IN (0, 2) GROUP BY e USING INDEX i_e",
      "SELECT e, COUNT (*), MAX (d) FROM t WHERE e IN (0, 2) GROUP BY e USING INDEX NONE ORDER BY e", { "Index scan" }
    }
  });
}

TEST (BtreeScan, AFilterOfMoreThan32Columns)
{
  // the position of each column in the key is kept in an array that the scan allocates for more than 32 columns
  std::string create = "CREATE TABLE w (id INT", index = "CREATE INDEX i_w ON w (id", where, list;
  for (int i = 0; i < 80; i++)
    {
      const std::string col = "c" + std::to_string (i);
      create += ", " + col + " INT DEFAULT " + std::to_string (i);
      index += ", " + col;
      list += ", " + col;
      where += " AND " + col + " + id > 0";
    }
  run_all ({ (create + ")").c_str (), "INSERT INTO w (id) SELECT id FROM (SELECT ROWNUM id FROM db_class LIMIT 30) x",
	     (index + ")").c_str () });
  const std::string select = "SELECT id" + list + " FROM w WHERE id > 3" + where;
  const sql_result with = run_sql ((select + " USING INDEX i_w").c_str ());
  EXPECT_EQ (with.error, NO_ERROR) << er_msg ();
  EXPECT_EQ (with.rows.size (), 27U);
  EXPECT_EQ (diff (with, run_sql ((select + " USING INDEX NONE ORDER BY id").c_str ()), true), "");
}

namespace
{
  // a parent with a key that has 9,000 children, and one without a child
  void make_family (const std::string &actions)
  {
    (void) run_sql ("DROP TABLE IF EXISTS child");
    (void) run_sql ("DROP TABLE IF EXISTS parent");
    run_all ({ "CREATE TABLE parent (p INT, q VARCHAR (10), PRIMARY KEY (p, q))",
	       "INSERT INTO parent VALUES (1, 'a'), (2, 'b'), (3, 'c')",
	       ("CREATE TABLE child (id INT PRIMARY KEY, p INT, q VARCHAR (10), CONSTRAINT fk_c FOREIGN KEY (p, q)"
		" REFERENCES parent (p, q) " + actions + ")").c_str (),
	       "INSERT INTO child SELECT ROWNUM, CASE WHEN MOD (ROWNUM, 4) = 0 THEN 2 ELSE 1 END,"
	       " CASE WHEN MOD (ROWNUM, 4) = 0 THEN 'b' ELSE 'a' END FROM db_class x, db_class y, db_class z LIMIT 12000" });
  }

  // the numbers of the children of 1, of 2 and of nobody
  std::string children ()
  {
    const sql_result r = run_sql ("SELECT COUNT (CASE WHEN p = 1 THEN 1 END), COUNT (CASE WHEN p = 2 THEN 1 END),"
				  " COUNT (CASE WHEN p IS NULL THEN 1 END), COUNT (CASE WHEN p = 9 THEN 1 END) FROM child");
    return r.rows.empty () ? "none" : row_text (r.rows[0]);
  }

  std::string counts (int one, int two, int null, int nine)
  {
    return row_text ({ "bigint " + std::to_string (one), "bigint " + std::to_string (two), "bigint " + std::to_string (null),
		       "bigint " + std::to_string (nine) });
  }
}

namespace
{
  // the smallest buffer while it lives, 4,096 OIDs: the children of a key come in several batches
  struct small_buffer
  {
    const float pages = prm_get_float_value (PRM_ID_BT_OID_BUFFER_SIZE);
    explicit small_buffer (bool small)
    {
      prm_set_float_value (PRM_ID_BT_OID_BUFFER_SIZE, small ? 0.05F : pages);
    }
    ~small_buffer ()
    {
      prm_set_float_value (PRM_ID_BT_OID_BUFFER_SIZE, pages);
    }
  };
}

TEST (BtreeScanFk, CascadeReadsEveryChild)
{
  for (const bool small :
       {
	       false, true
       })
    {
      small_buffer buffer (small);
      make_family ("ON DELETE CASCADE");
      EXPECT_EQ (run_sql ("DELETE FROM parent WHERE p = 1").error, NO_ERROR) << er_msg ();
      EXPECT_EQ (children (), counts (0, 3000, 0, 0));
      EXPECT_EQ (run_sql ("DELETE FROM parent WHERE p = 3").error, NO_ERROR) << er_msg ();
      EXPECT_EQ (children (), counts (0, 3000, 0, 0));
    }
}

TEST (BtreeScanFk, SetNullReadsEveryChild)
{
  for (const bool small :
       {
	       false, true
       })
    {
      small_buffer buffer (small);
      make_family ("ON DELETE SET NULL ON UPDATE SET NULL");
      EXPECT_EQ (run_sql ("DELETE FROM parent WHERE p = 1").error, NO_ERROR) << er_msg ();
      EXPECT_EQ (children (), counts (0, 3000, 9000, 0));
      EXPECT_EQ (run_sql ("UPDATE parent SET p = 9 WHERE p = 2").error, NO_ERROR) << er_msg ();
      EXPECT_EQ (children (), counts (0, 0, 12000, 0));
    }
}

TEST (BtreeScanFk, RestrictAndNoActionRefuse)
{
  for (const char *actions :
       { "ON DELETE RESTRICT ON UPDATE RESTRICT", "ON DELETE NO ACTION ON UPDATE NO ACTION"
       })
    {
      make_family (actions);
      EXPECT_EQ (run_sql ("DELETE FROM parent WHERE p = 1").error, ER_FK_RESTRICT) << actions;
      EXPECT_NE (std::string (er_msg ()).find ("fk_c"), std::string::npos) << er_msg ();
      EXPECT_EQ (run_sql ("UPDATE parent SET p = 9 WHERE p = 2").error, ER_FK_RESTRICT) << actions;
      EXPECT_EQ (run_sql ("DELETE FROM parent WHERE p = 3").error, NO_ERROR) << actions << ": " << er_msg ();
      EXPECT_EQ (children (), counts (9000, 3000, 0, 0));
    }
}

TEST (BtreeScanFk, AddingAForeignKeyChecksEveryKey)
{
  // the two indexes have the same order, the opposite order, and one that must be looked up key by key
  for (const char *key :
       { "p, q", "p DESC, q DESC", "p, q DESC"
       })
    {
      (void) run_sql ("DROP TABLE IF EXISTS child");
      (void) run_sql ("DROP TABLE IF EXISTS parent");
      run_all ({ "CREATE TABLE parent (p INT, q INT)", ("ALTER TABLE parent ADD PRIMARY KEY (" + std::string (key) + ")").c_str (),
		 "INSERT INTO parent SELECT ROWNUM, MOD (ROWNUM, 10) FROM db_class x, db_class y LIMIT 1000",
		 "CREATE TABLE child (p INT, q INT)", "INSERT INTO child SELECT p, q FROM parent WHERE MOD (p, 3) = 0",
		 "INSERT INTO child SELECT p, q FROM parent WHERE MOD (p, 7) = 0", "INSERT INTO child VALUES (5, NULL), (NULL, NULL)"
	       });
      const char *add = "ALTER TABLE child ADD CONSTRAINT fk_add FOREIGN KEY (p, q) REFERENCES parent (p, q)";
      EXPECT_EQ (run_sql (add).error, NO_ERROR) << key << ": " << er_msg ();
      run_all ({ "ALTER TABLE child DROP CONSTRAINT fk_add", "INSERT INTO child VALUES (999, 5)" });
      EXPECT_EQ (run_sql (add).error, ER_FK_INVALID) << key;
      EXPECT_NE (std::string (er_msg ()).find ("{999, 5}"), std::string::npos) << key << ": " << er_msg ();
      (void) db_abort_transaction ();
    }
}

namespace
{
  std::vector<std::string> *Messages;

  // the messages of the errors that checkdb sets, without the numbers of volumes, pages and files
  void keep_message (unsigned int)
  {
    if (Messages != nullptr && (er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE1
				|| er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE2
				|| er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE3
				|| er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE4
				|| er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE5
				|| er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE6
				|| er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE7
				|| er_errid () == ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE8))
      {
	Messages->push_back (std::to_string (er_errid ()) + " " + er_msg ());
      }
  }

  struct index_info
  {
    OID class_oid;
    BTID btid;
  };

  void find_index (const char *table, const char *name, index_info &info)
  {
    THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
    int cache = -1;
    BTID_SET_NULL (&info.btid);
    COPY_OID (&info.class_oid, ws_oid (db_find_class (table)));
    OR_CLASSREP *rep = heap_classrepr_get (thread_p, &info.class_oid, nullptr, NULL_REPRID, &cache);
    ASSERT_NE (rep, nullptr);
    for (int i = 0; i < rep->n_indexes; i++)
      {
	if (strcmp (rep->indexes[i].btname, name) == 0)
	  {
	    info.btid = rep->indexes[i].btid;
	  }
      }
    heap_classrepr_free_and_init (rep, &cache);
    ASSERT_FALSE (BTID_IS_NULL (&info.btid));
  }

  // checkdb of one table; the messages of its errors
  std::vector<std::string> checkdb (index_info &info, int &error)
  {
    std::vector<std::string> messages;
    Messages = &messages;
    er_log_handler_t old = er_register_log_handler (keep_message);
    error = xboot_check_db_consistency (thread_get_thread_entry_info (), CHECKDB_ALL_CHECK_EXCEPT_PREV_LINK,
					&info.class_oid, 1,
					nullptr);
    (void) er_register_log_handler (old);
    Messages = nullptr;
    return messages;
  }

  OID oid_of (const char *table, int id)
  {
    OID oid = OID_INITIALIZER;
    const std::string sql = "SELECT " + std::string (table) + " FROM " + table + " WHERE id = " + std::to_string (id);
    DB_SESSION *session = db_open_buffer (sql.c_str ());
    DB_QUERY_RESULT *query = nullptr;
    DB_VALUE value;
    EXPECT_GE (db_execute_statement (session, db_compile_statement (session), &query), 0) << er_msg ();
    EXPECT_EQ (db_query_first_tuple (query), DB_CURSOR_SUCCESS);
    EXPECT_EQ (db_query_get_tuple_value (query, 0, &value), NO_ERROR);
    COPY_OID (&oid, ws_oid (db_get_object (&value)));
    db_query_end (query);
    db_close_session (session);
    return oid;
  }
}

TEST (BtreeScanCheckdb, NamesWhatDoesNotFit)
{
  for (const char *index :
       { "i_ck", "u_ck"
       })
    {
      const bool unique = index[0] == 'u';
      (void) run_sql ("DROP TABLE IF EXISTS ck");
      run_all ({ "CREATE TABLE ck (id INT, k INT) DONT_REUSE_OID",
		 unique ? "CREATE UNIQUE INDEX u_ck ON ck (k)" : "CREATE INDEX i_ck ON ck (k)",
		 "INSERT INTO ck SELECT ROWNUM, ROWNUM * 10 FROM db_class x, db_class y, db_class z LIMIT 5000" });
      THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
      index_info info;
      int error;
      ASSERT_NO_FATAL_FAILURE (find_index ("ck", index, info));
      EXPECT_EQ (checkdb (info, error).size (), 0U) << index;
      EXPECT_EQ (error, NO_ERROR) << index << ": " << er_msg ();

      // the entry of a row goes, and an entry of a row that is not there comes
      OID oid = oid_of ("ck", 1234), nobody = oid;
      nobody.slotid = 4000;	// the upper bits of a slot id are flags in a leaf
      DB_VALUE key;
      int is_unique = 0;
      btree_unique_stats stats;
      db_make_int (&key, 12340);
      ASSERT_EQ (btree_physical_delete (thread_p, &info.btid, &key, &oid, &info.class_oid, &is_unique, MULTI_ROW_DELETE,
					&stats),
		 NO_ERROR) << er_msg ();
      const std::string no_entry = std::to_string (ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE1);
      const std::string no_row = std::to_string (ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE2);
      const std::string counts = std::to_string (unique ? ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE4
				 : ER_LC_INCONSISTENT_BTREE_ENTRY_TYPE3);
      std::vector<std::string> messages = checkdb (info, error);
      EXPECT_NE (error, NO_ERROR) << index;
      ASSERT_EQ (messages.size (), 2U) << index;
      EXPECT_EQ (messages[0].find (no_entry), 0U) << messages[0];
      EXPECT_NE (messages[0].find (std::string ("INDEX ") + index + " ON CLASS public.ck"), std::string::npos) << messages[0];
      EXPECT_NE (messages[0].find ("key 12340 entry"), std::string::npos) << messages[0];
      EXPECT_EQ (messages[1].find (counts), 0U) << messages[1];
      EXPECT_NE (messages[1].find ("5000"), std::string::npos) << messages[1];
      EXPECT_NE (messages[1].find ("4999"), std::string::npos) << messages[1];

      ASSERT_EQ (btree_insert (thread_p, &info.btid, &key, &info.class_oid, &nobody, MULTI_ROW_INSERT, &stats, &is_unique,
			       nullptr),
		 NO_ERROR) << er_msg ();
      messages = checkdb (info, error);
      EXPECT_NE (error, NO_ERROR) << index;
      ASSERT_EQ (messages.size (), 2U) << index;
      EXPECT_EQ (messages[0].find (no_entry), 0U) << messages[0];
      EXPECT_EQ (messages[1].find (no_row), 0U) << messages[1];
      EXPECT_NE (messages[1].find ("|4000 entry"), std::string::npos) << messages[1];
      (void) db_abort_transaction ();
    }
}

namespace
{
  // a reader of the index (a, b) of a table m: what a scan with BTREE_SCAN_ARGS of its own does
  struct reader
  {
    BTREE_SCAN bts;
    BTREE_SCAN_ARGS args;
    std::vector<std::pair<int, int>> batch;	// a and b of each object of the batch
    int keys_seen = 0;				// calls of the key filter
    int in_prefix = 0;				// objects of a leaf that keeps the first columns of its keys once
    int fail_at = 0;				// it fails at this call; 0 for never
    int stop_after = 0;				// take_object ends the scan after so many objects; 0 for never
    bool decided = false;			// what is outside of the scan has looked at the current key
    bool wanted = false;
    std::pair<int, int> key;
  };

  std::pair<int, int> key_of (BTREE_SCAN *bts)
  {
    int ab[2];
    for (int i = 0; i < 2; i++)
      {
	DB_VALUE v;
	const bool in_prefix = bts->is_cur_key_compressed && i < bts->common_prefix_size;
	EXPECT_EQ (pr_midxkey_get_element_nocopy (db_get_midxkey (in_prefix ? &bts->common_prefix_key : &bts->cur_key), i, &v,
		   nullptr, nullptr), NO_ERROR);
	ab[i] = db_get_int (&v);
      }
    return { ab[0], ab[1] };
  }

  int take (THREAD_ENTRY *, BTREE_SCAN *bts, OID *, bool *stop)
  {
    reader *r = (reader *) bts->args->owner;
    r->batch.push_back (key_of (bts));
    r->in_prefix += bts->is_cur_key_compressed;
    BTS_INCREMENT_READ_OIDS (bts);
    if (r->stop_after != 0 && bts->n_oids_read == r->stop_after)
      {
	bts->end_scan = true;
	*stop = true;
      }
    return NO_ERROR;
  }

  int look_at_key (THREAD_ENTRY *, BTREE_SCAN *bts, bool *qualifies)
  {
    reader *r = (reader *) bts->args->owner;
    r->keys_seen++;
    r->decided = false;
    r->key = key_of (bts);
    *qualifies = true;
    if (r->keys_seen == r->fail_at)
      {
	er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_ZERO_DIVIDE, 0);
	return ER_QPROC_ZERO_DIVIDE;
      }
    return NO_ERROR;
  }

  int only_b_is_3 (THREAD_ENTRY *thread_p, BTREE_SCAN *bts, bool *qualifies)
  {
    const int error = look_at_key (thread_p, bts, qualifies);
    *qualifies = ((reader *) bts->args->owner)->key.second == 3;
    return error;
  }

  // the key goes out alone; its objects are read when what is outside wants them
  int key_then_objects (THREAD_ENTRY *thread_p, BTREE_SCAN *bts)
  {
    const reader *r = (const reader *) bts->args->owner;
    if (!r->decided)
      {
	bts->end_one_iteration = true;
	return NO_ERROR;
      }
    if (!r->wanted)
      {
	bts->key_status = BTS_KEY_IS_CONSUMED;
	return NO_ERROR;
      }
    return btree_range_scan_select_visible_oids (thread_p, bts);
  }

  void open (reader &r)
  {
    BTREE_INIT_SCAN (&r.bts);
    btree_init_scan_args (&r.args, nullptr, nullptr);
    r.args.owner = &r;
    r.args.take_object = take;
    r.args.max_objects = 256;
    r.args.max_objects_of_key = 4096;
  }

  // the next batch; no page is held after it
  int next (reader &r, index_info &info, BTREE_RANGE_SCAN_PROCESS_KEY_FUNC *key_func)
  {
    THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
    const int held = pgbuf_get_hold_count (thread_p);
    r.batch.clear ();
    int error = btree_prepare_bts (thread_p, &r.bts, &info.btid, &r.args, nullptr, &info.class_oid, nullptr, nullptr, false,
				   nullptr);
    if (error == NO_ERROR)
      {
	error = btree_range_scan (thread_p, &r.bts, key_func);
      }
    EXPECT_EQ (pgbuf_get_hold_count (thread_p), held);
    return error;
  }

  // 20,000 objects of 20 keys (a, b), 1,000 for each: every key has overflow pages; and one row for each key of i_few
  void make_many (index_info &many, index_info &few)
  {
    (void) run_sql ("DROP TABLE IF EXISTS m");
    run_all ({ "CREATE TABLE m (id INT, a INT, b INT)",
	       "INSERT INTO m SELECT r, MOD (r, 2), MOD (TRUNC (r / 2, 0), 10)"
	       " FROM (SELECT ROWNUM r FROM db_class x, db_class y, db_class z LIMIT 20000) s",
	       "CREATE INDEX i_many ON m (a, b)", "CREATE INDEX i_few ON m (id, b)" });
    ASSERT_NO_FATAL_FAILURE (find_index ("m", "i_many", many));
    ASSERT_NO_FATAL_FAILURE (find_index ("m", "i_few", few));
  }
}

TEST (BtreeScanArgs, ABatchIsFilteredAfterTheLeafIsLetGo)
{
  index_info many, few;
  ASSERT_NO_FATAL_FAILURE (make_many (many, few));
  for (index_info *info :
       {
	       &few, &many
       })
    {
      reader r;
      open (r);
      size_t objects = 0, passed = 0, batches = 0, largest = 0;
      std::pair<int, int> last (-1, -1);
      do
	{
	  ASSERT_EQ (next (r, *info, btree_range_scan_select_visible_oids), NO_ERROR) << er_msg ();
	  for (const std::pair<int, int> &key : r.batch)
	    {
	      EXPECT_LE (last, key);
	      last = key;
	      passed += key.second == 3;
	    }
	  objects += r.batch.size ();
	  largest = std::max (largest, r.batch.size ());
	  batches++;
	}
      while (!BTREE_END_OF_SCAN (&r.bts));
      EXPECT_EQ (objects, 20000U);
      EXPECT_EQ (passed, 2000U);
      // a key with more objects than max_objects comes as a whole, one with fewer never brings a batch over it
      EXPECT_EQ (largest, info == &few ? 256U : 1000U);
      EXPECT_EQ (batches, info == &few ? 20000U / 256U + 1U : 20U);
      btree_scan_clear_key (&r.bts);
    }
}

TEST (BtreeScanArgs, AKeyIsWholeWhenItsLeafKeepsTheFirstColumnOnce)
{
  // the index is there when the rows come: the leaves split, and those in the middle have one value of a
  (void) run_sql ("DROP TABLE IF EXISTS s");
  run_all ({ "CREATE TABLE s (a INT, b INT)", "CREATE INDEX i_same ON s (a, b)",
	     "INSERT INTO s SELECT MOD (r, 2), r FROM (SELECT ROWNUM r FROM db_class x, db_class y, db_class z LIMIT 20000) s" });
  index_info info;
  ASSERT_NO_FATAL_FAILURE (find_index ("s", "i_same", info));
  reader r;
  open (r);
  std::pair<int, int> last (-1, -1);
  int objects = 0;
  do
    {
      ASSERT_EQ (next (r, info, btree_range_scan_select_visible_oids), NO_ERROR) << er_msg ();
      for (const std::pair<int, int> &key : r.batch)
	{
	  EXPECT_LT (last, key);
	  EXPECT_EQ (key.first, key.second % 2);
	  last = key;
	  objects++;
	}
    }
  while (!BTREE_END_OF_SCAN (&r.bts));
  EXPECT_EQ (objects, 20000);
  EXPECT_GT (r.in_prefix, 10000);
  btree_scan_clear_key (&r.bts);
}

TEST (BtreeScanArgs, AKeyIsReadInPartsAndNoObjectTwice)
{
  index_info many, few;
  ASSERT_NO_FATAL_FAILURE (make_many (many, few));
  reader r;
  open (r);
  r.args.max_objects_of_key = 700;	// a leaf record or an overflow page of this index has fewer objects
  size_t objects = 0, parts = 0;
  do
    {
      ASSERT_EQ (next (r, many, btree_range_scan_select_visible_oids), NO_ERROR) << er_msg ();
      EXPECT_LE (r.batch.size (), 700U);
      objects += r.batch.size ();
      parts += r.bts.is_key_partially_processed;
    }
  while (!BTREE_END_OF_SCAN (&r.bts));
  EXPECT_EQ (objects, 20000U);
  EXPECT_GE (parts, 20U);
  btree_scan_clear_key (&r.bts);
}

TEST (BtreeScanArgs, AKeyFilterKeepsTheObjectsOfTheOtherKeysUnread)
{
  index_info many, few;
  ASSERT_NO_FATAL_FAILURE (make_many (many, few));
  reader r;
  open (r);
  r.args.key_filter = only_b_is_3;
  size_t objects = 0;
  do
    {
      ASSERT_EQ (next (r, many, btree_range_scan_select_visible_oids), NO_ERROR) << er_msg ();
      objects += r.batch.size ();
    }
  while (!BTREE_END_OF_SCAN (&r.bts));
  EXPECT_EQ (objects, 2000U);
  EXPECT_EQ (r.bts.n_oids_read, 2000);
  EXPECT_EQ (r.keys_seen, 20);		// not again when the scan goes on at the same key
  btree_scan_clear_key (&r.bts);
}

TEST (BtreeScanArgs, AKeyGoesOutAloneAndItsObjectsComeAfterTheFilter)
{
  index_info many, few;
  ASSERT_NO_FATAL_FAILURE (make_many (many, few));
  reader r;
  open (r);
  r.args.key_filter = look_at_key;
  size_t objects = 0, looks = 0;
  while (true)
    {
      ASSERT_EQ (next (r, many, key_then_objects), NO_ERROR) << er_msg ();
      objects += r.batch.size ();
      if (BTREE_END_OF_SCAN (&r.bts))
	{
	  break;
	}
      if (!r.decided)
	{
	  // no page is held here: a filter may wait or read a heap page
	  EXPECT_NE (VPID_ISNULL (&r.bts.leaf_rec_info.ovfl), true);	// the key says that it has many objects
	  r.wanted = r.key.second == 3;
	  r.decided = true;
	  looks++;
	}
    }
  EXPECT_EQ (looks, 20U);
  EXPECT_EQ (r.keys_seen, 20);
  EXPECT_EQ (objects, 2000U);
  EXPECT_EQ (r.bts.n_oids_read, 2000);
  btree_scan_clear_key (&r.bts);
}

TEST (BtreeScanArgs, AnErrorAndAStopLetTheLeafGo)
{
  index_info many, few;
  ASSERT_NO_FATAL_FAILURE (make_many (many, few));
  reader failing;
  open (failing);
  failing.args.key_filter = look_at_key;
  failing.fail_at = 100;
  EXPECT_EQ (next (failing, few, btree_range_scan_select_visible_oids), ER_QPROC_ZERO_DIVIDE);
  EXPECT_EQ (failing.batch.size (), 99U);
  btree_scan_clear_key (&failing.bts);

  reader stopping;
  open (stopping);
  stopping.stop_after = 1700;
  size_t objects = 0;
  do
    {
      ASSERT_EQ (next (stopping, many, btree_range_scan_select_visible_oids), NO_ERROR) << er_msg ();
      objects += stopping.batch.size ();
    }
  while (!BTREE_END_OF_SCAN (&stopping.bts));
  EXPECT_EQ (objects, 1700U);
  btree_scan_clear_key (&stopping.bts);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
