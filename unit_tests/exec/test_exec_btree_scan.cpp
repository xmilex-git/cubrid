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
 */

#include "exec_diff.hpp"
#include "exec_server_env.hpp"

#include <unistd.h>

#include <cstdio>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "btree.h"
#include "btree_load.h"
#include "heap_file.h"
#include "locator_sr.h"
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

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
