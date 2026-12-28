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
 * test_exec_rowset_expr_effects.cpp - expressions that do more than compute (rowset_expr.h, CBRD-28988)
 *
 * A serial, a session variable, a seeded random call: how often they run, in which order and for which rows is seen, by the
 * next row and by the next statement. Each case runs on the row path, by the program in batches of 1, 65 and 1,024 rows, and
 * as the statement itself. The rows, the values, the error and the state that is left must be the same.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_diff.hpp"
#include "exec_expr_rows.hpp"
#include "exec_row_path.hpp"
#include "exec_server_env.hpp"
#include "exec_tuple_set.hpp"

#include <sys/resource.h>

#include <climits>
#include <cstdlib>
#include <cstring>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "dbtype.h"
#include "error_code.h"
#include "fetch.h"
#include "heap_file.h"
#include "internal_lob_file.hpp"
#include "page_buffer.h"
#include "query_manager.h"
#include "rowset_expr_emit.h"
#include "string_opfunc.h"
#include "xserver_interface.h"

using namespace exec_test;

namespace
{
  const int NONE = INT_MIN;	// a NULL

  // the columns of ef_t: a INT, b INT, s VARCHAR (20), n NUMERIC (10, 2), d DOUBLE, t DATETIME, x BIT VARYING (64)
  value_row row (int a, int b, const char *s = "s")
  {
    value_row values (7);
    const int ints[] = { a, b };
    for (int i = 0; i < 2; i++)
      {
	if (ints[i] == NONE)
	  {
	    db_value_domain_init (&values[i], DB_TYPE_INTEGER, 0, 0);
	  }
	else
	  {
	    db_make_int (&values[i], ints[i]);
	  }
      }
    if (s == nullptr)
      {
	db_value_domain_init (&values[2], DB_TYPE_VARCHAR, 20, 0);
	db_string_put_cs_and_collation (&values[2], LANG_SYS_CODESET, LANG_SYS_COLLATION);
      }
    else
      {
	db_make_varchar (&values[2], 20, s, (int) strlen (s), LANG_SYS_CODESET, LANG_SYS_COLLATION);
      }
    DB_VALUE number;
    db_make_int (&number, a == NONE ? 0 : a);
    TP_DOMAIN *const numeric = tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, 10, 2, nullptr, 0);
    EXPECT_EQ (tp_value_cast (&number, &values[3], numeric, false), DOMAIN_COMPATIBLE);
    db_make_double (&values[4], b == NONE ? 0.5 : b / 4.0);
    DB_DATETIME datetime = { 2460000U + (unsigned int) (a == NONE ? 0 : a), 1000U };
    db_make_datetime (&values[5], &datetime);
    db_make_varbit (&values[6], 64, "abcdefgh", 64);
    return values;
  }

  // cnt rows; a is the number of the row from 1, b counts down to 1, and one row can have b = 0
  std::vector<value_row> rows_of (int cnt, int zero_at = 0)
  {
    static const char *const strings[] = { "", "one", "two", "a longer string" };
    std::vector<value_row> rows;
    for (int i = 1; i <= cnt; i++)
      {
	rows.push_back (row (i % 11 == 0 ? NONE : i, i == zero_at ? 0 : cnt - i + 1, i % 7 == 0 ? nullptr : strings[i % 4]));
      }
    return rows;
  }

  const char *const STATE =
	  "SELECT ef_s.CURRENT_VALUE, ef_c.CURRENT_VALUE, ef_few.CURRENT_VALUE, @rn, @s, @n, @d, @t, @x,"
	  " TYPEOF (@rn), TYPEOF (@s), TYPEOF (@n), LAST_INSERT_ID () FROM db_root";

  class ExprEffects : public ::testing::Test
  {
    protected:
      static void sql (const std::string &text)
      {
	EXPECT_GE (run_sql (text.c_str ()).error, 0) << text << ": " << er_msg ();
      }

      static void SetUpTestSuite ()
      {
	static bool made = false;	// the suites share the tables
	if (made)
	  {
	    return;
	  }
	made = true;
	const char *const columns =
		" (a INT, b INT, s VARCHAR (20), n NUMERIC (10, 2), d DOUBLE, t DATETIME, x BIT VARYING (64))";
	sql (std::string ("CREATE TABLE ef_t") + columns);
	sql (std::string ("CREATE TABLE ef_filled") + columns);
	sql ("CREATE TABLE ef_ai (id INT AUTO_INCREMENT (100, 1), v INT)");
	sql ("CREATE TABLE ef_lob (bl BLOB, cl CLOB)");
	sql ("CREATE SERIAL ef_s START WITH 1");
	sql ("CREATE SERIAL ef_c START WITH 1 INCREMENT BY 2 CACHE 10");
	sql ("CREATE SERIAL ef_few START WITH 1 MAXVALUE 40 NOCYCLE");
	sql ("INSERT INTO ef_ai (v) VALUES (1)");
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }

      // what a run finds: every run of a case starts here
      static void reset ()
      {
	for (const char *text :
	     {
		     "ALTER SERIAL ef_s START WITH 1", "ALTER SERIAL ef_c START WITH 1", "ALTER SERIAL ef_few START WITH 1",
		     "SET @rn = 0", "SET @s = 'start'", "SET @n = 0.5", "SET @d = 0e0", "SET @t = DATETIME'2026-01-01 00:00:00'",
		     "SET @x = X'00'"
	     })
	  {
	    sql (text);
	  }
      }

      // the generator RANDOM () draws from; a statement draws from it too, so this comes just before a run
      static void seed_thread ()
      {
	srand48_r (77, qmgr_get_rand_buf (thread_get_thread_entry_info ()));
      }

      static std::vector<std::vector<std::string>> state ()
      {
	const sql_result result = run_sql (STATE);
	EXPECT_EQ (result.error, NO_ERROR) << er_msg ();
	return result.rows;
      }

      static std::string statement (const std::string &list_and_where, const char *table)
      {
	const std::string::size_type at = list_and_where.find (" WHERE ");
	return "SELECT " + list_and_where.substr (0, at) + " FROM " + table
	       + (at == std::string::npos ? "" : list_and_where.substr (at));
      }

      // error: the one that ends the case, at some row; most: a LIMIT
      void same (const std::string &list_and_where, const std::vector<value_row> &rows, int error = NO_ERROR, size_t most = 0,
		 uint32_t flags = UINT32_MAX, bool session_is_fixed = false)
      {
	SCOPED_TRACE (list_and_where + ", " + std::to_string (rows.size ()) + " rows, limit " + std::to_string (most));
	reset ();
	row_path path ("ef_t", statement (list_and_where, "ef_t"));
	ASSERT_TRUE (path.ok ());
	// a condition without a column is not one of the scan: the case would not test it
	ASSERT_EQ (path.where () != nullptr, list_and_where.find (" WHERE ") != std::string::npos);
	path.set_constants (1234567, 0.25);
	seed_thread ();
	const row_outcome want = path.run (rows, most);
	const auto want_state = state ();
	EXPECT_EQ (want.error, error) << want.message;
	EXPECT_TRUE (!want.rows.empty () || rows.size () < 50);

	for (uint16_t cap :
	     {
		     1, 65, 1024
	     })
	  {
	    SCOPED_TRACE (cap);
	    reset ();
	    expr_rows program (path, "ef_t", cap, true, session_is_fixed);
	    ASSERT_TRUE (program.native ());
	    ASSERT_TRUE (program.ok ());
	    if (flags != UINT32_MAX)
	      {
		EXPECT_EQ (program.prog ()->flags, flags);
	      }
	    // a second execution of the context starts from nothing too
	    for (int execution = 0; execution < 2; execution++)
	      {
		reset ();
		program.ctx ()->stmt_const.lrand = 1234567;
		program.ctx ()->stmt_const.drand = 0.25;
		seed_thread ();
		const row_outcome got = program.run (rows, nullptr, most);
		program.release ();
		if (most != 0 && cap > 1 && ! (program.prog ()->flags & ROWSET_EXPR_ROW_ORDER))
		  {
		    // the batch has more rows than the LIMIT takes; nobody sees that later
		    ASSERT_GE (got.rows.size (), want.rows.size ());
		    EXPECT_TRUE (std::equal (want.values.begin (), want.values.end (), got.values.begin ()));
		    EXPECT_EQ (state (), want_state);
		    continue;
		  }
		EXPECT_EQ (got.rows, want.rows);
		EXPECT_EQ (got.values, want.values);
		EXPECT_EQ (got.error, want.error) << got.message;
		EXPECT_EQ (got.message, want.message);
		EXPECT_EQ (state (), want_state);
	      }
	  }
	of_statement (list_and_where, rows, most);
      }

      void of_statement (const std::string &list_and_where, const std::vector<value_row> &rows, size_t most)
      {
	if (list_and_where.find ("RAND (") != std::string::npos || list_and_where.find ("RANDOM (") != std::string::npos)
	  {
	    // its constants and the thread's generator are its own
	    static const std::set<std::string> of_seeds = { "RAND (1), RAND (1), DRAND (2), RANDOM (3), DRANDOM (4)" };
	    if (of_seeds.count (list_and_where) == 0)
	      {
		return;
	      }
	  }
	fill (rows);
	// a scan does not give the rows in the order of the insert, and a serial counts them as they come
	const std::vector<value_row> scanned = in_scan_order (rows);
	ASSERT_EQ (scanned.size (), rows.size ());
	reset ();
	// one of its own: a generator with a seed goes on where the last run ended
	row_path path ("ef_t", statement (list_and_where, "ef_t"));
	ASSERT_TRUE (path.ok ());
	path.set_constants (1234567, 0.25);
	seed_thread ();
	const row_outcome want = path.run (scanned, most);
	const auto want_state = state ();
	reset ();
	const sql_result result = run_sql ((statement (list_and_where, "ef_filled")
					    + (most == 0 ? "" : " LIMIT " + std::to_string (most))).c_str ());
	EXPECT_EQ (result.error, want.error);
	if (want.error == NO_ERROR)
	  {
	    std::vector<std::vector<std::string>> values = result.rows;
	    for (auto &texts : values)
	      {
		for (std::string &text : texts)
		  {
		    text = text.size () >= 5 && text.compare (text.size () - 5, 5, " NULL") == 0 ? "NULL" : text;
		  }
	      }
	    EXPECT_EQ (values, want.values);
	  }
	EXPECT_EQ (state (), want_state);
	sql ("TRUNCATE TABLE ef_filled");
      }

      // b is another one in every row
      static std::vector<value_row> in_scan_order (const std::vector<value_row> &rows)
      {
	std::map<std::string, const value_row *> by_b;
	for (const value_row &one : rows)
	  {
	    by_b[DB_IS_NULL (&one[1]) ? "NULL" : std::to_string (db_get_int (&one[1]))] = &one;
	  }
	EXPECT_EQ (by_b.size (), rows.size ());
	std::vector<value_row> scanned;
	for (const auto &texts : run_sql ("SELECT b FROM ef_filled").rows)
	  {
	    // the type, then the value
	    const auto found = by_b.find (texts[0].substr (texts[0].rfind (' ') + 1));
	    if (found != by_b.end ())
	      {
		scanned.push_back (*found->second);
	      }
	  }
	return scanned;
      }

      static void fill (const std::vector<value_row> &rows)
      {
	std::string insert;
	for (size_t r = 0; r < rows.size (); r++)
	  {
	    insert += insert.empty () ? "INSERT INTO ef_filled VALUES (" : ", (";
	    for (size_t i = 0; i < rows[r].size (); i++)
	      {
		string_buffer sb;
		db_value_printer (sb, false, true).describe_value (&rows[r][i]);
		insert += (i == 0 ? "" : ", ") + std::string (DB_IS_NULL (&rows[r][i]) ? "NULL" : sb.get_buffer ());
	      }
	    insert += ")";
	    if (r % 100 == 99 || r + 1 == rows.size ())
	      {
		sql (insert);
		insert.clear ();
	      }
	  }
      }

      void same_for_all_sizes (const std::string &list_and_where, uint32_t flags = UINT32_MAX)
      {
	same (list_and_where, rows_of (1), NO_ERROR, 0, flags);
	same (list_and_where, rows_of (65), NO_ERROR, 0, flags);
	same (list_and_where, rows_of (1030), NO_ERROR, 0, flags);
	same (list_and_where, rows_of (65), NO_ERROR, 7, flags);
      }
  };

  const uint32_t SERIAL_FLAGS = ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_NO_PAGE;
  const uint32_t VARIABLE_FLAGS = ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION;
}

TEST_F (ExprEffects, ASerialIsDrawnAsOftenAndInTheSameOrder)
{
  same_for_all_sizes ("ef_s.NEXT_VALUE, a, ef_s.NEXT_VALUE", SERIAL_FLAGS);
  same_for_all_sizes ("ef_s.NEXT_VALUE, ef_s.CURRENT_VALUE", SERIAL_FLAGS);
  // three values a call from a cache of ten
  same_for_all_sizes ("SERIAL_NEXT_VALUE (ef_c, 3), ef_c.CURRENT_VALUE", SERIAL_FLAGS);
}

TEST_F (ExprEffects, ASerialIsNotDrawnForARowThatIsDropped)
{
  const std::vector<value_row> rows = rows_of (300);
  same ("a, ef_s.NEXT_VALUE WHERE a > 100", rows);
  same ("a, ef_s.NEXT_VALUE WHERE a > 100", rows, NO_ERROR, 5);
  // below CASE and AND
  same ("CASE WHEN a > 100 AND ef_s.NEXT_VALUE > 5 THEN 1 WHEN ef_c.NEXT_VALUE > 9 THEN 2 ELSE 3 END, ef_s.NEXT_VALUE",
	rows);
  same ("a WHERE a > 100 AND a > ef_s.NEXT_VALUE", rows);
}

TEST_F (ExprEffects, AnErrorLeavesTheSerialWhereTheRowPathDoes)
{
  const std::vector<value_row> rows = rows_of (100, 70);
  same ("ef_s.NEXT_VALUE, a / b, ef_c.NEXT_VALUE", rows, ER_QPROC_ZERO_DIVIDE);
  same ("ef_s.NEXT_VALUE, a / b, ef_c.NEXT_VALUE", rows, NO_ERROR, 69);
  // the serial itself has no value left after 40 draws
  same ("ef_s.NEXT_VALUE, ef_few.NEXT_VALUE, ef_c.NEXT_VALUE", rows, ER_QPROC_SERIAL_RANGE_OVERFLOW);
  same ("ef_s.NEXT_VALUE, ef_few.NEXT_VALUE, ef_c.NEXT_VALUE", rows, NO_ERROR, 40);
}

TEST_F (ExprEffects, TheRightSideOfXorDrawsASerialAfterAnErrorOfTheLeft)
{
  const std::vector<value_row> rows = rows_of (100, 70);
  same ("a WHERE (a / b > 0) XOR (ef_s.NEXT_VALUE > 40)", rows, ER_QPROC_ZERO_DIVIDE);
  // the serial without a value replaces the error of the left side only from the draw 41 on, before the row 70
  same ("a WHERE (a / b > 0) XOR (ef_few.NEXT_VALUE > 5)", rows, ER_QPROC_SERIAL_RANGE_OVERFLOW);
  same ("a WHERE (ef_s.NEXT_VALUE > 40) XOR (a / b > 0)", rows, ER_QPROC_ZERO_DIVIDE);
  same ("a WHERE ((a / b > 0) XOR (ef_s.NEXT_VALUE > 40)) XOR (ef_c.NEXT_VALUE > 9)", rows, ER_QPROC_ZERO_DIVIDE);
  // a step that has no body for one row runs before the serial
  same ("a WHERE (a / b > 0) XOR (LENGTH (s) >= 0 AND ef_s.NEXT_VALUE > 40)", rows, ER_QPROC_ZERO_DIVIDE);
}

TEST_F (ExprEffects, TheSerialIsDrawnOnceForEachRowOfTheResult)
{
  // the condition fails at the row 70 of 100; from row 51 on it is TRUE
  const std::vector<value_row> rows = rows_of (100, 70);
  same ("a, ef_s.NEXT_VALUE WHERE a / b > 0", rows, ER_QPROC_ZERO_DIVIDE);
  row_path path ("ef_t", "SELECT a, ef_s.NEXT_VALUE FROM ef_t WHERE a / b > 0");
  for (uint16_t cap :
       {
	       1, 1024
       })
    {
      expr_rows program (path, "ef_t", cap);
      ASSERT_TRUE (program.ok ());
      reset ();
      const row_outcome got = program.run (rows);
      EXPECT_EQ (got.error, ER_QPROC_ZERO_DIVIDE);
      EXPECT_EQ (got.rows.size (), 17U);	// 51 to 69 without 55 and 66, whose a is NULL
      const std::string drawn = run_sql ("SELECT ef_s.CURRENT_VALUE FROM db_root").rows[0][0];
      EXPECT_EQ (drawn, "numeric " + std::to_string (got.rows.size ()));
      reset ();
      EXPECT_EQ (program.run (rows, nullptr, 5).rows.size (), 5U);
      EXPECT_EQ (run_sql ("SELECT ef_s.CURRENT_VALUE FROM db_root").rows[0][0], "numeric 5");
    }
}

TEST_F (ExprEffects, ASessionVariableGoesFromRowToRow)
{
  same_for_all_sizes ("@rn := @rn + 1", VARIABLE_FLAGS);
  same_for_all_sizes ("@rn := @rn + 1, a, @rn", VARIABLE_FLAGS);
  same_for_all_sizes ("@rn, @rn := b, @rn := @rn + b, @rn", VARIABLE_FLAGS);
}

TEST_F (ExprEffects, ASessionVariableInAConditionAndBelowIt)
{
  const std::vector<value_row> rows = rows_of (200);
  same ("a, @rn WHERE (@rn := @rn + b) > 700", rows);
  same ("a, @rn := @rn + 1 WHERE a > 100", rows);
  same ("a, @rn := @rn + 1 WHERE a > 100", rows, NO_ERROR, 3);
  same ("CASE WHEN a > 100 THEN a + (@rn := @rn + 1) ELSE a END, @rn", rows);
  same ("CASE WHEN a > 100 THEN 1 WHEN (@rn := @rn + b) > 5000 THEN 2 ELSE 3 END, @rn", rows);
  // the right side of AND only after TRUE and UNKNOWN, that of OR after FALSE and UNKNOWN
  same ("(a > 100 AND (@rn := @rn + 1) > 5), @rn", rows);
  same ("(a > 100 OR (@rn := @rn + 1) > 5), @rn", rows);
}

TEST_F (ExprEffects, ASessionVariableOfEachKindOfValue)
{
  const std::vector<value_row> rows = rows_of (130);
  same ("@s := s, @s", rows);
  same ("@n := n, @n", rows);
  same ("@d := d, @d := @d + d", rows);
  same ("@t, @x, @rn := b", rows);
}

TEST_F (ExprEffects, ASessionVariableIsAssignedForTheRowsThatAreAskedFor)
{
  same ("@rn := b, @s := s", rows_of (200), NO_ERROR, 5);
  same ("a / b, @rn := b", rows_of (200, 70), ER_QPROC_ZERO_DIVIDE);
  same ("@rn := a, @s := s", rows_of (77));	// the last row assigns NULL
}

TEST_F (ExprEffects, ASessionIsReadForEachRowUnlessTheCallerSaysThatItIsFixed)
{
  const std::vector<value_row> rows = rows_of (4);
  for (bool session_is_fixed :
       {
	       false, true
       })
    {
      reset ();
      row_path path ("ef_t", "SELECT @rn, a FROM ef_t");
      expr_rows program (path, "ef_t", 64, true, session_is_fixed);
      ASSERT_TRUE (program.ok ());
      // another node of the statement assigns the variable after each batch it gets
      feed.after_batch = []
      {
	sql ("SET @rn = @rn + 10");
      };
      const row_outcome got = program.run (rows);
      feed.after_batch = nullptr;
      std::vector<std::string> read;
      for (const auto &texts : got.values)
	{
	  read.push_back (texts[0]);
	}
      EXPECT_EQ (read, session_is_fixed ? (std::vector<std::string> { "integer 0", "integer 0", "integer 0", "integer 0" })
		 : (std::vector<std::string> { "integer 0", "integer 10", "integer 20", "integer 30" }));
    }
}

TEST_F (ExprEffects, AnErrorLeavesTheSessionVariableWhereTheRowPathDoes)
{
  const std::vector<value_row> rows = rows_of (100, 70);
  same ("@rn := @rn + 1, a / b, @d := d", rows, ER_QPROC_ZERO_DIVIDE);
  same ("@rn := a / b, @s := s", rows, ER_QPROC_ZERO_DIVIDE);
  same ("a / b, @rn := @rn + 1", rows, NO_ERROR, 69);
}

TEST_F (ExprEffects, ASessionThatTheStatementDoesNotChangeIsReadOnce)
{
  const std::vector<value_row> rows = rows_of (200);
  const uint32_t each = VARIABLE_FLAGS, once = ROWSET_EXPR_SESSION;
  same ("LAST_INSERT_ID (), a, LAST_INSERT_ID ()", rows, NO_ERROR, 0, each);
  same ("LAST_INSERT_ID (), a, LAST_INSERT_ID ()", rows, NO_ERROR, 0, once, true);
  same ("a, @s, @n WHERE a > @rn", rows, NO_ERROR, 0, each);
  same ("a, @s, @n WHERE a > @rn", rows, NO_ERROR, 0, once, true);
  same ("a + @rn, @d, @t", rows, NO_ERROR, 5, once, true);
}

TEST_F (ExprEffects, TheRowCountOfTheSession)
{
  const std::vector<value_row> rows = rows_of (3);
  row_path path ("ef_t", "SELECT RANDOM (), a FROM ef_t");
  ASSERT_TRUE (path.ok ());
  // the client makes a constant of ROW_COUNT () in every statement of this test, so the tree gets the operator here
  path.select_list ()[0]->value.arithptr->opcode = T_ROW_COUNT;
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  ASSERT_EQ (xsession_set_row_count (thread_p, 42), NO_ERROR);
  const row_outcome want = path.run (rows);
  EXPECT_EQ (want.values[0][0], "integer 42");
  for (bool session_is_fixed :
       {
	       false, true
       })
    {
      expr_rows program (path, "ef_t", 64, true, session_is_fixed);
      ASSERT_TRUE (program.ok ());
      EXPECT_EQ (program.prog ()->flags, session_is_fixed ? ROWSET_EXPR_SESSION : VARIABLE_FLAGS);
      EXPECT_TRUE (program.run (rows) == want);
    }
}

TEST_F (ExprEffects, TheLastInsertIdOfTheSessionMoves)
{
  const std::vector<value_row> rows = rows_of (1);
  reset ();
  row_path path ("ef_t", "SELECT LAST_INSERT_ID (), ef_s.CURRENT_VALUE, @n, a FROM ef_t");
  ASSERT_TRUE (path.ok ());
  // the statement was compiled for a NUMERIC without a precision
  sql ("SET @n = CAST (0.5 AS NUMERIC (5, 2))");
  for (bool session_is_fixed :
       {
	       false, true
       })
    {
      expr_rows program (path, "ef_t", 64, true, session_is_fixed);
      ASSERT_TRUE (program.ok ());
      // the first who asks after an INSERT gets the new number
      sql ("INSERT INTO ef_ai (v) VALUES (1)");
      const std::string made = run_sql ("SELECT CAST (MAX (id) AS NUMERIC (38, 0)) FROM ef_ai").rows[0][0];
      DB_VALUE value, *want = nullptr;
      std::vector<int> precisions;
      feed.after_batch = [&]
      {
	ROWSET *const rs = program.state ()->rs;
	if (rs->cnt > 0)
	  {
	    for (uint32_t c = rs->col_cnt - 4U; c < rs->col_cnt - 1U; c++)
	      {
		EXPECT_EQ (rowset_get_dbval (rs, c, 0, &value), NO_ERROR);
		precisions.push_back (db_value_precision (&value));
	      }
	  }
      };
      const row_outcome got = program.run (rows);
      feed.after_batch = nullptr;
      EXPECT_EQ (got.values[0][0], made);
      EXPECT_TRUE (path.run (rows) == got);
      // and in the form that the row path gives a NUMERIC
      val_descr vd = val_descr ();
      ASSERT_EQ (precisions.size (), 3U);
      for (int c = 0; c < 3; c++)
	{
	  ASSERT_EQ (fetch_peek_dbval (thread_get_thread_entry_info (), path.select_list ()[c], &vd, nullptr, nullptr, nullptr,
				       &want), NO_ERROR);
	  EXPECT_EQ (precisions[c], db_value_precision (want)) << c;
	}
    }
}

TEST_F (ExprEffects, NothingIsLeftOfAStringOfTheSession)
{
  const std::vector<value_row> rows = rows_of (200);
  reset ();
  row_path path ("ef_t", "SELECT @s, @s := s, SYS_GUID () FROM ef_t");
  ASSERT_TRUE (path.ok ());
  expr_rows program (path, "ef_t", 64);
  ASSERT_TRUE (program.ok ());
  (void) program.run (rows);
  // with use_system_malloc (the _mc item of a debug build) every allocation of the engine is counted
  const uint64_t before = heap_alloc_count - heap_free_count;
  (void) program.run (rows);
  EXPECT_EQ (heap_alloc_count - heap_free_count, before);
}

TEST_F (ExprEffects, WhatOwnsMemoryIsNotKeptForTheSessionOfAnExecution)
{
  std::vector<uint64_t> desc = rowset_desc_words (out_of ({ DB_TYPE_INTEGER }, 64));
  ROWSET_EXPR_EMIT *e = rowset_expr_emit_new (reinterpret_cast<const ROWSET_DESC *> (desc.data ()));
  DB_VALUE text;
  db_make_char (&text, 2, "rn", 2, LANG_SYS_CODESET, LANG_SYS_COLLATION);
  const int name = rowset_expr_emit_literal (e, &text, tp_domain_resolve (DB_TYPE_CHAR, nullptr, 2, 0, nullptr,
		   LANG_SYS_COLLATION));
  const auto read = [&] (TP_DOMAIN *domain)
  {
    return rowset_expr_emit_read (e, REX_GET_VARIABLE, domain, name, REX_NOTHING, REX_NOTHING, 0, true);
  };
  // what is read once is one value for all who read it
  EXPECT_EQ (read (&tp_Integer_domain), read (&tp_Integer_domain));
  EXPECT_NE (read (tp_domain_resolve_default (DB_TYPE_BLOB)), read (tp_domain_resolve_default (DB_TYPE_BLOB)));
  EXPECT_FALSE (rowset_expr_emit_failed (e));
  rowset_expr_emit_clear (e);
}

TEST_F (ExprEffects, ASessionVariableOfAnotherTypeIsAnErrorOfItsRow)
{
  reset ();
  row_path path ("ef_t", "SELECT CASE WHEN a > 3 THEN a + @rn ELSE a END FROM ef_t");
  ASSERT_TRUE (path.ok ());
  sql ("SET @rn = 'text'");
  const std::vector<value_row> rows = rows_of (20);
  const row_outcome want = path.run (rows);
  EXPECT_EQ (want.error, ER_SES_VARIABLE_TYPE_FIXED);
  EXPECT_EQ (want.rows.size (), 3U);
  for (bool session_is_fixed :
       {
	       false, true
       })
    {
      expr_rows program (path, "ef_t", 64, true, session_is_fixed);
      ASSERT_TRUE (program.ok ());
      const row_outcome got = program.run (rows);
      EXPECT_EQ (got.rows, want.rows);
      EXPECT_EQ (got.error, want.error);
      EXPECT_EQ (got.message, want.message);
    }
}

TEST_F (ExprEffects, SeededRandomCallsHaveTheirOwnSequence)
{
  same_for_all_sizes ("RAND (1), RAND (1), DRAND (2), RANDOM (3), DRANDOM (4)", ROWSET_EXPR_ROW_ORDER);
  same ("a, RAND (1) WHERE a > 50", rows_of (200));
  same ("a WHERE b < DRAND (1) * 200", rows_of (200));
  same ("RAND (1), a / b", rows_of (100, 70), ER_QPROC_ZERO_DIVIDE);
}

TEST_F (ExprEffects, OtherRandomCallsWorkOnABatch)
{
  same_for_all_sizes ("RAND (), DRAND (), a, RAND ()", 0);
  // a seed of the row; NULL is no seed
  same_for_all_sizes ("RAND (a), DRAND (b)", 0);
  same_for_all_sizes ("DRANDOM (b)", 0);
  // as many numbers of the thread's generator as rows
  same_for_all_sizes ("RANDOM ()", 0);
  same ("DRANDOM () WHERE a > 100", rows_of (200));
}

TEST_F (ExprEffects, ASeededRandomSequenceGoesOnInTheNextPass)
{
  const std::vector<value_row> rows = rows_of (5);
  row_path path ("ef_t", "SELECT RAND (1) FROM ef_t");
  expr_rows program (path, "ef_t", 64);
  ASSERT_TRUE (program.ok ());
  // the inner side of a join that stops at its second row, three times
  for (int pass = 0; pass < 3; pass++)
    {
      EXPECT_EQ (program.run (rows, nullptr, 2).values, path.run (rows, 2).values);
    }
}

TEST_F (ExprEffects, ARandomGuidForEachRow)
{
  const std::vector<value_row> rows = rows_of (200);
  row_path path ("ef_t", "SELECT SYS_GUID (), SYS_GUID () FROM ef_t WHERE a > 100");
  ASSERT_TRUE (path.ok ());
  const row_outcome want = path.run (rows);
  expr_rows program (path, "ef_t", 1024);
  ASSERT_TRUE (program.ok ());
  EXPECT_EQ (program.prog ()->flags, 0U);
  const row_outcome got = program.run (rows);
  EXPECT_EQ (got.rows, want.rows);
  std::set<std::string> texts;
  for (size_t i = 0; i < got.values.size (); i++)
    {
      for (int c = 0; c < 2; c++)
	{
	  EXPECT_EQ (got.values[i][c].size (), want.values[i][c].size ()) << got.values[i][c];
	  EXPECT_EQ (got.values[i][c].substr (0, 9), want.values[i][c].substr (0, 9));
	  texts.insert (got.values[i][c]);
	}
    }
  EXPECT_EQ (texts.size (), 2 * got.rows.size ());
}

TEST_F (ExprEffects, ARandomGuidOfACaseLivesAsLongAsItsBatch)
{
  // the CASE of the condition has a temporary that owns its cells: the temporaries are cleared at the end of the run
  const std::vector<value_row> rows = rows_of (1000);
  row_path path ("ef_t", "SELECT CASE WHEN a > 0 THEN SYS_GUID () ELSE SYS_GUID () END FROM ef_t"
		 " WHERE x = CASE WHEN b > 3 THEN x ELSE x END");
  ASSERT_TRUE (path.ok ());
  expr_rows program (path, "ef_t", 1024);
  ASSERT_TRUE (program.ok () && program.native ());
  const row_outcome got = program.run (rows);
  ASSERT_EQ (got.rows.size (), rows.size ());
  for (const auto &texts : got.values)
    {
      const std::string guid = texts[0].substr (texts[0].size () - 33, 32);
      ASSERT_EQ (guid.find_first_not_of ("0123456789ABCDEF"), std::string::npos) << texts[0];
    }
}

TEST_F (ExprEffects, AFileOnlyForARowThatIsAskedFor)
{
  const std::vector<value_row> rows = rows_of (100, 70);
  const auto files = []
  {
    size_t cnt = 0;
    for (const auto &entry : fs::recursive_directory_iterator (fs::path (getenv ("CUBRID_DATABASES")) / "execdb"))
      {
	cnt += entry.path ().filename ().string ().compare (0, 4, "ces_") == 0 && entry.is_regular_file ();
      }
    return cnt;
  };
  struct one_case
  {
    const char *list_and_where;
    size_t most;
  };
  for (const one_case &c :
       {
	       one_case { "CHAR_TO_CFILE (s), BIT_TO_BFILE (x)", 0 }, one_case { "CHAR_TO_CFILE (s) WHERE a > 50", 0 },
	       one_case { "CHAR_TO_CFILE (s) WHERE a > 50", 4 }, one_case { "a / b, CHAR_TO_CFILE (s)", 0 }
       })
    {
      SCOPED_TRACE (c.list_and_where);
      ASSERT_EQ (db_abort_transaction (), NO_ERROR);
      ASSERT_EQ (files (), 0U);
      row_path path ("ef_t", statement (c.list_and_where, "ef_t"));
      ASSERT_TRUE (path.ok ());
      const row_outcome want = path.run (rows, c.most);
      const size_t made = files ();
      EXPECT_GT (made, 0U);
      {
	expr_rows program (path, "ef_t", 64);
	ASSERT_TRUE (program.ok ());
	EXPECT_EQ (program.prog ()->flags, ROWSET_EXPR_ROW_ORDER);
	const row_outcome got = program.run (rows, nullptr, c.most);
	EXPECT_EQ (got.rows, want.rows);
	EXPECT_EQ (got.error, want.error);
	EXPECT_EQ (files (), 2 * made);
      }
      // the transaction takes them back
      EXPECT_EQ (db_abort_transaction (), NO_ERROR);
      EXPECT_EQ (files (), 0U);
    }
}

TEST_F (ExprEffects, AFileOfALobHasItsBytes)
{
  // the values of a query that is open, which own what they point at: NULL, bytes, and a LOB that its table stores apart
  sql ("INSERT INTO ef_lob VALUES (NULL, NULL), (BIT_TO_BLOB (X'6162'), CHAR_TO_CLOB ('a longer string')),"
       " (BIT_TO_BLOB (CAST (REPEAT ('61', 100000) AS BIT VARYING)), CHAR_TO_CLOB (REPEAT ('b', 100000)))");
  DB_SESSION *session = db_open_buffer ("SELECT bl, cl FROM ef_lob");
  DB_QUERY_RESULT *result = nullptr;
  ASSERT_EQ (db_compile_statement (session), 1) << er_msg ();
  ASSERT_EQ (db_execute_statement (session, 1, &result), 3) << er_msg ();
  std::vector<value_row> rows;
  while (db_query_next_tuple (result) == DB_CURSOR_SUCCESS)
    {
      value_row values (2);
      for (int c = 0; c < 2; c++)
	{
	  ASSERT_EQ (db_query_get_tuple_value (result, c, &values[c]), NO_ERROR);
	}
      rows.push_back (values);
    }
  std::vector<value_row> borrowed = rows;
  INTERNAL_LOB_LOCATOR locator;
  for (value_row &values : borrowed)
    {
      values[0].need_clear = values[1].need_clear = false;
    }
  ASSERT_EQ (rows.size (), 3U);
  EXPECT_TRUE (internal_lob_db_value_is_locator (&rows[2][0], &locator));
  EXPECT_TRUE (internal_lob_db_value_is_locator (&rows[2][1], &locator));
  {
    row_path path ("ef_lob", "SELECT BLOB_TO_BFILE (bl), CLOB_TO_CFILE (cl) FROM ef_lob");
    ASSERT_TRUE (path.ok ());
    expr_rows program (path, "ef_lob", 64);
    ASSERT_TRUE (program.ok ());
    EXPECT_EQ (program.prog ()->flags, ROWSET_EXPR_ROW_ORDER);
    std::vector<std::string> bytes;
    feed.after_batch = [&]
    {
      ROWSET *const rs = program.state ()->rs;
      for (uint32_t c = rs->col_cnt - 2U; rs->cnt > 0 && c < rs->col_cnt; c++)
	{
	  DB_VALUE file, back;
	  db_make_null (&back);
	  EXPECT_EQ (rowset_get_dbval (rs, c, 0, &file), NO_ERROR);
	  EXPECT_EQ (DB_VALUE_DOMAIN_TYPE (&file) == DB_TYPE_BFILE ? db_bfile_to_bit (&file, nullptr, &back)
		     : db_cfile_to_char (&file, nullptr, &back), NO_ERROR);
	  bytes.push_back (DB_IS_NULL (&back) ? "NULL" : std::string (db_get_string (&back), db_get_string_size (&back)));
	  pr_clear_value (&back);
	  pr_clear_value (&file);
	}
    };
    const row_outcome got = program.run (borrowed);
    feed.after_batch = nullptr;
    EXPECT_EQ (got.rows.size (), 3U);
    const std::vector<std::string> want = { "NULL", "NULL", "ab", "a longer string", std::string (100000, 'a'), std::string (100000, 'b') };
    EXPECT_TRUE (bytes == want);
    EXPECT_EQ (path.run (borrowed).rows, got.rows);
  }
  for (value_row &values : rows)
    {
      pr_clear_value (&values[0]);
      pr_clear_value (&values[1]);
    }
  (void) db_query_end (result);
  db_close_session (session);
  EXPECT_EQ (db_abort_transaction (), NO_ERROR);
}

using ExprFlags = ExprEffects;

TEST_F (ExprFlags, AProgramThatHidesWhatItDoesIsRefused)
{
  reset ();
  for (const char *list :
       {
	       "ef_s.NEXT_VALUE", "ef_s.CURRENT_VALUE", "@rn := a", "@rn", "LAST_INSERT_ID ()", "RAND (1)",
	       "CHAR_TO_CFILE (s)"
       })
    {
      SCOPED_TRACE (list);
      row_path path ("ef_t", statement (list, "ef_t"));
      ASSERT_TRUE (path.ok ());
      expr_rows program (path, "ef_t", 4);
      ASSERT_TRUE (program.ok ());
      std::vector<uint64_t> words (program.plan ()->total_bytes / sizeof (uint64_t));
      std::memcpy (words.data (), program.plan (), program.plan ()->total_bytes);
      XASL_PLAN_BLOB *plan = reinterpret_cast<XASL_PLAN_BLOB *> (words.data ());
      ROWSET_EXPR_PROG *prog = const_cast<ROWSET_EXPR_PROG *> (rowset_expr_prog (plan, 0));
      const uint32_t flags = prog->flags;
      EXPECT_NE (flags, 0U);
      for (uint32_t bit = 1; bit <= ROWSET_EXPR_FLAGS_ALL; bit <<= 1)
	{
	  prog->flags = flags ^ bit;
	  plan->checksum = xasl_plan_checksum (plan);
	  EXPECT_EQ (xasl_plan_validate (plan, plan->total_bytes), ER_QPROC_CORRUPT_PLAN_BLOB) << bit;
	  er_clear ();
	}
    }
}

// what an operator with a body does beside computing: the emission and the check of a plan ask here
TEST_F (ExprFlags, ACallSaysWhatItsBodyDoes)
{
  const struct
  {
    OPERATOR_TYPE op;
    uint32_t flags;
  } calls[] =
  {
    { T_CURRENT_VALUE_BY_OID, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_NO_PAGE },
    { T_EXEC_STATS, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION },
    { T_TRACE_STATS, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION },
    { T_SLEEP, ROWSET_EXPR_ROW_ORDER },
    { T_ABS, 0 },
  };
  ROWSET_EXPR_STEP step = {};
  step.op = REX_CALL;
  for (const auto &one : calls)
    {
      ROWSET_EXPR_CALL call = {};
      call.kind = REX_CALL_OPERATOR;
      call.code = (uint16_t) one.op;
      EXPECT_EQ (rowset_expr_step_flags (&step, REX_TEMP, &call), one.flags) << one.op;
    }
}

TEST_F (ExprFlags, ANameOrASerialThatIsBrokenIsRefused)
{
  reset ();
  const auto refused = [] (const char *list,
			   const std::function<void (XASL_PLAN_BLOB *, const ROWSET_EXPR_STEP *, ROWSET_EXPR_VALUE *)> &change)
  {
    row_path path ("ef_t", std::string ("SELECT ") + list + " FROM ef_t");
    expr_rows program (path, "ef_t", 4);
    EXPECT_TRUE (program.ok ());
    XASL_PLAN_BLOB *plan = program.plan ();
    const ROWSET_EXPR_PROG *prog = rowset_expr_prog (plan, 0);
    const ROWSET_EXPR_STEP *step = rowset_expr_steps (plan, prog);
    while (step->op < REX_NEXT_VALUE)
      {
	step++;
      }
    change (plan, step, const_cast<ROWSET_EXPR_VALUE *> (rowset_expr_values (plan, prog)));
    plan->checksum = xasl_plan_checksum (plan);
    const int error = xasl_plan_validate (plan, plan->total_bytes);
    er_clear ();
    return error == ER_QPROC_CORRUPT_PLAN_BLOB;
  };
  const auto literal = [] (XASL_PLAN_BLOB *plan, const ROWSET_EXPR_VALUE &value)
  {
    return reinterpret_cast<ROWSET_EXPR_LITERAL *> (reinterpret_cast<char *> (plan) + value.ref);
  };
  // a name without its NUL, one that is NULL, a serial that is NULL, another number of generators
  EXPECT_TRUE (refused ("@rn", [&] (XASL_PLAN_BLOB *plan, const ROWSET_EXPR_STEP *step, ROWSET_EXPR_VALUE *values)
  {
    ROWSET_EXPR_LITERAL *name = literal (plan, values[step->a]);
    reinterpret_cast<char *> (name + 1)[name->size] = 'x';
  }));
  EXPECT_TRUE (refused ("@rn", [&] (XASL_PLAN_BLOB *plan, const ROWSET_EXPR_STEP *step, ROWSET_EXPR_VALUE *values)
  {
    literal (plan, values[step->a])->is_null = 1;
  }));
  EXPECT_TRUE (refused ("ef_s.NEXT_VALUE", [&] (XASL_PLAN_BLOB *plan, const ROWSET_EXPR_STEP *step,
			ROWSET_EXPR_VALUE *values)
  {
    literal (plan, values[step->a])->is_null = 1;
  }));
  EXPECT_TRUE (refused ("ef_s.NEXT_VALUE", [&] (XASL_PLAN_BLOB *, const ROWSET_EXPR_STEP *step, ROWSET_EXPR_VALUE *)
  {
    const_cast<ROWSET_EXPR_STEP *> (step)->aux = UINT16_MAX;
  }));
  EXPECT_TRUE (refused ("RAND (1)", [&] (XASL_PLAN_BLOB *, const ROWSET_EXPR_STEP *step, ROWSET_EXPR_VALUE *)
  {
    const_cast<ROWSET_EXPR_STEP *> (step)->aux = 1;
  }));
}

#if !defined (NDEBUG)
TEST_F (ExprFlags, AStepThatWaitsDoesNotRunUnderAPage)
{
  ::testing::FLAGS_gtest_death_test_style = "fast";
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  const std::vector<value_row> rows = rows_of (3);
  HFID hfid;
  bool found = false;
  reset ();
  ASSERT_EQ (heap_get_class_info (thread_p, db_identifier (db_find_class ("ef_ai")), &hfid, nullptr, &found), NO_ERROR);
  VPID vpid;
  vpid.volid = hfid.vfid.volid;
  vpid.pageid = hfid.hpgid;

  const auto run = [&] (const char *list, bool hold)
  {
    row_path path ("ef_t", std::string ("SELECT ") + list + " FROM ef_t");
    expr_rows program (path, "ef_t", 4);
    EXPECT_TRUE (program.ok () && program.native ());
    PAGE_PTR page = hold ? pgbuf_fix (thread_p, &vpid, OLD_PAGE, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH) : nullptr;
    const row_outcome out = program.run (rows);
    if (page != nullptr)
      {
	pgbuf_unfix (thread_p, page);
      }
    return out.rows.size ();
  };
  const auto run_without_a_core = [&] (const char *list)
  {
    const struct rlimit none = { 0, 0 };
    (void) setrlimit (RLIMIT_CORE, &none);
    (void) run (list, true);
  };
  EXPECT_EQ (run ("ef_s.NEXT_VALUE", false), 3U);
  EXPECT_EQ (run ("@rn := a, RAND (1), SYS_GUID ()", true), 3U);
  EXPECT_DEATH (run_without_a_core ("ef_s.NEXT_VALUE"), "pgbuf_holds_heap_or_btree_page");
  // also when no row gets to the step
  EXPECT_DEATH (run_without_a_core ("CASE WHEN a > 100 AND ef_s.CURRENT_VALUE > 5 THEN 1 ELSE 0 END"),
		"pgbuf_holds_heap_or_btree_page");
}
#endif

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
