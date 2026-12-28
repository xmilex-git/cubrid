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
 * test_exec_rowset_functions.cpp - the operators, functions and casts of a program (rowset_expr.h) against
 * fetch_peek_dbval () (CBRD-28986)
 *
 * Each line of a table is an expression over the columns of rf_t. It runs in the select list, in the condition, below a CASE and
 * as an operand, for 1, 65 and 1,024 rows, a batch of one row, and some rows of a batch. What has to be equal is the value with its
 * domain, NULL, and the error with its text and its row. 10 / j is the operand that fails, for j = 0.
 */

#include "gtest/gtest.h"

#include "exec_expr_rows.hpp"
#include "exec_row_path.hpp"
#include "exec_server_env.hpp"

#include <cstdlib>
#include <random>
#include <string>
#include <vector>

#include "date_opfunc.h"
#include "db.h"
#include "dbtype.h"
#include "exec_test_hooks.h"
#include "error_code.h"
#include "memory_alloc.h"
#include "object_domain.h"

using namespace exec_test;

namespace
{
  std::mt19937 &rng ()
  {
    static std::mt19937 engine (std::getenv ("EXEC_EXPR_SEED") != nullptr
				? (unsigned) std::atoi (std::getenv ("EXEC_EXPR_SEED")) : 28986);
    return engine;
  }
  int pick (size_t n)
  {
    return (int) (rng () () % n);
  }

  // a column, and the texts of the values it can have
  struct column
  {
    const char *name;
    const char *type;
    std::vector<const char *> texts;
  };
  const std::vector<column> columns =
  {
    { "i", "INT", { "0", "1", "2", "3", "5", "-1", "12", "2147483647" } },
    { "j", "INT", { "1", "2", "3", "-2", "5", "7", "10", "4", "6", "8", "9", "0" } },
    { "h", "SMALLINT", { "0", "1", "-7", "32767" } },
    { "l", "BIGINT", { "0", "1", "-3", "9223372036854775807", "20000000000" } },
    { "f", "FLOAT", { "0", "1.5", "-2.25", "3e30" } },
    { "d", "DOUBLE", { "0", "0.5", "-0.5", "-1.75", "100.125", "1e300" } },
    { "n", "NUMERIC (10, 2)", { "0", "1.50", "-2.25", "99999999.99", "3.00" } },
    { "w", "NUMERIC (38, 5)", { "0", "1.00001", "-123456789012345678901234567890.12345", "7" } },
    { "u", "NUMERIC", { "0", "1.23456789", "-1000000000000000000000000000000", "12345678901234567890123456789012345678", "0.000001" } },
    { "mo", "MONETARY", { "0", "1.5", "20" } },
    { "v", "VARCHAR (60)", { "", "a", "abc", "Hello World", "  pad  ", "한글 text", "12", "3.5", "x,y,z", "AbC" } },
    { "p", "VARCHAR (60)", { "", "a", "l", "b", "o W", " ", ",", "글", "%d" } },
    { "c", "CHAR (6)", { "", "a", "ab c", "123" } },
    { "dt", "DATE", { "01/31/2024", "02/29/2024", "12/31/1999", "07/04/2026" } },
    { "tm", "TIME", { "00:00:00", "13:14:15", "23:59:59" } },
    { "ts", "TIMESTAMP", { "01/31/2024 01:02:03", "07/04/2026 23:59:59" } },
    { "dm", "DATETIME", { "01/31/2024 01:02:03.456", "02/29/2024 12:00:00.000", "12/31/1999 23:59:59.999" } },
    { "tz", "DATETIMETZ", { "01/31/2024 01:02:03.456 +09:00", "02/29/2024 12:00:00 UTC" } },
    { "tl", "TIMESTAMPLTZ", { "01/31/2024 01:02:03", "07/04/2026 23:59:59", "01/19/2038 03:14:07 UTC" } },
    { "sz", "TIMESTAMPTZ", { "01/31/2024 01:02:03 +09:00", "07/04/2026 23:59:59 UTC" } },
    { "sd", "VARCHAR (40)", { "01/31/2024", "2024-02-29", "2024-01-31 10:20:30", "nonsense", "12:13:14" } },
    { "e", "ENUM ('red', 'Green', '7')", { "red", "Green", "7" } },
    { "b", "BIT VARYING (32)", { "aa", "bb01", "" } },
    { "js", "JSON", { "{\"a\":1,\"b\":[1,2]}", "[1,2,3]", "\"s\"", "5" } },
    { "jp", "VARCHAR (20)", { "$.a", "$.b[0]", "$[1]", "$" } },
    // the ends of the calendar and of the integers, both sides of October 15, 1582, leap days, the ends of months, the hours
    // that a daylight saving time leaves out and has twice. z*: with the zero date
    {
      "bd", "DATE", { "01/01/0001", "01/02/0001", "02/29/1500", "10/04/1582", "10/15/1582", "02/28/1900", "03/01/1900", "02/29/2000", "12/31/2023",
	"02/29/2024", "11/30/9999", "12/30/9999", "12/31/9999"
      }
    },
    { "zd", "DATE", { "00/00/0000", "01/31/2024", "10/31/1582" } },
    {
      "bm", "DATETIME", { "01/01/0001 00:00:00.000", "01/01/0001 00:00:00.001", "10/04/1582 23:59:59.999", "10/15/1582 00:00:00.000",
	"02/29/2024 12:34:56.789", "12/31/9999 23:59:59.998", "12/31/9999 23:59:59.999"
      }
    },
    { "zm", "DATETIME", { "00/00/0000 00:00:00.000", "01/31/2024 01:02:03.456" } },
    {
      "bs", "TIMESTAMP", { "01/02/1970 00:00:00", "03/10/2024 01:59:59", "03/10/2024 03:00:00", "11/03/2024 01:30:00", "01/19/2038 03:14:07",
	"01/19/2038 12:14:07", "03/10/2024 15:59:59", "03/10/2024 16:00:00", "11/03/2024 14:59:59", "11/03/2024 15:00:00"
      }
    },
    { "zs", "TIMESTAMP", { "00/00/0000 00:00:00", "01/31/2024 01:02:03" } },
    { "bt", "TIME", { "00:00:00", "00:00:01", "12:00:00", "23:59:59" } },
    {
      "bz", "DATETIMETZ", { "03/10/2024 01:59:59.999 America/New_York", "03/10/2024 03:00:00 America/New_York",
	"11/03/2024 01:30:00 America/New_York EDT", "11/03/2024 01:30:00 America/New_York EST", "01/01/2024 00:00:00 -12:00"
      }
    },
    {
      "bx", "TIMESTAMPTZ", { "03/10/2024 01:59:59 America/New_York", "03/10/2024 03:00:00 America/New_York",
	"11/03/2024 01:30:00 America/New_York EST", "01/01/2024 00:00:00 +14:00", "01/19/2038 03:14:07 UTC"
      }
    },
    {
      "bw", "DATETIMELTZ", { "03/10/2024 01:59:59.999", "03/10/2024 15:59:59.999", "03/10/2024 16:00:00", "11/03/2024 14:59:59.999",
	"11/03/2024 15:00:00", "02/29/2024 00:00:00", "12/31/9999 22:00:00 UTC"
      }
    },
    { "bh", "SMALLINT", { "0", "1", "-1", "32767", "-32768" } },
    { "bi", "INT", { "0", "1", "-1", "7", "8", "365", "366", "12", "-13", "31", "60", "6000", "119988", "86400", "-86401", "719528", "3652424", "3652425", "2147483647", "-2147483648" } },
    {
      "bl", "BIGINT", { "0", "1", "-1", "86400000", "-86400001", "4294967295", "4294967296", "-4294967297", "315537897599999",
	"9223372036854775807", "-9223372036854775808"
      }
    },
    {
      "bv", "VARCHAR (40)", { "", "2024-02-29", "2024-02-29 ", "2024-02-30", "00/00/0000", "0000-00-00 10:11:12", "12/31/9999", "1582-10-10",
	"2024-01-31 23:59:59.999", "23:59:59", "10:20:30.5", "11:12:13 PM", "24:00:00", "2024-02-29x", "02/29",
	"20240229", "20240229x", "20240229 x", "20240229101112", "2024-03-10 01:59:59 America/New_York", "10/04/1582"
      }
    },
    {
      "bp", "VARCHAR (40)", { "", "1", "-1", " - 1", "1 2", "1-2", "-1 23:59:59.999", "0:0:0.05", "1:2:3:4:5:6", "99999999999999999999", "abc",
	"12:34:56.7", "-10:20", ":5", "123456", "59:60", "9998-11", "3652424 0", "  "
      }
    },
  };

  // the values of each column; from malloc (), for a statement clears the heap of the thread at its end
  std::vector<std::vector<DB_VALUE>> pools;
  std::vector<TP_DOMAIN *> domains;	// of the columns

  class FunctionEnv : public ExecSaEnv
  {
    public:
      void SetUp () override
      {
	ExecSaEnv::SetUp ();
	std::string sql = "CREATE TABLE rf_t (";
	for (const column &one : columns)
	  {
	    sql += std::string (&one == &columns[0] ? "" : ", ") + one.name + " " + one.type;
	  }
	ASSERT_EQ (run_sql ((sql + ")").c_str ()).error, NO_ERROR) << er_msg ();
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);

	DB_ATTRIBUTE *attr = db_get_attributes (db_find_class ("rf_t"));
	const HL_HEAPID heap = db_change_private_heap (nullptr, 0);
	for (const column &one : columns)
	  {
	    TP_DOMAIN *const domain = db_attribute_domain (attr);
	    domains.push_back (domain);
	    pools.emplace_back ();
	    for (const char *text : one.texts)
	      {
		DB_VALUE from, value;
		db_make_varchar (&from, DB_MAX_VARCHAR_PRECISION, text, (int) std::strlen (text), LANG_SYS_CODESET,
				 LANG_SYS_COLLATION);
		db_make_null (&value);
		EXPECT_EQ (tp_value_cast (&from, &value, domain, false), DOMAIN_COMPATIBLE) << one.name << " " << text;
		EXPECT_EQ (DB_VALUE_DOMAIN_TYPE (&value), TP_DOMAIN_TYPE (domain)) << one.name << " '" << text << "'";
		pools.back ().push_back (value);
	      }
	    attr = db_attribute_next (attr);
	  }
	(void) db_change_private_heap (nullptr, heap);
      }
  };

  std::vector<value_row> random_rows (size_t cnt)
  {
    std::vector<value_row> rows (cnt);
    const int nulls = pick (3) * 4;	// no NULL, every fourth, every eighth
    for (value_row &row : rows)
      {
	row.resize (columns.size ());
	for (size_t c = 0; c < columns.size (); c++)
	  {
	    // a NULL has the type of its column, as in a row of the heap
	    db_value_domain_init (&row[c], TP_DOMAIN_TYPE (domains[c]), domains[c]->precision, domains[c]->scale);
	    if (nulls == 0 || pick (nulls) != 0)
	      {
		row[c] = pools[c][pick (pools[c].size ())];
		row[c].need_clear = false;
		if (prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING) && TP_IS_CHAR_BIT_TYPE (DB_VALUE_DOMAIN_TYPE (&row[c]))
		    && db_get_string_size (&row[c]) == 0)
		  {
		    row[c].domain.general_info.is_null = 1;	// as each reader of a stored one makes it
		  }
	      }
	  }
      }
    return rows;
  }

  // a function or an operator of one or two columns of borders, for all pairs of their values
  struct border
  {
    const char *expression;
    const char *a, *b;
  };

  class Functions : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	s_native = s_refused = s_folded = s_errors = 0;
	s_values = 0;
      }
      static void TearDownTestSuite ()
      {
	std::printf ("%d statements native, %d refused by the compiler, %d without a plan; %ld rows equal, %d errors equal\n",
		     s_native, s_refused, s_folded, s_values, s_errors);
      }

      static void compare (const row_outcome &got, const row_outcome &want, const std::string &what)
      {
	SCOPED_TRACE (what);
	EXPECT_EQ (got.error, want.error) << got.message << " / " << want.message << " at row " << want.error_row;
	EXPECT_EQ (got.message, want.message);
	ASSERT_EQ (got.rows, want.rows);
	for (size_t r = 0; r < want.rows.size (); r++)
	  {
	    ASSERT_EQ (got.values[r], want.values[r]) << "row " << want.rows[r];
	  }
	s_errors += want.error != NO_ERROR;
	s_values += (long) want.rows.size ();
      }

      static int failures ()
      {
	return ::testing::UnitTest::GetInstance ()->current_test_info ()->result ()->total_part_count ();
      }

      // a statement that the compiler refuses says nothing about a program
      static void same (const std::string &list, const std::string &where = "", bool must_compile = false)
      {
	const std::string sql = "SELECT " + list + " FROM rf_t" + (where.empty () ? "" : " WHERE " + where);
	SCOPED_TRACE (sql);
	if (run_sql (sql.c_str ()).error != NO_ERROR)
	  {
	    EXPECT_FALSE (must_compile) << er_msg ();
	    er_clear ();
	    s_refused++;
	    return;
	  }
	row_path path ("rf_t", sql);
	if (path.folded ())
	  {
	    s_folded++;
	    return;
	  }
	ASSERT_TRUE (path.ok ());
	expr_rows program (path, "rf_t", 1024), one (path, "rf_t", 1);
	ASSERT_TRUE (program.native ()) << "not native";
	ASSERT_TRUE (program.ok () && one.ok ());
	s_native++;
	const int before = failures ();
	for (const uint32_t cnt :
	     {
		     1U, 1U, 65U, 1024U
	     })
	  {
	    const std::vector<value_row> rows = random_rows (cnt);
	    const row_outcome want = path.run (rows);
	    compare (program.run (rows), want, std::to_string (cnt) + " rows");
	    if (cnt == 65)
	      {
		std::vector<bool> active (cnt);
		std::vector<value_row> asked;
		std::vector<size_t> places;
		compare (one.run (rows), want, "65 rows, one by one");
		for (uint32_t r = 0; r < cnt; r++)
		  {
		    active[r] = pick (3) == 0;
		    if (active[r])
		      {
			asked.push_back (rows[r]);
			places.push_back (r);
		      }
		  }
		row_outcome some = path.run (asked);
		for (size_t &row : some.rows)
		  {
		    row = places[row];
		  }
		compare (program.run (rows, &active), some, "some of 65 rows");
	      }
	    if (failures () != before)
	      {
		return;
	      }
	  }
	program.release ();
	one.release ();
      }

      static void everywhere (const char *const *expressions, size_t cnt)
      {
	int failed = 0;
	for (size_t k = 0; k < cnt; k++)
	  {
	    const std::string e = expressions[k];
	    const int before = failures ();
	    same (e, "", true);
	    same ("i", "(" + e + ") IS NOT NULL");
	    same ("CASE WHEN i > 1 THEN " + e + " END, j");
	    same ("NULLIF (" + e + ", " + e + "), COALESCE (" + e + ", " + e + ")");
	    failed += failures () != before;
	    if (failed > 40)
	      {
		return;
	      }
	  }
      }

      static size_t column_at (const char *name)
      {
	size_t c = 0;
	while (std::strcmp (columns[c].name, name) != 0)
	  {
	    c++;
	  }
	return c;
      }

      // each pair of values is the second row of a batch whose first row is NULL everywhere, so that no error hides another row
      static void all_pairs (const border &one)
      {
	const std::string sql = std::string ("SELECT ") + one.expression + " FROM rf_t";
	SCOPED_TRACE (sql);
	row_path path ("rf_t", sql);
	ASSERT_TRUE (path.ok ()) << er_msg ();
	expr_rows program (path, "rf_t", 1024);
	ASSERT_TRUE (program.native () && program.ok ());
	s_native++;
	std::vector<value_row> rows (2, value_row (columns.size ()));
	for (value_row &row : rows)
	  {
	    for (size_t c = 0; c < columns.size (); c++)
	      {
		db_value_domain_init (&row[c], TP_DOMAIN_TYPE (domains[c]), domains[c]->precision, domains[c]->scale);
	      }
	  }
	const size_t a = column_at (one.a), b = column_at (one.b != nullptr ? one.b : one.a);
	const int before = failures ();
	for (size_t i = 0; i < pools[a].size () && failures () == before; i++)
	  {
	    rows[1][a] = pools[a][i];
	    rows[1][a].need_clear = false;
	    // the last one is a NULL
	    for (size_t k = 0; k <= (one.b != nullptr ? pools[b].size () : 0); k++)
	      {
		if (one.b != nullptr)
		  {
		    rows[1][b] = k < pools[b].size () ? pools[b][k] : rows[0][b];
		    rows[1][b].need_clear = false;
		  }
		compare (program.run (rows), path.run (rows), std::string (columns[a].texts[i]) + ", "
			 + (one.b == nullptr ? "-" : k < pools[b].size () ? columns[b].texts[k] : "NULL"));
	      }
	  }
	program.release ();
      }

      static inline int s_native = 0, s_refused = 0, s_folded = 0, s_errors = 0;
      static inline long s_values = 0;
  };

  // a parameter that some bodies read, for the time of a test
  class with_parameter
  {
    public:
      with_parameter (PARAM_ID id, bool value) : m_id (id), m_old (prm_get_bool_value (id))
      {
	prm_set_bool_value (id, value);
      }
      ~with_parameter ()
      {
	prm_set_bool_value (m_id, m_old);
      }
    private:
      PARAM_ID m_id;
      bool m_old;
  };

  const char *const numbers[] =
  {
    "n + w", "n - w", "n * w", "n / w", "u + u", "u * u", "u / n", "n + i", "l - n", "n * h", "w / j", "n + d", "f * n", "n + 10 / j",
    "(10 / j) * n", "n / 0", "u + 1.5", "-n", "+n", "-u", "mo + 1", "mo * mo", "mo - n", "mo / j", "i % j", "n % w", "d % f", "l % j",
    // a constant on the left of each type and operator
    "10 - i", "CAST (7 AS SHORT) - h", "CAST (3 AS BIGINT) - l", "CAST (1.5 AS FLOAT) - f", "2.5e0 - d", "100 - n", "10 + i", "3 * i",
    "CAST (3 AS BIGINT) * l", "2.5e0 * d", "CAST (1.5 AS FLOAT) + f", "100 / j", "2.5e0 / d", "CAST (30 AS BIGINT) / l",
    "MOD (i, 10 / j)", "ABS (n)", "ABS (i)", "ABS (d)", "FLOOR (n)", "CEIL (u)", "FLOOR (d)", "CEIL (f)", "SIGN (n)", "SIGN (d)",
    "ROUND (n, 1)", "ROUND (d, j)", "ROUND (u, 10 / j)", "ROUND (i, -1)", "TRUNC (n, 1)", "TRUNC (d, 1)", "TRUNC (l, -2)", "POWER (n, 2)",
    "POWER (d, 10 / j)", "SQRT (ABS (n))", "SQRT (d)", "EXP (f)", "LN (d)", "LOG2 (d)", "LOG10 (n)", "LOG (j, 10)", "SIN (d)", "COS (n)",
    "TAN (f)", "COT (d)", "ACOS (d)", "ASIN (d)", "ATAN (n)", "ATAN2 (d, f)", "DEGREES (d)", "RADIANS (n)", "i & j", "i | l", "i ^ h",
    "~ i", "i << 2", "l >> j", "BIT_COUNT (i)", "i & (10 / j)", "GREATEST (i, j)", "LEAST (n, w)", "GREATEST (d, n, i)", "LEAST (v, p)",
    "GREATEST (i, 10 / j)", "NULLIF (i, j)", "NULLIF (n, 10 / j)", "FIELD (i, j, 1, 2)", "FIELD (v, p, 'a')", "WIDTH_BUCKET (i, 0, 10, 5)",
    "WIDTH_BUCKET (n, j, 100, 4)", "CRC32 (v)", "CONV (i, 10, 2)", "CONV (v, 16, 10)", "HEX (i)", "HEX (v)", "FORMAT (n, 1)", "BIN (i)",
    "TO_NUMBER (c)", "TO_NUMBER (v)", "TO_NUMBER ('1,234', '9,999')",
    "n * w + i", "(n + 1) * (w - 2.5)", "u * u - n / w", "n * n + w * h", "(u + n) * l", "n * (w * (u + 1))", "n + NULL", "n - n",
    "n + CASE WHEN i > 1 THEN NULL END", "CASE WHEN 10 / j > 1 THEN NULL END", "COALESCE (CASE WHEN i > 1 THEN NULL END, n)",
    "CASE WHEN n > j THEN n END", "CASE WHEN l <= u THEN 1 END", "CASE WHEN w = 7 THEN 1 END", "CASE WHEN i <=> n THEN 1 END",
    "CASE WHEN n > w THEN n ELSE u END", "CASE WHEN n * 2 = u + 1.5 THEN 1 ELSE 0 END", "CASE WHEN n <= i THEN n * i ELSE w - i END",
    "CASE WHEN u <=> n THEN 1 ELSE 2 END", "CASE WHEN n <> 10 / j THEN n ELSE 0 END", "CASE WHEN l >= w THEN l + w END",
  };
  const char *const choices[] =
  {
    "NVL (i, j)", "NVL (i, 10 / j)", "NVL (n, w)", "NVL (i, n)", "NVL (v, p)", "NVL (v, 'none')", "NVL (dt, dm)", "NVL (NULL, i)", "IFNULL (i, d)",
    "COALESCE (i, j, 1)", "COALESCE (i, 10 / j, 1)", "COALESCE (n, d)", "COALESCE (v, c, p)", "NVL2 (i, 10 / j, n)", "NVL2 (v, i, 10 / j)",
    "NVL2 (n, v, p)", "DECODE (i, 1, n, 2, w, d)", "DECODE (v, 'a', 10 / j, 0)", "IF (i > 1, n, l)", "IF (i > 1, v, c)", "IF (i > 1, dt, ts)",
    "CASE i WHEN 1 THEN n WHEN 2 THEN d ELSE i END", "CASE WHEN i = 1 THEN 1.5 ELSE 10 / j END", "ISNULL (v)", "ISNULL (10 / j)",
    "ELT (j, 'x', 'yy', v)", "ELT (h, v, p)", "ELT (10 / NVL (j, 1), 'a', 'b')", "e", "e || v", "IF (i > 1, e, v)", "NVL (e, 'none')",
  };
  const char *const casts[] =
  {
    "CAST (n AS SMALLINT)", "CAST (w AS INT)", "CAST (u AS BIGINT)", "CAST (u AS DOUBLE)", "CAST (w AS FLOAT)", "CAST (h AS VARCHAR (3))",
    "CAST (l AS VARCHAR (5))", "CAST (l AS VARCHAR)", "CAST (i AS VARCHAR (1))",
    "CAST (l AS SMALLINT)", "CAST (f AS SMALLINT)", "CAST (d AS SMALLINT)", "CAST (f AS INT)", "CAST (d AS BIGINT)", "CAST (d AS FLOAT)",
    "CAST (d * 1e10 AS INT)", "CAST (f * j AS BIGINT)", "CASE WHEN CAST (l AS INT) > 1 THEN 1 END",
    "CAST (i AS NUMERIC (5, 1))", "CAST (n AS INT)", "CAST (w AS BIGINT)", "CAST (u AS NUMERIC (12, 3))", "CAST (n AS NUMERIC (4, 1))",
    "CAST (d AS NUMERIC (10, 3))", "CAST (n AS DOUBLE)", "CAST (u AS FLOAT)", "CAST (d AS INT)", "CAST (l AS INT)", "CAST (i AS SMALLINT)",
    "CAST (f AS BIGINT)", "CAST (i AS VARCHAR (10))", "CAST (n AS VARCHAR (20))", "CAST (d AS VARCHAR (30))", "CAST (l AS CHAR (30))",
    "CAST (c AS INT)", "CAST (v AS INT)", "CAST (v AS DOUBLE)", "CAST (v AS NUMERIC (8, 2))", "CAST (v AS VARCHAR (2))", "CAST (v AS CHAR (3))",
    "CAST (c AS VARCHAR (10))", "CAST (dt AS VARCHAR (20))", "CAST (dm AS VARCHAR (40))", "CAST (tm AS CHAR (20))", "CAST (ts AS DATE)",
    "CAST (dm AS DATE)", "CAST (dm AS TIME)", "CAST (dt AS DATETIME)", "CAST (dt AS TIMESTAMP)", "CAST (sd AS DATE)", "CAST (sd AS DATETIME)",
    "CAST (tz AS VARCHAR (50))", "CAST (tl AS DATETIME)", "CAST (sz AS DATE)", "CAST (dm AS DATETIMETZ)", "CAST (i AS MONETARY)",
    "CAST (mo AS INT)", "CAST (e AS INT)", "CAST (e AS VARCHAR (10))", "CAST (v AS ENUM ('a', 'abc'))", "CAST (i AS ENUM ('a', 'abc'))",
    "CAST (b AS VARCHAR (10))", "CAST (b AS BIT (8))", "CAST (js AS VARCHAR (50))", "CAST (js AS JSON)", "CAST (v AS JSON)", "CAST (10 / j AS NUMERIC (5, 1))",
    "CAST (NULL AS INT)", "v + i", "i + v", "v * n", "i = v", "dt = sd", "dm > dt", "n = v", "e = v",
    "v COLLATE utf8_en_ci",
  };
  const char *const strings[] =
  {
    "v || p", "v || c", "v || i", "v + p", "CONCAT (v, p, c)", "CONCAT (v)", "CONCAT (v, 10 / j)", "CONCAT_WS (',', v, p)", "CONCAT_WS (p, v, c, v)",
    "CAST (c AS CHAR (12))", "CAST (c AS CHAR (4))", "CAST (c AS CHAR (30))", "CAST (c AS VARCHAR)", "CAST (c AS VARCHAR (4))", "CAST (v AS VARCHAR)", "CAST (v AS VARCHAR (5))",
    "CAST (v AS CHAR (5))", "CAST (v AS CHAR (40))", "CAST (CONCAT (v, '   ') AS VARCHAR (5))", "CAST (CONCAT (v, '   ') AS CHAR (5))", "CAST ('' AS CHAR (3)) || v", "CAST (v || '' AS VARCHAR (100))",
    "c || v", "c || c", "c || p", "p || c || v", "v || ''", "'' || v", "v || NULL", "c || ' '", "c + v", "CONCAT (c)", "CONCAT (c, c)", "CONCAT (v, '')", "CONCAT ('', '')",
    "CONCAT (i, v)", "v || 10 / j", "CONCAT_WS (',', c, c)", "CONCAT_WS (c, v, p)", "CONCAT_WS (',', v)", "CONCAT_WS (',', c)", "CONCAT_WS (p, v, '')", "CONCAT_WS ('', v, p)",
    "CONCAT_WS (NULL, v, p)", "CONCAT_WS (',', v, 10 / j)", "REPEAT (v, 600000) || REPEAT (v, 600000)", "CONCAT_WS (REPEAT (v, 300000), REPEAT (v, 300000), REPEAT (v, 300000))",
    "SUBSTR (v, j, i)", "SUBSTR (v, 2, 2147483647)", "SUBSTRING (v, 3, 2147483647)", "SUBSTR (v, -2147483647 - 1, 2)",
    "SUBSTR (v, 2)", "SUBSTR (v, 2, 3)", "SUBSTR (v, j, 2)", "SUBSTR (v, -3, 2)", "SUBSTR (v, 10 / j)", "SUBSTRING (v, 0, 2)", "SUBSTRING (v FROM 2)",
    "SUBSTRB (v, 2, 2)", "SUBSTRING_INDEX (v, p, 1)", "SUBSTRING_INDEX (v, ',', -1)", "UPPER (v)", "LOWER (v)", "UPPER (c)", "UPPER ('abc')",
    "SUBSTRING_INDEX (v, p, j)", "SUBSTRING_INDEX (v, 'l', 2)", "SUBSTRING_INDEX (v, 'l', -2)", "SUBSTRING_INDEX (c, ' ', i)", "SUBSTRING_INDEX (v, v, -1)",
    "SUBSTRING_INDEX (REPEAT (v, 3), v, j)", "SUBSTRING_INDEX (REPEAT (v, 3), p, -2)", "SUBSTRING_INDEX ('aaaaa', 'aa', j)", "SUBSTRING_INDEX ('aaaaa', 'aa', -2)",
    "SUBSTRING_INDEX (v, '', 2)", "SUBSTRING_INDEX (v, p, 0)", "SUBSTRING_INDEX (v, c, 2147483647)", "SUBSTRING_INDEX (v, p, 10 / j)",
    "LEFT (v, j)", "LEFT (c, i)", "LEFT (v, -1)", "LEFT (v, 2147483647)", "RIGHT (v, 2)", "RIGHT (c, i)", "RIGHT (v, 0)", "RIGHT (v, -1)", "RIGHT (v, 2147483647)", "RIGHT (v, 10 / j)",
    "MID (v, j, i)", "MID (c, -3, 2)", "MID (v, -2147483647 - 1, 2)", "MID (v, 2, 2147483647)", "MID (v, 0, 3)", "MID (v, 2, -1)", "MID (v, 10 / j, 1)",
    "STRCMP (v, c)", "STRCMP (c, c)", "STRCMP (p, v)", "STRCMP (v, 'a')", "STRCMP (CONCAT (v, ' '), v)", "STRCMP (v, 10 / j)",
    "TRIM (v)", "TRIM (LEADING p FROM v)", "TRIM (BOTH ' ' FROM c)", "LTRIM (v)", "RTRIM (v, p)", "LTRIM (v, 'aH')", "LENGTH (v)",
    "CHAR_LENGTH (v)", "OCTET_LENGTH (c)", "BIT_LENGTH (v)", "LENGTH (i)", "REPLACE (v, p, '-')", "REPLACE (c, p, v)", "REPLACE (v, '', p)", "REPLACE (REPEAT (v, 40), 'l', p)", "REPLACE (v, v, p)", "REPLACE (v, p)", "REPLACE (v, 'a', p)",
    "TRANSLATE (v, p, 'xy')", "INSTR (v, p)", "INSTR (v, p, 2)", "INSTR (v, 'l', -1)", "INSTRB (v, p, 1)", "POSITION (p IN v)", "LOCATE (p, v)",
    "INSTR (v, p, j)", "INSTR (v, p, -2)", "INSTR (v, p, 2147483647)", "INSTR (v, 'a', -2147483647 - 1)", "INSTR (v, '', j)", "INSTR (v, v, i)",
    "LOCATE (p, v, -1)", "LOCATE ('', v, j)", "LOCATE (p, c)", "LOCATE (c, v)", "POSITION (b IN b)", "POSITION (v IN c)", "TRIM (p FROM v)",
    "TRIM (TRAILING p FROM v)", "TRIM (v FROM v)", "LTRIM (v, p)", "LTRIM (c)", "RTRIM (c)", "TRIM ('' FROM v)", "TRIM (LEADING FROM c)",
    "CHAR_LENGTH (c)", "BIT_LENGTH (b)", "BIT_LENGTH (c)", "OCTET_LENGTH (b)", "OCTET_LENGTH (i)", "BIT_LENGTH (n)",
    "REVERSE (c)", "REPEAT (v, i)", "REPEAT (c, 3)", "REPEAT (v, 2147483647)", "REPEAT (v, 0)", "SPACE (i)", "SPACE (2147483647)", "LPAD (v, i, p)",
    "RPAD (v, i, p)", "LPAD (c, 15, p)", "RPAD (v, 3)", "LPAD (v, 0)", "LPAD (v, 9, '')", "LPAD (v, 1100000000, p)", "RPAD (v, 40000000, p)",
    "LPAD (v, 10)", "RPAD (v, 10, 'xy')", "LPAD (v, j, p)", "RPAD (v, 10 / j)", "LEFT (v, 2)", "RIGHT (v, j)",
    "LEFT (i, 1)", "REPEAT (v, 2)", "REPEAT (v, 10 / j)", "SPACE (j)", "REVERSE (v)", "MID (v, 2, 2)", "STRCMP (v, p)", "FIND_IN_SET (p, v)",
    "ASCII (v)", "CHR (j + 64)", "INSERT (v, 2, 1, p)", "MD5 (v)", "SHA1 (v)", "SHA2 (v, 256)", "TO_BASE64 (v)", "FROM_BASE64 (v)",
    "CHARSET (v)", "COLLATION (v)", "COERCIBILITY (v)", "TYPEOF (n)", "TYPEOF (v)", "INET_ATON (v)", "INET_NTOA (i)", "DISK_SIZE (v)",
    "SUBSTR (b, 1, 4)", "b || X'01'", "LENGTH (b)", "REGEXP_COUNT (v, 'l')", "REGEXP_INSTR (v, 'l')", "REGEXP_LIKE (v, '^a')",
    "REGEXP_REPLACE (v, 'l+', p)", "REGEXP_SUBSTR (v, '[a-c]+')", "REGEXP_REPLACE (v, p, 'z')", "REGEXP_COUNT (v, '(')",
  };
  const char *const dates[] =
  {
    "dt + 1", "dt + i", "dt - 1", "dt - dt", "dm - dt", "dm + i", "ts + 5", "ts - ts", "tm + 10", "tm - tm", "tl - 1", "sz + 1", "tz + 1000", "dt + 10 / j",
    "ADD_MONTHS (dt, i)", "ADD_MONTHS (dt, 10 / j)", "MONTHS_BETWEEN (dt, DATE'2020-01-31')", "LAST_DAY (dt)",
    "TRUNC (dt, 'month')", "TRUNC (dm, 'yyyy')", "ROUND (dt, 'mm')", "TRUNC (dt)", "EXTRACT (YEAR FROM dt)", "EXTRACT (MONTH FROM dm)",
    "EXTRACT (HOUR FROM tm)", "EXTRACT (MILLISECOND FROM dm)", "EXTRACT (DAY FROM sd)", "YEAR (dt)", "MONTH (dm)", "DAY (ts)", "HOUR (tm)", "MINUTE (dm)",
    "SECOND (sd)", "QUARTER (dt)", "WEEKDAY (dt)", "DAYOFWEEK (dt)", "DAYOFYEAR (dm)", "WEEK (dt, 1)", "TO_DAYS (dt)", "FROM_DAYS (730000 + j)",
    "TIME_TO_SEC (tm)", "SEC_TO_TIME (j)", "MAKEDATE (2024, j)", "MAKETIME (j, 1, 2)", "UNIX_TIMESTAMP (ts)", "FROM_UNIXTIME (j)",
    "FROM_UNIXTIME (j, '%Y')", "TO_CHAR (dt, 'YYYY-MM-DD')", "TO_CHAR (dm, 'YYYY-MM-DD HH24:MI:SS.FF')", "TO_CHAR (dt)", "TO_CHAR (n)",
    "TO_CHAR (n, '9999.99')", "TO_CHAR (i, 'S9999')", "TO_CHAR (dt, v)", "TO_CHAR (tz, 'YYYY TZR')", "TO_DATE (sd, 'MM/DD/YYYY')", "TO_DATE (sd)",
    "TO_DATE ('01/02/2024', 'MM/DD/YYYY')", "TO_TIME (sd, 'HH24:MI:SS')", "TO_DATETIME (sd, 'YYYY-MM-DD HH24:MI:SS')", "TO_TIMESTAMP (sd)",
    "TO_DATETIME_TZ (sd)", "DATE_FORMAT (dm, '%Y-%m-%d')", "DATE_FORMAT (sd, '%Y')", "TIME_FORMAT (tm, '%H')", "STR_TO_DATE (sd, '%m/%d/%Y')",
    "DATEDIFF (dt, dm)", "TIMEDIFF (dm, dm)", "DATE_ADD (dt, INTERVAL i DAY)", "DATE_ADD (dm, INTERVAL 1 MONTH)", "DATE_SUB (dt, INTERVAL '1-2' YEAR_MONTH)",
    "ADDDATE (dt, 3)", "SUBDATE (dt, j)", "DATE (dm)", "DATE (sd)", "TIME (dm)", "TIMESTAMP (dt)", "TIMESTAMP (dt, tm)", "ADDTIME (dm, tm)",
    "FROM_TZ (dm, '+09:00')", "NEW_TIME (dm, 'UTC', '+09:00')", "TZ_OFFSET ('+09:00')", "UTC_DATE () - dt", "SYSDATE", "SYSDATETIME",
    "SYSTIMESTAMP", "UTC_TIME ()", "SYSTIME",
  };
  const border borders[] =
  {
#define OF_DATES(f) { f " (bd)", "bd", nullptr }, { f " (zd)", "zd", nullptr }, { f " (bm)", "bm", nullptr }, { f " (zm)", "zm", nullptr }, \
    { f " (bs)", "bs", nullptr }, { f " (zs)", "zs", nullptr }, { f " (bz)", "bz", nullptr }, { f " (bx)", "bx", nullptr }, \
    { f " (bw)", "bw", nullptr }, { f " (tl)", "tl", nullptr }, { f " (bv)", "bv", nullptr }
#define OF_TIMES(f) { f " (bt)", "bt", nullptr }, { f " (bm)", "bm", nullptr }, { f " (zm)", "zm", nullptr }, { f " (bs)", "bs", nullptr }, \
    { f " (zs)", "zs", nullptr }, { f " (bz)", "bz", nullptr }, { f " (bx)", "bx", nullptr }, { f " (bw)", "bw", nullptr }, { f " (bv)", "bv", nullptr }
#define WITH_NUMBERS(date) { date " + bh", date, "bh" }, { date " + bi", date, "bi" }, { date " + bl", date, "bl" }, { "bi + " date, date, "bi" }, \
    { date " - bh", date, "bh" }, { date " - bi", date, "bi" }, { date " - bl", date, "bl" }, { date " + 1", date, nullptr }, \
    { date " - 2147483647", date, nullptr }, { "1 + " date, date, nullptr }
#define DIFFERENCE(a, b) { a " - " b, a, b }
    OF_DATES ("YEAR"), OF_DATES ("MONTH"), OF_DATES ("DAY"), OF_DATES ("QUARTER"), OF_DATES ("WEEKDAY"), OF_DATES ("DAYOFWEEK"),
    OF_DATES ("DAYOFYEAR"), OF_DATES ("TO_DAYS"), OF_DATES ("LAST_DAY"), OF_DATES ("DATE"), OF_DATES ("WEEK"),
    OF_TIMES ("HOUR"), OF_TIMES ("MINUTE"), OF_TIMES ("SECOND"), OF_TIMES ("TIME"),
#define EXTRACT_OF(a) { "EXTRACT (YEAR FROM " a ")", a, nullptr }, { "EXTRACT (MONTH FROM " a ")", a, nullptr }, \
    { "EXTRACT (DAY FROM " a ")", a, nullptr }
#define EXTRACT_TIME_OF(a) { "EXTRACT (HOUR FROM " a ")", a, nullptr }, { "EXTRACT (MINUTE FROM " a ")", a, nullptr }, \
    { "EXTRACT (SECOND FROM " a ")", a, nullptr }
#define EXTRACT_MS_OF(a) { "EXTRACT (MILLISECOND FROM " a ")", a, nullptr }
    EXTRACT_OF ("bd"), EXTRACT_OF ("zd"), EXTRACT_OF ("bm"), EXTRACT_OF ("zm"), EXTRACT_OF ("bs"), EXTRACT_OF ("zs"), EXTRACT_OF ("bz"),
    EXTRACT_OF ("bx"), EXTRACT_OF ("bw"), EXTRACT_OF ("tl"), EXTRACT_OF ("bv"), EXTRACT_TIME_OF ("bt"), EXTRACT_TIME_OF ("bm"), EXTRACT_TIME_OF ("bs"),
    EXTRACT_TIME_OF ("zs"), EXTRACT_TIME_OF ("bz"), EXTRACT_TIME_OF ("bx"), EXTRACT_TIME_OF ("bw"), EXTRACT_TIME_OF ("bv"), EXTRACT_MS_OF ("bm"),
    EXTRACT_MS_OF ("bz"), EXTRACT_MS_OF ("bw"), EXTRACT_MS_OF ("bv"),
#undef EXTRACT_OF
#undef EXTRACT_TIME_OF
#undef EXTRACT_MS_OF
    { "CASE WHEN bt + bi = TIME'00:00:00' THEN 1 ELSE 2 END", "bt", "bi" }, { "CASE WHEN bt - bi = TIME'00:00:00' THEN 1 ELSE 2 END", "bt", "bi" },
    { "WEEK (bd, bi)", "bd", "bi" }, { "WEEK (zm, bi)", "zm", "bi" }, { "WEEK (bd, i)", "bd", "i" }, { "WEEK (bv, i)", "bv", "i" },
    { "WEEK (bd, 0)", "bd", nullptr }, { "WEEK (bd, 1)", "bd", nullptr }, { "WEEK (bd, 2)", "bd", nullptr }, { "WEEK (bd, 3)", "bd", nullptr },
    { "WEEK (bd, 4)", "bd", nullptr }, { "WEEK (bd, 5)", "bd", nullptr }, { "WEEK (bd, 6)", "bd", nullptr }, { "WEEK (bd, 7)", "bd", nullptr },
    { "FROM_DAYS (bi)", "bi", nullptr }, { "FROM_DAYS (bh)", "bh", nullptr }, { "FROM_DAYS (bl)", "bl", nullptr },
    { "DATEDIFF (bd, bd)", "bd", nullptr }, { "DATEDIFF (bd, zd)", "bd", "zd" }, { "DATEDIFF (zd, bd)", "zd", "bd" },
    { "DATEDIFF (bd, bm)", "bd", "bm" }, { "DATEDIFF (bm, zm)", "bm", "zm" }, { "DATEDIFF (zm, bm)", "zm", "bm" }, { "DATEDIFF (bv, bd)", "bv", "bd" },
    { "DATEDIFF (zd, bv)", "zd", "bv" }, { "DATEDIFF (bd, DATE'2024-02-29')", "bd", nullptr },
    WITH_NUMBERS ("bd"), WITH_NUMBERS ("zd"), WITH_NUMBERS ("bm"), WITH_NUMBERS ("zm"), WITH_NUMBERS ("bs"), WITH_NUMBERS ("zs"),
    WITH_NUMBERS ("bt"), WITH_NUMBERS ("bz"), WITH_NUMBERS ("bx"), WITH_NUMBERS ("bw"), WITH_NUMBERS ("tl"),
    DIFFERENCE ("bd", "zd"), DIFFERENCE ("bd", "dt"), DIFFERENCE ("dt", "bd"), DIFFERENCE ("bm", "zm"), DIFFERENCE ("bm", "dm"), DIFFERENCE ("dm", "bm"),
    DIFFERENCE ("bs", "zs"), DIFFERENCE ("bs", "ts"), DIFFERENCE ("ts", "bs"), DIFFERENCE ("bt", "tm"), DIFFERENCE ("tm", "bt"),
    DIFFERENCE ("bm", "bd"), DIFFERENCE ("bd", "bm"), DIFFERENCE ("bm", "bs"), DIFFERENCE ("bs", "bm"), DIFFERENCE ("bd", "bs"), DIFFERENCE ("bz", "bm"),
    DIFFERENCE ("bm", "bz"), DIFFERENCE ("bx", "bs"), DIFFERENCE ("bw", "bm"), DIFFERENCE ("bm", "bw"),
    { "bd + 1.5", "bd", nullptr }, { "bd + d", "bd", "d" },
#undef OF_DATES
#undef OF_TIMES
#undef WITH_NUMBERS
#undef DIFFERENCE
    // an interval, a time and the seconds of a date
    { "ADDDATE (bd, bi)", "bd", "bi" }, { "SUBDATE (bd, bi)", "bd", "bi" }, { "TIMESTAMP (bd)", "bd", nullptr },
    { "UNIX_TIMESTAMP (bd)", "bd", nullptr }, { "ADDTIME (bd, bt)", "bd", "bt" }, { "ADDDATE (zd, bi)", "zd", "bi" },
    { "SUBDATE (zd, bi)", "zd", "bi" }, { "TIMESTAMP (zd)", "zd", nullptr }, { "UNIX_TIMESTAMP (zd)", "zd", nullptr },
    { "ADDTIME (zd, bt)", "zd", "bt" }, { "ADDDATE (bm, bi)", "bm", "bi" }, { "SUBDATE (bm, bi)", "bm", "bi" },
    { "TIMESTAMP (bm)", "bm", nullptr }, { "UNIX_TIMESTAMP (bm)", "bm", nullptr }, { "ADDTIME (bm, bt)", "bm", "bt" },
    { "ADDDATE (zm, bi)", "zm", "bi" }, { "SUBDATE (zm, bi)", "zm", "bi" }, { "TIMESTAMP (zm)", "zm", nullptr },
    { "UNIX_TIMESTAMP (zm)", "zm", nullptr }, { "ADDTIME (zm, bt)", "zm", "bt" }, { "ADDDATE (bs, bi)", "bs", "bi" },
    { "SUBDATE (bs, bi)", "bs", "bi" }, { "TIMESTAMP (bs)", "bs", nullptr }, { "UNIX_TIMESTAMP (bs)", "bs", nullptr },
    { "ADDTIME (bs, bt)", "bs", "bt" }, { "ADDDATE (zs, bi)", "zs", "bi" }, { "SUBDATE (zs, bi)", "zs", "bi" },
    { "TIMESTAMP (zs)", "zs", nullptr }, { "UNIX_TIMESTAMP (zs)", "zs", nullptr }, { "ADDTIME (zs, bt)", "zs", "bt" },
    { "ADDDATE (bz, bi)", "bz", "bi" }, { "SUBDATE (bz, bi)", "bz", "bi" }, { "TIMESTAMP (bz)", "bz", nullptr },
    { "UNIX_TIMESTAMP (bz)", "bz", nullptr }, { "ADDTIME (bz, bt)", "bz", "bt" }, { "ADDDATE (bx, bi)", "bx", "bi" },
    { "SUBDATE (bx, bi)", "bx", "bi" }, { "TIMESTAMP (bx)", "bx", nullptr }, { "UNIX_TIMESTAMP (bx)", "bx", nullptr },
    { "ADDTIME (bx, bt)", "bx", "bt" }, { "ADDDATE (bw, bi)", "bw", "bi" }, { "SUBDATE (bw, bi)", "bw", "bi" },
    { "TIMESTAMP (bw)", "bw", nullptr }, { "UNIX_TIMESTAMP (bw)", "bw", nullptr }, { "ADDTIME (bw, bt)", "bw", "bt" },
    { "ADDDATE (tl, bi)", "tl", "bi" }, { "SUBDATE (tl, bi)", "tl", "bi" }, { "TIMESTAMP (tl)", "tl", nullptr },
    { "UNIX_TIMESTAMP (tl)", "tl", nullptr }, { "ADDTIME (tl, bt)", "tl", "bt" }, { "ADDDATE (bv, bi)", "bv", "bi" },
    { "SUBDATE (bv, bi)", "bv", "bi" }, { "TIMESTAMP (bv)", "bv", nullptr }, { "ADDTIME (bv, bt)", "bv", "bt" },
    { "ADD_MONTHS (bd, bi)", "bd", "bi" }, { "ADD_MONTHS (zd, bi)", "zd", "bi" }, { "MONTHS_BETWEEN (bd, zd)", "bd", "zd" },
    { "MONTHS_BETWEEN (bd, dt)", "bd", "dt" }, { "MONTHS_BETWEEN (dt, bd)", "dt", "bd" }, { "FROM_UNIXTIME (bi)", "bi", nullptr },
    { "SEC_TO_TIME (bi)", "bi", nullptr }, { "TIME_TO_SEC (bt)", "bt", nullptr }, { "TIME_TO_SEC (bv)", "bv", nullptr },
    { "ADDTIME (bt, tm)", "bt", "tm" }, { "ADDTIME (bv, bv)", "bv", nullptr }, { "TIMESTAMP (bm, bt)", "bm", "bt" },
    { "TIMESTAMP (bm, bp)", "bm", "bp" }, { "TIMESTAMP (bm, bi)", "bm", "bi" }, { "TIMESTAMP (bm, bl)", "bm", "bl" },
    { "TIMESTAMP (bm, bh)", "bm", "bh" }, { "TIMESTAMP (bm, d)", "bm", "d" }, { "TIMESTAMP (bm, f)", "bm", "f" },
    { "TIMESTAMP (bm, n)", "bm", "n" }, { "TIMESTAMP (bv, bp)", "bv", "bp" }, { "TIMESTAMP (bm, -10)", "bm", nullptr },
    { "TIMESTAMP (bm, 6000)", "bm", nullptr }, { "TIMESTAMP (bm, '-10:20')", "bm", nullptr }, { "TIMESTAMP (bs, bi)", "bs", "bi" },
    { "TIMESTAMP (bd, bt)", "bd", "bt" }, { "TIMEDIFF (bt, tm)", "bt", "tm" }, { "TIMEDIFF (tm, bt)", "tm", "bt" },
    { "TIMEDIFF (bm, dm)", "bm", "dm" }, { "TIMEDIFF (bm, zm)", "bm", "zm" }, { "TIMEDIFF (bs, zs)", "bs", "zs" },
    { "TIMEDIFF (bs, ts)", "bs", "ts" }, { "TIMEDIFF (bd, zd)", "bd", "zd" }, { "TIMEDIFF (dt, bd)", "dt", "bd" },
    { "TIMEDIFF (bz, tz)", "bz", "tz" }, { "TIMEDIFF (bx, sz)", "bx", "sz" }, { "TIMEDIFF (bv, bp)", "bv", "bp" },
    { "TIMEDIFF (bv, sd)", "bv", "sd" }, { "TIMEDIFF (sd, bv)", "sd", "bv" },
  };

  // DATE_ADD and DATE_SUB of each type with each unit
  std::vector<std::string> interval_texts ()
  {
    std::vector<std::string> all;
    for (const std::string date :
	 { "bd", "zd", "bm", "zm", "bs", "zs", "bz", "bx", "bw", "tl", "bv"
	 })
      {
	for (const char *unit :
	     { "MILLISECOND", "SECOND", "MINUTE", "HOUR", "DAY", "WEEK", "MONTH", "QUARTER", "YEAR"
	     })
	  {
	    all.push_back ("DATE_ADD (" + date + ", INTERVAL bi " + unit + ")");
	  }
	all.push_back ("DATE_SUB (" + date + ", INTERVAL bi DAY)");
	all.push_back ("DATE_SUB (" + date + ", INTERVAL bi MONTH)");
	all.push_back ("DATE_SUB (" + date + ", INTERVAL bl HOUR)");
	all.push_back ("DATE_ADD (" + date + ", INTERVAL bl YEAR)");
	all.push_back ("DATE_ADD (" + date + ", INTERVAL bh WEEK)");
	all.push_back ("DATE_SUB (" + date + ", INTERVAL bp YEAR_MONTH)");
	all.push_back ("DATE_ADD (" + date + ", INTERVAL bp DAY_MILLISECOND)");
      }
    for (const char *unit :
	 { "SECOND_MILLISECOND", "MINUTE_MILLISECOND", "HOUR_MILLISECOND", "MINUTE_SECOND", "HOUR_SECOND", "DAY_SECOND",
	   "HOUR_MINUTE",
	   "DAY_MINUTE", "DAY_HOUR", "YEAR_MONTH"
	 })
      {
	all.push_back (std::string ("DATE_ADD (bm, INTERVAL bp ") + unit + ")");
	all.push_back (std::string ("DATE_ADD (bd, INTERVAL bp ") + unit + ")");
      }
    return all;
  }

  // the two columns are where their names stand in the text
  std::vector<border> interval_borders (const std::vector<std::string> &texts)
  {
    std::vector<border> all;
    for (const std::string &text : texts)
      {
	border one = { text.c_str (), nullptr, nullptr };
	for (const column &c : columns)
	  {
	    one.a = text.compare (10, std::strlen (c.name) + 1, std::string (c.name) + ",") == 0 ? c.name : one.a;
	    one.b = text.find (std::string (" ") + c.name + " ") != std::string::npos ? c.name : one.b;
	  }
	all.push_back (one);
      }
    return all;
  }

  const char *const others[] =
  {
    "JSON_EXTRACT (js, '$.a')", "JSON_EXTRACT (js, jp)", "JSON_VALID (v)", "JSON_TYPE (js)", "JSON_LENGTH (js)", "JSON_DEPTH (js)", "JSON_QUOTE (v)",
    "JSON_UNQUOTE (js)", "JSON_PRETTY (js)", "JSON_KEYS (js)", "JSON_CONTAINS (js, '1', jp)", "JSON_CONTAINS_PATH (js, 'one', jp)",
    "JSON_ARRAY ()", "JSON_OBJECT ()", "JSON_ARRAY (i, v, js)", "JSON_OBJECT ('k', i, 'l', js)", "JSON_INSERT (js, '$.z', i)", "JSON_REPLACE (js, '$.a', v)", "JSON_SET (js, '$.a', 10 / j)",
    "JSON_REMOVE (js, '$.a')", "JSON_MERGE_PRESERVE (js, js)", "JSON_MERGE_PATCH (js, js)", "JSON_ARRAY_APPEND (js, '$', i)",
    "JSON_ARRAY_INSERT (js, '$[0]', i)", "JSON_SEARCH (js, 'one', 's')", "js -> '$.a'", "js ->> '$.a'",
    "SET {i, n}", "USER ()", "DATABASE ()", "SCHEMA ()", "VERSION ()", "CURRENT_USER", "SLEEP (0)", "BIT_TO_BLOB (b)",
    "CHAR_TO_CLOB (v)", "BLOB_LENGTH (BIT_TO_BLOB (b))", "CLOB_TO_CHAR (CHAR_TO_CLOB (v))", "INDEX_CARDINALITY ('rf_t', 'none', 0)",
  };
#define EVERYWHERE(list) everywhere (list, sizeof (list) / sizeof (list[0]))
}

TEST_F (Functions, Numbers)
{
  EVERYWHERE (numbers);
}

TEST_F (Functions, Choices)
{
  EVERYWHERE (choices);
}

TEST_F (Functions, Casts)
{
  EVERYWHERE (casts);
}

TEST_F (Functions, Strings)
{
  EVERYWHERE (strings);
  same ("LOCATE (p, v, 2), LOCATE (p, v, j)");
}

TEST_F (Functions, Dates)
{
  EVERYWHERE (dates);
}

// each day from January 1 of year 1 to December 31, 9999, counted here one after the other
TEST_F (Functions, EveryDayOfTheCalendar)
{
  const int days[] = { 31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31 };
  DB_DATE date = DB_DATE_MIN, last = 0;
  int month = 1, day = 1, year = 1, m, d, y;
  for (; year <= 9999; date++)
    {
      const bool leap = year % 4 == 0 && (year < 1582 || year % 100 != 0 || year % 400 == 0);
      const int in_month = days[month - 1] + (month == 2 && leap);
      db_date_split (date, &m, &d, &y);
      ASSERT_TRUE (m == month && d == day && y == year) << date << ": " << m << "/" << d << "/" << y;
      julian_decode ((int) date, &m, &d, &y, nullptr);
      ASSERT_TRUE (m == month && d == day && y == year) << date;
      ASSERT_EQ (julian_encode (month, day, year), (int) date);
      if (day == 1)
	{
	  last = db_date_last_day (date);
	}
      ASSERT_EQ (db_date_last_day (date), last) << date;
      if (date > DB_DATE_GREGORIAN)
	{
	  ASSERT_EQ (db_date_day_of_week (date), (db_date_day_of_week (date - 1) + 1) % 7) << date;
	  ASSERT_EQ (db_date_to_days (date), db_date_to_days (date - 1) + 1) << date;
	}
      if (day == in_month)
	{
	  ASSERT_EQ (last, date);
	  day = 0;
	  month++;
	}
      if (month > 12)
	{
	  month = 1;
	  year++;
	}
      day = year == 1582 && month == 10 && day == 4 ? 15 : day + 1;
    }
  EXPECT_EQ (date - 1, (DB_DATE) DB_DATE_MAX);
  EXPECT_EQ (db_date_day_of_week (julian_encode (1, 1, 2024)), 1);	// a Monday
  EXPECT_EQ (db_date_to_days (julian_encode (10, 7, 2007)), 733321);	// the example of the manual
  EXPECT_EQ (db_date_from_days (733321), (DB_DATE) julian_encode (10, 7, 2007));
}

TEST_F (Functions, DatesAtTheBorders)
{
  for (const border &one : borders)
    {
      all_pairs (one);
    }
}

TEST_F (Functions, DatesAtTheBordersWithNullForAnError)
{
  const with_parameter null (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, true);
  for (const border &one : borders)
    {
      all_pairs (one);
    }
}

TEST_F (Functions, IntervalsAtTheBorders)
{
  const std::vector<std::string> texts = interval_texts ();
  for (const border &one : interval_borders (texts))
    {
      all_pairs (one);
    }
}

TEST_F (Functions, IntervalsAtTheBordersWithNullForAnError)
{
  const with_parameter null (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, true);
  const std::vector<std::string> texts = interval_texts ();
  for (const border &one : interval_borders (texts))
    {
      all_pairs (one);
    }
}

// the values above are of Seoul: 15:59:59 and 16:00:00 there are both sides of the hour that New York leaves out in March
TEST_F (Functions, DatesInAZoneWithSummerTime)
{
  ASSERT_EQ (run_sql ("SET TIME ZONE 'America/New_York'").error, NO_ERROR) << er_msg ();
  for (const border &one : borders)
    {
      const std::string column = one.a;
      if (column == "bs" || column == "zs" || column == "bw" || column == "bx" || column == "bz" || column == "bm")
	{
	  all_pairs (one);
	}
    }
  const std::vector<std::string> texts = interval_texts ();
  for (const border &one : interval_borders (texts))
    {
      const std::string column = one.a;
      if (column == "bs" || column == "bz" || column == "bw")
	{
	  all_pairs (one);
	}
    }
  EXPECT_EQ (run_sql ("SET TIME ZONE 'Asia/Seoul'").error, NO_ERROR) << er_msg ();
}

TEST_F (Functions, Others)
{
  EVERYWHERE (others);
}

TEST_F (Functions, StringsOfTheOracleStyle)
{
  const with_parameter empty (PRM_ID_ORACLE_STYLE_EMPTY_STRING, true);
  EVERYWHERE (strings);
}

// A CHAR can come without the pad characters of its precision: what is put behind it, and a cast of it, have them
TEST_F (Functions, ACharWithoutItsPads)
{
  for (const char *expression :
       {
	       "c || v", "v || c", "c || c", "CONCAT (c)", "CONCAT (c, v, c)", "CONCAT_WS (c, c, v)", "CONCAT_WS (',', c)",
	       "CAST (c AS VARCHAR)",
	       "CAST (c AS CHAR (9))", "CAST (c AS CHAR (6))", "CAST (c AS VARCHAR (6))", "CASE WHEN i > 0 THEN c ELSE c END",
	       "NVL (c, c)", "COALESCE (c, c)", "NULLIF (c, 'x')", "LEAST (c, c)", "DECODE (i, 1, c, c)", "IF (i > 0, c, c)"
       })
    {
      row_path path ("rf_t", std::string ("SELECT ") + expression + " FROM rf_t");
      expr_rows program (path, "rf_t", 1024);
      ASSERT_TRUE (program.native () && program.ok ()) << expression;
      std::vector<value_row> rows = random_rows (65);
      for (size_t c = 0; c < columns.size (); c++)
	{
	  for (size_t r = 0; r < rows.size () && std::string (columns[c].name) == "c"; r++)
	    {
	      const char *const text = r % 3 == 0 ? "" : r % 3 == 1 ? "ab" : "\xea\xb0\x80z";
	      db_make_char (&rows[r][c], domains[c]->precision, text, (int) std::strlen (text), TP_DOMAIN_CODESET (domains[c]),
			    TP_DOMAIN_COLLATION (domains[c]));
	    }
	}
      compare (program.run (rows), path.run (rows), expression);
    }
}

TEST_F (Functions, NullForAnError)
{
  const with_parameter null (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, true);
  EVERYWHERE (dates);
  EVERYWHERE (numbers);
}

// n and i are read by five operations and a condition: each becomes numbers one time for a batch, a constant one time for the
// execution, and no step makes a DB_VALUE
TEST_F (Functions, NumbersOfABatchAreMadeOneTime)
{
  row_path path ("rf_t", "SELECT n * n, n + 1, n - i, n * n + i FROM rf_t WHERE n + i > -100000");
  expr_rows program (path, "rf_t", 1024);
  ASSERT_TRUE (program.native () && program.ok ());
  uint64_t made[2], values[2];
  for (int batches = 1; batches <= 2; batches++)
    {
      std::vector<value_row> rows = random_rows (1024 * batches);
      for (size_t r = 0; r < rows.size (); r++)
	{
	  for (size_t c = 0; c < columns.size (); c++)
	    {
	      if (std::string (columns[c].name) == "i")
		{
		  db_make_int (&rows[r][c], (int) (r % 100));
		}
	      else if (std::string (columns[c].name) == "n")
		{
		  rows[r][c] = pools[c][1 + r % 2];
		  rows[r][c].need_clear = false;
		}
	    }
	}
      exec_test_reset_counts ();
      EXPECT_EQ (program.run (rows).values.size (), rows.size ());
      made[batches - 1] = exec_test_get_count (EXEC_TEST_COUNTER_NUMBERS_MADE);
      values[batches - 1] = exec_test_get_count (EXEC_TEST_COUNTER_STEP_DBVAL);
    }
  // n and i for each batch; the two constants in the first run alone
  EXPECT_EQ (made[0], 2u + 2u);
  EXPECT_EQ (made[1], 2u * 2u);
  EXPECT_EQ (values[0], 0u);
  EXPECT_EQ (values[1], 0u);
}

// What computes over raw values: the list grows with each function that gets a loop, until all are here
TEST_F (Functions, TheLoopsMakeNoDbValue)
{
  const char *const raw[] =
  {
    "n + w", "n - i", "u * n", "w / j", "n + 1.5", "l - u", "CASE WHEN n > w THEN 1 ELSE 2 END", "CASE WHEN n > j THEN 1 ELSE 2 END", "CASE WHEN n <=> u THEN 1 ELSE 2 END",
    "FLOOR (h)", "FLOOR (i)", "FLOOR (l)", "FLOOR (f)", "FLOOR (d)", "CEIL (h)", "CEIL (i)", "CEIL (l)", "CEIL (f)", "CEIL (d)",
    "UPPER (v)", "LOWER (v)", "UPPER (c)", "SUBSTR (v, 2)", "SUBSTR (v, 2, 3)", "SUBSTR (v, j, i)", "SUBSTRING (v, 2, 3)",
    "EXTRACT (YEAR FROM dt)", "EXTRACT (MONTH FROM dm)", "EXTRACT (HOUR FROM tm)", "EXTRACT (MILLISECOND FROM dm)", "EXTRACT (DAY FROM sd)",
    "EXTRACT (DAY FROM ts)", "YEAR (dt)", "YEAR (dm)", "YEAR (ts)", "YEAR (tl)", "YEAR (tz)", "YEAR (sz)", "YEAR (bw)", "YEAR (sd)", "MONTH (dt)", "MONTH (dm)", "DAY (dt)",
    "DAY (ts)", "QUARTER (dt)", "QUARTER (sd)", "WEEKDAY (dt)", "DAYOFWEEK (dm)", "DAYOFYEAR (dt)", "TO_DAYS (dt)", "TO_DAYS (dm)", "FROM_DAYS (i)",
    "LAST_DAY (dt)", "WEEK (dt)", "WEEK (dt, 1)", "HOUR (tm)", "MINUTE (tm)", "SECOND (tm)", "HOUR (sd)", "DATE (sd)", "TIME (tm)", "TIME (dm)",
    "TIME (ts)", "TIME (sd)", "DATEDIFF (dt, dt)", "DATEDIFF (dt, DATE'2020-01-31')", "dt + 1", "1 + dt", "dt + i", "dt + h", "dt + l", "dt - 1",
    "dt - dt", "dm + 1000", "dm - i", "dm - dm", "ts + 5", "ts - 5", "ts - ts", "tm + 10", "tm - 10", "tm - tm",
    "ADDDATE (dt, 3)", "ADDDATE (dt, j)", "ADDDATE (dm, 3)", "ADDDATE (ts, 3)", "ADDDATE (tz, i)", "ADDDATE (tl, 3)", "ADDDATE (sz, 3)",
    "ADDDATE (bw, 3)", "SUBDATE (dt, j)", "SUBDATE (sd, 3)", "DATE_ADD (dt, INTERVAL 1 DAY)", "DATE_ADD (dt, INTERVAL j MONTH)",
    "DATE_ADD (dt, INTERVAL 1 HOUR)", "DATE_ADD (dm, INTERVAL 1 MONTH)", "DATE_ADD (ts, INTERVAL 1 DAY)",
    "DATE_ADD (tz, INTERVAL l SECOND)", "DATE_ADD (dm, INTERVAL '1 10:00:00' DAY_SECOND)", "DATE_SUB (dt, INTERVAL 1 YEAR)",
    "DATE_SUB (dt, INTERVAL '1-2' YEAR_MONTH)", "DATE_SUB (sd, INTERVAL 1 DAY)", "DATE_SUB (tl, INTERVAL h DAY)", "ADD_MONTHS (dt, 1)",
    "ADD_MONTHS (dt, j)", "MONTHS_BETWEEN (dt, DATE'2020-01-31')", "TIMESTAMP (dt)", "TIMESTAMP (dm)", "TIMESTAMP (ts)", "TIMESTAMP (sd)",
    "TIMESTAMP (dt, tm)", "TIMESTAMP (dm, 10)", "TIMESTAMP (dm, '10:20:30')", "TIMESTAMP (dm, d)", "TIMEDIFF (tm, tm)", "TIMEDIFF (dm, dm)",
    "TIMEDIFF (ts, ts)", "TIMEDIFF (sd, sd)", "UNIX_TIMESTAMP (ts)", "UNIX_TIMESTAMP (dm)", "UNIX_TIMESTAMP (dt)", "UNIX_TIMESTAMP (tz)",
    "FROM_UNIXTIME (j)", "TIME_TO_SEC (tm)", "TIME_TO_SEC (sd)", "SEC_TO_TIME (j)",
    "CHAR_LENGTH (v)", "CHAR_LENGTH (c)", "OCTET_LENGTH (v)", "OCTET_LENGTH (b)", "BIT_LENGTH (v)", "BIT_LENGTH (b)", "TRIM (v)",
    "TRIM (p FROM v)", "LTRIM (v)", "LTRIM (v, p)", "RTRIM (v)", "RTRIM (v, p)", "POSITION (p IN v)", "LOCATE (p, v)", "LOCATE (p, v, j)",
    "INSTR (v, p)", "INSTR (v, p, j)", "INSTR (v, p, -1)", "LEFT (v, 2)", "LEFT (c, j)", "RIGHT (v, 2)", "RIGHT (v, j)", "MID (v, 2, 2)", "MID (v, j, i)",
    "CAST (c AS VARCHAR)", "CAST (c AS CHAR (30))", "CAST (v AS CHAR (100))", "CAST (v AS VARCHAR (100))",
    "v || p", "c || v", "c || c", "v || c", "v + p", "CONCAT (v, p, c)", "CONCAT (v)", "CONCAT (c)", "CONCAT_WS (',', v, p)", "CONCAT_WS (p, v, c, v)",
    "STRCMP (v, p)", "STRCMP (c, v)", "SUBSTRING_INDEX (v, p, 1)", "SUBSTRING_INDEX (v, 'l', j)", "REVERSE (v)", "LPAD (v, 10)", "LPAD (v, 10, p)", "RPAD (v, 10)", "RPAD (v, 10, p)",
    "REPLACE (v, p, '-')", "REPLACE (v, p)", "REPLACE (v, 'a', p)", "REPEAT (v, 3)", "SPACE (3)", "SPACE (j)",
    "CAST (CAST (h AS INT) AS SMALLINT)", "CAST (CAST (h AS BIGINT) AS SMALLINT)", "CAST (CAST (h AS FLOAT) AS SMALLINT)",
    "CAST (CAST (h AS DOUBLE) AS SMALLINT)", "CAST (CAST (i AS BIGINT) AS INT)", "CAST (CAST (h AS FLOAT) AS INT)",
    "CAST (CAST (i AS DOUBLE) AS INT)", "CAST (CAST (h AS FLOAT) AS BIGINT)", "CAST (CAST (i AS DOUBLE) AS BIGINT)",
    "CAST (CAST (f AS DOUBLE) AS FLOAT)",
    "CAST (h - 0.5 AS SMALLINT)", "CAST (n AS INT)", "CAST (n AS BIGINT)", "CAST (n AS FLOAT)", "CAST (w AS DOUBLE)", "n * d",
    "CAST (h AS VARCHAR (10))", "CAST (i AS VARCHAR (20))", "CAST (l AS VARCHAR (20))", "SUBSTR (i, 1, 2)", "UPPER (l)",
  };
  for (const char *expression : raw)
    {
      row_path path ("rf_t", std::string ("SELECT ") + expression + " FROM rf_t");
      // a batch, and a program that gets one row after the other
      for (const int cap :
	   {
		   1024, 1
	   })
	{
	  expr_rows program (path, "rf_t", (uint16_t) cap);
	  ASSERT_TRUE (program.native () && program.ok ()) << expression;
	  const std::vector<value_row> rows = random_rows (cap == 1 ? 16 : 1024);
	  exec_test_reset_counts ();
	  (void) program.run (rows);
	  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_STEP_DBVAL), 0u) << expression << ", " << cap;
	}
    }
}

// The row path takes the number of the row before for a NULL one, when an operator computed it
TEST_F (Functions, EltOfNull)
{
  row_path path ("rf_t", "SELECT ELT (10 / j, 'a', 'b') FROM rf_t");
  expr_rows program (path, "rf_t", 1024);
  ASSERT_TRUE (program.native () && program.ok ());
  std::vector<value_row> rows = random_rows (2);
  db_make_int (&rows[0][1], 10);
  db_make_null (&rows[1][1]);
  const row_outcome got = program.run (rows);
  ASSERT_EQ (got.values.size (), 2u);
  EXPECT_NE (got.values[0][0], "NULL");
  EXPECT_EQ (got.values[1][0], "NULL");
}

// each row has its own position under oracle_style_empty_string, also when the start lies past the string
TEST_F (Functions, LocateBehindTheEnd)
{
  const with_parameter empty (PRM_ID_ORACLE_STYLE_EMPTY_STRING, true);
  row_path path ("rf_t", "SELECT LOCATE (p, v, 9) FROM rf_t");
  expr_rows program (path, "rf_t", 1024);
  ASSERT_TRUE (program.native () && program.ok ());
  std::vector<value_row> rows = random_rows (2);
  const char *const texts[2][2] = { { "abcdefghijk", "j" }, { "ab", "b" } };
  for (int r = 0; r < 2; r++)
    {
      for (int c = 0; c < 2; c++)
	{
	  db_make_varchar (&rows[r][10 + c], 60, texts[r][c], (int) std::strlen (texts[r][c]), LANG_SYS_CODESET,
			   LANG_SYS_COLLATION);
	}
    }
  const row_outcome got = program.run (rows);
  ASSERT_EQ (got.values.size (), 2u);
  EXPECT_EQ (got.values[0][0], "integer 10");
  EXPECT_EQ (got.values[1][0], "NULL");
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new FunctionEnv ());
  return RUN_ALL_TESTS ();
}
