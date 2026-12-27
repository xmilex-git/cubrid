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
    { "d", "DOUBLE", { "0", "0.5", "-1.75", "100.125", "1e300" } },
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
    { "tl", "TIMESTAMPLTZ", { "01/31/2024 01:02:03", "07/04/2026 23:59:59" } },
    { "sz", "TIMESTAMPTZ", { "01/31/2024 01:02:03 +09:00", "07/04/2026 23:59:59 UTC" } },
    { "sd", "VARCHAR (40)", { "01/31/2024", "2024-02-29", "2024-01-31 10:20:30", "nonsense", "12:13:14" } },
    { "e", "ENUM ('red', 'Green', '7')", { "red", "Green", "7" } },
    { "b", "BIT VARYING (32)", { "aa", "bb01", "" } },
    { "js", "JSON", { "{\"a\":1,\"b\":[1,2]}", "[1,2,3]", "\"s\"", "5" } },
    { "jp", "VARCHAR (20)", { "$.a", "$.b[0]", "$[1]", "$" } },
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
    "SUBSTR (v, j, i)", "SUBSTR (v, 2, 2147483647)", "SUBSTRING (v, 3, 2147483647)", "SUBSTR (v, -2147483647 - 1, 2)",
    "SUBSTR (v, 2)", "SUBSTR (v, 2, 3)", "SUBSTR (v, j, 2)", "SUBSTR (v, -3, 2)", "SUBSTR (v, 10 / j)", "SUBSTRING (v, 0, 2)", "SUBSTRING (v FROM 2)",
    "SUBSTRB (v, 2, 2)", "SUBSTRING_INDEX (v, p, 1)", "SUBSTRING_INDEX (v, ',', -1)", "UPPER (v)", "LOWER (v)", "UPPER (c)", "UPPER ('abc')",
    "TRIM (v)", "TRIM (LEADING p FROM v)", "TRIM (BOTH ' ' FROM c)", "LTRIM (v)", "RTRIM (v, p)", "LTRIM (v, 'aH')", "LENGTH (v)",
    "CHAR_LENGTH (v)", "OCTET_LENGTH (c)", "BIT_LENGTH (v)", "LENGTH (i)", "REPLACE (v, p, '-')", "REPLACE (v, p)", "REPLACE (v, 'a', p)",
    "TRANSLATE (v, p, 'xy')", "INSTR (v, p)", "INSTR (v, p, 2)", "INSTR (v, 'l', -1)", "INSTRB (v, p, 1)", "POSITION (p IN v)", "LOCATE (p, v)",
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

TEST_F (Functions, Others)
{
  EVERYWHERE (others);
}

TEST_F (Functions, StringsOfTheOracleStyle)
{
  const with_parameter empty (PRM_ID_ORACLE_STYLE_EMPTY_STRING, true);
  EVERYWHERE (strings);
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
  };
  for (const char *expression : raw)
    {
      row_path path ("rf_t", std::string ("SELECT ") + expression + " FROM rf_t");
      expr_rows program (path, "rf_t", 1024);
      ASSERT_TRUE (program.native () && program.ok ()) << expression;
      const std::vector<value_row> rows = random_rows (1024);
      exec_test_reset_counts ();
      (void) program.run (rows);
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_STEP_DBVAL), 0u) << expression;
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
// shortcut: release only; run it on both builds when LOCATE computes over raw values
#if defined (NDEBUG)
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
#endif /* NDEBUG */

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new FunctionEnv ());
  return RUN_ALL_TESTS ();
}
