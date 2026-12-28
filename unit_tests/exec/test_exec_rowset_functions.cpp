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
      "bd", "DATE", { "01/11/2024", "02/12/2024", "03/13/2024", "01/01/2001", "12/31/2025", "01/01/0001", "01/02/0001", "02/29/1500", "10/04/1582", "10/15/1582", "02/28/1900", "03/01/1900", "02/29/2000", "12/31/2023",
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
      "bz", "DATETIMETZ", { "03/10/2024 01:59:59 -00:30", "03/10/2024 01:59:59.999 America/New_York", "03/10/2024 03:00:00 America/New_York",
	"11/03/2024 01:30:00 America/New_York EDT", "11/03/2024 01:30:00 America/New_York EST", "01/01/2024 00:00:00 -12:00"
      }
    },
    {
      "bx", "TIMESTAMPTZ", { "03/10/2024 01:59:59 -00:30", "03/10/2024 01:59:59 America/New_York", "03/10/2024 03:00:00 America/New_York",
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
    { "bo", "VARCHAR (40)", { "Asia/Seoul", "America/New_York", "UTC", "+09:00", "-12:34", "Nowhere/At_All", "", " Asia/Seoul", "Europe/London" } },
    // units of TRUNC and ROUND, and times at which ROUND changes the day, the week, the month, the quarter or the year
    {
      "bb", "VARCHAR (100)", { "", "default", "Default", "yyyy", "YY", "month", "mon", "MM",
	"dd", "hh24", "hh12", "hh", "h", "mi", "ss", "ff",
	"q", "day", "DY", "d", "cc", "am", "tzr", "x",
	"-", "y", "yyyy-mm", " yyyy", "yyyy ", "   ", "\"q\"", "yyyyq",
	"this unit is longer than the copy on the stack, so it is no unit at all"
      }
    },
    {
      "bu", "DATETIME", { "07/01/2024 00:00:00", "06/30/2024 23:59:59.999", "02/15/2024 11:59:59.999", "02/15/2024 12:00:00", "02/16/2024 00:00:00", "03/31/2024 12:00:00",
	"11/15/2024 23:29:59.999", "11/16/2024 23:30:00", "12/16/2024 23:59:29.999", "12/15/2024 23:59:30", "12/31/2024 23:59:59.499", "12/31/2024 23:59:59.500",
	"01/03/2024 11:00:00", "01/03/2024 12:00:00", "01/04/2024 00:00:00", "03/01/1500 10:00:00", "03/02/1500 12:00:00", "03/01/1400 00:00:00", "03/02/1300 00:00:00", "03/03/1100 00:00:00", "10/04/1582 12:00:00", "10/15/1582 12:00:00", "11/01/1582 00:00:00",
	"11/14/1582 12:00:00", "11/15/1582 12:00:00", "01/01/0001 12:00:00", "01/05/0001 00:00:00", "00/00/0000 00:00:00", "12/24/9999 12:00:00", "12/25/9999 12:00:00", "12/30/9999 12:00:00",
	"12/31/9999 11:59:59.999", "12/31/9999 12:00:00", "06/30/9999 00:00:00", "07/01/9999 00:00:00", "11/16/9999 00:00:00", "12/16/9999 00:00:00"
      }
    },
    // the same for STR_TO_DATE
    {
      "bj", "VARCHAR (200)", { "5 60 2024", "3 0 2026", "5 1 2026", "2 1 2026", "2024-11-03 01:30:00 America/New_York EST", "2024-11-03 01:30:00 America/New_York EDT", "2024-02-29 13:14:15 EST America/New_York", "2024-02-29 13:14:15 Asia/Seoul +09", "2024-02-29", "2024-02-30", "24-02-29", "69-1-1", "70-1-1", "2024-13-01",
	"2024-00-00", "0000-00-00", "0-1-1", "1582-10-10", "9999-12-31", "2023-02-29",
	"29th 2 2024", "1st 1 2024", "3 rd", "Feb 29 2024", "february 29 2024", "2\xEC\x9B\x94 29 2024",
	"Thu 9 2024", "Sunday 0 2024", "Sat 0 2023", "0 0 2023", "0 1 2023", "1 0 2023",
	"1 1 2023", "3 0 2021", "5 1 2021", "0 53 2024", "6 53 9999", "6 99 2024",
	"7 1 2024", "0 0 0", "1 0 1", "60 2024", "366 2024", "366 2023",
	"367 2024", "0 2024", "13:14:15", "13 : 14 : 15", "1:2:3 PM", "12:00:00 AM",
	"12:00:00 pm", "0:0:0 AM", "13:1:1 PM", "24:00:00", "23:60:00", "23:59:60",
	"1:2", "2024-02-29 13:14:15.678", "2024-02-29 13:14:15 Asia/Seoul", "2024-02-29 13:14:15 America/New_York EST", "2024-02-29 13:14:15 +09:00", "2024-02-29 13:14:15 -05:30",
	"2024-03-10 02:30:00 America/New_York", "2024-02-29 13:14:15 Nowhere", "  2024-02-29  ", "", " ", "                                        2024-02-29                              ",
	"% 2024", "2024-02-29 this text is longer than the copy that is on the stack of it"
      }
    },
    {
      "bn", "VARCHAR (200)", { "%m %j %Y", "%Y-%m-%d %T %TZD3 %TZR", "%Y-%m-%d", "%y-%c-%e", "%D %m %Y", "%D", "%b %d %Y", "%M %d %Y",
	"%a %U %Y", "%W %u %Y", "%w %U %Y", "%w %u %Y", "%w %V %X", "%w %v %x",
	"%w %V %x", "%j %Y", "%Y", "%d", "%m", "%T",
	"%H:%i:%s", "%h:%i:%S %p", "%r", "%T %p", "%k:%i", "%l:%i",
	"%Y-%m-%d %T.%f", "%Y-%m-%d %T %TZR", "%Y-%m-%d %T %TZR %TZD", "%Y-%m-%d %T %TZR %TZD3", "%Y-%m-%d %T %TZH:%TZM", "%Y-%m-%d %T %TZR %TZH",
	"%Y-%m-%d %T %TZM", "%Y-%m-%d %T %TZD99", "%Y-%m-%d %TZ", "%Y %Y %Y", "%%", "%% %Y",
	"%Y %%d", "%q", "% Y", "%Y-%m-%d %", "", "no",
	" %Y - %m - %d ", "%Y-%m-%d this text is longer than the copy that is on the stack of it"
      }
    },
    // strings that TO_DATE and its kind read, and their formats: right, not right for the type, with a part two times, longer than 64 bytes
    {
      "bq", "VARCHAR (200)", { "2024-11-03 01:30:00 America/New_York EST", "2024-11-03 01:30:00 America/New_York EDT", "am 10", "2024-02-29 13:14:15 Asia/Seoul +09", "2024-02-29", "2024-02-30", "24-02-29", "02/29/2024", "February 29, 2024", "29 feb 2024",
	"Thursday 02/29/2024", "THU 02/29/2024", "Friday 02/29/2024", "5 2024-02-29", "2024-02-29 13:14:15", "2024-02-29 01:14:15 PM",
	"2024-02-29 01:14:15 a.m.", "2024-02-29 13:14:15.678", "2024-02-29 13:14:15.9996", "13:14:15", "01:14 PM", "24:00:00",
	"12 AM", "12 pm", "7", "2024-02-29 13:14:15 Asia/Seoul", "2024-02-29 13:14:15 America/New_York EST", "2024-02-29 13:14:15 +09:00",
	"2024-02-29 13:14:15 -05:30", "2024-03-10 02:30:00 America/New_York", "2024-02-29 13:14:15 Nowhere/At_All", "2024-02-29   ", "   2024-02-29", "2024",
	"", " ", "\t\n", "0000-00-00", "00/00/0000", "00/00/0000 00:00:00",
	"9999-12-31 23:59:59", "0001-01-01", "1582-10-10", "2024-13-01", "2024-02-32", "2024\xEB\x85\x84 02\xEC\x9B\x94",
	"2024 2\xEC\x9B\x94 29", "of 2024", "                                        2024-02-29                              ", "2024-02-29 13:14:15 this text is longer than the copy that is on the stack"
      }
    },
    {
      "bk", "VARCHAR (200)", { "AM HH24", "YYYY-MM-DD", "yy-mm-dd", "MM/DD/YYYY", "MONTH DD, YYYY", "DD MON YYYY", "DAY MM/DD/YYYY",
	"DY MM/DD/YYYY", "D YYYY-MM-DD", "YYYY-MM-DD HH24:MI:SS", "YYYY-MM-DD HH:MI:SS AM", "YYYY-MM-DD HH12:MI:SS p.m.", "YYYY-MM-DD HH24:MI:SS.FF",
	"HH24:MI:SS", "HH:MI AM", "HH PM", "H", "YYYY-MM-DD HH24:MI:SS TZR", "YYYY-MM-DD HH24:MI:SS TZR TZD",
	"YYYY-MM-DD HH24:MI:SS TZH:TZM", "YYYY-MM-DD HH24:MI:SS TZR TZH", "YYYY-MM-DD HH24:MI:SS TZM", "YYYY-MM-DD   ", "   YYYY-MM-DD", "YYYY",
	"YYYY-YYYY", "MM MON", "HH24 AM", "HH24:HH", "MM", "CC",
	"Q", "YYYYx", "\"of\" YYYY", "YYYY\"\xEB\x85\x84\" MM\"\xEC\x9B\x94\"", "YYYY MONTH DD", "YYYY MON DD",
	"", "   ", "YYYY-MM-DD \"13:14:15 this text is longer than the copy that is on the stack\"", "                                        YYYY-MM-DD                              "
      }
    },
    // formats of DATE_FORMAT: each kind of an end, a letter without a meaning, a zone, one of more than 32 bytes
    {
      "bg", "VARCHAR (200)", { "", "%", "%%", "%%%", "a%", "%Y", "%T", "%TZ", "%TZR", "%TZx%TZH:%TZM", "%q%z", "%Y%m%d %", "\xEA\xB0\x80%M", "%\xEA\xB0\x80",
	"%Y-%m-%d %H:%i:%s.%f %p %W %M %j %a %b", "no part of a date is in this text of a format",
	"%d-%m-%y-%H-%i-%s-%d-%m-%y-%H-%i-%s-%d-%m-%y-%H-%i-%s-%d-%m-%y-%H-%i-%s-%d-%m-%y-%H-%i-%s"
      }
    },
    // formats of TO_CHAR: right for all types, for some, and for none; one of 64 bytes and more with blanks at its front
    {
      "bf", "VARCHAR (200)", { "", " ", "YYYY", "HH24", "FF", "TZR", "H", "\"a", "\"a\"", "x", "MM/DD", "DAY", "am", "CC Q D", "-:/,.;",
	"   YYYY-MM-DD YYYY-MM-DD YYYY-MM-DD YYYY-MM-DD YYYY-MM-DD YYYY-MM-DD", "HH24:MI:SS HH24:MI:SS HH24:MI:SS HH24:MI:SS HH24:MI:SS HH24:MI:SS HH24:MI:SS"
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

  // the functions that few statements have
  const border rare[] =
  {
    { "MAKEDATE (bi, i)", "bi", "i" }, { "MAKEDATE (j, bi)", "j", "bi" }, { "MAKEDATE (bh, 366)", "bh", nullptr }, { "MAKEDATE (9999, bi)", "bi", nullptr },
    { "MAKEDATE (bv, 3)", "bv", nullptr }, { "MAKETIME (bi, i, 3)", "bi", "i" }, { "MAKETIME (23, bi, 59)", "bi", nullptr }, { "MAKETIME (1, i, bi)", "i", "bi" },
    { "MAKETIME (bv, 1, 2)", "bv", nullptr }, { "ADDTIME (bt, bt)", "bt", nullptr }, { "ADDTIME (bt, tm)", "bt", "tm" }, { "ADDTIME (bt, bv)", "bt", "bv" },
    { "ADDTIME (bd, bt)", "bd", "bt" }, { "ADDTIME (zd, bt)", "zd", "bt" }, { "ADDTIME (bm, bt)", "bm", "bt" }, { "ADDTIME (zm, bt)", "zm", "bt" },
    { "ADDTIME (bs, bt)", "bs", "bt" }, { "ADDTIME (zs, bt)", "zs", "bt" }, { "ADDTIME (bz, bt)", "bz", "bt" }, { "ADDTIME (bx, bt)", "bx", "bt" },
    { "ADDTIME (bw, bt)", "bw", "bt" }, { "ADDTIME (tl, bt)", "tl", "bt" }, { "ADDTIME (bv, bt)", "bv", "bt" }, { "ADDTIME (bv, bp)", "bv", "bp" },
    { "ADDTIME (bq, bt)", "bq", "bt" }, { "ADDTIME (bj, '01:02:03')", "bj", nullptr }, { "UNIX_TIMESTAMP (bv)", "bv", nullptr },
    { "UNIX_TIMESTAMP (bq)", "bq", nullptr }, { "UNIX_TIMESTAMP (bj)", "bj", nullptr }, { "UNIX_TIMESTAMP (bu)", "bu", nullptr }, { "SEC_TO_TIME (bv)", "bv", nullptr },
    { "NEW_TIME (bm, 'Asia/Seoul', 'America/New_York')", "bm", nullptr }, { "NEW_TIME (zm, 'UTC', bo)", "zm", "bo" }, { "NEW_TIME (bu, 'America/New_York', bo)", "bu", "bo" },
    { "NEW_TIME (dm, bo, 'UTC')", "dm", "bo" }, { "NEW_TIME (bt, 'UTC', bo)", "bt", "bo" }, { "NEW_TIME (bt, bo, '+09:00')", "bt", "bo" },
    { "FROM_TZ (bm, bo)", "bm", "bo" }, { "FROM_TZ (zm, bo)", "zm", "bo" }, { "FROM_TZ (bu, 'America/New_York')", "bu", nullptr },
    { "TZ_OFFSET (bo)", "bo", nullptr }, { "CONV_TZ (bz)", "bz", nullptr }, { "CONV_TZ (bw)", "bw", nullptr }, { "CONV_TZ (bx)", "bx", nullptr },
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

  // TO_CHAR of each type with formats that have each part in each of its cases
  std::vector<std::string> format_texts ()
  {
    std::vector<std::string> all;
    for (const std::string date :
	 { "bd", "zd", "bm", "zm", "bs", "zs", "bz", "bx", "bw", "tl", "bt"
	 })
      {
	all.push_back ("TO_CHAR  (" + date + ")");
	all.push_back ("TO_CHAR  (" + date + ", bf )");
	all.push_back ("TO_CHAR  (" + date + ", NULL)");
	for (const char *format :
	     { "YYYY-MM-DD", "yy.mm.dd", "MONTH Month month MON Mon mon", "DAY Day day DY Dy dy D", "CC Q", "YYYY \"of\" MM CC",
	       "HH24:MI:SS", "HH24:MI:SS.FF", "HH12:MI AM", "hh am Am PM pm Pm", "HH A.M. a.m. A.m. P.M. p.m. P.m.", "H HH",
	       "TZR TZD TZH:TZM", "YYYY-MM-DD HH24:MI:SS.FF TZH:TZM", "TZM", "YYYY-MM-DD HH24:MI:SS"
	     })
	  {
	    all.push_back ("TO_CHAR  (" + date + ", '" + format + "')");
	  }
	for (const char *lang :
	     { "en_US", "ko_KR", "tr_TR"
	     })
	  {
	    all.push_back ("TO_CHAR  (" + date + ", 'Month MON DAY Dy', '" + lang + "')");
	    all.push_back ("TO_CHAR  (" + date + ", 'HH12 am A.M.', '" + lang + "')");
	  }
      }
    // DATE_FORMAT, TIME_FORMAT: every letter, alone and with others
    for (const char *date :
	 { "bd", "zd", "bm", "zm", "bs", "zs", "bz", "bx", "bw", "tl", "bt", "sd", "bq"
	 })
      {
	for (const char *name :
	     { "DATE_FORMAT (", "TIME_FORMAT ("
	     })
	  {
	    const std::string text = std::string (name) + date;
	    all.push_back (text + ", bg )");
	    all.push_back (text + ", NULL)");
	    for (const char *format :
		 { "%Y-%m-%d", "%y%m%c%d%e %D %j", "%a %W %w %b %M", "%U %u %V %v %X %x", "%H %h %I %i %k %l %p", "%r %T %S %s %f",
		   "%TZR %TZD %TZH:%TZM", "%Y %TZM", "%%%Y%% %q", "%T%TZ", "a%"
		 })
	      {
		all.push_back (text + ", '" + format + "')");
	      }
	    all.push_back (text + ", '%a %W %b %M %D %p %r')");
	  }
      }
    for (const char *date :
	 { "bd", "zd", "bu", "bm", "zm", "bs", "zs", "bz", "bx", "bw", "tl"
	 })
      {
	for (const char *name :
	     { "TRUNC (", "ROUND ("
	     })
	  {
	    all.push_back (std::string (name) + date + ")");
	    all.push_back (std::string (name) + date + ", bb )");
	    all.push_back (std::string (name) + date + ", CAST ( bb AS CHAR (7)))");
	    for (const char *unit :
		 { "yyyy", "q", "month", "day", "dd", "hh", "mi", "ss", "cc", "x"
		 })
	      {
		all.push_back (std::string (name) + date + ", '" + unit + "')");
	      }
	  }
      }
    for (const char *number :
	 { "bi", "i", "j"
	 })
      {
	all.push_back (std::string ("FROM_UNIXTIME (") + number + ", bg )");
	all.push_back (std::string ("FROM_UNIXTIME (") + number + ", '%Y-%m-%d %H:%i:%s')");
	all.push_back (std::string ("FROM_UNIXTIME (") + number + ", '%W %M %TZR')");
      }
    return all;
  }

  // TO_DATE and its kind: every string with every format, as a column and as a constant
  std::vector<std::string> parse_texts ()
  {
    std::vector<std::string> all;
    const column *formats = nullptr, *others = nullptr;
    for (const column &c : columns)
      {
	formats = std::strcmp (c.name, "bk") == 0 ? &c : formats;
	others = std::strcmp (c.name, "bn") == 0 ? &c : others;
      }
    for (const char *name :
	 { "TO_DATE", "TO_TIME", "TO_TIMESTAMP", "TO_DATETIME", "TO_TIMESTAMP_TZ", "TO_DATETIME_TZ"
	 })
      {
	const std::string text = std::string (name) + " (bq";
	all.push_back (text + ")");
	all.push_back (text + ", bk )");
	all.push_back (text + ", NULL)");
	for (const char *format : formats->texts)
	  {
	    all.push_back (text + ", '" + format + "')");
	  }
	for (const char *lang :
	     { "ko_KR", "tr_TR"
	     })
	  {
	    all.push_back (text + ", 'YYYY MONTH DD', '" + lang + "')");
	    all.push_back (text + ", 'YYYY-MM-DD HH:MI:SS AM', '" + lang + "')");
	  }
      }
    // the type of the result is that of a constant format; a format that has none is refused before a row
    for (const char *format : others->texts)
      {
	all.push_back (std::string ("STR_TO_DATE (bj, '") + format + "')");
      }
    all.push_back ("STR_TO_DATE (bj, NULL)");
    return all;
  }

  // casts between dates and times, from strings and to strings, each type to each other. The compiler refuses a date as a time and a time as a date
  std::vector<std::string> cast_texts ()
  {
    std::vector<std::string> all;
    for (const char *from :
	 { "bd", "zd", "bu", "bm", "zm", "bs", "zs", "bt", "bz", "bx", "bw", "tl", "bv", "bq", "bj", "sd",
	   "CAST (bv AS CHAR (40))"
	 })
      {
	for (const char *to :
	     { "DATE", "TIME", "DATETIME", "TIMESTAMP", "DATETIMETZ", "DATETIMELTZ", "TIMESTAMPTZ", "TIMESTAMPLTZ"
	     })
	  {
	    if (std::strcmp (from, "bt") == 0 ? std::strcmp (to, "TIME") == 0 : from[1] != 'd' || std::strcmp (to, "TIME") != 0
		|| from[0] == 's')
	      {
		all.push_back (std::string ("CAST (") + from + " AS " + to + ")");
	      }
	  }
	if (from[0] == 'b' || from[0] == 'z' || from[0] == 't')
	  {
	    all.push_back (std::string ("CAST (") + from + " AS VARCHAR)");
	    all.push_back (std::string ("CAST (") + from + " AS VARCHAR (10))");
	    all.push_back (std::string ("CAST (") + from + " AS VARCHAR (22))");
	    all.push_back (std::string ("CAST (") + from + " AS CHAR (30))");
	  }
      }
    // the zone of a value, which the text of another type does not show
    all.push_back ("CAST (CAST (zd AS TIMESTAMPTZ) AS VARCHAR)");
    all.push_back ("CAST (CAST (zm AS TIMESTAMPTZ) AS VARCHAR)");
    all.push_back ("CAST (CAST (zm AS DATETIMETZ) AS VARCHAR)");
    all.push_back ("CAST (CAST (zs AS TIMESTAMPTZ) AS VARCHAR)");
    // those that a function puts before its operand
    for (const char *text :
	 { "HOUR (bm)", "HOUR (bw)", "DATE (bm)", "DATE (bz)", "DATEDIFF (bd, zm)", "DATEDIFF (bs, zd)", "LAST_DAY (bm)",
	   "WEEK (bm, 1)",
	   "ADD_MONTHS (bm, 1)", "TO_CHAR (bv, 'YYYY')", "bd || bm", "CASE WHEN bd = bm THEN 1 ELSE 2 END",
	   "CASE WHEN bs > bw THEN 1 ELSE 2 END"
	 })
      {
	all.push_back (text);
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
	    for (const char *end :
		 { ",", ")", " AS "
		 })
	      {
		one.a = text.find (std::string ("(") + c.name + end) != std::string::npos ? c.name : one.a;
	      }
	    one.b = text.find (std::string (" ") + c.name + " ") != std::string::npos
		    || (text.find (std::string (", ") + c.name + ")") != std::string::npos) ? c.name : one.b;
	  }
	if (one.a == nullptr)
	  {
	    one.a = text.compare (0, 2, "bd") == 0 || text.find ("bd =") != std::string::npos ? "bd" : "bs";
	    one.b = one.a[1] == 'd' ? "bm" : "bw";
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

TEST_F (Functions, RareDatesAtTheBorders)
{
  for (const bool is_null :
       {
	       false, true
       })
    {
      const with_parameter null (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, is_null);
      for (const border &one : rare)
	{
	  all_pairs (one);
	}
    }
  EXPECT_EQ (run_sql ("SET TIME ZONE 'America/New_York'").error, NO_ERROR) << er_msg ();
  for (const border &one : rare)
    {
      all_pairs (one);
    }
  EXPECT_EQ (run_sql ("SET TIME ZONE 'Asia/Seoul'").error, NO_ERROR) << er_msg ();
}

// the rule of a zone is kept from row to row: every rule of a zone that has a summer time, in the order of time and in none
TEST_F (Functions, TheRuleOfAZoneOverABatch)
{
  const size_t ts = column_at ("ts"), dm = column_at ("dm"), dt = column_at ("dt");
  for (const char *zone :
       { "America/New_York", "Asia/Seoul", "Africa/Casablanca", "Australia/Lord_Howe", "Pacific/Apia", "Europe/London",
	 "+05:30", "UTC"
       })
    {
      ASSERT_EQ (run_sql ((std::string ("SET TIME ZONE '") + zone + "'").c_str ()).error, NO_ERROR) << er_msg ();
      for (const char *expression :
	   {
		   "CAST (ts AS DATETIME)", "CAST (ts AS DATE), CAST (ts AS TIME)", "CAST (ts AS TIMESTAMPTZ)", "CAST (ts AS DATETIMETZ)",
		   "CAST (ts AS VARCHAR (40))",
		   "CAST (CAST (ts AS TIMESTAMPLTZ) AS VARCHAR (60))", "CAST (CAST (ts AS DATETIMELTZ) AS DATETIME)",
		   "HOUR (ts), DAY (ts)", "ADDTIME (ts, tm)",
		   "CAST (dm AS TIMESTAMP)", "CAST (dm AS TIMESTAMPTZ)", "CAST (dm AS TIMESTAMPLTZ)", "CAST (dm AS DATETIMETZ)",
		   "CAST (dm AS DATETIMELTZ)",
		   "UNIX_TIMESTAMP (dm)", "UNIX_TIMESTAMP (dt)", "CAST (dt AS TIMESTAMP)", "CAST (dt AS DATETIMETZ)"
	   })
	{
	  SCOPED_TRACE (std::string (zone) + " " + expression);
	  row_path path ("rf_t", std::string ("SELECT ") + expression + " FROM rf_t");
	  ASSERT_TRUE (path.ok ());
	  expr_rows program (path, "rf_t", 1024);
	  ASSERT_TRUE (program.native () && program.ok ());
	  // 40 days, 3 years, all: in steps, and random
	  for (const int64_t range :
	       {
		       (int64_t) 40 * 86400, (int64_t) 3 * 366 * 86400, (int64_t) DB_INT32_MAX - 1
	       })
	    {
	      for (const bool is_random :
		   {
			   false, true
		   })
		{
		  const int64_t first = 1 + (int64_t) pick (1000) * (DB_INT32_MAX - 1 - range) / 1000;
		  std::vector<value_row> rows = random_rows (2048);
		  for (size_t r = 0; r < rows.size (); r++)
		    {
		      const DB_UTIME at = (DB_UTIME) (first + (is_random ? (int64_t) pick (1 << 30) * range >> 30 :
						      (int64_t) r * range / 2048));
		      DB_DATETIME local = { DB_DATE_MIN + 719165 + at / 86400, at % 86400 * 1000 + (unsigned) pick (1000) };
		      const DB_DATE day = local.date;
		      if (!DB_IS_NULL (&rows[r][ts]))
			{
			  db_make_timestamp (&rows[r][ts], at);
			}
		      db_make_datetime (&rows[r][dm], &local);
		      db_value_put_encoded_date (&rows[r][dt], &day);
		    }
		  // the row path stops at the first error; a program does too, so each row that a gap has is asked for alone
		  const row_outcome want = path.run (rows);
		  compare (program.run (rows), want, std::string (is_random ? "random " : "steps ") + std::to_string (range));
		  if (want.error != NO_ERROR)
		    {
		      rows.erase (rows.begin (), rows.begin () + want.error_row + 1);
		      compare (program.run (rows), path.run (rows), "behind the error");
		    }
		}
	    }
	}
    }
  EXPECT_EQ (run_sql ("SET TIME ZONE 'Asia/Seoul'").error, NO_ERROR) << er_msg ();
}

// what has one value in an execution is computed one time in it
TEST_F (Functions, TimesOfTheExecution)
{
  for (const char *expression :
       {
	       "SYS_DATE", "SYS_TIME", "SYS_DATETIME", "SYS_TIMESTAMP", "CURRENT_DATE", "CURRENT_TIME", "CURRENT_DATETIME",
	       "CURRENT_TIMESTAMP", "UTC_DATE ()",
	       "UTC_TIME ()", "DBTIMEZONE ()", "SESSIONTIMEZONE ()", "UNIX_TIMESTAMP ()", "TZ_OFFSET ('Asia/Seoul')"
       })
    {
      SCOPED_TRACE (expression);
      row_path path ("rf_t", std::string ("SELECT ") + expression + ", i FROM rf_t");
      ASSERT_TRUE (path.ok ());
      expr_rows program (path, "rf_t", 1024);
      ASSERT_TRUE (program.native () && program.ok ());
      uint64_t made[2];
      for (int batches = 1; batches <= 2; batches++)
	{
	  const std::vector<value_row> rows = random_rows (1024 * batches);
	  exec_test_reset_counts ();
	  const row_outcome got = program.run (rows);
	  made[batches - 1] = exec_test_get_count (EXEC_TEST_COUNTER_STEP_DBVAL);
	  ASSERT_EQ (got.values.size (), rows.size ());
	  for (const auto &row : got.values)
	    {
	      ASSERT_EQ (row[0], got.values[0][0]);
	    }
	}
      EXPECT_EQ (made[0], made[1]);
      EXPECT_LE (made[0], 2u);
    }
}

TEST_F (Functions, FormatsAtTheBorders)
{
  const std::vector<std::string> texts = format_texts ();
  for (const char *lang :
       { "en_US", "ko_KR", "tr_TR"
       })
    {
      const with_parameter parameter (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, std::strcmp (lang, "ko_KR") == 0);
      EXPECT_EQ (run_sql ((std::string ("SET SYSTEM PARAMETERS 'intl_date_lang=") + lang + "'").c_str ()).error, NO_ERROR);
      for (const border &one : interval_borders (texts))
	{
	  if (std::strcmp (lang, "tr_TR") != 0 || std::strstr (one.expression, "%a") != nullptr
	      || std::strstr (one.expression, "%W") != nullptr)
	    {
	      all_pairs (one);
	    }
	}
    }
  EXPECT_EQ (run_sql ("SET SYSTEM PARAMETERS 'intl_date_lang=en_US'").error, NO_ERROR);
}

TEST_F (Functions, CastsOfDates)
{
  const std::vector<std::string> texts = cast_texts ();
  for (const bool is_null :
       {
	       false, true
       })
    {
      const with_parameter null (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, is_null);
      for (const border &one : interval_borders (texts))
	{
	  all_pairs (one);
	}
    }
}

TEST_F (Functions, CastsOfDatesInAZoneWithSummerTime)
{
  const std::vector<std::string> texts = cast_texts ();
  for (const char *zone :
       { "America/New_York", "-03:30", "UTC"
       })
    {
      ASSERT_EQ (run_sql ((std::string ("SET TIME ZONE '") + zone + "'").c_str ()).error, NO_ERROR) << er_msg ();
      for (const border &one : interval_borders (texts))
	{
	  all_pairs (one);
	}
    }
  EXPECT_EQ (run_sql ("SET TIME ZONE 'Asia/Seoul'").error, NO_ERROR) << er_msg ();
}

TEST_F (Functions, FormatsThatAreRead)
{
  const std::vector<std::string> texts = parse_texts ();
  for (const char *lang :
       { "en_US", "ko_KR"
       })
    {
      const with_parameter parameter (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, std::strcmp (lang, "ko_KR") == 0);
      EXPECT_EQ (run_sql ((std::string ("SET SYSTEM PARAMETERS 'intl_date_lang=") + lang + "'").c_str ()).error, NO_ERROR);
      for (const border &one : interval_borders (texts))
	{
	  all_pairs (one);
	}
    }
  EXPECT_EQ (run_sql ("SET SYSTEM PARAMETERS 'intl_date_lang=en_US'").error, NO_ERROR);
}

// the rows of a batch have their own formats, and strings below and above the size of the first
TEST_F (Functions, FormatsOfEachRow)
{
  const std::string words =
	  "the words of this text are more than the bytes that the string of the first row has, two times and more: ";
  const std::string longer = words + words;
  const std::string date = "CASE WHEN j > 4 THEN '2024-02-29' WHEN j > 1 THEN '02/28/2023' ELSE '" + longer +
			   "2022-01-31' END";
  same (("TO_DATE (" + date + ", CASE WHEN j > 4 THEN 'YYYY-MM-DD' WHEN j > 1 THEN 'MM/DD/YYYY' ELSE '\"" + longer
	 + "\"YYYY-MM-DD' END)").c_str ());
  same (("TO_DATETIME (" + date + ", CASE WHEN j > 4 THEN 'YYYY-MM-DD' WHEN j > 1 THEN 'MM/DD/YYYY' ELSE '\"" + longer
	 + "\"YYYY-MM-DD' END)").c_str ());
  same (("STR_TO_DATE (CASE WHEN j > 4 THEN '2024 02' ELSE '2024" + std::string (200,
	 ' ') + "2' END, '%Y %m')").c_str ());
}

// more rows than those for which a name is made each time, and a row for each name
TEST_F (Functions, FormatsKeepTheirNames)
{
  for (const char *expression :
       {
	       "TO_CHAR (bd + bh, 'MONTH Mon DAY dy')", "TO_CHAR (dt + i, 'Month DAY', 'ko_KR')", "TO_CHAR (tm + i, 'HH AM a.m.')",
	       "TO_CHAR (dm, bf)",
	       "TO_CHAR (dt + i, 'Day Day MONTH')", "TO_CHAR (dm, 'DAY HH12 PM Mon TZR')",
	       "DATE_FORMAT (dm, bg)", "DATE_FORMAT (dt + i, '%W %M %D')", "TIME_FORMAT (tm + i, bg)",
	       "DATE_FORMAT (tz, '%Y %TZR %TZD')"
       })
    {
      same (expression);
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
  const std::vector<std::string> parsed = parse_texts ();
  for (const border &one : interval_borders (parsed))
    {
      if (std::strstr (one.expression, "_TZ") != nullptr || std::strstr (one.expression, "TO_TIMESTAMP") != nullptr)
	{
	  all_pairs (one);
	}
    }
  const std::vector<std::string> formats = format_texts ();
  for (const border &one : interval_borders (formats))
    {
      const std::string column = one.a;
      if (column == "bs" || column == "bz" || column == "bw" || column == "bx" || column == "bt")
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
    "CAST (CAST (h AS INT) AS SMALLINT)", "CAST (CAST (h AS BIGINT) AS SMALLINT)", "CAST (CAST (h AS FLOAT) AS SMALLINT)",
    "CAST (CAST (h AS DOUBLE) AS SMALLINT)", "CAST (CAST (i AS BIGINT) AS INT)", "CAST (CAST (h AS FLOAT) AS INT)",
    "CAST (CAST (i AS DOUBLE) AS INT)", "CAST (CAST (h AS FLOAT) AS BIGINT)", "CAST (CAST (i AS DOUBLE) AS BIGINT)",
    "CAST (CAST (f AS DOUBLE) AS FLOAT)",
    "CAST (h - 0.5 AS SMALLINT)", "CAST (n AS INT)", "CAST (n AS BIGINT)", "CAST (n AS FLOAT)", "CAST (w AS DOUBLE)", "n * d",
    "CAST (h AS VARCHAR (10))", "CAST (i AS VARCHAR (20))", "CAST (l AS VARCHAR (20))", "SUBSTR (i, 1, 2)", "UPPER (l)",
    "TO_CHAR (dt)", "TO_CHAR (dm)", "TO_CHAR (tm)", "TO_CHAR (dt, 'YYYY-MM-DD')", "TO_CHAR (dm, 'YYYY-MM-DD HH24:MI:SS.FF')", "TO_CHAR (tm, 'HH24:MI')",
    "TO_CHAR (ts, 'YYYY-MM-DD HH24:MI:SS')", "TO_CHAR (tz, 'YYYY TZR')", "TO_CHAR (tl, 'Month')", "TO_CHAR (sz, 'DAY')", "TO_CHAR (bw, 'HH AM')",
    "DATE_FORMAT (dt, '%Y-%m-%d')", "DATE_FORMAT (dm, '%Y-%m-%d %H:%i:%s')", "DATE_FORMAT (ts, '%M %W')", "DATE_FORMAT (tz, '%TZR')", "DATE_FORMAT (tl, '%x %v')",
    "DATE_FORMAT (sz, '%Y')", "DATE_FORMAT (bw, '%Y')", "TIME_FORMAT (tm, '%H:%i')", "TIME_FORMAT (dm, '%r')", "TIME_FORMAT (ts, '%T')", "FROM_UNIXTIME (j, '%Y')",
    "TRUNC (dt, 'month')", "TRUNC (dm, 'yyyy')", "ROUND (dt, 'mm')", "ROUND (dm)", "TRUNC (ts, 'q')", "ROUND (tz, 'day')", "ROUND (tl, 'dd')", "TRUNC (sz, 'dy')", "TRUNC (bw)",
    "TO_DATE (sd)", "TO_DATE (sd, 'MM/DD/YYYY')", "STR_TO_DATE (sd, '%m/%d/%Y')", "STR_TO_DATE (sd, '%H:%i')", "STR_TO_DATE (sd, '%m/%d/%Y %T')", "STR_TO_DATE (sd, '%m/%d/%Y %TZR')", "TO_TIME (sd, 'HH24:MI:SS')", "TO_TIMESTAMP (sd, 'YYYY-MM-DD HH24:MI:SS')", "TO_DATETIME (sd)",
    "TO_DATETIME_TZ (sd, 'MM/DD/YYYY')", "TO_TIMESTAMP_TZ (sd)",
    "CAST (dt AS VARCHAR (10))", "UPPER (dt)", "CAST (CAST (dm AS VARCHAR (40)) AS TIMESTAMPTZ)", "MAKEDATE (2024, i)", "MAKETIME (i, i, 3)", "ADDTIME (tm, tm)", "ADDTIME (dt, tm)", "ADDTIME (dm, tm)", "ADDTIME (ts, tm)", "ADDTIME (tl, tm)",
    "ADDTIME (tz, tm)", "ADDTIME (sz, tm)", "ADDTIME (bw, tm)", "ADDTIME (sd, tm)", "ADDTIME (sd, '10:20:30')", "ADDTIME (tm, sd)", "NEW_TIME (dm, 'UTC', bo)",
    "NEW_TIME (tm, 'UTC', 'Asia/Seoul')", "FROM_TZ (dm, 'Asia/Seoul')", "UNIX_TIMESTAMP (sd)", "HOUR (dm)", "DATE (dm)", "DATEDIFF (dt, dm)", "LAST_DAY (dm)", "WEEK (dm, 1)", "DATE_FORMAT (sd, '%Y-%m-%d')", "TIME_FORMAT (sd, '%H:%i')",
    "CAST (dt AS DATETIME)", "CAST (CAST (ts AS DATE) AS TIMESTAMP)", "CAST (dt AS DATETIMETZ)", "CAST (dt AS DATETIMELTZ)",
    "CAST (CAST (ts AS DATE) AS TIMESTAMPTZ)", "CAST (CAST (ts AS DATE) AS TIMESTAMPLTZ)", "CAST (dt AS VARCHAR (60))",
    "CAST (CAST (dt AS VARCHAR (60)) AS DATE)", "CAST (tm AS VARCHAR (60))", "CAST (CAST (tm AS VARCHAR (60)) AS TIME)", "CAST (dm AS DATE)",
    "CAST (dm AS TIME)", "CAST (CAST (ts AS DATETIME) AS TIMESTAMP)", "CAST (dm AS DATETIMETZ)", "CAST (dm AS DATETIMELTZ)",
    "CAST (CAST (ts AS DATETIME) AS TIMESTAMPTZ)", "CAST (CAST (ts AS DATETIME) AS TIMESTAMPLTZ)", "CAST (dm AS VARCHAR (60))",
    "CAST (CAST (dm AS VARCHAR (60)) AS DATETIME)", "CAST (ts AS DATE)", "CAST (ts AS TIME)", "CAST (ts AS DATETIME)", "CAST (ts AS DATETIMETZ)",
    "CAST (ts AS DATETIMELTZ)", "CAST (ts AS TIMESTAMPTZ)", "CAST (ts AS TIMESTAMPLTZ)", "CAST (ts AS VARCHAR (60))",
    "CAST (CAST (ts AS VARCHAR (60)) AS TIMESTAMP)", "CAST (tz AS DATE)", "CAST (tz AS TIME)", "CAST (tz AS DATETIME)", "CAST (tz AS TIMESTAMP)",
    "CAST (tz AS DATETIMELTZ)", "CAST (tz AS TIMESTAMPTZ)", "CAST (tz AS TIMESTAMPLTZ)", "CAST (tz AS VARCHAR (60))",
    "CAST (CAST (tz AS VARCHAR (60)) AS DATETIMETZ)", "CAST (CAST (dm AS DATETIMELTZ) AS DATE)", "CAST (CAST (dm AS DATETIMELTZ) AS TIME)",
    "CAST (CAST (dm AS DATETIMELTZ) AS DATETIME)", "CAST (CAST (ts AS DATETIMELTZ) AS TIMESTAMP)", "CAST (CAST (dm AS DATETIMELTZ) AS DATETIMETZ)",
    "CAST (CAST (ts AS DATETIMELTZ) AS TIMESTAMPTZ)", "CAST (CAST (ts AS DATETIMELTZ) AS TIMESTAMPLTZ)",
    "CAST (CAST (dm AS DATETIMELTZ) AS VARCHAR (60))", "CAST (CAST (CAST (dm AS DATETIMELTZ) AS VARCHAR (60)) AS DATETIMELTZ)", "CAST (sz AS DATE)",
    "CAST (sz AS TIME)", "CAST (sz AS DATETIME)", "CAST (sz AS TIMESTAMP)", "CAST (sz AS DATETIMETZ)", "CAST (sz AS DATETIMELTZ)",
    "CAST (sz AS TIMESTAMPLTZ)", "CAST (sz AS VARCHAR (60))", "CAST (CAST (sz AS VARCHAR (60)) AS TIMESTAMPTZ)", "CAST (tl AS DATE)", "CAST (tl AS TIME)",
    "CAST (tl AS DATETIME)", "CAST (tl AS TIMESTAMP)", "CAST (tl AS DATETIMETZ)", "CAST (tl AS DATETIMELTZ)", "CAST (tl AS TIMESTAMPTZ)",
    "CAST (tl AS VARCHAR (60))", "CAST (CAST (tl AS VARCHAR (60)) AS TIMESTAMPLTZ)",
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
  // a CHAR as a date adds nothing to what its own cast makes
  uint64_t made[2];
  const std::vector<value_row> rows = random_rows (1024);
  for (int i = 0; i < 2; i++)
    {
      row_path path ("rf_t", i == 0 ? "SELECT CAST (CAST (dt AS VARCHAR (20)) AS CHAR (20)) FROM rf_t"
		     : "SELECT CAST (CAST (CAST (dt AS VARCHAR (20)) AS CHAR (20)) AS DATE) FROM rf_t");
      expr_rows program (path, "rf_t", 1024);
      ASSERT_TRUE (program.native () && program.ok ());
      exec_test_reset_counts ();
      (void) program.run (rows);
      made[i] = exec_test_get_count (EXEC_TEST_COUNTER_STEP_DBVAL);
    }
  EXPECT_EQ (made[0], made[1]);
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
