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
 * test_exec_rowset_expr.cpp - the engine of batch expressions gives what the row path gives (CBRD-28933)
 *
 * The same trees go through row_path (eval_pred (), fetch_peek_dbval ()) and through a program (rowset_expr.h), for the
 * same random rows: NULLs, the limits of the types, NaN and infinity, divisors of zero. The rows that reach the parent,
 * the values, the error, its text and its place have to be the same, for batches of 1 to 1,024 rows, all of them active or
 * some.
 *
 * ExprTypes: each comparison and operator for each pair of types. ExprTrees: random conditions and expressions.
 * EXEC_EXPR_SEED sets another seed.
 */

#include "gtest/gtest.h"

#include "exec_expr_rows.hpp"
#include "exec_row_path.hpp"
#include "exec_server_env.hpp"

#include <cfloat>
#include <climits>
#include <cmath>
#include <cstdlib>
#include <deque>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "dbtype.h"
#include "error_code.h"
#include "tz_support.h"

using namespace exec_test;

namespace
{
  const uint32_t row_cnts[] = { 1, 2, 63, 64, 65, 1024 };

  std::mt19937 &rng ()
  {
    static std::mt19937 engine (std::getenv ("EXEC_EXPR_SEED") != nullptr
				? (unsigned) std::atoi (std::getenv ("EXEC_EXPR_SEED")) : 28933);
    return engine;
  }
  int pick (int n)
  {
    return (int) (rng () () % (unsigned) n);
  }

  // the columns of rx_t: two of each type
  struct column_def
  {
    const char *name;
    const char *type;
    void (*make) (DB_VALUE *);
  };

  template <typename T>
  T number (T lowest, T highest)
  {
    const int kind = pick (40);
    return kind == 0 ? lowest : kind == 1 ? highest : (T) (pick (9) - 3);
  }
  template <typename T>
  T floating (T highest)
  {
    static const T some[] = { (T) 0.5, (T) 1.5, (T) -2.25, (T) 1e-17, (T) -0.0, (T) 3, (T) 100 };
    const int kind = pick (60);
    return kind == 0 ? highest : kind == 1 ? -highest : kind == 2 ? (T) NAN : kind == 3 ? (T) INFINITY
	   : kind == 4 ? (T) DBL_EPSILON : kind < 30 ? some[pick (7)] : (T) (pick (9) - 3);
  }

  const char *some_string ()
  {
    static const char *const strings[] = { "", " ", "a", "a ", "A", "ab", "b", "1", "2.5", "-3", "abc", "\xed\x95\x9c" };
    return strings[pick (12)];
  }
  DB_DATETIME some_datetime ()
  {
    return DB_DATETIME { (unsigned) (2459000 + pick (3)), (unsigned) (pick (3) * 1000) };
  }
  unsigned some_time ()
  {
    return pick (30) == 0 ? 0x7fffffff : 1600000000U + (unsigned) pick (3) * 86400U;
  }

  const column_def columns[] =
  {
    {
      "sh", "SHORT", [] (DB_VALUE *v)
      {
	db_make_short (v, number<short> (SHRT_MIN, SHRT_MAX));
      }
    },
    {
      "i", "INT", [] (DB_VALUE *v)
      {
	db_make_int (v, number<int> (INT_MIN, INT_MAX));
      }
    },
    {
      "l", "BIGINT", [] (DB_VALUE *v)
      {
	db_make_bigint (v, number<DB_BIGINT> (LLONG_MIN, LLONG_MAX));
      }
    },
    {
      "f", "FLOAT", [] (DB_VALUE *v)
      {
	db_make_float (v, floating<float> (FLT_MAX));
      }
    },
    {
      "d", "DOUBLE", [] (DB_VALUE *v)
      {
	db_make_double (v, floating<double> (DBL_MAX));
      }
    },
    {
      "n", "NUMERIC (10, 2)", [] (DB_VALUE *v)
      {
	DB_VALUE i;
	db_make_double (&i, (pick (9) - 3) + pick (3) * 0.25);
	db_value_domain_init (v, DB_TYPE_NUMERIC, 10, 2);
	EXPECT_EQ (db_value_coerce (&i, v, tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, 10, 2, nullptr, 0)), NO_ERROR);
      }
    },
    {
      "c", "CHAR (4)", [] (DB_VALUE *v)
      {
	// the bytes are not of the thread's heap, which a statement clears at its end
	static std::deque<std::string> padded;
	const char *s = some_string ();
	padded.push_back (s);
	padded.back ().append (4 - (s[0] == '\xed' ? 1 : std::strlen (s)), ' ');
	db_make_char (v, 4, padded.back ().data (), (int) padded.back ().size (), LANG_SYS_CODESET, LANG_SYS_COLLATION);
      }
    },
    {
      "v", "VARCHAR (20)", [] (DB_VALUE *v)
      {
	const char *s = some_string ();
	db_make_varchar (v, 20, s, (int) std::strlen (s), LANG_SYS_CODESET, LANG_SYS_COLLATION);
      }
    },
    {
      "da", "DATE", [] (DB_VALUE *v)
      {
	DB_DATE date = 2459000 + pick (3);
	db_value_put_encoded_date (v, &date);
      }
    },
    {
      "ti", "TIME", [] (DB_VALUE *v)
      {
	DB_TIME time = pick (3) * 40000;
	db_value_put_encoded_time (v, &time);
      }
    },
    {
      "ts", "TIMESTAMP", [] (DB_VALUE *v)
      {
	db_make_timestamp (v, some_time ());
      }
    },
    {
      "tl", "TIMESTAMPLTZ", [] (DB_VALUE *v)
      {
	db_make_timestampltz (v, some_time ());
      }
    },
    {
      "tz", "TIMESTAMPTZ", [] (DB_VALUE *v)
      {
	const DB_TIMESTAMPTZ value = { some_time (), *tz_get_utc_tz_id () };
	db_make_timestamptz (v, &value);
      }
    },
    {
      "dt", "DATETIME", [] (DB_VALUE *v)
      {
	const DB_DATETIME value = some_datetime ();
	db_make_datetime (v, &value);
      }
    },
    {
      "dl", "DATETIMELTZ", [] (DB_VALUE *v)
      {
	const DB_DATETIME value = some_datetime ();
	db_make_datetimeltz (v, &value);
      }
    },
    {
      "dz", "DATETIMETZ", [] (DB_VALUE *v)
      {
	const DB_DATETIMETZ value = { some_datetime (), *tz_get_utc_tz_id () };
	db_make_datetimetz (v, &value);
      }
    },
  };
  constexpr int NUMBERS = 5;	// the first types have kernels for arithmetic

  std::string col (const std::string &type, int i)
  {
    return type + std::to_string (i + 1);
  }

  class ExprEnv : public ExecSaEnv
  {
    public:
      void SetUp () override
      {
	ExecSaEnv::SetUp ();
	std::string sql = "CREATE TABLE rx_t (";
	for (const column_def &def : columns)
	  {
	    sql += std::string (&def == columns ? "" : ", ") + def.name + "1 " + def.type + ", " + def.name + "2 " + def.type;
	  }
	ASSERT_EQ (run_sql ((sql + ")").c_str ()).error, NO_ERROR) << er_msg ();
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }
  };

  std::vector<value_row> random_rows (size_t cnt)
  {
    std::vector<value_row> rows (cnt);
    for (value_row &row : rows)
      {
	for (const column_def &def : columns)
	  {
	    for (int i = 0; i < 2; i++)
	      {
		DB_VALUE value;
		db_make_null (&value);
		if (pick (8) != 0)
		  {
		    def.make (&value);
		  }
		row.push_back (value);
	      }
	  }
      }
    return rows;
  }

  class ExprRandom : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	s_rows = std::make_unique<std::vector<value_row>> (random_rows (4096));
	s_native = s_not_native = s_errors = s_errors_after_rows = 0;
	s_values = 0;
      }
      static void TearDownTestSuite ()
      {
	s_rows.reset ();	// no value owns memory
      }

      // some rows of the pool
      static std::vector<value_row> take (size_t cnt)
      {
	const size_t from = (size_t) pick ((int) (s_rows->size () - cnt + 1));
	return std::vector<value_row> (s_rows->begin () + from, s_rows->begin () + from + cnt);
      }

      void same (const std::string &list, const std::string &where = "", bool has_to_be_native = true)
      {
	const std::string sql = "SELECT " + list + " FROM rx_t" + (where.empty () ? "" : " WHERE " + where);
	SCOPED_TRACE (sql);
	row_path path ("rx_t", sql);
	if (path.folded ())
	  {
	    return;
	  }
	ASSERT_TRUE (path.ok ());
	expr_rows program (path, "rx_t", 1024);
	if (!program.native ())
	  {
	    s_not_native++;
	    EXPECT_FALSE (has_to_be_native) << "not native";
	    return;
	  }
	ASSERT_TRUE (program.ok ());
	expr_rows one (path, "rx_t", 1);
	s_native++;
	for (uint32_t cnt : row_cnts)
	  {
	    for (int some = 0; some < 2; some++)
	      {
		const std::vector<value_row> rows = take (cnt);
		std::vector<bool> active (cnt, true);
		std::vector<value_row> asked;
		std::vector<size_t> places;
		for (uint32_t r = 0; r < cnt; r++)
		  {
		    active[r] = some == 0 || pick (3) == 0;
		    if (active[r])
		      {
			asked.push_back (rows[r]);
			places.push_back (r);
		      }
		  }
		row_outcome want = path.run (asked);
		for (size_t &row : want.rows)
		  {
		    row = places[row];
		  }
		compare (program.run (rows, &active), want, cnt, some);
		if (cnt == 65)
		  {
		    compare (one.run (rows, &active), want, 1, some);
		  }
		if (want.error != NO_ERROR)
		  {
		    s_errors++;
		    s_errors_after_rows += !want.rows.empty ();
		  }
		s_values += (long) want.rows.size ();
		if (HasFailure ())
		  {
		    return;
		  }
	      }
	  }
      }

      static void compare (const row_outcome &got, const row_outcome &want, uint32_t cnt, int some)
      {
	EXPECT_EQ (got.error, want.error) << cnt << (some ? " rows, some active" : " rows") << ": " << got.message << " / "
					  << want.message << " at row " << want.error_row;
	EXPECT_EQ (got.message, want.message);
	ASSERT_EQ (got.rows, want.rows) << cnt << (some ? " rows, some active" : " rows");
	for (size_t r = 0; r < want.rows.size (); r++)
	  {
	    ASSERT_EQ (got.values[r], want.values[r]) << "row " << want.rows[r] << " of " << cnt;
	  }
      }

      static void TearDownStats (const char *what)
      {
	std::printf ("%s: %d statements native, %d not; %ld rows equal, %d errors equal, %d of them after rows\n", what,
		     s_native,
		     s_not_native, s_values, s_errors, s_errors_after_rows);
      }

      static inline std::unique_ptr<std::vector<value_row>> s_rows;
      static inline int s_native = 0, s_not_native = 0, s_errors = 0, s_errors_after_rows = 0;
      static inline long s_values = 0;
  };

  const char *const operators[] = { "=", "<>", "<", "<=", ">", ">=", "<=>" };

  using ExprTypes = ExprRandom;

  // a random tree as SQL
  std::string number_text (int depth, bool constant = true);	// constant: it can be a literal, which the compiler folds
  std::string condition_text (int depth)
  {
    const int kind = depth <= 0 ? pick (4) : pick (9);
    switch (kind)
      {
      case 0:
      case 1:
	return "(" + number_text (depth - 1, false) + " " + operators[pick (7)] + " " + number_text (depth - 1) + ")";
      case 2:
	return "(" + col (columns[pick (16)].name, pick (2)) + (pick (2) ? " IS NULL)" : " IS NOT NULL)");
      case 3:
      {
	const std::string type = columns[NUMBERS + pick (11)].name;
	return "(" + col (type, 0) + " " + operators[pick (7)] + " " + col (type, 1) + ")";
      }
      case 4:
	return "(NOT " + condition_text (depth - 1) + ")";
      case 5:
      case 6:
	return "(" + condition_text (depth - 1) + " AND " + condition_text (depth - 1) + ")";
      default:
	return "(" + condition_text (depth - 1) + " OR " + condition_text (depth - 1) + ")";
      }
  }
  std::string number_text (int depth, bool constant)
  {
    static const char *const literals[] = { "0", "1", "2", "-1", "1.5e0", "3000000000" };
    const int kind = depth <= 0 ? pick (3) : pick (9);
    if (kind < 2 || (kind == 2 && !constant))
      {
	return col (columns[pick (NUMBERS)].name, pick (2));
      }
    if (kind == 2)
      {
	return literals[pick (6)];
      }
    if (kind == 8)
      {
	// both branches of one type
	const std::string type = columns[pick (NUMBERS)].name;
	return "(CASE WHEN " + condition_text (depth - 1) + " THEN " + col (type, 0) + " ELSE " + col (type, 1) + " END)";
      }
    return "(" + number_text (depth - 1, false) + " " + "+-*/"[pick (4)] + " " + number_text (depth - 1) + ")";
  }

  using ExprTrees = ExprRandom;
}

TEST_F (ExprTypes, ComparisonsOfTwoNumbers)
{
  for (int a = 0; a < NUMBERS + 1; a++)
    {
      for (int b = 0; b < NUMBERS + 1; b++)
	{
	  std::string list;
	  for (const char *op : operators)
	    {
	      list += (list.empty () ? "(" : ", (") + col (columns[a].name, 0) + " " + op + " " + col (columns[b].name, 1) + ")";
	    }
	  same (list);
	}
    }
  TearDownStats ("comparisons of numbers");
}

TEST_F (ExprTypes, ComparisonsOfOneType)
{
  for (size_t t = NUMBERS + 1; t < sizeof (columns) / sizeof (columns[0]); t++)
    {
      std::string list;
      for (const char *op : operators)
	{
	  list += (list.empty () ? "(" : ", (") + col (columns[t].name, 0) + " " + op + " " + col (columns[t].name, 1) + ")";
	}
      same (list);
      for (const char *op : operators)
	{
	  same (col (columns[t].name, 0), col (columns[t].name, 0) + " " + op + " " + col (columns[t].name, 1));
	}
    }
  TearDownStats ("comparisons of one type");
}

TEST_F (ExprTypes, ComparisonsOfTwoTypes)
{
  const char *const pairs[][2] =
  {
    { "c", "v" }, { "v", "c" }, { "v", "i" }, { "d", "v" }, { "da", "dt" }, { "ts", "dt" }, { "da", "ts" }, { "ts", "tl" }, { "tz", "ts" },
    { "dl", "dz" }, { "dt", "dl" }, { "v", "da" }, { "tz", "dz" }, { "n", "v" }
  };
  for (const auto &pair : pairs)
    {
      for (const char *op : operators)
	{
	  same ("(" + col (pair[0], 0) + " " + op + " " + col (pair[1], 1) + ")", "", false);
	  same ("1", col (pair[0], 0) + " " + op + " " + col (pair[1], 1), false);
	}
    }
  TearDownStats ("comparisons of two types");
}

TEST_F (ExprTypes, ArithmeticOfTwoNumbers)
{
  for (int a = 0; a < NUMBERS; a++)
    {
      for (int b = 0; b < NUMBERS; b++)
	{
	  for (const char *op :
	       { "+", "-", "*", "/"
	       })
	    {
	      same (col (columns[a].name, 0) + " " + op + " " + col (columns[b].name, 1));
	    }
	}
    }
  TearDownStats ("arithmetic");
}

TEST_F (ExprTypes, ConstantsOfEachKind)
{
  same ("i1 + 1, 2 * i2, l1 - 3000000000, d1 * 1.5e0");
  same ("(i1 = 1), (v1 = 'a'), (c1 = 'a'), (n1 > 1.5), (d1 < 1.5e0), (da1 = DATE'2020-05-30'), (l1 <> 1), ('a' < v2)");
  same ("(dt1 >= DATETIME'2020-05-30 12:00:00'), (ts1 < TIMESTAMP'2020-09-13 12:26:40'), (sh1 = 2), (f1 = 0.5e0)");
  same ("CASE WHEN i1 > 0 THEN 'yes' ELSE 'no' END");
  same ("CASE WHEN i1 > 0 THEN v1 END");
  same ("CASE WHEN i1 > 0 THEN n1 ELSE n2 END", "", false);
  same ("CASE WHEN i1 > 0 THEN da1 ELSE da2 END, CASE WHEN i1 = 1 THEN dt1 WHEN i1 = 2 THEN dt2 END, IF (i1 > 1, sh1, sh2)");
  same ("CASE WHEN i1 IS NULL THEN tz1 ELSE tz2 END, DECODE (i1, 1, d1, 2, d2)");
}

TEST_F (ExprTrees, Expressions)
{
  for (int n = 0; n < 250 && !HasFailure (); n++)
    {
      same (number_text (3) + ", " + number_text (2), "", false);
    }
  TearDownStats ("expressions");
  EXPECT_GT (s_native, s_not_native * 4);
}

TEST_F (ExprTrees, Conditions)
{
  for (int n = 0; n < 250 && !HasFailure (); n++)
    {
      same ("i1", condition_text (4), false);
      same ("CASE WHEN " + condition_text (3) + " THEN 1 ELSE 0 END, i2 / i1", condition_text (2), false);
    }
  TearDownStats ("conditions");
  EXPECT_GT (s_native, s_not_native * 4);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExprEnv ());
  return RUN_ALL_TESTS ();
}
