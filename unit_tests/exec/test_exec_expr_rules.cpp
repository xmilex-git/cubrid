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
 * test_exec_expr_rules.cpp - which rows reach the parent and which error ends a statement (CBRD-28933, CBRD-28988)
 *
 * ExprRules: the rules of the row path, which every other way to evaluate the same expressions keeps: rows in their order,
 * in a row the condition and then the select list in its order, and the first error ends the statement after the rows
 * before it. What a row does not need is not computed for it, so it raises nothing: the right side of AND after FALSE, of
 * OR after TRUE, the branch CASE does not take, the right operand of an operator or a comparison whose left one is NULL.
 * UNKNOWN is not FALSE: a row that is UNKNOWN goes on to the next condition, and that one can raise.
 */

#include "gtest/gtest.h"

#include "exec_diff.hpp"
#include "exec_expr_rows.hpp"
#include "exec_row_path.hpp"
#include "exec_server_env.hpp"

#include <climits>
#include <cstring>
#include <string>
#include <vector>

#include "dbtype.h"
#include "error_code.h"

using namespace exec_test;

namespace
{
  const int NONE = INT_MIN;	// a NULL

  // the columns of er_t: a INT, b INT, n INT, s VARCHAR (20), d DOUBLE
  value_row row (int a, int b, int n = 0, const char *s = "1", double d = 1)
  {
    value_row values (5);
    const int ints[] = { a, b, n };
    for (int i = 0; i < 3; i++)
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
    db_make_varchar (&values[3], 20, s, (int) strlen (s), LANG_SYS_CODESET, LANG_SYS_COLLATION);
    db_make_double (&values[4], d);
    return values;
  }

  struct expected
  {
    std::vector<size_t> rows;
    int error = NO_ERROR;
    size_t error_row = 0;
  };

  class ExprRules : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	ASSERT_EQ (run_sql ("CREATE TABLE er_t (a INT, b INT, n INT, s VARCHAR (20), d DOUBLE)").error, NO_ERROR)
	    << er_msg ();
	ASSERT_EQ (run_sql ("CREATE TABLE er_filled LIKE er_t").error, NO_ERROR) << er_msg ();
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }

      void expect (const std::string &list_and_where, const std::vector<value_row> &rows, const expected &want)
      {
	const std::string::size_type at = list_and_where.find (" WHERE ");
	const std::string sql = "SELECT " + list_and_where.substr (0, at) + " FROM er_t"
				+ (at == std::string::npos ? "" : list_and_where.substr (at));
	SCOPED_TRACE (sql);
	row_path path ("er_t", sql);
	ASSERT_TRUE (path.ok ());
	const row_outcome got = path.run (rows);
	EXPECT_EQ (got.rows, want.rows);
	EXPECT_EQ (got.error, want.error) << got.message;
	if (want.error != NO_ERROR)
	  {
	    EXPECT_EQ (got.error_row, want.error_row);
	    EXPECT_FALSE (got.message.empty ());
	  }
	// the tree is as it was: a second run gives the same
	EXPECT_TRUE (path.run (rows) == got);
	expect_of_program (path, rows, got);
	expect_of_statement (list_and_where, rows, want);
      }

      // the program of the same trees, in batches of one row, of two and of all rows
      void expect_of_program (row_path &path, const std::vector<value_row> &rows, const row_outcome &want)
      {
	for (uint16_t cap :
	     {
		     1, 2, 64
	     })
	  {
	    SCOPED_TRACE (cap);
	    expr_rows program (path, "er_t", cap);
	    if (!program.native ())
	      {
		s_not_native++;
		return;
	      }
	    ASSERT_TRUE (program.ok ());
	    s_native++;
	    const row_outcome got = program.run (rows);
	    EXPECT_EQ (got.rows, want.rows);
	    EXPECT_EQ (got.values, want.values);
	    EXPECT_EQ (got.error, want.error);
	    EXPECT_EQ (got.message, want.message);
	  }
      }
      static inline int s_native = 0, s_not_native = 0;

      // the statement itself, over a table with the rows: its error, or how many rows it returns
      void expect_of_statement (const std::string &list_and_where, const std::vector<value_row> &rows, const expected &want)
      {
	const std::string::size_type at = list_and_where.find (" WHERE ");
	const std::string sql = "SELECT " + list_and_where.substr (0, at) + " FROM er_filled"
				+ (at == std::string::npos ? "" : list_and_where.substr (at));
	SCOPED_TRACE (sql);
	fill (rows);
	const sql_result result = run_sql (sql.c_str ());
	EXPECT_EQ (result.error, want.error);
	if (want.error == NO_ERROR)
	  {
	    EXPECT_EQ (result.rows.size (), want.rows.size ());
	  }
	EXPECT_EQ (db_abort_transaction (), NO_ERROR);
      }

      void fill (const std::vector<value_row> &rows)
      {
	for (const value_row &values : rows)
	  {
	    std::string insert = "INSERT INTO er_filled VALUES (";
	    for (size_t i = 0; i < values.size (); i++)
	      {
		string_buffer sb;
		db_value_printer (sb, false, true).describe_value (&values[i]);
		insert += (i == 0 ? "" : ", ") + std::string (DB_IS_NULL (&values[i]) ? "NULL" : sb.get_buffer ());
	      }
	    EXPECT_EQ (run_sql ((insert + ")").c_str ()).error, NO_ERROR) << insert << ": " << er_msg ();
	  }
      }
  };
}

TEST_F (ExprRules, TheFirstRowWithAnErrorWinsOverTheFirstExpression)
{
  // the second column fails at row 2, the first one at row 3
  expect ("a / b, CAST (s AS INTEGER)", { row (4, 2), row (6, 3), row (1, 1, 0, "x"), row (1, 0) },
  { { 0, 1 }, ER_TP_CANT_COERCE, 2 });
  // ... and the other way round
  expect ("a / b, CAST (s AS INTEGER)", { row (4, 2), row (1, 0), row (1, 1, 0, "x") }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
}

TEST_F (ExprRules, InOneRowTheFirstExpressionWins)
{
  expect ("a / b, CAST (s AS INTEGER)", { row (4, 2), row (1, 0, 0, "x") }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  expect ("CAST (s AS INTEGER), a / b", { row (4, 2), row (1, 0, 0, "x") }, { { 0 }, ER_TP_CANT_COERCE, 1 });
  // inside an expression the left operand comes first
  expect ("a / b + CAST (s AS INTEGER)", { row (1, 0, 0, "x") }, { {}, ER_QPROC_ZERO_DIVIDE, 0 });
  expect ("CAST (s AS INTEGER) + a / b", { row (1, 0, 0, "x") }, { {}, ER_TP_CANT_COERCE, 0 });
}

TEST_F (ExprRules, TheConditionAndTheListGoTogetherRowByRow)
{
  // the list fails at row 1, the condition only at row 2
  expect ("CAST (s AS INTEGER) WHERE a / b > 1", { row (4, 2), row (6, 3, 0, "x"), row (1, 0) },
  { { 0 }, ER_TP_CANT_COERCE, 1 });
  // the condition fails first
  expect ("CAST (s AS INTEGER) WHERE a / b > 1", { row (4, 2), row (1, 0), row (6, 3, 0, "x") },
  { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  // a row the condition drops does not reach the list
  expect ("CAST (s AS INTEGER) WHERE a / b > 1", { row (1, 2, 0, "x"), row (4, 2) }, { { 1 } });
}

TEST_F (ExprRules, AndDoesNotComputeItsRightSideAfterFalse)
{
  expect ("(b <> 0 AND a / b > 1)", { row (4, 0), row (4, 2), row (1, 0) }, { { 0, 1, 2 } });
  expect ("(n = 1 AND a / b > 1)", { row (4, 2, 1), row (4, 0, 2), row (4, 0, 1) }, { { 0, 1 }, ER_QPROC_ZERO_DIVIDE, 2 });
}

// the plan orders the terms of a WHERE, not the statement: it can ask a / b > 1 before b <> 0, and b = 0 raises then. So an
// evaluator takes the terms in the order of the tree it is given
TEST_F (ExprRules, ThePlanOrdersTheTermsOfAWhere)
{
  const char *const where = " WHERE b <> 0 AND a / b > 1";
  const std::vector<value_row> rows = { row (4, 0), row (4, 2), row (1, 0) };
  row_path path ("er_t", std::string ("SELECT a FROM er_t") + where);
  ASSERT_TRUE (path.ok ());
  const row_outcome got = path.run (rows);
  fill (rows);
  const sql_result result = run_sql ((std::string ("SELECT a FROM er_filled") + where).c_str ());
  EXPECT_EQ (db_abort_transaction (), NO_ERROR);
  // measured: a / b > 1 comes first here, and the first row has b = 0
  EXPECT_EQ (got.error, ER_QPROC_ZERO_DIVIDE);
  EXPECT_EQ (got.error_row, 0U);
  EXPECT_EQ (result.error, ER_QPROC_ZERO_DIVIDE);
  expect_of_program (path, rows, got);
}

TEST_F (ExprRules, OrDoesNotComputeItsRightSideAfterTrue)
{
  expect ("(b = 0 OR a / b > 1)", { row (4, 0), row (4, 2), row (1, 2) }, { { 0, 1, 2 } });
  expect ("a WHERE b = 0 OR a / b > 1", { row (4, 0), row (4, 2), row (1, 2) }, { { 0, 1 } });
  expect ("(n = 1 OR a / b > 1)", { row (4, 0, 1), row (4, 0, 2) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
}

TEST_F (ExprRules, AnUnknownRowGoesOnToTheNextCondition)
{
  expect ("(n = 1 AND a / b > 1)", { row (4, 2, NONE), row (4, 0, NONE) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  expect ("(n = 1 OR a / b > 1)", { row (4, 2, NONE), row (4, 0, NONE) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  expect ("a WHERE n = 1 AND a / b > 1", { row (4, 2, NONE), row (4, 2, 1), row (4, 0, NONE) },
  { { 1 }, ER_QPROC_ZERO_DIVIDE, 2 });
}

TEST_F (ExprRules, NotKeepsWhatItsOperandDidNotCompute)
{
  expect ("CASE WHEN NOT (b <> 0 AND a / b > 1) THEN 1 ELSE 0 END", { row (4, 0), row (4, 2) }, { { 0, 1 } });
  expect ("a WHERE NOT (b <> 0 AND a / b > 1)", { row (4, 0), row (4, 2), row (1, 2), row (1, NONE) }, { { 0, 2 } });
  expect ("CASE WHEN NOT (a / b > 1) THEN 1 ELSE 0 END", { row (4, 2), row (4, 0) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
}

TEST_F (ExprRules, CaseComputesOnlyTheBranchItTakes)
{
  expect ("CASE WHEN b = 0 THEN 0 ELSE a / b END", { row (4, 0), row (4, 2) }, { { 0, 1 } });
  expect ("CASE WHEN n = 1 THEN a / b ELSE 0 END", { row (4, 0, 2), row (4, 0, NONE), row (4, 0, 1) },
  { { 0, 1 }, ER_QPROC_ZERO_DIVIDE, 2 });
  // UNKNOWN takes ELSE
  expect ("CASE WHEN n = 1 THEN 0 ELSE a / b END", { row (4, 0, 1), row (4, 0, NONE) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  // the second WHEN is asked only after the first was not TRUE
  expect ("CASE WHEN b = 0 THEN 1 WHEN a / b > 1 THEN 2 ELSE 3 END", { row (4, 0), row (4, 2), row (1, 2) }, { { 0, 1, 2 } });
}

TEST_F (ExprRules, ANullLeftOperandLeavesTheRightOneAlone)
{
  expect ("n + a / b", { row (4, 0, NONE), row (4, 0, 1) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  expect ("a / b + n", { row (4, 0, NONE) }, { {}, ER_QPROC_ZERO_DIVIDE, 0 });
  // so does a comparison ...
  expect ("(n > a / b)", { row (4, 0, NONE), row (4, 0, 1) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  expect ("(a / b > n)", { row (4, 0, NONE) }, { {}, ER_QPROC_ZERO_DIVIDE, 0 });
  // ... but <=> compares a NULL
  expect ("(n <=> a / b)", { row (4, 0, NONE) }, { {}, ER_QPROC_ZERO_DIVIDE, 0 });
  // and a NULL divided by zero is NULL
  expect ("n / b", { row (4, 0, NONE) }, { { 0 } });
}

TEST_F (ExprRules, XorComputesBothSidesAndTheLastErrorStays)
{
  expect ("(a / b > 1 XOR CAST (s AS INTEGER) > 0)", { row (4, 2), row (4, 0, 0, "x") }, { { 0 }, ER_TP_CANT_COERCE, 1 });
  expect ("(a / b > 1 XOR CAST (s AS INTEGER) > 0)", { row (4, 2), row (4, 0) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
}

TEST_F (ExprRules, ADoubleNearZeroIsAZeroDivisor)
{
  expect ("a / d", { row (4, 1, 0, "1", 1e-15), row (4, 1, 0, "1", 1e-17) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
  expect ("a / d", { row (4, 1, 0, "1", 0.5), row (4, 1, 0, "1", -1e-17) }, { { 0 }, ER_QPROC_ZERO_DIVIDE, 1 });
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
