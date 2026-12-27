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
 * test_exec_rowset_conditions.cpp - the conditions of a program (rowset_expr.h) against eval_pred () (CBRD-28987)
 *
 * ConditionsEach puts each kind of term into each place of a statement and each mode of a scan, ConditionsRandom makes trees of
 * them. The rows have NULLs, collections with NULLs and without an element, and values that fail; what has to be equal is the rows,
 * the values and the error with its text. ConditionsRules has what the results alone do not show.
 */

#include "gtest/gtest.h"

#include "exec_expr_rows.hpp"
#include "exec_row_path.hpp"
#include "exec_server_env.hpp"

#include <climits>
#include <cstdlib>
#include <deque>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "db.h"
#include "dbtype.h"
#include "error_code.h"
#include "set_object.h"
#include "string_regex.hpp"

using namespace exec_test;

namespace
{
  std::mt19937 &rng ()
  {
    static std::mt19937 engine (std::getenv ("EXEC_EXPR_SEED") != nullptr
				? (unsigned) std::atoi (std::getenv ("EXEC_EXPR_SEED")) : 28987);
    return engine;
  }
  int pick (int n)
  {
    return (int) (rng () () % (unsigned) n);
  }
  template <size_t N>
  const char *one_of (const char *const (&texts)[N])
  {
    return texts[pick ((int) N)];
  }

  OID Objects[2];	// rc_o: the second one is deleted

  class ConditionEnv : public ExecSaEnv
  {
    public:
      void SetUp () override
      {
	ExecSaEnv::SetUp ();
	ASSERT_EQ (run_sql ("CREATE TABLE rc_o (k INT) DONT_REUSE_OID").error, NO_ERROR) << er_msg ();
	ASSERT_EQ (run_sql ("INSERT INTO rc_o VALUES (1), (2)").error, NO_ERROR) << er_msg ();
	DB_OBJLIST *const all = db_get_all_objects (db_find_class ("rc_o"));
	ASSERT_TRUE (all != nullptr && all->next != nullptr);
	Objects[0] = *db_identifier (all->op);
	Objects[1] = *db_identifier (all->next->op);
	db_objlist_free (all);
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
	DB_VALUE k;
	ASSERT_EQ (db_get (db_object (&Objects[1]), "k", &k), NO_ERROR);
	ASSERT_EQ (run_sql (("DELETE FROM rc_o WHERE k = " + std::to_string (db_get_int (&k))).c_str ()).error, NO_ERROR);
	ASSERT_EQ (run_sql ("CREATE TABLE rc_t (i INT, j INT, l BIGINT, d DOUBLE, n NUMERIC (10, 2), v VARCHAR (20), "
			    "p VARCHAR (20), c CHAR (4), s SET (INT), m MULTISET (INT), q SEQUENCE (INT), z SET (VARCHAR (20)), "
			    "en ENUM ('a', 'b', 'c'), b BIT VARYING (16), f BIT (8), mo MONETARY, o rc_o, x SET (INT, VARCHAR (20)))").error,
		   NO_ERROR)
	    << er_msg ();
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }
  };

  // memory of the values: not of the thread's heap, which a statement clears at its end
  char *keep (size_t size)
  {
    static std::deque<std::vector<uint64_t>> pool;
    pool.emplace_back (size / 8 + 1);
    return reinterpret_cast<char *> (pool.back ().data ());
  }
  const char *some_string ()
  {
    static const char *const strings[] = { "", "a", "ab", "b", "1", "5", "a%b", "a_b", "%", "\\", "a\\", "\xed\x95\x9c", "abc ", "x!" };
    return one_of (strings);
  }
  const char *some_pattern ()
  {
    static const char *const patterns[] = { "", "a", "a%", "%b", "_", "%", "a\\%b", "a\\", "a!%b", "!", "%!", "^a", "b$", "a.c", "[ab]", "(" };
    return one_of (patterns);
  }
  // kind 0: of integers, 1: of strings, 2: of both
  void make_collection (DB_VALUE *v, DB_TYPE type, int kind)
  {
    const int cnt = pick (4) == 0 ? 0 : 1 + pick (4);
    TP_DOMAIN *const domain = tp_domain_resolve_default (type);
    DB_COLLECTION *const set = rowset_expr_collection_init (keep (rowset_expr_collection_size (cnt)), type, domain, cnt);
    for (int i = 0; i < cnt; i++)
      {
	DB_VALUE element;
	db_make_null (&element);
	if (pick (6) != 0)
	  {
	    const char *const text = some_string ();
	    if (kind == 1 || (kind == 2 && pick (4) == 0))
	      {
		db_make_varchar (&element, 20, text, (int) std::strlen (text), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	      }
	    else
	      {
		db_make_int (&element, pick (6) - 1);
	      }
	  }
	(void) setobj_put_value (set->set, i, &element);
      }
    set_make_collection (v, set);
    v->need_clear = false;
  }

  std::vector<value_row> random_rows (size_t cnt)
  {
    std::vector<value_row> rows (cnt);
    for (value_row &row : rows)
      {
	row.resize (18);
	for (DB_VALUE &v : row)
	  {
	    db_make_null (&v);
	  }
	const auto there = [] ()
	{
	  return pick (6) != 0;
	};
	const char *const text = some_string (), *const pattern = some_pattern (), *const other = some_string ();
	std::string *padded;
	static std::deque<std::string> pads;
	pads.push_back (std::string (other).substr (0, std::strcmp (other, "\xed\x95\x9c") == 0 ? 3 : 4));
	padded = &pads.back ();
	padded->append (4 - (other[0] == '\xed' ? 1 : padded->size ()), ' ');
	if (there ())
	  {
	    db_make_int (&row[0], pick (40) == 0 ? INT_MAX : pick (6) - 1);
	  }
	if (there ())
	  {
	    db_make_int (&row[1], pick (6) - 1);
	  }
	if (there ())
	  {
	    db_make_bigint (&row[2], pick (6) - 1);
	  }
	if (there ())
	  {
	    db_make_double (&row[3], (pick (6) - 1) * 0.5);
	  }
	if (there ())
	  {
	    DB_VALUE real;
	    db_make_double (&real, (pick (6) - 1) * 0.5);
	    db_value_domain_init (&row[4], DB_TYPE_NUMERIC, 10, 2);
	    EXPECT_EQ (db_value_coerce (&real, &row[4], tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, 10, 2, nullptr, 0)), NO_ERROR);
	  }
	if (there ())
	  {
	    db_make_varchar (&row[5], 20, text, (int) std::strlen (text), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	  }
	if (there ())
	  {
	    db_make_varchar (&row[6], 20, pattern, (int) std::strlen (pattern), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	  }
	if (there ())
	  {
	    db_make_char (&row[7], 4, padded->data (), (int) padded->size (), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	  }
	const DB_TYPE types[] = { DB_TYPE_SET, DB_TYPE_MULTISET, DB_TYPE_SEQUENCE, DB_TYPE_SET };
	for (int k = 0; k < 4; k++)
	  {
	    if (there ())
	      {
		make_collection (&row[8 + k], types[k], k == 3 ? 1 : 0);
	      }
	  }
	if (there ())
	  {
	    static const char *const names[] = { "a", "b", "c" };
	    const int at = pick (3);
	    db_make_enumeration (&row[12], (unsigned short) (at + 1), names[at], 1, LANG_SYS_CODESET, LANG_SYS_COLLATION);
	  }
	static const char *const bits[] = { "\xaa", "\xbb\x01", "\x00" };
	if (there ())
	  {
	    const int at = pick (3);
	    db_make_varbit (&row[13], 16, bits[at], at == 1 ? 16 : 8);
	  }
	if (there ())
	  {
	    db_make_bit (&row[14], 8, bits[pick (3)], 8);
	  }
	if (there ())
	  {
	    db_make_monetary (&row[15], DB_CURRENCY_DEFAULT, pick (4));
	  }
	if (there ())
	  {
	    db_make_oid (&row[16], &Objects[pick (2)]);
	  }
	if (there ())
	  {
	    make_collection (&row[17], DB_TYPE_SET, 2);
	  }
      }
    return rows;
  }

  class Conditions : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	s_rows = random_rows (4096);
	s_native = s_not_native = s_folded = s_errors = s_errors_after_rows = 0;
	s_values = 0;
      }
      static void TearDownTestSuite ()
      {
	std::printf ("%d statements native, %d not, %d without a plan; %ld rows equal, %d errors equal, %d of them after rows\n",
		     s_native, s_not_native, s_folded, s_values, s_errors, s_errors_after_rows);
	s_rows.clear ();
      }

      static std::vector<value_row> take (size_t cnt)
      {
	const size_t from = (size_t) pick ((int) (s_rows.size () - cnt + 1));
	return std::vector<value_row> (s_rows.begin () + from, s_rows.begin () + from + cnt);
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
	s_errors_after_rows += want.error != NO_ERROR && !want.rows.empty ();
	s_values += (long) want.rows.size ();
      }

      // mo = 1 AND .. mo > 1.5 gives CAST (1 AS MONETARY) > 1.5: the parser puts the constant in. A CAST is of CBRD-28986
      static bool has_cast (const PRED_EXPR *pr)
      {
	if (pr == nullptr || pr->type == T_NOT_TERM)
	  {
	    return pr != nullptr && has_cast (pr->pe.m_not_term);
	  }
	if (pr->type == T_PRED)
	  {
	    return has_cast (pr->pe.m_pred.lhs) || has_cast (pr->pe.m_pred.rhs);
	  }
	const EVAL_TERM &term = pr->pe.m_eval_term;
	const REGU_VARIABLE *const sides[2] =
	{
	  term.et_type == T_COMP_EVAL_TERM ? term.et.et_comp.lhs : term.et_type == T_ALSM_EVAL_TERM ? term.et.et_alsm.elem : nullptr,
	  term.et_type == T_COMP_EVAL_TERM ? term.et.et_comp.rhs : nullptr
	};
	return std::any_of (sides, sides + 2, [] (const REGU_VARIABLE *side)
	{
	  return is_argument_wrapped_with_cast_op (side);
	});
      }

      // the statement in one mode, for one row, for a batch, and for some rows of a batch
      void same_in (row_path &path, staying stay, bool has_to_be_native)
      {
	expr_rows program (path, "rc_t", 1024, true, false, stay), one (path, "rc_t", 1, true, false, stay);
	if (!program.native ())
	  {
	    s_not_native++;
	    for (const REGU_VARIABLE *item : path.select_list ())
	      {
		// a condition that is always UNKNOWN, as x = NULL, is a constant without a type in the select list
		has_to_be_native = has_to_be_native && ! (item->type == TYPE_DBVAL && TP_DOMAIN_TYPE (item->domain) == DB_TYPE_NULL);
	      }
	    EXPECT_FALSE (has_to_be_native && ! (s_random && has_cast (path.where ()))) << "not native";
	    return;
	  }
	ASSERT_TRUE (program.ok () && one.ok ());
	s_native++;
	for (const uint32_t cnt :
	     {
		     1U, 1U, 1U, 1U, 65U, 1024U
	     })
	  {
	    const std::vector<value_row> rows = take (cnt);
	    const row_outcome want = path.run (rows, 0, stay);
	    compare (program.run (rows), want, std::to_string (cnt) + " rows");
	    if (cnt == 65)
	      {
		compare (one.run (rows), want, "65 rows, one by one");
		std::vector<bool> active (cnt);
		std::vector<value_row> asked;
		std::vector<size_t> places;
		for (uint32_t r = 0; r < cnt; r++)
		  {
		    active[r] = pick (3) == 0;
		    if (active[r])
		      {
			asked.push_back (rows[r]);
			places.push_back (r);
		      }
		  }
		row_outcome some = path.run (asked, 0, stay);
		for (size_t &row : some.rows)
		  {
		    row = places[row];
		  }
		compare (program.run (rows, &active), some, "some of 65 rows");
	      }
	    if (HasFailure ())
	      {
		return;
	      }
	  }
      }

      void same (const std::string &list, const std::string &where, bool has_to_be_native = true,
		 std::vector<DB_VALUE> *binds = nullptr)
      {
	std::string sql = "SELECT " + list + " FROM rc_t" + (where.empty () ? "" : " WHERE " + where);
	SCOPED_TRACE (sql);
	row_path path ("rc_t", sql);
	if (path.folded ())
	  {
	    s_folded++;
	    return;
	  }
	ASSERT_TRUE (path.ok ());
	same_in (path, staying::passed, has_to_be_native);
	if (path.where () != nullptr && !HasFailure ())
	  {
	    SCOPED_TRACE ("the rows for which it is FALSE");
	    same_in (path, staying::failed, has_to_be_native);
	  }
	if (path.where () != nullptr && !HasFailure ())
	  {
	    SCOPED_TRACE ("all rows");
	    same_in (path, staying::all, has_to_be_native);
	  }
      }

      static inline std::vector<value_row> s_rows;
      static inline int s_native = 0, s_not_native = 0, s_folded = 0, s_errors = 0, s_errors_after_rows = 0;
      static inline long s_values = 0;
      static inline bool s_random = false;
  };

  // each line of the table of conditions; 10 / j fails for j = 0, i + 2147483647 for i > 0
  const char *const terms[] =
  {
    "i = j", "10 / j > i", "i + 2147483647 > j", "i <=> 10 / j", "10 / j <=> i", "i <=> NULL", "i = NULL", "10 / j = NULL",
    "(NULL <=> NULL)", "i IS NULL", "10 / j IS NULL", "v = c", "v < 'ab'", "v = 1", "v <=> p", "i BETWEEN 1 AND 10 / j",
    "s = m", "s = q", "m = q", "s = {1, 2}", "m <> {1, 1}", "q <= {1, i}", "s = {i, j}", "q = {i, 10 / j}", "z = {v, 'a'}", "s = z",
    "s SETEQ {1}", "m SETNEQ {i}", "s SUBSET {1, 2, 3}", "s SUBSETEQ m", "m SUPERSET {i}", "m SUPERSETEQ {i, 10 / j}", "q SUBSET s",
    "s SUPERSETEQ q", "{i, j} SUBSETEQ s", "SET {10 / j} SUBSET MULTISET {10 / i, 5}", "z SUBSET {v, p}",
    "i IN (1, 2)", "i IN (1, NULL)", "i IN (1, j)", "i IN (1, 10 / j)", "i NOT IN (1, 2)", "i NOT IN (1, NULL)", "i NOT IN (j, 10 / j)",
    "i NOT IN (10 / j, i)", "v IN ('a', p)", "v NOT IN ('a', 'b')", "d NOT IN (1, 0.5)",
    "n NOT IN (1, 0.5, 2)", "c NOT IN ('a', 'ab')", "(i, j) IN ((1, 2), (3, 4))", "(i, j) NOT IN ((1, 2), (j, i))",
    "i = SOME s", "i = ANY m", "i <> ANY q", "i > ALL s", "i <= ALL {1, 2}", "i = ALL q", "i <> ALL m", "i < SOME {j, 10 / j}",
    "10 / j = ANY s", "10 / j <> ALL q", "10 / j = ANY {}", "10 / j > ALL {}", "10 / j = ANY {1, 5}", "v = ANY z", "x SUBSET s", "x = {1, 'a'}", "v <> ALL {'a', NULL}", "l = ANY s", "d > ANY m", "n < ALL s", "s = ANY {{1}, {2, 1}}", "q = ANY {{1, i}, {j}}",
    "v LIKE 'a%'", "v LIKE '%b'", "v LIKE '_'", "v LIKE ''", "v LIKE p", "v NOT LIKE p", "c LIKE p", "c LIKE 'a%'", "v LIKE 'a!%b' ESCAPE '!'",
    "v LIKE p ESCAPE '!'", "v LIKE '%!' ESCAPE '!'", "v LIKE p ESCAPE 'ab'", "v LIKE NULL", "v LIKE CASE WHEN 10 / j > i THEN p ELSE '%' END", "CASE WHEN 10 / j > i THEN v ELSE p END LIKE p", "v LIKE '%\\\\'",
    "v RLIKE '^a'", "v RLIKE ''", "v RLIKE p", "v NOT RLIKE 'b$'", "v REGEXP BINARY 'A'", "v RLIKE 'A'", "v RLIKE '('", "c RLIKE p",
    "v RLIKE NULL", "p RLIKE v",
    "EXISTS s", "EXISTS q", "EXISTS (SET {i, 10 / j})", "en = 'a'", "en IN ('a', 'c')", "en NOT IN ('a', 'c')",
    "b = X'aa'", "b IN (X'aa', X'bb01')", "b NOT IN (X'aa', X'bb01')", "f < X'bb'", "b <=> b", "mo = 1", "mo > 1.5", "o IS NULL", "o IS NOT NULL",
    "o = o", "o <=> o", "o NOT IN (o)",
  };

  using ConditionsEach = Conditions;
}

TEST_F (ConditionsEach, Alone)
{
  for (const char *term : terms)
    {
      same ("i", term);
      same ("i", std::string ("NOT (") + term + ")");
      same (std::string ("(") + term + ")", "");
    }
}

TEST_F (ConditionsEach, BelowTheOperators)
{
  for (const char *term : terms)
    {
      const std::string t = std::string ("(") + term + ")";
      same ("i", t + " OR j = 1");
      same ("i", "(j = 1 OR " + t + ") AND 6 / i > 1");
      same ("i", t + " XOR j = 1");
      same ("i", "(6 / i > 1) XOR " + t);
    }
}

TEST_F (ConditionsEach, BelowTheOthers)
{
  for (const char *term : terms)
    {
      const std::string t = std::string ("(") + term + ")";
      same ("i", t + " IS TRUE");
      same ("i", t + " IS NOT FALSE");
      same ("i", t + " IS UNKNOWN");
      same ("CASE WHEN " + t + " THEN 6 / i ELSE j END", "");
    }
}

namespace
{
  std::string condition_text (int depth)
  {
    const int kind = depth <= 0 ? 0 : pick (10);
    const auto side = [depth] ()
    {
      return condition_text (depth - 1);
    };
    static const char *const words[] = { "TRUE", "FALSE", "UNKNOWN" };
    switch (kind)
      {
      case 1:
	return "(NOT " + side () + ")";
      case 2:
      case 3:
	return "(" + side () + " AND " + side () + ")";
      case 4:
      case 5:
	return "(" + side () + " OR " + side () + ")";
      case 6:
      case 7:
	return "(" + side () + " XOR " + side () + ")";
      case 8:
	return "(" + side () + (pick (2) ? " IS " : " IS NOT ") + one_of (words) + ")";
      case 9:
	return "(CASE WHEN " + side () + " THEN 10 / j ELSE i END > 1)";
      default:
	return "(" + std::string (one_of (terms)) + ")";
      }
  }

  using ConditionsRandom = Conditions;
}

TEST_F (ConditionsRandom, Trees)
{
  const int cnt = std::getenv ("EXEC_EXPR_CNT") != nullptr ? std::atoi (std::getenv ("EXEC_EXPR_CNT")) : 600;
  s_random = true;
  for (int k = 0; k < cnt && !HasFailure (); k++)
    {
      const std::string condition = condition_text (1 + pick (4));
      // v = 1 AND v RLIKE '(': the parser puts the constant in, computes the term and refuses the statement
      if (run_sql (("SELECT i FROM rc_t WHERE " + condition).c_str ()).error == ER_PT_SEMANTIC)
	{
	  er_clear ();
	  s_folded++;
	  continue;
	}
      if (pick (4) == 0)
	{
	  same (condition + ", 6 / i", "");
	}
      else
	{
	  same (pick (2) ? "i" : condition_text (1), condition);
	}
    }
  s_random = false;
  EXPECT_GT (s_errors_after_rows, cnt / 20);
}

namespace
{
  using ConditionsRules = Conditions;

  // the statement "SELECT i FROM rc_t WHERE <where>" for the given values of i, j, v and p; -9 is NULL
  struct small_row
  {
    int i;
    int j;
    const char *v = nullptr;
    const char *p = nullptr;
  };
  std::vector<value_row> rows_of (const std::vector<small_row> &some)
  {
    std::vector<value_row> rows (some.size ());
    for (size_t r = 0; r < some.size (); r++)
      {
	rows[r].resize (18);
	for (DB_VALUE &v : rows[r])
	  {
	    db_make_null (&v);
	  }
	for (int c = 0; c < 2; c++)
	  {
	    const int number = c == 0 ? some[r].i : some[r].j;
	    if (number != -9)
	      {
		db_make_int (&rows[r][c], number);
	      }
	    const char *const text = c == 0 ? some[r].v : some[r].p;
	    if (text != nullptr)
	      {
		db_make_varchar (&rows[r][5 + c], 20, text, (int) std::strlen (text), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	      }
	  }
      }
    return rows;
  }
  // what the condition gives for each row, "1", "0" or "N"; an error ends it with its code
  std::string verdicts (const std::string &where, const std::vector<value_row> &rows, uint16_t cap)
  {
    row_path path ("rc_t", "SELECT i FROM rc_t WHERE " + where);
    expr_rows program (path, "rc_t", cap, false, false, staying::all);
    EXPECT_TRUE (program.ok ()) << where;
    if (!program.ok ())
      {
	return "";
      }
    const row_outcome got = program.run (rows);
    std::string text;
    for (const std::vector<std::string> &value : got.values)
      {
	text += value[0] == "NULL" ? "N" : value[0].substr (value[0].size () - 1);
      }
    return got.error == NO_ERROR ? text : text + " " + std::to_string (got.error);
  }
}

TEST_F (ConditionsRules, TheLastErrorOfXorStays)
{
  const std::string zero = std::to_string (ER_QPROC_ZERO_DIVIDE),
		    product = std::to_string (ER_QPROC_OVERFLOW_MULTIPLICATION);
  const std::string both = "(10 / j > 1) XOR (i * 1000000000 > -1)";
  for (uint16_t cap :
       {
	       1, 1024
       })
    {
      // the left side fails alone, the right one alone, both of one row, and the right one at an earlier row
      EXPECT_EQ (verdicts (both, rows_of ({ { 0, 1 }, { 0, 20 }, { 0, 0 }, { 0, 1 } }), cap), "01 " + zero);
      EXPECT_EQ (verdicts (both, rows_of ({ { 0, 1 }, { 5, 1 } }), cap), "0 " + product);
      EXPECT_EQ (verdicts (both, rows_of ({ { 0, 1 }, { 5, 0 } }), cap), "0 " + product);
      EXPECT_EQ (verdicts (both, rows_of ({ { 5, 1 }, { 0, 0 } }), cap), " " + product);
      EXPECT_EQ (verdicts (both, rows_of ({ { 0, 0 }, { 5, 1 } }), cap), " " + zero);
      EXPECT_EQ (verdicts (both, rows_of ({ { -9, 1 }, { 0, -9 } }), cap), "NN");
      // in the left side and in the right side of another XOR
      EXPECT_EQ (verdicts ("(" + both + ") XOR (i / j > 1)", rows_of ({ { 0, 1 }, { 5, 0 } }), cap), "0 " + zero);
      EXPECT_EQ (verdicts ("(i / j > 1) XOR (" + both + ")", rows_of ({ { 0, 1 }, { 5, 0 } }), cap), "0 " + product);
      EXPECT_EQ (verdicts ("(" + both + ") XOR i = 5", rows_of ({ { 0, 1 }, { 5, 0 }, { 5, 1 } }), cap), "0 " + product);
      // an XOR without an error of its own goes on to the next term, also behind an error of the side before
      EXPECT_EQ (verdicts ("(10 / j > 1) XOR ((i = 5 XOR i = 6) AND i * 1000000000 > -1)", rows_of ({ { 0, 1 }, { 5, 0 } }),
      cap),
      "1 " + product);
      EXPECT_EQ (verdicts ("(10 / j > 1) XOR (((i = 5 XOR i = 6) XOR i = 7) AND i * 1000000000 > -1)",
      rows_of ({ { 0, 1 }, { 5, 0 } }), cap), "1 " + product);
      // ... one with an error does not
      EXPECT_EQ (verdicts ("(i = 5) XOR (((10 / j > 1) XOR i = 6) AND i * 1000000000 > -1)", rows_of ({ { 0, 1 }, { 5, 0 } }),
      cap),
      "1 " + zero);
      // AND does not go on, and what is behind XOR does not run for the row
      EXPECT_EQ (verdicts ("(10 / j > 1 AND i * 1000000000 > -1) XOR i = 0", rows_of ({ { 5, 0 } }), cap), " " + zero);
      EXPECT_EQ (verdicts ("(((10 / j > 1) XOR i = 0) AND i * 1000000000 > -1) IS TRUE", rows_of ({ { 0, 1 }, { 5, 0 } }),
      cap),
      "0 " + zero);
    }
}

TEST_F (ConditionsRules, ARegularExpressionIsCompiledOnceForAPattern)
{
  row_path path ("rc_t", "SELECT v RLIKE 'a', v RLIKE 'b', v RLIKE p FROM rc_t");
  ASSERT_TRUE (path.ok ());
  const std::vector<value_row> a = rows_of ({ { 0, 0, "a", "a" }, { 0, 0, "b", "a" } });
  const std::vector<value_row> b = rows_of ({ { 0, 0, "a", "b" }, { 0, 0, "b", "b" }, { 0, 0, "a", "a" } });
  for (uint16_t cap :
       {
	       1, 1024
       })
    {
      expr_rows program (path, "rc_t", cap);
      ASSERT_TRUE (program.ok ());
      cub_compiled_regex **const regexes = program.state ()->regexes;
      ASSERT_EQ (program.prog ()->regex_cnt, 3);
      ASSERT_EQ (program.run (a), path.run (a));
      ASSERT_TRUE (regexes[0] != nullptr && regexes[1] != nullptr && regexes[2] != nullptr);
      // the objects of two patterns change places: who does not compile again gives the results of the other one
      std::swap (regexes[0]->compiled, regexes[1]->compiled);
      const row_outcome swapped = program.run (a);
      EXPECT_EQ (swapped.values[0][0], "integer 0");
      EXPECT_EQ (swapped.values[1][0], "integer 1");
      EXPECT_EQ (swapped.values[0][1], "integer 1");
      std::swap (regexes[0]->compiled, regexes[1]->compiled);
      // the object of a column stays for the rows with one pattern, and goes with the pattern
      std::swap (regexes[2]->compiled, regexes[1]->compiled);
      EXPECT_EQ (program.run (a).values[0][2], "integer 0");
      std::swap (regexes[2]->compiled, regexes[1]->compiled);
      EXPECT_EQ (program.run (b), path.run (b));
      // the release gives them back
      program.release ();
      EXPECT_TRUE (regexes[0] == nullptr && regexes[1] == nullptr && regexes[2] == nullptr);
    }
}

TEST_F (ConditionsRules, APatternThatDoesNotCompileGivesEachRowTheSame)
{
  // CBRD-29449: the row path gives FALSE from the second row on, and reads through a NULL pointer with cppstd
  static const char bad_utf8[] = "\x81";
  const int engine = prm_get_integer_value (PRM_ID_REGEXP_ENGINE);
  const std::string error = std::to_string (ER_REGEX_COMPILE_ERROR);
  for (int which :
       {
	       (int) cubregex::LIB_CPPSTD, (int) cubregex::LIB_RE2
       })
    {
      prm_set_integer_value (PRM_ID_REGEXP_ENGINE, which);
      for (uint16_t cap :
	   {
		   1, 1024
	   })
	{
	  const std::vector<value_row> rows = rows_of ({ { 0, 0, "a", "(" }, { 0, 0, "(", "(" }, { 0, 0, "a", "a" }, { 0, 0, "a", "(" } });
	  EXPECT_EQ (verdicts ("v RLIKE '('", rows, cap), " " + error);
	  EXPECT_EQ (verdicts ("v RLIKE p", rows, cap), " " + error);
	  prm_set_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, true);
	  EXPECT_EQ (verdicts ("v RLIKE '('", rows, cap), "NNNN");
	  EXPECT_EQ (verdicts ("v NOT RLIKE p", rows, cap), "NN0N");
	  prm_set_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, false);
	  const std::vector<value_row> bytes = rows_of ({ { 0, 0, "a", bad_utf8 }, { 0, 0, "b", bad_utf8 }, { 0, 0, "a", "a" } });
	  EXPECT_EQ (verdicts ("v RLIKE p", bytes, cap), which == cubregex::LIB_CPPSTD ? "001" : " " + error);
	}
    }
  prm_set_integer_value (PRM_ID_REGEXP_ENGINE, engine);
}

TEST_F (ConditionsRules, AStringThatTheLibraryRefusesIsAsOnTheRowPath)
{
  const int engine = prm_get_integer_value (PRM_ID_REGEXP_ENGINE);
  // the first row compiles the pattern, the second one is malformed UTF-8
  const std::vector<value_row> rows = rows_of ({ { 1, 0, "a", "a" }, { 2, 0, "\x81", "a" }, { 3, 0, "ba", "a" } });
  for (int which :
       {
	       (int) cubregex::LIB_CPPSTD, (int) cubregex::LIB_RE2
       })
    {
      for (bool null_on_error :
	   {
		   false, true
	   })
	{
	  prm_set_integer_value (PRM_ID_REGEXP_ENGINE, which);
	  prm_set_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, null_on_error);
	  for (const char *where :
	       {
		       "v RLIKE 'a'", "v NOT RLIKE 'a'", "v RLIKE p", "(v RLIKE 'a') IS UNKNOWN"
	       })
	    {
	      row_path path ("rc_t", std::string ("SELECT i FROM rc_t WHERE ") + where);
	      ASSERT_TRUE (path.ok ());
	      const row_outcome want = path.run (rows);
	      for (uint16_t cap :
		   {
			   1, 1024
		   })
		{
		  expr_rows program (path, "rc_t", cap);
		  ASSERT_TRUE (program.ok ());
		  compare (program.run (rows), want, std::string (where) + (null_on_error ? ", NULL on error" : ""));
		}
	    }
	}
    }
  prm_set_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS, false);
  prm_set_integer_value (PRM_ID_REGEXP_ENGINE, engine);
}

TEST_F (ConditionsRules, AnObjectOfTheStatement)
{
  ASSERT_EQ (run_sql ("SELECT rc_o INTO :rc_label FROM rc_o").error, NO_ERROR) << er_msg ();
  ASSERT_EQ (run_sql ("SELECT SET {rc_o} INTO :rc_labels FROM rc_o").error, NO_ERROR) << er_msg ();
  const int native = s_native, folded = s_folded;
  same ("i", "o = :rc_label");
  same ("i", "o <> :rc_label");
  same ("i", "o = ANY {:rc_label}");
  same ("i", "o = ANY :rc_labels");
  same ("i", "o NOT IN (:rc_label, NULL)");
  EXPECT_GT (s_native, native);
  EXPECT_EQ (s_folded, folded);

  // that tree was unpacked and has OIDs; the client, where a program is compiled, has the objects
  const std::vector<value_row> rows = take (66);
  for (bool in_list :
       {
	       false, true
       })
    {
      SCOPED_TRACE (in_list);
      row_path path ("rc_t", in_list ? "SELECT i FROM rc_t WHERE o = ANY :rc_labels" :
		     "SELECT i FROM rc_t WHERE o = :rc_label");
      ASSERT_TRUE (path.ok ());
      const row_outcome want = path.run (rows);
      const EVAL_TERM &term = path.where ()->pe.m_eval_term;
      DB_VALUE *value = in_list ? &term.et.et_alsm.elemset->value.dbval : &term.et.et_comp.rhs->value.dbval;
      if (in_list)
	{
	  ASSERT_EQ (term.et.et_alsm.elemset->type, TYPE_DBVAL);
	  value = &db_get_set (value)->set->array[0][0];
	}
      // an unpacked set has the objects already
      const DB_VALUE oid = *value;
      if (in_list && DB_VALUE_DOMAIN_TYPE (value) == DB_TYPE_OBJECT)
	{
	  EXPECT_GT (want.rows.size (), 0U);
	  continue;
	}
      ASSERT_EQ (DB_VALUE_DOMAIN_TYPE (value), DB_TYPE_OID);
      db_make_object (value, db_object (const_cast<OID *> (db_get_oid (&oid))));
      {
	expr_rows program (path, "rc_t", 64);
	EXPECT_TRUE (program.ok ());
	if (program.ok ())
	  {
	    compare (program.run (rows), want, "objects");
	  }
      }
      *value = oid;
      EXPECT_GT (want.rows.size (), 0U);
    }
}

namespace
{
  int Looked;
  std::vector<ROWSET_EXPR_FN> Compared;	// the step that look_and_compare () stands for

  // it is sorted, and still in the blocks that it was made in; so are those in it
  void look_at_collection (const DB_VALUE *value)
  {
    SETOBJ *const set = db_get_set (value)->set;
    const int blocks = (set->size + COL_BLOCK_SIZE - 1) / COL_BLOCK_SIZE;
    Looked++;
    EXPECT_TRUE (set->sorted);
    EXPECT_TRUE (set->array == reinterpret_cast<DB_VALUE **> (set + 1));
    for (int b = 0; b < blocks; b++)
      {
	EXPECT_TRUE (set->array[b] == reinterpret_cast<DB_VALUE *> (set->array + blocks) + b * COL_BLOCK_SIZE);
      }
    for (int k = 0; k < set->size; k++)
      {
	const DB_VALUE *const element = &set->array[k / COL_BLOCK_SIZE][k % COL_BLOCK_SIZE];
	if (TP_IS_SET_TYPE (DB_VALUE_DOMAIN_TYPE (element)) && !DB_IS_NULL (element))
	  {
	    look_at_collection (element);
	  }
      }
  }

  int look_and_compare (ROWSET_EXPR_STATE *x, const ROWSET_EXPR_STEP *step, const ROWSET_MASK *rows)
  {
    for (uint16_t side :
	 {
		 step->a, step->b
	 })
      {
	const ROWSET_COL *const col = x->vals[side];
	for (uint32_t r = 0; r < x->cnt && x->values[side].kind == REX_TEMP; r++)
	  {
	    // a row whose other side is NULL has no collection
	    if ((rows->active_bits[r / 64] >> (r % 64) & 1) != 0 && !rowset_is_null (col, r)
		&& !rowset_is_null (x->vals[step->a], r))
	      {
		look_at_collection (rowset_dbval (col, r));
	      }
	  }
      }
    return Compared[0] (x, step, rows);
  }
}

TEST_F (ConditionsRules, ALongCollectionIsNotSortedInPlace)
{
  // from 66 elements on a SET that gets them from the last to the first stays unsorted, and a comparison sorts it
  std::string falling, with_column = "i", texts;
  for (int k = 100; k > 0; k--)
    {
      falling += (k == 100 ? "" : ", ") + std::to_string (k);
      with_column += ", " + std::to_string (k * 10);
      texts += (k == 100 ? "'" : ", '") + std::to_string (k * 10 + 1) + "'";
    }
  for (const std::string &set :
       { "SET {" + falling + "}", "MULTISET {" + falling + "}", "SET {" + with_column + "}",
	 "MULTISET {" + with_column + "}"
       })
    {
      same ("i", "s SUBSETEQ " + set);
      same ("i", set + " SUPERSET m");
      same ("i", "m = " + set);
      same ("i", "i = ANY " + set);
      same ("i", "i < ALL " + set);
      same ("i", "s = ANY {" + set + ", {1}}");
    }
  same ("i", "v NOT IN (" + texts + ")");

  // a comparison finds each collection sorted and leaves it where it is: a constant is of all sessions
  for (const std::string &where :
       { "s SUBSETEQ SET {" + with_column + "}", "m = MULTISET {" + falling + "}", "s = ANY {MULTISET {" + falling + "}, {1}}",
	 "s SUBSET MULTISET {" + falling + "}",
	 "MULTISET {" + with_column + "} SUPERSET m"
       })
    {
      SCOPED_TRACE (where.substr (0, 30));
      row_path path ("rc_t", "SELECT i FROM rc_t WHERE " + where);
      expr_rows program (path, "rc_t", 64);
      ASSERT_TRUE (program.ok ());
      ROWSET_EXPR_STATE *const x = program.state ();
      ROWSET_EXPR_LINK *const link = const_cast<ROWSET_EXPR_LINK *> (x->link);
      Looked = 0;
      for (uint32_t v = 0; v < x->prog->value_cnt; v++)
	{
	  if (x->values[v].kind == REX_LITERAL && TP_IS_SET_TYPE (x->values[v].type_id))
	    {
	      look_at_collection (reinterpret_cast<const DB_VALUE *> (x->vals[v]->data));
	    }
	}
      // the collections of the batch are gone behind it: look where they are compared
      std::vector<ROWSET_EXPR_FN> steps (link->fns, link->fns + x->step_cnt);
      Compared.clear ();
      for (uint32_t k = 0; k < x->step_cnt; k++)
	{
	  if (x->steps[k].op == REX_SUBSET)
	    {
	      Compared.push_back (steps[k]);
	      steps[k] = look_and_compare;
	    }
	}
      const ROWSET_EXPR_FN *const fns = link->fns;
      link->fns = steps.data ();
      (void) program.run (take (64));
      link->fns = fns;
      EXPECT_GT (Looked, 0);
    }
}

TEST_F (ConditionsRules, ALookAtAnObjectReadsAPage)
{
  row_path path ("rc_t", "SELECT i FROM rc_t WHERE o IS NULL"), other ("rc_t", "SELECT i FROM rc_t WHERE i IS NULL");
  expr_rows object (path, "rc_t", 64), number (other, "rc_t", 64);
  ASSERT_TRUE (object.ok () && number.ok ());
  EXPECT_EQ (object.prog ()->flags, ROWSET_EXPR_NO_PAGE);
  EXPECT_EQ (number.prog ()->flags, 0U);
}

namespace
{
  // the types the bind values have when they reach the server
  std::vector<DB_TYPE> Bound;

  RS_STATUS bound_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    Bound.clear ();
    for (uint32_t i = 0; i < ctx->dbval_cnt; i++)
      {
	Bound.push_back (DB_VALUE_DOMAIN_TYPE (&ctx->dbvals[i]));
      }
    return rs_Legacy_bridge_vtable.default_next (thread_p, ctx, state, max_rows);
  }

  void collection_of (DB_VALUE *to, DB_TYPE type, const DB_VALUE &first, const DB_VALUE &second)
  {
    DB_COLLECTION *const collection = rowset_expr_collection_init (keep (rowset_expr_collection_size (2)), type,
				      tp_domain_resolve_default (type), 2);
    DB_VALUE elements[2] = { first, second };
    EXPECT_EQ (setobj_put_value (collection->set, 0, &elements[0]), NO_ERROR);
    EXPECT_EQ (setobj_put_value (collection->set, 1, &elements[1]), NO_ERROR);
    db_make_null (to);
    set_make_collection (to, collection);
    to->need_clear = false;
  }
}

TEST_F (ConditionsRules, ABindValue)
{
  DB_VALUE one, two, null, text, any, bang, set, mixed, x;
  db_make_int (&one, 1);
  db_make_int (&two, 2);
  db_make_null (&null);
  db_make_varchar (&text, DB_MAX_VARCHAR_PRECISION, "a%", 2, LANG_SYS_CODESET, LANG_SYS_COLLATION);
  db_make_varchar (&any, DB_MAX_VARCHAR_PRECISION, "a!%b", 4, LANG_SYS_CODESET, LANG_SYS_COLLATION);
  db_make_varchar (&bang, DB_MAX_VARCHAR_PRECISION, "!", 1, LANG_SYS_CODESET, LANG_SYS_COLLATION);
  // {1, 2} and {1, 'x'}: an element that is no number fails, where a value before it has not matched
  collection_of (&set, DB_TYPE_SET, one, two);
  db_make_varchar (&x, 1, "x", 1, LANG_SYS_CODESET, LANG_SYS_COLLATION);
  collection_of (&mixed, DB_TYPE_SET, one, x);
  ROW_SOURCE_VTABLE recording = rs_Legacy_bridge_vtable;
  recording.default_next = bound_next;
  const struct
  {
    const char *where;
    const char *with;
    std::vector<DB_VALUE> binds;
  } cases[] =
  {
    { "i = ANY ?", "{1, 2}", { mixed } }, { "i <> ALL ?", "{1, 2}", { mixed } }, { "i = ?", "1", { one } }, { "i <=> ?", "NULL", { null } }, { "i = ?", "NULL", { null } }, { "i IN (?, ?)", "1, 2", { one, two } },
    { "i NOT IN (?, ?)", "1, 2", { one, two } }, { "i NOT IN (?, ?)", "1, NULL", { one, null } }, { "i = ANY ?", "{1, 2}", { set } },
    { "10 / j <> ALL ?", "{1, 2}", { set } }, { "i = ANY ?", "NULL", { null } }, { "s SUBSET ?", "{1, 2}", { set } },
    { "v LIKE ?", "'a%'", { text } }, { "v LIKE ? ESCAPE ?", "'a!%b', '!'", { any, bang } }, { "v LIKE ? ESCAPE ?", "'a%', NULL", { text, null } },
    { "v LIKE ?", "NULL", { null } }, { "v RLIKE ?", "'a%'", { text } }, { "v RLIKE ?", "NULL", { null } }, { "? = ANY s", "1", { one } },
    { "(i = ?) IS UNKNOWN", "NULL", { null } }, { "v = ?", "'!'", { bang } },
  };
  for (const auto &c : cases)
    {
      SCOPED_TRACE (std::string (c.where) + " with " + c.with);
      ASSERT_EQ (run_sql ((std::string ("PREPARE rc_p FROM 'SELECT i FROM rc_t WHERE ") + [&c] ()
      {
	std::string quoted;
	for (const char *at = c.where; *at != '\0'; at++)
	  {
	    quoted += *at == '\'' ? "''" : std::string (1, *at);
	  }
	return quoted;
      }
      () + "'").c_str ()).error, NO_ERROR) << er_msg ();
      {
	exec_test_set_rs_vtable (RS_LEGACY_XASL_BRIDGE, &recording);
	Bound.clear ();
	row_path path ("rc_t", std::string ("EXECUTE rc_p USING ") + c.with);
	exec_test_set_rs_vtable (RS_LEGACY_XASL_BRIDGE, nullptr);
	if (path.folded () || path.where () == nullptr)
	  {
	    s_folded++;
	  }
	else
	  {
	    std::vector<DB_VALUE> binds = c.binds;
	    ASSERT_EQ (Bound.size (), binds.size ());
	    for (size_t k = 0; k < binds.size (); k++)
	      {
		if (DB_IS_NULL (&binds[k]) || DB_VALUE_DOMAIN_TYPE (&binds[k]) == Bound[k])
		  {
		    continue;
		  }
		if (TP_IS_SET_TYPE (Bound[k]))
		  {
		    collection_of (&binds[k], Bound[k], one, c.binds[k].data.set == mixed.data.set ? x : two);
		    continue;
		  }
		ASSERT_EQ (db_value_coerce (&c.binds[k], &binds[k], tp_domain_resolve_default (Bound[k])), NO_ERROR);
	      }
	    ASSERT_TRUE (path.ok ());
	    path.set_binds (binds);
	    same_in (path, staying::passed, true);
	    same_in (path, staying::all, true);
	  }
      }
      ASSERT_EQ (run_sql ("DEALLOCATE PREPARE rc_p").error, NO_ERROR);
    }
}

TEST_F (ConditionsRules, ABindValueIsComparedAsWhatItIs)
{
  // two CHAR are equal without their trailing spaces, a CHAR and a VARCHAR are not; the plan has a CHAR
  size_t rows_equal[2];
  for (DB_TYPE type :
       {
	       DB_TYPE_CHAR, DB_TYPE_VARCHAR
       })
    {
      ASSERT_EQ (run_sql ("PREPARE rc_p FROM 'SELECT i FROM rc_t WHERE c = ?'").error, NO_ERROR);
      {
	row_path path ("rc_t", "EXECUTE rc_p USING 'a'");
	ASSERT_TRUE (path.ok ());
	std::vector<DB_VALUE> binds (1);
	if (type == DB_TYPE_CHAR)
	  {
	    db_make_char (&binds[0], 9, "a        ", 9, LANG_SYS_CODESET, LANG_SYS_COLLATION);
	  }
	else
	  {
	    db_make_varchar (&binds[0], 9, "a        ", 9, LANG_SYS_CODESET, LANG_SYS_COLLATION);
	  }
	path.set_binds (binds);
	rows_equal[type == DB_TYPE_VARCHAR] = path.run (take (200)).rows.size ();
	same_in (path, staying::passed, true);
      }
      ASSERT_EQ (run_sql ("DEALLOCATE PREPARE rc_p").error, NO_ERROR);
    }
  EXPECT_GT (rows_equal[0], rows_equal[1]);
}

TEST_F (ConditionsRules, WhatOtherIssuesBringIsNotNativeAndNoError)
{
  // a conversion or a function in an operand: CBRD-28986
  for (const char *where :
       { "v NOT IN (1, 5)", "v LIKE v || p", "v = ANY s", "i NOT IN (j, v)", "i >= ALL z", "i = ANY x", "en > 'a'", "en = v",
	 "b = f",
	 "i LIKE '1%'", "n + 1 = 2", "UPPER (v) = 'A'"
       })
    {
      const int native = s_native;
      same ("i", where, false);
      EXPECT_EQ (s_native, native) << where;
      EXPECT_EQ (er_errid (), NO_ERROR);
    }
}

TEST_F (ConditionsRules, TheRecursionLimitIsThatOfTheRowPath)
{
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  const int limit = prm_get_integer_value (PRM_ID_MAX_RECURSION_SQL_DEPTH), depth = thread_p->xasl_recursion_depth;
  const std::vector<value_row> rows = rows_of ({ { 1, 2, "ab", "a%" }, { 2, 1, "b", "_" }, { 3, 3, "a", "b" } });
  int errors = 0;
  for (const char *where :
       { "(i + j * i > 1) XOR (NOT (j + 1 > i))", "((i = 1) XOR (j + i > 1)) XOR ((i > j + 1 OR j = 2) XOR i * j > 2)",
	 "(i + j > 2 AND v LIKE p) IS TRUE", "NOT (v RLIKE CASE WHEN i + j > 2 THEN p ELSE v END)",
	 "i + j NOT IN (i, j * 2 + 1)", "i * 2 > ALL {i, j + j * 2}", "NOT (i + 1 = ANY {2, 3})",
	 "EXISTS (SET {i + j * 2})", "NOT (MULTISET {i, j + 1 * i} SUPERSETEQ SET {j})", "(i <=> j + 1) IS NOT FALSE"
       })
    {
      row_path path ("rc_t", std::string ("SELECT i FROM rc_t WHERE ") + where);
      ASSERT_TRUE (path.ok ()) << where;
      expr_rows one (path, "rc_t", 1), many (path, "rc_t", 64);
      ASSERT_TRUE (one.ok () && many.ok ()) << where;
      for (int left = 0; left < 9; left++)
	{
	  thread_p->xasl_recursion_depth = limit - left;
	  const row_outcome want = path.run (rows);
	  for (expr_rows *program :
	       {
		       &one, &many
	       })
	    {
	      thread_p->xasl_recursion_depth = limit - left;
	      compare (program->run (rows), want, std::string (where) + ", " + std::to_string (left) + " left");
	    }
	  errors += want.error == ER_MAX_RECURSION_SQL_DEPTH;
	  thread_p->xasl_recursion_depth = depth;
	}
    }
  EXPECT_GT (errors, 20);
}

namespace
{
  using ConditionsDamage = Conditions;

  // where a program and its literals lie in a plan
  void add_literal (const XASL_PLAN_BLOB *plan, uint32_t type_id, uint32_t ref,
		    std::vector<std::pair<uint32_t, uint32_t>> &places)
  {
    const ROWSET_EXPR_LITERAL *literal = rowset_expr_literal (plan, ref);
    places.emplace_back (ref, (uint32_t) sizeof (ROWSET_EXPR_LITERAL) + literal->size);
    const ROWSET_EXPR_ELEMENT *elements = reinterpret_cast<const ROWSET_EXPR_ELEMENT *> (literal + 1);
    for (uint32_t k = 0; TP_IS_SET_TYPE (type_id) && k < literal->size / sizeof (ROWSET_EXPR_ELEMENT); k++)
      {
	add_literal (plan, elements[k].type_id, elements[k].ref, places);
      }
  }
}

TEST_F (ConditionsDamage, ABrokenRuleIsRefused)
{
  using G = ROWSET_EXPR_PROG *;
  using S = ROWSET_EXPR_STEP *;
  using V = ROWSET_EXPR_VALUE *;
  const auto step_of = [] (G g, S s, ROWSET_EXPR_OP op)
  {
    S at = std::find_if (s, s + g->step_cnt, [&] (const ROWSET_EXPR_STEP &one)
    {
      return one.op == op;
    });
    EXPECT_NE (at, s + g->step_cnt) << op;
    return at;
  };
  const struct
  {
    const char *what;
    const char *where;
    std::function<void (XASL_PLAN_BLOB *, G, S, V)> change;
  } damages[] =
  {
    {
      "a collection with more operands than there are", "SET {i, j} SUBSET SET {j, i}", [&] (XASL_PLAN_BLOB *, G g, S, V)
      {
	g->operand_cnt--;
      }
    },
    {
      "a string of bits that ends behind its bytes", "b = X'aa'", [] (XASL_PLAN_BLOB *p, G g, S, V v)
      {
	for (uint32_t k = 0; k < g->value_cnt; k++)
	  {
	    if (v[k].kind == REX_LITERAL)
	      {
		*reinterpret_cast<uint32_t *> (reinterpret_cast<ROWSET_EXPR_LITERAL *> (reinterpret_cast<char *>
					       (p) + v[k].ref) + 1) += 8;
	      }
	  }
      }
    },
    {
      "an escape that is no string", "v LIKE p ESCAPE '!' AND i = 1", [&] (XASL_PLAN_BLOB *p, G g, S s, V v)
      {
	for (uint32_t k = 0; k < g->value_cnt; k++)
	  {
	    if (v[k].kind == REX_LITERAL && v[k].type_id == DB_TYPE_INTEGER)
	      {
		reinterpret_cast<ROWSET_EXPR_COMPARE *> (reinterpret_cast<char *> (p) + g->compare_off)
		[step_of (g, s, REX_LIKE)->aux].escape = (uint16_t) k;
	      }
	  }
      }
    },
    {
      "a side of XOR that writes the kept rows", "(v = p OR v = 'b') XOR (v = 'c')", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	// the right side of OR and the OR that reads it: all that is read is still computed
	S const either = step_of (g, s, REX_OR);
	const uint16_t from = either->a, kept = step_of (g, s, REX_ROWS_ALL)->a;
	for (S at = s; at < either; at++)
	  {
	    at->dst = at->op == REX_COMPARE && at->dst == from ? kept : at->dst;
	  }
	either->a = kept;
      }
    },
    {
      "the sides of XOR for different rows", "(i > 0) OR ((i = 1) XOR (j = 2))", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	S again = step_of (g, s, REX_ROWS_AGAIN);
	EXPECT_NE (again->rows, 0);
	again->rows = 0;
      }
    },
    {
      "the right side of XOR for other kept rows", "(v = p) XOR (v = 'b')", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	step_of (g, s, REX_ROWS_AGAIN)->a = step_of (g, s, REX_COMPARE)->dst;
      }
    },
    {
      "XOR without a right side", "(i = 1) XOR (j = 2)", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	step_of (g, s, REX_ROWS_AGAIN)->op = REX_ROWS_TRUE;
      }
    },
    {
      "a word that IS does not know", "(i = 1) IS TRUE", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	step_of (g, s, REX_IS)->aux = 77;
      }
    },
    {
      "a relation that SUBSET does not know", "s SUBSET m", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	step_of (g, s, REX_SUBSET)->aux = R_EQ;
      }
    },
    {
      "a regular expression without its object", "v RLIKE p", [&] (XASL_PLAN_BLOB *, G g, S, V)
      {
	g->regex_cnt = 0;
      }
    },
    {
      "a flag that no step has", "v RLIKE p", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	step_of (g, s, REX_RLIKE)->flags = 0x40;
      }
    },
    {
      "two steps with one comparison", "v = p OR v = 'b'", [&] (XASL_PLAN_BLOB *, G g, S s, V)
      {
	for (uint32_t k = 0; k < g->step_cnt; k++)
	  {
	    s[k].aux = s[k].op == REX_COMPARE ? 0 : s[k].aux;
	  }
      }
    },
  };
  for (const auto &damage : damages)
    {
      SCOPED_TRACE (damage.what);
      row_path path ("rc_t", std::string ("SELECT i FROM rc_t WHERE ") + damage.where);
      expr_rows good (path, "rc_t", 66);
      ASSERT_TRUE (good.ok ());
      const XASL_PLAN_BLOB *const plan = good.plan ();
      std::vector<uint64_t> words ((plan->total_bytes + 7) / 8);
      XASL_PLAN_BLOB *const copy = reinterpret_cast<XASL_PLAN_BLOB *> (words.data ());
      std::memcpy (copy, plan, plan->total_bytes);
      EXPECT_EQ (xasl_plan_validate (copy, copy->total_bytes), NO_ERROR);
      G prog = const_cast<G> (rowset_expr_prog (copy, 0));
      damage.change (copy, prog, const_cast<S> (rowset_expr_steps (copy, prog)), const_cast<V> (rowset_expr_values (copy,
		     prog)));
      copy->checksum = xasl_plan_checksum (copy);
      EXPECT_EQ (xasl_plan_validate (copy, copy->total_bytes), ER_QPROC_CORRUPT_PLAN_BLOB);
      er_clear ();
    }
}

TEST_F (ConditionsDamage, WhatIsAcceptedRunsWithoutHarm)
{
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  const std::vector<value_row> rows = take (66);
  int refused = 0, accepted = 0, ran = 0;
  for (const char *where :
       { "((10 / j > i) XOR (i = 1 XOR j = 2)) IS NOT UNKNOWN", "v LIKE p ESCAPE '!' OR p RLIKE v",
	 "10 / j <> ALL {1, 5} OR s SUBSET {i, 2}", "s = ANY {{1}, {2, 1}} XOR EXISTS q",
	 "o IS NULL OR en NOT IN ('a', 'c') OR b IN (X'aa', X'bb01')"
       })
    {
      row_path path ("rc_t", std::string ("SELECT i FROM rc_t WHERE ") + where);
      expr_rows good (path, "rc_t", 66);
      ASSERT_TRUE (good.ok ()) << where;
      (void) good.run (rows);	// the rows are fed from now on
      const XASL_PLAN_BLOB *const plan = good.plan ();
      const ROWSET_EXPR_PROG *const prog = good.prog ();
      std::vector<std::pair<uint32_t, uint32_t>> places =
      {
	{ prog->step_off, (uint32_t) (prog->step_cnt * sizeof (ROWSET_EXPR_STEP)) },
	{ prog->value_off, (uint32_t) (prog->value_cnt * sizeof (ROWSET_EXPR_VALUE)) },
	{ prog->compare_off, (uint32_t) (prog->compare_cnt * sizeof (ROWSET_EXPR_COMPARE)) },
	{ prog->operand_off, (uint32_t) (prog->operand_cnt * sizeof (uint16_t)) },
	{ plan->expr_off, (uint32_t) sizeof (ROWSET_EXPR_PROG) },
      };
      for (uint32_t v = 0; v < prog->value_cnt; v++)
	{
	  const ROWSET_EXPR_VALUE &value = rowset_expr_values (plan, prog)[v];
	  if (value.kind == REX_LITERAL)
	    {
	      add_literal (plan, value.type_id, value.ref, places);
	    }
	}
      std::vector<uint64_t> words ((plan->total_bytes + 7) / 8);
      XASL_PLAN_BLOB *const copy = reinterpret_cast<XASL_PLAN_BLOB *> (words.data ());
      for (const auto &place : places)
	{
	  for (uint32_t at = place.first; at < place.first + place.second; at++)
	    {
	      for (int change :
		   {
			   1, 2, 4, 8, 16, 0x80, 0xff
		   })
		{
		  std::memcpy (copy, plan, plan->total_bytes);
		  reinterpret_cast<unsigned char *> (copy)[at] ^= (unsigned char) change;
		  copy->checksum = xasl_plan_checksum (copy);
		  XASL_PLAN_LINKED *linked = nullptr;
		  if (xasl_plan_validate (copy, copy->total_bytes) != NO_ERROR || xasl_plan_link (copy, &linked) != NO_ERROR)
		    {
		      er_clear ();
		      refused++;
		      continue;
		    }
		  accepted++;
		  QUERY_EXEC_CTX *ctx = nullptr;
		  ASSERT_EQ (qexec_ctx_init (thread_p, 0, copy, linked, &ctx), NO_ERROR);
		  RS_STATUS status = qexec_rs_open (thread_p, ctx, ctx->root) == NO_ERROR ? RS_MORE : RS_ERROR;
		  for (int batch = 0; status == RS_MORE && batch < 3; batch++)
		    {
		      status = qexec_rs_next (thread_p, ctx, ctx->root, 66);
		      ran++;
		    }
		  (void) qexec_rs_close_pass (thread_p, ctx, ctx->root);
		  er_clear ();
		  qexec_ctx_destroy (thread_p, ctx);
		  xasl_plan_unlink (linked);
		}
	    }
	}
    }
  std::printf ("%d changes refused, %d accepted, %d batches\n", refused, accepted, ran);
  EXPECT_GT (refused, accepted);
  EXPECT_GT (ran, 0);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ConditionEnv ());
  return RUN_ALL_TESTS ();
}
