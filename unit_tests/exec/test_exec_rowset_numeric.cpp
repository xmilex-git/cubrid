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
 * test_exec_rowset_numeric.cpp - NUMERIC arithmetic over a batch answers as the row path (CBRD-28986)
 *
 * NumericBatch: a op b, and (a op b) op c without the stored form between, give for every row the bytes of what
 * float_numeric_db_value_add () and its kind give, with their scale, and the first row with an error is theirs. The values lie
 * at the borders of 64 and 128 bits and of 40 digits, with one scale and with a scale for each row. EXEC_NUM_SEED: other values.
 */

#include "gtest/gtest.h"

#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "dbtype.h"
#include "error_manager.h"
#include "numeric_opfunc.h"
#include "object_domain.h"
#include "rowset_numeric.h"

using namespace exec_test;

namespace
{
  const ROWSET_NUM_OP every_op[] = { RNUM_ADD, RNUM_SUB, RNUM_MUL, RNUM_DIV };

  std::mt19937 &random_engine ()
  {
    static std::mt19937 engine (std::getenv ("EXEC_NUM_SEED") != nullptr
				? (unsigned) std::atoi (std::getenv ("EXEC_NUM_SEED")) : 28986);
    return engine;
  }

  int pick (int low, int high)
  {
    return std::uniform_int_distribution<int> (low, high) (random_engine ());
  }

  // a value of exactly that many digits; one in five is the least or the greatest of them
  DB_VALUE number (int digits, int scale, bool is_negative)
  {
    unsigned char bytes[DB_NUMERIC_BUF_SIZE] = { 0 };
    const int kind = pick (0, 9);
    for (int i = 0; i < digits; i++)
      {
	int carry = kind == 0 ? 9 : kind == 1 ? (i == 0 ? 1 : 0) : pick (i == 0 ? 1 : 0, 9);
	for (int b = DB_NUMERIC_BUF_SIZE - 1; b >= 0; b--)
	  {
	    carry += bytes[b] * 10;
	    bytes[b] = (unsigned char) carry;
	    carry >>= 8;
	  }
      }
    DB_VALUE v;
    db_make_numeric (&v, bytes, digits == 0 ? 1 : digits, scale, DB_NUMERIC_BUF_SIZE, digits != 0 && is_negative,
		     digits == 0 ? 1 : digits, true);
    return v;
  }

  // coefficient * 10 ^ -scale
  DB_VALUE exact (unsigned char coefficient, int scale)
  {
    unsigned char bytes[DB_NUMERIC_BUF_SIZE] = { 0 };
    const int digits = coefficient >= 100 ? 3 : coefficient >= 10 ? 2 : 1;
    DB_VALUE v;
    bytes[DB_NUMERIC_BUF_SIZE - 1] = coefficient;
    db_make_numeric (&v, bytes, digits, scale, DB_NUMERIC_BUF_SIZE, false, digits, true);
    return v;
  }

  struct shape
  {
    const char *name;
    int digits;			// the most; the values have from 0 to so many, or all of them the most
    bool all_most;
    int low_scale, high_scale;
    bool is_fixed;		// a column NUMERIC (p, s)
  };

  const shape shapes[] =
  {
    { "money", 9, false, 2, 2, true }, { "int64 border", 18, true, 4, 4, true }, { "19 digits", 19, true, 0, 0, true },
    { "int128 border", 38, true, 6, 6, true }, { "40 digits", 40, true, 0, 0, false }, { "mixed", 6, false, 0, 4, false },
    { "mixed wide", 15, false, 0, 9, false }, { "mixed 38", 38, false, -3, 12, false }, { "far", 12, false, -40, 60, false },
    { "end of the scales", 40, false, -214, 252, false }, { "small", 1, false, 0, 1, false },
    { "few digits, least scales", 2, false, -213, -205, false }, { "tens", 2, false, -9, 0, false },
    { "product around the least scale", 2, false, -115, -100, false }
  };

  struct numbers
  {
    std::vector<DB_VALUE> values;	// a row each; a constant has one
    std::unique_ptr<rowset_buffer> buffer;
    std::vector<uint64_t> room;
    bool is_const;

    numbers (const shape &s, uint32_t cnt, bool constant) : is_const (constant)
    {
      for (uint32_t r = 0; r < (constant ? 1 : cnt); r++)
	{
	  values.push_back (number (s.all_most ? s.digits : pick (0, s.digits), pick (s.low_scale, s.high_scale),
				    pick (0, 1) == 1));
	}
      fill (cnt, s.is_fixed && s.digits < DB_DEFAULT_NUMERIC_PRECISION
	    ? tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, s.digits, s.low_scale, nullptr, 0)
	    : tp_domain_resolve_default (DB_TYPE_NUMERIC));
    }

    explicit numbers (std::vector<DB_VALUE> rows) : values (std::move (rows)), is_const (false)
    {
      fill ((uint32_t) values.size (), tp_domain_resolve_default (DB_TYPE_NUMERIC));
    }

    void fill (uint32_t cnt, TP_DOMAIN *domain)
    {
      buffer.reset (new rowset_buffer (out_of ({ DB_TYPE_NUMERIC }, (uint16_t) cnt, (uint32_t) values.size () * 24 + 64)));
      ROWSET *rs = buffer->rs ();
      ROWSET_COL *col = rs->cols[0];
      col->domain = domain;
      for (uint32_t r = 0; r < values.size (); r++)
	{
	  const uint32_t size = rowset_packed_size (&values[r]);
	  char *bytes = (char *) rowset_arena_alloc (&rs->arena, size);
	  EXPECT_EQ (rowset_pack_dbval (&values[r], bytes, size, (ROWSET_SLICE *) col->data + r), NO_ERROR);
	}
      room.resize (rowset_num_bytes (cnt) / sizeof (uint64_t) + 9);
    }

    ROWSET_NUM *num ()
    {
      return (ROWSET_NUM *) (((uintptr_t) room.data () + 63) / 64 * 64);
    }

    void load (uint32_t cnt, const std::vector<uint64_t> &wanted)
    {
      const uint64_t first = 1;
      num ()->cap = cnt;
      rowset_num_load (num (), buffer->rs ()->cols[0], is_const ? &first : wanted.data (), is_const ? 1 : cnt);
    }

    const DB_VALUE *at (uint32_t row) const
    {
      return &values[is_const ? 0 : row];
    }
  };

  int by_row (ROWSET_NUM_OP op, const DB_VALUE *a, const DB_VALUE *b, DB_VALUE *out)
  {
    static const int errors[] = { ER_QPROC_OVERFLOW_ADDITION, ER_QPROC_OVERFLOW_SUBTRACTION,
				  ER_QPROC_OVERFLOW_MULTIPLICATION, ER_QPROC_OVERFLOW_DIVISION
				};
    if (op == RNUM_DIV && numeric_db_value_is_zero (b))
      {
	return ER_QPROC_ZERO_DIVIDE;
      }
    const int error = op == RNUM_ADD ? float_numeric_db_value_add (a, b, out)
		      : op == RNUM_SUB ? float_numeric_db_value_sub (a, b, out)
		      : op == RNUM_MUL ? float_numeric_db_value_mul (a, b, out) : float_numeric_db_value_div (a, b, out);
    er_clear ();
    return error == NO_ERROR ? NO_ERROR : errors[op];
  }

  std::string stored (const DB_VALUE *v)
  {
    char bytes[32];
    ROWSET_SLICE slice;
    EXPECT_EQ (rowset_pack_dbval (v, bytes, rowset_packed_size (v), &slice), NO_ERROR);
    return std::string (slice.ptr, slice.len);
  }

  std::string hex (const std::string &bytes)
  {
    std::string out;
    char two[4];
    for (unsigned char c : bytes)
      {
	snprintf (two, sizeof (two), "%02x", c);
	out += two;
      }
    return out;
  }

  std::vector<uint64_t> some_rows (uint32_t cnt, int one_in)
  {
    std::vector<uint64_t> wanted ((cnt + 63) / 64, 0);
    for (uint32_t r = 0; r < cnt; r++)
      {
	wanted[r / 64] |= (uint64_t) (one_in == 0 || pick (0, one_in) != 0) << (r % 64);
      }
    return wanted;
  }

  struct result
  {
    std::vector<uint64_t> room;
    std::vector<uint64_t> nulls;
    int error = NO_ERROR;
    uint32_t error_row = 0;
    explicit result (uint32_t cnt) : room (rowset_num_bytes (cnt) / sizeof (uint64_t) + 9), nulls ((cnt + 63) / 64, 0)
    {
      num ()->cap = cnt;
    }
    ROWSET_NUM *num ()
    {
      return (ROWSET_NUM *) (((uintptr_t) room.data () + 63) / 64 * 64);
    }
  };

  // the batch's result against expected, a value for each row; the first error of expected is that of the batch
  void check (result &got, const std::vector<DB_VALUE> &expected, const std::vector<int> &errors,
	      const std::vector<uint64_t> &wanted, uint32_t cnt, const std::string &what)
  {
    uint32_t first = 0;
    while (first < cnt && ((wanted[first / 64] >> (first % 64) & 1) == 0 || errors[first] == NO_ERROR))
      {
	first++;
      }
    if (first < cnt)
      {
	ASSERT_EQ (got.error, errors[first]) << what;
	ASSERT_EQ (got.error_row, first) << what;
	return;
      }
    ASSERT_EQ (got.error, NO_ERROR) << what << " row " << got.error_row;
    std::vector<uint64_t> filled = wanted;
    for (uint32_t r = 0; r < cnt; r++)
      {
	const uint64_t bit = (uint64_t) 1 << (r % 64);
	if (wanted[r / 64] & bit)
	  {
	    ASSERT_EQ ((got.nulls[r / 64] & bit) != 0, (bool) DB_IS_NULL (&expected[r])) << what << " row " << r;
	  }
	filled[r / 64] &= ~ (got.nulls[r / 64] & bit);
      }
    rowset_buffer out (out_of ({ DB_TYPE_NUMERIC }, (uint16_t) cnt, 64));
    ROWSET_SLICE *slices = (ROWSET_SLICE *) out.rs ()->cols[0]->data;
    ASSERT_EQ (rowset_num_store (got.num (), &out.rs ()->arena, slices, filled.data (), cnt), NO_ERROR);
    for (uint32_t r = 0; r < cnt; r++)
      {
	if (filled[r / 64] >> (r % 64) & 1)
	  {
	    ASSERT_EQ (hex (std::string (slices[r].ptr, slices[r].len)), hex (stored (&expected[r]))) << what << " row " << r;
	  }
      }
    rowset_reset (out.rs ());
  }
}

TEST (NumericBatch, AnswersAsTheRowPath)
{
  for (const shape &x : shapes)
    {
      for (const shape &y : shapes)
	{
	  for (int constant = 0; constant < 3; constant++)
	    {
	      const uint32_t cnt = constant == 0 ? 130 : 65;
	      numbers a (x, cnt, constant == 1), b (y, cnt, constant == 2), c (shapes[pick (0, 13)], cnt, pick (0, 1) == 1);
	      const std::vector<uint64_t> wanted = some_rows (cnt, pick (0, 2) * 3);
	      a.load (cnt, wanted);
	      b.load (cnt, wanted);
	      c.load (cnt, wanted);
	      for (ROWSET_NUM_OP op : every_op)
		{
		  const std::string what = std::string (x.name) + " op " + std::to_string (op) + " " + y.name + " const "
					   + std::to_string (constant);
		  std::vector<DB_VALUE> one (cnt), two (cnt);
		  std::vector<int> error_one (cnt), error_two (cnt);
		  const ROWSET_NUM_OP next = every_op[pick (0, 3)];
		  for (uint32_t r = 0; r < cnt; r++)
		    {
		      error_one[r] = by_row (op, a.at (r), b.at (r), &one[r]);
		      error_two[r] = error_one[r] != NO_ERROR ? NO_ERROR : by_row (next, &one[r], c.at (r), &two[r]);
		    }
		  result first (cnt), second (cnt);
		  first.error = rowset_num_compute (op, a.num (), a.is_const, b.num (), b.is_const, first.num (), wanted.data (),
						    cnt, first.nulls.data (), &first.error_row);
		  check (first, one, error_one, wanted, cnt, what);
		  if (HasFatalFailure ())
		    {
		      return;
		    }
		  if (first.error != NO_ERROR)
		    {
		      continue;
		    }
		  std::vector<uint64_t> rows = wanted;
		  for (size_t w = 0; w < rows.size (); w++)
		    {
		      rows[w] &= ~first.nulls[w];
		    }
		  second.error = rowset_num_compute (next, first.num (), false, c.num (), c.is_const, second.num (),
						     rows.data (), cnt, second.nulls.data (), &second.error_row);
		  check (second, two, error_two, rows, cnt, what + " then " + std::to_string (next));
		  if (HasFatalFailure ())
		    {
		      return;
		    }
		}
	    }
	}
    }
}

// what one integer for a value with one scale for all cannot say
TEST (NumericBatch, ProductsAtTheBordersOfTheScales)
{
  const struct
  {
    const char *what;
    std::vector<DB_VALUE> a, b, c;
    ROWSET_NUM_OP next;
    bool first_is_null;
  } cases[] =
  {
    // 0 has the scale 0, above that of the batch; then 0 - 7000 has it too
    {
      "a product that is 0", { exact (5, -20), exact (3, -20) }, { exact (0, 0), exact (2, 0) }, { exact (7, -3), exact (7, -3) },
      RNUM_SUB, false
    },
    // the scale of the batch is -200, that of the first row -220
    {
      "one row below the least scale", { exact (1, -110), exact (1, -100) }, { exact (1, -110), exact (1, -100) },
      { exact (2, 0), exact (2, 0) }, RNUM_MUL, true
    },
  };
  for (const auto &one : cases)
    {
      const uint32_t cnt = (uint32_t) one.a.size ();
      const std::vector<uint64_t> wanted = some_rows (cnt, 0);
      numbers a (one.a), b (one.b), c (one.c);
      a.load (cnt, wanted);
      b.load (cnt, wanted);
      c.load (cnt, wanted);
      std::vector<DB_VALUE> product (cnt), last (cnt);
      std::vector<int> error_one (cnt), error_two (cnt);
      for (uint32_t r = 0; r < cnt; r++)
	{
	  error_one[r] = by_row (RNUM_MUL, a.at (r), b.at (r), &product[r]);
	  error_two[r] = by_row (one.next, &product[r], c.at (r), &last[r]);
	}
      ASSERT_EQ ((bool) DB_IS_NULL (&product[0]), one.first_is_null) << one.what;
      result first (cnt), second (cnt);
      first.error = rowset_num_compute (RNUM_MUL, a.num (), false, b.num (), false, first.num (), wanted.data (), cnt,
					first.nulls.data (), &first.error_row);
      check (first, product, error_one, wanted, cnt, one.what);
      const std::vector<uint64_t> rows = { wanted[0] & ~first.nulls[0] };
      second.error = rowset_num_compute (one.next, first.num (), false, c.num (), false, second.num (), rows.data (), cnt,
					 second.nulls.data (), &second.error_row);
      check (second, last, error_two, rows, cnt, one.what);
    }
}

TEST (NumericBatch, ComparesAsTheRowPath)
{
  for (const shape &x : shapes)
    {
      for (const shape &y : shapes)
	{
	  for (int constant = 0; constant < 3; constant++)
	    {
	      const uint32_t cnt = 130;
	      numbers a (x, cnt, constant == 1), b (y, cnt, constant == 2);
	      const std::vector<uint64_t> wanted = some_rows (cnt, pick (0, 2) * 3);
	      std::vector<uint64_t> less (wanted.size ()), equal (wanted.size ());
	      for (uint32_t r = 0; constant == 0 && r < cnt; r += 5)
		{
		  // the same value on both sides, else two random ones are never equal
		  b.values[r] = a.values[r];
		  ((ROWSET_SLICE *) b.buffer->rs ()->cols[0]->data)[r] = ((ROWSET_SLICE *) a.buffer->rs ()->cols[0]->data)[r];
		}
	      a.load (cnt, wanted);
	      b.load (cnt, wanted);
	      rowset_num_compare (a.num (), a.is_const, b.num (), b.is_const, less.data (), equal.data (), wanted.data (), cnt);
	      for (uint32_t r = 0; r < cnt; r++)
		{
		  DB_VALUE order;
		  if ((wanted[r / 64] >> (r % 64) & 1) == 0)
		    {
		      continue;
		    }
		  ASSERT_EQ (numeric_db_value_compare (a.at (r), b.at (r), &order), NO_ERROR);
		  ASSERT_EQ (less[r / 64] >> (r % 64) & 1, (uint64_t) (db_get_int (&order) < 0)) << x.name << " " << y.name << " " << r;
		  ASSERT_EQ (equal[r / 64] >> (r % 64) & 1, (uint64_t) (db_get_int (&order) == 0))
		      << x.name << " " << y.name << " " << r;
		}
	    }
	}
    }
}

TEST (NumericBatch, TheFormIsTheNarrowestThatHoldsTheBatch)
{
  const uint32_t cnt = 100;
  const std::vector<uint64_t> wanted = some_rows (cnt, 0);
  const auto form_of = [&] (const shape &s)
  {
    numbers n (s, cnt, false);
    n.load (cnt, wanted);
    EXPECT_FALSE (s.is_fixed && n.num ()->is_mixed) << s.name << ": a column with one scale";
    return (int) n.num ()->form;
  };
  EXPECT_EQ (form_of (shapes[0]), RNUM_INT64);
  EXPECT_EQ (form_of (shapes[1]), RNUM_INT64);
  EXPECT_EQ (form_of (shapes[2]), RNUM_INT128);
  EXPECT_EQ (form_of (shapes[3]), RNUM_INT128);
  EXPECT_EQ (form_of (shapes[4]), RNUM_RAW);
  EXPECT_EQ (form_of (shapes[5]), RNUM_INT64);
  // 19 digits do not fit; the next batch starts from the narrowest again
  numbers a (shapes[1], cnt, false), small (shapes[0], cnt, false);
  result r (cnt);
  a.load (cnt, wanted);
  small.load (cnt, wanted);
  ASSERT_EQ (rowset_num_compute (RNUM_MUL, a.num (), false, a.num (), false, r.num (), wanted.data (), cnt,
				 r.nulls.data (), &r.error_row),
	     NO_ERROR);
  EXPECT_EQ (r.num ()->form, RNUM_INT128);
  ASSERT_EQ (rowset_num_compute (RNUM_ADD, small.num (), false, small.num (), false, r.num (), wanted.data (), cnt,
				 r.nulls.data (), &r.error_row), NO_ERROR);
  EXPECT_EQ (r.num ()->form, RNUM_INT64);
}

TEST (NumericBatch, AnIntegerColumnIsANumberOfScaleZero)
{
  const uint32_t cnt = 70;
  const std::vector<uint64_t> wanted = some_rows (cnt, 0);
  numbers b (shapes[5], cnt, false);
  b.load (cnt, wanted);
  rowset_buffer ints (out_of ({ DB_TYPE_SHORT, DB_TYPE_INTEGER, DB_TYPE_BIGINT }, cnt));
  for (int c = 0; c < 3; c++)
    {
      ROWSET_COL *col = ints.rs ()->cols[c];
      std::vector<DB_VALUE> expected (cnt);
      std::vector<int> errors (cnt, NO_ERROR);
      for (uint32_t r = 0; r < cnt; r++)
	{
	  const DB_BIGINT v = r == 0 ? (c == 0 ? SHRT_MIN : c == 1 ? INT_MIN : LLONG_MIN) : pick (-30000, 30000);
	  if (c == 0)
	    {
	      ((short *) col->data)[r] = (short) v;
	    }
	  else if (c == 1)
	    {
	      ((int *) col->data)[r] = (int) v;
	    }
	  else
	    {
	      ((DB_BIGINT *) col->data)[r] = v;
	    }
	  DB_VALUE as_numeric;
	  unsigned char room[DB_NUMERIC_BUF_SIZE];
	  int precision, scale;
	  bool is_negative;
	  numeric_coerce_bigint_to_num (v, room, &is_negative);
	  precision = numeric_get_precision_digits (room);
	  scale = 0;
	  db_make_numeric (&as_numeric, room, precision, scale, DB_NUMERIC_BUF_SIZE, is_negative, precision, true);
	  errors[r] = by_row (RNUM_MUL, &as_numeric, b.at (r), &expected[r]);
	}
      result a (cnt), r (cnt);
      rowset_num_load (a.num (), col, wanted.data (), cnt);
      r.error = rowset_num_compute (RNUM_MUL, a.num (), false, b.num (), false, r.num (), wanted.data (), cnt,
				    r.nulls.data (), &r.error_row);
      check (r, expected, errors, wanted, cnt, "integers " + std::to_string (c));
    }
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ("execdb"));
  return RUN_ALL_TESTS ();
}
