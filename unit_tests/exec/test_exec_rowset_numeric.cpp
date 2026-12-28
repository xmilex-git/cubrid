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
 *
 * NumericStored: the stored form has the bytes that its description says; two values compare by them as numbers, at the end of a
 * memory page too; a batch reads what a row reads; and bytes from outside that are no value are refused.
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

#include <sys/mman.h>

#include "dbtype.h"
#include "error_manager.h"
#include "numeric_opfunc.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "object_representation.h"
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
    if (digits != 0 && !numeric_fits (digits, scale))
      {
	// rounded, or 0; one that is too great gets another scale
	if (numeric_make_float (&v, bytes, scale, is_negative) != NO_ERROR)
	  {
	    er_clear ();
	    return number (digits, digits - NUMERIC_MAX_WHOLE_DIGITS, is_negative);
	  }
	return v;
      }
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
    { "end of the range", 40, false, -90, 170, false }, { "small", 1, false, 0, 1, false },
    { "few digits, the greatest", 2, false, -124, -118, false }, { "tens", 2, false, -9, 0, false },
    { "product around the greatest", 2, false, -65, -58, false },
    { "product around the least", 3, false, 60, 70, false }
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
    int error = NO_ERROR;
    uint32_t error_row = 0;
    explicit result (uint32_t cnt) : room (rowset_num_bytes (cnt) / sizeof (uint64_t) + 9)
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
    rowset_buffer out (out_of ({ DB_TYPE_NUMERIC }, (uint16_t) cnt, 64));
    ROWSET_SLICE *slices = (ROWSET_SLICE *) out.rs ()->cols[0]->data;
    ASSERT_EQ (rowset_num_store (got.num (), &out.rs ()->arena, slices, wanted.data (), cnt), NO_ERROR);
    for (uint32_t r = 0; r < cnt; r++)
      {
	if (wanted[r / 64] >> (r % 64) & 1)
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
	      numbers a (x, cnt, constant == 1), b (y, cnt, constant == 2), c (shapes[pick (0, 14)], cnt, pick (0, 1) == 1);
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
						    cnt, &first.error_row);
		  check (first, one, error_one, wanted, cnt, what);
		  if (HasFatalFailure ())
		    {
		      return;
		    }
		  if (first.error != NO_ERROR)
		    {
		      continue;
		    }
		  second.error = rowset_num_compute (next, first.num (), false, c.num (), c.is_const, second.num (),
						     wanted.data (), cnt, &second.error_row);
		  check (second, two, error_two, wanted, cnt, what + " then " + std::to_string (next));
		  if (HasFatalFailure ())
		    {
		      return;
		    }
		}
	    }
	}
    }
}

// a product that no NUMERIC holds: 0 below the least value, an error above the greatest; a quotient is an error at both ends
TEST (NumericBatch, ResultsOutOfTheRange)
{
  const struct
  {
    ROWSET_NUM_OP op;
    int scale_a, scale_b;
    int error;
    const char *text;
  } cases[] =
  {
    { RNUM_MUL, 65, 65, NO_ERROR, "1E-130" }, { RNUM_MUL, 65, 66, NO_ERROR, "0" }, { RNUM_MUL, 120, 120, NO_ERROR, "0" },
    { RNUM_MUL, -62, -63, NO_ERROR, "1E125" }, { RNUM_MUL, -63, -63, ER_QPROC_OVERFLOW_MULTIPLICATION, "" },
    { RNUM_DIV, 100, -30, NO_ERROR, "1E-130" }, { RNUM_DIV, 100, -31, ER_QPROC_OVERFLOW_DIVISION, "" },
    { RNUM_DIV, -100, 25, NO_ERROR, "1E125" }, { RNUM_DIV, -100, 26, ER_QPROC_OVERFLOW_DIVISION, "" },
  };
  for (const auto &one : cases)
    {
      const std::vector<uint64_t> wanted = some_rows (1, 0);
      numbers a (std::vector<DB_VALUE> { exact (1, one.scale_a) }), b (std::vector<DB_VALUE> { exact (1, one.scale_b) });
      const std::string text = one.text;
      std::vector<DB_VALUE> row (1);
      result r (1);
      a.load (1, wanted);
      b.load (1, wanted);
      EXPECT_EQ (by_row (one.op, a.at (0), b.at (0), &row[0]), one.error) << one.scale_a << " " << one.scale_b;
      r.error = rowset_num_compute (one.op, a.num (), false, b.num (), false, r.num (), wanted.data (), 1, &r.error_row);
      check (r, row, { one.error }, wanted, 1, "scales " + std::to_string (one.scale_a) + " " + std::to_string (one.scale_b));
      if (one.error == NO_ERROR)
	{
	  DB_VALUE expected = text == "0" ? number (0, 0, false) : exact (1, -std::stoi (text.substr (2)));
	  EXPECT_EQ (hex (stored (&row[0])), hex (stored (&expected))) << text;
	}
    }
}

// a zero behind the last decimal of an operand changes nothing, and the last digit is rounded by all that is left
TEST (NumericBatch, AQuotientIsRoundedExactly)
{
  const struct
  {
    const char *a, *b;
    int scale_b;
    const char *text;
  } cases[] =
  {
    { "6275774351946742914581489787217980961099", "3", 1, "20919247839822476381938299290726603203700" },
    { "9671627893521660259098356119286801538978", "9", 1, "10746253215024066954553729021429779487800" },
    { "7236547011710757364397725159307539902647", "3", 1, "24121823372369191214659083864358466342200" },
    { "7456925616475487332208603804108786885566", "3", 1, "24856418721584957774028679347029289618600" },
    { "2", "3", 0, "0.6666666666666666666666666666666666666667" },
    { "10", "3", 0, "3.33333333333333333333333333333333333333" },
    { "1", "700", 0, "0.001428571428571428571428571428571428571429" },
  };
  for (const auto &one : cases)
    {
      for (int zeros = 0; zeros < 3; zeros++)
	{
	  unsigned char a[DB_NUMERIC_BUF_SIZE], b[DB_NUMERIC_BUF_SIZE];
	  bool is_negative;
	  char text[NUMERIC_MAX_STRING_SIZE];
	  DB_VALUE x, y, quotient;
	  numeric_coerce_dec_str_to_num (one.a, a, &is_negative);
	  numeric_coerce_dec_str_to_num ((one.b + std::string (zeros, '0')).c_str (), b, &is_negative);
	  ASSERT_EQ (numeric_make_float (&x, a, 0, false), NO_ERROR);
	  ASSERT_EQ (numeric_make_float (&y, b, one.scale_b + zeros, false), NO_ERROR);
	  ASSERT_EQ (float_numeric_db_value_div (&x, &y, &quotient), NO_ERROR);
	  EXPECT_STREQ (numeric_db_value_print (&quotient, text), one.text) << one.a << " / " << one.b << " " << zeros;
	}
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
		  // the same value on both sides, else two random ones are never equal; it need not be one of b's type
		  b.buffer->rs ()->cols[0]->domain = tp_domain_resolve_default (DB_TYPE_NUMERIC);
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
    return (int) n.num ()->form;
  };
  EXPECT_EQ (form_of (shapes[0]), RNUM_INT64);
  EXPECT_EQ (form_of (shapes[1]), RNUM_INT128);	// 9 pairs; a word holds 8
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
				 &r.error_row),
	     NO_ERROR);
  EXPECT_EQ (r.num ()->form, RNUM_INT128);
  ASSERT_EQ (rowset_num_compute (RNUM_ADD, small.num (), false, small.num (), false, r.num (), wanted.data (), cnt,
				 &r.error_row), NO_ERROR);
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
				    &r.error_row);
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

namespace
{
  struct stored_row
  {
    const char *coefficient;
    int scale;
    const char *bytes;
    const char *text;
  };

  // not made by the engine: from a reference that was written from the description alone
  const stored_row stored_rows[] =
  {
    { "0", 0, "0180", "0" },
    { "0", 2, "0180", "0" },
    { "1", 0, "02c102", "1" },
    { "-1", 0, "033e6466", "-1" },
    { "15", 1, "03c10233", "1.5" },
    { "150", 2, "03c10233", "1.5" },
    { "15000000", 7, "03c10233", "1.5" },
    { "1234", 2, "03c10d23", "12.34" },
    { "-1234", 2, "043e594366", "-12.34" },
    { "10000", 2, "02c202", "100" },
    { "100000000", 2, "02c402", "1000000" },
    { "5", 2, "02c006", "0.05" },
    { "-5", 2, "033f6066", "-0.05" },
    { "9999", 2, "03c16464", "99.99" },
    { "1", 1, "02c00b", "0.1" },
    { "10", 0, "02c10b", "10" },
    { "123", -2, "03c30218", "12300" },
    { "5", 1, "02c033", "0.5" },
    { "99999999999999999999999999999999999999", 0, "14d364646464646464646464646464646464646464", "99999999999999999999999999999999999999" },
    { "-99999999999999999999999999999999999999", 0, "152c0202020202020202020202020202020202020266", "-99999999999999999999999999999999999999" },
    { "9999999999999999999999999999999999999999", 0, "15d46464646464646464646464646464646464646464", "9999999999999999999999999999999999999999" },
    { "-9999999999999999999999999999999999999999", 0, "152b0202020202020202020202020202020202020202", "-9999999999999999999999999999999999999999" },
    { "999999999999999999999999999999999999999", 1, "15d3646464646464646464646464646464646464645b", "99999999999999999999999999999999999999.9" },
    { "-999999999999999999999999999999999999999", 1, "152c020202020202020202020202020202020202020b", "-99999999999999999999999999999999999999.9" },
    { "-999999999999999999999999999999999999999", 0, "152b5c02020202020202020202020202020202020202", "-999999999999999999999999999999999999999" },
    { "100000000000000000000000000000000000000", 0, "02d402", "100000000000000000000000000000000000000" },
    { "1", -120, "02fd02", "1000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000" },
    { "1", -125, "02ff0b", "100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000" },
    { "-1", -125, "03005b66", "-100000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000" },
    { "9999999999999999999999999999999999999999", -86, "15ff6464646464646464646464646464646464646464", "999999999999999999999999999999999999999900000000000000000000000000000000000000000000000000000000000000000000000000000000000000" },
    { "-9999999999999999999999999999999999999999", -86, "15000202020202020202020202020202020202020202", "-999999999999999999999999999999999999999900000000000000000000000000000000000000000000000000000000000000000000000000000000000000" },
    { "1", 126, "028202", "0.000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001" },
    { "1", 130, "028002", "0.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001" },
    { "-1", 130, "037f6466", "-0.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001" },
    { "15", 131, "03800233", "0.00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000015" },
  };

  DB_VALUE number_of (const char *text, int scale)
  {
    unsigned char bytes[DB_NUMERIC_BUF_SIZE];
    bool is_negative;
    DB_VALUE v;
    const int digits = (int) strlen (text) - (text[0] == '-');
    numeric_coerce_dec_str_to_num (text[0] == '-' ? text + 1 : text, bytes, &is_negative);
    db_make_numeric (&v, bytes, digits, scale, DB_NUMERIC_BUF_SIZE, text[0] == '-', digits, true);
    return v;
  }

  std::string key_bytes (DB_VALUE *v)
  {
    char room[64];
    OR_BUF buf;
    or_init (&buf, room, sizeof (room));
    EXPECT_EQ (tp_Numeric.index_writeval (&buf, v), NO_ERROR);
    return std::string (room, buf.ptr - room);
  }

  // bytes that end with a memory page behind which nothing can be read
  class page_end
  {
    public:
      page_end () : m_pages ((char *) mmap (nullptr, 2 * SIZE, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0))
      {
	EXPECT_NE ((void *) m_pages, MAP_FAILED);
	EXPECT_EQ (mprotect (m_pages + SIZE, SIZE, PROT_NONE), 0);
      }
      ~page_end ()
      {
	munmap (m_pages, 2 * SIZE);
      }
      const char *put (const std::string &bytes)
      {
	return (const char *) memcpy (m_pages + SIZE - bytes.size (), bytes.data (), bytes.size ());
      }
    private:
      static const size_t SIZE = 4096;
      char *m_pages;
  };

  int sign_of (int c)
  {
    return (c > 0) - (c < 0);
  }
}

TEST (NumericStored, TheBytesOfTheBorders)
{
  for (const stored_row &row : stored_rows)
    {
      DB_VALUE v = number_of (row.coefficient, row.scale);
      const std::string bytes = key_bytes (&v);
      const unsigned char *disk = (const unsigned char *) bytes.data ();
      char text[NUMERIC_MAX_STRING_SIZE];
      DB_VALUE back;
      OR_BUF buf;

      EXPECT_EQ (hex (bytes), row.bytes) << row.coefficient << " scale " << row.scale;
      EXPECT_EQ (numeric_disk_size (disk), (int) bytes.size ());
      EXPECT_TRUE (numeric_disk_is_sound (disk, (uint32_t) bytes.size ()));
      EXPECT_STREQ (numeric_db_value_print (&v, text), row.text);
      or_init (&buf, (char *) bytes.data (), (int) bytes.size ());
      ASSERT_EQ (tp_Numeric.index_readval (&buf, &back, tp_domain_resolve_default (DB_TYPE_NUMERIC), (int) bytes.size (), true,
					   nullptr, 0), NO_ERROR);
      EXPECT_STREQ (numeric_db_value_print (&back, text), row.text);
      EXPECT_EQ (hex (key_bytes (&back)), row.bytes);
    }
}

TEST (NumericStored, TwoValuesCompareAsNumbers)
{
  page_end end_a, end_b;
  for (int i = 0; i < 60000; i++)
    {
      const shape &s = shapes[pick (0, 14)];
      const int digits = pick (0, s.digits), scale = pick (s.low_scale, s.high_scale), up = pick (0, 5);
      DB_VALUE a = number (digits, scale, pick (0, 1) == 1), b = number (pick (0, s.digits), pick (s.low_scale, s.high_scale), pick (0, 1) == 1);
      if (pick (0, 2) == 0 && digits != 0 && numeric_fits (digits, scale) && numeric_fits (digits + up, scale + up))
	{
	  // the same value with more zeros
	  unsigned char bytes[DB_NUMERIC_BUF_SIZE];
	  memcpy (bytes, db_get_numeric (&a), sizeof (bytes));	// not rounded, so it has the digits asked for
	  for (int n = 0; n < up; n++)
	    {
	      for (int at = DB_NUMERIC_BUF_SIZE - 1, carry = 0; at >= 0; at--)
		{
		  carry += bytes[at] * 10;
		  bytes[at] = (unsigned char) carry;
		  carry >>= 8;
		}
	    }
	  db_make_numeric (&b, bytes, digits == 0 ? 1 : digits + up, scale + up, DB_NUMERIC_BUF_SIZE,
			   DB_VALUE_NUMERIC_IS_VALUE_NEGATIVE (&a), digits == 0 ? 1 : digits + up, true);
	}
      DB_VALUE answer;
      ASSERT_EQ (numeric_db_value_compare (&a, &b, &answer), NO_ERROR);
      const int expected = sign_of (db_get_int (&answer));
      const std::string x = key_bytes (&a), y = key_bytes (&b);
      ASSERT_EQ (numeric_disk_compare ((const unsigned char *) end_a.put (x), (const unsigned char *) end_b.put (y)), expected)
	  << hex (x) << " " << hex (y);
      const std::string p = x + std::string (32, (char) pick (0, 255)), q = y + std::string (32, (char) pick (0, 255));
      ASSERT_EQ (numeric_disk_compare ((const unsigned char *) p.data (), (const unsigned char *) q.data ()), expected)
	  << hex (x) << " " << hex (y);
      ASSERT_EQ (x == y, expected == 0) << hex (x) << " " << hex (y);
    }
}

TEST (NumericStored, ABatchReadsWhatARowReads)
{
  page_end last;
  for (int round = 0; round < 3000; round++)
    {
      const int precision = pick (1, 38), scale = pick (0, 3) == 0 ? pick (0, precision) : pick (0, std::min (precision, 7));
      const uint32_t cnt = (uint32_t) pick (1, 130);
      const int most = pick (0, 2) == 0 ? precision : pick (1, precision), signs = pick (0, 2);
      std::vector<DB_VALUE> values;
      for (uint32_t r = 0; r < cnt; r++)
	{
	  values.push_back (number (pick (0, most), scale, signs == 0 ? false : signs == 1 ? pick (0, 1) == 1 : true));
	}
      numbers column (values);
      ROWSET_COL *col = column.buffer->rs ()->cols[0];
      ROWSET_SLICE *slices = (ROWSET_SLICE *) col->data;
      col->domain = tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, precision, scale, nullptr, 0);
      const uint32_t at_end = (uint32_t) pick (0, (int) cnt - 1);
      slices[at_end].ptr = last.put (key_bytes (&values[at_end]));

      const std::vector<uint64_t> wanted = some_rows (cnt, pick (0, 2) * 3);
      column.load (cnt, wanted);
      EXPECT_EQ (column.num ()->scale, scale);
      rowset_buffer out (out_of ({ DB_TYPE_NUMERIC }, (uint16_t) cnt, 64));
      ROWSET_SLICE *made = (ROWSET_SLICE *) out.rs ()->cols[0]->data;
      ASSERT_EQ (rowset_num_store (column.num (), &out.rs ()->arena, made, wanted.data (), cnt), NO_ERROR);
      const int up = pick (0, 38 - precision);
      const bool is_wide = precision + up > 18;
      std::vector<__int128> scaled (cnt);
      ASSERT_TRUE (rowset_num_load_scaled (col, scale + up, is_wide, wanted.data (), cnt, scaled.data ()));
      for (uint32_t r = 0; r < cnt; r++)
	{
	  if ((wanted[r / 64] >> (r % 64) & 1) == 0)
	    {
	      continue;
	    }
	  ASSERT_EQ (hex (std::string (made[r].ptr, made[r].len)), hex (key_bytes (&values[r])))
	      << "(" << precision << "," << scale << ") row " << r;
	  unsigned __int128 coefficient;
	  int own_scale;
	  bool is_negative;
	  ASSERT_TRUE (rowset_num_stored_integer ((const unsigned char *) slices[r].ptr, &coefficient, &own_scale, &is_negative));
	  ASSERT_TRUE (numeric_u128_to_scale (&coefficient, own_scale, scale + up));
	  const __int128 got = is_wide ? scaled[r] : ((const int64_t *) scaled.data ())[r];
	  ASSERT_TRUE (got == (is_negative ? -(__int128) coefficient : (__int128) coefficient))
	      << "(" << precision << "," << scale << ") to " << scale + up << " row " << r << " " << hex (key_bytes (&values[r]));
	}
      rowset_reset (out.rs ());
    }
}

TEST (NumericStored, BytesThatAreNoValueAreRefused)
{
  const std::string bad[] = { std::string (), std::string (1, '\x01'), std::string ("\x00\x80", 2), std::string ("\x01\xc1", 2),
			      std::string ("\x01\x3e", 2), std::string ("\x02\xc1\x00", 3), std::string ("\x02\xc1\x01", 3),
			      std::string ("\x02\xc1\x65", 3), std::string ("\x03\xc1\x02\x01", 4), std::string ("\x02\x3e\x64", 3),
			      std::string ("\x03\x3e\x64\x65", 4), std::string ("\x03\xc1\x02", 3), std::string ("\x02\x3e\x66", 3),
			      std::string ("\x22\xc1\x02", 3), std::string ("\x16\xd4", 2) + std::string (21, '\x02'),
			      std::string ("\x16\x2b", 2) + std::string (20, '\x02') + "\x66"
			    };
  for (const std::string &bytes : bad)
    {
      EXPECT_FALSE (numeric_disk_is_sound ((const unsigned char *) bytes.data (), (uint32_t) bytes.size ())) << hex (bytes);
    }
  page_end last;
  for (int i = 0; i < 200000; i++)
    {
      DB_VALUE v = number (pick (0, 40), pick (-90, 168), pick (0, 1) == 1);
      std::string bytes = key_bytes (&v);
      bytes[pick (0, (int) bytes.size () - 1)] = (char) pick (0, 255);
      bytes.resize ((size_t) pick (1, (int) bytes.size ()));
      (void) numeric_disk_is_sound ((const unsigned char *) last.put (bytes), (uint32_t) bytes.size ());
    }
}
