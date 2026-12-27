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
 * rowset_expr_arith.c - + - * / of a program, and a number as one of a wider type (CBRD-28933)
 */

#include "rowset_expr_loops.h"
#include "rowset_numeric.h"
#include "rowset_type.h"

#include <assert.h>
#include <float.h>
#include <limits>
#include <math.h>

#include "error_manager.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

static int
rex_numbers_load (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const from = x->vals[step->a];
  ROWSET_COL *const to = x->vals[step->dst];
  uint64_t wanted[ROWSET_MASK_WORDS];
  const uint32_t cnt = rex_rows_with (x, from, from, rows, rex_is_const_col (from), wanted, to->null_bits);

  assert (rex_is_const_col (from) == rex_is_const_col (to));
  rowset_num_load ((ROWSET_NUM *) to->data, from, wanted, cnt);
  return NO_ERROR;
}

static int
rex_numbers_store (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const from = x->vals[step->a];
  ROWSET_COL *const to = x->vals[step->dst];
  uint64_t wanted[ROWSET_MASK_WORDS];
  const uint32_t cnt = rex_rows_with (x, from, from, rows, rex_is_const_col (from), wanted, to->null_bits);

  assert (rex_is_const_col (from) == rex_is_const_col (to));
  return rowset_num_store ((const ROWSET_NUM *) from->data, rex_arena_of (x, to), (ROWSET_SLICE *) to->data, wanted,
			   cnt);
}

/* *INDENT-OFF* */
template <ROWSET_NUM_OP OP>
static int
rex_numbers_compute (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  ROWSET_COL *const to = x->vals[step->dst];
  uint64_t wanted[ROWSET_MASK_WORDS];
  const uint32_t cnt = rex_rows_with (x, a, b, rows, rex_is_const_col (to), wanted, to->null_bits);
  uint32_t row = 0;
  const int error = rowset_num_compute (OP, (const ROWSET_NUM *) a->data, rex_is_const_col (a),
					(const ROWSET_NUM *) b->data, rex_is_const_col (b), (ROWSET_NUM *) to->data,
					wanted, cnt, to->null_bits, &row);

  return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR
    : rowset_expr_row_error (x, rex_is_const_col (to) ? rex_first_active (rows) : row, error);
}
/* *INDENT-ON* */

/* *INDENT-OFF* */
template <typename FROM, typename TO>
static int
rex_widen_cells (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK *)
{
  const ROWSET_COL *const from = x->vals[step->a];
  ROWSET_COL *const to = x->vals[step->dst];
  const FROM *const __restrict a = (const FROM *) from->data;
  TO *const __restrict d = (TO *) to->data;
  const uint32_t mask = rex_cell_mask (from), words = rex_words (x), cnt = x->cnt;
  uint32_t w, row;

  for (w = 0; w < words; w++)
    {
      to->null_bits[w] = rex_null_word (from, w);
    }
  for (row = 0; row < cnt; row++)
    {
      d[row] = (TO) a[row & mask];
    }
  return NO_ERROR;
}

template <typename FROM, typename TO>
static int
rex_widen_cells_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const ROWSET_COL *const from = x->vals[step->a];
  ROWSET_COL *const to = x->vals[step->dst];

  to->null_bits[0] = from->null_bits[0] & 1;
  *(TO *) to->data = (TO) *(const FROM *) from->data;
  return NO_ERROR;
}

/* from one number to another; rowset_expr_widens () says which are asked for */
ROWSET_EXPR_LOOPS
rex_widen_loops (int from, int to)
{
  if (from == ROWSET_TYPE_NUMBERS || to == ROWSET_TYPE_NUMBERS)
    {
      return { to == ROWSET_TYPE_NUMBERS ? rex_numbers_load : rex_numbers_store, rowset_expr_row_by_batch };
    }
  return rowset_visit_type (from, [to] (auto from_type)
    {
      return rowset_visit_type (to, [from_type] (auto to_type) -> ROWSET_EXPR_LOOPS
	{
	  typedef decltype (from_type) FROM;
	  typedef decltype (to_type) TO;

	  if constexpr (rowset_type_widens<FROM, TO> ())
	    {
	      return { rex_widen_cells<typename FROM::cell, typename TO::cell>,
		       rex_widen_cells_row<typename FROM::cell, typename TO::cell> };
	    }
	  return { rex_no_step, rowset_expr_row_by_batch };
	});
    });
}

/* a value that is out of its type */
template <typename CELL>
REX_INLINE bool
rex_is_out_of_type (CELL value)
{
  if constexpr (std::is_same<CELL, float>::value)
    {
      return OR_CHECK_FLOAT_OVERFLOW (value);
    }
  return OR_CHECK_DOUBLE_OVERFLOW (value);
}

/* compute (): true when the result is out of its type. mirrored: what gives of (b, a) what this one gives of (a, b) */
struct rex_add
{
  typedef rex_add mirrored;

  static constexpr int error = ER_QPROC_OVERFLOW_ADDITION;
  static constexpr ROWSET_NUM_OP num_op = RNUM_ADD;

  template <typename CELL>
  static inline bool compute (CELL a, CELL b, CELL * d)
  {
    if constexpr (std::is_floating_point<CELL>::value)
      {
	*d = a + b;
	return rex_is_out_of_type (*d);
      }
    else
      {
	return __builtin_add_overflow (a, b, d);
      }
  }
};

struct rex_sub_from;

struct rex_sub
{
  typedef rex_sub_from mirrored;

  static constexpr int error = ER_QPROC_OVERFLOW_SUBTRACTION;
  static constexpr ROWSET_NUM_OP num_op = RNUM_SUB;

  template <typename CELL>
  static inline bool compute (CELL a, CELL b, CELL * d)
  {
    if constexpr (std::is_floating_point<CELL>::value)
      {
	*d = a - b;
	return rex_is_out_of_type (*d);
      }
    else
      {
	return __builtin_sub_overflow (a, b, d);
      }
  }
};

/* b - a */
struct rex_sub_from
{
  static constexpr int error = rex_sub::error;

  template <typename CELL>
  static inline bool compute (CELL a, CELL b, CELL * d)
  {
    return rex_sub::compute (b, a, d);
  }
};

struct rex_mul
{
  typedef rex_mul mirrored;

  static constexpr int error = ER_QPROC_OVERFLOW_MULTIPLICATION;
  static constexpr ROWSET_NUM_OP num_op = RNUM_MUL;

  template <typename CELL>
  static inline bool compute (CELL a, CELL b, CELL * d)
  {
    if constexpr (std::is_floating_point<CELL>::value)
      {
	*d = a * b;
	return rex_is_out_of_type (*d);
      }
    else
      {
	return __builtin_mul_overflow (a, b, d);
      }
  }
};

struct rex_div
{
  static constexpr ROWSET_NUM_OP num_op = RNUM_DIV;
};

/* a OPERATION b for the n rows of a word: bit i says that the result of row i is out of its type. A function of its own, so that
 * the pointers stay in registers. Only b can be constant */
template <typename CELL, typename OPERATION, bool B_IS_CONST>
static __attribute__ ((noinline)) uint64_t
rex_arith_word (const CELL * __restrict a, const CELL * __restrict b, CELL * __restrict d, uint32_t n)
{
  uint64_t bad = 0;
  uint32_t i;

  for (i = 0; i < n; i++)
    {
      bad |= (uint64_t) OPERATION::compute (a[i], b[B_IS_CONST ? 0 : i], &d[i]) << i;
    }
  return bad;
}

/* + - * : all rows of a word are computed when one of them is wanted, as in a comparison */
template <typename CELL, typename OPERATION, bool B_IS_CONST>
REX_INLINE int
rex_arith_rows (ROWSET_EXPR_STATE * x, const ROWSET_COL * col_a, const ROWSET_COL * col_b, ROWSET_COL * col_d,
		const ROWSET_MASK * rows)
{
  const CELL *const a = (const CELL *) col_a->data, *const b = (const CELL *) col_b->data;
  CELL *const d = (CELL *) col_d->data;
  const uint32_t cnt = x->cnt;
  uint32_t w, first;

  for (w = 0, first = 0; first < cnt; w++, first += 64U)
    {
      const uint64_t nulls = rex_null_word (col_a, w) | rex_null_word (col_b, w);
      const uint64_t wanted = rows->active_bits[w] & ~nulls;
      uint64_t bad;

      col_d->null_bits[w] = nulls;
      if (wanted == 0)
	{
	  continue;
	}
      bad = wanted & rex_arith_word<CELL, OPERATION, B_IS_CONST> (a + first, B_IS_CONST ? b : b + first, d + first,
								  MIN (cnt - first, 64U));
      if (__builtin_expect (bad != 0, 0))
	{
	  return rowset_expr_row_error (x, first + (uint32_t) __builtin_ctzll (bad), OPERATION::error);
	}
    }
  return NO_ERROR;
}

template <typename CELL, typename OPERATION>
static int
rex_arith_cells (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  ROWSET_COL *const d = x->vals[step->dst];

  /* what is made of two constants is one, which is computed for one row (rex_check_arith ()) */
  assert (!rex_is_const_col (a) || !rex_is_const_col (b) || x->cnt == 1);
  if (rex_is_const_col (b))
    {
      return rex_arith_rows<CELL, OPERATION, true> (x, a, b, d, rows);
    }
  if (rex_is_const_col (a))
    {
      return rex_arith_rows<CELL, typename OPERATION::mirrored, true> (x, b, a, d, rows);
    }
  return rex_arith_rows<CELL, OPERATION, false> (x, a, b, d, rows);
}

template <typename CELL, typename OPERATION>
static int
rex_arith_cells_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  ROWSET_COL *const d = x->vals[step->dst];
  const uint64_t is_null = (a->null_bits[0] | b->null_bits[0]) & 1;

  d->null_bits[0] = is_null;
  if (!is_null
      && __builtin_expect (OPERATION::compute (*(const CELL *) a->data, *(const CELL *) b->data, (CELL *) d->data), 0))
    {
      (void) rowset_expr_row_error (x, 0, OPERATION::error);
      return ROWSET_EXPR_FAILED;
    }
  return NO_ERROR;
}

/* the error of a / b, or NO_ERROR with the quotient in *d. An integer is looked at before the division, which would trap */
template <typename CELL>
REX_INLINE int
rex_div_one (CELL a, CELL b, CELL * d)
{
  if constexpr (std::is_floating_point<CELL>::value)
    {
      if (__builtin_expect (fabs ((double) b) <= DBL_EPSILON, 0))
	{
	  return ER_QPROC_ZERO_DIVIDE;
	}
      *d = a / b;
      return __builtin_expect (rex_is_out_of_type (*d), 0) ? ER_QPROC_OVERFLOW_DIVISION : NO_ERROR;
    }
  else
    {
      if (__builtin_expect (b == 0, 0))
	{
	  return ER_QPROC_ZERO_DIVIDE;
	}
      if (__builtin_expect (a == std::numeric_limits<CELL>::min () && b == -1, 0))
	{
	  return ER_QPROC_OVERFLOW_DIVISION;
	}
      *d = a / b;
      return NO_ERROR;
    }
}

/* the wanted rows alone: a zero divisor of another row must not be divided by */
template <typename CELL>
static int
rex_div_cells (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const col_a = x->vals[step->a], *const col_b = x->vals[step->b];
  ROWSET_COL *const col_d = x->vals[step->dst];
  const CELL *const __restrict a = (const CELL *) col_a->data, *const __restrict b = (const CELL *) col_b->data;
  CELL *const __restrict d = (CELL *) col_d->data;
  const uint32_t a_mask = rex_cell_mask (col_a), b_mask = rex_cell_mask (col_b);
  uint64_t wanted[ROWSET_MASK_WORDS];
  const uint32_t cnt = rex_rows_with (x, col_a, col_b, rows, false, wanted, col_d->null_bits);

  uint32_t row;
  const int error = rowset_each_row<true> (wanted, cnt, &row, [=] (uint32_t row)
    {
      return rex_div_one (a[row & a_mask], b[row & b_mask], &d[row]);
    });

  return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rowset_expr_row_error (x, row, error);
}

template <typename CELL>
static int
rex_div_cells_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  ROWSET_COL *const d = x->vals[step->dst];
  const uint64_t is_null = (a->null_bits[0] | b->null_bits[0]) & 1;
  int error;

  d->null_bits[0] = is_null;
  if (is_null)
    {
      return NO_ERROR;
    }
  error = rex_div_one (*(const CELL *) a->data, *(const CELL *) b->data, (CELL *) d->data);
  if (__builtin_expect (error != NO_ERROR, 0))
    {
      (void) rowset_expr_row_error (x, 0, error);
      return ROWSET_EXPR_FAILED;
    }
  return NO_ERROR;
}

/* the loops of OPERATION for a type that rowset_expr_type_is_number () accepts */
template <typename OPERATION>
ROWSET_EXPR_LOOPS
rex_arith_loops (int type_id, int)
{
  if (type_id == ROWSET_TYPE_NUMBERS)
    {
      return { rex_numbers_compute<OPERATION::num_op>, rowset_expr_row_by_batch };
    }
  return rowset_visit_type (type_id, [] (auto type) -> ROWSET_EXPR_LOOPS
    {
      typedef decltype (type) TYPE;

      if constexpr (TYPE::number_rank != 0 && std::is_same<OPERATION, rex_div>::value)
	{
	  return { rex_div_cells<typename TYPE::cell>, rex_div_cells_row<typename TYPE::cell> };
	}
      else if constexpr (TYPE::number_rank != 0)
	{
	  return { rex_arith_cells<typename TYPE::cell, OPERATION>, rex_arith_cells_row<typename TYPE::cell, OPERATION> };
	}
      return { rex_no_step, rowset_expr_row_by_batch };
    });
}

template ROWSET_EXPR_LOOPS rex_arith_loops<rex_add> (int, int);
template ROWSET_EXPR_LOOPS rex_arith_loops<rex_sub> (int, int);
template ROWSET_EXPR_LOOPS rex_arith_loops<rex_mul> (int, int);
template ROWSET_EXPR_LOOPS rex_arith_loops<rex_div> (int, int);
/* *INDENT-ON* */
