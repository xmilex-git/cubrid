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
 * rowset_expr_compare.c - the comparisons of a program (CBRD-28933). All rows of a word are compared when one of them is wanted: the
 * loop has no branch then, and the mask throws away what it computes for the others
 */

#include "rowset_expr_loops.h"
#include "rowset_numeric.h"
#include "rowset_type.h"

#include <assert.h>
#include <limits.h>

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

static int
rex_numbers_compare (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  uint64_t wanted[ROWSET_MASK_WORDS], nulls[ROWSET_MASK_WORDS], less[ROWSET_MASK_WORDS], equal[ROWSET_MASK_WORDS];
  const uint32_t cnt = rex_rows_with (x, a, b, rows, false, wanted, nulls), words = rex_words (x);
  uint32_t w;

  rowset_num_compare ((const ROWSET_NUM *) a->data, rex_is_const_col (a), (const ROWSET_NUM *) b->data,
		      rex_is_const_col (b), less, equal, wanted, cnt);
  for (w = 0; w < words; w++)
    {
      const uint64_t active = rows->active_bits[w];

      t[w] = wanted[w] & (step->op == REX_LT ? less[w] : step->op == REX_LE ? less[w] | equal[w]
			  : step->op == REX_NE ? ~equal[w] : equal[w]);
      u[w] = active & nulls[w];
      if (step->op == REX_NULLSAFE_EQ)
	{
	  t[w] |= active & rex_null_word (a, w) & rex_null_word (b, w);
	  u[w] = 0;
	}
    }
  return NO_ERROR;
}

/* *INDENT-OFF* */
/* a TEST b for the n rows of a word: bit i says row i. A function of its own, so that the pointers stay in registers. Only b can be
 * constant */
template <typename CELL, typename TEST, bool B_IS_CONST>
static __attribute__ ((noinline)) uint64_t
rex_compare_word (const CELL * __restrict a, const CELL * __restrict b, uint32_t n)
{
  uint64_t hits = 0;
  uint32_t i;

  for (i = 0; i < n; i++)
    {
      hits |= (uint64_t) TEST::test (rowset_order_key (a[i]), rowset_order_key (b[B_IS_CONST ? 0 : i])) << i;
    }
  return hits;
}

/* null_is_value: two NULLs are equal and nothing is UNKNOWN */
template <typename CELL, typename TEST, bool B_IS_CONST>
REX_INLINE void
rex_compare_rows (const ROWSET_COL * col_a, const ROWSET_COL * col_b, const ROWSET_MASK * rows, uint32_t cnt,
		  uint64_t * is_true, uint64_t * is_unknown, bool null_is_value)
{
  const CELL *const a = (const CELL *) col_a->data, *const b = (const CELL *) col_b->data;
  uint32_t w, first;

  for (w = 0, first = 0; first < cnt; w++, first += 64U)
    {
      const uint64_t active = rows->active_bits[w];
      uint64_t null_a, null_b, hits;

      if (active == 0)
	{
	  is_true[w] = 0;
	  is_unknown[w] = 0;
	  continue;
	}
      null_a = rex_null_word (col_a, w);
      null_b = rex_null_word (col_b, w);
      hits = rex_compare_word<CELL, TEST, B_IS_CONST> (a + first, B_IS_CONST ? b : b + first, MIN (cnt - first, 64U));
      hits &= active & ~(null_a | null_b);
      is_true[w] = null_is_value ? hits | (active & null_a & null_b) : hits;
      is_unknown[w] = null_is_value ? 0 : active & (null_a | null_b);
    }
}

template <typename CELL, typename TEST>
static int
rex_compare_cells_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  const uint64_t hit = TEST::test (rowset_order_key (*(const CELL *) a->data), rowset_order_key (*(const CELL *) b->data));
  const uint64_t null_a = a->null_bits[0] & 1, null_b = b->null_bits[0] & 1;
  uint64_t *const t = REX_TRUE (x, step->dst);

  if (step->op == REX_NULLSAFE_EQ)
    {
      t[0] = (hit & ~(null_a | null_b)) | (null_a & null_b);
      t[x->words] = 0;
    }
  else
    {
      t[0] = hit & ~(null_a | null_b);
      t[x->words] = null_a | null_b;
    }
  return NO_ERROR;
}

/* what the comparison of one row says, for all of them: both sides are constant */
static void
rex_compare_spread (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t is_true = 0 - (t[0] & 1), is_unknown = 0 - (u[0] & 1);
  const uint32_t words = rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      t[w] = rows->active_bits[w] & is_true;
      u[w] = rows->active_bits[w] & is_unknown;
    }
}

/* a constant goes to the right side, so no loop has one on the left */
template <typename CELL, typename TEST>
static int
rex_compare_cells (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const bool null_is_value = step->op == REX_NULLSAFE_EQ;

  if (!rex_is_const_col (a))
    {
      if (rex_is_const_col (b))
	{
	  rex_compare_rows<CELL, TEST, true> (a, b, rows, x->cnt, t, u, null_is_value);
	}
      else
	{
	  rex_compare_rows<CELL, TEST, false> (a, b, rows, x->cnt, t, u, null_is_value);
	}
    }
  else if (!rex_is_const_col (b))
    {
      rex_compare_rows<CELL, typename TEST::mirrored, true> (b, a, rows, x->cnt, t, u, null_is_value);
    }
  else
    {
      (void) rex_compare_cells_row<CELL, TEST> (x, step);
      rex_compare_spread (x, step, rows);
    }
  return NO_ERROR;
}

/* the loops of TEST for a type that rowset_expr_type_has_kernels () accepts */
template <typename TEST>
ROWSET_EXPR_LOOPS
rex_compare_loops (int type_id, int)
{
  if (type_id == ROWSET_TYPE_NUMBERS)
    {
      return { rex_numbers_compare, rowset_expr_row_by_batch };
    }
  return rowset_visit_type (type_id, [] (auto type) -> ROWSET_EXPR_LOOPS
    {
      typedef decltype (type) TYPE;

      if constexpr (TYPE::has_order)
	{
	  return { rex_compare_cells<typename TYPE::cell, TEST>, rex_compare_cells_row<typename TYPE::cell, TEST> };
	}
      return { rex_no_step, rowset_expr_row_by_batch };
    });
}

template ROWSET_EXPR_LOOPS rex_compare_loops<rowset_is_eq> (int, int);
template ROWSET_EXPR_LOOPS rex_compare_loops<rowset_is_ne> (int, int);
template ROWSET_EXPR_LOOPS rex_compare_loops<rowset_is_lt> (int, int);
template ROWSET_EXPR_LOOPS rex_compare_loops<rowset_is_le> (int, int);
/* *INDENT-ON* */

/* values of any types: a string by its rule, the others by the call of the row path for each row */
int
rex_compare (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const REL_OP op = (REL_OP) rowset_expr_compares (x->run->plan, x->prog)[step->aux].rel_op;
  uint32_t row;
  const int error = rowset_str_compare (&x->rules[step->aux]->compare, op, x->vals[step->a], x->vals[step->b], rows,
					x->cnt, REX_TRUE (x, step->dst), REX_UNKNOWN (x, step->dst), &row);

  return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rowset_expr_row_error_set (x, row);
}

int
rex_row_compare (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const REL_OP op = (REL_OP) rowset_expr_compares (x->run->plan, x->prog)[step->aux].rel_op;
  int error = rowset_str_compare_row (&x->rules[step->aux]->compare, op, x->vals[step->a], x->vals[step->b],
				      REX_TRUE (x, step->dst), REX_UNKNOWN (x, step->dst));

  if (__builtin_expect (error == NO_ERROR, 1))
    {
      return NO_ERROR;
    }
  error = rowset_expr_row_error_set (x, 0);
  return error == NO_ERROR ? ROWSET_EXPR_FAILED : error;
}

int
rex_like (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const uint16_t escape = rowset_expr_compares (x->run->plan, x->prog)[step->aux].escape;
  uint32_t row;
  const int error = rowset_str_like (&x->rules[step->aux]->like, x->vals[step->a], x->vals[step->b],
				     escape == ROWSET_EXPR_NONE ? NULL : x->vals[escape], rows, x->cnt,
				     REX_TRUE (x, step->dst), REX_UNKNOWN (x, step->dst), &row);

  return error == NO_ERROR ? NO_ERROR : rowset_expr_row_error_set (x, row);
}
