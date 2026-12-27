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
 * rowset_expr_loops.h - for the files that run the steps of a program, and nobody else (CBRD-28986)
 *
 *   rowset_expr_rows.c		the rows of the blocks, the filter, and the conditions over bits
 *   rowset_expr_compare.c	the comparisons
 *   rowset_expr_arith.c	+ - * /, REX_WIDEN, numbers
 *   rowset_expr_value.c	the other values that are made without a call, and a value as a DB_VALUE
 *   rowset_expr_match.c	regular expressions
 *   rowset_expr_collection.c	collections
 *   rowset_expr_call.c		operators, functions and casts
 *   rowset_expr_session.c	serials, session variables, random numbers, files
 * The forms of a step and what they keep to are in rowset_expr.h. The functions of a step are named by its row in
 * rowset_expr_steps.h; a file has no other way out.
 *
 * A loop is a template: the C type of the cells, the operation and which side is constant are its parameters, chosen before
 * the first row. It lies in its source file, which names its instances.
 */

#ifndef _ROWSET_EXPR_LOOPS_H_
#define _ROWSET_EXPR_LOOPS_H_

#include "rowset_expr.h"
#include "system_parameter.h"

#define REX_INLINE static inline __attribute__ ((always_inline))

/* *INDENT-OFF* */
typedef int REX_BATCH_LOOP (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows);
typedef int REX_ROW_LOOP (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step);

extern REX_BATCH_LOOP rex_filter_part, rex_filter_last, rex_rows_not_false, rex_rows_not_true, rex_rows_true, rex_rows_all,
  rex_rows_again, rex_rows_null, rex_rows_elements, rex_rows_not_null, rex_and, rex_or, rex_not, rex_xor, rex_is, rex_is_null;
extern REX_ROW_LOOP rex_row_filter_part, rex_row_filter_last, rex_row_not_false, rex_row_not_true, rex_row_true, rex_row_all,
  rex_row_again, rex_row_null, rex_row_elements, rex_row_not_null, rex_row_and, rex_row_or, rex_row_not, rex_row_xor,
  rex_row_is_null;

template <typename TEST> extern ROWSET_EXPR_LOOPS rex_compare_loops (int type_id, int dst_type_id);
extern REX_BATCH_LOOP rex_compare, rex_like;
extern REX_ROW_LOOP rex_row_compare;

template <typename OPERATION> extern ROWSET_EXPR_LOOPS rex_arith_loops (int type_id, int dst_type_id);
extern ROWSET_EXPR_LOOPS rex_widen_loops (int type_id, int dst_type_id);
struct rex_add;
struct rex_sub;
struct rex_mul;
struct rex_div;

extern REX_BATCH_LOOP rex_load, rex_set_null, rex_copy, rex_boolean, rex_name_error;
extern REX_ROW_LOOP rex_row_boolean, rex_name_error_row;

extern void rex_drop_bad_regex (cub_compiled_regex ** regex, bool suspected);

extern REX_BATCH_LOOP rex_call, rex_no_step;

/* the loops of the steps that work on one row after the other */
typedef ROWSET_EXPR_LOOPS REX_CHOOSER (int type_id, int dst_type_id);

extern REX_CHOOSER rex_rlike_loops, rex_is_null_object_loops, rex_exists_loops, rex_subset_loops, rex_some_loops,
  rex_collection_loops, rex_cast_loops, rex_serial_loops, rex_set_variable_loops, rex_get_variable_loops, rex_session_loops,
  rex_rand_loops, rex_sys_guid_loops, rex_make_file_loops;
#if defined (CUBRID_UNIT_TEST_ENABLED)
extern REX_CHOOSER rex_test_loops;
#endif

/* word w of the NULL rows of a column; every row of a constant one is as its row 0 */
REX_INLINE uint64_t
rex_null_word (const ROWSET_COL * col, uint32_t w)
{
  return (col->flags & RCOL_FLAG_CONST) ? (uint64_t) 0 - (col->null_bits[0] & 1) : col->null_bits[w];
}

/* the arena for the bytes of a value of dst: a temporary one can be copied into a column of the batch as it is, so its bytes live
 * as long as the batch */
REX_INLINE ROWSET_ARENA *
rex_arena_of (const ROWSET_EXPR_STATE * x, const ROWSET_COL * dst)
{
  return &(dst->owner == x->temps ? x->rs : dst->owner)->arena;
}

/* a concatenation under oracle_style_empty_string, where a NULL is an empty string: its right operand counts for every row */
REX_INLINE bool
rex_null_is_empty (const ROWSET_EXPR_STEP * step)
{
  return (step->flags & REX_FLAG_CONCAT) && prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
}

/* the first row of a mask that has one */
REX_INLINE uint32_t
rex_first_active (const ROWSET_MASK * rows)
{
  uint32_t w = 0;

  while (rows->active_bits[w] == 0)
    {
      w++;
    }
  return w * 64U + (uint32_t) __builtin_ctzll (rows->active_bits[w]);
}

/* ANDed with a row it gives the row's cell */
REX_INLINE uint32_t
rex_cell_mask (const ROWSET_COL * col)
{
  return (col->flags & RCOL_FLAG_CONST) ? 0 : UINT32_MAX;
}

REX_INLINE bool
rex_is_const_col (const ROWSET_COL * col)
{
  return (col->flags & RCOL_FLAG_CONST) != 0;
}

REX_INLINE uint32_t
rex_words (const ROWSET_EXPR_STATE * x)
{
  return (x->cnt + 63U) / 64U;
}

/* the rows of the step in which a and b are not NULL. A constant column has row 0 alone */
REX_INLINE uint32_t
rex_rows_with (const ROWSET_EXPR_STATE * x, const ROWSET_COL * a, const ROWSET_COL * b, const ROWSET_MASK * rows,
	       bool is_const, uint64_t * wanted, uint64_t * nulls)
{
  const uint32_t words = is_const ? 1 : rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      nulls[w] = rex_null_word (a, w) | rex_null_word (b, w);
      wanted[w] = (is_const ? 1 : rows->active_bits[w]) & ~nulls[w];
    }
  return is_const ? 1 : x->cnt;
}

/* what does one row of a step. It is in the file that names it. The batch and the one row call it: one that is hot is REX_INLINE */
typedef int REX_ONE_ROW (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row);
typedef int REX_ONE_TEST (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, DB_LOGICAL * result);

/* the wanted rows in their order, up to the first with an error, which is set */
template <REX_ONE_ROW ONE>
static int
rex_each_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint32_t row;
  const int error = rowset_each_row (rows->active_bits, x->cnt, &row, [=] (uint32_t row) { return ONE (x, step, row); });

  return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rowset_expr_row_error_set (x, row);
}

/* the one row of a batch, without the walk */
template <REX_ONE_ROW ONE>
static int
rex_one_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  int error = ONE (x, step, 0);

  if (__builtin_expect (error != NO_ERROR, 0))
    {
      error = rowset_expr_row_error_set (x, 0);
      return error == NO_ERROR ? ROWSET_EXPR_FAILED : error;
    }
  return NO_ERROR;
}

/* the same for a condition, which gives the bits dst. one (row, &result) is compiled into the loop */
template <typename F>
REX_INLINE int
rex_test_rows (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows, F one)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  uint32_t row;
  int error;

  memset (t, 0, rex_words (x) * sizeof (uint64_t));
  memset (u, 0, rex_words (x) * sizeof (uint64_t));
  error = rowset_each_row (rows->active_bits, x->cnt, &row, [&] (uint32_t row)
    {
      const uint64_t bit = (uint64_t) 1 << (row % 64U);
      DB_LOGICAL result = V_ERROR;
      const int error = one (row, &result);

      t[row / 64U] |= result == V_TRUE ? bit : 0;
      u[row / 64U] |= result == V_UNKNOWN ? bit : 0;
      return error;
    });
  return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rowset_expr_row_error_set (x, row);
}

template <REX_ONE_TEST ONE>
static int
rex_each_test (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  return rex_test_rows (x, step, rows, [=] (uint32_t row, DB_LOGICAL * result) { return ONE (x, step, row, result); });
}

template <REX_ONE_TEST ONE>
static int
rex_each_test_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  DB_LOGICAL result = V_ERROR;
  int error = ONE (x, step, 0, &result);

  if (__builtin_expect (error != NO_ERROR, 0))
    {
      error = rowset_expr_row_error_set (x, 0);
      return error == NO_ERROR ? ROWSET_EXPR_FAILED : error;
    }
  *REX_TRUE (x, step->dst) = result == V_TRUE;
  *REX_UNKNOWN (x, step->dst) = result == V_UNKNOWN;
  return NO_ERROR;
}
template <REX_ONE_ROW ONE>
static inline ROWSET_EXPR_LOOPS
rex_loops_each_row ()
{
  return { rex_each_row<ONE>, rex_one_row<ONE> };
}

template <REX_ONE_TEST ONE>
static inline ROWSET_EXPR_LOOPS
rex_loops_each_test ()
{
  return { rex_each_test<ONE>, rex_each_test_row<ONE> };
}
/* *INDENT-ON* */

#endif /* _ROWSET_EXPR_LOOPS_H_ */
