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
 * rowset_expr_kernels.c - what each step of a program does (CBRD-28933)
 *
 * The forms of a step and what they keep to are in rowset_expr.h. A step for each type of a number, a date or a time is
 * made from one macro, in both forms. The batch form of a comparison or an addition computes all rows of a word when one of
 * them is wanted: the loop has no branch then, and what it computes for the others is thrown away by the mask. A division
 * takes the wanted rows one by one, for a zero divisor must not be divided by. So do the steps that do more than compute
 * (REX_NEXT_VALUE and what follows it): they call what the row path calls.
 */

#include "rowset_expr.h"

#include <assert.h>
#include <float.h>
#include <limits.h>
#include <math.h>
#include <stdlib.h>
#include <string.h>

#include "dbtype.h"
#include "domain_rules.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "numeric_opfunc.h"
#include "object_primitive.h"
#include "object_representation.h"
#include "query_manager.h"
#include "serial.h"
#include "server_interface.h"
#include "session.h"
#include "string_opfunc.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define REX_INLINE static inline __attribute__ ((always_inline))

/* word w of the NULL rows of a column; every row of a constant one is as its row 0 */
REX_INLINE uint64_t
rex_null_word (const ROWSET_COL * col, uint32_t w)
{
  return (col->flags & RCOL_FLAG_CONST) ? (uint64_t) 0 - (col->null_bits[0] & 1) : col->null_bits[w];
}

/* ANDed with a row it gives the row's cell */
REX_INLINE uint32_t
rex_cell_mask (const ROWSET_COL * col)
{
  return (col->flags & RCOL_FLAG_CONST) ? 0 : UINT32_MAX;
}

REX_INLINE uint32_t
rex_words (const ROWSET_EXPR_STATE * x)
{
  return (x->cnt + 63U) / 64U;
}

/******************************************************************************
 * the rows
 ******************************************************************************/

/* mask gets the rows of new_bits; ROWSET_EXPR_JUMP when there is none */
#define REX_MAKE_ROWS(name, new_bits) \
static int \
name (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows) \
{ \
  const uint64_t *const is_true = REX_TRUE (x, step->a), *const is_unknown = REX_UNKNOWN (x, step->a); \
  ROWSET_MASK *const mask = x->masks[step->dst]; \
  const uint32_t words = rex_words (x); \
  uint32_t w, cnt = 0; \
  (void) is_unknown; \
  for (w = 0; w < words; w++) \
    { \
      const uint64_t bits = rows->active_bits[w] & (new_bits); \
      mask->active_bits[w] = bits; \
      cnt += (uint32_t) __builtin_popcountll (bits); \
    } \
  mask->active_cnt = (uint16_t) cnt; \
  return cnt == 0 ? ROWSET_EXPR_JUMP : NO_ERROR; \
}

/* *INDENT-OFF* */
REX_MAKE_ROWS (rex_rows_not_false, is_true[w] | is_unknown[w])
REX_MAKE_ROWS (rex_rows_not_true, ~is_true[w])
REX_MAKE_ROWS (rex_rows_true, is_true[w])
/* *INDENT-ON* */

static int
rex_row_not_false (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return ((*REX_TRUE (x, step->a) | *REX_UNKNOWN (x, step->a)) & 1) ? NO_ERROR : ROWSET_EXPR_JUMP;
}

static int
rex_row_not_true (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return (*REX_TRUE (x, step->a) & 1) ? ROWSET_EXPR_JUMP : NO_ERROR;
}

static int
rex_row_true (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return (*REX_TRUE (x, step->a) & 1) ? NO_ERROR : ROWSET_EXPR_JUMP;
}

/* the right operand is jumped over, for the left one is NULL in every row: it is NULL too. But for one that is computed once:
 * another row can need it, and the reader's result is NULL whatever it has */
REX_INLINE void
rex_no_operand (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t words)
{
  if (step->b != ROWSET_EXPR_NONE && x->values[step->b].kind == REX_TEMP)
    {
      memset (x->vals[step->b]->null_bits, 0xff,
	      ((x->vals[step->b]->flags & RCOL_FLAG_CONST) ? 1 : words) * sizeof (uint64_t));
    }
}

/* the rows for a right operand */
static int
rex_rows_not_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const left = x->vals[step->a];
  ROWSET_MASK *const mask = x->masks[step->dst];
  const uint32_t words = rex_words (x);
  uint32_t w, cnt = 0;

  for (w = 0; w < words; w++)
    {
      const uint64_t bits = rows->active_bits[w] & ~rex_null_word (left, w);

      mask->active_bits[w] = bits;
      cnt += (uint32_t) __builtin_popcountll (bits);
    }
  mask->active_cnt = (uint16_t) cnt;
  if (cnt > 0)
    {
      return NO_ERROR;
    }
  rex_no_operand (x, step, words);
  return ROWSET_EXPR_JUMP;
}

static int
rex_row_not_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  if (!(x->vals[step->a]->null_bits[0] & 1))
    {
      return NO_ERROR;
    }
  rex_no_operand (x, step, 1);
  return ROWSET_EXPR_JUMP;
}

/* a term of the condition of the rowset, but the last: who is FALSE leaves the rowset, so that nothing is decoded or
 * computed for it any more. Who is UNKNOWN stays, for the row path asks the next term for it too, and that one can fail */
static int
rex_filter_part (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const uint64_t *const is_true = REX_TRUE (x, step->a), *const is_unknown = REX_UNKNOWN (x, step->a);
  uint64_t *const unknown_so_far = REX_UNKNOWN (x, step->dst);
  ROWSET_MASK *const mask = x->masks[0];
  const uint64_t keep = (step->flags & REX_FLAG_FIRST) ? 0 : ~(uint64_t) 0;
  const uint32_t words = rex_words (x);
  uint32_t w, cnt = 0;

  assert (rows == mask);
  for (w = 0; w < words; w++)
    {
      const uint64_t bits = mask->active_bits[w] & (is_true[w] | is_unknown[w]);

      unknown_so_far[w] = (unknown_so_far[w] & keep) | is_unknown[w];
      mask->active_bits[w] = bits;
      cnt += (uint32_t) __builtin_popcountll (bits);
    }
  mask->active_cnt = (uint16_t) cnt;
  return cnt == 0 ? ROWSET_EXPR_JUMP : NO_ERROR;
}

static int
rex_filter_last (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const uint64_t *const is_true = REX_TRUE (x, step->a);
  const uint64_t *const unknown_so_far = step->b != ROWSET_EXPR_NONE ? REX_UNKNOWN (x, step->b) : NULL;
  ROWSET_MASK *const mask = x->masks[0];
  const uint32_t words = rex_words (x);
  uint32_t w, cnt = 0;

  assert (rows == mask);
  for (w = 0; w < words; w++)
    {
      const uint64_t bits =
	mask->active_bits[w] & is_true[w] & (unknown_so_far != NULL ? ~unknown_so_far[w] : ~(uint64_t) 0);

      mask->active_bits[w] = bits;
      cnt += (uint32_t) __builtin_popcountll (bits);
    }
  mask->active_cnt = (uint16_t) cnt;
  return cnt == 0 ? ROWSET_EXPR_JUMP : NO_ERROR;
}

/* the one row leaves the rowset, and the program ends: both jump to its end */
REX_INLINE int
rex_row_leaves (ROWSET_EXPR_STATE * x)
{
  x->masks[0]->active_bits[0] = 0;
  x->masks[0]->active_cnt = 0;
  return ROWSET_EXPR_END;
}

static int
rex_row_filter_part (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const uint64_t is_unknown = *REX_UNKNOWN (x, step->a) & 1;

  if (!((*REX_TRUE (x, step->a) & 1) | is_unknown))
    {
      return rex_row_leaves (x);
    }
  *REX_UNKNOWN (x, step->dst) = is_unknown | ((step->flags & REX_FLAG_FIRST) ? 0 : *REX_UNKNOWN (x, step->dst));
  return NO_ERROR;
}

static int
rex_row_filter_last (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  if (!(*REX_TRUE (x, step->a) & 1) || (step->b != ROWSET_EXPR_NONE && (*REX_UNKNOWN (x, step->b) & 1)))
    {
      return rex_row_leaves (x);
    }
  return NO_ERROR;
}

/******************************************************************************
 * conditions
 ******************************************************************************/

/* A term that was not asked for a row has no bit there. AND asks it only where the result so far is not FALSE, OR where it
 * is not TRUE; at the other rows the result so far stays */
static int
rex_and (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t *const t2 = REX_TRUE (x, step->a), *const u2 = REX_UNKNOWN (x, step->a);
  const uint32_t words = rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      u[w] = (u[w] & (t2[w] | u2[w])) | (t[w] & u2[w]);
      t[w] &= t2[w];
    }
  return NO_ERROR;
}

static int
rex_row_and (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t t2 = *REX_TRUE (x, step->a), u2 = *REX_UNKNOWN (x, step->a);

  *u = (*u & (t2 | u2)) | (*t & u2);
  *t &= t2;
  return NO_ERROR;
}

static int
rex_or (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t *const t2 = REX_TRUE (x, step->a), *const u2 = REX_UNKNOWN (x, step->a);
  const uint32_t words = rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      t[w] |= t2[w];
      u[w] = (u[w] | u2[w]) & ~t[w];
    }
  return NO_ERROR;
}

static int
rex_row_or (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);

  *t |= *REX_TRUE (x, step->a);
  *u = (*u | *REX_UNKNOWN (x, step->a)) & ~*t;
  return NO_ERROR;
}

/* the rows that are FALSE are those asked without a bit */
static int
rex_not (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t *const t2 = REX_TRUE (x, step->a), *const u2 = REX_UNKNOWN (x, step->a);
  const uint32_t words = rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      const uint64_t unknown = u2[w];

      t[w] = rows->active_bits[w] & ~(t2[w] | unknown);
      u[w] = unknown;
    }
  return NO_ERROR;
}

static int
rex_row_not (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const uint64_t unknown = *REX_UNKNOWN (x, step->a) & 1;

  *REX_TRUE (x, step->dst) = ~(*REX_TRUE (x, step->a) | unknown) & 1;
  *REX_UNKNOWN (x, step->dst) = unknown;
  return NO_ERROR;
}

static int
rex_is_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const col = x->vals[step->a];
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint32_t words = rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      t[w] = rows->active_bits[w] & rex_null_word (col, w);
      u[w] = 0;
    }
  return NO_ERROR;
}

static int
rex_row_is_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  *REX_TRUE (x, step->dst) = x->vals[step->a]->null_bits[0] & 1;
  *REX_UNKNOWN (x, step->dst) = 0;
  return NO_ERROR;
}

/* the order of a type, as its cmpval has it. A NaN equals a NaN and is above every other value */
#define REX_KEY_PLAIN(v)       (v)
#define REX_KEY_DATETIME(v)    (((uint64_t) (v).date << 32) | (v).time)
#define REX_KEY_TIMESTAMPTZ(v) ((v).timestamp)
#define REX_KEY_DATETIMETZ(v)  REX_KEY_DATETIME ((v).datetime)
#define REX_PLAIN_EQ(a, b)     ((a) == (b))
#define REX_PLAIN_LT(a, b)     ((a) < (b))
#define REX_FLOATING_EQ(a, b)  (((a) == (b)) | (((a) != (a)) & ((b) != (b))))
#define REX_FLOATING_LT(a, b)  (((a) < (b)) | (((b) != (b)) & ((a) == (a))))

/* a op b for the rows of a batch; a_mask and b_mask are 0 for a constant side and constants of the caller. null_is_value: two
 * NULLs are equal and nothing is UNKNOWN */
#define REX_COMPARE_LOOP(name, ctype, KEY, test) \
REX_INLINE void \
name##_rows (const ROWSET_COL * col_a, const ROWSET_COL * col_b, const ROWSET_MASK * rows, uint32_t cnt, \
	     uint64_t * __restrict is_true, uint64_t * __restrict is_unknown, uint32_t a_mask, uint32_t b_mask, \
	     bool null_is_value) \
{ \
  const ctype *const __restrict a = (const ctype *) col_a->data, *const __restrict b = (const ctype *) col_b->data; \
  uint32_t w, first, i; \
  for (w = 0, first = 0; first < cnt; w++, first += 64U) \
    { \
      const uint64_t active = rows->active_bits[w]; \
      const uint32_t n = cnt - first < 64U ? cnt - first : 64U; \
      uint64_t null_a, null_b, hits = 0; \
      if (active == 0) \
	{ \
	  is_true[w] = 0; \
	  is_unknown[w] = 0; \
	  continue; \
	} \
      null_a = rex_null_word (col_a, w); \
      null_b = rex_null_word (col_b, w); \
      for (i = 0; i < n; i++) \
	{ \
	  const auto ka = KEY (a[(first + i) & a_mask]); \
	  const auto kb = KEY (b[(first + i) & b_mask]); \
	  hits |= (uint64_t) (test (ka, kb)) << i; \
	} \
      hits &= active & ~(null_a | null_b); \
      is_true[w] = null_is_value ? hits | (active & null_a & null_b) : hits; \
      is_unknown[w] = null_is_value ? 0 : active & (null_a | null_b); \
    } \
} \
\
static int \
name (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows) \
{ \
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b]; \
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst); \
  const bool null_is_value = step->op == REX_NULLSAFE_EQ; \
  if (b->flags & RCOL_FLAG_CONST) \
    { \
      if (a->flags & RCOL_FLAG_CONST) \
	{ \
	  name##_rows (a, b, rows, x->cnt, t, u, 0, 0, null_is_value); \
	} \
      else \
	{ \
	  name##_rows (a, b, rows, x->cnt, t, u, UINT32_MAX, 0, null_is_value); \
	} \
    } \
  else if (a->flags & RCOL_FLAG_CONST) \
    { \
      name##_rows (a, b, rows, x->cnt, t, u, 0, UINT32_MAX, null_is_value); \
    } \
  else \
    { \
      name##_rows (a, b, rows, x->cnt, t, u, UINT32_MAX, UINT32_MAX, null_is_value); \
    } \
  return NO_ERROR; \
} \
\
static int \
name##_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step) \
{ \
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b]; \
  const uint64_t is_null = (a->null_bits[0] | b->null_bits[0]) & 1; \
  const auto ka = KEY (*(const ctype *) a->data); \
  const auto kb = KEY (*(const ctype *) b->data); \
  const uint64_t hit = (uint64_t) (test (ka, kb)) & ~is_null; \
  if (step->op == REX_NULLSAFE_EQ) \
    { \
      *REX_TRUE (x, step->dst) = hit | (a->null_bits[0] & b->null_bits[0] & 1); \
      *REX_UNKNOWN (x, step->dst) = 0; \
    } \
  else \
    { \
      *REX_TRUE (x, step->dst) = hit; \
      *REX_UNKNOWN (x, step->dst) = is_null; \
    } \
  return NO_ERROR; \
}

#define REX_COMPARE_TYPE(suffix, ctype, KEY, EQ, LT) \
REX_COMPARE_LOOP (rex_eq_##suffix, ctype, KEY, EQ) \
REX_COMPARE_LOOP (rex_ne_##suffix, ctype, KEY, !EQ) \
REX_COMPARE_LOOP (rex_lt_##suffix, ctype, KEY, LT) \
REX_COMPARE_LOOP (rex_le_##suffix, ctype, KEY, LT##_OR_EQ)

/* a <= b as !(b < a), which is the order of a NaN too */
#define REX_PLAIN_LT_OR_EQ(a, b)     ((a) <= (b))
#define REX_FLOATING_LT_OR_EQ(a, b)  (!REX_FLOATING_LT (b, a))

/* the types with kernels: X (suffix, C type of the cell, key, equality, order) */
#define REX_COMPARED_TYPES(X) \
  X (short, short, REX_KEY_PLAIN, REX_PLAIN_EQ, REX_PLAIN_LT) \
  X (int, int, REX_KEY_PLAIN, REX_PLAIN_EQ, REX_PLAIN_LT) \
  X (bigint, DB_BIGINT, REX_KEY_PLAIN, REX_PLAIN_EQ, REX_PLAIN_LT) \
  X (float, float, REX_KEY_PLAIN, REX_FLOATING_EQ, REX_FLOATING_LT) \
  X (double, double, REX_KEY_PLAIN, REX_FLOATING_EQ, REX_FLOATING_LT) \
  X (seconds, unsigned int, REX_KEY_PLAIN, REX_PLAIN_EQ, REX_PLAIN_LT) \
  X (datetime, DB_DATETIME, REX_KEY_DATETIME, REX_PLAIN_EQ, REX_PLAIN_LT) \
  X (timestamptz, DB_TIMESTAMPTZ, REX_KEY_TIMESTAMPTZ, REX_PLAIN_EQ, REX_PLAIN_LT) \
  X (datetimetz, DB_DATETIMETZ, REX_KEY_DATETIMETZ, REX_PLAIN_EQ, REX_PLAIN_LT)

/* *INDENT-OFF* */
REX_COMPARED_TYPES (REX_COMPARE_TYPE)
/* *INDENT-ON* */

/* values of any types: a string by its rule, the others by the call of the row path for each row */
static int
rex_compare (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const REL_OP op = (REL_OP) rowset_expr_compares (x->ctx->plan, x->prog)[step->aux].rel_op;
  uint32_t row;
  const int error = rowset_str_compare (x->rules[step->aux], op, x->vals[step->a], x->vals[step->b], rows, x->cnt,
					REX_TRUE (x, step->dst), REX_UNKNOWN (x, step->dst), &row);

  return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rowset_expr_row_error_set (x, row);
}

static int
rex_row_compare (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const REL_OP op = (REL_OP) rowset_expr_compares (x->ctx->plan, x->prog)[step->aux].rel_op;
  int error =
    rowset_str_compare_row (x->rules[step->aux], op, x->vals[step->a], x->vals[step->b], REX_TRUE (x, step->dst),
			    REX_UNKNOWN (x, step->dst));

  if (__builtin_expect (error == NO_ERROR, 1))
    {
      return NO_ERROR;
    }
  error = rowset_expr_row_error_set (x, 0);
  return error == NO_ERROR ? ROWSET_EXPR_END : error;
}

/******************************************************************************
 * values
 ******************************************************************************/

static int
rex_load (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  /* the rowset as it is: a row that is not in rows but still in the rowset can be read by another part of the condition */
  return rowset_materialize_col (x->rs, x->values[step->a].col);
}

static int
rex_set_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  memset (x->vals[step->dst]->null_bits, 0xff, rex_words (x) * sizeof (uint64_t));
  return NO_ERROR;
}

/* one cell of a DBVAL column. One of the node's rowset is its own, for the temporary columns are gone when it is read */
static int
rex_copy_dbval (DB_VALUE * to, const DB_VALUE * from, bool own)
{
  if (own)
    {
      return pr_clone_value (from, to);
    }
  *to = *from;
  to->need_clear = false;
  return NO_ERROR;
}

static int
rex_copy (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const from = x->vals[step->a];
  ROWSET_COL *const to = x->vals[step->dst];
  const uint32_t from_mask = rex_cell_mask (from), words = rex_words (x), size = to->elem_size;
  const bool own = to->owner == x->rs;
  uint32_t w, row;
  int error;

  for (w = 0; w < words; w++)
    {
      const uint64_t active = rows->active_bits[w], nulls = rex_null_word (from, w);
      uint64_t todo = active & ~nulls;

      to->null_bits[w] = (to->null_bits[w] & ~active) | (nulls & active);
      for (; todo != 0; todo &= todo - 1)
	{
	  row = w * 64U + (uint32_t) __builtin_ctzll (todo);
	  if (size == sizeof (int))
	    {
	      ((int *) to->data)[row] = ((const int *) from->data)[row & from_mask];
	    }
	  else if (size == sizeof (DB_BIGINT))
	    {
	      ((DB_BIGINT *) to->data)[row] = ((const DB_BIGINT *) from->data)[row & from_mask];
	    }
	  else if (to->fmt != RCOL_FMT_DBVAL)
	    {
	      memcpy ((char *) to->data + (size_t) row * size,
		      (const char *) from->data + (size_t) (row & from_mask) * size, size);
	    }
	  else
	    {
	      error =
		rex_copy_dbval ((DB_VALUE *) to->data + row, (const DB_VALUE *) from->data + (row & from_mask), own);
	      if (error != NO_ERROR)
		{
		  return error;
		}
	    }
	}
    }
  return NO_ERROR;
}

#define REX_WIDEN_KERNEL(name, from_type, to_type) \
static int \
name (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows) \
{ \
  const ROWSET_COL *const from = x->vals[step->a]; \
  ROWSET_COL *const to = x->vals[step->dst]; \
  const from_type *const __restrict a = (const from_type *) from->data; \
  to_type *const __restrict d = (to_type *) to->data; \
  const uint32_t mask = rex_cell_mask (from), words = rex_words (x), cnt = x->cnt; \
  uint32_t w, row; \
  for (w = 0; w < words; w++) \
    { \
      to->null_bits[w] = rex_null_word (from, w); \
    } \
  for (row = 0; row < cnt; row++) \
    { \
      d[row] = (to_type) a[row & mask]; \
    } \
  return NO_ERROR; \
} \
\
static int \
name##_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step) \
{ \
  const ROWSET_COL *const from = x->vals[step->a]; \
  ROWSET_COL *const to = x->vals[step->dst]; \
  to->null_bits[0] = from->null_bits[0] & 1; \
  *(to_type *) to->data = (to_type) *(const from_type *) from->data; \
  return NO_ERROR; \
}

/* *INDENT-OFF* */
REX_WIDEN_KERNEL (rex_widen_short_int, short, int)
REX_WIDEN_KERNEL (rex_widen_short_bigint, short, DB_BIGINT)
REX_WIDEN_KERNEL (rex_widen_short_float, short, float)
REX_WIDEN_KERNEL (rex_widen_short_double, short, double)
REX_WIDEN_KERNEL (rex_widen_int_bigint, int, DB_BIGINT)
REX_WIDEN_KERNEL (rex_widen_int_float, int, float)
REX_WIDEN_KERNEL (rex_widen_int_double, int, double)
REX_WIDEN_KERNEL (rex_widen_bigint_float, DB_BIGINT, float)
REX_WIDEN_KERNEL (rex_widen_bigint_double, DB_BIGINT, double)
REX_WIDEN_KERNEL (rex_widen_float_double, float, double)
/* *INDENT-ON* */

/* + - * : COMPUTE (a, b, &d) is true when the result is out of the type */
#define REX_FLOAT_BAD(v)   OR_CHECK_FLOAT_OVERFLOW (v)
#define REX_DOUBLE_BAD(v)  OR_CHECK_DOUBLE_OVERFLOW (v)
#define REX_INT_ADD(a, b, d)    __builtin_add_overflow (a, b, d)
#define REX_INT_SUB(a, b, d)    __builtin_sub_overflow (a, b, d)
#define REX_INT_MUL(a, b, d)    __builtin_mul_overflow (a, b, d)
#define REX_FLOAT_ADD(a, b, d)  (*(d) = (a) + (b), REX_FLOAT_BAD (*(d)))
#define REX_FLOAT_SUB(a, b, d)  (*(d) = (a) - (b), REX_FLOAT_BAD (*(d)))
#define REX_FLOAT_MUL(a, b, d)  (*(d) = (a) * (b), REX_FLOAT_BAD (*(d)))
#define REX_DOUBLE_ADD(a, b, d) (*(d) = (a) + (b), REX_DOUBLE_BAD (*(d)))
#define REX_DOUBLE_SUB(a, b, d) (*(d) = (a) - (b), REX_DOUBLE_BAD (*(d)))
#define REX_DOUBLE_MUL(a, b, d) (*(d) = (a) * (b), REX_DOUBLE_BAD (*(d)))

#define REX_ARITH_KERNEL(name, ctype, COMPUTE, overflow_error) \
REX_INLINE int \
name##_rows (ROWSET_EXPR_STATE * x, const ROWSET_COL * col_a, const ROWSET_COL * col_b, ROWSET_COL * col_d, \
	     const ROWSET_MASK * rows, uint32_t a_mask, uint32_t b_mask) \
{ \
  const ctype *const __restrict a = (const ctype *) col_a->data, *const __restrict b = (const ctype *) col_b->data; \
  ctype *const __restrict d = (ctype *) col_d->data; \
  const uint32_t cnt = x->cnt; \
  uint32_t w, first, i; \
  for (w = 0, first = 0; first < cnt; w++, first += 64U) \
    { \
      const uint64_t nulls = rex_null_word (col_a, w) | rex_null_word (col_b, w); \
      const uint32_t n = cnt - first < 64U ? cnt - first : 64U; \
      uint64_t bad = 0; \
      col_d->null_bits[w] = nulls; \
      if ((rows->active_bits[w] & ~nulls) == 0) \
	{ \
	  continue; \
	} \
      for (i = 0; i < n; i++) \
	{ \
	  bad |= (uint64_t) (COMPUTE (a[(first + i) & a_mask], b[(first + i) & b_mask], &d[first + i])) << i; \
	} \
      bad &= rows->active_bits[w] & ~nulls; \
      if (__builtin_expect (bad != 0, 0)) \
	{ \
	  return rowset_expr_row_error (x, first + (uint32_t) __builtin_ctzll (bad), overflow_error); \
	} \
    } \
  return NO_ERROR; \
} \
\
static int \
name (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows) \
{ \
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b]; \
  ROWSET_COL *const d = x->vals[step->dst]; \
  if ((a->flags & b->flags & RCOL_FLAG_CONST) == 0) \
    { \
      if (b->flags & RCOL_FLAG_CONST) \
	{ \
	  return name##_rows (x, a, b, d, rows, UINT32_MAX, 0); \
	} \
      if (a->flags & RCOL_FLAG_CONST) \
	{ \
	  return name##_rows (x, a, b, d, rows, 0, UINT32_MAX); \
	} \
      return name##_rows (x, a, b, d, rows, UINT32_MAX, UINT32_MAX); \
    } \
  return name##_rows (x, a, b, d, rows, 0, 0); \
} \
\
static int \
name##_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step) \
{ \
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b]; \
  ROWSET_COL *const d = x->vals[step->dst]; \
  const uint64_t is_null = (a->null_bits[0] | b->null_bits[0]) & 1; \
  d->null_bits[0] = is_null; \
  if (!is_null && __builtin_expect (COMPUTE (*(const ctype *) a->data, *(const ctype *) b->data, (ctype *) d->data), 0)) \
    { \
      (void) rowset_expr_row_error (x, 0, overflow_error); \
      return ROWSET_EXPR_END; \
    } \
  return NO_ERROR; \
}

#define REX_INT_IS_ZERO(b)       ((b) == 0)
#define REX_FLOATING_IS_ZERO(b)  (fabs ((double) (b)) <= DBL_EPSILON)
#define REX_FLOAT_DIV_BAD(a, b, q)   REX_FLOAT_BAD (q)
#define REX_DOUBLE_DIV_BAD(a, b, q)  REX_DOUBLE_BAD (q)

/* the error of a / b, or NO_ERROR with the quotient in *d. An integer is looked at before the division, which would trap */
#define REX_INT_DIVIDE(name, ctype, OUT_OF_TYPE) \
REX_INLINE int \
name##_one (ctype a, ctype b, ctype * d) \
{ \
  if (__builtin_expect (REX_INT_IS_ZERO (b), 0)) \
    { \
      return ER_QPROC_ZERO_DIVIDE; \
    } \
  if (__builtin_expect (OUT_OF_TYPE (a, b), 0)) \
    { \
      return ER_QPROC_OVERFLOW_DIVISION; \
    } \
  *d = a / b; \
  return NO_ERROR; \
}

#define REX_FLOATING_DIVIDE(name, ctype, BAD) \
REX_INLINE int \
name##_one (ctype a, ctype b, ctype * d) \
{ \
  if (__builtin_expect (REX_FLOATING_IS_ZERO (b), 0)) \
    { \
      return ER_QPROC_ZERO_DIVIDE; \
    } \
  *d = a / b; \
  return __builtin_expect (BAD (a, b, *d), 0) ? ER_QPROC_OVERFLOW_DIVISION : NO_ERROR; \
}

#define REX_DIV_KERNEL(name, ctype) \
static int \
name (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows) \
{ \
  const ROWSET_COL *const col_a = x->vals[step->a], *const col_b = x->vals[step->b]; \
  ROWSET_COL *const col_d = x->vals[step->dst]; \
  const ctype *const __restrict a = (const ctype *) col_a->data, *const __restrict b = (const ctype *) col_b->data; \
  ctype *const __restrict d = (ctype *) col_d->data; \
  const uint32_t a_mask = rex_cell_mask (col_a), b_mask = rex_cell_mask (col_b), words = rex_words (x); \
  uint32_t w; \
  for (w = 0; w < words; w++) \
    { \
      const uint64_t nulls = rex_null_word (col_a, w) | rex_null_word (col_b, w); \
      uint64_t todo = rows->active_bits[w] & ~nulls; \
      col_d->null_bits[w] = nulls; \
      for (; todo != 0; todo &= todo - 1) \
	{ \
	  const uint32_t row = w * 64U + (uint32_t) __builtin_ctzll (todo); \
	  const int error = name##_one (a[row & a_mask], b[row & b_mask], &d[row]); \
	  if (__builtin_expect (error != NO_ERROR, 0)) \
	    { \
	      return rowset_expr_row_error (x, row, error); \
	    } \
	} \
    } \
  return NO_ERROR; \
} \
\
static int \
name##_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step) \
{ \
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b]; \
  ROWSET_COL *const d = x->vals[step->dst]; \
  const uint64_t is_null = (a->null_bits[0] | b->null_bits[0]) & 1; \
  int error; \
  d->null_bits[0] = is_null; \
  if (is_null) \
    { \
      return NO_ERROR; \
    } \
  error = name##_one (*(const ctype *) a->data, *(const ctype *) b->data, (ctype *) d->data); \
  if (__builtin_expect (error != NO_ERROR, 0)) \
    { \
      (void) rowset_expr_row_error (x, 0, error); \
      return ROWSET_EXPR_END; \
    } \
  return NO_ERROR; \
}

/* the numbers: X (suffix, C type, ADD, SUB, MUL) */
#define REX_NUMBER_TYPES(X) \
  X (short, short, REX_INT_ADD, REX_INT_SUB, REX_INT_MUL) \
  X (int, int, REX_INT_ADD, REX_INT_SUB, REX_INT_MUL) \
  X (bigint, DB_BIGINT, REX_INT_ADD, REX_INT_SUB, REX_INT_MUL) \
  X (float, float, REX_FLOAT_ADD, REX_FLOAT_SUB, REX_FLOAT_MUL) \
  X (double, double, REX_DOUBLE_ADD, REX_DOUBLE_SUB, REX_DOUBLE_MUL)

#define REX_ARITH_TYPE(suffix, ctype, ADD, SUB, MUL) \
REX_ARITH_KERNEL (rex_add_##suffix, ctype, ADD, ER_QPROC_OVERFLOW_ADDITION) \
REX_ARITH_KERNEL (rex_sub_##suffix, ctype, SUB, ER_QPROC_OVERFLOW_SUBTRACTION) \
REX_ARITH_KERNEL (rex_mul_##suffix, ctype, MUL, ER_QPROC_OVERFLOW_MULTIPLICATION) \
REX_DIV_KERNEL (rex_div_##suffix, ctype)

/* *INDENT-OFF* */
REX_INT_DIVIDE (rex_div_short, short, OR_CHECK_SHORT_DIV_OVERFLOW)
REX_INT_DIVIDE (rex_div_int, int, OR_CHECK_INT_DIV_OVERFLOW)
REX_INT_DIVIDE (rex_div_bigint, DB_BIGINT, OR_CHECK_BIGINT_DIV_OVERFLOW)
REX_FLOATING_DIVIDE (rex_div_float, float, REX_FLOAT_DIV_BAD)
REX_FLOATING_DIVIDE (rex_div_double, double, REX_DOUBLE_DIV_BAD)
REX_NUMBER_TYPES (REX_ARITH_TYPE)
/* *INDENT-ON* */

static int
rex_boolean (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const uint64_t *const t = REX_TRUE (x, step->a), *const u = REX_UNKNOWN (x, step->a);
  ROWSET_COL *const to = x->vals[step->dst];
  int *const d = (int *) to->data;
  const uint32_t cnt = x->cnt;
  uint32_t row;

  memcpy (to->null_bits, u, rex_words (x) * sizeof (uint64_t));
  for (row = 0; row < cnt; row++)
    {
      d[row] = (int) ((t[row / 64U] >> (row % 64U)) & 1);
    }
  return NO_ERROR;
}

static int
rex_row_boolean (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  ROWSET_COL *const to = x->vals[step->dst];

  to->null_bits[0] = *REX_UNKNOWN (x, step->a) & 1;
  *(int *) to->data = (int) (*REX_TRUE (x, step->a) & 1);
  return NO_ERROR;
}

/******************************************************************************
 * values that are not made from the operands alone
 ******************************************************************************/

REX_INLINE int
rex_get_value (const ROWSET_COL * col, uint32_t row, DB_VALUE * value)
{
  return rowset_get_dbval (col->owner, col->pos, rowset_cell (col, row), value);
}

/* the value into the cell of a row, which takes it over */
static int
rex_put_value (ROWSET_EXPR_STATE * x, ROWSET_COL * dst, uint32_t row, DB_VALUE * value)
{
  const uint32_t cell = rowset_cell (dst, row);
  const uint64_t bit = (uint64_t) 1 << (cell % 64U);
  uint32_t len;
  char *bytes;

  if (DB_IS_NULL (value))
    {
      dst->null_bits[cell / 64U] |= bit;
      return NO_ERROR;
    }
  dst->null_bits[cell / 64U] &= ~bit;
  switch (dst->fmt)
    {
    case RCOL_FMT_FIXED:
      memcpy ((char *) dst->data + (size_t) cell * dst->elem_size, &value->data, dst->elem_size);
      return NO_ERROR;
    case RCOL_FMT_SLICE:
      /* a temporary string can be copied into a column of the batch as it is, so it lives as long as the batch */
      len = (uint32_t) db_get_string_size (value);
      bytes = (char *) rowset_arena_alloc (&(dst->owner == x->temps ? x->rs : dst->owner)->arena, len);
      if (bytes != NULL)
	{
	  memcpy (bytes, db_get_string (value), len);
	  ((ROWSET_SLICE *) dst->data)[cell] = ROWSET_SLICE
	  {
	  bytes, len, 0};
	}
      (void) pr_clear_value (value);
      return bytes != NULL ? NO_ERROR : ER_OUT_OF_VIRTUAL_MEMORY;
    default:
      numeric_db_value_to_float_domain (value, dst->domain);
      ((DB_VALUE *) dst->data)[cell] = *value;
      return NO_ERROR;
    }
}

REX_INLINE int
rex_get_int (const ROWSET_COL * col, uint32_t row)
{
  return *(const int *) rowset_fixed (col, row);
}

/* NEXT_VALUE and CURRENT_VALUE; without a number of values to draw there is none */
static int
rex_serial_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  const OID *const serial = (const OID *) rowset_fixed (x->vals[step->a], row);
  const int cached_num = rex_get_int (x->vals[step->b], row);
  DB_VALUE value;
  int error = NO_ERROR;

  db_make_null (&value);
  if (step->op == REX_CURRENT_VALUE)
    {
      error = xserial_get_current_value (x->thread_p, &value, serial, cached_num);
    }
  else if (!rowset_is_null (x->vals[step->aux], row))
    {
      error = xserial_get_next_value (x->thread_p, &value, serial, cached_num, rex_get_int (x->vals[step->aux], row),
				      GENERATE_SERIAL, false);
    }
  return error == NO_ERROR ? rex_put_value (x, x->vals[step->dst], row, &value) : error;
}

static int
rex_set_variable_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  DB_VALUE name, value, result;
  int error;

  db_make_null (&result);
  error = rex_get_value (x->vals[step->a], row, &name);
  if (error == NO_ERROR)
    {
      error = rex_get_value (x->vals[step->b], row, &value);
    }
  if (error != NO_ERROR)
    {
      return error;
    }
  error = session_define_variable (x->thread_p, &name, &value, &result);
  (void) pr_clear_value (&value);
  return error == NO_ERROR ? rex_put_value (x, x->vals[step->dst], row, &result) : error;
}

static int
rex_get_variable_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  ROWSET_COL *const dst = x->vals[step->dst];
  DB_VALUE name, value;
  int error;

  db_make_null (&value);
  error = rex_get_value (x->vals[step->a], row, &name);
  if (error == NO_ERROR)
    {
      error = session_get_variable (x->thread_p, &name, &value);
    }
  if (error == NO_ERROR)
    {
      error = domain_session_variable_value (&value, dst->domain, db_get_string (&name));
    }
  if (error != NO_ERROR)
    {
      (void) pr_clear_value (&value);
      return error;
    }
  return rex_put_value (x, dst, row, &value);
}

static int
rex_session_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  DB_VALUE value;
  int error, row_count = -1;

  db_make_null (&value);
  if (step->op == REX_ROW_COUNT)
    {
      error = session_get_row_count (x->thread_p, &row_count);
      db_make_int (&value, row_count);
    }
  else
    {
      error = session_get_last_insert_id (x->thread_p, &value, true);
    }
  return error == NO_ERROR ? rex_put_value (x, x->vals[step->dst], row, &value) : error;
}

/* the RAND family. A seed gives a generator of its own: one for the row, or one that the rows of the execution share */
static int
rex_rand_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  const ROWSET_COL *const seed = step->op == REX_RAND_ONCE || step->a == ROWSET_EXPR_NONE ? NULL : x->vals[step->a];
  const bool has_seed = seed != NULL && !rowset_is_null (seed, row);
  ROWSET_COL *const dst = x->vals[step->dst];
  const uint32_t cell = rowset_cell (dst, row);
  struct drand48_data of_row, *from = &of_row;
  long number;
  double real;

  dst->null_bits[cell / 64U] &= ~((uint64_t) 1 << (cell % 64U));
  if (step->op == REX_RAND_ONCE || (!has_seed && (step->flags & REX_FLAG_NULL_IS_RAND)))
    {
      number = x->ctx->stmt_const.lrand;
      real = x->ctx->stmt_const.drand;
    }
  else
    {
      if (!has_seed)
	{
	  from = qmgr_get_rand_buf (x->thread_p);
	}
      else if (step->op == REX_RAND)
	{
	  srand48_r ((long) rex_get_int (seed, row), from);
	}
      else
	{
	  from = &x->rands[step->aux];
	  if (x->done[step->dst] == 0)
	    {
	      srand48_r ((long) rex_get_int (seed, row), from);
	      x->done[step->dst] = 1;
	    }
	}
      if (dst->type_id == DB_TYPE_DOUBLE)
	{
	  drand48_r (from, &real);
	}
      else
	{
	  lrand48_r (from, &number);
	}
    }
  if (dst->type_id == DB_TYPE_DOUBLE)
    {
      ((double *) dst->data)[cell] = real;
    }
  else
    {
      ((int *) dst->data)[cell] = (int) number;
    }
  return NO_ERROR;
}

static int
rex_sys_guid_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  DB_VALUE value;
  const int error = db_uuidv4 (&value);

  return error == NO_ERROR ? rex_put_value (x, x->vals[step->dst], row, &value) : error;
}

/* the transaction owns the file: it is deleted at its end unless a row that was stored names it */
static int
rex_make_file_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  const ROWSET_COL *const from = x->vals[step->a];
  ROWSET_COL *const dst = x->vals[step->dst];
  DB_VALUE bytes, file;
  int error;

  db_make_null (&file);
  if (rowset_is_null (from, row))
    {
      return rex_put_value (x, dst, row, &file);
    }
  error = rex_get_value (from, row, &bytes);
  if (error != NO_ERROR)
    {
      return error;
    }
  switch (from->type_id)
    {
    case DB_TYPE_BIT:
    case DB_TYPE_VARBIT:
      error = db_bit_to_bfile (&bytes, &file);
      break;
    case DB_TYPE_BLOB:
      error = db_blob_to_bfile (&bytes, &file);
      break;
    case DB_TYPE_CLOB:
      error = db_clob_to_cfile (&bytes, &file);
      break;
    default:
      error = dst->type_id == DB_TYPE_BFILE ? db_char_to_bfile (&bytes, &file) : db_char_to_cfile (&bytes, &file);
      break;
    }
  (void) pr_clear_value (&bytes);
  if (error != NO_ERROR)
    {
      (void) pr_clear_value (&file);
      return error;
    }
  return rex_put_value (x, dst, row, &file);
}

/* the wanted rows in their order, up to the first with an error, which is set */
#define REX_EACH_ROW(name) \
static int \
name (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows) \
{ \
  const uint32_t words = rex_words (x); \
  uint32_t w; \
  for (w = 0; w < words; w++) \
    { \
      uint64_t todo = rows->active_bits[w]; \
      for (; todo != 0; todo &= todo - 1) \
	{ \
	  const uint32_t row = w * 64U + (uint32_t) __builtin_ctzll (todo); \
	  if (__builtin_expect (name##_one (x, step, row) != NO_ERROR, 0)) \
	    { \
	      return rowset_expr_row_error_set (x, row); \
	    } \
	} \
    } \
  return NO_ERROR; \
}

/* *INDENT-OFF* */
REX_EACH_ROW (rex_serial)
REX_EACH_ROW (rex_set_variable)
REX_EACH_ROW (rex_get_variable)
REX_EACH_ROW (rex_session)
REX_EACH_ROW (rex_rand)
REX_EACH_ROW (rex_sys_guid)
REX_EACH_ROW (rex_make_file)
/* *INDENT-ON* */

#if defined (CUBRID_UNIT_TEST_ENABLED)
int (*rowset_expr_Test_fn) (ROWSET_EXPR_STATE * x, uint32_t aux, uint32_t row, const ROWSET_COL * a, ROWSET_COL * dst);

static int
rex_test (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint32_t row;

  for (row = 0; row < x->cnt; row++)
    {
      if ((rows->active_bits[row / 64U] >> (row % 64U)) & 1
	  && rowset_expr_Test_fn (x, step->aux, row, x->vals[step->a], x->vals[step->dst]) != NO_ERROR)
	{
	  return rowset_expr_row_error_set (x, row);
	}
    }
  return NO_ERROR;
}
#endif

/******************************************************************************
 * the functions of a step
 ******************************************************************************/

#define REX_FORMS(name) if (row != NULL) { *row = name##_row; } return name
#define REX_FORMS2(name, row_name) if (row != NULL) { *row = row_name; } return name

#define REX_COMPARE_CASES(suffix) \
  switch (op) \
    { \
    case REX_EQ: \
    case REX_NULLSAFE_EQ: \
      REX_FORMS (rex_eq_##suffix); \
    case REX_NE: \
      REX_FORMS (rex_ne_##suffix); \
    case REX_LT: \
      REX_FORMS (rex_lt_##suffix); \
    default: \
      REX_FORMS (rex_le_##suffix); \
    }

#define REX_ARITH_CASES(suffix) \
  switch (op) \
    { \
    case REX_ADD: \
      REX_FORMS (rex_add_##suffix); \
    case REX_SUB: \
      REX_FORMS (rex_sub_##suffix); \
    case REX_MUL: \
      REX_FORMS (rex_mul_##suffix); \
    default: \
      REX_FORMS (rex_div_##suffix); \
    }

static ROWSET_EXPR_FN
rex_compare_forms (uint32_t op, int type_id, ROWSET_EXPR_ROW_FN * row)
{
  switch (type_id)
    {
    case DB_TYPE_SHORT:
      REX_COMPARE_CASES (short);
    case DB_TYPE_INTEGER:
      REX_COMPARE_CASES (int);
    case DB_TYPE_BIGINT:
      REX_COMPARE_CASES (bigint);
    case DB_TYPE_FLOAT:
      REX_COMPARE_CASES (float);
    case DB_TYPE_DOUBLE:
      REX_COMPARE_CASES (double);
    case DB_TYPE_DATE:
    case DB_TYPE_TIME:
    case DB_TYPE_TIMESTAMP:
    case DB_TYPE_TIMESTAMPLTZ:
      REX_COMPARE_CASES (seconds);
    case DB_TYPE_DATETIME:
    case DB_TYPE_DATETIMELTZ:
      REX_COMPARE_CASES (datetime);
    case DB_TYPE_TIMESTAMPTZ:
      REX_COMPARE_CASES (timestamptz);
    case DB_TYPE_DATETIMETZ:
      REX_COMPARE_CASES (datetimetz);
    default:
      return NULL;
    }
}

static ROWSET_EXPR_FN
rex_arith_forms (uint32_t op, int type_id, ROWSET_EXPR_ROW_FN * row)
{
  switch (type_id)
    {
    case DB_TYPE_SHORT:
      REX_ARITH_CASES (short);
    case DB_TYPE_INTEGER:
      REX_ARITH_CASES (int);
    case DB_TYPE_BIGINT:
      REX_ARITH_CASES (bigint);
    case DB_TYPE_FLOAT:
      REX_ARITH_CASES (float);
    case DB_TYPE_DOUBLE:
      REX_ARITH_CASES (double);
    default:
      return NULL;
    }
}

static ROWSET_EXPR_FN
rex_widen_forms (int from, int to, ROWSET_EXPR_ROW_FN * row)
{
  switch (from)
    {
    case DB_TYPE_SHORT:
      switch (to)
	{
	case DB_TYPE_INTEGER:
	  REX_FORMS (rex_widen_short_int);
	case DB_TYPE_BIGINT:
	  REX_FORMS (rex_widen_short_bigint);
	case DB_TYPE_FLOAT:
	  REX_FORMS (rex_widen_short_float);
	default:
	  REX_FORMS (rex_widen_short_double);
	}
    case DB_TYPE_INTEGER:
      switch (to)
	{
	case DB_TYPE_BIGINT:
	  REX_FORMS (rex_widen_int_bigint);
	case DB_TYPE_FLOAT:
	  REX_FORMS (rex_widen_int_float);
	default:
	  REX_FORMS (rex_widen_int_double);
	}
    case DB_TYPE_BIGINT:
      if (to == DB_TYPE_FLOAT)
	{
	  REX_FORMS (rex_widen_bigint_float);
	}
      REX_FORMS (rex_widen_bigint_double);
    default:
      REX_FORMS (rex_widen_float_double);
    }
}

/* the functions of a step rowset_expr_validate () accepted; row is not written for a step without a row form */
static ROWSET_EXPR_FN
rex_forms (const ROWSET_EXPR_VALUE * values, const ROWSET_EXPR_STEP * step, ROWSET_EXPR_ROW_FN * row)
{
  switch (step->op)
    {
    case REX_FILTER_PART:
      REX_FORMS2 (rex_filter_part, rex_row_filter_part);
    case REX_FILTER_LAST:
      REX_FORMS2 (rex_filter_last, rex_row_filter_last);
    case REX_ROWS_NOT_FALSE:
      REX_FORMS2 (rex_rows_not_false, rex_row_not_false);
    case REX_ROWS_NOT_TRUE:
      REX_FORMS2 (rex_rows_not_true, rex_row_not_true);
    case REX_ROWS_TRUE:
      REX_FORMS2 (rex_rows_true, rex_row_true);
    case REX_ROWS_NOT_NULL:
      REX_FORMS2 (rex_rows_not_null, rex_row_not_null);
    case REX_AND:
      REX_FORMS2 (rex_and, rex_row_and);
    case REX_OR:
      REX_FORMS2 (rex_or, rex_row_or);
    case REX_NOT:
      REX_FORMS2 (rex_not, rex_row_not);
    case REX_IS_NULL:
      REX_FORMS2 (rex_is_null, rex_row_is_null);
    case REX_EQ:
    case REX_NE:
    case REX_LT:
    case REX_LE:
    case REX_NULLSAFE_EQ:
      return rex_compare_forms (step->op, step->type_id, row);
    case REX_COMPARE:
      REX_FORMS2 (rex_compare, rex_row_compare);
    case REX_LOAD:
      return rex_load;
    case REX_SET_NULL:
      return rex_set_null;
    case REX_COPY:
      return rex_copy;
    case REX_WIDEN:
      return rex_widen_forms (step->type_id, values[step->dst].type_id, row);
    case REX_ADD:
    case REX_SUB:
    case REX_MUL:
    case REX_DIV:
      return rex_arith_forms (step->op, step->type_id, row);
    case REX_BOOLEAN:
      REX_FORMS2 (rex_boolean, rex_row_boolean);
    case REX_NEXT_VALUE:
    case REX_CURRENT_VALUE:
      return rex_serial;
    case REX_SET_VARIABLE:
      return rex_set_variable;
    case REX_GET_VARIABLE:
      return rex_get_variable;
    case REX_ROW_COUNT:
    case REX_LAST_INSERT_ID:
      return rex_session;
    case REX_RAND_ONCE:
    case REX_RAND:
    case REX_RAND_SEQUENCE:
      return rex_rand;
    case REX_SYS_GUID:
      return rex_sys_guid;
    case REX_MAKE_FILE:
      return rex_make_file;
#if defined (CUBRID_UNIT_TEST_ENABLED)
    case REX_TEST:
      return rex_test;
#endif
    default:
      assert (false);
      return NULL;
    }
}

ROWSET_EXPR_FN
rowset_expr_fn (const ROWSET_EXPR_VALUE * values, const ROWSET_EXPR_STEP * step)
{
  return rex_forms (values, step, NULL);
}

/* NULL for a step without a row form */
ROWSET_EXPR_ROW_FN
rowset_expr_row_fn (const ROWSET_EXPR_VALUE * values, const ROWSET_EXPR_STEP * step)
{
  ROWSET_EXPR_ROW_FN row = NULL;

  (void) rex_forms (values, step, &row);
  return row;
}
