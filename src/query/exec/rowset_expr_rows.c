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
 * rowset_expr_rows.c - which rows a block of a program works on, the filter of the batch, and the conditions over bits (CBRD-28933)
 */

#include "rowset_expr_loops.h"

#include <assert.h>
#include <string.h>

#include "set_object.h"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/******************************************************************************
 * the rows
 ******************************************************************************/

/* *INDENT-OFF* */
/* mask gets the wanted rows of bits (TRUE, UNKNOWN); ROWSET_EXPR_JUMP when there is none */
template <typename F>
REX_INLINE int
rex_make_rows (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows, F bits_of)
{
  const uint64_t *const is_true = REX_TRUE (x, step->a), *const is_unknown = REX_UNKNOWN (x, step->a);
  ROWSET_MASK *const mask = x->masks[step->dst];
  const uint32_t words = rex_words (x);
  uint32_t w, cnt = 0;

  for (w = 0; w < words; w++)
    {
      const uint64_t bits = rows->active_bits[w] & bits_of (is_true[w], is_unknown[w]);

      mask->active_bits[w] = bits;
      cnt += (uint32_t) __builtin_popcountll (bits);
    }
  mask->active_cnt = (uint16_t) cnt;
  return cnt == 0 ? ROWSET_EXPR_JUMP : NO_ERROR;
}
/* *INDENT-ON* */

/* *INDENT-OFF* */
int
rex_rows_not_false (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  return rex_make_rows (x, step, rows, [] (uint64_t t, uint64_t u) { return t | u; });
}

int
rex_rows_not_true (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  return rex_make_rows (x, step, rows, [] (uint64_t t, uint64_t) { return ~t; });
}

int
rex_rows_true (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  return rex_make_rows (x, step, rows, [] (uint64_t t, uint64_t) { return t; });
}
/* *INDENT-ON* */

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

/* a concatenation under oracle_style_empty_string, where a NULL is an empty string: its right operand counts for every row */
bool
rex_null_is_empty (const ROWSET_EXPR_STEP * step)
{
  return (step->flags & REX_FLAG_CONCAT) && prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
}

/* the one row leaves the rowset, and the program ends: both jump to its end */
REX_INLINE int
rex_row_leaves (ROWSET_EXPR_STATE * x)
{
  x->masks[0]->active_bits[0] = 0;
  x->masks[0]->active_cnt = 0;
  return ROWSET_EXPR_END;
}

int
rex_row_not_false (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return ((*REX_TRUE (x, step->a) | *REX_UNKNOWN (x, step->a)) & 1) ? NO_ERROR : ROWSET_EXPR_JUMP;
}

int
rex_row_not_true (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return (*REX_TRUE (x, step->a) & 1) ? ROWSET_EXPR_JUMP : NO_ERROR;
}

int
rex_row_true (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return (*REX_TRUE (x, step->a) & 1) ? NO_ERROR : ROWSET_EXPR_JUMP;
}

/* the rows whose collection has an element, for the value that is compared with it. One that cannot be read counts as one
 * with elements: REX_SOME then meets the error */
int
rex_rows_elements (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const col = x->vals[step->a];
  ROWSET_MASK *const mask = x->masks[step->dst];
  const uint32_t words = rex_words (x);
  uint32_t w, cnt = 0;

  for (w = 0; w < words; w++)
    {
      uint64_t todo = rows->active_bits[w] & ~rex_null_word (col, w), bits = 0;

      for (; todo != 0; todo &= todo - 1)
	{
	  const uint32_t row = w * 64U + (uint32_t) __builtin_ctzll (todo);

	  bits |= set_size (db_get_set (rowset_dbval (col, row))) != 0 ? todo & (0 - todo) : 0;
	}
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

int
rex_row_elements (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const ROWSET_COL *const col = x->vals[step->a];

  if (!(col->null_bits[0] & 1) && set_size (db_get_set ((const DB_VALUE *) col->data)) != 0)
    {
      return NO_ERROR;
    }
  rex_no_operand (x, step, 1);
  return ROWSET_EXPR_JUMP;
}

/* XOR begins: its left side is for all rows, and the bits a keep them for the right one */
int
rex_rows_all (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  ROWSET_MASK *const mask = x->masks[step->dst];
  const size_t size = rex_words (x) * sizeof (uint64_t);

  x->xor_depth++;
  memcpy (REX_TRUE (x, step->a), rows->active_bits, size);
  memcpy (mask->active_bits, rows->active_bits, size);
  mask->active_cnt = rows->active_cnt;
  return mask->active_cnt == 0 ? ROWSET_EXPR_JUMP : NO_ERROR;
}

int
rex_row_all (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  static_assert (ROWSET_EXPR_MAX_MASKS <= 32U,
		 "every XOR in another one has a mask of its own, and a bit in xor_failed");
  x->xor_depth++;
  x->xor_failed <<= 1;
  return NO_ERROR;
}

/* its right side: the same rows, up to the one with the kept error, whose error it can replace */
int
rex_rows_again (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const uint64_t *const kept = REX_TRUE (x, step->a);
  ROWSET_MASK *const mask = x->masks[step->dst];
  const uint32_t words = rex_words (x);
  const uint32_t end = x->error_row == ROWSET_EXPR_NO_ROW ? x->cnt : x->error_row + 1;
  uint32_t w, cnt = 0;

  for (w = 0; w < words; w++)
    {
      mask->active_bits[w] = rowset_expr_rows_before (kept[w], w, end);
      cnt += (uint32_t) __builtin_popcountll (mask->active_bits[w]);
    }
  mask->active_cnt = (uint16_t) cnt;
  return cnt == 0 ? ROWSET_EXPR_JUMP : NO_ERROR;
}

int
rex_row_again (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return NO_ERROR;
}

/* the rows whose value is NULL, for the operand that takes its place */
int
rex_rows_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const col = x->vals[step->a];
  ROWSET_MASK *const mask = x->masks[step->dst];
  const uint32_t words = rex_words (x);
  uint32_t w, cnt = 0;

  for (w = 0; w < words; w++)
    {
      const uint64_t bits = rows->active_bits[w] & rex_null_word (col, w);

      mask->active_bits[w] = bits;
      cnt += (uint32_t) __builtin_popcountll (bits);
    }
  mask->active_cnt = (uint16_t) cnt;
  return cnt == 0 ? ROWSET_EXPR_JUMP : NO_ERROR;
}

int
rex_row_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  return (x->vals[step->a]->null_bits[0] & 1) ? NO_ERROR : ROWSET_EXPR_JUMP;
}

/* the rows for a right operand */
int
rex_rows_not_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const left = x->vals[step->a];
  ROWSET_MASK *const mask = x->masks[step->dst];
  const uint32_t words = rex_words (x);
  const uint64_t all = rex_null_is_empty (step) ? ~(uint64_t) 0 : 0;
  uint32_t w, cnt = 0;

  for (w = 0; w < words; w++)
    {
      const uint64_t bits = rows->active_bits[w] & (all | ~rex_null_word (left, w));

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

int
rex_row_not_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  if (!(x->vals[step->a]->null_bits[0] & 1) || rex_null_is_empty (step))
    {
      return NO_ERROR;
    }
  rex_no_operand (x, step, 1);
  return ROWSET_EXPR_JUMP;
}

/* a term of the condition of the rowset, but the last: who is FALSE leaves the rowset, so that nothing is decoded or
 * computed for it any more. Who is UNKNOWN stays, for the row path asks the next term for it too, and that one can fail */
int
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

int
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

int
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

int
rex_row_filter_last (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  if (!(*REX_TRUE (x, step->a) & 1) || (step->b != ROWSET_EXPR_NONE && (*REX_UNKNOWN (x, step->b) & 1)))
    {
      return rex_row_leaves (x);
    }
  return NO_ERROR;
}

/******************************************************************************
 * conditions over bits
 ******************************************************************************/

/* A term that was not asked for a row has no bit there. AND asks it only where the result so far is not FALSE, OR where it
 * is not TRUE; at the other rows the result so far stays */
int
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

int
rex_row_and (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t t2 = *REX_TRUE (x, step->a), u2 = *REX_UNKNOWN (x, step->a);

  *u = (*u & (t2 | u2)) | (*t & u2);
  *t &= t2;
  return NO_ERROR;
}

int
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

int
rex_row_or (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);

  *t |= *REX_TRUE (x, step->a);
  *u = (*u | *REX_UNKNOWN (x, step->a)) & ~*t;
  return NO_ERROR;
}

/* the rows that are FALSE are those asked without a bit */
int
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

int
rex_row_not (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const uint64_t unknown = *REX_UNKNOWN (x, step->a) & 1;

  *REX_TRUE (x, step->dst) = ~(*REX_TRUE (x, step->a) | unknown) & 1;
  *REX_UNKNOWN (x, step->dst) = unknown;
  return NO_ERROR;
}

/* UNKNOWN when a side is. Both sides ran, and the error that stays is the last one */
int
rex_xor (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t *const t2 = REX_TRUE (x, step->a), *const u2 = REX_UNKNOWN (x, step->a);
  const uint32_t words = rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      u[w] |= u2[w];
      t[w] = (t[w] ^ t2[w]) & ~u[w];
    }
  if (--x->xor_depth == 0 && rowset_expr_has_error (x))
    {
      rowset_expr_end_xor (x);
    }
  return NO_ERROR;
}

int
rex_row_xor (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  bool failed;

  *u |= *REX_UNKNOWN (x, step->a);
  *t = (*t ^ *REX_TRUE (x, step->a)) & ~*u;
  x->xor_depth--;
  failed = x->xor_failed & 1U;
  x->xor_failed >>= 1;
  return failed ? ROWSET_EXPR_FAILED : NO_ERROR;
}

int
rex_is (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint64_t *const t = REX_TRUE (x, step->dst), *const u = REX_UNKNOWN (x, step->dst);
  const uint64_t *const t2 = REX_TRUE (x, step->a), *const u2 = REX_UNKNOWN (x, step->a);
  const uint32_t words = rex_words (x);
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      const uint64_t is_true = t2[w], is_unknown = u2[w];

      t[w] = rows->active_bits[w] & (step->aux == V_TRUE ? is_true
				     : step->aux == V_UNKNOWN ? is_unknown : ~(is_true | is_unknown));
      u[w] = 0;
    }
  return NO_ERROR;
}

int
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

int
rex_row_is_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  *REX_TRUE (x, step->dst) = x->vals[step->a]->null_bits[0] & 1;
  *REX_UNKNOWN (x, step->dst) = 0;
  return NO_ERROR;
}
