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
 * rowset_string.c - compare, hash and match the strings of rowset columns by one rule (CBRD-28989)
 */

#include "rowset_string.h"

#include <assert.h>
#include <string.h>

#include "dbtype.h"
#include "domain_rules.h"
#include "exec_test_hooks.h"
#include "error_manager.h"
#include "language_support.h"
#include "memory_hash.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "query_evaluator.h"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define RS_WORDS(cnt) (((cnt) + 63U) / 64U)

/* the results of a comparison an operator is true for */
#define RS_LT 0x1U
#define RS_EQ 0x2U
#define RS_GT 0x4U

/* word w of the NULL rows of a column; every row of a constant column is as its row 0 */
static inline uint64_t
rs_null_word (const ROWSET_COL * col, uint32_t w)
{
  return (col->flags & RCOL_FLAG_CONST) ? (uint64_t) 0 - (col->null_bits[0] & 1) : col->null_bits[w];
}

/* ANDed with a row it gives the row's element (rowset_cell ()) without a branch for each row */
static inline uint32_t
rs_cell_mask (const ROWSET_COL * col)
{
  return (col->flags & RCOL_FLAG_CONST) ? 0 : UINT32_MAX;
}

/* a cell as a value; the column can be a constant one of a rowset with fewer rows */
static int
rs_get_value (const ROWSET_COL * col, uint32_t row, DB_VALUE * value)
{
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_STEP_DBVAL);
  return rowset_get_dbval (col->owner, col->pos, rowset_cell (col, row), value);
}

/* most values point into the rowset and own nothing */
static inline void
rs_give_back (DB_VALUE * value)
{
  if (value->need_clear)
    {
      (void) pr_clear_value (value);
    }
}

/*
 * rowset_str_cmp_settle () - settle how the strings of two columns compare and hash
 *   compare(in): the comparison decided for the pair, in the order of the columns; the rule keeps the pointer
 *   domain_a(in), domain_b(in): the domains the columns' values have (see the head of rowset_string.h)
 *   rule(out):
 */
void
rowset_str_cmp_settle (const DOMAIN_COMPARE * compare, const TP_DOMAIN * domain_a, const TP_DOMAIN * domain_b,
		       ROWSET_STR_CMP * rule)
{
  const DB_TYPE type_a = TP_DOMAIN_TYPE (domain_a), type_b = TP_DOMAIN_TYPE (domain_b);
  LANG_SORT_KEY_KIND kind;

  rule->compare = compare;
  rule->coll = NULL;
  rule->ti = false;
  rule->length_tells = false;
  if (compare->method != DOMAIN_COMPARE_DIRECT || !TP_IS_CHAR_TYPE (type_a) || !TP_IS_CHAR_TYPE (type_b)
      || TP_DOMAIN_CODESET (domain_a) != TP_DOMAIN_CODESET (domain_b))
    {
      return;
    }
  rule->coll = lang_get_collation (compare->collation);
  /* as mr_cmpval_char () and mr_cmpval_string () */
  rule->ti = prm_get_bool_value (PRM_ID_IGNORE_TRAILING_SPACE) || (type_a == DB_TYPE_CHAR && type_b == DB_TYPE_CHAR);
  /* these two kinds are the collations of lang_fastcmp_byte (), which ends with the difference of the lengths */
  kind = lang_sort_key_kind (rule->coll, rule->ti);
  rule->length_tells = !rule->ti && (kind == LANG_SORT_KEY_BYTE_UNIT || kind == LANG_SORT_KEY_BYTE_VARINT);
}

/* one row by the call of the row path, read by the operator as eval_rel_result () reads it */
static int
rs_compare_row (const ROWSET_STR_CMP * rule, REL_OP op, unsigned int wanted, const ROWSET_COL * a,
		const ROWSET_COL * b, uint32_t row, DB_LOGICAL * result)
{
  DB_VALUE value[2];
  DB_VALUE_COMPARE_RESULT c;
  bool can_compare = true;
  int error;

  if (a->fmt == RCOL_FMT_SLICE && b->fmt == RCOL_FMT_SLICE
      && (((const ROWSET_SLICE *) a->data)[row & rs_cell_mask (a)].flags
	  & ((const ROWSET_SLICE *) b->data)[row & rs_cell_mask (b)].flags & RCOL_SLICE_MAX))
    {
      *result = (wanted & RS_EQ) ? V_TRUE : V_FALSE;	/* mr_cmpval_string () says so too, after an assert */
      return NO_ERROR;
    }
  db_make_null (&value[0]);
  db_make_null (&value[1]);
  error = rs_get_value (a, row, &value[0]);
  if (error == NO_ERROR)
    {
      error = rs_get_value (b, row, &value[1]);
    }
  if (error == NO_ERROR)
    {
      c = eval_compare_values_resolved (NULL, rule->compare, NULL, &value[0], &value[1], op == R_EQ_TORDER,
					&can_compare);
      if (!can_compare)
	{
	  ASSERT_ERROR_AND_SET (error);
	}
      else if (c == DB_UNK)
	{
	  *result = (op == R_NULLSAFE_EQ) ? V_FALSE : V_UNKNOWN;
	}
      else
	{
	  *result = (wanted & (c == DB_LT ? RS_LT : c == DB_EQ ? RS_EQ : RS_GT)) ? V_TRUE : V_FALSE;
	}
    }
  rs_give_back (&value[0]);
  rs_give_back (&value[1]);
  return error;
}

#define RS_SHORT_STRING 32U	/* up to here a comparison in place is cheaper than the call of memcmp () */

/* the place in memory of the first of size bytes that is not 0 in the difference of two words of size bytes */
static inline uint32_t
rs_first_byte (uint64_t difference, uint32_t size)
{
#if __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
  return (uint32_t) __builtin_ctzll (difference) / 8;
#else
  return (uint32_t) __builtin_clzll (difference) / 8 - ((uint32_t) sizeof (difference) - size);
#endif
}

/* the first byte in which two strings of len bytes differ, or len. The last word of a string overlaps the one before */
static inline uint32_t
rs_first_difference (const char *a, const char *b, uint32_t len)
{
  uint64_t a8, b8;
  uint32_t a4, b4, at;

  if (len >= sizeof (a8))
    {
      for (at = 0;; at = MIN (at + (uint32_t) sizeof (a8), len - (uint32_t) sizeof (a8)))
	{
	  memcpy (&a8, a + at, sizeof (a8));
	  memcpy (&b8, b + at, sizeof (b8));
	  if (a8 != b8)
	    {
	      return at + rs_first_byte (a8 ^ b8, sizeof (a8));
	    }
	  if (at + sizeof (a8) == len)
	    {
	      return len;
	    }
	}
    }
  if (len >= sizeof (a4))
    {
      memcpy (&a4, a, sizeof (a4));
      memcpy (&b4, b, sizeof (b4));
      if (a4 != b4)
	{
	  return rs_first_byte (a4 ^ b4, sizeof (a4));
	}
      at = len - (uint32_t) sizeof (a4);
      memcpy (&a4, a + at, sizeof (a4));
      memcpy (&b4, b + at, sizeof (b4));
      return a4 != b4 ? at + rs_first_byte (a4 ^ b4, sizeof (a4)) : len;
    }
  for (at = 0; at < len && a[at] == b[at]; at++)
    {
      ;
    }
  return at;
}

/* whether a byte that differs makes two strings of a rule with length_tells unequal: lang_fastcmp_byte () weighs byte by
 * byte, a space as 0, so two bytes of one weight are the only ones after which the strings can still be equal */
static inline bool
rs_bytes_weigh_the_same (const LANG_COLLATION * coll, unsigned char a, unsigned char b)
{
  return (a == ' ' ? 0 : coll->coll.weights[a]) == (b == ' ' ? 0 : coll->coll.weights[b]);
}

/*
 * rs_equal_to_constant () - the rows of one word whose string is k, a constant of at most RS_SHORT_STRING bytes; the rule
 *			     has length_tells
 *   return: a bit for each row that is equal
 *   slices(in): the strings of the word's rows
 *   todo(in/out): the rows to compare; then those this loop did not decide, which it takes for unequal
 *
 * This is the filter every index-less lookup makes, so it has a loop of its own, small enough for the registers.
 */
static __attribute__ ((noinline)) uint64_t
rs_equal_to_constant (const ROWSET_STR_CMP * rule, const ROWSET_SLICE * slices, const ROWSET_SLICE * k, uint64_t * todo)
{
  const char *const bytes = k->ptr;
  const uint32_t len = k->len;
  uint64_t yes = 0, undecided = 0, rest;

  for (rest = *todo; rest != 0; rest &= rest - 1)
    {
      const ROWSET_SLICE *const slice = &slices[__builtin_ctzll (rest)];
      uint32_t at;

      if (unlikely (slice->flags != 0))
	{
	  undecided |= rest & (0 - rest);
	  continue;
	}
      if (slice->len != len)
	{
	  continue;
	}
      at = rs_first_difference (slice->ptr, bytes, len);
      if (at == len)
	{
	  yes |= rest & (0 - rest);
	}
      else if (rs_bytes_weigh_the_same (rule->coll, (unsigned char) slice->ptr[at], (unsigned char) bytes[at]))
	{
	  undecided |= rest & (0 - rest);
	}
    }
  *todo = undecided;
  return yes;
}

/* RS_LT, RS_EQ or RS_GT; for equality, which asks only whether two strings are equal, any of the first two for unequal */
static inline __attribute__ ((always_inline))
     unsigned int
       rs_compare_slices (const ROWSET_STR_CMP * rule, const ROWSET_SLICE * a, const ROWSET_SLICE * b, bool equality)
{
  int c;

  if (equality && rule->length_tells)
    {
      if (a->len != b->len)
	{
	  return RS_LT;
	}
      if (a->len <= RS_SHORT_STRING)
	{
	  const uint32_t at = rs_first_difference (a->ptr, b->ptr, a->len);

	  if (at == a->len)
	    {
	      return RS_EQ;
	    }
	  if (!rs_bytes_weigh_the_same (rule->coll, (unsigned char) a->ptr[at], (unsigned char) b->ptr[at]))
	    {
	      return RS_LT;
	    }
	}
    }
  if (equality && a->len == b->len && memcmp (a->ptr, b->ptr, a->len) == 0)
    {
      return RS_EQ;
    }
  c = rule->coll->fastcmp (rule->coll, (const unsigned char *) a->ptr, (int) a->len, (const unsigned char *) b->ptr,
			   (int) b->len, rule->ti);
  return c < 0 ? RS_LT : c == 0 ? RS_EQ : RS_GT;
}

/* the results of a comparison that op is true for */
static inline unsigned int
rs_wanted (REL_OP op)
{
  switch (op)
    {
    case R_EQ:
    case R_EQ_TORDER:
    case R_NULLSAFE_EQ:
      return RS_EQ;
    case R_NE:
      return RS_LT | RS_GT;
    case R_LT:
      return RS_LT;
    case R_LE:
      return RS_LT | RS_EQ;
    case R_GT:
      return RS_GT;
    default:
      assert (op == R_GE);
      return RS_GT | RS_EQ;
    }
}

/* the loop of rowset_str_compare (); equality and direct are constants of its callers. equality: the operator asks only
 * whether the strings are equal, which their bytes answer most of the time. direct: the rule has a collation */
static inline __attribute__ ((always_inline))
     int
       rs_compare_rows (const ROWSET_STR_CMP * rule, REL_OP op, unsigned int wanted, const ROWSET_COL * a,
			const ROWSET_COL * b, const ROWSET_MASK * rows, uint32_t cnt, uint64_t * is_true,
			uint64_t * is_unknown, uint32_t * error_row, bool equality, bool direct)
{
  const ROWSET_SLICE *slices_a = (const ROWSET_SLICE *) a->data;
  const ROWSET_SLICE *slices_b = (const ROWSET_SLICE *) b->data;
  const uint32_t mask_a = rs_cell_mask (a), mask_b = rs_cell_mask (b);
  const bool null_is_value = (op == R_EQ_TORDER || op == R_NULLSAFE_EQ);
  /* the constant of an equality with one, and the strings of the other side */
  const ROWSET_SLICE *const k = (mask_a != 0 && mask_b == 0) ? slices_b : (mask_a == 0
									   && mask_b != 0) ? slices_a : NULL;
  const ROWSET_SLICE *const strings = mask_a != 0 ? slices_a : slices_b;
  const bool short_constant = equality && direct && rule->length_tells && k != NULL && k->flags == 0
    && k->len <= RS_SHORT_STRING;
  uint32_t w, row;

  for (w = 0; w < RS_WORDS (cnt); w++)
    {
      const uint64_t null_a = rs_null_word (a, w), null_b = rs_null_word (b, w);
      uint64_t todo = rows->active_bits[w] & ~(null_a | null_b);
      uint64_t yes = null_is_value ? rows->active_bits[w] & null_a & null_b : 0;
      uint64_t unknown = null_is_value ? 0 : rows->active_bits[w] & (null_a | null_b);

      if (short_constant && todo != 0)
	{
	  const uint64_t asked = todo;
	  const uint64_t equal = rs_equal_to_constant (rule, strings + w * 64U, k, &todo);

	  yes |= wanted == RS_EQ ? equal : asked & ~(equal | todo);
	}
      for (; todo != 0; todo &= todo - 1)
	{
	  const uint64_t bit = todo & (0 - todo);

	  row = w * 64U + (uint32_t) __builtin_ctzll (todo);
	  if (direct && likely ((slices_a[row & mask_a].flags | slices_b[row & mask_b].flags) == 0))
	    {
	      const ROWSET_SLICE *sa = &slices_a[row & mask_a], *sb = &slices_b[row & mask_b];

	      yes |= (wanted & rs_compare_slices (rule, sa, sb, equality)) != 0 ? bit : 0;
	    }
	  else
	    {
	      DB_LOGICAL result = V_ERROR;
	      const int error = rs_compare_row (rule, op, wanted, a, b, row, &result);

	      if (error != NO_ERROR)
		{
		  is_true[w] = yes;
		  is_unknown[w] = unknown;
		  *error_row = row;
		  return error;
		}
	      yes |= result == V_TRUE ? bit : 0;
	      unknown |= result == V_UNKNOWN ? bit : 0;
	    }
	}
      is_true[w] = yes;
      is_unknown[w] = unknown;
    }
  return NO_ERROR;
}

/*
 * rowset_str_compare () - a op b for the rows of a batch
 *   return: NO_ERROR, or the error of the first row that raises one
 *   rule(in): the settled rule of the two columns
 *   op(in): R_EQ, R_NE, R_LT, R_LE, R_GT, R_GE, R_EQ_TORDER or R_NULLSAFE_EQ
 *   a(in), b(in): the columns; each can be constant, shared, or of another rowset with the same rows
 *   rows(in): the rows to compare
 *   cnt(in): the rows of the batch
 *   is_true(out), is_unknown(out): a bit for each row; after an error only the rows before error_row have theirs
 *   error_row(out): the row of the error
 */
int
rowset_str_compare (const ROWSET_STR_CMP * rule, REL_OP op, const ROWSET_COL * a, const ROWSET_COL * b,
		    const ROWSET_MASK * rows, uint32_t cnt, uint64_t * is_true, uint64_t * is_unknown,
		    uint32_t * error_row)
{
  const unsigned int wanted = rs_wanted (op);

  assert (rowset_col_ready (a->owner, a->pos) && rowset_col_ready (b->owner, b->pos));
  if (rule->coll == NULL)
    {
      return rs_compare_rows (rule, op, wanted, a, b, rows, cnt, is_true, is_unknown, error_row, false, false);
    }
  assert (a->fmt == RCOL_FMT_SLICE && b->fmt == RCOL_FMT_SLICE);
  if (wanted == RS_EQ || wanted == (RS_LT | RS_GT))
    {
      return rs_compare_rows (rule, op, wanted, a, b, rows, cnt, is_true, is_unknown, error_row, true, true);
    }
  return rs_compare_rows (rule, op, wanted, a, b, rows, cnt, is_true, is_unknown, error_row, false, true);
}

/*
 * rowset_str_compare_row () - rowset_str_compare () for a batch of one row: cell 0 of both columns
 *   return: NO_ERROR or the error
 *   is_true(out), is_unknown(out): 0 or 1
 */
int
rowset_str_compare_row (const ROWSET_STR_CMP * rule, REL_OP op, const ROWSET_COL * a, const ROWSET_COL * b,
			uint64_t * is_true, uint64_t * is_unknown)
{
  const ROWSET_SLICE *const sa = (const ROWSET_SLICE *) a->data, *const sb = (const ROWSET_SLICE *) b->data;
  const uint64_t null_a = a->null_bits[0] & 1, null_b = b->null_bits[0] & 1;
  const unsigned int wanted = rs_wanted (op);

  assert (rowset_col_ready (a->owner, a->pos) && rowset_col_ready (b->owner, b->pos));
  if (null_a | null_b)
    {
      const bool null_is_value = (op == R_EQ_TORDER || op == R_NULLSAFE_EQ);

      *is_true = null_is_value ? null_a & null_b : 0;
      *is_unknown = null_is_value ? 0 : 1;
      return NO_ERROR;
    }
  if (rule->coll != NULL && likely ((sa->flags | sb->flags) == 0))
    {
      const unsigned int c = (wanted == RS_EQ || wanted == (RS_LT | RS_GT))
	? rs_compare_slices (rule, sa, sb, true) : rs_compare_slices (rule, sa, sb, false);

      *is_true = (wanted & c) != 0;
      *is_unknown = 0;
    }
  else
    {
      DB_LOGICAL result = V_ERROR;
      const int error = rs_compare_row (rule, op, wanted, a, b, 0, &result);

      if (error != NO_ERROR)
	{
	  return error;
	}
      *is_true = result == V_TRUE;
      *is_unknown = result == V_UNKNOWN;
    }
  return NO_ERROR;
}

/*
 * rowset_str_weighs_bytes () - whether two strings are equal under a rule exactly when their bytes are, a space taken as a NUL and,
 *				with trailing spaces ignored, without the spaces and NULs at the end (lang_fastcmp_byte ())
 */
bool
rowset_str_weighs_bytes (const ROWSET_STR_CMP * rule)
{
  const LANG_COLLATION *const coll = rule->coll;
  const unsigned int *weights;
  unsigned int c;

  if (coll == NULL || lang_sort_key_kind (coll, rule->ti) != LANG_SORT_KEY_BYTE_UNIT)
    {
      return false;
    }
  weights = rule->ti ? coll->coll.weights_ti : coll->coll.weights;
  for (c = 0; c < 256; c++)
    {
      if (c != ' ' && weights[c] != c)
	{
	  return false;
	}
    }
  return !rule->ti || weights[' '] == 0;
}

/*
 * rowset_str_plain () - the characters of a string that its column stores in a form of its own (RCOL_SLICE_ENCODED); the
 *			 maximum string has none
 *   return: NO_ERROR, or the error of a value that cannot be read
 *   plain(out): in the arena of the rowset that owns the column
 */
int
rowset_str_plain (const ROWSET_COL * col, uint32_t row, ROWSET_SLICE * plain)
{
  DB_VALUE value;
  int error;

  if (((const ROWSET_SLICE *) col->data)[row & rs_cell_mask (col)].flags & RCOL_SLICE_MAX)
    {
      *plain = ROWSET_SLICE
      {
      "", 0, 0};
      return NO_ERROR;
    }
  db_make_null (&value);
  error = rs_get_value (col, row, &value);
  if (error == NO_ERROR)
    {
      const int size = db_get_string_size (&value);
      char *const bytes = (char *) rowset_arena_alloc (&col->owner->arena, (size_t) size);

      if (bytes == NULL)
	{
	  error = ER_OUT_OF_VIRTUAL_MEMORY;
	}
      else
	{
	  memcpy (bytes, db_get_string (&value), (size_t) size);
	  plain->ptr = bytes;
	  plain->len = (uint32_t) size;
	  plain->flags = 0;
	}
    }
  rs_give_back (&value);
  return error;
}

/*
 * rowset_str_hash () - the hash of a column's strings under a rule
 *   return: NO_ERROR, or the error of a value that cannot be read
 *   rule(in): the rule the values are compared by; without a collation (JSON) each is hashed as mht_valhash64 () does
 *   col(in): a column of either side
 *   rows(in): the rows to hash
 *   cnt(in): the rows of the batch
 *   hash(out): hash[r] for each of the rows, 0 for NULL; combined with that of another column by mht_combinehash64 ()
 *   error_row(out): the row of the error; the rows before it have their hash
 */
int
rowset_str_hash (const ROWSET_STR_CMP * rule, const ROWSET_COL * col, const ROWSET_MASK * rows, uint32_t cnt,
		 uint64_t * hash, uint32_t * error_row)
{
  const LANG_COLLATION *coll = rule->coll;
  const ROWSET_SLICE *slices = (const ROWSET_SLICE *) col->data;
  const uint32_t mask = rs_cell_mask (col);
  uint32_t w, row;

  assert (col->fmt == RCOL_FMT_SLICE && rowset_col_ready (col->owner, col->pos));
  for (w = 0; w < RS_WORDS (cnt); w++)
    {
      const uint64_t nulls = rs_null_word (col, w);
      uint64_t todo;

      for (todo = rows->active_bits[w]; todo != 0; todo &= todo - 1)
	{
	  const uint32_t at = (uint32_t) __builtin_ctzll (todo);
	  const ROWSET_SLICE *slice;

	  row = w * 64U + at;
	  slice = &slices[row & mask];
	  if ((nulls >> at) & 1)
	    {
	      hash[row] = 0;
	    }
	  else if (likely (coll != NULL && slice->flags == 0))
	    {
	      hash[row] = mht_mixhash64 (coll->mht2str (coll, (const unsigned char *) slice->ptr, (int) slice->len));
	    }
	  else if (slice->flags & RCOL_SLICE_MAX)
	    {
	      hash[row] = 0;
	    }
	  else
	    {
	      DB_VALUE value;
	      int error;

	      db_make_null (&value);
	      error = rs_get_value (col, row, &value);
	      if (error == NO_ERROR)
		{
		  if (coll != NULL)
		    {
		      db_string_put_cs_and_collation (&value, coll->codeset, coll->coll.coll_id);
		    }
		  hash[row] = mht_valhash64 (&value);
		}
	      rs_give_back (&value);
	      if (error != NO_ERROR)
		{
		  *error_row = row;
		  return error;
		}
	    }
	}
    }
  return NO_ERROR;
}

/*
 * rowset_str_like_settle () - settle how the strings of a column match the patterns of another
 *   src(in), pattern(in): the domains the columns' values have
 *   like(out):
 */
void
rowset_str_like_settle (const TP_DOMAIN * src, const TP_DOMAIN * pattern, ROWSET_STR_LIKE * like)
{
  like->match = NULL;
  like->codeset = INTL_CODESET_NONE;
  like->coll_id = -1;
  if (!TP_IS_CHAR_TYPE (TP_DOMAIN_TYPE (src)) || !TP_IS_CHAR_TYPE (TP_DOMAIN_TYPE (pattern))
      || TP_DOMAIN_CODESET (src) != TP_DOMAIN_CODESET (pattern))
    {
      return;
    }
  LANG_RT_COMMON_COLL (TP_DOMAIN_COLLATION (src), TP_DOMAIN_COLLATION (pattern), like->coll_id);
  if (like->coll_id != -1)
    {
      like->codeset = (INTL_CODESET) TP_DOMAIN_CODESET (src);
      like->match = qstr_like_match_resolve (like->codeset, like->coll_id);
    }
}

/* one row by the call of the row path */
static int
rs_like_row (const ROWSET_COL * src, const ROWSET_COL * pattern, const ROWSET_COL * escape, uint32_t row, int *result)
{
  DB_VALUE value[3];
  int error, i;

  for (i = 0; i < 3; i++)
    {
      db_make_null (&value[i]);
    }
  error = rs_get_value (src, row, &value[0]);
  if (error == NO_ERROR)
    {
      error = rs_get_value (pattern, row, &value[1]);
    }
  if (error == NO_ERROR && escape != NULL)
    {
      error = rs_get_value (escape, row, &value[2]);
    }
  if (error == NO_ERROR)
    {
      error = db_string_like (&value[0], &value[1], escape != NULL ? &value[2] : NULL, result);
    }
  for (i = 0; i < 3; i++)
    {
      rs_give_back (&value[i]);
    }
  return error;
}

/*
 * rowset_str_like () - src LIKE pattern [ESCAPE escape] for the rows of a batch
 *   return: NO_ERROR, or the error of the first row that raises one
 *   like(in): the settled rule of src and pattern
 *   src(in), pattern(in): the columns
 *   escape(in): the column of the escape character, NULL for a LIKE without one; a NULL in it is the implicit escape
 *   rows(in): the rows to match
 *   cnt(in): the rows of the batch
 *   is_true(out), is_unknown(out): a bit for each row; after an error only the rows before error_row have theirs
 *   error_row(out): the row of the error
 */
int
rowset_str_like (const ROWSET_STR_LIKE * like, const ROWSET_COL * src, const ROWSET_COL * pattern,
		 const ROWSET_COL * escape, const ROWSET_MASK * rows, uint32_t cnt, uint64_t * is_true,
		 uint64_t * is_unknown, uint32_t * error_row)
{
  const ROWSET_SLICE *strings = (const ROWSET_SLICE *) src->data;
  const ROWSET_SLICE *patterns = (const ROWSET_SLICE *) pattern->data;
  const uint32_t mask_s = rs_cell_mask (src), mask_p = rs_cell_mask (pattern);
  const bool direct = like->match != NULL && escape == NULL;
  uint32_t w, row;

  assert (rowset_col_ready (src->owner, src->pos) && rowset_col_ready (pattern->owner, pattern->pos));
  assert (!direct || (src->fmt == RCOL_FMT_SLICE && pattern->fmt == RCOL_FMT_SLICE));
  for (w = 0; w < RS_WORDS (cnt); w++)
    {
      const uint64_t nulls = rs_null_word (src, w) | rs_null_word (pattern, w);
      uint64_t todo = rows->active_bits[w] & ~nulls;
      uint64_t yes = 0;

      for (; todo != 0; todo &= todo - 1)
	{
	  int result = V_ERROR, error = NO_ERROR;

	  row = w * 64U + (uint32_t) __builtin_ctzll (todo);
	  if (direct && likely ((strings[row & mask_s].flags | patterns[row & mask_p].flags) == 0))
	    {
	      const ROWSET_SLICE *s = &strings[row & mask_s], *p = &patterns[row & mask_p];

	      result = like->match (s->ptr, (int) s->len, p->ptr, (int) p->len, like->codeset, like->coll_id);
	      if (unlikely (result == V_ERROR))
		{
		  /* as db_string_like () */
		  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QSTR_INVALID_ESCAPE_SEQUENCE, 0);
		  error = ER_QSTR_INVALID_ESCAPE_SEQUENCE;
		}
	    }
	  else
	    {
	      error = rs_like_row (src, pattern, escape, row, &result);
	    }
	  if (unlikely (error != NO_ERROR))
	    {
	      is_true[w] = yes;
	      is_unknown[w] = rows->active_bits[w] & nulls;
	      *error_row = row;
	      return error;
	    }
	  yes |= result == V_TRUE ? todo & (0 - todo) : 0;
	}
      is_true[w] = yes;
      is_unknown[w] = rows->active_bits[w] & nulls;
    }
  return NO_ERROR;
}
