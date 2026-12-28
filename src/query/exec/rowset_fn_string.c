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
 * rowset_fn_string.c - functions of strings over a batch (rowset_fn.h)
 */

#include "rowset_fn.h"

#include "arith_op.hpp"
#include "error_manager.h"
#include "intl_support.h"
#include "language_support.h"
#include "object_domain.h"
#include "string_opfunc.h"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

static inline const ROWSET_SLICE *
rfn_slice (const ROWSET_COL * col, uint32_t row)
{
  return (const ROWSET_SLICE *) col->data + rowset_cell (col, row);
}

/* a string operand of the row is not NULL */
static inline bool
rfn_has (const ROWSET_COL * col, uint32_t row)
{
  const uint32_t cell = rowset_cell (col, row);

  return ((col->null_bits[cell / 64U] >> (cell % 64U)) & 1) == 0;
}

/* *INDENT-OFF* */
/* UPPER, LOWER: a string from a string, in memory of the arena */
template <int (*SIZE) (const ALPHABET_DATA *, const unsigned char *, int, int),
	  int (*CONVERT) (const ALPHABET_DATA *, const unsigned char *, unsigned char *, int)>
static int
rfn_letter_case (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[1];
  const ALPHABET_DATA *const alphabet = lang_user_alphabet_w_coll (TP_DOMAIN_COLLATION (from->domain));
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);
      const unsigned char *src;
      unsigned char *bytes;
      int chars, size;

      if (!rfn_has (from, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      src = (const unsigned char *) s->ptr;
      (void) intl_char_count (src, (int) s->len, codeset, &chars);
      size = SIZE (alphabet, src, (int) s->len, chars);
      bytes = (unsigned char *) rowset_arena_alloc (call->arena, (size_t) size);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      (void) CONVERT (alphabet, src, bytes, chars);
      rowset_fn_put_bytes (call->dst, row, (const char *) bytes, (uint32_t) size, empty_is_null);
      return NO_ERROR;
    });
}

/* CHAR_LENGTH, OCTET_LENGTH and BIT_LENGTH: a number from a string, which has bits when it is a BIT */
enum rfn_length_of
{
  RFN_CHARS,
  RFN_BYTES,
  RFN_BITS
};

template <rfn_length_of WHAT, bool IS_BITS>
static int
rfn_length (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[1];
  int *const to = (int *) call->dst->data;
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);

      if (!rfn_has (from, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (WHAT == RFN_CHARS)
	{
	  (void) intl_char_count ((const unsigned char *) s->ptr, (int) s->len, codeset, &to[row]);
	}
      else if (WHAT == RFN_BYTES)
	{
	  to[row] = IS_BITS ? (int) BITS_TO_BYTES (s->len) : (int) s->len;
	}
      else
	{
	  to[row] = IS_BITS ? (int) s->len : (int) s->len * 8;
	}
      rowset_fn_put_value (call->dst, row);
      return NO_ERROR;
    });
}

/* TRIM, LTRIM, RTRIM: the result lies in the bytes of the operand. WHERE: LEADING or TRAILING, else the one of the statement */
template <int WHERE>
static int
rfn_trim (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0], *const charset = call->args[1];
  const MISC_OPERAND where = WHERE == BOTH ? (MISC_OPERAND) call->misc : (MISC_OPERAND) WHERE;
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
  const bool is_mixed = charset != NULL && TP_DOMAIN_CODESET (charset->domain) != codeset;

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row), *c = NULL;
      const unsigned char *left;
      int size;

      if (!rfn_has (from, row) || (charset != NULL && !rfn_has (charset, row)))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (__builtin_expect (is_mixed, 0))
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QSTR_INCOMPATIBLE_CODE_SETS, 0);
	  return ER_QSTR_INCOMPATIBLE_CODE_SETS;
	}
      c = charset != NULL ? rfn_slice (charset, row) : NULL;
      qstr_trim_raw (where, c != NULL ? (const unsigned char *) c->ptr : NULL, c != NULL ? (int) c->len : 0,
		     (const unsigned char *) s->ptr, (int) s->len, codeset, &left, &size);
      rowset_fn_put_bytes (call->dst, row, (const char *) left, (uint32_t) size, empty_is_null);
      return NO_ERROR;
    });
}

/* POSITION (sub IN src), LOCATE (sub, src [, start]) and INSTR (src, sub, start): find (sub, src, start, codeset, collation, &position,
 * &is_null) says where sub begins in src */
template <typename F>
static inline __attribute__ ((always_inline)) int
rfn_find (ROWSET_FN_CALL *call, const ROWSET_COL *sub, const ROWSET_COL *src, F find)
{
  const ROWSET_COL *const start = call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (src->domain);
  int *const to = (int *) call->dst->data;
  int coll_id, refused;

  LANG_RT_COMMON_COLL (TP_DOMAIN_COLLATION (src->domain), TP_DOMAIN_COLLATION (sub->domain), coll_id);
  refused = TP_DOMAIN_CODESET (sub->domain) != codeset ? ER_QSTR_INCOMPATIBLE_CODE_SETS
    : coll_id == -1 ? ER_QSTR_INCOMPATIBLE_COLLATIONS : NO_ERROR;

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      bool is_null = false;
      int error;

      if (!rfn_has (sub, row) || !rfn_has (src, row) || (start != NULL && !rfn_has (start, row)))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (__builtin_expect (refused != NO_ERROR, 0))
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, refused, 0);
	  return refused;
	}
      error = find (rfn_slice (sub, row), rfn_slice (src, row),
		    start != NULL ? ((const int *) start->data)[rowset_cell (start, row)] : 1, codeset, coll_id, &to[row], &is_null);
      if (is_null)
	{
	  rowset_fn_put_null (call->dst, row);
	}
      else
	{
	  rowset_fn_put_value (call->dst, row);
	}
      return error;
    });
}

static int
rfn_position (ROWSET_FN_CALL *call)
{
  return rfn_find (call, call->args[0], call->args[1],
    [] (const ROWSET_SLICE *sub, const ROWSET_SLICE *src, int, INTL_CODESET codeset, int coll_id, int *position, bool *)
    {
      return qstr_position_raw (sub->ptr, (int) sub->len, src->ptr, (int) src->len, codeset, coll_id, position);
    });
}

static int
rfn_locate (ROWSET_FN_CALL *call)
{
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);

  return rfn_find (call, call->args[0], call->args[1],
    [=] (const ROWSET_SLICE *sub, const ROWSET_SLICE *src, int start, INTL_CODESET codeset, int coll_id, int *position, bool *is_null)
    {
      const int error = qstr_locate_raw (sub->ptr, (int) sub->len, src->ptr, (int) src->len, start, codeset, coll_id, position, is_null);

      *is_null = *is_null && empty_is_null;
      return error;
    });
}

static int
rfn_instr (ROWSET_FN_CALL *call)
{
  return rfn_find (call, call->args[1], call->args[0],
    [] (const ROWSET_SLICE *sub, const ROWSET_SLICE *src, int start, INTL_CODESET codeset, int coll_id, int *position, bool *)
    {
      return qstr_instr_raw (src->ptr, (int) src->len, sub->ptr, (int) sub->len, start, codeset, coll_id, position);
    });
}

/* REVERSE */
static int
rfn_reverse (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[1];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);
      unsigned char *bytes;
      int chars;

      if (!rfn_has (from, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      bytes = (unsigned char *) rowset_arena_alloc (call->arena, (size_t) s->len);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      (void) intl_char_count ((const unsigned char *) s->ptr, (int) s->len, codeset, &chars);
      memset (bytes, 0, s->len);	/* a character that is cut at the end leaves a gap */
      (void) intl_reverse_string ((const unsigned char *) s->ptr, bytes, chars, (int) s->len, codeset);
      rowset_fn_put_bytes (call->dst, row, (const char *) bytes, s->len, empty_is_null);
      return NO_ERROR;
    });
}

/* LPAD, RPAD */
template <int WHERE>
static int
rfn_pad (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0], *const length = call->args[1], *const charset = call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool is_mixed = charset != NULL && TP_DOMAIN_CODESET (charset->domain) != codeset;
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row), *c = NULL;
      QSTR_PAD_PLAN plan;
      unsigned char *bytes;
      int chars, error;

      if (!rfn_has (from, row) || !rfn_has (length, row) || (charset != NULL && !rfn_has (charset, row))
	  || (chars = ((const int *) length->data)[rowset_cell (length, row)]) <= 0)
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (__builtin_expect (is_mixed, 0))
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QSTR_INCOMPATIBLE_CODE_SETS, 0);
	  return ER_QSTR_INCOMPATIBLE_CODE_SETS;
	}
      c = charset != NULL ? rfn_slice (charset, row) : NULL;
      error = qstr_pad_plan_raw (chars, c != NULL ? (const unsigned char *) c->ptr : NULL, c != NULL ? (int) c->len : 0,
				 (const unsigned char *) s->ptr, (int) s->len, codeset, &plan);
      if (error != NO_ERROR)
	{
	  return error;
	}
      bytes = (unsigned char *) rowset_arena_alloc (call->arena, (size_t) plan.size);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      qstr_pad_raw ((MISC_OPERAND) WHERE, &plan, bytes);
      rowset_fn_put_bytes (call->dst, row, (const char *) bytes, (uint32_t) plan.size, empty_is_null);
      return NO_ERROR;
    });
}

/* REPLACE: without a place that is replaced, the result lies in the bytes of the operand */
static int
rfn_replace (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0], *const search = call->args[1], *const by = call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
  int coll_id, refused;

  LANG_RT_COMMON_COLL (TP_DOMAIN_COLLATION (from->domain), TP_DOMAIN_COLLATION (search->domain), coll_id);
  if (by != NULL && coll_id != -1)
    {
      const int coll_of_two = coll_id;

      LANG_RT_COMMON_COLL (coll_of_two, TP_DOMAIN_COLLATION (by->domain), coll_id);
    }
  refused = TP_DOMAIN_CODESET (search->domain) != codeset || (by != NULL && TP_DOMAIN_CODESET (by->domain) != codeset)
    ? ER_QSTR_INCOMPATIBLE_CODE_SETS : coll_id == -1 ? ER_QSTR_INCOMPATIBLE_COLLATIONS : NO_ERROR;

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);
      const bool has_search = rfn_has (search, row), has_by = by != NULL && rfn_has (by, row);
      QSTR_REPLACE_PLAN plan;
      unsigned char *bytes;
      int error;

      // a NULL is an empty string under oracle_style_empty_string, but for the first operand
      if (!rfn_has (from, row) || (!empty_is_null && (!has_search || (by != NULL && !has_by))))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (__builtin_expect (refused != NO_ERROR, 0))
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, refused, 0);
	  return refused;
	}
      plan.src = (const unsigned char *) s->ptr;
      plan.src_size = (int) s->len;
      plan.search = has_search ? (const unsigned char *) rfn_slice (search, row)->ptr : NULL;
      plan.search_size = has_search ? (int) rfn_slice (search, row)->len : 0;
      plan.replacement = has_by ? (const unsigned char *) rfn_slice (by, row)->ptr : NULL;
      plan.replacement_size = has_by ? (int) rfn_slice (by, row)->len : 0;
      plan.codeset = codeset;
      plan.coll_id = coll_id;
      error = qstr_replace_plan_raw (&plan);
      if (error != NO_ERROR)
	{
	  return error;
	}
      if (plan.cnt == 0)
	{
	  rowset_fn_put_bytes (call->dst, row, s->ptr, s->len, empty_is_null);
	  return NO_ERROR;
	}
      bytes = (unsigned char *) rowset_arena_alloc (call->arena, (size_t) plan.size);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      qstr_replace_raw (&plan, bytes);
      rowset_fn_put_bytes (call->dst, row, (const char *) bytes, (uint32_t) plan.size, empty_is_null);
      return NO_ERROR;
    });
}

/* REPEAT */
static int
rfn_repeat (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0], *const times = call->args[1];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);
      int count, chars, error, size = 0;
      bool is_null = false;
      char *bytes;

      if (!rfn_has (from, row) || !rfn_has (times, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      count = s->len == 0 ? 0 : MAX (((const int *) times->data)[rowset_cell (times, row)], 0);
      (void) intl_char_count ((const unsigned char *) s->ptr, (int) s->len, codeset, &chars);
      error = qstr_repeat_size_raw (chars, (int) s->len, count, &size, &is_null);
      if (error != NO_ERROR || is_null)
	{
	  rowset_fn_put_null (call->dst, row);
	  return error;
	}
      bytes = (char *) rowset_arena_alloc (call->arena, (size_t) size);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      qstr_repeat_raw (s->ptr, (int) s->len, count, bytes);
      rowset_fn_put_bytes (call->dst, row, bytes, (uint32_t) size, empty_is_null);
      return NO_ERROR;
    });
}

/* SPACE */
static int
rfn_space (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const count = call->args[1];
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      char *bytes;
      int size;

      if (!rfn_has (count, row) || !qstr_space_size_raw (((const int *) count->data)[rowset_cell (count, row)], &size))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      bytes = (char *) rowset_arena_alloc (call->arena, (size_t) size);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      memset (bytes, ' ', size);
      rowset_fn_put_bytes (call->dst, row, bytes, (uint32_t) size, empty_is_null);
      return NO_ERROR;
    });
}
/* CONCAT, CONCAT_WS, || and + of strings: the operands that count for the row, one behind the other, a CHAR with all its pad
 * characters. A NULL is an empty string for CONCAT_WS and under oracle_style_empty_string. When one operand is all, the result
 * lies in its bytes */
template <bool HAS_SEPARATOR>
static int
rfn_concat (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const left = call->args[0], *const right = call->args[1], *const separator = call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (call->dst->domain);
  const int pad_size = intl_pad_size (codeset);
  const INT64 max_size = prm_get_bigint_value (PRM_ID_STRING_MAX_SIZE_BYTES);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
  const bool null_is_empty = HAS_SEPARATOR || empty_is_null || right == NULL;
  const auto precision = [] (const ROWSET_COL *col)
    {
      return col != NULL && TP_DOMAIN_TYPE (col->domain) == DB_TYPE_CHAR ? col->domain->precision : TP_FLOATING_PRECISION_VALUE;
    };
  const int left_precision = precision (left), right_precision = precision (right), separator_precision = precision (separator);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const bool has_left = rfn_has (left, row);
      const ROWSET_SLICE *parts[3];
      int pads[3], cnt = 0, i, error;
      INT64 size = 0;
      unsigned char *bytes, *end;
      const auto add = [&] (const ROWSET_COL *col, int chars) __attribute__ ((always_inline))
	{
	  const ROWSET_SLICE *const s = rfn_slice (col, row);
	  int length;

	  parts[cnt] = s;
	  pads[cnt] = 0;
	  size += s->len;
	  if (chars != TP_FLOATING_PRECISION_VALUE)
	    {
	      (void) intl_char_count ((const unsigned char *) s->ptr, (int) s->len, codeset, &length);
	      pads[cnt] = chars - length;
	      size += (INT64) pads[cnt] * pad_size;
	    }
	  cnt++;
	  return cnt == 1 ? NO_ERROR : qstr_check_size (size, max_size);
	};

      if ((!has_left && !null_is_empty) || (HAS_SEPARATOR && !rfn_has (separator, row)))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      error = has_left ? add (left, left_precision) : NO_ERROR;
      if (right != NULL)
	{
	  if (rfn_has (right, row))
	    {
	      if (HAS_SEPARATOR && has_left)
		{
		  error = add (separator, separator_precision);
		}
	      if (error == NO_ERROR)
		{
		  error = add (right, right_precision);
		}
	    }
	  else if (!null_is_empty)
	    {
	      cnt = 0;
	    }
	}
      if (__builtin_expect (error != NO_ERROR, 0))
	{
	  return error;
	}
      if (cnt == 0)
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (cnt == 1 && pads[0] == 0)
	{
	  rowset_fn_put_bytes (call->dst, row, parts[0]->ptr, parts[0]->len, empty_is_null);
	  return NO_ERROR;
	}
      bytes = (unsigned char *) rowset_arena_alloc (call->arena, (size_t) size);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      for (i = 0, end = bytes; i < cnt; i++)
	{
	  end = qstr_copy_padded (end, (const unsigned char *) parts[i]->ptr, (int) parts[i]->len, pads[i], codeset);
	}
      rowset_fn_put_bytes (call->dst, row, (const char *) bytes, (uint32_t) size, empty_is_null);
      return NO_ERROR;
    });
}

/* STRCMP */
static int
rfn_strcmp (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const left = call->args[0], *const right = call->args[1];
  const bool pads = prm_get_bool_value (PRM_ID_IGNORE_TRAILING_SPACE)
    || (TP_DOMAIN_TYPE (left->domain) == DB_TYPE_CHAR && TP_DOMAIN_TYPE (right->domain) == DB_TYPE_CHAR);

  return rfn_find (call, right, left,
    [=] (const ROWSET_SLICE *r, const ROWSET_SLICE *l, int, INTL_CODESET, int coll_id, int *order, bool *)
    {
      const int cmp = QSTR_COMPARE (coll_id, (const unsigned char *) l->ptr, (int) l->len, (const unsigned char *) r->ptr,
				    (int) r->len, pads);

      *order = (cmp > 0) - (cmp < 0);
      return NO_ERROR;
    });
}

/* SUBSTRING_INDEX: the result lies in the bytes of the operand */
static int
rfn_substring_index (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0], *const delim = call->args[1], *const count = call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
  const bool refused = TP_DOMAIN_CODESET (delim->domain) != codeset;
  int coll_id;

  LANG_RT_COMMON_COLL (TP_DOMAIN_COLLATION (from->domain), TP_DOMAIN_COLLATION (delim->domain), coll_id);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row), *const d = rfn_slice (delim, row);
      const char *sub;
      int size, error;

      if (!rfn_has (from, row) || !rfn_has (delim, row) || !rfn_has (count, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (__builtin_expect (refused, 0))
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QSTR_INCOMPATIBLE_CODE_SETS, 0);
	  return ER_QSTR_INCOMPATIBLE_CODE_SETS;
	}
      error = qstr_substring_index_raw (s->ptr, (int) s->len, d->ptr, (int) d->len,
					((const int *) count->data)[rowset_cell (count, row)], codeset, coll_id, &sub, &size);
      if (error == NO_ERROR)
	{
	  rowset_fn_put_bytes (call->dst, row, sub, (uint32_t) size, empty_is_null);
	}
      return error;
    });
}

/* SUBSTR, SUBSTRING, LEFT, RIGHT and MID: the result lies in the bytes of the operand */
template <int OPCODE>
static int
rfn_substring (ROWSET_FN_CALL *call)
{
  const bool is_side = OPCODE == T_LEFT || OPCODE == T_RIGHT;
  const ROWSET_COL *const from = call->args[0], *const start = is_side ? NULL : call->args[1];
  const ROWSET_COL *const length = is_side ? call->args[1] : call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
  // MID counts a start below 0 from the end, and a length below 0 is 0, as compat_mode=mysql has it for SUBSTRING
  const bool is_mysql = OPCODE == T_MID
    || (OPCODE == T_SUBSTRING && prm_get_integer_value (PRM_ID_COMPAT_MODE) == COMPAT_MYSQL);
  const MISC_OPERAND operand = OPCODE == T_SUBSTRING ? (MISC_OPERAND) call->misc : SUBSTRING;

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);
      const unsigned char *sub;
      int size, first = 0, chars, left;

      if (!rfn_has (from, row) || (start != NULL && !rfn_has (start, row)) || (length != NULL && !rfn_has (length, row)))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      chars = length != NULL ? ((const int *) length->data)[rowset_cell (length, row)] : 0;
      if (OPCODE == T_RIGHT)
	{
	  (void) intl_char_count ((const unsigned char *) s->ptr, (int) s->len, codeset, &left);
	  first = qstr_right_start (left, chars);
	}
      else if (start != NULL)
	{
	  first = ((const int *) start->data)[rowset_cell (start, row)];
	}
      if (!qstr_substring_raw (operand, is_mysql, (const unsigned char *) s->ptr, (int) s->len, codeset, first, length != NULL,
			       chars, &sub, &size))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      rowset_fn_put_bytes (call->dst, row, (const char *) sub, (uint32_t) size, empty_is_null);
      return NO_ERROR;
    });
}

/* a string as a CHAR or a VARCHAR: the bytes of the operand, with the pad characters that a CHAR on either side has. One that is
 * longer than the precision can lose blanks at its end, and one of another codeset is converted: the row path does both */
template <DB_TYPE TO>
static int
rfn_cast_string (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0];
  const TP_DOMAIN *const to = call->dst->domain;
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (to);
  const int precision = to->precision, pad_size = intl_pad_size (codeset);
  const int from_precision = TP_DOMAIN_TYPE (from->domain) == DB_TYPE_CHAR ? from->domain->precision : TP_FLOATING_PRECISION_VALUE;
  const bool counts = precision != TP_FLOATING_PRECISION_VALUE || from_precision != TP_FLOATING_PRECISION_VALUE;
  const bool converts = TP_DOMAIN_CODESET (from->domain) != codeset || to->collation_flag == TP_DOMAIN_COLL_LEAVE;
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);
      int chars, length;
      size_t size;
      unsigned char *bytes;

      if (!rfn_has (from, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (__builtin_expect (converts, 0))
	{
	  return ROWSET_FN_ROW_FAILS;
	}
      if (counts)
	{
	  (void) intl_char_count ((const unsigned char *) s->ptr, (int) s->len, codeset, &chars);
	  length = from_precision != TP_FLOATING_PRECISION_VALUE ? from_precision : chars;
	  if (precision != TP_FLOATING_PRECISION_VALUE)
	    {
	      if (length > precision)
		{
		  return ROWSET_FN_ROW_FAILS;
		}
	      length = TO == DB_TYPE_CHAR ? precision : length;
	    }
	  if (length > chars)
	    {
	      size = s->len + (size_t) (length - chars) * pad_size;
	      bytes = (unsigned char *) rowset_arena_alloc (call->arena, size);
	      if (bytes == NULL)
		{
		  return ER_OUT_OF_VIRTUAL_MEMORY;
		}
	      (void) qstr_copy_padded (bytes, (const unsigned char *) s->ptr, (int) s->len, length - chars, codeset);
	      rowset_fn_put_bytes (call->dst, row, (const char *) bytes, (uint32_t) size, empty_is_null);
	      return NO_ERROR;
	    }
	}
      rowset_fn_put_bytes (call->dst, row, s->ptr, s->len, empty_is_null);
      return NO_ERROR;
    });
}

const ROWSET_FN_CAST_ENTRY rowset_fn_String_casts[] =
{
  { DB_TYPE_CHAR, DB_TYPE_CHAR, rfn_cast_string<DB_TYPE_CHAR> },
  { DB_TYPE_CHAR, DB_TYPE_VARCHAR, rfn_cast_string<DB_TYPE_VARCHAR> },
  { DB_TYPE_VARCHAR, DB_TYPE_CHAR, rfn_cast_string<DB_TYPE_CHAR> },
  { DB_TYPE_VARCHAR, DB_TYPE_VARCHAR, rfn_cast_string<DB_TYPE_VARCHAR> },
  { 0, 0, NULL }
};

const ROWSET_FN_ENTRY rowset_fn_Strings[] =
{
  { T_UPPER, RFN_STRING, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_letter_case<intl_upper_string_size, intl_upper_string> },
  { T_LOWER, RFN_STRING, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_letter_case<intl_lower_string_size, intl_lower_string> },
  { T_CHAR_LENGTH, DB_TYPE_INTEGER, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_length<RFN_CHARS, false> },
  { T_OCTET_LENGTH, DB_TYPE_INTEGER, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_length<RFN_BYTES, false> },
  { T_OCTET_LENGTH, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_BIT, RFN_ABSENT }, rfn_length<RFN_BYTES, true> },
  { T_OCTET_LENGTH, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_VARBIT, RFN_ABSENT }, rfn_length<RFN_BYTES, true> },
  { T_BIT_LENGTH, DB_TYPE_INTEGER, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_length<RFN_BITS, false> },
  { T_BIT_LENGTH, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_BIT, RFN_ABSENT }, rfn_length<RFN_BITS, true> },
  { T_BIT_LENGTH, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_VARBIT, RFN_ABSENT }, rfn_length<RFN_BITS, true> },
  { T_TRIM, RFN_STRING, { RFN_STRING, RFN_ABSENT, RFN_ABSENT }, rfn_trim<BOTH> },
  { T_TRIM, RFN_STRING, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_trim<BOTH> },
  { T_LTRIM, RFN_STRING, { RFN_STRING, RFN_ABSENT, RFN_ABSENT }, rfn_trim<LEADING> },
  { T_LTRIM, RFN_STRING, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_trim<LEADING> },
  { T_RTRIM, RFN_STRING, { RFN_STRING, RFN_ABSENT, RFN_ABSENT }, rfn_trim<TRAILING> },
  { T_RTRIM, RFN_STRING, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_trim<TRAILING> },
  { T_REVERSE, RFN_STRING, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_reverse },
  { T_LPAD, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_pad<LEADING> },
  { T_LPAD, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_STRING }, rfn_pad<LEADING> },
  { T_RPAD, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_pad<TRAILING> },
  { T_RPAD, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_STRING }, rfn_pad<TRAILING> },
  { T_REPLACE, RFN_STRING, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_replace },
  { T_REPLACE, RFN_STRING, { RFN_STRING, RFN_STRING, RFN_STRING }, rfn_replace },
  { T_REPEAT, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_repeat },
  { T_SPACE, RFN_STRING, { RFN_ABSENT, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_space },
  { T_POSITION, DB_TYPE_INTEGER, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_position },
  { T_LOCATE, DB_TYPE_INTEGER, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_position },
  { T_LOCATE, DB_TYPE_INTEGER, { RFN_STRING, RFN_STRING, DB_TYPE_INTEGER }, rfn_locate },
  { T_INSTR, DB_TYPE_INTEGER, { RFN_STRING, RFN_STRING, DB_TYPE_INTEGER }, rfn_instr },
  { T_CONCAT, DB_TYPE_VARCHAR, { RFN_STRING, RFN_ABSENT, RFN_ABSENT }, rfn_concat<false> },
  { T_CONCAT, DB_TYPE_VARCHAR, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_concat<false> },
  { T_STRCAT, DB_TYPE_VARCHAR, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_concat<false> },
  { T_ADD, DB_TYPE_VARCHAR, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_concat<false> },
  { T_CONCAT_WS, DB_TYPE_VARCHAR, { RFN_STRING, RFN_ABSENT, RFN_STRING }, rfn_concat<true> },
  { T_CONCAT_WS, DB_TYPE_VARCHAR, { RFN_STRING, RFN_STRING, RFN_STRING }, rfn_concat<true> },
  { T_STRCMP, DB_TYPE_INTEGER, { RFN_STRING, RFN_STRING, RFN_ABSENT }, rfn_strcmp },
  { T_SUBSTRING_INDEX, RFN_STRING, { RFN_STRING, RFN_STRING, DB_TYPE_INTEGER }, rfn_substring_index },
  { T_SUBSTRING, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_substring<T_SUBSTRING> },
  { T_SUBSTRING, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, rfn_substring<T_SUBSTRING> },
  { T_LEFT, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_substring<T_LEFT> },
  { T_RIGHT, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_substring<T_RIGHT> },
  { T_MID, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, rfn_substring<T_MID> },
  { 0, RFN_ABSENT, { RFN_ABSENT, RFN_ABSENT, RFN_ABSENT }, NULL }
};
/* *INDENT-ON* */
