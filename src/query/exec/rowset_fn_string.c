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
/* *INDENT-ON* */

/* SUBSTR, SUBSTRING, MID: the result lies in the bytes of the operand */
static int
rfn_substring (ROWSET_FN_CALL * call)
{
  const ROWSET_COL *const from = call->args[0], *const start = call->args[1], *const length = call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
  const bool is_mysql = prm_get_integer_value (PRM_ID_COMPAT_MODE) == COMPAT_MYSQL;

  /* *INDENT-OFF* */
  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rfn_slice (from, row);
      const unsigned char *sub;
      int size;

      if (!rfn_has (from, row) || !rfn_has (start, row) || (length != NULL && !rfn_has (length, row))
	  || !qstr_substring_raw ((MISC_OPERAND) call->misc, is_mysql, (const unsigned char *) s->ptr, (int) s->len, codeset,
				  ((const int *) start->data)[rowset_cell (start, row)], length != NULL,
				  length != NULL ? ((const int *) length->data)[rowset_cell (length, row)] : 0, &sub, &size))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      rowset_fn_put_bytes (call->dst, row, (const char *) sub, (uint32_t) size, empty_is_null);
      return NO_ERROR;
    });
  /* *INDENT-ON* */
}

/* *INDENT-OFF* */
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
  { T_SUBSTRING, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_substring },
  { T_SUBSTRING, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, rfn_substring },
  { 0, RFN_ABSENT, { RFN_ABSENT, RFN_ABSENT, RFN_ABSENT }, NULL }
};
/* *INDENT-ON* */
