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
/* *INDENT-ON* */

/* SUBSTR, SUBSTRING, MID: the result lies in the bytes of the operand */
static int
rfn_substring (ROWSET_FN_CALL * call)
{
  const ROWSET_COL *const from = call->args[0], *const start = call->args[1], *const length = call->args[2];
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (from->domain);
  const bool empty_is_null = prm_get_bool_value (PRM_ID_ORACLE_STYLE_EMPTY_STRING);
  const bool is_mysql = prm_get_integer_value (PRM_ID_COMPAT_MODE) == COMPAT_MYSQL;

  return rowset_fn_each_row (call,[ =] (uint32_t row)->int
			     {
			     const ROWSET_SLICE * const s = rfn_slice (from, row);
			     const unsigned char *sub;
			     int size;
			     if (!rfn_has (from, row) || !rfn_has (start, row)
				 || (length != NULL && !rfn_has (length, row))
				 || !qstr_substring_raw ((MISC_OPERAND) call->misc, is_mysql,
							 (const unsigned char *) s->ptr, (int) s->len, codeset,
							 ((const int *) start->data)[rowset_cell (start, row)],
							 length != NULL,
							 length !=
							 NULL ? ((const int *) length->
								 data)[rowset_cell (length, row)] : 0, &sub, &size))
			     {
			     rowset_fn_put_null (call->dst, row); return NO_ERROR;}
			     rowset_fn_put_bytes (call->dst, row, (const char *) sub, (uint32_t) size, empty_is_null);
			     return NO_ERROR;}
  );
}

/* *INDENT-OFF* */
const ROWSET_FN_ENTRY rowset_fn_Strings[] =
{
  { T_UPPER, RFN_STRING, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_letter_case<intl_upper_string_size, intl_upper_string> },
  { T_LOWER, RFN_STRING, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_letter_case<intl_lower_string_size, intl_lower_string> },
  { T_SUBSTRING, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_substring },
  { T_SUBSTRING, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, rfn_substring },
  { 0, RFN_ABSENT, { RFN_ABSENT, RFN_ABSENT, RFN_ABSENT }, NULL }
};
/* *INDENT-ON* */
