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
 * rowset_fn.h - operators and functions over a batch of raw values (CBRD-28986)
 *
 * A function has three parts.
 * - The core computes one value from raw ones: numbers, a pointer with a length. It lies beside the function of the row path, in
 *   string_opfunc.c or its kind, and knows neither a DB_VALUE nor a rowset.
 * - The function of the row path is a shell: it takes the raw values out of its DB_VALUEs, calls the core and makes a DB_VALUE of
 *   the result. So there is one place that says what the function gives.
 * - The loop is a ROWSET_FN in rowset_fn_*.c. What is the same for the whole batch (a parameter of the system, the alphabet, a
 *   constant operand) is settled before the first row.
 *
 * What a loop keeps to:
 * - it computes the rows of call->rows and no others, and sets the NULL bit of dst for each of them, or clears it;
 * - it reads an operand with rowset_cell (), for the operand can be constant;
 * - the bytes of a result are of call->arena, or lie in those of an operand (SUBSTR): both live as long as the batch;
 * - under oracle_style_empty_string an empty string that it makes is NULL (rowset_fn_put_bytes ());
 * - for an error it calls er_set (), says the row in error_row and returns the error. The rows before it have their values.
 *
 * A table for each family names the operator, the types of its result and its operands, and the loop. An operator with other types,
 * or one whose operands or result are converted, runs through the function of the row path, a row at a time (rex_call ()).
 */

#ifndef _ROWSET_FN_H_
#define _ROWSET_FN_H_

#include "rowset.h"

#define ROWSET_FN_ARGS  3U	/* the left, the right and the third operand of an operator */

/* the type of an operand in a table: a DB_TYPE, or one of these */
#define RFN_ABSENT   (-1)
#define RFN_STRING   (-2)	/* CHAR or VARCHAR */

/* what the loop of a cast returns for a row whose value does not fit: error_row is the row, those before it have their values. The
 * caller gives it its error, or NULL, and calls the loop again for the rows behind it */
#define ROWSET_FN_ROW_FAILS  1

typedef struct rowset_fn_call
{
  const ROWSET_COL *args[ROWSET_FN_ARGS];	/* NULL for one that the statement leaves out */
  ROWSET_COL *dst;
  ROWSET_ARENA *arena;
  const uint64_t *rows;
  uint32_t cnt;			/* of the batch; 1 for a constant dst */
  int misc;			/* MISC_OPERAND */
  uint32_t error_row;		/* out */
} ROWSET_FN_CALL;

typedef int (*ROWSET_FN) (ROWSET_FN_CALL * call);

typedef struct rowset_fn_entry
{
  int opcode;			/* OPERATOR_TYPE */
  int8_t result;		/* the type of dst, as those of the operands */
  int8_t types[ROWSET_FN_ARGS];
  ROWSET_FN fn;			/* NULL ends a table */
} ROWSET_FN_ENTRY;

extern const ROWSET_FN_ENTRY rowset_fn_Dates[];
extern const ROWSET_FN_ENTRY rowset_fn_Numbers[];
extern const ROWSET_FN_ENTRY rowset_fn_Strings[];

/* a cast, or an assignment (DOMAIN_CONVERT_ASSIGN), from one DB_TYPE to another */
typedef struct rowset_fn_cast_entry
{
  int8_t from;
  int8_t to;
  ROWSET_FN fn;			/* NULL ends a table */
} ROWSET_FN_CAST_ENTRY;

extern const ROWSET_FN_CAST_ENTRY rowset_fn_Casts[];
extern const ROWSET_FN_CAST_ENTRY rowset_fn_String_casts[];

extern ROWSET_FN rowset_fn_find (int opcode, int result, const int *types);
extern ROWSET_FN rowset_fn_find_cast (int from, int to);

/* *INDENT-OFF* */
/* f (row) for the wanted rows of the call; an error that it returns is that of the call, at that row */
template <typename F>
static inline __attribute__ ((always_inline)) int
rowset_fn_each_row (ROWSET_FN_CALL * call, F f)
{
  return rowset_each_row (call->rows, call->cnt, &call->error_row, f);
}
/* *INDENT-ON* */

static inline void
rowset_fn_put_null (ROWSET_COL * dst, uint32_t row)
{
  dst->null_bits[row / 64U] |= (uint64_t) 1 << (row % 64U);
}

static inline void
rowset_fn_put_value (ROWSET_COL * dst, uint32_t row)
{
  dst->null_bits[row / 64U] &= ~((uint64_t) 1 << (row % 64U));
}

static inline void
rowset_fn_put_bytes (ROWSET_COL * dst, uint32_t row, const char *bytes, uint32_t size, bool empty_is_null)
{
  ROWSET_SLICE *const slice = (ROWSET_SLICE *) dst->data + row;

  if (size == 0 && empty_is_null)
    {
      rowset_fn_put_null (dst, row);
      return;
    }
  rowset_fn_put_value (dst, row);
  slice->ptr = bytes;
  slice->len = size;
  slice->flags = 0;
}

#endif /* _ROWSET_FN_H_ */
