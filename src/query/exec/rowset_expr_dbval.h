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
 * rowset_expr_dbval.h - a cell as a DB_VALUE and back, for a step that still calls a function over DB_VALUEs (CBRD-28986)
 *
 * It goes away with the last of them. A new step does not include it.
 */

#ifndef _ROWSET_EXPR_DBVAL_H_
#define _ROWSET_EXPR_DBVAL_H_

#include "dbtype.h"
#include "exec_test_hooks.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "rowset_expr_loops.h"

REX_INLINE int
rex_get_value (const ROWSET_COL * col, uint32_t row, DB_VALUE * value)
{
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_STEP_DBVAL);
  return rowset_get_dbval (col->owner, col->pos, rowset_cell (col, row), value);
}

/* most values point into the rowset and own nothing */
REX_INLINE void
rex_give_back (DB_VALUE * value)
{
  if (value->need_clear)
    {
      (void) pr_clear_value (value);
    }
}

/* the value into the cell of a row, which takes it over */
static int
rex_put_value (ROWSET_EXPR_STATE * x, ROWSET_COL * dst, uint32_t row, DB_VALUE * value)
{
  const uint32_t cell = rowset_cell (dst, row);
  const uint64_t bit = (uint64_t) 1 << (cell % 64U);
  uint32_t size;
  char *bytes;
  int error;

  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_STEP_DBVAL);
  if (DB_IS_NULL (value))
    {
      dst->null_bits[cell / 64U] |= bit;
      return NO_ERROR;
    }
  if (__builtin_expect (DB_VALUE_DOMAIN_TYPE (value) != (DB_TYPE) dst->type_id, 0)
      && !(TP_IS_CHAR_TYPE (DB_VALUE_DOMAIN_TYPE (value)) && TP_IS_CHAR_TYPE (dst->type_id)))
    {
      (void) pr_clear_value (value);
      return xasl_plan_corrupt ("a call gives a value of another type");
    }
  dst->null_bits[cell / 64U] &= ~bit;
  switch (dst->fmt)
    {
    case RCOL_FMT_FIXED:
      if (dst->type_id == DB_TYPE_ENUMERATION)
	{
	  ((unsigned short *) dst->data)[cell] = db_get_enum_short (value);
	  (void) pr_clear_value (value);
	  return NO_ERROR;
	}
      memcpy ((char *) dst->data + (size_t) cell * dst->elem_size, &value->data, dst->elem_size);
      return NO_ERROR;
    case RCOL_FMT_SLICE:
      size = rowset_packed_size (value);
      bytes = (char *) rowset_arena_alloc (rex_arena_of (x, dst), size);
      error = bytes == NULL ? ER_OUT_OF_VIRTUAL_MEMORY
	: rowset_pack_dbval (value, bytes, size, (ROWSET_SLICE *) dst->data + cell);
      (void) pr_clear_value (value);
      return error;
    default:
      value->need_clear = value->need_clear || TP_IS_SET_TYPE (DB_VALUE_DOMAIN_TYPE (value));	/* rowset.h */
      ((DB_VALUE *) dst->data)[cell] = *value;
      return NO_ERROR;
    }
}

#endif /* _ROWSET_EXPR_DBVAL_H_ */
