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
 * rowset_fn_cast.c - conversions over a batch (rowset_fn.h)
 */

#include "rowset_fn.h"

#include <string.h>

#include "error_manager.h"
#include "numeric_opfunc.h"
#include "object_domain_convert.h"
#include "rowset_numeric.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* *INDENT-OFF* */
/* a number as one of another type. Each row is computed, asked for or not; the first asked for that does not fit ends it */
template <DB_TYPE DST, typename FROM, typename TO>
static int
rfn_cast_number (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0];
  const FROM *const __restrict a = (const FROM *) from->data;
  TO *const __restrict d = (TO *) call->dst->data;
  const bool is_const = (from->flags & RCOL_FLAG_CONST) != 0;
  const uint32_t mask = is_const ? 0 : UINT32_MAX;

  for (uint32_t w = 0, first = 0; first < call->cnt; w++, first += 64U)
    {
      const uint64_t nulls = is_const ? (uint64_t) 0 - (from->null_bits[0] & 1) : from->null_bits[w];
      const uint32_t n = call->cnt - first < 64U ? call->cnt - first : 64U;
      uint64_t bad = 0;

      call->dst->null_bits[w] = (call->dst->null_bits[w] & ~call->rows[w]) | (nulls & call->rows[w]);
      if ((call->rows[w] & ~nulls) == 0)
	{
	  continue;
	}
      for (uint32_t i = 0; i < n; i++)
	{
	  TO value = 0;

	  bad |= (uint64_t) !tp_assign_number<DST> (a[(first + i) & mask], &value) << i;
	  d[first + i] = value;
	}
      bad &= call->rows[w] & ~nulls;
      if (__builtin_expect (bad != 0, 0))
	{
	  call->error_row = first + (uint32_t) __builtin_ctzll (bad);
	  return ROWSET_FN_ROW_FAILS;
	}
    }
  return NO_ERROR;
}

static bool
rfn_numeric_to (const NUMERIC_VIEW &from, short *to)
{
  return numeric_raw_to_short (&from, to);
}

static bool
rfn_numeric_to (const NUMERIC_VIEW &from, int *to)
{
  return numeric_raw_to_int (&from, to);
}

static bool
rfn_numeric_to (const NUMERIC_VIEW &from, DB_BIGINT *to)
{
  return numeric_coerce_num_to_bigint (from.digits, from.scale, to, from.is_negative) == NO_ERROR;
}

static bool
rfn_numeric_to (const NUMERIC_VIEW &from, float *to)
{
  numeric_raw_to_float (&from, to);
  return !OR_CHECK_FLOAT_OVERFLOW (*to);
}

static bool
rfn_numeric_to (const NUMERIC_VIEW &from, double *to)
{
  numeric_raw_to_double (&from, to);
  return !OR_CHECK_DOUBLE_OVERFLOW (*to);
}

/* a NUMERIC as one of another type of numbers */
template <typename TO>
static int
rfn_cast_numeric (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0], *const to = call->dst;

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      unsigned char digits[DB_NUMERIC_BUF_SIZE];
      NUMERIC_VIEW view;

      if (rowset_is_null (from, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      rowset_num_stored_view ((const unsigned char *) rowset_slice (from, row)->ptr, digits, &view);
      if (!rfn_numeric_to (view, (TO *) to->data + row))
	{
	  return ROWSET_FN_ROW_FAILS;
	}
      rowset_fn_put_value (call->dst, row);
      return NO_ERROR;
    });
}

/* an integer as a VARCHAR */
template <typename FROM>
static int
rfn_cast_integer_to_varchar (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[0];
  const int precision = call->dst->domain->precision;

  return rowset_fn_each_row (call, [=] (uint32_t row) -> int
    {
      char text[TP_BIGINT_PRECISION + 2 + 1];
      size_t size;
      char *bytes;

      if (rowset_is_null (from, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      (void) tp_ltoa ((DB_BIGINT) ((const FROM *) from->data)[rowset_cell (from, row)], text, 10);
      size = strlen (text);
      if (precision != TP_FLOATING_PRECISION_VALUE && size > (size_t) precision)
	{
	  return ROWSET_FN_ROW_FAILS;
	}
      bytes = (char *) rowset_arena_alloc (call->arena, size);
      if (bytes == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      memcpy (bytes, text, size);
      rowset_fn_put_bytes (call->dst, row, bytes, (uint32_t) size, false);
      return NO_ERROR;
    });
}

#define RFN_CAST(src, from, dst, to) { src, dst, rfn_cast_number<dst, from, to> }

/* the ones that always fit are REX_WIDEN */
const ROWSET_FN_CAST_ENTRY rowset_fn_Casts[] =
{
  RFN_CAST (DB_TYPE_INTEGER, int, DB_TYPE_SHORT, short),
  RFN_CAST (DB_TYPE_BIGINT, DB_BIGINT, DB_TYPE_SHORT, short),
  RFN_CAST (DB_TYPE_FLOAT, float, DB_TYPE_SHORT, short),
  RFN_CAST (DB_TYPE_DOUBLE, double, DB_TYPE_SHORT, short),
  RFN_CAST (DB_TYPE_BIGINT, DB_BIGINT, DB_TYPE_INTEGER, int),
  RFN_CAST (DB_TYPE_FLOAT, float, DB_TYPE_INTEGER, int),
  RFN_CAST (DB_TYPE_DOUBLE, double, DB_TYPE_INTEGER, int),
  RFN_CAST (DB_TYPE_FLOAT, float, DB_TYPE_BIGINT, DB_BIGINT),
  RFN_CAST (DB_TYPE_DOUBLE, double, DB_TYPE_BIGINT, DB_BIGINT),
  RFN_CAST (DB_TYPE_DOUBLE, double, DB_TYPE_FLOAT, float),
  { DB_TYPE_NUMERIC, DB_TYPE_SHORT, rfn_cast_numeric<short> },
  { DB_TYPE_NUMERIC, DB_TYPE_INTEGER, rfn_cast_numeric<int> },
  { DB_TYPE_NUMERIC, DB_TYPE_BIGINT, rfn_cast_numeric<DB_BIGINT> },
  { DB_TYPE_NUMERIC, DB_TYPE_FLOAT, rfn_cast_numeric<float> },
  { DB_TYPE_NUMERIC, DB_TYPE_DOUBLE, rfn_cast_numeric<double> },
  { DB_TYPE_SHORT, DB_TYPE_VARCHAR, rfn_cast_integer_to_varchar<short> },
  { DB_TYPE_INTEGER, DB_TYPE_VARCHAR, rfn_cast_integer_to_varchar<int> },
  { DB_TYPE_BIGINT, DB_TYPE_VARCHAR, rfn_cast_integer_to_varchar<DB_BIGINT> },
  { 0, 0, NULL }
};
/* *INDENT-ON* */

/*
 * rowset_fn_find_cast () - the loop of a cast or an assignment (DOMAIN_CONVERT_ASSIGN)
 *   return: NULL for none
 */
ROWSET_FN
rowset_fn_find_cast (int from, int to)
{
  static const ROWSET_FN_CAST_ENTRY *const tables[] = { rowset_fn_Casts, rowset_fn_String_casts };
  const ROWSET_FN_CAST_ENTRY *entry;
  size_t i;

  for (i = 0; i < sizeof (tables) / sizeof (tables[0]); i++)
    {
      for (entry = tables[i]; entry->fn != NULL; entry++)
	{
	  if (entry->from == from && entry->to == to)
	    {
	      return entry->fn;
	    }
	}
    }
  return NULL;
}
