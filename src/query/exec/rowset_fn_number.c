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
 * rowset_fn_number.c - functions of numbers over a batch (rowset_fn.h)
 */

#include "rowset_fn.h"

#include <math.h>

#include "arith_op.hpp"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* a number for each row from the right operand, for a function that has no error. Each row is computed, asked for or not */
/* *INDENT-OFF* */
template <typename FROM, typename TO, TO (*CORE) (FROM)>
static int
rfn_number (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[1];
  const FROM *const __restrict a = (const FROM *) from->data;
  TO *const __restrict d = (TO *) call->dst->data;
  const uint32_t mask = (from->flags & RCOL_FLAG_CONST) ? 0 : UINT32_MAX;

  for (uint32_t w = 0; w < (call->cnt + 63U) / 64U; w++)
    {
      call->dst->null_bits[w] = (from->flags & RCOL_FLAG_CONST) ? (uint64_t) 0 - (from->null_bits[0] & 1) : from->null_bits[w];
    }
  for (uint32_t row = 0; row < call->cnt; row++)
    {
      d[row] = CORE (a[row & mask]);
    }
  return NO_ERROR;
}

template <typename T>
static T
rfn_same (T value)
{
  return value;
}

static double
rfn_floor (double value)
{
  return floor (value);
}

static float
rfn_floor_float (float value)
{
  return (float) floor (value);
}

static double
rfn_ceil (double value)
{
  return ceil (value);
}

static float
rfn_ceil_float (float value)
{
  return (float) ceil (value);
}

const ROWSET_FN_ENTRY rowset_fn_Numbers[] =
{
  { T_FLOOR, DB_TYPE_SHORT, { RFN_ABSENT, DB_TYPE_SHORT, RFN_ABSENT }, rfn_number<short, short, rfn_same<short>> },
  { T_FLOOR, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_number<int, int, rfn_same<int>> },
  { T_FLOOR, DB_TYPE_BIGINT, { RFN_ABSENT, DB_TYPE_BIGINT, RFN_ABSENT }, rfn_number<DB_BIGINT, DB_BIGINT, rfn_same<DB_BIGINT>> },
  { T_FLOOR, DB_TYPE_FLOAT, { RFN_ABSENT, DB_TYPE_FLOAT, RFN_ABSENT }, rfn_number<float, float, rfn_floor_float> },
  { T_FLOOR, DB_TYPE_DOUBLE, { RFN_ABSENT, DB_TYPE_DOUBLE, RFN_ABSENT }, rfn_number<double, double, rfn_floor> },
  { T_CEIL, DB_TYPE_SHORT, { RFN_ABSENT, DB_TYPE_SHORT, RFN_ABSENT }, rfn_number<short, short, rfn_same<short>> },
  { T_CEIL, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_number<int, int, rfn_same<int>> },
  { T_CEIL, DB_TYPE_BIGINT, { RFN_ABSENT, DB_TYPE_BIGINT, RFN_ABSENT }, rfn_number<DB_BIGINT, DB_BIGINT, rfn_same<DB_BIGINT>> },
  { T_CEIL, DB_TYPE_FLOAT, { RFN_ABSENT, DB_TYPE_FLOAT, RFN_ABSENT }, rfn_number<float, float, rfn_ceil_float> },
  { T_CEIL, DB_TYPE_DOUBLE, { RFN_ABSENT, DB_TYPE_DOUBLE, RFN_ABSENT }, rfn_number<double, double, rfn_ceil> },
  { 0, RFN_ABSENT, { RFN_ABSENT, RFN_ABSENT, RFN_ABSENT }, NULL }
};
/* *INDENT-ON* */

static bool
rfn_is_type (int8_t wanted, int type)
{
  return wanted == type || (wanted == RFN_STRING && (type == DB_TYPE_CHAR || type == DB_TYPE_VARCHAR));
}

/*
 * rowset_fn_find () - the loop of an operator
 *   return: NULL for none
 *   types(in): of the three operands, RFN_ABSENT for one that the statement leaves out
 */
ROWSET_FN
rowset_fn_find (int opcode, int result, const int *types)
{
  static const ROWSET_FN_ENTRY *const tables[] = { rowset_fn_Dates, rowset_fn_Numbers, rowset_fn_Strings };
  const ROWSET_FN_ENTRY *entry;
  size_t i;

  for (i = 0; i < sizeof (tables) / sizeof (tables[0]); i++)
    {
      for (entry = tables[i]; entry->fn != NULL; entry++)
	{
	  if (entry->opcode == opcode && rfn_is_type (entry->result, result) && rfn_is_type (entry->types[0], types[0])
	      && rfn_is_type (entry->types[1], types[1]) && rfn_is_type (entry->types[2], types[2]))
	    {
	      return entry->fn;
	    }
	}
    }
  return NULL;
}
