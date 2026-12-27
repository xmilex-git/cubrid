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
 * rowset_expr_session.c - the values that are not made from the operands alone: of serials, of the session, of a generator, and
 * files (CBRD-28988)
 */

#include "rowset_expr_loops.h"
#include "rowset_expr_dbval.h"

#include <assert.h>
#include <stdlib.h>
#include <string.h>

#include "dbtype.h"
#include "error_manager.h"
#include "object_primitive.h"
#include "query_manager.h"
#include "serial.h"
#include "server_interface.h"
#include "session.h"
#include "string_opfunc.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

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
  rex_give_back (&value);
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
REX_INLINE int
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
      number = x->run->stmt_const.lrand;
      real = x->run->stmt_const.drand;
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
  rex_give_back (&bytes);
  if (error != NO_ERROR)
    {
      (void) pr_clear_value (&file);
      return error;
    }
  return rex_put_value (x, dst, row, &file);
}

ROWSET_EXPR_LOOPS
rex_serial_loops (int, int)
{
  return rex_loops_each_row < rex_serial_one > ();
}

ROWSET_EXPR_LOOPS
rex_set_variable_loops (int, int)
{
  return rex_loops_each_row < rex_set_variable_one > ();
}

ROWSET_EXPR_LOOPS
rex_get_variable_loops (int, int)
{
  return rex_loops_each_row < rex_get_variable_one > ();
}

ROWSET_EXPR_LOOPS
rex_session_loops (int, int)
{
  return rex_loops_each_row < rex_session_one > ();
}

ROWSET_EXPR_LOOPS
rex_rand_loops (int, int)
{
  return rex_loops_each_row < rex_rand_one > ();
}

ROWSET_EXPR_LOOPS
rex_sys_guid_loops (int, int)
{
  return rex_loops_each_row < rex_sys_guid_one > ();
}

ROWSET_EXPR_LOOPS
rex_make_file_loops (int, int)
{
  return rex_loops_each_row < rex_make_file_one > ();
}
