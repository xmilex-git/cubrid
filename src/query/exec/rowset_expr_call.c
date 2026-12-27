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
 * rowset_expr_call.c - the operators, functions and casts of a program: a loop over raw values, or the body of the row path for
 * each wanted row (CBRD-28986)
 */

#include "rowset_expr_loops.h"
#include "rowset_expr_dbval.h"

#include <assert.h>
#include <string.h>

#include "dbtype.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "query_opfunc.h"
#include "string_opfunc.h"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* what a REX_CALL keeps over the rows of a batch */
typedef struct rex_calling
{
  const ROWSET_EXPR_CALLED *called;
  const uint16_t *operands;
  ARITH_OP op;			/* a copy: the value and the kept buffer are of this run */
  uint64_t changing;		/* bit i: operand i of the first 64 has a value for each row; the later ones are read again */
  uint8_t lazy;			/* the operands not to be read after a NULL first one */
} REX_CALLING;

/* the value of an operand for a body, in slot or where it lies; a NULL has the type of its column */
static int
rex_read_operand (const ROWSET_COL * col, uint32_t row, DB_VALUE * slot, DB_VALUE ** arg)
{
  *arg = slot;
  if (rowset_is_null (col, row))
    {
      return db_value_domain_init (slot, (DB_TYPE) col->type_id, col->domain->precision, col->domain->scale);
    }
  if (col->fmt == RCOL_FMT_DBVAL)
    {
      *arg = (DB_VALUE *) rowset_dbval (col, row);
      return NO_ERROR;
    }
  return rex_get_value (col, row, slot);
}

static int
rex_call_begin (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, REX_CALLING * c)
{
  uint32_t i;
  int error;

  c->called = &x->link->calls[step->aux];
  c->operands = rowset_expr_operands (x->run->plan, x->prog) + step->a;
  c->op = c->called->op;
  c->changing = 0;
  c->lazy = rex_null_is_empty (step) ? 0 : c->called->call->lazy;
  for (i = 0; i < 4; i++)
    {
      x->arg_ptrs[i] = NULL;
    }
  for (i = 0; i < step->b; i++)
    {
      const ROWSET_COL *col;

      if (c->operands[i] == ROWSET_EXPR_NONE)
	{
	  x->arg_ptrs[i] = NULL;
	  continue;
	}
      col = x->vals[c->operands[i]];
      /* a string or a document that is decoded for the call is given back after each row */
      if (i >= 64 || !(col->flags & RCOL_FLAG_CONST)
	  || (col->fmt == RCOL_FMT_SLICE && !rowset_is_null (col, 0)
	      && (rowset_slice (col, 0)->flags != 0 || col->type_id == DB_TYPE_JSON)))
	{
	  c->changing |= i < 64 ? (uint64_t) 1 << i : 0;
	  continue;
	}
      error = rex_read_operand (col, 0, &x->args[i], &x->arg_ptrs[i]);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  return NO_ERROR;
}

static int
rex_call_body (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, REX_CALLING * c, bool left_is_null)
{
  const ROWSET_EXPR_CALL *const call = c->called->call;
  FETCH_ARITH_ARGS a;
  uint32_t i;
  int error;

  if (call->kind == REX_CALL_FUNCTION)
    {
      if (c->called->function != NULL)
	{
	  return c->called->function (c->op.value, x->arg_ptrs, step->b);
	}
      if (call->code == F_CLASS_OF)
	{
	  return qdata_get_class_of (x->thread_p, x->arg_ptrs[0], c->op.value);
	}
      if (call->code == F_VID)
	{
	  return qdata_make_vobj (x->arg_ptrs, step->b, c->op.value);
	}
      error = qdata_regexp ((FUNC_CODE) call->code, c->op.value, x->arg_ptrs, step->b, &x->regexes[call->misc]);
      rex_drop_bad_regex (&x->regexes[call->misc], error != NO_ERROR || DB_IS_NULL (c->op.value));
      return error;
    }
  if (call->fails != NO_ERROR)
    {
      /* the operator is an error for these types, but for a NULL */
      for (i = 0; i < step->b; i++)
	{
	  if (x->arg_ptrs[i] != NULL && DB_IS_NULL (x->arg_ptrs[i]))
	    {
	      return NO_ERROR;
	    }
	}
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, call->fails, 0);
      return call->fails;
    }
  a.arithptr = &c->op;
  a.flags = (int) call->flags;
  a.has_right = step->b > 1 && c->operands[1] != ROWSET_EXPR_NONE;
  a.vd = &x->vd;
  a.regu_var = NULL;
  a.obj_oid = NULL;
  a.tplrec = NULL;
  a.peek_left = x->arg_ptrs[0];
  a.peek_right = left_is_null && (c->lazy & 2) ? NULL : x->arg_ptrs[1];
  a.peek_third = left_is_null && (c->lazy & 4) ? NULL : x->arg_ptrs[2];
  a.peek_fourth = x->arg_ptrs[3];
  a.domain = (TP_DOMAIN *) x->vals[step->dst]->domain;
  a.arith_domain = c->op.domain;
  error = fetch_arith_reject_stream_operands (&a);
  return error != NO_ERROR ? error : c->called->body (x->thread_p, &a);
}

/* one row: its operands, the body, and its value into the cell */
REX_INLINE int
rex_call_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, REX_CALLING * c, uint32_t row)
{
  DB_VALUE value = DB_VALUE ();	/* made new for each row: nothing of another row */
  bool left_is_null = false;
  uint32_t i;
  int error = NO_ERROR;

  db_make_null (&value);
  c->op.value = &value;
  for (i = 0; i < step->b && error == NO_ERROR; i++)
    {
      if ((i < 64 ? (c->changing >> i) & 1 : c->operands[i] != ROWSET_EXPR_NONE)
	  && !(left_is_null && i < 8 && (c->lazy >> i) & 1))
	{
	  error = rex_read_operand (x->vals[c->operands[i]], row, &x->args[i], &x->arg_ptrs[i]);
	}
      left_is_null = left_is_null || (i == 0 && x->arg_ptrs[0] != NULL && DB_IS_NULL (x->arg_ptrs[0]));
    }
  if (error == NO_ERROR)
    {
      error = rex_call_body (x, step, c, left_is_null);
    }
  for (i = 0; i < step->b; i++)
    {
      if (x->arg_ptrs[i] == &x->args[i])
	{
	  rex_give_back (&x->args[i]);	/* a string that was decoded for the call */
	  x->args[i].need_clear = false;
	}
    }
  if (error != NO_ERROR)
    {
      (void) pr_clear_value (&value);
      return error;
    }
  return rex_put_value (x, x->vals[step->dst], row, &value);
}

/* the value of a in the domain of dst, by the converter the link found */
REX_INLINE int
rex_cast_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  const ROWSET_EXPR_CALLED *const called = &x->link->calls[step->aux];
  const ARITH_OP *const op = &called->op;
  ROWSET_COL *const dst = x->vals[step->dst];
  DB_VALUE slot, value, *from;
  TP_DOMAIN_STATUS status = DOMAIN_COMPATIBLE;
  int error = rex_read_operand (x->vals[step->a], row, &slot, &from);

  db_make_null (&value);
  if (error != NO_ERROR)
    {
      return error;
    }
  if (called->call->kind == REX_CALL_CONVERT)
    {
      error = fetch_convert_operand (op->conv[0], called->call->code, op->domain, from, &value);
    }
  else
    {
      status = called->call->code == REX_CAST_AUTO
	? tp_value_auto_cast_with_converter (from, &value, op->domain, op->conv_type[0], op->conv[0])
	: tp_value_cast_with_converter (from, &value, op->domain, called->call->code == REX_CAST_FORCE,
					op->conv_type[0], op->conv[0]);
      if (status != DOMAIN_COMPATIBLE && called->call->code == REX_CAST_NULL && er_errid () != ER_OUT_OF_VIRTUAL_MEMORY)
	{
	  (void) pr_clear_value (&value);
	  db_make_null (&value);
	  er_clear ();
	}
      else if (status != DOMAIN_COMPATIBLE)
	{
	  error = tp_domain_status_er_set (status, ARG_FILE_LINE, from, op->domain);
	}
    }
  if (from == &slot)
    {
      rex_give_back (&slot);
    }
  if (error != NO_ERROR)
    {
      (void) pr_clear_value (&value);
      return error;
    }
  return rex_put_value (x, dst, row, &value);
}

/* a string of the rows is stored in another way, or is the maximum one (RCOL_SLICE_*) */
static bool
rex_has_encoded (const ROWSET_COL * col, const ROWSET_MASK * rows, uint32_t words)
{
  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;
  uint32_t w, flags = 0;

  if (col->flags & RCOL_FLAG_CONST)
    {
      return !rowset_is_null (col, 0) && slices[0].flags != 0;
    }
  for (w = 0; w < words; w++)
    {
      uint64_t todo = rows->active_bits[w] & ~col->null_bits[w];

      for (; todo != 0; todo &= todo - 1)
	{
	  flags |= slices[w * 64U + (uint32_t) __builtin_ctzll (todo)].flags;
	}
    }
  return flags != 0;
}

int
rex_call (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  REX_CALLING calling;
  uint32_t row;
  int error;

  if (rex_call_begin (x, step, 0, &calling) != NO_ERROR)
    {
      return rows->active_cnt == 0 ? NO_ERROR : rowset_expr_row_error_set (x, rex_first_active (rows));
    }
  /* *INDENT-OFF* */
  REX_CALLING *const c = &calling;
  error = rowset_each_row (rows->active_bits, x->cnt, &row, [=] (uint32_t row) { return rex_call_one (x, step, c, row); });
  /* *INDENT-ON* */
  if (__builtin_expect (error != NO_ERROR, 0))
    {
      return rowset_expr_row_error_set (x, row);
    }
  if (er_errid () != NO_ERROR)
    {
      er_clear ();		/* a body that gives a value for what it cannot read, as JSON_VALID, leaves its error behind */
    }
  return NO_ERROR;
}

/* the loop of a cast over the raw values of the batch. A row whose value does not fit goes through the conversion of the row path,
 * which knows its error, or that it is NULL */
int
rowset_expr_cast_batch (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  uint64_t left[ROWSET_MASK_WORDS];
  const uint32_t words = rex_words (x);
  ROWSET_FN_CALL call = ROWSET_FN_CALL ();
  const ROWSET_COL *const from = x->vals[step->a];
  uint32_t w;

  if (TP_IS_CHAR_TYPE (from->type_id) && rex_has_encoded (from, rows, words))
    {
      return rex_each_row < rex_cast_one > (x, step, rows);
    }
  memcpy (left, rows->active_bits, words * sizeof (*left));
  call.args[0] = from;
  call.dst = x->vals[step->dst];
  call.arena = rex_arena_of (x, call.dst);
  call.rows = left;
  call.cnt = x->cnt;
  for (;;)
    {
      const int error = x->link->calls[step->aux].batch (&call);

      if (__builtin_expect (error == NO_ERROR, 1))
	{
	  return NO_ERROR;
	}
      if (error != ROWSET_FN_ROW_FAILS || rex_cast_one (x, step, call.error_row) != NO_ERROR)
	{
	  return rowset_expr_row_error_set (x, call.error_row);
	}
      for (w = 0; w < words; w++)
	{
	  left[w] &= ~rowset_expr_rows_before (~(uint64_t) 0, w, call.error_row + 1);
	}
    }
}


/* the loop of an operator over the raw values of the batch (rowset_fn.h) */
int
rowset_expr_call_batch (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_EXPR_CALLED *const called = &x->link->calls[step->aux];
  const uint16_t *const operands = rowset_expr_operands (x->run->plan, x->prog) + step->a;
  ROWSET_FN_CALL call;
  uint32_t i;
  int error;

  for (i = 0; i < ROWSET_FN_ARGS; i++)
    {
      call.args[i] = i < step->b && operands[i] != ROWSET_EXPR_NONE ? x->vals[operands[i]] : NULL;
      if (call.args[i] != NULL && call.args[i]->fmt == RCOL_FMT_SLICE
	  && rex_has_encoded (call.args[i], rows, rex_words (x)))
	{
	  return rex_call (x, step, rows);
	}
    }
  call.dst = x->vals[step->dst];
  call.arena = rex_arena_of (x, call.dst);
  call.rows = rows->active_bits;
  call.cnt = x->cnt;
  call.misc = called->call->misc;
  call.error_row = 0;
  error = called->batch (&call);
  return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rowset_expr_row_error_set (x, call.error_row);
}

ROWSET_EXPR_LOOPS
rex_cast_loops (int, int)
{
  return rex_loops_each_row < rex_cast_one > ();
}
