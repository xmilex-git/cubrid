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
 * rowset_expr_plan.c - checks of the programs of a read-only plan (CBRD-28933)
 */

#include "rowset_expr_plan.h"

#include <assert.h>
#include <string.h>

#include "arith_op.hpp"
#include "dbtype.h"
#include "domain_rules.h"
#include "error_manager.h"
#include "language_support.h"
#include "object_domain.h"
#include "numeric_opfunc.h"
#include "object_primitive.h"
#include "regu_var.hpp"
#include "xasl_rel_op.hpp"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* what a step's dst, a and b name */
typedef enum rex_operand
{
  REX_NO = 0,			/* nothing: 0 */
  REX_BITS,
  REX_BITS_OR_NONE,
  REX_MASK,
  REX_VALUE,
  REX_VALUE_OR_NONE,
  REX_COMPARISON,
  REX_GENERATOR,
  REX_REGEX,
  REX_CODE,			/* a REL_OP or a DB_LOGICAL */
  REX_OPERANDS,			/* a place in the operands, or how many */
  REX_CALLED,			/* a ROWSET_EXPR_CALL */
  REX_ANY			/* a number of a test */
} REX_OPERAND;

typedef struct rex_op_shape
{
  uint8_t dst;			/* REX_OPERAND */
  uint8_t a;
  uint8_t b;
  uint8_t aux;
} REX_OP_SHAPE;

/* by ROWSET_EXPR_OP */
static const REX_OP_SHAPE rex_Shapes[] = {
  {REX_NO, REX_NO, REX_NO, REX_NO},	/* REX_INVALID */
  {REX_BITS, REX_BITS, REX_NO, REX_NO},	/* REX_FILTER_PART */
  {REX_NO, REX_BITS, REX_BITS_OR_NONE, REX_NO},	/* REX_FILTER_LAST */
  {REX_MASK, REX_BITS, REX_NO, REX_NO},	/* REX_ROWS_NOT_FALSE */
  {REX_MASK, REX_BITS, REX_NO, REX_NO},	/* REX_ROWS_NOT_TRUE */
  {REX_MASK, REX_BITS, REX_NO, REX_NO},	/* REX_ROWS_TRUE */
  {REX_MASK, REX_BITS, REX_NO, REX_NO},	/* REX_ROWS_ALL */
  {REX_MASK, REX_BITS, REX_NO, REX_NO},	/* REX_ROWS_AGAIN */
  {REX_MASK, REX_VALUE, REX_NO, REX_NO},	/* REX_ROWS_NULL */
  {REX_MASK, REX_VALUE, REX_VALUE_OR_NONE, REX_NO},	/* REX_ROWS_ELEMENTS */
  {REX_MASK, REX_VALUE, REX_VALUE_OR_NONE, REX_NO},	/* REX_ROWS_NOT_NULL */
  {REX_BITS, REX_BITS, REX_NO, REX_NO},	/* REX_AND */
  {REX_BITS, REX_BITS, REX_NO, REX_NO},	/* REX_OR */
  {REX_BITS, REX_BITS, REX_NO, REX_NO},	/* REX_NOT */
  {REX_BITS, REX_BITS, REX_NO, REX_NO},	/* REX_XOR */
  {REX_BITS, REX_BITS, REX_NO, REX_CODE},	/* REX_IS */
  {REX_BITS, REX_VALUE, REX_NO, REX_NO},	/* REX_IS_NULL */
  {REX_BITS, REX_VALUE, REX_NO, REX_NO},	/* REX_IS_NULL_OBJECT */
  {REX_BITS, REX_VALUE, REX_NO, REX_NO},	/* REX_EXISTS */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_CODE},	/* REX_SUBSET */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_COMPARISON},	/* REX_SOME */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_COMPARISON},	/* REX_LIKE */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_REGEX},	/* REX_RLIKE */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_NO},	/* REX_EQ */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_NO},	/* REX_NE */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_NO},	/* REX_LT */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_NO},	/* REX_LE */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_NO},	/* REX_NULLSAFE_EQ */
  {REX_BITS, REX_VALUE, REX_VALUE, REX_COMPARISON},	/* REX_COMPARE */
  {REX_NO, REX_NO, REX_NO, REX_CODE},	/* REX_NAME_ERROR */
  {REX_NO, REX_VALUE, REX_NO, REX_NO},	/* REX_LOAD */
  {REX_VALUE, REX_NO, REX_NO, REX_NO},	/* REX_SET_NULL */
  {REX_VALUE, REX_VALUE, REX_NO, REX_NO},	/* REX_COPY */
  {REX_VALUE, REX_VALUE, REX_NO, REX_NO},	/* REX_WIDEN */
  {REX_VALUE, REX_VALUE, REX_VALUE, REX_NO},	/* REX_ADD */
  {REX_VALUE, REX_VALUE, REX_VALUE, REX_NO},	/* REX_SUB */
  {REX_VALUE, REX_VALUE, REX_VALUE, REX_NO},	/* REX_MUL */
  {REX_VALUE, REX_VALUE, REX_VALUE, REX_NO},	/* REX_DIV */
  {REX_VALUE, REX_BITS, REX_NO, REX_NO},	/* REX_BOOLEAN */
  {REX_VALUE, REX_VALUE, REX_NO, REX_CALLED},	/* REX_CAST */
  {REX_VALUE, REX_OPERANDS, REX_OPERANDS, REX_NO},	/* REX_COLLECTION */
  {REX_VALUE, REX_OPERANDS, REX_OPERANDS, REX_CALLED},	/* REX_CALL */
  {REX_VALUE, REX_VALUE, REX_VALUE, REX_VALUE},	/* REX_NEXT_VALUE */
  {REX_VALUE, REX_VALUE, REX_VALUE, REX_NO},	/* REX_CURRENT_VALUE */
  {REX_VALUE, REX_VALUE, REX_VALUE, REX_NO},	/* REX_SET_VARIABLE */
  {REX_VALUE, REX_VALUE, REX_NO, REX_NO},	/* REX_GET_VARIABLE */
  {REX_VALUE, REX_NO, REX_NO, REX_NO},	/* REX_ROW_COUNT */
  {REX_VALUE, REX_NO, REX_NO, REX_NO},	/* REX_LAST_INSERT_ID */
  {REX_VALUE, REX_NO, REX_NO, REX_NO},	/* REX_RAND_ONCE */
  {REX_VALUE, REX_VALUE_OR_NONE, REX_NO, REX_NO},	/* REX_RAND */
  {REX_VALUE, REX_VALUE, REX_NO, REX_GENERATOR},	/* REX_RAND_SEQUENCE */
  {REX_VALUE, REX_NO, REX_NO, REX_NO},	/* REX_SYS_GUID */
  {REX_VALUE, REX_VALUE, REX_NO, REX_NO},	/* REX_MAKE_FILE */
#if defined (CUBRID_UNIT_TEST_ENABLED)
  {REX_VALUE, REX_VALUE, REX_NO, REX_ANY},	/* REX_TEST */
#endif
};

static_assert (sizeof (rex_Shapes) / sizeof (rex_Shapes[0]) == REX_OP_MAX, "each op has a shape");

/* what the walk over the steps of a program knows: which values, bits and masks are computed at the step it is at. A block
 * forgets at its end what was computed in it */
typedef struct rex_check
{
  const XASL_PLAN_BLOB *plan;
  const ROWSET_EXPR_PROG *prog;
  const ROWSET_EXPR_STEP *steps;
  const ROWSET_EXPR_VALUE *values;
  const ROWSET_DESC *node_desc;
  uint8_t value_known[ROWSET_EXPR_MAX_VALUES];
  uint8_t bits_known[ROWSET_EXPR_MAX_BITS];
  uint16_t log[ROWSET_EXPR_MAX_STEPS];	/* what became known, in order: a value, or bits from REX_LOG_BITS on */
  uint16_t block_step[ROWSET_EXPR_MAX_STEPS];	/* the mask step of each open block */
  uint16_t block_log[ROWSET_EXPR_MAX_STEPS];	/* the length of the log at its start */
  uint16_t xor_open[ROWSET_EXPR_MAX_STEPS];	/* the REX_ROWS_ALL of each XOR whose REX_XOR has not come */
  uint8_t compare_named[ROWSET_EXPR_MAX_VALUES];	/* a step has the comparison */
  uint8_t call_named[ROWSET_EXPR_MAX_VALUES];	/* ... the call */
  uint32_t log_cnt;
  uint32_t block_cnt;
  uint32_t xor_cnt;
  uint32_t name_block;		/* an error has another name now: the blocks around the REX_NAME_ERROR, and 1; else 0 */
  uint32_t flags;		/* what the steps do beside computing */
} REX_CHECK;

#define REX_LOG_BITS 0x8000U

static bool rex_is_const (const ROWSET_EXPR_VALUE * value, const REX_CHECK * c);
static bool rex_is_literal (const REX_CHECK * c, const ROWSET_EXPR_VALUE * value, int type_id);
static bool rex_is_name (const REX_CHECK * c, const ROWSET_EXPR_VALUE * value);
static bool rex_is_fixed_for (const ROWSET_EXPR_VALUE * value, uint32_t kind);
static const ROWSET_DESC *rex_node_desc (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node);
static bool rex_col_is_deferred (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node, uint32_t col);
static int rex_check_rowset (const XASL_PLAN_BLOB * plan, uint32_t desc_off, uint32_t cap);
static int rex_check_value (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, const ROW_SOURCE * node,
			    const ROWSET_EXPR_VALUE * value, uint32_t * left);
static int rex_check_literal (const XASL_PLAN_BLOB * plan, uint32_t type_id, uint32_t ref, uint32_t nesting,
			      uint32_t * left);
static int rex_check_compare (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_COMPARE * compare);
static int rex_check_call (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, const ROWSET_EXPR_CALL * call);
static int rex_check_step (REX_CHECK * c, uint32_t i);
static bool rex_source_ok (const ROWSET_EXPR_VALUE * value, const ROWSET_EXPR_COMPARE * compare, int side);
static int rex_check_types (const REX_CHECK * c, const ROWSET_EXPR_STEP * step);
static void rex_know (REX_CHECK * c, uint8_t * known, uint32_t index, uint32_t log_entry);
static void rex_end_blocks (REX_CHECK * c, uint32_t i);
static int rex_check_prog (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, const ROW_SOURCE * node);

/* a type whose comparison has kernels: its cell is of a fixed size and has an order of its own */
bool
rowset_expr_type_has_kernels (int type_id)
{
  switch (type_id)
    {
    case DB_TYPE_SHORT:
    case DB_TYPE_INTEGER:
    case DB_TYPE_BIGINT:
    case DB_TYPE_FLOAT:
    case DB_TYPE_DOUBLE:
    case DB_TYPE_DATE:
    case DB_TYPE_TIME:
    case DB_TYPE_TIMESTAMP:
    case DB_TYPE_TIMESTAMPLTZ:
    case DB_TYPE_TIMESTAMPTZ:
    case DB_TYPE_DATETIME:
    case DB_TYPE_DATETIMELTZ:
    case DB_TYPE_DATETIMETZ:
    case ROWSET_TYPE_NUMBERS:
      return true;
    default:
      return false;
    }
}

bool
rowset_expr_type_is_number (int type_id)
{
  return type_id == DB_TYPE_SHORT || type_id == DB_TYPE_INTEGER || type_id == DB_TYPE_BIGINT || type_id == DB_TYPE_FLOAT
    || type_id == DB_TYPE_DOUBLE || type_id == ROWSET_TYPE_NUMBERS;
}

/* a number of from is one of to by a conversion of C that cannot fail, the one the row path makes */
bool
rowset_expr_widens (int from, int to)
{
  switch (from)
    {
    case DB_TYPE_SHORT:
      return to == DB_TYPE_INTEGER || to == DB_TYPE_BIGINT || to == DB_TYPE_FLOAT || to == DB_TYPE_DOUBLE
	|| to == ROWSET_TYPE_NUMBERS;
    case DB_TYPE_INTEGER:
      return to == DB_TYPE_BIGINT || to == DB_TYPE_FLOAT || to == DB_TYPE_DOUBLE || to == ROWSET_TYPE_NUMBERS;
    case DB_TYPE_BIGINT:
      return to == DB_TYPE_FLOAT || to == DB_TYPE_DOUBLE || to == ROWSET_TYPE_NUMBERS;
    case DB_TYPE_FLOAT:
      return to == DB_TYPE_DOUBLE;
    case DB_TYPE_NUMERIC:
      return to == ROWSET_TYPE_NUMBERS;
    case ROWSET_TYPE_NUMBERS:
      return to == DB_TYPE_NUMERIC;	/* its stored form */
    default:
      return false;
    }
}

/* a type whose values a plan can carry as literals; a collection if its elements are of such types */
bool
rowset_expr_literal_type (int type_id)
{
  uint16_t elem_size;

  return TP_IS_SET_TYPE (type_id) || rowset_col_fmt_of_type (type_id, &elem_size) != RCOL_FMT_DBVAL;
}

/* a value of the type can be computed once: what it points at can be copied into an arena */
bool
rowset_expr_type_is_fixed_once (int type_id)
{
  uint16_t elem_size;

  return rowset_col_fmt_of_type (type_id, &elem_size) != RCOL_FMT_DBVAL;
}

/* the same operands give the same value in an execution, so it can be computed once, and for two places together */
bool
rowset_expr_call_is_pure (const ROWSET_EXPR_CALL * call)
{
  return call->kind != REX_CALL_OPERATOR || fetch_opcode_caches ((OPERATOR_TYPE) call->code);
}

/*
 * rowset_expr_step_flags () - what a step does beside computing its value
 *   return: ROWSET_EXPR_*
 *   dst_kind(in): of the value it makes: one that is computed once reads the session at one moment
 *   call(in): that of a REX_CALL
 *
 * - A serial, a variable, a file and the generator of a seed keep what a row did for the next one, or for a later statement.
 *   So how often they run, and in which order, is seen: ROW_ORDER.
 * - A number of the thread's generator, one of a seed in the row, and a GUID are as good as any other: no order.
 * - A serial's row lies on a page of the heap, and so does an object; the statistics of a class are read from the catalog,
 *   behind a lock: NO_PAGE.
 * - SLEEP waits for each row, UUID (7) gives values that rise from left to right, EXEC_STATS clears what it read: ROW_ORDER.
 */
uint32_t
rowset_expr_step_flags (const ROWSET_EXPR_STEP * step, uint32_t dst_kind, const ROWSET_EXPR_CALL * call)
{
  switch (step->op)
    {
    case REX_IS_NULL_OBJECT:
      return ROWSET_EXPR_NO_PAGE;
    case REX_NEXT_VALUE:
    case REX_CURRENT_VALUE:
      return ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_NO_PAGE;
    case REX_SET_VARIABLE:
      return ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION;
    case REX_GET_VARIABLE:
    case REX_ROW_COUNT:
    case REX_LAST_INSERT_ID:
      return dst_kind == REX_ONCE ? ROWSET_EXPR_SESSION : ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION;
    case REX_RAND_SEQUENCE:
    case REX_MAKE_FILE:
      return ROWSET_EXPR_ROW_ORDER;
    case REX_CALL:
      if (call->kind == REX_CALL_FUNCTION)
	{
	  return call->code == F_CLASS_OF ? ROWSET_EXPR_NO_PAGE : 0;
	}
      switch (call->code)
	{
	case T_CURRENT_VALUE_BY_OID:
	  return ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_NO_PAGE;
	case T_EXEC_STATS:
	case T_TRACE_STATS:
	  return ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION;
	case T_SLEEP:
	  return ROWSET_EXPR_ROW_ORDER;
	case T_UUID:
	  return call->misc == REX_UUID_RANDOM ? 0 : ROWSET_EXPR_ROW_ORDER;
	default:
	  return regu_opcode_may_wait ((OPERATOR_TYPE) call->code) ? ROWSET_EXPR_NO_PAGE : 0;
	}
#if defined (CUBRID_UNIT_TEST_ENABLED)
    case REX_TEST:
      return step->flags;
#endif
    default:
      return 0;
    }
}

static const ROWSET_DESC *
rex_node_desc (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node)
{
  return rowset_expr_desc (plan, node->out_desc_off);
}

/* whether the owner of the column decodes it late; every way to the owner only goes down */
static bool
rex_col_is_deferred (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node, uint32_t col)
{
  const ROWSET_DESC *desc = rex_node_desc (plan, node);

  while (rowset_desc_cols (desc)[col].flags & RCOL_FLAG_SHARED)
    {
      const ROWSET_COL_DESC *shared = &rowset_desc_cols (desc)[col];

      node = xasl_plan_child (plan, node, shared->child);
      col = shared->child_col;
      desc = rex_node_desc (plan, node);
    }
  return col >= desc->du_start && col < desc->du_end;
}

/* a rowset of the program's own: constants for cap 1, else temporary columns */
static int
rex_check_rowset (const XASL_PLAN_BLOB * plan, uint32_t desc_off, uint32_t cap)
{
  const ROWSET_DESC *desc;
  uint32_t i;
  int error;

  if (desc_off == XASL_PLAN_NULL_OFF)
    {
      return NO_ERROR;
    }
  error = xasl_plan_check_rowset_shape (plan, desc_off);
  if (error != NO_ERROR)
    {
      return error;
    }
  desc = rowset_expr_desc (plan, desc_off);
  if (desc->cap != cap || desc->du_start != desc->du_end || desc->arena_bytes != 0 || desc->seg_byte_idx != 0
      || desc->byte_offset != 0)
    {
      return xasl_plan_corrupt ("a rowset of a program has another shape");
    }
  for (i = 0; i < desc->col_cnt; i++)
    {
      if (rowset_desc_cols (desc)[i].flags & RCOL_FLAG_SHARED)
	{
	  return xasl_plan_corrupt ("a rowset of a program shares a column");
	}
    }
  return NO_ERROR;
}

/* the header of a NUMERIC says how many bytes it has, and that they can hold its digits */
static bool
rex_is_sound_numeric (const unsigned char *bytes, uint32_t size)
{
  const int digits = size > NUMERIC_HEADER_SIZE ? bytes[1] & 0x7f : 0;

  return digits >= 1 && digits <= DB_MAX_NUMERIC_PRECISION && (bytes[0] & 0x7fU) == size
    && (uint32_t) numeric_repr_disk_size_by_precision (digits) == size;
}

/*
 * rex_check_literal () - a literal and the elements of a collection
 *   nesting(in): the collections it is in
 *   left(in/out): the elements that can still come: a plan has no more than its bytes can hold, also when two collections
 *		   name the same ones, so the link knows how much it makes
 */
static int
rex_check_literal (const XASL_PLAN_BLOB * plan, uint32_t type_id, uint32_t ref, uint32_t nesting, uint32_t * left)
{
  const ROWSET_EXPR_LITERAL *literal;
  const ROWSET_EXPR_ELEMENT *elements;
  uint16_t elem_size;
  uint32_t count, i;
  bool ok;
  int error;

  if (!xasl_plan_array_in_range (plan, ref, 1, sizeof (ROWSET_EXPR_LITERAL)))
    {
      return xasl_plan_corrupt ("a literal out of range");
    }
  literal = rowset_expr_literal (plan, ref);
  if (literal->is_null > 1 || literal->reserved != 0 || (literal->slice_flags & ~RCOL_SLICE_MAX) != 0
      || (nesting > 0 && literal->slice_flags != 0) || literal->size > plan->total_bytes
      || !xasl_plan_array_in_range (plan, ref, 1, sizeof (ROWSET_EXPR_LITERAL) + literal->size))
    {
      return xasl_plan_corrupt ("a literal out of range");
    }
  if (literal->is_null)
    {
      return NO_ERROR;
    }
  if (!rowset_expr_literal_type (type_id))
    {
      return xasl_plan_corrupt ("a literal of a type that has none");
    }
  if (TP_IS_SET_TYPE (type_id))
    {
      count = literal->size / sizeof (ROWSET_EXPR_ELEMENT);
      if (literal->size % sizeof (ROWSET_EXPR_ELEMENT) != 0 || nesting >= ROWSET_EXPR_MAX_NESTING || count > *left)
	{
	  return xasl_plan_corrupt ("a collection has another size");
	}
      *left -= count;
      elements = (const ROWSET_EXPR_ELEMENT *) (literal + 1);
      for (i = 0; i < count; i++)
	{
	  if (elements[i].type_id > DB_TYPE_LAST || elements[i].domain >= plan->domain_cnt)
	    {
	      return xasl_plan_corrupt ("an element of a collection is unknown");
	    }
	  error = rex_check_literal (plan, elements[i].type_id, elements[i].ref, nesting + 1, left);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}
      return NO_ERROR;
    }
  switch (type_id)
    {
    case DB_TYPE_NUMERIC:
      ok = rex_is_sound_numeric ((const unsigned char *) (literal + 1), literal->size);
      break;
    case DB_TYPE_BIT:
    case DB_TYPE_VARBIT:
      ok = literal->size >= sizeof (uint32_t)
	&& (literal->size - sizeof (uint32_t)) * 8ULL >= *(const uint32_t *) (literal + 1);
      break;
    case DB_TYPE_ENUMERATION:
      ok = literal->size >= sizeof (uint32_t) && *(const uint32_t *) (literal + 1) <= DB_ENUM_ELEMENTS_MAX;
      break;
    default:
      ok = rowset_col_fmt_of_type (type_id, &elem_size) != RCOL_FMT_FIXED || literal->size == elem_size;
      break;
    }
  if (!ok)
    {
      return xasl_plan_corrupt ("a literal of another size");
    }
  return NO_ERROR;
}

static int
rex_check_value (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, const ROW_SOURCE * node,
		 const ROWSET_EXPR_VALUE * value, uint32_t * left)
{
  const ROW_SOURCE *other, *end;
  const ROWSET_DESC *desc, *other_desc;

  if (value->kind >= REX_VALUE_KIND_MAX
      || (value->type_id > DB_TYPE_LAST
	  && !(value->type_id == ROWSET_TYPE_NUMBERS
	       && (value->kind == REX_ONCE || value->kind == REX_PASS || value->kind == REX_TEMP)))
      || value->deferred > 1 || value->reserved != 0 || value->domain >= plan->domain_cnt)
    {
      return xasl_plan_corrupt ("a value of a program is unknown");
    }
  switch (value->kind)
    {
    case REX_COLUMN:
      desc = rex_node_desc (plan, node);
      break;
    case REX_LITERAL:
      desc = rowset_expr_desc (plan, prog->literals_off);
      break;
    case REX_BIND:
    case REX_ONCE:
      desc = rowset_expr_desc (plan, prog->fixed_off);
      break;
    case REX_OUTER:
    case REX_PASS:
      desc = rowset_expr_desc (plan, prog->pass_off);
      break;
    default:
      desc = rowset_expr_desc (plan, prog->temps_off);
      break;
    }
  if (desc == NULL || value->col >= desc->col_cnt || rowset_desc_cols (desc)[value->col].type_id != value->type_id
      || (desc->cap == 1 && value->kind != REX_COLUMN && value->kind != REX_TEMP
	  && rowset_desc_cols (desc)[value->col].flags != RCOL_FLAG_CONST))
    {
      return xasl_plan_corrupt ("a value of a program has no column of its type");
    }
  if (value->deferred != (value->kind == REX_COLUMN && rex_col_is_deferred (plan, node, value->col)))
    {
      return xasl_plan_corrupt ("a program does not know that a column is deferred");
    }
  if ((value->kind == REX_ONCE || value->kind == REX_PASS) && !TP_IS_SET_TYPE (value->type_id)
      && !rowset_expr_type_is_fixed_once (value->type_id))
    {
      return xasl_plan_corrupt ("a value that owns memory is computed once");
    }

  if (value->kind == REX_LITERAL)
    {
      return value->outer_col == 0 ? rex_check_literal (plan, value->type_id, value->ref, 0, left)
	: xasl_plan_corrupt ("a field of a value is not 0");
    }
  if (value->kind == REX_BIND)
    {
      const XASL_PLAN_META *meta = xasl_plan_meta (plan);

      if (value->outer_col != 0 || (meta != NULL && (int64_t) value->ref >= meta->dbval_cnt))
	{
	  return xasl_plan_corrupt ("a bind value out of range");
	}
      return NO_ERROR;
    }
  if (value->kind != REX_OUTER)
    {
      return (value->outer_col == 0 && value->ref == 0) ? NO_ERROR : xasl_plan_corrupt ("a field of a value is not 0");
    }

  /* the other node: not this one and none below it, whose rows are not there when this one is opened */
  for (other = xasl_plan_node (plan, plan->root_off); other != NULL && other->node_id != value->ref;
       other = xasl_plan_next_node (plan, other))
    {
      if (other == node)
	{
	  /* go on behind the subtree of the node */
	  for (end = node; end->next_sibling_off == XASL_PLAN_NULL_OFF && end->parent_off != XASL_PLAN_NULL_OFF;)
	    {
	      end = xasl_plan_node (plan, end->parent_off);
	    }
	  if (end->next_sibling_off == XASL_PLAN_NULL_OFF
	      || value->ref < xasl_plan_node (plan, end->next_sibling_off)->node_id)
	    {
	      return xasl_plan_corrupt ("an outer value is of the program's node or below it");
	    }
	}
    }
  other_desc = (other == NULL || other == node) ? NULL : rex_node_desc (plan, other);
  if (other_desc == NULL || value->outer_col >= other_desc->col_cnt
      || rowset_desc_cols (other_desc)[value->outer_col].type_id != value->type_id)
    {
      return xasl_plan_corrupt ("an outer value has no column of its type");
    }
  return NO_ERROR;
}

/* the string above all others has no bytes: only REX_COMPARE knows it */
static bool
rex_has_bytes (const REX_CHECK * c, uint32_t value)
{
  const ROWSET_EXPR_VALUE *const v = &c->values[value];

  return v->kind != REX_LITERAL || rowset_expr_literal (c->plan, v->ref)->slice_flags == 0;
}

/* the kind of step a comparison is for */
static ROWSET_EXPR_OP
rex_compare_op (const ROWSET_EXPR_COMPARE * compare)
{
  if ((compare->rel_op >= R_EQ && compare->rel_op <= R_LE) || compare->rel_op == R_EQ_TORDER
      || compare->rel_op == R_NULLSAFE_EQ)
    {
      return REX_COMPARE;
    }
  return compare->rel_op == R_LIKE ? REX_LIKE
    : compare->rel_op >= R_EQ_SOME && compare->rel_op <= R_LE_SOME ? REX_SOME : REX_INVALID;
}

static int
rex_check_compare (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_COMPARE * compare)
{
  if (rex_compare_op (compare) == REX_INVALID || compare->reserved != 0
      || (compare->rel_op != R_LIKE && compare->escape != 0)
      || compare->method > DOMAIN_COMPARE_KEYS || compare->coercion > 1 || compare->first > 1
      || compare->source[0] > DB_TYPE_LAST || compare->source[1] > DB_TYPE_LAST
      || compare->converted_first > DB_TYPE_LAST || compare->converts > 3 || compare->codeset_side < -1
      || compare->codeset_side > 1 || compare->collation < 0 || compare->collation >= LANG_MAX_COLLATIONS
      || (compare->converts == 0 ? compare->target != 0 : compare->target >= plan->domain_cnt))
    {
      return xasl_plan_corrupt ("a comparison of a program is unknown");
    }
  return NO_ERROR;
}

static int
rex_check_call (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, const ROWSET_EXPR_CALL * call)
{
  bool ok = false;

  switch (call->kind)
    {
    case REX_CALL_OPERATOR:
      ok = arith_op_program ((OPERATOR_TYPE) call->code) == ARITH_PROGRAM_BODY
	|| ((call->code == T_CAST || call->code == T_CAST_NOFAIL) && (call->flags & REGU_VARIABLE_APPLY_COLLATION));
      /* what the compiler gives an operator that rejects the types of its operands (pt_decide_node_domain ()) */
      ok = ok && (call->fails == NO_ERROR || call->fails == ER_QPROC_INVALID_DATATYPE
		  || call->fails == ER_QSTR_INVALID_DATA_TYPE || call->fails == ER_QSTR_INCOMPATIBLE_CODE_SETS
		  || call->fails == ER_QSTR_INCOMPATIBLE_COLLATIONS);
      break;
    case REX_CALL_FUNCTION:
      ok = arith_function_program ((FUNC_CODE) call->code) == ARITH_PROGRAM_BODY
	&& (call->code < F_REGEXP_COUNT || call->code > F_REGEXP_SUBSTR || (uint32_t) call->misc < prog->regex_cnt);
      break;
    case REX_CALL_CAST:
      ok = call->code < REX_CAST_MAX;
      break;
    case REX_CALL_CONVERT:
      ok = call->code <= UINT8_MAX;
      break;
    default:
      break;
    }
  return ok && (call->fails == NO_ERROR || call->kind == REX_CALL_OPERATOR)
    && call->domain < plan->domain_cnt ? NO_ERROR : xasl_plan_corrupt ("a call of a program is unknown");
}

/* the value is the same for every row of a batch */
static bool
rex_is_const (const ROWSET_EXPR_VALUE * value, const REX_CHECK * c)
{
  const ROWSET_DESC *desc;

  if (value->kind == REX_COLUMN)
    {
      desc = c->node_desc;
    }
  else if (value->kind == REX_TEMP)
    {
      desc = rowset_expr_desc (c->plan, c->prog->temps_off);
    }
  else
    {
      return true;
    }
  return rowset_desc_cols (desc)[value->col].flags == RCOL_FLAG_CONST;
}

/* the value can be read by what is computed once (kind REX_ONCE) or for an open (REX_PASS) */
static bool
rex_is_fixed_for (const ROWSET_EXPR_VALUE * value, uint32_t kind)
{
  return value->kind == REX_LITERAL || value->kind == REX_BIND || value->kind == REX_ONCE
    || (kind == REX_PASS && (value->kind == REX_OUTER || value->kind == REX_PASS));
}

/* a constant of the plan that is not NULL */
static bool
rex_is_literal (const REX_CHECK * c, const ROWSET_EXPR_VALUE * value, int type_id)
{
  return value->kind == REX_LITERAL && value->type_id == type_id
    && !((const ROWSET_EXPR_LITERAL *) ((const char *) c->plan + value->ref))->is_null;
}

/* the name of a session variable, which the session reads up to its NUL */
static bool
rex_is_name (const REX_CHECK * c, const ROWSET_EXPR_VALUE * value)
{
  const ROWSET_EXPR_LITERAL *literal = (const ROWSET_EXPR_LITERAL *) ((const char *) c->plan + value->ref);

  return value->kind == REX_LITERAL && rex_is_literal (c, value, DB_TYPE_CHAR) && literal->slice_flags == 0
    && xasl_plan_array_in_range (c->plan, value->ref, 1, sizeof (ROWSET_EXPR_LITERAL) + literal->size + 1)
    && ((const char *) (literal + 1))[literal->size] == '\0';
}

/* the constructors of a file outside of the database */
bool
rowset_expr_makes_file (int from, int to)
{
  switch (from)
    {
    case DB_TYPE_BIT:
    case DB_TYPE_VARBIT:
    case DB_TYPE_BLOB:
      return to == DB_TYPE_BFILE;
    case DB_TYPE_CHAR:
    case DB_TYPE_VARCHAR:
      return to == DB_TYPE_BFILE || to == DB_TYPE_CFILE;
    case DB_TYPE_CLOB:
      return to == DB_TYPE_CFILE;
    default:
      return false;
    }
}

/* side i of a decided comparison takes values of this type; a string of one type can come for one of another */
static bool
rex_source_ok (const ROWSET_EXPR_VALUE * value, const ROWSET_EXPR_COMPARE * compare, int side)
{
  const int source = compare->source[side];

  return compare->method == DOMAIN_COMPARE_VALUES || value->type_id == source
    || (TP_IS_CHAR_TYPE (value->type_id) && TP_IS_CHAR_TYPE (source));
}

/* the steps that read or make an RCOL_FMT_NUMBERS column; those that look at its NULLs alone are among them */
static bool
rex_takes_numbers (uint32_t op)
{
  return op == REX_WIDEN || (op >= REX_ADD && op <= REX_DIV) || op == REX_EQ || op == REX_NE || op == REX_LT
    || op == REX_LE || op == REX_NULLSAFE_EQ || op == REX_ROWS_NOT_NULL;
}

/* the types and the kinds of the values of a step whose operands are in range */
static int
rex_check_types (const REX_CHECK * c, const ROWSET_EXPR_STEP * step)
{
  const REX_OP_SHAPE shape = rex_Shapes[step->op];
  const ROWSET_EXPR_VALUE *dst = shape.dst == REX_VALUE ? &c->values[step->dst] : NULL;
  const ROWSET_EXPR_VALUE *a = shape.a == REX_VALUE ? &c->values[step->a] : NULL;
  const ROWSET_EXPR_VALUE *b = shape.b == REX_VALUE ? &c->values[step->b] : NULL;
  const ROWSET_EXPR_COMPARE *compare =
    shape.aux == REX_COMPARISON ? &rowset_expr_compares (c->plan, c->prog)[step->aux] : NULL;
  const uint16_t *operands = rowset_expr_operands (c->plan, c->prog);
  const ROWSET_EXPR_CALL *call = shape.aux == REX_CALLED ? &rowset_expr_calls (c->plan, c->prog)[step->aux] : NULL;
  uint16_t elem_size;
  uint32_t i;
  bool ok = true;

  if (!rex_takes_numbers (step->op)
      && ((dst != NULL && dst->type_id == ROWSET_TYPE_NUMBERS) || (a != NULL && a->type_id == ROWSET_TYPE_NUMBERS)
	  || (b != NULL && b->type_id == ROWSET_TYPE_NUMBERS)
	  || (shape.aux == REX_VALUE && c->values[step->aux].type_id == ROWSET_TYPE_NUMBERS)))
    {
      return xasl_plan_corrupt ("a step of a program reads numbers as values");
    }
  for (i = 0; shape.a == REX_OPERANDS && i < step->b; i++)
    {
      if (operands[step->a + i] != ROWSET_EXPR_NONE && c->values[operands[step->a + i]].type_id == ROWSET_TYPE_NUMBERS)
	{
	  return xasl_plan_corrupt ("a call of a program reads numbers as values");
	}
    }
  if (compare != NULL && rex_compare_op (compare) != step->op)
    {
      return xasl_plan_corrupt ("a comparison is not one for its step");
    }

  switch (step->op)
    {
    case REX_EQ:
    case REX_NE:
    case REX_LT:
    case REX_LE:
    case REX_NULLSAFE_EQ:
      ok = rowset_expr_type_has_kernels (step->type_id) && a->type_id == step->type_id && b->type_id == step->type_id;
      break;
    case REX_ADD:
    case REX_SUB:
    case REX_MUL:
    case REX_DIV:
      ok = rowset_expr_type_is_number (step->type_id) && a->type_id == step->type_id && b->type_id == step->type_id
	&& dst->type_id == step->type_id;
      break;
    case REX_WIDEN:
      /* numbers are made and stored for row 0 alone, or for each row, as their source has them */
      ok = a->type_id == step->type_id && rowset_expr_widens (step->type_id, dst->type_id)
	&& ((a->type_id != ROWSET_TYPE_NUMBERS && dst->type_id != ROWSET_TYPE_NUMBERS)
	    || rex_is_const (a, c) == rex_is_const (dst, c));
      break;
    case REX_COPY:
      ok = step->type_id == 0 && a->type_id == dst->type_id;
      break;
    case REX_BOOLEAN:
      ok = step->type_id == 0 && dst->type_id == DB_TYPE_INTEGER;
      break;
    case REX_LOAD:
      ok = step->type_id == 0 && a->deferred;
      break;
    case REX_COMPARE:
      ok = step->type_id == 0 && rex_source_ok (a, compare, 0) && rex_source_ok (b, compare, 1);
      break;
    case REX_LIKE:
      ok = step->type_id == 0 && (compare->escape == ROWSET_EXPR_NONE
				  || (compare->escape < c->prog->value_cnt
				      && TP_IS_CHAR_TYPE (c->values[compare->escape].type_id)
				      && rex_has_bytes (c, compare->escape)
				      && (c->values[compare->escape].kind == REX_LITERAL
					  || c->values[compare->escape].kind == REX_BIND)));
      break;
    case REX_IS:
      ok = step->type_id == 0 && step->aux <= V_UNKNOWN;
      break;
    case REX_ROWS_ELEMENTS:
      ok = step->type_id == 0 && TP_IS_SET_TYPE (a->type_id);
      break;
    case REX_IS_NULL_OBJECT:
      ok = step->type_id == 0 && a->type_id == DB_TYPE_OID;
      break;
    case REX_EXISTS:
      ok = step->type_id == 0 && TP_IS_SET_TYPE (a->type_id);
      break;
    case REX_SUBSET:
      ok = step->type_id == 0 && step->aux >= R_SUBSET && step->aux <= R_SUPERSETEQ;
      break;
    case REX_SOME:
      ok = step->type_id == 0 && TP_IS_SET_TYPE (b->type_id);
      break;
    case REX_COLLECTION:
      ok = step->type_id == 0 && TP_IS_SET_TYPE (dst->type_id);
      break;
    case REX_CAST:
      ok = step->type_id == 0 && call->kind >= REX_CALL_CAST;
      break;
    case REX_CALL:
      ok = step->type_id == 0 && call->kind < REX_CALL_CAST
	&& (call->kind == REX_CALL_FUNCTION || (step->b <= 4 && call->code != T_WIDTH_BUCKET) || step->b == 4)
	&& (call->lazy & ~(uint32_t) ((1ULL << MIN (step->b, 8)) - 2)) == 0;
      break;
    case REX_NAME_ERROR:
      ok = step->type_id == 0 && (step->aux == 0) == (c->name_block != 0);
      break;
    case REX_NEXT_VALUE:
      ok = step->type_id == 0 && dst->type_id == DB_TYPE_NUMERIC && rex_is_literal (c, a, DB_TYPE_OID)
	&& rex_is_literal (c, b, DB_TYPE_INTEGER) && c->values[step->aux].type_id == DB_TYPE_INTEGER;
      break;
    case REX_CURRENT_VALUE:
      ok = step->type_id == 0 && dst->type_id == DB_TYPE_NUMERIC && rex_is_literal (c, a, DB_TYPE_OID)
	&& rex_is_literal (c, b, DB_TYPE_INTEGER);
      break;
    case REX_SET_VARIABLE:
      ok = step->type_id == 0 && rex_is_name (c, a) && b->type_id == dst->type_id;
      break;
    case REX_GET_VARIABLE:
      ok = step->type_id == 0 && rex_is_name (c, a);
      break;
    case REX_ROW_COUNT:
      ok = step->type_id == 0 && dst->type_id == DB_TYPE_INTEGER;
      break;
    case REX_LAST_INSERT_ID:
      ok = step->type_id == 0 && dst->type_id == DB_TYPE_NUMERIC;
      break;
    case REX_RAND_ONCE:
      ok = step->type_id == 0 && (dst->type_id == DB_TYPE_INTEGER || dst->type_id == DB_TYPE_DOUBLE)
	&& dst->kind == REX_ONCE;
      break;
    case REX_RAND:
    case REX_RAND_SEQUENCE:
      ok = step->type_id == 0 && (dst->type_id == DB_TYPE_INTEGER || dst->type_id == DB_TYPE_DOUBLE)
	&& (step->a == ROWSET_EXPR_NONE || c->values[step->a].type_id == DB_TYPE_INTEGER);
      break;
    case REX_SYS_GUID:
      ok = step->type_id == 0 && dst->type_id == DB_TYPE_VARCHAR;
      break;
    case REX_MAKE_FILE:
      ok = step->type_id == 0 && rowset_expr_makes_file (a->type_id, dst->type_id);
      break;
    default:
      ok = step->type_id == 0;
      break;
    }
  if (!ok)
    {
      return xasl_plan_corrupt ("a step of a program has values of other types");
    }

  if (dst != NULL)
    {
      const bool computes = step->op == REX_WIDEN || step->op == REX_CAST || (step->op >= REX_ADD
									      && step->op <= REX_DIV)
	|| (step->op == REX_COPY && rowset_col_fmt_of_type (dst->type_id, &elem_size) != RCOL_FMT_DBVAL);
      const bool names_operands = step->op == REX_COLLECTION || (step->op == REX_CALL
								 && rowset_expr_call_is_pure (call));
      const bool of_statement = step->op >= REX_GET_VARIABLE && step->op <= REX_RAND_ONCE;	/* it can be read once */

      switch (dst->kind)
	{
	case REX_ONCE:
	case REX_PASS:
	  if (names_operands)
	    {
	      ok = step->op == REX_COLLECTION || !TP_IS_SET_TYPE (dst->type_id);
	      for (i = 0; i < step->b && ok; i++)
		{
		  ok = operands[step->a + i] == ROWSET_EXPR_NONE
		    || rex_is_fixed_for (&c->values[operands[step->a + i]], dst->kind);
		}
	      break;
	    }
	  /* only a collection is laid out in the arena of the value; what else is of its type owns memory */
	  ok = !TP_IS_SET_TYPE (dst->type_id)
	    && (computes ? rex_is_fixed_for (a, dst->kind) && (b == NULL || rex_is_fixed_for (b, dst->kind))
		: of_statement && dst->kind == REX_ONCE);
	  break;
	case REX_TEMP:
	  if (names_operands && rex_is_const (dst, c))
	    {
	      for (i = 0; i < step->b && ok; i++)
		{
		  ok = operands[step->a + i] == ROWSET_EXPR_NONE || rex_is_const (&c->values[operands[step->a + i]], c);
		}
	      break;
	    }
	  ok = !rex_is_const (dst, c) || (computes && rex_is_const (a, c) && (b == NULL || rex_is_const (b, c)));
	  break;
	case REX_COLUMN:
	  /* its own column, one value for each row */
	  ok = rowset_desc_cols (c->node_desc)[dst->col].flags == 0 && !dst->deferred;
	  break;
	default:
	  ok = false;
	  break;
	}
      if (!ok)
	{
	  return xasl_plan_corrupt ("a step of a program writes a value it may not");
	}
    }
  return NO_ERROR;
}

static void
rex_know (REX_CHECK * c, uint8_t * known, uint32_t index, uint32_t log_entry)
{
  if (!known[index])
    {
      known[index] = 1;
      c->log[c->log_cnt++] = (uint16_t) log_entry;	/* at most one for each step, and one for each block that ends */
    }
}

/* the blocks that end before step i: forget what was computed in them, but for the bits of the two sides of XOR */
static void
rex_end_blocks (REX_CHECK * c, uint32_t i)
{
  while (c->block_cnt > 0 && c->steps[c->block_step[c->block_cnt - 1]].jump <= i)
    {
      const ROWSET_EXPR_STEP *step = &c->steps[c->block_step[--c->block_cnt]];
      const bool keeps_bits = step->op == REX_ROWS_ALL || step->op == REX_ROWS_AGAIN;
      const uint32_t log_cnt = c->log_cnt;
      uint32_t at;

      c->log_cnt = c->block_log[c->block_cnt];
      for (at = c->log_cnt; at < log_cnt; at++)
	{
	  const uint16_t entry = c->log[at];

	  if (!(entry & REX_LOG_BITS))
	    {
	      c->value_known[entry] = 0;
	    }
	  else if (keeps_bits)
	    {
	      c->log[c->log_cnt++] = entry;
	    }
	  else
	    {
	      c->bits_known[entry & ~REX_LOG_BITS] = 0;
	    }
	}
      if ((step->op == REX_ROWS_NOT_NULL || step->op == REX_ROWS_ELEMENTS) && step->b != ROWSET_EXPR_NONE)
	{
	  rex_know (c, c->value_known, step->b, step->b);
	}
    }
}

/* two values have one temporary column, or one that is computed once: the program computes them one after the other */
static bool
rex_is_same_column (const REX_CHECK * c, uint32_t v, uint32_t w)
{
  return c->values[v].kind == c->values[w].kind && c->values[v].col == c->values[w].col
    && (c->values[v].kind == REX_TEMP || c->values[v].kind == REX_ONCE || c->values[v].kind == REX_PASS);
}

/* the column of dst gets a value: what it had before cannot be read any more, by this step neither */
static int
rex_take_column (REX_CHECK * c, const ROWSET_EXPR_STEP * step, REX_OP_SHAPE shape)
{
  const uint16_t *const operands = rowset_expr_operands (c->plan, c->prog);
  uint32_t v;
  bool ok = !(shape.a == REX_VALUE && rex_is_same_column (c, step->a, step->dst))
    && !(shape.b == REX_VALUE && rex_is_same_column (c, step->b, step->dst));

  for (v = 0; shape.a == REX_OPERANDS && v < step->b; v++)
    {
      ok = ok && (operands[step->a + v] == ROWSET_EXPR_NONE
		  || !rex_is_same_column (c, operands[step->a + v], step->dst));
    }
  if (!ok)
    {
      return xasl_plan_corrupt ("a step writes the column that it reads");
    }
  for (v = 0; v < c->prog->value_cnt; v++)
    {
      if (v != step->dst && c->value_known[v] && rex_is_same_column (c, v, step->dst))
	{
	  c->value_known[v] = 0;
	}
    }
  return NO_ERROR;
}

static int
rex_check_step (REX_CHECK * c, uint32_t i)
{
  const ROWSET_EXPR_PROG *prog = c->prog;
  const ROWSET_EXPR_STEP *step = &c->steps[i];
  const REX_OP_SHAPE shape = rex_Shapes[step->op];
  const uint8_t kinds[4] = { shape.dst, shape.a, shape.b, shape.aux };
  const uint16_t names[4] = { step->dst, step->a, step->b, step->aux };
  const uint32_t bits_unit = 2 * ROWSET_EXPR_WORDS (c->node_desc->cap);
  const bool of_rows = step->op >= REX_FILTER_PART && step->op <= REX_ROWS_NOT_NULL;
  const uint32_t flags = step->op == REX_FILTER_PART ? REX_FLAG_FIRST : step->op == REX_RLIKE ? REX_FLAG_CASE
    : step->op == REX_COLLECTION ? REX_FLAG_SORTED
    : (step->op == REX_ROWS_NOT_NULL || step->op == REX_CALL) ? REX_FLAG_CONCAT
    : (step->op == REX_RAND || step->op == REX_RAND_SEQUENCE) ? REX_FLAG_NULL_IS_RAND
#if defined (CUBRID_UNIT_TEST_ENABLED)
    : step->op == REX_TEST ? UINT8_MAX
#endif
    : 0;
  uint32_t rows, k, limit;
  bool in_place = false;
  int error;

  if (step->level == 0 || step->level > prog->max_level || (step->flags & ~flags) != 0)
    {
      return xasl_plan_corrupt ("a flag or the level of a step is unknown");
    }
  for (k = 0; k < 4; k++)
    {
      const bool none = names[k] == ROWSET_EXPR_NONE && (kinds[k] == REX_BITS_OR_NONE || kinds[k] == REX_VALUE_OR_NONE);

      switch (kinds[k])
	{
	case REX_NO:
	  limit = 1;
	  break;
	case REX_MASK:
	  limit = prog->mask_cnt;
	  break;
	case REX_VALUE:
	case REX_VALUE_OR_NONE:
	  limit = prog->value_cnt;
	  break;
	case REX_COMPARISON:
	  limit = prog->compare_cnt;
	  break;
	case REX_GENERATOR:
	  limit = prog->rand_cnt;
	  break;
	case REX_REGEX:
	  limit = prog->regex_cnt;
	  break;
	case REX_OPERANDS:
	  limit = prog->operand_cnt + 1U;
	  break;
	case REX_CALLED:
	  limit = prog->call_cnt;
	  break;
	case REX_CODE:		/* rex_check_types () */
	case REX_ANY:
	  limit = UINT32_MAX;
	  break;
	default:
	  limit = names[k] % bits_unit == 0 ? prog->bits_cnt * bits_unit : 0;
	  break;
	}
      if (!none && names[k] >= limit)
	{
	  return xasl_plan_corrupt ("a step of a program names what is not there");
	}
    }

  /* its rows are those of the block it is in */
  rows = c->block_cnt > 0 ? c->steps[c->block_step[c->block_cnt - 1]].dst : 0;
  if (step->rows != rows)
    {
      return xasl_plan_corrupt ("a step works on rows that are not those of its block");
    }

  if (of_rows)
    {
      const uint32_t end = c->block_cnt > 0 ? c->steps[c->block_step[c->block_cnt - 1]].jump : prog->step_cnt;

      if (step->op == REX_FILTER_PART || step->op == REX_FILTER_LAST)
	{
	  if (c->block_cnt > 0 || step->jump != prog->step_cnt)
	    {
	      return xasl_plan_corrupt ("the condition of the rowset is in a block or does not jump to the end");
	    }
	}
      else if (step->jump <= i || step->jump > end || step->dst == 0 || step->dst < rows
	       || (step->dst == rows && step->jump != end)
	       || ((step->op == REX_ROWS_ALL || step->op == REX_ROWS_AGAIN) && step->jump == end))
	{
	  return xasl_plan_corrupt ("a block of a program does not end in the one around it");
	}
    }
  else if (step->jump != 0)
    {
      return xasl_plan_corrupt ("a step that does not jump has a jump");
    }

  /* what it reads is computed */
  for (k = 1; k < 4; k++)
    {
      if ((kinds[k] == REX_VALUE || (kinds[k] == REX_VALUE_OR_NONE && step->op == REX_RAND))
	  && names[k] != ROWSET_EXPR_NONE && !c->value_known[names[k]] && step->op != REX_LOAD)
	{
	  return xasl_plan_corrupt ("a step reads a value that is not computed there");
	}
      if (kinds[k] == REX_VALUE && step->op != REX_COMPARE && !rex_has_bytes (c, names[k]))
	{
	  return xasl_plan_corrupt ("a step reads a value it has no use for");
	}
      if ((kinds[k] == REX_BITS || kinds[k] == REX_BITS_OR_NONE) && names[k] != ROWSET_EXPR_NONE
	  && !c->bits_known[names[k] / bits_unit] && step->op != REX_ROWS_ALL)
	{
	  return xasl_plan_corrupt ("a step reads bits that are not computed there");
	}
    }
  if (shape.aux == REX_COMPARISON)
    {
      /* the link settles it for the values of the one step that has it */
      if (c->compare_named[step->aux])
	{
	  return xasl_plan_corrupt ("two steps have one comparison");
	}
      c->compare_named[step->aux] = 1;
    }
  if (shape.aux == REX_CALLED)
    {
      /* ... and its converters for the domains of these operands */
      if (c->call_named[step->aux])
	{
	  return xasl_plan_corrupt ("two steps have one call");
	}
      c->call_named[step->aux] = 1;
    }
  if (step->op == REX_COLLECTION || step->op == REX_CALL)
    {
      const uint32_t lazy = step->op == REX_CALL ? rowset_expr_calls (c->plan, prog)[step->aux].lazy : 0;

      if ((uint32_t) step->a + step->b > prog->operand_cnt)
	{
	  return xasl_plan_corrupt ("a step of a program names what is not there");
	}
      for (k = 0; k < step->b; k++)
	{
	  const uint16_t operand = rowset_expr_operands (c->plan, prog)[step->a + k];

	  if (operand == ROWSET_EXPR_NONE && step->op == REX_CALL && (k > 0 || lazy == 0))
	    {
	      continue;
	    }
	  if (operand >= prog->value_cnt || !c->value_known[operand] || !rex_has_bytes (c, operand))
	    {
	      return xasl_plan_corrupt ("a step reads a value that is not computed there");
	    }
	}
    }
  /* the bits that keep the rows of an open XOR name rows that are there: no step writes them */
  for (k = 0; k < c->xor_cnt; k++)
    {
      const uint16_t kept = c->steps[c->xor_open[k]].a;

      if ((shape.dst == REX_BITS && step->dst == kept) || (step->op == REX_ROWS_ALL && step->a == kept))
	{
	  return xasl_plan_corrupt ("a step writes the bits that keep the rows of XOR");
	}
    }
  in_place = step->op == REX_AND || step->op == REX_OR || step->op == REX_XOR
    || (step->op == REX_FILTER_PART && !(step->flags & REX_FLAG_FIRST));
  if (in_place && !c->bits_known[step->dst / bits_unit])
    {
      return xasl_plan_corrupt ("a step reads bits that are not computed there");
    }
  if ((step->op == REX_ROWS_NOT_NULL || step->op == REX_ROWS_ELEMENTS) && step->b != ROWSET_EXPR_NONE
      && c->values[step->b].kind != REX_TEMP && c->values[step->b].kind != REX_ONCE
      && c->values[step->b].kind != REX_PASS)
    {
      return xasl_plan_corrupt ("the right operand of a block is not computed in it");
    }
  error = rex_check_types (c, step);
  if (error != NO_ERROR)
    {
      return error;
    }
  if (c->name_block > c->block_cnt + 1)
    {
      return xasl_plan_corrupt ("a name of an error does not end in its block");
    }
  if (step->op == REX_NAME_ERROR)
    {
      if (step->aux == 0 && c->name_block != c->block_cnt + 1)
	{
	  return xasl_plan_corrupt ("a name of an error does not end in its block");
	}
      c->name_block = step->aux != 0 ? c->block_cnt + 1 : 0;
    }
  if (shape.dst == REX_VALUE || shape.dst == REX_BITS)
    {
      c->flags |= rowset_expr_step_flags (step, shape.dst == REX_VALUE ? c->values[step->dst].kind : (int) REX_TEMP,
					  step->op == REX_CALL ? &rowset_expr_calls (c->plan, prog)[step->aux] : NULL);
    }
  if (step->op == REX_ROWS_ALL)
    {
      c->xor_open[c->xor_cnt++] = (uint16_t) i;	/* no more than the blocks */
      rex_know (c, c->bits_known, step->a / bits_unit, (step->a / bits_unit) | REX_LOG_BITS);
    }
  else if (step->op == REX_ROWS_AGAIN || step->op == REX_XOR)
    {
      const ROWSET_EXPR_STEP *left = c->xor_cnt > 0 ? &c->steps[c->xor_open[c->xor_cnt - 1]] : NULL;
      const uint32_t right = left != NULL ? left->jump : 0;

      /* the left block, straight behind it the right one, straight behind that the XOR: no block ends between them (above),
       * so they are of the same rows */
      if (left == NULL
	  || (step->op == REX_ROWS_AGAIN ? i != right || step->a != left->a || step->dst != left->dst
	      : c->steps[right].op != REX_ROWS_AGAIN || i != c->steps[right].jump))
	{
	  return xasl_plan_corrupt ("the two sides of XOR are not beside each other");
	}
      c->xor_cnt -= step->op == REX_XOR;
    }

  if (of_rows && step->op >= REX_ROWS_NOT_FALSE)
    {
      c->block_step[c->block_cnt] = (uint16_t) i;
      c->block_log[c->block_cnt++] = (uint16_t) c->log_cnt;
    }
  else if (shape.dst == REX_VALUE)
    {
      error = rex_take_column (c, step, shape);
      if (error != NO_ERROR)
	{
	  return error;
	}
      rex_know (c, c->value_known, step->dst, step->dst);
    }
  else if (shape.dst == REX_BITS)
    {
      rex_know (c, c->bits_known, step->dst / bits_unit, (step->dst / bits_unit) | REX_LOG_BITS);
    }
  else if (step->op == REX_LOAD)
    {
      rex_know (c, c->value_known, step->a, step->a);
    }
  return NO_ERROR;
}

static int
rex_check_prog (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, const ROW_SOURCE * node)
{
  REX_CHECK c;
  const ROWSET_DESC *desc = rex_node_desc (plan, node);
  uint32_t left = plan->total_bytes / (uint32_t) sizeof (ROWSET_EXPR_ELEMENT);
  uint32_t i;
  int error;

  if (desc == NULL)
    {
      return xasl_plan_corrupt ("a program of a node without rows");
    }
  if (prog->rand_cnt > prog->step_cnt || prog->compare_cnt > ROWSET_EXPR_MAX_VALUES || prog->regex_cnt > prog->step_cnt
      || prog->call_cnt > ROWSET_EXPR_MAX_VALUES || prog->reserved2 != 0 || prog->reserved3 != 0 || prog->step_cnt == 0
      || prog->step_cnt > ROWSET_EXPR_MAX_STEPS || prog->start_cnt > prog->step_cnt || prog->value_cnt == 0
      || prog->value_cnt > ROWSET_EXPR_MAX_VALUES || prog->mask_cnt == 0 || prog->mask_cnt > ROWSET_EXPR_MAX_MASKS
      || prog->bits_cnt > ROWSET_EXPR_MAX_BITS)
    {
      return xasl_plan_corrupt ("a program out of bounds");
    }
  if (!xasl_plan_array_in_range (plan, prog->step_off, prog->step_cnt, sizeof (ROWSET_EXPR_STEP))
      || !xasl_plan_array_in_range (plan, prog->value_off, prog->value_cnt, sizeof (ROWSET_EXPR_VALUE))
      || !xasl_plan_array_in_range (plan, prog->compare_off, prog->compare_cnt, sizeof (ROWSET_EXPR_COMPARE))
      || !xasl_plan_array_in_range (plan, prog->operand_off, prog->operand_cnt, sizeof (uint16_t))
      || !xasl_plan_array_in_range (plan, prog->call_off, prog->call_cnt, sizeof (ROWSET_EXPR_CALL)))
    {
      return xasl_plan_corrupt ("a table of a program out of range");
    }
  if ((error = rex_check_rowset (plan, prog->literals_off, 1)) != NO_ERROR
      || (error = rex_check_rowset (plan, prog->fixed_off, 1)) != NO_ERROR
      || (error = rex_check_rowset (plan, prog->pass_off, 1)) != NO_ERROR
      || (error = rex_check_rowset (plan, prog->temps_off, desc->cap)) != NO_ERROR)
    {
      return error;
    }
  for (i = 0; i < prog->compare_cnt; i++)
    {
      error = rex_check_compare (plan, &rowset_expr_compares (plan, prog)[i]);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }

  for (i = 0; i < prog->call_cnt; i++)
    {
      error = rex_check_call (plan, prog, &rowset_expr_calls (plan, prog)[i]);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }

  c.plan = plan;
  c.prog = prog;
  c.steps = rowset_expr_steps (plan, prog);
  c.values = rowset_expr_values (plan, prog);
  c.node_desc = desc;
  c.log_cnt = 0;
  c.block_cnt = 0;
  c.xor_cnt = 0;
  c.name_block = 0;
  c.flags = 0;
  memset (c.value_known, 0, sizeof (c.value_known));
  memset (c.bits_known, 0, sizeof (c.bits_known));
  memset (c.compare_named, 0, sizeof (c.compare_named));
  memset (c.call_named, 0, sizeof (c.call_named));
  for (i = 0; i < prog->value_cnt; i++)
    {
      error = rex_check_value (plan, prog, node, &c.values[i], &left);
      if (error != NO_ERROR)
	{
	  return error;
	}
      c.value_known[i] = c.values[i].kind == REX_LITERAL || c.values[i].kind == REX_BIND
	|| c.values[i].kind == REX_OUTER || (c.values[i].kind == REX_COLUMN && !c.values[i].deferred);
    }
  /* every op is known; and a column that the program writes has no value before that */
  for (i = 0; i < prog->step_cnt; i++)
    {
      if (c.steps[i].op == REX_INVALID || c.steps[i].op >= REX_OP_MAX)
	{
	  return xasl_plan_corrupt ("unknown step of a program");
	}
      if (rex_Shapes[c.steps[i].op].dst == REX_VALUE && c.steps[i].dst < prog->value_cnt)
	{
	  c.value_known[c.steps[i].dst] = 0;
	}
    }
  for (i = 0; i <= prog->step_cnt; i++)
    {
      rex_end_blocks (&c, i);
      if (i == prog->step_cnt)
	{
	  break;
	}
      if (i < prog->start_cnt && ((c.steps[i].op != REX_WIDEN && c.steps[i].op != REX_RAND_ONCE)
				  || c.steps[i].dst >= prog->value_cnt || c.values[c.steps[i].dst].kind != REX_ONCE))
	{
	  return xasl_plan_corrupt ("a step that is not one of the start is there");
	}
      error = rex_check_step (&c, i);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  if (c.xor_cnt != 0)
    {
      return xasl_plan_corrupt ("the two sides of XOR are not beside each other");
    }
  if (c.name_block != 0)
    {
      return xasl_plan_corrupt ("a name of an error does not end in its block");
    }
  if (prog->flags != c.flags)
    {
      return xasl_plan_corrupt ("a program does not say what its steps do");
    }
  for (i = 0; i < prog->value_cnt; i++)
    {
      if (c.values[i].kind == REX_COLUMN && !c.values[i].deferred && !c.value_known[i])
	{
	  return xasl_plan_corrupt ("a column that a program writes is not written for all rows");
	}
    }
  return NO_ERROR;
}

/*
 * rowset_expr_validate () - check the programs of a plan whose nodes and rowsets are checked
 *   return: NO_ERROR or ER_QPROC_CORRUPT_PLAN_BLOB
 *
 * What it accepts a program can run without a look at an index, a type or a place: a step reads only what a step before it
 * computed for at least its own rows. Domains are bytes here; the link compares their types (rowset_expr_link ()).
 */
int
rowset_expr_validate (const XASL_PLAN_BLOB * plan)
{
  const ROW_SOURCE *node;
  uint32_t i;
  int error;

  if (!xasl_plan_array_in_range (plan, plan->expr_off, plan->expr_cnt, sizeof (ROWSET_EXPR_PROG)))
    {
      return xasl_plan_corrupt ("the programs out of range");
    }
  node = xasl_plan_node (plan, plan->root_off);
  for (i = 0; i < plan->expr_cnt; i++)
    {
      while (node != NULL && node->node_id != rowset_expr_prog (plan, i)->node_id)
	{
	  node = xasl_plan_next_node (plan, node);
	}
      if (node == NULL)
	{
	  return xasl_plan_corrupt ("a program of no node, or not in the order of the nodes");
	}
      error = rex_check_prog (plan, rowset_expr_prog (plan, i), node);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  return NO_ERROR;
}
