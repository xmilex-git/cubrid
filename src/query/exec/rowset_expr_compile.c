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
 * rowset_expr_compile.c - walks an XASL tree in the order of the row path and writes its program (CBRD-28933)
 *
 * What it does not take makes the node not native, and nothing is written; nothing here is an error of the statement.
 */

#include "rowset_expr_compile.h"

#include <assert.h>
#include <limits.h>
#include <string.h>

#include "arith_op.hpp"
#include "db.h"
#include "dbtype.h"
#include "domain_rules.h"
#include "error_manager.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "oid.h"
#include "rowset_expr_emit.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* an expression whose value is not that of its node alone: the window of an analytic function, the bounds of a scan
 * (key_limit_eval ()), a LOB that the client or an INSERT reads itself */
#define REX_REGU_NOT_NATIVE \
  (REGU_VARIABLE_ANALYTIC_WINDOW | REGU_VARIABLE_KEY_LIMIT_ARITH | REGU_VARIABLE_KEY_LIMIT_EXCLUSIVE \
   | REGU_VARIABLE_INTERNAL_LOB_STREAM)

typedef struct rex_walk
{
  const ROWSET_EXPR_SOURCE *source;
  ROWSET_EXPR_EMIT *e;
  bool in_named;		/* in an operand whose errors have another name (rowset_expr_emit_name_error ()) */
} REX_WALK;

static TP_DOMAIN *rex_domain (const REGU_VARIABLE * regu);
static bool rex_is_untyped_null (const REGU_VARIABLE * regu);
static int rex_null (REX_WALK * w, TP_DOMAIN * domain);
static int rex_regu_or_null (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level);
static bool rex_is_computed (const REGU_VARIABLE * regu);
static const OID *rex_object (const DB_VALUE * value);
static int rex_regu (REX_WALK * w, const REGU_VARIABLE * regu, int level);
static int rex_collection (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level, bool sorted);
static int rex_leaf (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain);
static int rex_arith (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level);
static int rex_case (REX_WALK * w, const ARITH_TYPE * arith, TP_DOMAIN * domain, int level);
static int rex_constant (REX_WALK * w, const REGU_VARIABLE * regu, DB_TYPE type);
static int rex_serial (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_variable (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_rand (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_widen (REX_WALK * w, int value, TP_DOMAIN * domain);
static int rex_number (REX_WALK * w, const REGU_VARIABLE * regu, int level);
static int rex_right (REX_WALK * w, const REGU_VARIABLE * left, int left_value, const REGU_VARIABLE * regu,
		      TP_DOMAIN * domain, int level, int node_level, bool after_null, uint8_t flags = 0);
static int rex_branch (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, ROWSET_EXPR_CAST how, int level);
static int rex_nvl (REX_WALK * w, const ARITH_TYPE * arith, TP_DOMAIN * domain, int level);
static int rex_elt (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level);
static int rex_collate (REX_WALK * w, int value, TP_DOMAIN * domain);
static int rex_operator (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level);
static int rex_function (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level);
static bool rex_decides (const ARITH_TYPE * arith);
static bool rex_same_values (const TP_DOMAIN * from, const TP_DOMAIN * to);
static int rex_pred (REX_WALK * w, const PRED_EXPR * pr, int level);
static int rex_logic (REX_WALK * w, const PRED_EXPR * pr, int level);
static int rex_xor (REX_WALK * w, const PRED_EXPR * pr, int level);
static int rex_is (REX_WALK * w, const PRED_EXPR * pr, int level);
static int rex_comparison (REX_WALK * w, const COMP_EVAL_TERM * term, int level);
static int rex_subset (REX_WALK * w, const COMP_EVAL_TERM * term, int level);
static int rex_some (REX_WALK * w, const ALSM_EVAL_TERM * term, int level);
static bool rex_strings (REX_WALK * w, const REGU_VARIABLE * src, const REGU_VARIABLE * pattern, int level, int *a,
			 int *b);
static int rex_like (REX_WALK * w, const LIKE_EVAL_TERM * term, int level);
static int rex_rlike (REX_WALK * w, const RLIKE_EVAL_TERM * term, int level);
static void rex_where (REX_WALK * w, const PRED_EXPR * pr);
static void rex_where_other (REX_WALK * w);

/* the domain the values of an expression have on the server, where an object is its OID; NULL for none */
static TP_DOMAIN *
rex_domain (const REGU_VARIABLE * regu)
{
  return regu == NULL || regu->domain == NULL ? NULL : TP_DOMAIN_TYPE (regu->domain) == DB_TYPE_OBJECT ? &tp_Oid_domain
    : regu->domain;
}

/* a NULL of the statement without a type: x = NULL, and x IS UNKNOWN, whose right side is NULL = 1 */
static bool
rex_is_untyped_null (const REGU_VARIABLE * regu)
{
  return regu != NULL && (regu->type == TYPE_DBVAL || regu->type == TYPE_POS_VALUE) && regu->domain != NULL
    && TP_DOMAIN_TYPE (regu->domain) == DB_TYPE_NULL;
}

/* ... it is as good as one of the type that the operator reads */
static int
rex_null (REX_WALK * w, TP_DOMAIN * domain)
{
  DB_VALUE value;

  db_make_null (&value);
  return rowset_expr_emit_literal (w->e, &value, domain);
}

/* an operand that can be such a NULL; domain is what it is then */
static int
rex_regu_or_null (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level)
{
  return rex_is_untyped_null (regu) ? rex_null (w, domain) : rex_regu (w, regu, level);
}

static bool
rex_is_integer (const TP_DOMAIN * domain)
{
  return TP_DOMAIN_TYPE (domain) == DB_TYPE_SHORT || TP_DOMAIN_TYPE (domain) == DB_TYPE_INTEGER
    || TP_DOMAIN_TYPE (domain) == DB_TYPE_BIGINT;
}

/* a NUMERIC that holds each value as it is, with the scale of the value */
static bool
rex_is_exact (const TP_DOMAIN * domain)
{
  return TP_DOMAIN_TYPE (domain) == DB_TYPE_NUMERIC && domain->precision == DB_DEFAULT_NUMERIC_PRECISION;
}

/* the cast of an integer to such a NUMERIC, which the parser puts around the operands of arithmetic: its number is the same, and
 * it has no error */
static bool
rex_is_number_cast (const REGU_VARIABLE * regu)
{
  const ARITH_TYPE *const arith = regu->type == TYPE_INARITH ? regu->value.arithptr : NULL;

  return arith != NULL && (arith->opcode == T_CAST || arith->opcode == T_CAST_NOFAIL || arith->opcode == T_CAST_WRAP)
    && arith->domain != NULL && rex_is_exact (arith->domain) && arith->rightptr != NULL
    && arith->rightptr->domain != NULL && rex_is_integer (arith->rightptr->domain);
}

/* its value takes steps that can fail */
static bool
rex_is_computed (const REGU_VARIABLE * regu)
{
  const bool converts = regu->original_domain != NULL && regu->original_domain != regu->domain && regu->domain != NULL;

  if (!converts && rex_is_number_cast (regu))
    {
      return rex_is_computed (regu->value.arithptr->rightptr);
    }
  return regu->type == TYPE_INARITH || regu->type == TYPE_OUTARITH || regu->type == TYPE_FUNC
    || (converts && !rowset_expr_widens (TP_DOMAIN_TYPE (regu->original_domain), TP_DOMAIN_TYPE (regu->domain))
	&& !(rex_is_integer (regu->original_domain) && rex_is_exact (regu->domain)));
}

/* the client has an object of a statement as such, a tree that was unpacked as its OID; NULL for one that has no OID yet */
static const OID *
rex_object (const DB_VALUE * value)
{
  const OID *oid = DB_IS_NULL (value) ? NULL
    : DB_VALUE_DOMAIN_TYPE (value) == DB_TYPE_OBJECT ? db_identifier (db_get_object (value))
    : DB_VALUE_DOMAIN_TYPE (value) == DB_TYPE_OID ? db_get_oid (value) : NULL;

  return oid == NULL || OID_ISNULL (oid) || OID_ISTEMP (oid) ? NULL : oid;
}

/* a number as one of the wider type of domain; a value of its type is itself */
static int
rex_widen (REX_WALK * w, int value, TP_DOMAIN * domain)
{
  const int from = rowset_expr_emit_type (w->e, value), to = TP_DOMAIN_TYPE (domain);

  if (value == REX_NOTHING || from == to)
    {
      return value;
    }
  return rowset_expr_widens (from, to) ? rowset_expr_emit_op (w->e, REX_WIDEN, domain, value,
							      REX_NOTHING) : REX_NOTHING;
}

/* the numbers of a value for arithmetic with a NUMERIC, and the stored form of numbers */
static int
rex_to_numbers (REX_WALK * w, int value)
{
  const int from = rowset_expr_emit_type (w->e, value);

  return value == REX_NOTHING || from == ROWSET_TYPE_NUMBERS ? value
    : rowset_expr_widens (from, ROWSET_TYPE_NUMBERS)
    ? rowset_expr_emit_op (w->e, REX_WIDEN, tp_domain_resolve_default (DB_TYPE_NUMERIC), value,
			   REX_NOTHING) : REX_NOTHING;
}

static int
rex_to_stored (REX_WALK * w, int value)
{
  return rowset_expr_emit_type (w->e, value) != ROWSET_TYPE_NUMBERS ? value
    : rowset_expr_emit_op (w->e, REX_WIDEN, tp_domain_resolve_default (DB_TYPE_NUMERIC), value, REX_NOTHING);
}

static int
rex_leaf (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain)
{
  ROWSET_EXPR_COLUMN column = { false, false, 0, 0 };
  DB_VALUE value;

  switch (regu->type)
    {
    case TYPE_DBVAL:
      if (TP_DOMAIN_TYPE (domain) == DB_TYPE_OID && !DB_IS_NULL (&regu->value.dbval))
	{
	  const OID *const oid = rex_object (&regu->value.dbval);

	  if (oid == NULL)
	    {
	      return REX_NOTHING;
	    }
	  db_make_oid (&value, oid);
	  return rowset_expr_emit_literal (w->e, &value, domain);
	}
      if (!DB_IS_NULL (&regu->value.dbval) && TP_IS_CHAR_TYPE (TP_DOMAIN_TYPE (domain))
	  && db_get_string_collation (&regu->value.dbval) != TP_DOMAIN_COLLATION (domain))
	{
	  return REX_NOTHING;
	}
      return rowset_expr_emit_literal (w->e, &regu->value.dbval, domain);
    case TYPE_POS_VALUE:
      return regu->value.val_pos < 0 ? REX_NOTHING : rowset_expr_emit_bind (w->e, (uint32_t) regu->value.val_pos,
									    domain);
    case TYPE_ATTR_ID:
    case TYPE_SHARED_ATTR_ID:
    case TYPE_CLASS_ATTR_ID:
    case TYPE_CONSTANT:
    case TYPE_POSITION:
    case TYPE_ORDERBY_NUM:
    case TYPE_OID:
    case TYPE_CLASSOID:
      if (w->source->find_column == NULL || !w->source->find_column (w->source->arg, regu, &column))
	{
	  return REX_NOTHING;
	}
      return column.outer ? rowset_expr_emit_outer (w->e, column.node_id, column.col, domain)
	: rowset_expr_emit_column (w->e, column.col, column.deferred, domain);
    default:
      return REX_NOTHING;
    }
}

/* the value of an expression, as fetch_peek_dbval () gives it; level is the one an operator of it has. A NULL without a type
 * stays one, for some operators look at that. Of NUMERIC arithmetic, and of an integer that becomes a NUMERIC, it gives the
 * numbers */
static int
rex_regu_any (REX_WALK * w, const REGU_VARIABLE * regu, int level)
{
  const bool converts = regu != NULL && regu->original_domain != NULL && regu->original_domain != regu->domain;
  const bool is_arith = regu != NULL && (regu->type == TYPE_INARITH || regu->type == TYPE_OUTARITH);
  TP_DOMAIN *domain;
  int value;

  if (regu == NULL || regu->xasl != NULL || (regu->flags & REX_REGU_NOT_NATIVE) != 0)
    {
      return REX_NOTHING;
    }
  if (rex_is_untyped_null (regu))
    {
      return rex_null (w, &tp_Null_domain);
    }
  domain = converts ? regu->original_domain : rex_domain (regu);
  /* an operator that no type fits gives NULL or its error, without a type */
  if (domain == NULL || (TP_DOMAIN_TYPE (domain) == DB_TYPE_NULL && !is_arith) || !domain_fixes_values (domain))
    {
      return REX_NOTHING;
    }
  if (is_arith)
    {
      value = rex_arith (w, regu, domain, level);
    }
  else if (regu->type == TYPE_FUNC)
    {
      value = rex_function (w, regu, domain, level);
    }
  else
    {
      value = rex_leaf (w, regu, domain);
    }
  rowset_expr_emit_level (w->e, level);
  if (value != REX_NOTHING && (regu->flags & REGU_VARIABLE_APPLY_COLLATION))
    {
      value = rex_collate (w, value, domain);
    }
  if (value == REX_NOTHING || !converts)
    {
      return value;
    }
  if (rex_is_exact (regu->domain) && rex_is_integer (domain))
    {
      return rex_to_numbers (w, value);
    }
  value = rex_to_stored (w, value);
  return rowset_expr_widens (TP_DOMAIN_TYPE (domain), TP_DOMAIN_TYPE (regu->domain)) ? rex_widen (w, value,
												  regu->domain) :
    rowset_expr_emit_cast (w->e, REX_CALL_CONVERT, regu->conv_mode, regu->domain, value);
}

/* ... in the form of its column */
static int
rex_regu (REX_WALK * w, const REGU_VARIABLE * regu, int level)
{
  return rex_to_stored (w, rex_regu_any (w, regu, level));
}

/* an operand of arithmetic with a NUMERIC: numbers. What another operation made never takes its stored form */
static int
rex_number (REX_WALK * w, const REGU_VARIABLE * regu, int level)
{
  return rex_to_numbers (w, rex_regu_any (w, regu, level));
}

/* the COLLATE modifier: the value as it is, with the collation of domain */
static int
rex_collate (REX_WALK * w, int value, TP_DOMAIN * domain)
{
  ROWSET_EXPR_CALL call;
  uint16_t operands[2] = { ROWSET_EXPR_NONE, (uint16_t) value };

  if (rowset_expr_emit_type (w->e, value) != TP_DOMAIN_TYPE (domain))
    {
      return REX_NOTHING;
    }
  if (TP_IS_CHAR_TYPE (TP_DOMAIN_TYPE (domain)))
    {
      return rowset_expr_emit_op (w->e, REX_COPY, domain, value, REX_NOTHING);
    }
  memset (&call, 0, sizeof (call));
  call.kind = REX_CALL_OPERATOR;
  call.code = T_CAST;
  call.flags = REGU_VARIABLE_APPLY_COLLATION;
  return rowset_expr_emit_call (w->e, &call, domain, domain, operands, 2, 0);
}

/* SET {..}, MULTISET {..} and SEQUENCE {..}, which is also the list of IN. sorted: see rowset_expr_emit_collection () */
static int
rex_collection (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level, bool sorted)
{
  const FUNCTION_TYPE *const func = regu->value.funcp;
  const DB_TYPE type = func->ftype == F_SET ? DB_TYPE_SET : func->ftype == F_MULTISET ? DB_TYPE_MULTISET
    : func->ftype == F_SEQUENCE ? DB_TYPE_SEQUENCE : DB_TYPE_NULL;
  uint16_t operands[ROWSET_EXPR_MAX_VALUES];
  const regu_variable_list_node *operand;
  int cnt = 0, value;

  if (!TP_IS_SET_TYPE (type) || !domain_is_decided (domain))
    {
      return REX_NOTHING;
    }
  if (TP_DOMAIN_TYPE (domain) != type)
    {
      /* en IN ('a', 'c') makes a SET under the domain of a MULTISET: the type matters only where the whole is compared */
      if (sorted)
	{
	  return REX_NOTHING;
	}
      domain = tp_domain_resolve_default (type);
    }
  for (operand = func->operand; operand != NULL; operand = operand->next)
    {
      value = cnt == ROWSET_EXPR_MAX_VALUES ? REX_NOTHING
	: rex_regu_or_null (w, &operand->value, &tp_Integer_domain, level);
      if (value == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      operands[cnt++] = (uint16_t) value;
    }
  rowset_expr_emit_level (w->e, level);
  return rowset_expr_emit_collection (w->e, domain, operands, cnt, sorted);
}

/*
 * rex_right () - the right operand of an operator, for the rows whose left one is not NULL: only they compute it, so only
 *		  they can fail in it
 *   left(in), left_value(in): the left operand
 *   domain(in): the type the operator reads it in, or NULL for its own
 *   level(in), node_level(in): of the operand and of the operator
 *   after_null(in): the operator computes it after a NULL too
 *   flags(in): REX_FLAG_CONCAT for the operand of a concatenation
 *
 * A column and a conversion that cannot fail need no block.
 */
static int
rex_right (REX_WALK * w, const REGU_VARIABLE * left, int left_value, const REGU_VARIABLE * regu, TP_DOMAIN * domain,
	   int level, int node_level, bool after_null, uint8_t flags)
{
  const bool block = regu != NULL && rex_is_computed (regu) && !after_null
    && !(left->type == TYPE_DBVAL && !DB_IS_NULL (&left->value.dbval));
  int value;

  if (left_value == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, node_level);
  if (block)
    {
      rowset_expr_emit_begin (w->e, REX_ROWS_NOT_NULL, left_value, flags);
    }
  value = domain != NULL && TP_DOMAIN_TYPE (domain) == DB_TYPE_NUMERIC ? rex_number (w, regu, level)
    : rex_regu (w, regu, level);
  rowset_expr_emit_level (w->e, node_level);
  if (domain != NULL && TP_DOMAIN_TYPE (domain) != DB_TYPE_NUMERIC)
    {
      value = rex_widen (w, value, domain);
    }
  if (value != REX_NOTHING && block)
    {
      rowset_expr_emit_end (w->e, value);
    }
  return value;
}

/* a value of from is one of to as it is */
static bool
rex_same_values (const TP_DOMAIN * from, const TP_DOMAIN * to)
{
  const DB_TYPE type = TP_DOMAIN_TYPE (to);
  uint16_t elem_size;

  if (from == to)
    {
      return true;
    }
  if (TP_DOMAIN_TYPE (from) != type)
    {
      return false;
    }
  switch (type)
    {
    case DB_TYPE_VARCHAR:
      return TP_DOMAIN_COLLATION (from) == TP_DOMAIN_COLLATION (to)
	&& TP_DOMAIN_CODESET (from) == TP_DOMAIN_CODESET (to) && (to->precision == TP_FLOATING_PRECISION_VALUE
								  || (from->precision != TP_FLOATING_PRECISION_VALUE
								      && from->precision <= to->precision));
    case DB_TYPE_CHAR:
      return TP_DOMAIN_COLLATION (from) == TP_DOMAIN_COLLATION (to)
	&& TP_DOMAIN_CODESET (from) == TP_DOMAIN_CODESET (to) && from->precision == to->precision;
    case DB_TYPE_NUMERIC:
      return from->precision == to->precision && from->scale == to->scale;
    default:
      return type != DB_TYPE_ENUMERATION && rowset_col_fmt_of_type (type, &elem_size) == RCOL_FMT_FIXED;
    }
}

/* a conversion that changes no value. That of a CHAR can: it adds the pad characters that a value lacks */
static bool
rex_converts_nothing (const TP_DOMAIN * from, const TP_DOMAIN * to)
{
  return TP_DOMAIN_TYPE (to) != DB_TYPE_CHAR && rex_same_values (from, to);
}

/* the value of a branch in the domain of its CASE or NVL: only the rows that take the branch get here */
static int
rex_branch (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, ROWSET_EXPR_CAST how, int level)
{
  const int value = regu != NULL && regu->domain != NULL ? rex_regu (w, regu, level + 1) : REX_NOTHING;

  rowset_expr_emit_level (w->e, level);
  return value == REX_NOTHING || rex_converts_nothing (rex_domain (regu), domain) ? value
    : rowset_expr_widens (TP_DOMAIN_TYPE (regu->domain), TP_DOMAIN_TYPE (domain)) ? rex_widen (w, value, domain)
    : rowset_expr_emit_cast (w->e, REX_CALL_CAST, how, domain, value);
}

/* CASE, DECODE and IF: the value of the branch each row takes, UNKNOWN takes the second one.
 * shortcut: one that occurs twice is computed twice, for its value has several steps; share it when a plan shows the cost */
static int
rex_case (REX_WALK * w, const ARITH_TYPE * arith, TP_DOMAIN * domain, int level)
{
  const REGU_VARIABLE *const branch[2] = { arith->leftptr, arith->rightptr };
  const ROWSET_EXPR_OP rows[2] = { REX_ROWS_TRUE, REX_ROWS_NOT_TRUE };
  const int result = rowset_expr_emit_case (w->e, domain);
  const int bits = result == REX_NOTHING ? REX_NOTHING : rex_pred (w, arith->pred, level + 1);
  int i;

  if (bits == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  for (i = 0; i < 2; i++)
    {
      if (branch[i] != NULL && branch[i]->type == TYPE_DBVAL && DB_IS_NULL (&branch[i]->value.dbval))
	{
	  continue;		/* it is NULL already */
	}
      rowset_expr_emit_level (w->e, level);
      rowset_expr_emit_begin (w->e, rows[i], bits);
      if (rowset_expr_emit_copy (w->e, result, rex_branch (w, branch[i], domain, REX_CAST_AUTO, level)) == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      rowset_expr_emit_end (w->e, REX_NOTHING);
    }
  rowset_expr_emit_free_bits (w->e, bits);
  return result;
}

/* NVL, IFNULL and COALESCE give the left operand, or the right one where that is NULL. NVL2 gives the right one, or the third
 * one where the left is NULL */
static int
rex_nvl (REX_WALK * w, const ARITH_TYPE * arith, TP_DOMAIN * domain, int level)
{
  const bool is_nvl2 = arith->opcode == T_NVL2;
  const REGU_VARIABLE *const branch[2] = { is_nvl2 ? arith->rightptr : arith->leftptr,
    is_nvl2 ? arith->thirdptr : arith->rightptr
  };
  const ROWSET_EXPR_OP rows[2] = { REX_ROWS_NOT_NULL, REX_ROWS_NULL };
  const int result = rowset_expr_emit_case (w->e, domain);
  const int left = result == REX_NOTHING || arith->leftptr == NULL ? REX_NOTHING
    : rex_regu_or_null (w, arith->leftptr, &tp_Integer_domain, level + 1);
  int i;

  if (left == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  for (i = 0; i < 2; i++)
    {
      if (branch[i] != NULL && (rex_is_untyped_null (branch[i])
				|| (branch[i]->type == TYPE_DBVAL && DB_IS_NULL (&branch[i]->value.dbval))))
	{
	  continue;
	}
      rowset_expr_emit_level (w->e, level);
      rowset_expr_emit_begin (w->e, rows[i], left);
      if (rowset_expr_emit_copy (w->e, result, rex_branch (w, branch[i], domain, REX_CAST_PLAIN, level)) == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      rowset_expr_emit_end (w->e, REX_NOTHING);
    }
  return result;
}

/* ELT (n, a, b, ..): the operand of the number n, and no other is computed */
static int
rex_elt (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level)
{
  const regu_variable_list_node *operand = regu->value.funcp->operand;
  const int result = rowset_expr_emit_case (w->e, domain);
  const DB_TYPE type = operand != NULL && operand->value.domain != NULL ? TP_DOMAIN_TYPE (operand->value.domain)
    : DB_TYPE_NULL;
  const int number = result == REX_NOTHING || operand == NULL ? REX_NOTHING
    : rex_regu_or_null (w, &operand->value, &tp_Integer_domain, level);
  DB_VALUE place;
  int i, bits;

  if (number == REX_NOTHING || (type != DB_TYPE_SHORT && type != DB_TYPE_INTEGER && type != DB_TYPE_BIGINT
				&& type != DB_TYPE_NULL))
    {
      return REX_NOTHING;
    }
  for (i = 1, operand = operand->next; operand != NULL && type != DB_TYPE_NULL; i++, operand = operand->next)
    {
      if (!rex_same_values (rex_domain (&operand->value), domain))
	{
	  return REX_NOTHING;
	}
      if (type == DB_TYPE_SHORT)
	{
	  if (i > SHRT_MAX)
	    {
	      break;
	    }
	  db_make_short (&place, (short) i);
	}
      else if (type == DB_TYPE_INTEGER)
	{
	  db_make_int (&place, i);
	}
      else
	{
	  db_make_bigint (&place, i);
	}
      rowset_expr_emit_level (w->e, level);
      bits = rowset_expr_emit_compare (w->e, REX_EQ, number,
				       rowset_expr_emit_literal (w->e, &place, tp_domain_resolve_default (type)));
      if (bits == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      rowset_expr_emit_begin (w->e, REX_ROWS_TRUE, bits);
      if (rowset_expr_emit_copy (w->e, result, rex_regu (w, &operand->value, level)) == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      rowset_expr_emit_end (w->e, REX_NOTHING);
      rowset_expr_emit_free_bits (w->e, bits);
    }
  return result;
}

/* the types of the operands settle how NULLIF, LEAST, GREATEST and FIELD compare them, as the link does it again */
static bool
rex_decides (const ARITH_TYPE * arith)
{
  const bool is_field = arith->opcode == T_FIELD;
  const TP_DOMAIN *const left = is_field ? rex_domain (arith->thirdptr) : rex_domain (arith->leftptr);
  const TP_DOMAIN *const others[2] = { rex_domain (is_field ? arith->leftptr : arith->rightptr),
    rex_domain (arith->rightptr)
  };
  DOMAIN_COMPARE decided;
  bool by_type = true;
  int k;

  for (k = 0; k < (is_field ? 2 : 1) && by_type; k++)
    {
      const TP_DOMAIN *const pair[2] = { left, others[k] };

      if (left == NULL || others[k] == NULL || domain_decide_comparison (pair, &decided, &by_type) != NO_ERROR)
	{
	  er_clear ();
	  return false;
	}
    }
  return by_type;
}

/*
 * rex_operator () - an operator without steps of its own: its operands in the order of its rule (arith_op_rule ()), and the
 *		     call of its body
 */
static int
rex_operator (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level)
{
  const ARITH_TYPE *const arith = regu->value.arithptr;
  const REGU_VARIABLE *operand[4] = { arith->leftptr, arith->rightptr, arith->thirdptr, NULL };
  uint16_t values[4] = { ROWSET_EXPR_NONE, ROWSET_EXPR_NONE, ROWSET_EXPR_NONE, ROWSET_EXPR_NONE };
  const uint8_t concat = arith_op_concatenates (arith->opcode, TP_DOMAIN_TYPE (domain)) ? REX_FLAG_CONCAT : 0;
  const char *rule = arith_op_rule (arith->opcode);
  ROWSET_EXPR_CALL call;
  int name = NO_ERROR, cnt = 0, i, value;
  bool lazy = false;

  if (arith->domain == NULL || (TP_DOMAIN_TYPE (arith->domain) != DB_TYPE_NULL && !domain_fixes_values (arith->domain))
      || ((arith->opcode == T_FIELD || arith->opcode == T_NULLIF || arith->opcode == T_LEAST
	   || arith->opcode == T_GREATEST) && !rex_decides (arith)))
    {
      return REX_NOTHING;
    }
  memset (&call, 0, sizeof (call));
  call.kind = REX_CALL_OPERATOR;
  call.code = (uint16_t) arith->opcode;
  call.flags = (uint32_t) (regu->flags & (REGU_VARIABLE_LIMIT_SUM | REGU_VARIABLE_FIELD_COMPARE
					  | REGU_VARIABLE_FIELD_NESTED));
  call.misc = (int32_t) arith->misc_operand;
  call.fails = arith->fails;

  if (*rule == '^')
    {
      /* WIDTH_BUCKET (x, low, high, n): the parser makes x BETWEEN low AND high of the bounds */
      const PRED_EXPR *const between = operand[1] != NULL && operand[1]->type == TYPE_INARITH
	? operand[1]->value.arithptr->pred : NULL;

      if (between == NULL || between->type != T_PRED || between->pe.m_pred.lhs == NULL || between->pe.m_pred.rhs == NULL
	  || between->pe.m_pred.lhs->type != T_EVAL_TERM || between->pe.m_pred.rhs->type != T_EVAL_TERM
	  || between->pe.m_pred.lhs->pe.m_eval_term.et_type != T_COMP_EVAL_TERM
	  || between->pe.m_pred.rhs->pe.m_eval_term.et_type != T_COMP_EVAL_TERM)
	{
	  return REX_NOTHING;
	}
      operand[3] = operand[2];
      operand[1] = between->pe.m_pred.lhs->pe.m_eval_term.et.et_comp.rhs;
      operand[2] = between->pe.m_pred.rhs->pe.m_eval_term.et.et_comp.rhs;
      rule = "LRTF";
    }
  for (; *rule != '\0' && *rule != '!'; rule++)
    {
      if (*rule == '?')
	{
	  lazy = true;
	  continue;
	}
      i = *rule == 'L' || *rule == 'l' ? 0 : *rule == 'R' || *rule == 'r' ? 1 : *rule == 'F' ? 3 : 2;
      if (operand[i] == NULL)
	{
	  if (*rule >= 'a' && *rule <= 'z')
	    {
	      continue;
	    }
	  return REX_NOTHING;
	}
      name = strchr (rule, '!') != NULL && is_argument_wrapped_with_cast_op (operand[i])
	? (strchr (rule, '!')[1] == 'd' ? ER_DATE_CONVERSION : ER_TIME_CONVERSION) : NO_ERROR;
      if (name != NO_ERROR && !w->in_named)
	{
	  rowset_expr_emit_name_error (w->e, name);
	  w->in_named = true;
	}
      else
	{
	  name = NO_ERROR;	/* the operator around this one gives its name last */
	}
      if (lazy)
	{
	  call.lazy |= (uint8_t) (1 << i);
	  value = rex_right (w, operand[0], values[0], operand[i], NULL, level + 1, level, false, concat);
	}
      else
	{
	  value = rex_regu (w, operand[i], level + 1);
	}
      rowset_expr_emit_level (w->e, level);
      if (value == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      if (name != NO_ERROR)
	{
	  rowset_expr_emit_name_error (w->e, NO_ERROR);
	  w->in_named = false;
	}
      values[i] = (uint16_t) value;
      cnt = MAX (cnt, i + 1);
    }
  if (arith->opcode == T_UUID && operand[1]->type == TYPE_DBVAL && !DB_IS_NULL (&operand[1]->value.dbval)
      && DB_VALUE_DOMAIN_TYPE (&operand[1]->value.dbval) == DB_TYPE_INTEGER
      && db_get_int (&operand[1]->value.dbval) != 7)
    {
      call.misc = REX_UUID_RANDOM;
    }
  return rowset_expr_emit_call (w->e, &call, arith->domain, domain, values, cnt, call.lazy != 0 ? concat : 0);
}

/* a function: a collection, ELT, or one whose operands are all computed for its body */
static int
rex_function (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level)
{
  const FUNCTION_TYPE *const func = regu->value.funcp;
  uint16_t values[ROWSET_EXPR_MAX_VALUES];
  const regu_variable_list_node *operand;
  ROWSET_EXPR_CALL call;
  int cnt = 0, value;

  if (func->ftype == F_ELT)
    {
      return rex_elt (w, regu, domain, level);
    }
  if (arith_function_program (func->ftype) != ARITH_PROGRAM_BODY)
    {
      return rex_collection (w, regu, domain, level, true);
    }
  for (operand = func->operand; operand != NULL; operand = operand->next)
    {
      value = cnt == ROWSET_EXPR_MAX_VALUES ? REX_NOTHING : rex_regu (w, &operand->value, level);
      if (value == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      values[cnt++] = (uint16_t) value;
    }
  rowset_expr_emit_level (w->e, level);
  memset (&call, 0, sizeof (call));
  call.kind = REX_CALL_FUNCTION;
  call.code = (uint16_t) func->ftype;
  return rowset_expr_emit_call (w->e, &call, domain, domain, values, cnt, 0);
}

/* a constant of the statement that is not NULL */
static int
rex_constant (REX_WALK * w, const REGU_VARIABLE * regu, DB_TYPE type)
{
  const DB_VALUE *value = regu != NULL && regu->type == TYPE_DBVAL ? &regu->value.dbval : NULL;

  return value == NULL || DB_IS_NULL (value) || DB_VALUE_DOMAIN_TYPE (value) != type || regu->domain == NULL
    || TP_DOMAIN_TYPE (regu->domain) != type ? REX_NOTHING : rex_leaf (w, regu, regu->domain);
}

/* NEXT_VALUE and CURRENT_VALUE */
static int
rex_serial (REX_WALK * w, const ARITH_TYPE * arith, int level)
{
  const OID *const oid = arith->leftptr != NULL && arith->leftptr->type == TYPE_DBVAL
    ? rex_object (&arith->leftptr->value.dbval) : NULL;
  const int cached_num = rex_constant (w, arith->rightptr, DB_TYPE_INTEGER);
  DB_VALUE value;
  int a, how_many = REX_NOTHING;

  if (oid == NULL || cached_num == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  db_make_oid (&value, oid);
  a = rowset_expr_emit_literal (w->e, &value, &tp_Oid_domain);
  if (arith->opcode == T_CURRENT_VALUE)
    {
      return rowset_expr_emit_read (w->e, REX_CURRENT_VALUE, arith->domain, a, cached_num, REX_NOTHING, 0, false);
    }
  if (arith->thirdptr == NULL || arith->thirdptr->domain == NULL
      || TP_DOMAIN_TYPE (arith->thirdptr->domain) != DB_TYPE_INTEGER)
    {
      return REX_NOTHING;
    }
  how_many = rex_regu (w, arith->thirdptr, level + 1);
  rowset_expr_emit_level (w->e, level);
  return how_many == REX_NOTHING ? REX_NOTHING
    : rowset_expr_emit_read (w->e, REX_NEXT_VALUE, arith->domain, a, cached_num, how_many, 0, false);
}

/* @name := value, whose value is the one assigned, and @name */
static int
rex_variable (REX_WALK * w, const ARITH_TYPE * arith, int level)
{
  const bool assigns = arith->opcode == T_DEFINE_VARIABLE;
  const int name = rex_constant (w, assigns ? arith->leftptr : arith->rightptr, DB_TYPE_CHAR);
  const DB_TYPE type = TP_DOMAIN_TYPE (arith->domain);
  int value;

  if (name == REX_NOTHING || type == DB_TYPE_NULL || !domain_fixes_values (arith->domain))
    {
      return REX_NOTHING;
    }
  if (!assigns)
    {
      /* a fixed-length string is read with the length of its domain: the value must be the one the compiler saw */
      return type == DB_TYPE_CHAR && arith->domain->precision != TP_FLOATING_PRECISION_VALUE
	&& !w->source->session_is_fixed ? REX_NOTHING
	: rowset_expr_emit_read (w->e, REX_GET_VARIABLE, arith->domain, name, REX_NOTHING, REX_NOTHING, 0,
				 w->source->session_is_fixed);
    }
  if (arith->rightptr == NULL || arith->rightptr->domain == NULL || TP_DOMAIN_TYPE (arith->rightptr->domain) != type
      || (TP_IS_CHAR_TYPE (type)
	  && TP_DOMAIN_COLLATION (arith->rightptr->domain) != TP_DOMAIN_COLLATION (arith->domain)))
    {
      return REX_NOTHING;
    }
  value = rex_regu (w, arith->rightptr, level + 1);
  rowset_expr_emit_level (w->e, level);
  return value == REX_NOTHING ? REX_NOTHING
    : rowset_expr_emit_read (w->e, REX_SET_VARIABLE, arith->domain, name, value, REX_NOTHING, 0, false);
}

/* RAND, DRAND, RANDOM and DRANDOM: the third operand says whether the seed can change from row to row
 * (pt_make_regu_rand ()) */
static int
rex_rand (REX_WALK * w, const ARITH_TYPE * arith, int level)
{
  const REGU_VARIABLE *const seed = arith->rightptr, *const reseeds = arith->thirdptr;
  const bool one_value = arith->opcode == T_RAND || arith->opcode == T_DRAND;
  const DB_TYPE type = TP_DOMAIN_TYPE (arith->domain);
  bool sequence;
  int a;

  if (seed == NULL || type != (arith->opcode == T_RAND || arith->opcode == T_RANDOM ? DB_TYPE_INTEGER : DB_TYPE_DOUBLE))
    {
      return REX_NOTHING;
    }
  if (seed->type == TYPE_DBVAL && DB_IS_NULL (&seed->value.dbval))
    {
      return rowset_expr_emit_read (w->e, one_value ? REX_RAND_ONCE : REX_RAND, arith->domain, REX_NOTHING,
				    REX_NOTHING, REX_NOTHING, 0, one_value);
    }
  if (reseeds == NULL || reseeds->type != TYPE_DBVAL || seed->domain == NULL
      || TP_DOMAIN_TYPE (seed->domain) != DB_TYPE_INTEGER)
    {
      return REX_NOTHING;
    }
  sequence = DB_IS_NULL (&reseeds->value.dbval) || db_get_int (&reseeds->value.dbval) == 0;
  a = rex_regu (w, seed, level + 1);
  rowset_expr_emit_level (w->e, level);
  return a == REX_NOTHING ? REX_NOTHING
    : rowset_expr_emit_read (w->e, sequence ? REX_RAND_SEQUENCE : REX_RAND, arith->domain, a, REX_NOTHING,
			     REX_NOTHING, one_value ? REX_FLAG_NULL_IS_RAND : 0, false);
}

/* + - * / have steps for the type. The result of arithmetic with a NUMERIC has the scale of its value, so its domain says none */
static bool
rex_is_number (const TP_DOMAIN * domain)
{
  return rowset_expr_type_is_number (TP_DOMAIN_TYPE (domain)) || TP_DOMAIN_TYPE (domain) == DB_TYPE_NUMERIC;
}

static int
rex_arith (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain, int level)
{
  const ARITH_TYPE *const arith = regu->value.arithptr;
  const TP_DOMAIN *left, *right;
  DOMAIN_OPERAND_COERCION coercion;
  DB_TYPE divisor;
  ROWSET_EXPR_OP op;
  int a, b, bits, value;

  if (arith->domain == NULL)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, level);
  if (arith->fails != NO_ERROR
      || (TP_DOMAIN_TYPE (domain) == DB_TYPE_NULL && arith_op_program (arith->opcode) == ARITH_PROGRAM_BODY))
    {
      return arith_op_program (arith->opcode) == ARITH_PROGRAM_BODY ? rex_operator (w, regu, domain,
										    level) : REX_NOTHING;
    }
  switch (arith->opcode)
    {
    case T_CASE:
    case T_DECODE:
    case T_IF:
      return rex_case (w, arith, domain, level);
    case T_NVL:
    case T_IFNULL:
    case T_COALESCE:
    case T_NVL2:
      return rex_nvl (w, arith, domain, level);
    case T_ISNULL:
      value = rex_regu (w, arith->rightptr, level + 1);
      rowset_expr_emit_level (w->e, level);
      bits = value == REX_NOTHING ? REX_NOTHING : rowset_expr_emit_is_null (w->e, value);
      value = rowset_expr_emit_boolean (w->e, bits, domain);
      rowset_expr_emit_free_bits (w->e, bits);
      return value;
    case T_PRIOR:		/* what it reads is the row before in the CONNECT BY, which who runs that puts there */
    case T_DEFAULT:
      return arith->rightptr != NULL && arith->rightptr->domain != NULL
	&& rex_same_values (rex_domain (arith->rightptr), domain) ? rex_regu (w, arith->rightptr,
									      level + 1) : REX_NOTHING;
    case T_PREDICATE:
      bits = rex_pred (w, arith->pred, level + 1);
      rowset_expr_emit_level (w->e, level);
      value = rowset_expr_emit_boolean (w->e, bits, arith->domain);
      rowset_expr_emit_free_bits (w->e, bits);
      return value;
    case T_CAST:
    case T_CAST_NOFAIL:
    case T_CAST_WRAP:
      if (arith->rightptr == NULL || arith->rightptr->domain == NULL)
	{
	  return REX_NOTHING;
	}
      value = rex_regu (w, arith->rightptr, level + 1);
      rowset_expr_emit_level (w->e, level);
      if (rex_is_number_cast (regu))
	{
	  return rex_to_numbers (w, value);
	}
      /* COLLATE: rex_regu () gives the value its collation. Most casts are those of the parser, to one type for an operator */
      return value == REX_NOTHING || (regu->flags & REGU_VARIABLE_APPLY_COLLATION)
	|| rex_converts_nothing (rex_domain (arith->rightptr), arith->domain) ? value
	: rowset_expr_widens (TP_DOMAIN_TYPE (arith->rightptr->domain), TP_DOMAIN_TYPE (arith->domain))
	? rex_widen (w, value, arith->domain)
	: rowset_expr_emit_cast (w->e, REX_CALL_CAST, arith->opcode == T_CAST_NOFAIL ? REX_CAST_NULL
				 : (arith->opcode == T_CAST_WRAP && (regu->flags & REGU_VARIABLE_STRICT_TYPE_CAST))
				 ? REX_CAST_PLAIN : REX_CAST_FORCE, arith->domain, value);
    case T_NEXT_VALUE:
    case T_CURRENT_VALUE:
      return rex_serial (w, arith, level);
    case T_DEFINE_VARIABLE:
    case T_EVALUATE_VARIABLE:
      return rex_variable (w, arith, level);
    case T_ROW_COUNT:
      return rowset_expr_emit_read (w->e, REX_ROW_COUNT, arith->domain, REX_NOTHING, REX_NOTHING, REX_NOTHING, 0,
				    w->source->session_is_fixed);
    case T_LAST_INSERT_ID:
      return rowset_expr_emit_read (w->e, REX_LAST_INSERT_ID, arith->domain, REX_NOTHING, REX_NOTHING, REX_NOTHING, 0,
				    w->source->session_is_fixed);
    case T_RAND:
    case T_DRAND:
    case T_RANDOM:
    case T_DRANDOM:
      return rex_rand (w, arith, level);
    case T_SYS_GUID:
      return rowset_expr_emit_read (w->e, REX_SYS_GUID, arith->domain, REX_NOTHING, REX_NOTHING, REX_NOTHING, 0, false);
    case T_BIT_TO_BFILE:
    case T_CHAR_TO_CFILE:
    case T_BLOB_TO_BFILE:
    case T_CLOB_TO_CFILE:
      if (arith->leftptr == NULL || arith->leftptr->domain == NULL
	  || !rowset_expr_makes_file (TP_DOMAIN_TYPE (arith->leftptr->domain), TP_DOMAIN_TYPE (arith->domain)))
	{
	  return REX_NOTHING;
	}
      value = rex_regu (w, arith->leftptr, level + 1);
      rowset_expr_emit_level (w->e, level);
      return value == REX_NOTHING ? REX_NOTHING
	: rowset_expr_emit_read (w->e, REX_MAKE_FILE, arith->domain, value, REX_NOTHING, REX_NOTHING, 0, false);
    case T_ADD:
      op = REX_ADD;
      break;
    case T_SUB:
      op = REX_SUB;
      break;
    case T_MUL:
      op = REX_MUL;
      break;
    case T_DIV:
      op = REX_DIV;
      break;
    default:
      return arith_op_program (arith->opcode) == ARITH_PROGRAM_BODY ? rex_operator (w, regu, domain,
										    level) : REX_NOTHING;
    }

  if (arith->leftptr == NULL || arith->rightptr == NULL || arith->leftptr->domain == NULL
      || arith->rightptr->domain == NULL)
    {
      return REX_NOTHING;
    }
  left = arith->leftptr->domain;
  right = arith->rightptr->domain;
  if (!rex_is_number (left) || !rex_is_number (right) || (regu->flags & REGU_VARIABLE_LIMIT_SUM))
    {
      return rex_operator (w, regu, domain, level);
    }
  {
    const DOMAIN_OPERAND operands[2] = {
      {left, TP_DOMAIN_TYPE (left), -1, false}, {right, TP_DOMAIN_TYPE (right), -1, false}
    };

    domain_resolve_operand_coercion (arith->opcode, operands, &coercion);
  }
  if (coercion.arith.kind != DOMAIN_ARITH_NUMBER || coercion.arith.type != TP_DOMAIN_TYPE (arith->domain)
      || !rex_is_number (arith->domain) || coercion.conv[0] != NULL || coercion.conv[1] != NULL)
    {
      return rex_operator (w, regu, domain, level);
    }
  divisor = TP_DOMAIN_TYPE (right);
  if (op == REX_DIV && coercion.arith.type == DB_TYPE_DOUBLE && divisor != DB_TYPE_DOUBLE && divisor != DB_TYPE_FLOAT)
    {
      /* qdata_number_operator () does not look at the overflow of such a quotient */
      return rex_operator (w, regu, domain, level);
    }

  if (coercion.arith.type == DB_TYPE_NUMERIC)
    {
      a = rex_number (w, arith->leftptr, level + 1);
      rowset_expr_emit_level (w->e, level);
    }
  else
    {
      a = rex_regu (w, arith->leftptr, level + 1);
      rowset_expr_emit_level (w->e, level);
      a = rex_widen (w, a, arith->domain);
    }
  b = rex_right (w, arith->leftptr, a, arith->rightptr, arith->domain, level + 1, level, false);
  return b == REX_NOTHING ? REX_NOTHING : rowset_expr_emit_op (w->e, op, arith->domain, a, b);
}

/* AND, OR: a chain to the right, as eval_pred () walks it. Each term is for the rows the ones before did not decide.
 * shortcut: the levels are those of a chain without UNKNOWN; after one the row path is a level deeper, so at the very limit
 * of max_recursion_sql_depth it fails and this does not */
static int
rex_logic (REX_WALK * w, const PRED_EXPR * pr, int level)
{
  const BOOL_OP bool_op = pr->pe.m_pred.bool_op;
  const ROWSET_EXPR_OP rows = bool_op == B_AND ? REX_ROWS_NOT_FALSE : REX_ROWS_NOT_TRUE;
  const int bits = rex_pred (w, pr->pe.m_pred.lhs, level + 1);
  int blocks = 0, other;
  bool more = true;

  if (bits == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  while (more)
    {
      pr = pr->pe.m_pred.rhs;
      more = pr != NULL && pr->type == T_PRED && pr->pe.m_pred.bool_op == bool_op;
      rowset_expr_emit_level (w->e, level);
      rowset_expr_emit_begin (w->e, rows, bits);
      blocks++;
      other = rex_pred (w, more ? pr->pe.m_pred.lhs : pr, level + 1);
      if (other == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      rowset_expr_emit_level (w->e, level);
      rowset_expr_emit_logic (w->e, bool_op == B_AND ? REX_AND : REX_OR, bits, other);
      rowset_expr_emit_free_bits (w->e, other);
    }
  for (; blocks > 0; blocks--)
    {
      rowset_expr_emit_end (w->e, REX_NOTHING);
    }
  return bits;
}

/* XOR: both sides for every row, also after an error of the left one (rowset_expr_plan.h) */
static int
rex_xor (REX_WALK * w, const PRED_EXPR * pr, int level)
{
  const PRED_EXPR *const side[2] = { pr->pe.m_pred.lhs, pr->pe.m_pred.rhs };
  const ROWSET_EXPR_OP rows[2] = { REX_ROWS_ALL, REX_ROWS_AGAIN };
  const int kept = rowset_expr_emit_bits (w->e);
  int bits[2], i;

  for (i = 0; i < 2; i++)
    {
      rowset_expr_emit_level (w->e, level);
      rowset_expr_emit_begin (w->e, rows[i], kept);
      bits[i] = rex_pred (w, side[i], level + 1);
      if (bits[i] == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      rowset_expr_emit_end (w->e, REX_NOTHING);
    }
  rowset_expr_emit_level (w->e, level);
  rowset_expr_emit_logic (w->e, REX_XOR, bits[0], bits[1]);
  rowset_expr_emit_free_bits (w->e, bits[1]);
  rowset_expr_emit_free_bits (w->e, kept);
  return bits[0];
}

/* IS [NOT] TRUE, FALSE and UNKNOWN: the parser makes 1 = 1, 0 = 1 and NULL = 1 of these words (pt_make_pred_term_is ()) */
static int
rex_is (REX_WALK * w, const PRED_EXPR * pr, int level)
{
  const PRED_EXPR *const rhs = pr->pe.m_pred.rhs;
  const COMP_EVAL_TERM *const word = rhs != NULL && rhs->type == T_EVAL_TERM
    && rhs->pe.m_eval_term.et_type == T_COMP_EVAL_TERM ? &rhs->pe.m_eval_term.et.et_comp : NULL;
  const DB_VALUE *a, *b;
  DB_LOGICAL what = V_UNKNOWN;
  int bits;

  if (word == NULL || word->rel_op != R_EQ || word->lhs == NULL || word->rhs == NULL || word->lhs->type != TYPE_DBVAL
      || word->rhs->type != TYPE_DBVAL)
    {
      return REX_NOTHING;
    }
  a = &word->lhs->value.dbval;
  b = &word->rhs->value.dbval;
  if (!DB_IS_NULL (a) && !DB_IS_NULL (b))
    {
      if (DB_VALUE_DOMAIN_TYPE (a) != DB_TYPE_INTEGER || DB_VALUE_DOMAIN_TYPE (b) != DB_TYPE_INTEGER)
	{
	  return REX_NOTHING;
	}
      what = db_get_int (a) == db_get_int (b) ? V_TRUE : V_FALSE;
    }
  bits = rex_pred (w, pr->pe.m_pred.lhs, level + 1);
  if (bits == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, level);
  rowset_expr_emit_is (w->e, bits, what);
  if (pr->pe.m_pred.bool_op == B_IS_NOT)
    {
      rowset_expr_emit_logic (w->e, REX_NOT, bits, REX_NOTHING);
    }
  return bits;
}

/* a op b for two values; two numbers of different types are compared in the type the row path converts them into */
static int
rex_comparison (REX_WALK * w, const COMP_EVAL_TERM * term, int level)
{
  const bool nulls_compare = term->rel_op == R_EQ_TORDER || term->rel_op == R_NULLSAFE_EQ;
  const bool untyped[2] = { rex_is_untyped_null (term->lhs), rex_is_untyped_null (term->rhs) };
  const TP_DOMAIN *domain[2];
  TP_DOMAIN *common = NULL, *target = NULL;
  DOMAIN_COMPARE decided;
  ROWSET_EXPR_COMPARE compare;
  bool by_type, typed = false, numeric = false;	/* numeric: compared as numbers (rowset_numeric.h) */
  int a, b, side;

  if (term->lhs == NULL || term->rhs == NULL || term->lhs->domain == NULL || term->rhs->domain == NULL)
    {
      return REX_NOTHING;
    }
  domain[0] = !untyped[0] ? rex_domain (term->lhs) : !untyped[1] ? rex_domain (term->rhs) : &tp_Integer_domain;
  domain[1] = !untyped[1] ? rex_domain (term->rhs) : domain[0];
  if (domain_decide_comparison (domain, &decided, &by_type) != NO_ERROR)
    {
      er_clear ();		/* the row path decides it again, and has the error then */
      return REX_NOTHING;
    }
  if (!by_type || decided.method == DOMAIN_COMPARE_VALUES)
    {
      return REX_NOTHING;
    }
  /* a NUMERIC with a NUMERIC or an integer: however it is decided, it is the order of the numbers */
  numeric = (TP_DOMAIN_TYPE (domain[0]) == DB_TYPE_NUMERIC
	     && (TP_DOMAIN_TYPE (domain[1]) == DB_TYPE_NUMERIC || rex_is_integer (domain[1])))
    || (TP_DOMAIN_TYPE (domain[1]) == DB_TYPE_NUMERIC && rex_is_integer (domain[0]));
  if (numeric)
    {
      typed = true;
      common = tp_domain_resolve_default (DB_TYPE_NUMERIC);
    }
  else if (decided.method == DOMAIN_COMPARE_DIRECT)
    {
      typed = TP_DOMAIN_TYPE (domain[0]) == TP_DOMAIN_TYPE (domain[1])
	&& rowset_expr_type_has_kernels (TP_DOMAIN_TYPE (domain[0]));
    }
  else if (decided.method == DOMAIN_COMPARE_CONVERT)
    {
      common = (TP_DOMAIN *) decided.target[decided.conv[0] != NULL ? 0 : 1];
      typed = rowset_expr_type_is_number (TP_DOMAIN_TYPE (common));
      for (side = 0; side < 2; side++)
	{
	  typed = typed && (decided.conv[side] != NULL
			    ? rowset_expr_widens (TP_DOMAIN_TYPE (domain[side]), TP_DOMAIN_TYPE (common))
			    : TP_DOMAIN_TYPE (domain[side]) == TP_DOMAIN_TYPE (common));
	}
      common = typed ? common : NULL;
    }

  a = numeric && !untyped[0] ? rex_number (w, term->lhs, level + 1)
    : rex_regu_or_null (w, term->lhs, (TP_DOMAIN *) domain[0], level + 1);
  rowset_expr_emit_level (w->e, level);
  a = numeric ? rex_to_numbers (w, a) : common != NULL ? rex_widen (w, a, common) : a;
  if (untyped[1])
    {
      b = rex_null (w, (TP_DOMAIN *) domain[1]);
      b = numeric ? rex_to_numbers (w, b) : b;
    }
  else
    {
      b = rex_right (w, term->lhs, a, term->rhs, common, level + 1, level, nulls_compare);
    }
  if (b == REX_NOTHING)
    {
      return REX_NOTHING;
    }

  if (typed)
    {
      switch (term->rel_op)
	{
	case R_EQ:
	  return rowset_expr_emit_compare (w->e, REX_EQ, a, b);
	case R_NE:
	  return rowset_expr_emit_compare (w->e, REX_NE, a, b);
	case R_LT:
	  return rowset_expr_emit_compare (w->e, REX_LT, a, b);
	case R_LE:
	  return rowset_expr_emit_compare (w->e, REX_LE, a, b);
	case R_GT:
	  return rowset_expr_emit_compare (w->e, REX_LT, b, a);
	case R_GE:
	  return rowset_expr_emit_compare (w->e, REX_LE, b, a);
	default:
	  return rowset_expr_emit_compare (w->e, REX_NULLSAFE_EQ, a, b);
	}
    }

  memset (&compare, 0, sizeof (compare));
  compare.rel_op = (uint8_t) term->rel_op;
  compare.method = decided.method;
  compare.coercion = decided.coercion;
  compare.first = decided.first;
  compare.source[0] = decided.source[0];
  compare.source[1] = decided.source[1];
  compare.converted_first = decided.converted_first;
  compare.converts = (uint8_t) ((decided.conv[0] != NULL ? 1 : 0) | (decided.conv[1] != NULL ? 2 : 0));
  compare.rank = decided.rank;
  compare.codeset_side = decided.codeset_side;
  compare.collation = decided.collation;
  if (compare.converts != 0)
    {
      target = (TP_DOMAIN *) decided.target[(compare.converts & 1) ? 0 : 1];
    }
  return rowset_expr_emit_compare_by (w->e, &compare, target, a, b);
}

/* SUBSET, SUBSETEQ, SUPERSET and SUPERSETEQ. A NULL without a type comes only from a bind value */
static int
rex_subset (REX_WALK * w, const COMP_EVAL_TERM * term, int level)
{
  int a, b;

  if (rex_domain (term->lhs) == NULL || rex_domain (term->rhs) == NULL
      || !TP_IS_SET_TYPE (TP_DOMAIN_TYPE (term->lhs->domain)) || !TP_IS_SET_TYPE (TP_DOMAIN_TYPE (term->rhs->domain)))
    {
      return REX_NOTHING;
    }
  a = rex_regu (w, term->lhs, level + 1);
  b = rex_right (w, term->lhs, a, term->rhs, NULL, level + 1, level, false);
  return b == REX_NOTHING ? REX_NOTHING : rowset_expr_emit_test_of (w->e, REX_SUBSET, a, b, term->rel_op, 0);
}

/* a op SOME (collection), and a op ALL (collection) as NOT (a the_other_op SOME (collection)), which is how the row path
 * evaluates it (eval_all_eval ()). The collection comes first: without an element the value is not computed */
static int
rex_some (REX_WALK * w, const ALSM_EVAL_TERM * term, int level)
{
  const REGU_VARIABLE *const elem = term->elem, *const set = term->elemset;
  TP_DOMAIN *const domain = rex_domain (set);
  ROWSET_EXPR_COMPARE compare;
  REL_OP op = term->rel_op;
  bool block;
  int a, b, bits;

  if (elem == NULL || domain == NULL || set->type == TYPE_LIST_ID)
    {
      return REX_NOTHING;
    }
  if (term->eq_flag == F_ALL)
    {
      switch (op)
	{
	case R_EQ:
	  op = R_NE;
	  break;
	case R_NE:
	  op = R_EQ;
	  break;
	case R_LT:
	  op = R_GE;
	  break;
	case R_LE:
	  op = R_GT;
	  break;
	case R_GT:
	  op = R_LE;
	  break;
	case R_GE:
	  op = R_LT;
	  break;
	default:
	  return REX_NOTHING;
	}
    }
  if (op < R_EQ || op > R_LE)
    {
      return REX_NOTHING;
    }

  if (!TP_IS_SET_TYPE (TP_DOMAIN_TYPE (domain)))
    {
      return REX_NOTHING;
    }
  else if (set->type == TYPE_FUNC && (set->flags & REX_REGU_NOT_NATIVE) == 0
	   && (set->original_domain == NULL || set->original_domain == set->domain))
    {
      b = rex_collection (w, set, domain, level + 1, false);
    }
  else
    {
      b = rex_regu (w, set, level + 1);
    }
  if (b == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, level);
  block = rex_is_computed (elem);
  if (block)
    {
      rowset_expr_emit_begin (w->e, REX_ROWS_ELEMENTS, b);
    }
  a = rex_regu_or_null (w, elem, &tp_Integer_domain, level + 1);
  if (a == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, level);
  if (block)
    {
      rowset_expr_emit_end (w->e, a);
    }
  memset (&compare, 0, sizeof (compare));
  compare.rel_op = (uint8_t) (R_EQ_SOME + (op - R_EQ));
  bits = rowset_expr_emit_compare_by (w->e, &compare, NULL, a, b);
  if (term->eq_flag == F_ALL && bits != REX_NOTHING)
    {
      rowset_expr_emit_logic (w->e, REX_NOT, bits, REX_NOTHING);
    }
  return bits;
}

/* a string and the pattern it is matched with, for the rows whose string is not NULL; false when one is not native */
static bool
rex_strings (REX_WALK * w, const REGU_VARIABLE * src, const REGU_VARIABLE * pattern, int level, int *a, int *b)
{
  if (src == NULL || pattern == NULL)
    {
      return false;
    }
  *a = rex_regu_or_null (w, src, &tp_String_domain, level + 1);
  *b = rex_is_untyped_null (pattern) ? rex_null (w, &tp_String_domain)
    : rex_right (w, src, *a, pattern, NULL, level + 1, level, false);
  rowset_expr_emit_level (w->e, level);
  return *a != REX_NOTHING && *b != REX_NOTHING;
}

static int
rex_like (REX_WALK * w, const LIKE_EVAL_TERM * term, int level)
{
  const REGU_VARIABLE *const escape = term->esc_char;
  int a, b, c = REX_NOTHING;

  if (escape != NULL && escape->type != TYPE_DBVAL && escape->type != TYPE_POS_VALUE)
    {
      return REX_NOTHING;
    }
  if (!rex_strings (w, term->src, term->pattern, level, &a, &b))
    {
      return REX_NOTHING;
    }
  if (escape != NULL)
    {
      c = rex_regu_or_null (w, escape, &tp_String_domain, level + 1);
      if (c == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
    }
  return rowset_expr_emit_like (w->e, a, b, c);
}

static int
rex_rlike (REX_WALK * w, const RLIKE_EVAL_TERM * term, int level)
{
  const DB_VALUE *const is_case = term->case_sensitive != NULL && term->case_sensitive->type == TYPE_DBVAL
    ? &term->case_sensitive->value.dbval : NULL;
  int a, b;

  if (is_case == NULL || DB_IS_NULL (is_case) || DB_VALUE_DOMAIN_TYPE (is_case) != DB_TYPE_INTEGER)
    {
      return REX_NOTHING;
    }
  if (!rex_strings (w, term->src, term->pattern, level, &a, &b))
    {
      return REX_NOTHING;
    }
  return rowset_expr_emit_test_of (w->e, REX_RLIKE, a, b, 0, db_get_int (is_case) != 0 ? REX_FLAG_CASE : 0);
}

/* the bits of a condition, as eval_pred () gives them */
static int
rex_pred (REX_WALK * w, const PRED_EXPR * pr, int level)
{
  const COMP_EVAL_TERM *term;
  int bits, a;

  if (pr == NULL)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, level);
  switch (pr->type)
    {
    case T_PRED:
      switch (pr->pe.m_pred.bool_op)
	{
	case B_AND:
	case B_OR:
	  return rex_logic (w, pr, level);
	case B_XOR:
	  return rex_xor (w, pr, level);
	case B_IS:
	case B_IS_NOT:
	  return rex_is (w, pr, level);
	default:
	  return REX_NOTHING;
	}

    case T_NOT_TERM:
      bits = rex_pred (w, pr->pe.m_not_term, level + 1);
      rowset_expr_emit_level (w->e, level);
      if (bits != REX_NOTHING)
	{
	  rowset_expr_emit_logic (w->e, REX_NOT, bits, REX_NOTHING);
	}
      return bits;

    case T_EVAL_TERM:
      switch (pr->pe.m_eval_term.et_type)
	{
	case T_ALSM_EVAL_TERM:
	  return rex_some (w, &pr->pe.m_eval_term.et.et_alsm, level);
	case T_LIKE_EVAL_TERM:
	  return rex_like (w, &pr->pe.m_eval_term.et.et_like, level);
	case T_RLIKE_EVAL_TERM:
	  return rex_rlike (w, &pr->pe.m_eval_term.et.et_rlike, level);
	case T_COMP_EVAL_TERM:
	  break;
	default:
	  return REX_NOTHING;
	}
      term = &pr->pe.m_eval_term.et.et_comp;
      switch (term->rel_op)
	{
	case R_NULL:
	case R_EXISTS:
	  if (rex_domain (term->lhs) == NULL || term->lhs->type == TYPE_LIST_ID)
	    {
	      return REX_NOTHING;
	    }
	  a = rex_regu_or_null (w, term->lhs, term->rel_op == R_NULL ? &tp_Integer_domain : &tp_Set_domain, level + 1);
	  rowset_expr_emit_level (w->e, level);
	  if (term->rel_op == R_NULL)
	    {
	      /* an object that was deleted is NULL too */
	      return rowset_expr_emit_test_of (w->e, rowset_expr_emit_type (w->e, a) == DB_TYPE_OID ? REX_IS_NULL_OBJECT
					       : REX_IS_NULL, a, REX_NOTHING, 0, 0);
	    }
	  return !TP_IS_SET_TYPE (rowset_expr_emit_type (w->e, a)) ? REX_NOTHING
	    : rowset_expr_emit_test_of (w->e, REX_EXISTS, a, REX_NOTHING, 0, 0);
	case R_SUBSET:
	case R_SUBSETEQ:
	case R_SUPERSET:
	case R_SUPERSETEQ:
	  return rex_subset (w, term, level);
	case R_EQ:
	case R_NE:
	case R_LT:
	case R_LE:
	case R_GT:
	case R_GE:
	case R_EQ_TORDER:
	case R_NULLSAFE_EQ:
	  return rex_comparison (w, term, level);
	default:
	  return REX_NOTHING;
	}

    default:
      return REX_NOTHING;
    }
}

/* the condition of the rowset. The terms of an AND at its top take their rows out of the rowset one after the other, so what
 * follows decodes and computes nothing for them */
static void
rex_where (REX_WALK * w, const PRED_EXPR * pr)
{
  const bool is_and = pr->type == T_PRED && pr->pe.m_pred.bool_op == B_AND;
  int unknown_so_far = REX_NOTHING, bits;
  bool last;

  do
    {
      last = !(pr->type == T_PRED && pr->pe.m_pred.bool_op == B_AND);
      bits = rex_pred (w, last ? pr : pr->pe.m_pred.lhs, is_and ? 2 : 1);
      if (bits == REX_NOTHING)
	{
	  rowset_expr_emit_filter (w->e, REX_NOTHING, &unknown_so_far, last);	/* the program fails */
	  return;
	}
      rowset_expr_emit_level (w->e, 1);
      rowset_expr_emit_filter (w->e, bits, &unknown_so_far, last);
      rowset_expr_emit_free_bits (w->e, bits);
      pr = last ? pr : pr->pe.m_pred.rhs;
    }
  while (!last && !rowset_expr_emit_failed (w->e));
}

/* the condition in the two modes in which other rows stay than those that pass */
static void
rex_where_other (REX_WALK * w)
{
  const bool all_stay = w->source->stay == REX_STAY_ALL;
  const int bits = rex_pred (w, w->source->where, 1);
  int unknown_so_far = REX_NOTHING;

  rowset_expr_emit_level (w->e, 1);
  if (all_stay)
    {
      (void) rowset_expr_emit_to_column (w->e, rowset_expr_emit_boolean (w->e, bits, &tp_Integer_domain),
					 w->source->result_col, &tp_Integer_domain);
    }
  else
    {
      rowset_expr_emit_logic (w->e, REX_NOT, bits, REX_NOTHING);
      rowset_expr_emit_filter (w->e, bits, &unknown_so_far, true);
    }
  rowset_expr_emit_free_bits (w->e, bits);
}

/*
 * rowset_expr_compile () - write the program of a node's condition and expressions into a plan
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 *   source(in): the condition, the expressions, and where their leaves are
 *   builder(in/out): the node is added next; it is as it was when the program is not native
 *   native(out): false when the expressions need what this engine does not have: the legacy executor runs the statement
 *   index(out): the number of the program in the plan, for the spec of the node
 */
int
rowset_expr_compile (const ROWSET_EXPR_SOURCE * source, XASL_BLOB_BUILDER * builder, bool * native, uint32_t * index)
{
  REX_WALK w = { source, rowset_expr_emit_new (source->rowset), false };
  int error = NO_ERROR, i, value;

  *native = false;
  *index = 0;
  assert (source->where != NULL || source->value_cnt > 0);
  if (w.e == NULL)
    {
      ASSERT_ERROR_AND_SET (error);
      return error;
    }
  if (source->where != NULL && source->stay == REX_STAY_TRUE)
    {
      rex_where (&w, source->where);
    }
  else if (source->where != NULL)
    {
      rex_where_other (&w);
    }
  for (i = 0; i < source->value_cnt && !rowset_expr_emit_failed (w.e); i++)
    {
      const REGU_VARIABLE *const regu = source->values[i];

      value = rex_regu (&w, regu, 1);
      rowset_expr_emit_level (w.e, 1);
      (void) rowset_expr_emit_to_column (w.e, value, source->value_cols[i], value == REX_NOTHING ? NULL : regu->domain);
    }
  if (!rowset_expr_emit_failed (w.e))
    {
      error = rowset_expr_emit_write (w.e, builder, index);
      *native = error == NO_ERROR;
    }
  rowset_expr_emit_clear (w.e);
  return error;
}
