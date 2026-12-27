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
#include <string.h>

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

/* an expression whose value is not that of its node alone */
#define REX_REGU_NOT_NATIVE \
  (REGU_VARIABLE_FIELD_COMPARE | REGU_VARIABLE_FIELD_NESTED | REGU_VARIABLE_APPLY_COLLATION \
   | REGU_VARIABLE_ANALYTIC_WINDOW | REGU_VARIABLE_KEY_LIMIT_ARITH | REGU_VARIABLE_KEY_LIMIT_EXCLUSIVE \
   | REGU_VARIABLE_LIMIT_SUM | REGU_VARIABLE_INTERNAL_LOB_STREAM)

typedef struct rex_walk
{
  const ROWSET_EXPR_SOURCE *source;
  ROWSET_EXPR_EMIT *e;
} REX_WALK;

static int rex_regu (REX_WALK * w, const REGU_VARIABLE * regu, int level);
static int rex_leaf (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain);
static int rex_arith (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_case (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_constant (REX_WALK * w, const REGU_VARIABLE * regu, DB_TYPE type);
static int rex_serial (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_variable (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_rand (REX_WALK * w, const ARITH_TYPE * arith, int level);
static int rex_widen (REX_WALK * w, int value, TP_DOMAIN * domain);
static int rex_widen_other (REX_WALK * w, int value, TP_DOMAIN * domain);
static int rex_right (REX_WALK * w, const REGU_VARIABLE * left, int left_value, const REGU_VARIABLE * regu,
		      TP_DOMAIN * domain, int level, int node_level, bool after_null);
static bool rex_same_values (const TP_DOMAIN * from, const TP_DOMAIN * to);
static int rex_pred (REX_WALK * w, const PRED_EXPR * pr, int level);
static int rex_logic (REX_WALK * w, const PRED_EXPR * pr, int level);
static int rex_comparison (REX_WALK * w, const COMP_EVAL_TERM * term, int level);
static void rex_where (REX_WALK * w, const PRED_EXPR * pr);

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

/* ... a value of its type but of another domain is not itself */
static int
rex_widen_other (REX_WALK * w, int value, TP_DOMAIN * domain)
{
  return rowset_expr_emit_type (w->e, value) == TP_DOMAIN_TYPE (domain) ? REX_NOTHING : rex_widen (w, value, domain);
}

static int
rex_leaf (REX_WALK * w, const REGU_VARIABLE * regu, TP_DOMAIN * domain)
{
  ROWSET_EXPR_COLUMN column = { false, false, 0, 0 };

  switch (regu->type)
    {
    case TYPE_DBVAL:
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

/* the value of an expression, as fetch_peek_dbval () gives it; level is the one an operator of it has */
static int
rex_regu (REX_WALK * w, const REGU_VARIABLE * regu, int level)
{
  const bool converts = regu != NULL && regu->original_domain != NULL && regu->original_domain != regu->domain;
  TP_DOMAIN *domain;
  int value;

  if (regu == NULL || regu->xasl != NULL || (regu->flags & REX_REGU_NOT_NATIVE) != 0)
    {
      return REX_NOTHING;
    }
  domain = converts ? regu->original_domain : regu->domain;
  if (domain == NULL || TP_DOMAIN_TYPE (domain) == DB_TYPE_NULL || TP_DOMAIN_TYPE (domain) == DB_TYPE_OBJECT
      || !domain_fixes_values (domain))
    {
      return REX_NOTHING;
    }
  if (regu->type == TYPE_INARITH || regu->type == TYPE_OUTARITH)
    {
      value = rex_arith (w, regu->value.arithptr, level);
      rowset_expr_emit_level (w->e, level);
    }
  else
    {
      value = rex_leaf (w, regu, domain);
    }
  return converts ? rex_widen (w, value, regu->domain) : value;
}

/*
 * rex_right () - the right operand of an operator, for the rows whose left one is not NULL: only they compute it, so only
 *		  they can fail in it
 *   left(in), left_value(in): the left operand
 *   domain(in): the type the operator reads it in, or NULL for its own
 *   level(in), node_level(in): of the operand and of the operator
 *   after_null(in): the operator computes it after a NULL too
 *
 * A column and its conversion cannot fail, so they need no block.
 */
static int
rex_right (REX_WALK * w, const REGU_VARIABLE * left, int left_value, const REGU_VARIABLE * regu, TP_DOMAIN * domain,
	   int level, int node_level, bool after_null)
{
  const bool computes = regu != NULL && (regu->type == TYPE_INARITH || regu->type == TYPE_OUTARITH);
  const bool block = computes && !after_null && !(left->type == TYPE_DBVAL && !DB_IS_NULL (&left->value.dbval));
  int value;

  if (left_value == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, node_level);
  if (block)
    {
      rowset_expr_emit_begin (w->e, REX_ROWS_NOT_NULL, left_value);
    }
  value = rex_regu (w, regu, level);
  rowset_expr_emit_level (w->e, node_level);
  if (domain != NULL)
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
      return rowset_col_fmt_of_type (type, &elem_size) == RCOL_FMT_FIXED;
    }
}

/* CASE, DECODE and IF: the value of the branch each row takes, UNKNOWN takes the second one.
 * shortcut: one that occurs twice is computed twice, for its value has several steps; share it when a plan shows the cost */
static int
rex_case (REX_WALK * w, const ARITH_TYPE * arith, int level)
{
  const REGU_VARIABLE *const branch[2] = { arith->leftptr, arith->rightptr };
  const ROWSET_EXPR_OP rows[2] = { REX_ROWS_TRUE, REX_ROWS_NOT_TRUE };
  const int result = rowset_expr_emit_case (w->e, arith->domain);
  const int bits = result == REX_NOTHING ? REX_NOTHING : rex_pred (w, arith->pred, level + 1);
  int i, value;

  if (bits == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  for (i = 0; i < 2; i++)
    {
      if (branch[i] == NULL)
	{
	  return REX_NOTHING;
	}
      if (branch[i]->type == TYPE_DBVAL && DB_IS_NULL (&branch[i]->value.dbval))
	{
	  continue;		/* it is NULL already */
	}
      rowset_expr_emit_level (w->e, level);
      rowset_expr_emit_begin (w->e, rows[i], bits);
      value = rex_regu (w, branch[i], level + 1);
      rowset_expr_emit_level (w->e, level);
      if (value == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      if (TP_DOMAIN_TYPE (branch[i]->domain) != TP_DOMAIN_TYPE (arith->domain))
	{
	  value = rex_widen (w, value, arith->domain);
	}
      else if (!rex_same_values (branch[i]->domain, arith->domain))
	{
	  return REX_NOTHING;
	}
      if (rowset_expr_emit_copy (w->e, result, value) == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      rowset_expr_emit_end (w->e, REX_NOTHING);
    }
  rowset_expr_emit_free_bits (w->e, bits);
  return result;
}

/* a constant of the statement that is not NULL */
static int
rex_constant (REX_WALK * w, const REGU_VARIABLE * regu, DB_TYPE type)
{
  const DB_VALUE *value = regu != NULL && regu->type == TYPE_DBVAL ? &regu->value.dbval : NULL;

  return value == NULL || DB_IS_NULL (value) || DB_VALUE_DOMAIN_TYPE (value) != type || regu->domain == NULL
    || TP_DOMAIN_TYPE (regu->domain) != type ? REX_NOTHING : rex_leaf (w, regu, regu->domain);
}

/* NEXT_VALUE and CURRENT_VALUE. The client has the serial as an object, a tree that was unpacked as its OID */
static int
rex_serial (REX_WALK * w, const ARITH_TYPE * arith, int level)
{
  const DB_VALUE *serial = arith->leftptr != NULL && arith->leftptr->type == TYPE_DBVAL
    ? &arith->leftptr->value.dbval : NULL;
  const int cached_num = rex_constant (w, arith->rightptr, DB_TYPE_INTEGER);
  const OID *oid = NULL;
  DB_VALUE value;
  int a, how_many = REX_NOTHING;

  if (serial != NULL && !DB_IS_NULL (serial))
    {
      oid = DB_VALUE_DOMAIN_TYPE (serial) == DB_TYPE_OBJECT ? db_identifier (db_get_object (serial))
	: DB_VALUE_DOMAIN_TYPE (serial) == DB_TYPE_OID ? db_get_oid (serial) : NULL;
    }
  if (oid == NULL || OID_ISNULL (oid) || OID_ISTEMP (oid) || cached_num == REX_NOTHING)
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

static int
rex_arith (REX_WALK * w, const ARITH_TYPE * arith, int level)
{
  const TP_DOMAIN *left, *right;
  DOMAIN_OPERAND_COERCION coercion;
  DB_TYPE divisor;
  ROWSET_EXPR_OP op;
  int a, b, bits, value;

  if (arith->fails != NO_ERROR || arith->domain == NULL)
    {
      return REX_NOTHING;
    }
  rowset_expr_emit_level (w->e, level);
  switch (arith->opcode)
    {
    case T_CASE:
    case T_DECODE:
    case T_IF:
      return rex_case (w, arith, level);
    case T_PREDICATE:
      bits = rex_pred (w, arith->pred, level + 1);
      rowset_expr_emit_level (w->e, level);
      value = rowset_expr_emit_boolean (w->e, bits, arith->domain);
      rowset_expr_emit_free_bits (w->e, bits);
      return value;
    case T_CAST:
    case T_CAST_NOFAIL:
    case T_CAST_WRAP:
      /* the parser casts the numbers of an operator to one type */
      if (arith->rightptr == NULL || arith->rightptr->domain == NULL)
	{
	  return REX_NOTHING;
	}
      value = rex_regu (w, arith->rightptr, level + 1);
      rowset_expr_emit_level (w->e, level);
      return rex_same_values (arith->rightptr->domain, arith->domain) ? value : rex_widen_other (w, value,
												 arith->domain);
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
      return REX_NOTHING;
    }

  if (arith->leftptr == NULL || arith->rightptr == NULL || arith->leftptr->domain == NULL
      || arith->rightptr->domain == NULL)
    {
      return REX_NOTHING;
    }
  left = arith->leftptr->domain;
  right = arith->rightptr->domain;
  if (!rowset_expr_type_is_number (TP_DOMAIN_TYPE (left)) || !rowset_expr_type_is_number (TP_DOMAIN_TYPE (right)))
    {
      return REX_NOTHING;
    }
  {
    const DOMAIN_OPERAND operands[2] = {
      {left, TP_DOMAIN_TYPE (left), -1, false}, {right, TP_DOMAIN_TYPE (right), -1, false}
    };

    domain_resolve_operand_coercion (arith->opcode, operands, &coercion);
  }
  if (coercion.arith.kind != DOMAIN_ARITH_NUMBER || coercion.arith.type != TP_DOMAIN_TYPE (arith->domain)
      || !rowset_expr_type_is_number (coercion.arith.type) || coercion.conv[0] != NULL || coercion.conv[1] != NULL)
    {
      return REX_NOTHING;
    }
  divisor = TP_DOMAIN_TYPE (right);
  if (op == REX_DIV && coercion.arith.type == DB_TYPE_DOUBLE && divisor != DB_TYPE_DOUBLE && divisor != DB_TYPE_FLOAT)
    {
      /* qdata_number_operator () does not look at the overflow of such a quotient. The parser casts the divisor to DOUBLE, so
       * no statement is known to come here */
      return REX_NOTHING;
    }

  a = rex_regu (w, arith->leftptr, level + 1);
  rowset_expr_emit_level (w->e, level);
  a = rex_widen (w, a, arith->domain);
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

/* a op b for two values; two numbers of different types are compared in the type the row path converts them into */
static int
rex_comparison (REX_WALK * w, const COMP_EVAL_TERM * term, int level)
{
  const bool nulls_compare = term->rel_op == R_EQ_TORDER || term->rel_op == R_NULLSAFE_EQ;
  const TP_DOMAIN *domain[2];
  TP_DOMAIN *common = NULL, *target = NULL;
  DOMAIN_COMPARE decided;
  ROWSET_EXPR_COMPARE compare;
  bool by_type, typed = false;
  int a, b, side;

  if (term->lhs == NULL || term->rhs == NULL || term->lhs->domain == NULL || term->rhs->domain == NULL)
    {
      return REX_NOTHING;
    }
  domain[0] = term->lhs->domain;
  domain[1] = term->rhs->domain;
  if (domain_decide_comparison (domain, &decided, &by_type) != NO_ERROR)
    {
      er_clear ();		/* the row path decides it again, and has the error then */
      return REX_NOTHING;
    }
  if (!by_type || decided.method == DOMAIN_COMPARE_VALUES || decided.method == DOMAIN_COMPARE_OBJECT)
    {
      return REX_NOTHING;
    }
  if (decided.method == DOMAIN_COMPARE_DIRECT)
    {
      typed = TP_DOMAIN_TYPE (domain[0]) == TP_DOMAIN_TYPE (domain[1])
	&& rowset_expr_type_has_kernels (TP_DOMAIN_TYPE (domain[0]));
    }
  else if (decided.method == DOMAIN_COMPARE_CONVERT)
    {
      common = (TP_DOMAIN *) decided.target[decided.conv[0] != NULL ? 0 : 1];
      typed = true;
      for (side = 0; side < 2; side++)
	{
	  typed = typed && (decided.conv[side] != NULL
			    ? rowset_expr_widens (TP_DOMAIN_TYPE (domain[side]), TP_DOMAIN_TYPE (common))
			    : TP_DOMAIN_TYPE (domain[side]) == TP_DOMAIN_TYPE (common));
	}
      typed = typed && rowset_expr_type_is_number (TP_DOMAIN_TYPE (common));
      common = typed ? common : NULL;
    }

  a = rex_regu (w, term->lhs, level + 1);
  rowset_expr_emit_level (w->e, level);
  a = common != NULL ? rex_widen (w, a, common) : a;
  b = rex_right (w, term->lhs, a, term->rhs, common, level + 1, level, nulls_compare);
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
      return (pr->pe.m_pred.bool_op == B_AND || pr->pe.m_pred.bool_op == B_OR) ? rex_logic (w, pr, level) : REX_NOTHING;

    case T_NOT_TERM:
      bits = rex_pred (w, pr->pe.m_not_term, level + 1);
      rowset_expr_emit_level (w->e, level);
      if (bits != REX_NOTHING)
	{
	  rowset_expr_emit_logic (w->e, REX_NOT, bits, REX_NOTHING);
	}
      return bits;

    case T_EVAL_TERM:
      if (pr->pe.m_eval_term.et_type != T_COMP_EVAL_TERM)
	{
	  return REX_NOTHING;
	}
      term = &pr->pe.m_eval_term.et.et_comp;
      switch (term->rel_op)
	{
	case R_NULL:
	  if (term->lhs == NULL || term->lhs->domain == NULL || TP_DOMAIN_TYPE (term->lhs->domain) == DB_TYPE_OID)
	    {
	      return REX_NOTHING;	/* an object that was deleted is NULL too */
	    }
	  a = rex_regu (w, term->lhs, level + 1);
	  rowset_expr_emit_level (w->e, level);
	  return rowset_expr_emit_is_null (w->e, a);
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
  REX_WALK w = { source, rowset_expr_emit_new (source->rowset) };
  int error = NO_ERROR, i, value;

  *native = false;
  *index = 0;
  assert (source->where != NULL || source->value_cnt > 0);
  if (w.e == NULL)
    {
      ASSERT_ERROR_AND_SET (error);
      return error;
    }
  if (source->where != NULL)
    {
      rex_where (&w, source->where);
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
