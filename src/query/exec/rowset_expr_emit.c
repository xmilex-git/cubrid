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
 * rowset_expr_emit.c - writes a program of a condition and of expressions (CBRD-28933)
 *
 * Values, bits and masks are numbered as they are made. A temporary column is kept from the step that makes it to the last
 * one that reads it; rowset_expr_emit_write () then gives columns of the rowset temps to them, one column to several whose
 * times do not meet, so a long program needs few and they stay in the cache.
 */

#include "rowset_expr_emit.h"

#include <assert.h>
#include <string.h>

#include "arith_op.hpp"
#include "db.h"
#include "dbtype.h"
#include "error_manager.h"
#include "memory_alloc.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "oid.h"
#include "set_object.h"
#include "xasl_rel_op.hpp"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* a block, and the condition of the rowset once a term has made it smaller: the rows of a region are a part of its parent's */
typedef struct rex_region
{
  uint16_t parent;
  uint16_t mask;
} REX_REGION;

typedef struct rex_made
{
  ROWSET_EXPR_VALUE value;
  TP_DOMAIN *domain;
  DB_VALUE literal;		/* what it points at is the caller's, until the program is written */
  bool is_const;		/* the same for all rows of a batch */
  /* the operation it is the result of; op 0 for none that can be found again */
  uint16_t op;
  uint8_t type_id;
  int a;			/* a value; of a REX_CALL and a REX_CAST the number of its call */
  int b;
  uint16_t region;		/* it was made for the rows of this region; REX_COLUMN: decoded for it */
  bool loaded;			/* REX_COLUMN: a REX_LOAD was made */
  uint16_t first_step;
  uint16_t last_step;
} REX_MADE;

#define REX_MAX_OPERANDS 4096	/* of all collections and calls of a program */

struct rowset_expr_emit
{
  bool failed;
  int error;			/* NO_ERROR when it only cannot be made */
  const ROWSET_DESC *rowset;
  uint32_t flags;
  uint8_t level;
  uint8_t max_level;
  uint16_t region;		/* of the moment */
  uint16_t region_cnt;
  uint16_t value_cnt;
  uint16_t step_cnt;
  uint16_t start_cnt;
  uint16_t compare_cnt;
  uint16_t call_cnt;
  uint16_t mask_cnt;
  uint16_t rand_cnt;
  uint16_t regex_cnt;
  uint16_t operand_cnt;
  uint16_t block_cnt;
  uint16_t bits_cnt;		/* the most that were in use */
  uint64_t bits_used;		/* bit n: number n is in use */
  ROWSET_EXPR_STEP steps[ROWSET_EXPR_MAX_STEPS];
  ROWSET_EXPR_STEP start_steps[ROWSET_EXPR_MAX_VALUES];
  REX_MADE made[ROWSET_EXPR_MAX_VALUES];
  ROWSET_EXPR_COMPARE compares[ROWSET_EXPR_MAX_VALUES];
  TP_DOMAIN *compare_targets[ROWSET_EXPR_MAX_VALUES];
  ROWSET_EXPR_CALL calls[ROWSET_EXPR_MAX_VALUES];
  TP_DOMAIN *call_domains[ROWSET_EXPR_MAX_VALUES];
  uint16_t call_operands[ROWSET_EXPR_MAX_VALUES][2];	/* the place of the first one, and how many */
  uint16_t operands[REX_MAX_OPERANDS];
  REX_REGION regions[ROWSET_EXPR_MAX_STEPS + 1];
  uint16_t blocks[ROWSET_EXPR_MAX_STEPS];	/* the mask steps of the open blocks */
};

static int rex_fail (ROWSET_EXPR_EMIT * e);
static bool rex_is_around (const ROWSET_EXPR_EMIT * e, uint16_t region);
static ROWSET_EXPR_STEP *rex_new_step (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op);
static ROWSET_EXPR_STEP *rex_new_start_step (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op);
static void rex_read (ROWSET_EXPR_EMIT * e, int value);
static int rex_new_value (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_VALUE_KIND kind, TP_DOMAIN * domain);
static int rex_new_bits (ROWSET_EXPR_EMIT * e);
static uint16_t rex_bits_name (const ROWSET_EXPR_EMIT * e, int bits);
static bool rex_same_literal (const DB_VALUE * a, const DB_VALUE * b);
static bool rex_is_literal (const DB_VALUE * value, DB_TYPE type, uint32_t nesting);
static ROWSET_EXPR_VALUE_KIND rex_kind_from (const ROWSET_EXPR_EMIT * e, ROWSET_EXPR_VALUE_KIND kind, int input);
static bool rex_new_region (ROWSET_EXPR_EMIT * e, uint32_t mask);
static uint32_t rex_write_elements (XASL_BLOB_BUILDER * builder, const DB_VALUE * value);
static uint32_t rex_write_literal (XASL_BLOB_BUILDER * builder, const DB_VALUE * value, DB_TYPE type);
static uint32_t rex_write_rowset (XASL_BLOB_BUILDER * builder, const uint8_t * types, const uint8_t * flags,
				  uint32_t col_cnt, uint32_t cap);

static int
rex_fail (ROWSET_EXPR_EMIT * e)
{
  e->failed = true;
  return REX_NOTHING;
}

/*
 * rowset_expr_emit_new () - start a program for the node whose output rowset is described
 *   return: NULL with the error set when there is no memory
 */
ROWSET_EXPR_EMIT *
rowset_expr_emit_new (const ROWSET_DESC * rowset)
{
  ROWSET_EXPR_EMIT *e = (ROWSET_EXPR_EMIT *) db_private_alloc (NULL, sizeof (ROWSET_EXPR_EMIT));

  if (e == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, sizeof (ROWSET_EXPR_EMIT));
      return NULL;
    }
  memset (e, 0, offsetof (ROWSET_EXPR_EMIT, steps));
  e->rowset = rowset;
  e->level = 1;
  e->max_level = 1;
  e->mask_cnt = 1;
  e->region_cnt = 1;
  e->regions[0] = REX_REGION
  {
  0, 0};
  return e;
}

void
rowset_expr_emit_clear (ROWSET_EXPR_EMIT * e)
{
  if (e != NULL)
    {
      db_private_free (NULL, e);
    }
}

bool
rowset_expr_emit_failed (const ROWSET_EXPR_EMIT * e)
{
  return e->failed;
}

void
rowset_expr_emit_level (ROWSET_EXPR_EMIT * e, int level)
{
  if (level > UINT8_MAX)
    {
      (void) rex_fail (e);
      return;
    }
  e->level = (uint8_t) level;
  e->max_level = MAX (e->max_level, e->level);
}

int
rowset_expr_emit_type (const ROWSET_EXPR_EMIT * e, int value)
{
  return value == REX_NOTHING ? (int) DB_TYPE_UNKNOWN : e->made[value].value.type_id;
}

/* the rows of the moment are a part of the rows of region */
static bool
rex_is_around (const ROWSET_EXPR_EMIT * e, uint16_t region)
{
  uint16_t r = e->region;

  while (r > region)
    {
      r = e->regions[r].parent;
    }
  return r == region;
}

static ROWSET_EXPR_STEP *
rex_new_step (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op)
{
  ROWSET_EXPR_STEP *step;

  if (e->failed || e->step_cnt + e->start_cnt >= ROWSET_EXPR_MAX_STEPS)
    {
      (void) rex_fail (e);
      return NULL;
    }
  step = &e->steps[e->step_cnt++];
  memset (step, 0, sizeof (*step));
  step->op = (uint16_t) op;
  step->level = e->level;
  step->rows = (uint8_t) e->regions[e->region].mask;
  return step;
}

/* a step that runs at the start of an execution, before any row */
static ROWSET_EXPR_STEP *
rex_new_start_step (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op)
{
  ROWSET_EXPR_STEP *step;

  if (e->step_cnt + e->start_cnt >= ROWSET_EXPR_MAX_STEPS)
    {
      (void) rex_fail (e);
      return NULL;
    }
  step = &e->start_steps[e->start_cnt++];
  memset (step, 0, sizeof (*step));
  step->op = (uint16_t) op;
  step->level = 1;
  return step;
}

/* the step made last reads value */
static void
rex_read (ROWSET_EXPR_EMIT * e, int value)
{
  if (value != REX_NOTHING)
    {
      e->made[value].last_step = (uint16_t) (e->step_cnt - 1);
    }
}

static int
rex_new_value (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_VALUE_KIND kind, TP_DOMAIN * domain)
{
  REX_MADE *made;

  if (e->failed || e->value_cnt >= ROWSET_EXPR_MAX_VALUES)
    {
      return rex_fail (e);
    }
  made = &e->made[e->value_cnt];
  memset (made, 0, sizeof (*made));
  made->value.kind = (uint8_t) kind;
  made->value.type_id = (uint8_t) TP_DOMAIN_TYPE (domain);
  made->domain = domain;
  made->is_const = kind != REX_COLUMN && kind != REX_TEMP;
  made->region = e->region;
  made->first_step = e->step_cnt;
  return e->value_cnt++;
}

static int
rex_new_bits (ROWSET_EXPR_EMIT * e)
{
  int n;

  if (e->failed || ~e->bits_used == 0)
    {
      return rex_fail (e);
    }
  n = __builtin_ctzll (~e->bits_used);
  e->bits_used |= (uint64_t) 1 << n;
  e->bits_cnt = MAX (e->bits_cnt, n + 1);
  return n;
}

void
rowset_expr_emit_free_bits (ROWSET_EXPR_EMIT * e, int bits)
{
  if (bits != REX_NOTHING)
    {
      e->bits_used &= ~((uint64_t) 1 << bits);
    }
}

static uint16_t
rex_bits_name (const ROWSET_EXPR_EMIT * e, int bits)
{
  return (uint16_t) (bits * 2 * ROWSET_EXPR_WORDS (e->rowset->cap));
}

/******************************************************************************
 * inputs
 ******************************************************************************/

/* a column of the node's rowset; one that its owner decodes late is decoded before its first reader in every block */
int
rowset_expr_emit_column (ROWSET_EXPR_EMIT * e, uint32_t col, bool deferred, TP_DOMAIN * domain)
{
  int v;

  if (col >= e->rowset->col_cnt || rowset_desc_cols (e->rowset)[col].type_id != TP_DOMAIN_TYPE (domain))
    {
      return rex_fail (e);
    }
  for (v = 0; v < e->value_cnt; v++)
    {
      if (e->made[v].value.kind == REX_COLUMN && e->made[v].value.col == col)
	{
	  break;
	}
    }
  if (v == e->value_cnt)
    {
      v = rex_new_value (e, REX_COLUMN, domain);
      if (v == REX_NOTHING)
	{
	  return REX_NOTHING;
	}
      e->made[v].value.col = (uint16_t) col;
      e->made[v].value.deferred = deferred;
      e->made[v].is_const = rowset_desc_cols (e->rowset)[col].flags == RCOL_FLAG_CONST;
    }
  if (deferred && !(e->made[v].loaded && rex_is_around (e, e->made[v].region)))
    {
      ROWSET_EXPR_STEP *step = rex_new_step (e, REX_LOAD);

      if (step == NULL)
	{
	  return REX_NOTHING;
	}
      step->a = (uint16_t) v;
      e->made[v].loaded = true;
      e->made[v].region = e->region;
    }
  return v;
}

/* a column of the rowset of a node that is not below this one, at its cur_row (rowset.h) */
int
rowset_expr_emit_outer (ROWSET_EXPR_EMIT * e, uint32_t node_id, uint32_t col, TP_DOMAIN * domain)
{
  int v;

  for (v = 0; v < e->value_cnt; v++)
    {
      if (e->made[v].value.kind == REX_OUTER && e->made[v].value.ref == node_id && e->made[v].value.outer_col == col)
	{
	  return v;
	}
    }
  v = rex_new_value (e, REX_OUTER, domain);
  if (v != REX_NOTHING)
    {
      e->made[v].value.ref = node_id;
      e->made[v].value.outer_col = (uint16_t) col;
    }
  return v;
}

int
rowset_expr_emit_bind (ROWSET_EXPR_EMIT * e, uint32_t position, TP_DOMAIN * domain)
{
  int v;

  for (v = 0; v < e->value_cnt; v++)
    {
      if (e->made[v].value.kind == REX_BIND && e->made[v].value.ref == position && e->made[v].domain == domain)
	{
	  return v;
	}
    }
  v = rex_new_value (e, REX_BIND, domain);
  if (v != REX_NOTHING)
    {
      e->made[v].value.ref = position;
    }
  return v;
}

/* two literals of one domain that are one: by their bytes, so -0.0 is not 0.0 */
static bool
rex_same_literal (const DB_VALUE * a, const DB_VALUE * b)
{
  uint16_t elem_size;

  if (DB_IS_NULL (a) || DB_IS_NULL (b))
    {
      return DB_IS_NULL (a) && DB_IS_NULL (b);
    }
  return rowset_col_fmt_of_type (DB_VALUE_DOMAIN_TYPE (a), &elem_size) == RCOL_FMT_FIXED
    && DB_VALUE_DOMAIN_TYPE (a) != DB_TYPE_ENUMERATION && memcmp (&a->data, &b->data, elem_size) == 0;
}

/* a plan can carry the value: it is of this type, and so are the elements of a collection of theirs */
static bool
rex_is_literal (const DB_VALUE * value, DB_TYPE type, uint32_t nesting)
{
  DB_VALUE *element;
  COL *col;
  int i;

  if (DB_IS_NULL (value))
    {
      return true;
    }
  if (DB_VALUE_DOMAIN_TYPE (value) == DB_TYPE_OBJECT && nesting > 0)
    {
      const OID *const oid = db_identifier (db_get_object (value));

      return oid != NULL && !OID_ISNULL (oid) && !OID_ISTEMP (oid);
    }
  if (!rowset_expr_literal_type (type) || DB_VALUE_DOMAIN_TYPE (value) != type)
    {
      return false;
    }
  if (!TP_IS_SET_TYPE (type))
    {
      return true;
    }
  if (nesting >= ROWSET_EXPR_MAX_NESTING || set_get_setobj (db_get_set (value), &col, 0) != NO_ERROR || col == NULL)
    {
      return false;
    }
  for (i = 0; i < col->size; i++)
    {
      if (setobj_get_element_ptr (col, i, &element) != NO_ERROR
	  || !rex_is_literal (element, DB_VALUE_DOMAIN_TYPE (element), nesting + 1)
	  || (TP_IS_CHAR_TYPE (DB_VALUE_DOMAIN_TYPE (element)) && element->data.ch.info.is_max_string))
	{
	  return false;
	}
    }
  return true;
}

/* a constant of the statement, which lives until the program is written. A NULL can be of any domain */
int
rowset_expr_emit_literal (ROWSET_EXPR_EMIT * e, const DB_VALUE * value, TP_DOMAIN * domain)
{
  int v;

  /* the column of an ENUM has the number alone */
  if (!rex_is_literal (value, TP_DOMAIN_TYPE (domain), 0)
      || (TP_DOMAIN_TYPE (domain) == DB_TYPE_ENUMERATION && !DB_IS_NULL (value)
	  && db_get_enum_short (value) > DOM_GET_ENUM_ELEMS_COUNT (domain)))
    {
      return rex_fail (e);
    }
  for (v = 0; v < e->value_cnt; v++)
    {
      if (e->made[v].value.kind == REX_LITERAL && e->made[v].domain == domain
	  && rex_same_literal (&e->made[v].literal, value))
	{
	  return v;
	}
    }
  v = rex_new_value (e, REX_LITERAL, domain);
  if (v != REX_NOTHING)
    {
      e->made[v].literal = *value;
    }
  return v;
}

/******************************************************************************
 * operations
 ******************************************************************************/

/* the kind of a value that is computed from constants alone, as far as kind says, and from input: once for the execution, once
 * for an open, or for each batch */
static ROWSET_EXPR_VALUE_KIND
rex_kind_from (const ROWSET_EXPR_EMIT * e, ROWSET_EXPR_VALUE_KIND kind, int input)
{
  switch (e->made[input].value.kind)
    {
    case REX_LITERAL:
    case REX_BIND:
    case REX_ONCE:
      return kind;
    case REX_OUTER:
    case REX_PASS:
      return kind == REX_ONCE ? REX_PASS : kind;
    default:
      return REX_TEMP;
    }
}

/*
 * rowset_expr_emit_op () - a value of domain from one or two values: REX_WIDEN, REX_COPY, REX_ADD, REX_SUB, REX_MUL, REX_DIV
 *   return: its number
 *   b(in): REX_NOTHING for an operation of one operand
 *
 * From constants it is computed once for an execution, from outer values too once for an open. What cannot fail is computed
 * at the start of the execution, so that no batch looks at it.
 */
int
rowset_expr_emit_op (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, TP_DOMAIN * domain, int a, int b)
{
  const int type_id = rowset_expr_emit_type (e, a);
  /* what is made of or with a NUMERIC is numbers, but for the stored form of numbers */
  const int to = TP_DOMAIN_TYPE (domain) == DB_TYPE_NUMERIC && op != REX_COPY
    && !(op == REX_WIDEN && type_id == ROWSET_TYPE_NUMBERS) ? ROWSET_TYPE_NUMBERS : (int) TP_DOMAIN_TYPE (domain);
  ROWSET_EXPR_VALUE_KIND kind = REX_TEMP;
  ROWSET_EXPR_STEP *step;
  bool is_const;
  int v;

  if (e->failed || a == REX_NOTHING)
    {
      return rex_fail (e);
    }
  for (v = 0; v < e->value_cnt; v++)
    {
      const REX_MADE *made = &e->made[v];

      if (made->op == op && made->type_id == type_id && made->a == a && made->b == b
	  && made->value.type_id == to && (op != REX_COPY || made->domain == domain) && rex_is_around (e, made->region))
	{
	  return v;
	}
    }

  is_const = e->made[a].is_const && (b == REX_NOTHING || e->made[b].is_const);
  if (is_const)
    {
      kind = rex_kind_from (e, REX_ONCE, a);
      kind = b != REX_NOTHING ? rex_kind_from (e, kind, b) : kind;
    }
  v = rex_new_value (e, kind, domain);
  if (v == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  e->made[v].value.type_id = (uint8_t) to;
  e->made[v].is_const = is_const;
  e->made[v].op = (uint16_t) op;
  e->made[v].type_id = (uint8_t) type_id;
  e->made[v].a = a;
  e->made[v].b = b;

  if (kind == REX_ONCE && op == REX_WIDEN && e->made[a].value.kind != REX_ONCE)
    {
      step = rex_new_start_step (e, op);
      e->made[v].region = 0;	/* there from the start */
    }
  else
    {
      step = rex_new_step (e, op);
      rex_read (e, a);
      rex_read (e, b);
      rex_read (e, v);
    }
  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->type_id = op == REX_COPY ? 0 : (uint8_t) type_id;
  step->dst = (uint16_t) v;
  step->a = (uint16_t) a;
  step->b = b == REX_NOTHING ? 0 : (uint16_t) b;
  return v;
}

/* they call the same; the number of a regular expression is given when the step is made */
static bool
rex_same_call (const ROWSET_EXPR_CALL * a, const ROWSET_EXPR_CALL * b)
{
  return a->kind == b->kind && a->lazy == b->lazy && a->code == b->code && a->flags == b->flags && a->fails == b->fails
    && (a->misc == b->misc || a->kind == REX_CALL_FUNCTION);
}

/*
 * rowset_expr_emit_call () - the value of domain that an operator or a function makes of cnt values
 *   return: its number
 *   call(in/out): what is called; its domain is set here from call_domain, the one the operator computes in
 *   operands(in): the values, ROWSET_EXPR_NONE for one that the statement does not give
 *   flags(in): REX_FLAG_CONCAT or none
 *
 * One with the same operands is not made again when it always gives the same value for them (rowset_expr_call_is_pure ()).
 * From constants it is computed once, for the execution or for an open; one that owns memory for each batch, for what is
 * computed once owns none (rowset_expr.h).
 * shortcut: so a JSON value of bind values is made for each batch; keep it when a plan shows the cost.
 */
int
rowset_expr_emit_call (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_CALL * call, TP_DOMAIN * call_domain, TP_DOMAIN * domain,
		       const uint16_t * operands, int cnt, uint8_t flags)
{
  const bool is_cast = call->kind >= REX_CALL_CAST;
  const bool pure = rowset_expr_call_is_pure (call);
  ROWSET_EXPR_VALUE_KIND kind = REX_ONCE;
  ROWSET_EXPR_STEP *step;
  bool is_const = pure;
  int i, v;

  if (e->failed || e->call_cnt >= ROWSET_EXPR_MAX_VALUES || e->operand_cnt + cnt > REX_MAX_OPERANDS)
    {
      return rex_fail (e);
    }
  call->domain = 0;
  for (v = 0; pure && v < e->value_cnt; v++)
    {
      const REX_MADE *made = &e->made[v];

      if ((made->op == REX_CALL || made->op == REX_CAST) && made->domain == domain
	  && rex_same_call (&e->calls[made->a], call) && e->call_domains[made->a] == call_domain
	  && e->call_operands[made->a][1] == cnt && rex_is_around (e, made->region)
	  && memcmp (&e->operands[e->call_operands[made->a][0]], operands, cnt * sizeof (uint16_t)) == 0)
	{
	  return v;
	}
    }
  for (i = 0; i < cnt; i++)
    {
      if (operands[i] != ROWSET_EXPR_NONE)
	{
	  is_const = is_const && e->made[operands[i]].is_const;
	  kind = rex_kind_from (e, kind, operands[i]);
	}
    }
  v = rex_new_value (e, is_const && rowset_expr_type_is_fixed_once (TP_DOMAIN_TYPE (domain)) ? kind : REX_TEMP, domain);
  step = v == REX_NOTHING ? NULL : rex_new_step (e, is_cast ? REX_CAST : REX_CALL);
  if (step == NULL)
    {
      return REX_NOTHING;
    }
  e->calls[e->call_cnt] = *call;
  if (call->kind == REX_CALL_FUNCTION && call->code >= F_REGEXP_COUNT && call->code <= F_REGEXP_SUBSTR)
    {
      e->calls[e->call_cnt].misc = e->regex_cnt++;	/* each keeps the pattern it compiled */
    }
  e->call_domains[e->call_cnt] = call_domain;
  e->call_operands[e->call_cnt][0] = e->operand_cnt;
  e->call_operands[e->call_cnt][1] = (uint16_t) cnt;
  e->made[v].is_const = is_const;
  e->made[v].op = step->op;
  e->made[v].a = e->call_cnt;
  step->dst = (uint16_t) v;
  step->flags = flags;
  step->a = is_cast ? operands[0] : e->operand_cnt;
  step->b = is_cast ? 0 : (uint16_t) cnt;
  step->aux = e->call_cnt++;
  for (i = 0; i < cnt; i++)
    {
      e->operands[e->operand_cnt++] = operands[i];
      rex_read (e, operands[i] == ROWSET_EXPR_NONE ? REX_NOTHING : operands[i]);
    }
  rex_read (e, v);
  e->flags |= rowset_expr_step_flags (step, e->made[v].value.kind, call);
  return v;
}

/* the value a in domain. how(in): a ROWSET_EXPR_CAST, or the REGU_CONV_* of a REX_CALL_CONVERT */
int
rowset_expr_emit_cast (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_CALL_KIND kind, int how, TP_DOMAIN * domain, int a)
{
  const uint16_t operand = (uint16_t) a;
  ROWSET_EXPR_CALL call;

  if (a == REX_NOTHING)
    {
      return rex_fail (e);
    }
  memset (&call, 0, sizeof (call));
  call.kind = (uint8_t) kind;
  call.code = (uint16_t) how;
  return rowset_expr_emit_call (e, &call, domain, domain, &operand, 1, 0);
}

/* error(in): what each error is from here on, up to the same call with NO_ERROR. One at a time */
void
rowset_expr_emit_name_error (ROWSET_EXPR_EMIT * e, int error)
{
  ROWSET_EXPR_STEP *step = rex_new_step (e, REX_NAME_ERROR);

  if (step != NULL)
    {
      step->aux = (uint16_t) - error;
    }
}

/*
 * rowset_expr_emit_read () - a value of domain by a step from REX_NEXT_VALUE on
 *   return: its number
 *   a(in), b(in), aux(in): the values the step names, REX_NOTHING for none; a generator gets its number here
 *   once(in): no part of the statement changes what it reads, so it is read once, when the first row needs it
 */
int
rowset_expr_emit_read (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, TP_DOMAIN * domain, int a, int b, int aux,
		       uint8_t flags, bool once)
{
  ROWSET_EXPR_STEP *step;
  int v;

  /* what is computed once owns no memory (rowset_expr.h) */
  once = once && rowset_expr_type_is_fixed_once (TP_DOMAIN_TYPE (domain));
  for (v = 0; once && v < e->value_cnt; v++)
    {
      const REX_MADE *made = &e->made[v];

      if (made->op == op && made->a == a && made->domain == domain && rex_is_around (e, made->region))
	{
	  return v;
	}
    }
  v = rex_new_value (e, once ? REX_ONCE : REX_TEMP, domain);
  if (v == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  if (once)
    {
      e->made[v].op = (uint16_t) op;
      e->made[v].a = a;
    }
  if (op == REX_RAND_ONCE)
    {
      step = rex_new_start_step (e, op);
      e->made[v].region = 0;
    }
  else
    {
      step = rex_new_step (e, op);
      rex_read (e, a);
      rex_read (e, b);
      rex_read (e, aux);
      rex_read (e, v);
    }
  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->flags = flags;
  step->dst = (uint16_t) v;
  step->a = a != REX_NOTHING ? (uint16_t) a : op == REX_RAND ? ROWSET_EXPR_NONE : 0;
  step->b = b != REX_NOTHING ? (uint16_t) b : 0;
  step->aux = op == REX_RAND_SEQUENCE ? e->rand_cnt++ : aux != REX_NOTHING ? (uint16_t) aux : 0;
  e->flags |= rowset_expr_step_flags (step, e->made[v].value.kind, NULL);
  return v;
}

/* the value of a CASE, NULL for every row until rowset_expr_emit_copy () has put a branch into it */
int
rowset_expr_emit_case (ROWSET_EXPR_EMIT * e, TP_DOMAIN * domain)
{
  const int v = rex_new_value (e, REX_TEMP, domain);
  ROWSET_EXPR_STEP *step = v == REX_NOTHING ? NULL : rex_new_step (e, REX_SET_NULL);

  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->dst = (uint16_t) v;
  rex_read (e, v);
  return v;
}

int
rowset_expr_emit_copy (ROWSET_EXPR_EMIT * e, int dst, int a)
{
  ROWSET_EXPR_STEP *step;

  if (dst == REX_NOTHING || a == REX_NOTHING || e->made[dst].value.type_id != e->made[a].value.type_id)
    {
      return rex_fail (e);
    }
  step = rex_new_step (e, REX_COPY);
  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->dst = (uint16_t) dst;
  step->a = (uint16_t) a;
  rex_read (e, a);
  rex_read (e, dst);
  return dst;
}

int
rowset_expr_emit_boolean (ROWSET_EXPR_EMIT * e, int bits, TP_DOMAIN * domain)
{
  const int v = bits == REX_NOTHING || TP_DOMAIN_TYPE (domain) != DB_TYPE_INTEGER ? rex_fail (e)
    : rex_new_value (e, REX_TEMP, domain);
  ROWSET_EXPR_STEP *step = v == REX_NOTHING ? NULL : rex_new_step (e, REX_BOOLEAN);

  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->dst = (uint16_t) v;
  step->a = rex_bits_name (e, bits);
  rex_read (e, v);
  return v;
}

/*
 * rowset_expr_emit_collection () - a collection of cnt values
 *   domain(in): of the collection, which says whether it is a SET, a MULTISET or a SEQUENCE
 *   sorted(in): it is compared as a whole or is an element of another one; false for one whose elements are looked at one by
 *		 one, in the order in which they come
 * shortcut: one that occurs twice is made twice; share it when a plan shows the cost
 */
int
rowset_expr_emit_collection (ROWSET_EXPR_EMIT * e, TP_DOMAIN * domain, const uint16_t * operands, int cnt, bool sorted)
{
  ROWSET_EXPR_VALUE_KIND kind = REX_ONCE;
  ROWSET_EXPR_STEP *step;
  bool is_const = true;
  int i, v;

  if (e->failed || e->operand_cnt + cnt > REX_MAX_OPERANDS)
    {
      return rex_fail (e);
    }
  for (i = 0; i < cnt; i++)
    {
      is_const = is_const && e->made[operands[i]].is_const;
      kind = rex_kind_from (e, kind, operands[i]);
    }
  v = rex_new_value (e, is_const ? kind : REX_TEMP, domain);
  step = v == REX_NOTHING ? NULL : rex_new_step (e, REX_COLLECTION);
  if (step == NULL)
    {
      return REX_NOTHING;
    }
  e->made[v].is_const = is_const;
  step->dst = (uint16_t) v;
  step->a = e->operand_cnt;
  step->b = (uint16_t) cnt;
  step->flags = sorted ? REX_FLAG_SORTED : 0;
  for (i = 0; i < cnt; i++)
    {
      e->operands[e->operand_cnt++] = operands[i];
      rex_read (e, operands[i]);
    }
  rex_read (e, v);
  return v;
}

#if defined (CUBRID_UNIT_TEST_ENABLED)
int
rowset_expr_emit_test (ROWSET_EXPR_EMIT * e, TP_DOMAIN * domain, int a, int aux, uint32_t flags)
{
  const int v = a == REX_NOTHING ? rex_fail (e) : rex_new_value (e, REX_TEMP, domain);
  ROWSET_EXPR_STEP *step = v == REX_NOTHING ? NULL : rex_new_step (e, REX_TEST);

  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->dst = (uint16_t) v;
  step->a = (uint16_t) a;
  step->aux = (uint16_t) aux;
  step->flags = (uint8_t) flags;
  e->flags |= flags;
  rex_read (e, a);
  rex_read (e, v);
  return v;
}
#endif

/* an expression of the node for the rows that the condition passed: a column of its rowset. It is called outside of every
 * block. A value that was made for that is computed in the column at once */
int
rowset_expr_emit_to_column (ROWSET_EXPR_EMIT * e, int value, uint32_t col, TP_DOMAIN * domain)
{
  int v;

  if (value == REX_NOTHING || col >= e->rowset->col_cnt || rowset_desc_cols (e->rowset)[col].flags != 0
      || rowset_desc_cols (e->rowset)[col].type_id != TP_DOMAIN_TYPE (domain)
      || e->made[value].value.type_id != TP_DOMAIN_TYPE (domain))
    {
      return rex_fail (e);
    }
  assert (e->block_cnt == 0);
  for (v = 0; v < e->value_cnt; v++)
    {
      if (e->made[v].value.kind == REX_COLUMN && e->made[v].value.col == col)
	{
	  return rex_fail (e);	/* the program reads it as an input */
	}
    }
  /* a collection is copied, for its memory is that of the batch */
  if (e->made[value].value.kind == REX_TEMP && !e->made[value].is_const && e->made[value].region == e->region
      && !TP_IS_SET_TYPE (e->made[value].value.type_id))
    {
      e->made[value].value.kind = REX_COLUMN;
      e->made[value].value.col = (uint16_t) col;
      e->made[value].domain = domain;
      return value;
    }
  v = rex_new_value (e, REX_COLUMN, domain);
  if (v == REX_NOTHING)
    {
      return REX_NOTHING;
    }
  e->made[v].value.col = (uint16_t) col;
  return rowset_expr_emit_copy (e, v, value);
}

/******************************************************************************
 * conditions
 ******************************************************************************/

/* two values of one type that has kernels */
int
rowset_expr_emit_compare (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int a, int b)
{
  const int bits = a == REX_NOTHING || b == REX_NOTHING ? rex_fail (e) : rex_new_bits (e);
  ROWSET_EXPR_STEP *step = bits == REX_NOTHING ? NULL : rex_new_step (e, op);

  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->type_id = e->made[a].value.type_id;
  step->dst = rex_bits_name (e, bits);
  step->a = (uint16_t) a;
  step->b = (uint16_t) b;
  rex_read (e, a);
  rex_read (e, b);
  return bits;
}

/* values of any types, by a comparison the compiler decided; target is the domain it converts into, or NULL */
int
rowset_expr_emit_compare_by (ROWSET_EXPR_EMIT * e, const ROWSET_EXPR_COMPARE * compare, TP_DOMAIN * target, int a,
			     int b)
{
  ROWSET_EXPR_STEP *step;
  int bits;

  if (a == REX_NOTHING || b == REX_NOTHING || e->compare_cnt >= ROWSET_EXPR_MAX_VALUES)
    {
      return rex_fail (e);
    }
  bits = rex_new_bits (e);
  step = bits == REX_NOTHING ? NULL
    : rex_new_step (e, compare->rel_op == R_LIKE ? REX_LIKE
		    : compare->rel_op >= R_EQ_SOME && compare->rel_op <= R_LE_SOME ? REX_SOME : REX_COMPARE);
  if (step == NULL)
    {
      return REX_NOTHING;
    }
  e->compares[e->compare_cnt] = *compare;
  e->compare_targets[e->compare_cnt] = target;
  step->aux = e->compare_cnt++;
  step->dst = rex_bits_name (e, bits);
  step->a = (uint16_t) a;
  step->b = (uint16_t) b;
  rex_read (e, a);
  rex_read (e, b);
  return bits;
}

/* REX_LIKE of the string a, the pattern b and an escape, which is a literal or a bind value, or REX_NOTHING */
int
rowset_expr_emit_like (ROWSET_EXPR_EMIT * e, int a, int b, int escape)
{
  ROWSET_EXPR_COMPARE compare;

  memset (&compare, 0, sizeof (compare));
  compare.rel_op = R_LIKE;
  compare.escape = escape == REX_NOTHING ? ROWSET_EXPR_NONE : (uint16_t) escape;
  return rowset_expr_emit_compare_by (e, &compare, NULL, a, b);
}

/*
 * rowset_expr_emit_test_of () - bits from one or two values: REX_IS_NULL_OBJECT, REX_EXISTS, REX_SUBSET or REX_RLIKE
 *   b(in): REX_NOTHING for a test of one value
 *   aux(in): of REX_SUBSET its operator; a regular expression gets its number here
 */
int
rowset_expr_emit_test_of (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int a, int b, int aux, uint8_t flags)
{
  const int bits = a == REX_NOTHING ? rex_fail (e) : rex_new_bits (e);
  ROWSET_EXPR_STEP *step = bits == REX_NOTHING ? NULL : rex_new_step (e, op);

  if (step == NULL)
    {
      return REX_NOTHING;
    }
  step->dst = rex_bits_name (e, bits);
  step->a = (uint16_t) a;
  step->b = b != REX_NOTHING ? (uint16_t) b : 0;
  step->aux = op == REX_RLIKE ? e->regex_cnt++ : (uint16_t) aux;
  step->flags = flags;
  rex_read (e, a);
  rex_read (e, b);
  e->flags |= rowset_expr_step_flags (step, REX_TEMP, NULL);
  return bits;
}

int
rowset_expr_emit_is_null (ROWSET_EXPR_EMIT * e, int a)
{
  return rowset_expr_emit_test_of (e, REX_IS_NULL, a, REX_NOTHING, 0, 0);
}

/* bits for REX_ROWS_ALL and REX_ROWS_AGAIN, to be freed when XOR is made */
int
rowset_expr_emit_bits (ROWSET_EXPR_EMIT * e)
{
  return rex_new_bits (e);
}

/* bits IS TRUE, FALSE or UNKNOWN */
void
rowset_expr_emit_is (ROWSET_EXPR_EMIT * e, int bits, DB_LOGICAL what)
{
  ROWSET_EXPR_STEP *step = bits == REX_NOTHING ? NULL : rex_new_step (e, REX_IS);

  if (step == NULL)
    {
      (void) rex_fail (e);
      return;
    }
  step->dst = step->a = rex_bits_name (e, bits);
  step->aux = (uint16_t) what;
}

/* REX_AND, REX_OR, REX_XOR: bits gets the result with other; REX_NOT: bits is negated */
void
rowset_expr_emit_logic (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int bits, int other)
{
  ROWSET_EXPR_STEP *step;

  if (bits == REX_NOTHING || (op != REX_NOT && other == REX_NOTHING))
    {
      (void) rex_fail (e);
      return;
    }
  step = rex_new_step (e, op);
  if (step != NULL)
    {
      step->dst = rex_bits_name (e, bits);
      step->a = rex_bits_name (e, op == REX_NOT ? bits : other);
    }
}

/******************************************************************************
 * the rows
 ******************************************************************************/

static bool
rex_new_region (ROWSET_EXPR_EMIT * e, uint32_t mask)
{
  if (e->region_cnt > ROWSET_EXPR_MAX_STEPS || mask >= ROWSET_EXPR_MAX_MASKS)
    {
      (void) rex_fail (e);
      return false;
    }
  e->regions[e->region_cnt] = REX_REGION
  {
  e->region, (uint16_t) mask};
  e->region = e->region_cnt++;
  e->mask_cnt = MAX (e->mask_cnt, mask + 1);
  return true;
}

/*
 * rowset_expr_emit_begin () - what follows is for a part of the rows of the moment
 *   op(in): REX_ROWS_NOT_FALSE, REX_ROWS_NOT_TRUE or REX_ROWS_TRUE of the bits a, REX_ROWS_ALL or REX_ROWS_AGAIN with the
 *	     bits a (rowset_expr_emit_bits ()), or REX_ROWS_NOT_NULL, REX_ROWS_NULL or REX_ROWS_ELEMENTS of the value a
 *   flags(in): REX_ROWS_NOT_NULL: REX_FLAG_CONCAT or none
 *
 * A block straight in a block takes the mask of that one when the step after it does not need the larger rows any more: the
 * terms of an AND or an OR, whose blocks all end together.
 */
void
rowset_expr_emit_begin (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int a, uint8_t flags)
{
  const uint32_t mask = e->regions[e->region].mask;
  const bool same = e->block_cnt > 0 && e->steps[e->blocks[e->block_cnt - 1]].op == op
    && (op == REX_ROWS_NOT_FALSE || op == REX_ROWS_NOT_TRUE) && a != REX_NOTHING
    && e->steps[e->blocks[e->block_cnt - 1]].a == rex_bits_name (e, a);
  ROWSET_EXPR_STEP *step;

  if (a == REX_NOTHING)
    {
      (void) rex_fail (e);
      return;
    }
  step = rex_new_step (e, op);
  if (step == NULL || !rex_new_region (e, same ? mask : mask + 1))
    {
      return;
    }
  step->dst = e->regions[e->region].mask;
  step->flags = flags;
  if (op == REX_ROWS_NOT_NULL || op == REX_ROWS_ELEMENTS || op == REX_ROWS_NULL)
    {
      step->a = (uint16_t) a;
      step->b = op == REX_ROWS_NULL ? 0 : ROWSET_EXPR_NONE;
      rex_read (e, a);
    }
  else
    {
      step->a = rex_bits_name (e, a);
    }
  e->blocks[e->block_cnt++] = (uint16_t) (e->step_cnt - 1);
}

/* the block ends. right_operand(in): of a REX_ROWS_NOT_NULL or a REX_ROWS_ELEMENTS, the value the step behind the block reads;
 * else REX_NOTHING */
void
rowset_expr_emit_end (ROWSET_EXPR_EMIT * e, int right_operand)
{
  ROWSET_EXPR_STEP *step;

  if (e->failed)
    {
      return;
    }
  assert (e->block_cnt > 0);
  step = &e->steps[e->blocks[--e->block_cnt]];
  step->jump = e->step_cnt;	/* the steps of the start are not counted yet */
  if (right_operand != REX_NOTHING && e->made[right_operand].region == e->region
      && (e->made[right_operand].value.kind == REX_TEMP || e->made[right_operand].value.kind == REX_ONCE
	  || e->made[right_operand].value.kind == REX_PASS))
    {
      step->b = (uint16_t) right_operand;
      /* the jump writes it: it needs its column from there on */
      e->made[right_operand].first_step = MIN (e->made[right_operand].first_step, (uint16_t) (step - e->steps));
    }
  e->region = e->regions[e->region].parent;
}

/* a term of the condition of the rowset. unknown_so_far(in/out): REX_NOTHING before the first */
void
rowset_expr_emit_filter (ROWSET_EXPR_EMIT * e, int bits, int *unknown_so_far, bool last)
{
  const bool first = *unknown_so_far == REX_NOTHING;
  ROWSET_EXPR_STEP *step;

  if (bits == REX_NOTHING)
    {
      (void) rex_fail (e);
      return;
    }
  assert (e->block_cnt == 0);
  if (!last && first)
    {
      *unknown_so_far = rex_new_bits (e);
    }
  step = rex_new_step (e, last ? REX_FILTER_LAST : REX_FILTER_PART);
  if (step == NULL || !rex_new_region (e, 0))
    {
      return;
    }
  step->a = rex_bits_name (e, bits);
  if (last)
    {
      step->b = first ? ROWSET_EXPR_NONE : rex_bits_name (e, *unknown_so_far);
    }
  else
    {
      step->dst = rex_bits_name (e, *unknown_so_far);
      step->flags = first ? REX_FLAG_FIRST : 0;
    }
  step->jump = UINT16_MAX;	/* the end of the program */
}

/******************************************************************************
 * into the plan
 ******************************************************************************/

/* the elements of a collection, and what each of them points at before */
static uint32_t
rex_write_elements (XASL_BLOB_BUILDER * builder, const DB_VALUE * value)
{
  struct
  {
    ROWSET_EXPR_LITERAL head;
    ROWSET_EXPR_ELEMENT elements[1];
  } *shape;
  SETOBJ *const set = db_get_set (value)->set;	/* rex_is_literal () read it */
  const size_t size = sizeof (ROWSET_EXPR_LITERAL) + (size_t) set->size * sizeof (ROWSET_EXPR_ELEMENT);
  uint32_t off;
  int i;

  shape = (decltype (shape)) db_private_alloc (NULL, size);
  if (shape == NULL)
    {
      builder->error = ER_OUT_OF_VIRTUAL_MEMORY;
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, size);
      return 0;
    }
  memset (shape, 0, size);
  shape->head.size = (uint32_t) (size - sizeof (ROWSET_EXPR_LITERAL));
  for (i = 0; i < set->size; i++)
    {
      const DB_VALUE *element = INDEX (set, i);
      TP_DOMAIN *domain = &tp_Integer_domain;	/* of a NULL, which can be of any */
      DB_VALUE object;

      if (!DB_IS_NULL (element) && DB_VALUE_DOMAIN_TYPE (element) == DB_TYPE_OBJECT)
	{
	  db_make_oid (&object, db_identifier (db_get_object (element)));
	  element = &object;
	}
      if (!DB_IS_NULL (element))
	{
	  /* an object is its OID on the server, but its value resolves to the domain of an object */
	  domain =
	    DB_VALUE_DOMAIN_TYPE (element) == DB_TYPE_OID ? &tp_Oid_domain : tp_domain_resolve_value (element, NULL);
	  if (domain == NULL)
	    {
	      ASSERT_ERROR_AND_SET (builder->error);
	      break;
	    }
	}
      shape->elements[i].type_id = TP_DOMAIN_TYPE (domain);
      shape->elements[i].domain = xasl_blob_builder_domain (builder, domain);
      shape->elements[i].ref = rex_write_literal (builder, element, TP_DOMAIN_TYPE (domain));
    }
  off = xasl_blob_builder_put (builder, shape, size);
  db_private_free (NULL, shape);
  return off;
}

/* a literal in the form of its column (rowset.h) */
static uint32_t
rex_write_packed (XASL_BLOB_BUILDER * builder, const DB_VALUE * value)
{
  const uint32_t size = rowset_packed_size (value);
  ROWSET_EXPR_LITERAL *const literal = (ROWSET_EXPR_LITERAL *) db_private_alloc (NULL, sizeof (*literal) + size);
  ROWSET_SLICE slice;
  uint32_t off = 0;

  if (literal == NULL)
    {
      builder->error = ER_OUT_OF_VIRTUAL_MEMORY;
      return 0;
    }
  memset (literal, 0, sizeof (*literal));
  literal->size = size;
  builder->error = rowset_pack_dbval (value, (char *) (literal + 1), size, &slice);
  if (builder->error == NO_ERROR)
    {
      off = xasl_blob_builder_put (builder, literal, sizeof (*literal) + size);
    }
  db_private_free (NULL, literal);
  return off;
}

static uint32_t
rex_write_literal (XASL_BLOB_BUILDER * builder, const DB_VALUE * value, DB_TYPE type)
{
  ROWSET_EXPR_LITERAL head = { 0, 0, 0, 0 };
  size_t size, number_size = 0;
  uint32_t number = 0;
  const void *bytes = NULL;
  uint16_t elem_size;
  uint32_t off;
  char *buf;

  if (DB_IS_NULL (value))
    {
      head.is_null = 1;
    }
  else if (TP_IS_SET_TYPE (type))
    {
      return rex_write_elements (builder, value);
    }
  else if (type == DB_TYPE_BIT || type == DB_TYPE_VARBIT)
    {
      int bits = 0;

      bytes = db_get_bit (value, &bits);
      number = (uint32_t) bits;
      number_size = sizeof (number);
      head.size = (uint32_t) (number_size + (bits + 7) / 8);
    }
  else if (type == DB_TYPE_ENUMERATION)
    {
      bytes = db_get_enum_string (value);
      number = db_get_enum_short (value);
      number_size = sizeof (number);
      head.size = (uint32_t) (number_size + (bytes != NULL ? db_get_enum_string_size (value) : 0));
    }
  else if (type == DB_TYPE_NUMERIC || type == DB_TYPE_JSON)
    {
      return rex_write_packed (builder, value);
    }
  else
    {
      switch (rowset_col_fmt_of_type (type, &elem_size))
	{
	case RCOL_FMT_FIXED:
	  bytes = &value->data;
	  head.size = elem_size;
	  break;
	case RCOL_FMT_SLICE:
	  if (value->data.ch.info.is_max_string)
	    {
	      head.slice_flags = RCOL_SLICE_MAX;
	      break;
	    }
	  bytes = db_get_string (value);
	  head.size = (uint32_t) db_get_string_size (value);
	  break;
	default:
	  assert (false);	/* rowset_expr_literal_type () */
	  break;
	}
    }
  size = sizeof (head) + head.size + 1;	/* with the NUL of a string */
  buf = (char *) db_private_alloc (NULL, size);
  if (buf == NULL)
    {
      builder->error = ER_OUT_OF_VIRTUAL_MEMORY;
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, size);
      return 0;
    }
  buf[size - 1] = '\0';
  memcpy (buf, &head, sizeof (head));
  memcpy (buf + sizeof (head), &number, number_size);
  if (head.size > number_size)
    {
      memcpy (buf + sizeof (head) + number_size, bytes, head.size - number_size);
    }
  off = xasl_blob_builder_put (builder, buf, size);
  db_private_free (NULL, buf);
  return off;
}

static uint32_t
rex_write_rowset (XASL_BLOB_BUILDER * builder, const uint8_t * types, const uint8_t * flags, uint32_t col_cnt,
		  uint32_t cap)
{
  struct
  {
    ROWSET_DESC desc;
    ROWSET_COL_DESC cols[ROWSET_EXPR_MAX_VALUES];
  } shape;
  uint32_t i;

  if (col_cnt == 0)
    {
      return XASL_PLAN_NULL_OFF;
    }
  memset (&shape, 0, sizeof (ROWSET_DESC) + col_cnt * sizeof (ROWSET_COL_DESC));
  shape.desc.col_cnt = (uint16_t) col_cnt;
  shape.desc.cap = (uint16_t) cap;
  for (i = 0; i < col_cnt; i++)
    {
      shape.cols[i].type_id = types[i];
      shape.cols[i].flags = flags[i];
    }
  return xasl_blob_builder_put (builder, &shape, sizeof (ROWSET_DESC) + col_cnt * sizeof (ROWSET_COL_DESC));
}

/*
 * rowset_expr_emit_write () - put the program into the plan, for the node that is added next
 *   return: NO_ERROR, or the error of the builder
 *   index(out): the program's number, for the spec of the node
 *
 * Only a program that did not fail and has a step comes here.
 */
int
rowset_expr_emit_write (ROWSET_EXPR_EMIT * e, XASL_BLOB_BUILDER * builder, uint32_t * index)
{
  /* the columns of the four rowsets; a temporary one is free again after its last reader */
  uint8_t types[4][ROWSET_EXPR_MAX_VALUES], flags[4][ROWSET_EXPR_MAX_VALUES];
  uint32_t cnt[4] = { 0, 0, 0, 0 };
  int32_t owner[ROWSET_EXPR_MAX_VALUES];	/* the value a temporary column has at the moment */
  ROWSET_EXPR_VALUE *values;
  ROWSET_EXPR_PROG prog;
  uint32_t v, i, c, step;
  uint16_t elem_size;

  assert (!e->failed && e->step_cnt > 0 && e->block_cnt == 0);
  *index = 0;
  for (v = 0; v < e->value_cnt; v++)
    {
      REX_MADE *made = &e->made[v];

      switch (made->value.kind)
	{
	case REX_COLUMN:
	case REX_TEMP:
	  continue;
	case REX_LITERAL:
	  i = 0;
	  break;
	case REX_BIND:
	case REX_ONCE:
	  i = 1;
	  break;
	default:
	  i = 2;
	  break;
	}
      types[i][cnt[i]] = made->value.type_id;
      flags[i][cnt[i]] = RCOL_FLAG_CONST;
      made->value.col = (uint16_t) cnt[i]++;
    }
  /* values are numbered in the order they begin, but for a right operand, which begins at the step of its block */
  for (step = 0; step < e->step_cnt; step++)
    {
      for (v = 0; v < e->value_cnt; v++)
	{
	  REX_MADE *made = &e->made[v];

	  if (made->value.kind != REX_TEMP || made->first_step != step)
	    {
	      continue;
	    }
	  for (c = 0; c < cnt[3]; c++)
	    {
	      const REX_MADE *last = &e->made[owner[c]];

	      /* a copy of a DB_VALUE points into the column it came from, until the end of the batch */
	      if (last->last_step < step && last->domain == made->domain
		  && last->value.type_id == made->value.type_id && last->is_const == made->is_const
		  && rowset_col_fmt_of_type (made->value.type_id, &elem_size) != RCOL_FMT_DBVAL)
		{
		  break;
		}
	    }
	  if (c == cnt[3])
	    {
	      types[3][c] = made->value.type_id;
	      flags[3][c] = made->is_const ? RCOL_FLAG_CONST : 0;
	      cnt[3]++;
	    }
	  owner[c] = (int32_t) v;
	  made->value.col = (uint16_t) c;
	}
    }

  memset (&prog, 0, sizeof (prog));
  for (i = 0; i < e->step_cnt; i++)
    {
      ROWSET_EXPR_STEP *s = &e->steps[i];

      if (s->op >= REX_FILTER_PART && s->op <= REX_ROWS_NOT_NULL)
	{
	  s->jump = (uint16_t) (e->start_cnt + (s->jump == UINT16_MAX ? e->step_cnt : s->jump));
	}
    }
  memmove (e->steps + e->start_cnt, e->steps, e->step_cnt * sizeof (ROWSET_EXPR_STEP));
  memcpy (e->steps, e->start_steps, e->start_cnt * sizeof (ROWSET_EXPR_STEP));
  prog.step_cnt = (uint16_t) (e->start_cnt + e->step_cnt);
  prog.start_cnt = e->start_cnt;
  prog.step_off = xasl_blob_builder_put (builder, e->steps, prog.step_cnt * sizeof (ROWSET_EXPR_STEP));

  values = (ROWSET_EXPR_VALUE *) db_private_alloc (NULL, MAX (e->value_cnt, 1) * sizeof (ROWSET_EXPR_VALUE));
  if (values == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, e->value_cnt * sizeof (ROWSET_EXPR_VALUE));
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  for (v = 0; v < e->value_cnt; v++)
    {
      values[v] = e->made[v].value;
      values[v].domain = xasl_blob_builder_domain (builder, e->made[v].domain);
      if (values[v].kind == REX_LITERAL)
	{
	  values[v].ref = rex_write_literal (builder, &e->made[v].literal, (DB_TYPE) values[v].type_id);
	}
    }
  prog.value_cnt = e->value_cnt;
  prog.value_off = xasl_blob_builder_put (builder, values, e->value_cnt * sizeof (ROWSET_EXPR_VALUE));
  db_private_free (NULL, values);

  for (i = 0; i < e->compare_cnt; i++)
    {
      e->compares[i].target =
	e->compare_targets[i] != NULL ? xasl_blob_builder_domain (builder, e->compare_targets[i]) : 0;
    }
  prog.compare_cnt = e->compare_cnt;
  prog.compare_off = xasl_blob_builder_put (builder, e->compares, e->compare_cnt * sizeof (ROWSET_EXPR_COMPARE));
  prog.operand_cnt = e->operand_cnt;
  prog.operand_off = xasl_blob_builder_put (builder, e->operands, e->operand_cnt * sizeof (uint16_t));
  for (i = 0; i < e->call_cnt; i++)
    {
      e->calls[i].domain = xasl_blob_builder_domain (builder, e->call_domains[i]);
    }
  prog.call_cnt = e->call_cnt;
  prog.call_off = xasl_blob_builder_put (builder, e->calls, e->call_cnt * sizeof (ROWSET_EXPR_CALL));
  prog.regex_cnt = e->regex_cnt;
  prog.literals_off = rex_write_rowset (builder, types[0], flags[0], cnt[0], 1);
  prog.fixed_off = rex_write_rowset (builder, types[1], flags[1], cnt[1], 1);
  prog.pass_off = rex_write_rowset (builder, types[2], flags[2], cnt[2], 1);
  prog.temps_off = rex_write_rowset (builder, types[3], flags[3], cnt[3], e->rowset->cap);
  prog.flags = e->flags;
  prog.mask_cnt = e->mask_cnt;
  prog.bits_cnt = e->bits_cnt;
  prog.max_level = e->max_level;
  prog.rand_cnt = e->rand_cnt;
  *index = xasl_blob_builder_expr (builder, &prog);
  return builder->error;
}
