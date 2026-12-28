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
 * rowset_expr.c - link, open and run the programs of a plan (CBRD-28933)
 */

#include "rowset_expr.h"

#include <assert.h>
#include <stdlib.h>
#include <string.h>

#include "dbtype.h"
#include "domain_rules.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "language_support.h"
#include "numeric_opfunc.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "page_buffer.h"
#include "rowset_type.h"
#include "runtime_memory.h"
#include "set_object.h"
#include "system_parameter.h"
#include "thread_entry.hpp"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define REX_ALIGN(size, align) (((size) + (align) - 1) & ~(size_t) ((align) - 1))

/* the batch of a step that runs once, and of a step without a row form */
static const ROWSET_MASK rex_One_row = { 1, {1} };

static int rex_once (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows);
static int rex_once_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step);
static int rex_one_cell (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows);
static int rex_run_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row);
static bool rex_is_changing (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, uint32_t value);
static size_t rex_link_prog_size (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog);
static void rex_link_compare (const ROWSET_EXPR_COMPARE * packed, TP_DOMAIN ** domains, DOMAIN_COMPARE * compare);
static size_t rex_collections_size (const XASL_PLAN_BLOB * plan, uint32_t type_id, uint32_t ref);
static int rex_link_value (const XASL_PLAN_BLOB * plan, TP_DOMAIN ** domains, uint32_t domain, uint32_t ref,
			   char **free, DB_VALUE * value);
static int rex_link_literal (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_VALUE * value, TP_DOMAIN ** domains,
			     char **free, ROWSET_COL * col);
static void rex_settle_rule (ROWSET_EXPR_OP op, const ROWSET_EXPR_COMPARE * packed, const DOMAIN_COMPARE * compare,
			     const TP_DOMAIN * a, const TP_DOMAIN * b, const DB_VALUE * constant,
			     ROWSET_EXPR_RULE * rule);
static int rex_link_prog (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, TP_DOMAIN ** domains, char *base,
			  ROWSET_EXPR_LINK * link);
static int rex_bind_value (const DB_VALUE * value, ROWSET_COL * col, const TP_DOMAIN * domain);
static int rex_start (ROWSET_EXPR_STATE * x);
static void rex_settle_rules (ROWSET_EXPR_STATE * x);
static void rex_drop_error (ROWSET_EXPR_STATE * x);
static void rex_keep_row (ROWSET_EXPR_STATE * x, uint32_t row);
static int rex_deep_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, ROWSET_EXPR_ROW_FN fn);
static uint32_t rex_after_failure (ROWSET_EXPR_STATE * x, uint32_t i);
static int rex_check_depth (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row);

/******************************************************************************
 * steps that do not run for each row
 ******************************************************************************/

static ROWSET_EXPR_LOOPS
rex_loops_of (const ROWSET_EXPR_LINK * link, const ROWSET_EXPR_VALUE * values, const ROWSET_EXPR_STEP * step)
{
  ROWSET_EXPR_LOOPS loops = rowset_expr_loops (values, step);

  if ((step->op == REX_CALL || step->op == REX_CAST) && link->calls[step->aux].batch != NULL)
    {
      loops.batch = step->op == REX_CALL ? rowset_expr_call_batch : rowset_expr_cast_batch;
      loops.row = rowset_expr_row_by_batch;
    }
  return loops;
}

/* run a step on cell 0, for the row that needs it */
static int
rex_run_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  const uint32_t cnt = x->cnt;
  int error;

  x->cnt = 1;
  x->row_of_once = row;
  error = rex_loops_of (x->link, x->values, step).batch (x, step, &rex_One_row);
  x->row_of_once = ROWSET_EXPR_NO_ROW;
  x->cnt = cnt;
  return error;
}

static uint32_t
rex_first_row (const ROWSET_MASK * rows)
{
  uint32_t w = 0;

  while (rows->active_bits[w] == 0)
    {
      w++;
    }
  return w * 64U + (uint32_t) __builtin_ctzll (rows->active_bits[w]);
}

/* a value of the execution or of the open: computed when the first row needs it. One that failed is not done */
static int
rex_once (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const uint32_t pass = x->values[step->dst].kind == REX_ONCE ? 1 : x->pass;
  const uint32_t error_cnt = x->error_cnt;
  int error;

  if (x->done[step->dst] == pass || rows->active_cnt == 0)
    {
      return NO_ERROR;
    }
  error = rex_run_one (x, step, rex_first_row (rows));
  if (error == NO_ERROR && x->error_cnt == error_cnt)
    {
      x->done[step->dst] = pass;
    }
  return error;
}

static int
rex_once_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const uint32_t pass = x->values[step->dst].kind == REX_ONCE ? 1 : x->pass;
  const uint32_t error_cnt = x->error_cnt;
  int error;

  if (x->done[step->dst] == pass)
    {
      return NO_ERROR;
    }
  error = rex_run_one (x, step, 0);
  if (error == NO_ERROR && x->error_cnt != error_cnt)
    {
      return ROWSET_EXPR_FAILED;
    }
  if (error == NO_ERROR)
    {
      x->done[step->dst] = pass;
    }
  return error;
}

/* operands that are the same for every row of the batch */
static int
rex_one_cell (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  return rows->active_cnt == 0 ? NO_ERROR : rex_run_one (x, step, rex_first_row (rows));
}

/* the loop for one row of a step that has none of its own */
int
rowset_expr_row_by_batch (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const uint32_t error_cnt = x->error_cnt;
  const int error = x->link->fns[step - x->steps] (x, step, &rex_One_row);

  return error == NO_ERROR && x->error_cnt != error_cnt ? ROWSET_EXPR_FAILED : error;
}

/******************************************************************************
 * collections in memory that their owner gives
 ******************************************************************************/

size_t
rowset_expr_collection_size (uint32_t cnt)
{
  return sizeof (DB_COLLECTION) + sizeof (SETOBJ) + (cnt + COL_BLOCK_SIZE - 1) / COL_BLOCK_SIZE * sizeof (DB_VALUE *)
    + cnt * sizeof (DB_VALUE);
}

/*
 * rowset_expr_collection_init () - an empty collection with room for cnt elements, which setobj_put_value () then puts in
 *   base(in): rowset_expr_collection_size () bytes at ROWSET_VALUE_ALIGN
 *
 * The blocks of set_object.h lie one behind the other, so the elements are one array. No function that takes an element out
 * or puts one more in may see it, for it would allocate a block or free one.
 */
DB_COLLECTION *
rowset_expr_collection_init (char *base, DB_TYPE type, TP_DOMAIN * domain, uint32_t cnt)
{
  const uint32_t blocks = (cnt + COL_BLOCK_SIZE - 1) / COL_BLOCK_SIZE;
  DB_COLLECTION *const collection = (DB_COLLECTION *) base;
  SETOBJ *const set = (SETOBJ *) (collection + 1);
  DB_VALUE *const values = (DB_VALUE *) ((DB_VALUE **) (set + 1) + blocks);
  uint32_t i;

  static_assert (sizeof (DB_COLLECTION) % ROWSET_VALUE_ALIGN == 0 && sizeof (SETOBJ) % ROWSET_VALUE_ALIGN == 0
		 && alignof (DB_VALUE) <= ROWSET_VALUE_ALIGN, "the parts of a collection lie one behind the other");
  memset (base, 0, sizeof (DB_COLLECTION) + sizeof (SETOBJ));
  collection->set = set;
  collection->ref_count = 1;
  set->coltype = type;
  set->domain = domain;
  set->references = collection;
  set->sorted = 1;
  set->array = (DB_VALUE **) (set + 1);
  set->arraytop = set->topblock = (int) blocks - 1;
  set->topblockcount = cnt > 0 ? OFFSET (cnt - 1) : -1;
  for (i = 0; i < blocks; i++)
    {
      set->array[i] = values + i * COL_BLOCK_SIZE;
    }
  return collection;
}

/* the order of col_sort (), with the NULLs behind the others */
static int
rex_compare_elements (const void *a, const void *b)
{
  const DB_VALUE *const v1 = (const DB_VALUE *) a, *const v2 = (const DB_VALUE *) b;

  if (DB_IS_NULL (v1) || DB_IS_NULL (v2))
    {
      return (int) DB_IS_NULL (v1) - (int) DB_IS_NULL (v2);
    }
  return domain_compare_by_type_pair (v1, v2, 0, 1, NULL);
}

/* as setobj_sort (), which would give the collection blocks of the thread's heap */
void
rowset_expr_collection_sort (DB_COLLECTION * collection)
{
  if (!collection->set->sorted)
    {
      qsort (collection->set->array[0], (size_t) collection->set->size, sizeof (DB_VALUE), rex_compare_elements);
      collection->set->sorted = 1;
    }
}

/******************************************************************************
 * the link
 ******************************************************************************/

/* the value changes with the row; the others are constant columns */
static bool
rex_is_changing (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, uint32_t value)
{
  const ROWSET_EXPR_VALUE *v = &rowset_expr_values (plan, prog)[value];

  return v->kind == REX_COLUMN
    || (v->kind == REX_TEMP
	&& !(rowset_desc_cols (rowset_expr_desc (plan, prog->temps_off))[v->col].flags & RCOL_FLAG_CONST));
}

/* the bytes of a constant collection and of those in it; 0 for another literal */
static size_t
rex_collections_size (const XASL_PLAN_BLOB * plan, uint32_t type_id, uint32_t ref)
{
  const ROWSET_EXPR_LITERAL *literal = rowset_expr_literal (plan, ref);
  const ROWSET_EXPR_ELEMENT *elements = (const ROWSET_EXPR_ELEMENT *) (literal + 1);
  const uint32_t cnt = literal->size / sizeof (ROWSET_EXPR_ELEMENT);
  size_t size;
  uint32_t i;

  if (!TP_IS_SET_TYPE (type_id) || literal->is_null)
    {
      return 0;
    }
  size = rowset_expr_collection_size (cnt);
  for (i = 0; i < cnt; i++)
    {
      size += rex_collections_size (plan, elements[i].type_id, elements[i].ref);
    }
  return size;
}

static size_t
rex_link_prog_size (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog)
{
  const ROWSET_DESC *literals = rowset_expr_desc (plan, prog->literals_off);
  const ROWSET_EXPR_VALUE *values = rowset_expr_values (plan, prog);
  size_t size = prog->step_cnt * (sizeof (ROWSET_EXPR_FN) + sizeof (ROWSET_EXPR_ROW_FN));
  uint32_t v;

  size = REX_ALIGN (size, ROWSET_ARRAY_ALIGN) + prog->compare_cnt * sizeof (DOMAIN_COMPARE);
  size += prog->compare_cnt * sizeof (ROWSET_EXPR_RULE);
  size = REX_ALIGN (size + prog->call_cnt * sizeof (ROWSET_EXPR_CALLED), ROWSET_ARRAY_ALIGN);
  size += literals != NULL ? (size_t) rowset_layout (literals, NULL) : 0;
  for (v = 0; v < prog->value_cnt; v++)
    {
      size += values[v].kind == REX_LITERAL ? rex_collections_size (plan, values[v].type_id, values[v].ref) : 0;
    }
  return size;
}

/* what rowset_expr_link () takes from the arena, at most */
size_t
rowset_expr_link_size (const XASL_PLAN_BLOB * plan)
{
  size_t size = plan->expr_cnt * sizeof (ROWSET_EXPR_LINK) + ROWSET_ARRAY_ALIGN;
  uint32_t i;

  for (i = 0; i < plan->expr_cnt; i++)
    {
      size += rex_link_prog_size (plan, rowset_expr_prog (plan, i)) + ROWSET_ARRAY_ALIGN;
    }
  return plan->expr_cnt > 0 ? size : 0;
}

/* as the unpack of a stream looks a decided comparison up (stx_unpack_decided_compare ()) */
static void
rex_link_compare (const ROWSET_EXPR_COMPARE * packed, TP_DOMAIN ** domains, DOMAIN_COMPARE * compare)
{
  int side;

  *compare = DOMAIN_COMPARE ();
  compare->method = packed->method;
  compare->coercion = packed->coercion;
  compare->first = packed->first;
  compare->source[0] = packed->source[0];
  compare->source[1] = packed->source[1];
  compare->converted_first = packed->converted_first;
  compare->rank = packed->rank;
  compare->collation = packed->collation;
  compare->codeset_side = packed->codeset_side;
  for (side = 0; side < 2; side++)
    {
      if (packed->converts & (1 << side))
	{
	  compare->target[side] = domains[packed->target];
	  compare->conv[side] = domain_compare_converter ((DB_TYPE) compare->source[side], domains[packed->target]);
	}
    }
  if (compare->method == DOMAIN_COMPARE_DIRECT || compare->method == DOMAIN_COMPARE_CONVERT
      || compare->method == DOMAIN_COMPARE_COLLATIONS)
    {
      compare->cmp = domain_compare_cmp (compare);
    }
  domain_compare_set_operator_functions (compare);
}

/* the domain has the element */
static int
rex_check_enum (const TP_DOMAIN * domain, uint32_t number)
{
  return number <= (uint32_t) DOM_GET_ENUM_ELEMS_COUNT (domain) ? NO_ERROR
    : xasl_plan_corrupt ("a literal is no element of its domain");
}

/* where the bytes of a literal of a SLICE column are; the number of the bits stands before those of a BIT */
static void
rex_literal_slice (const ROWSET_EXPR_LITERAL * literal, int type_id, ROWSET_SLICE * slice)
{
  slice->ptr = (const char *) (literal + 1);
  slice->len = literal->size;
  slice->flags = literal->slice_flags;
  if (rowset_type_is_bits (type_id))
    {
      slice->len = *(const uint32_t *) slice->ptr;
      slice->ptr += sizeof (uint32_t);
    }
}

/*
 * rex_link_value () - a literal as a value, which points into the plan and into the link
 *   return: NO_ERROR, ER_QPROC_CORRUPT_PLAN_BLOB or ER_OUT_OF_VIRTUAL_MEMORY
 *   domain(in), ref(in): its domain in the table, and where it is
 *   free(in/out): the memory for collections (rex_collections_size ())
 *   value(out):
 */
static int
rex_link_value (const XASL_PLAN_BLOB * plan, TP_DOMAIN ** domains, uint32_t domain, uint32_t ref, char **free,
		DB_VALUE * value)
{
  const ROWSET_EXPR_LITERAL *literal = rowset_expr_literal (plan, ref);
  const char *const bytes = (const char *) (literal + 1);
  const uint32_t number = literal->size >= sizeof (uint32_t) ? *(const uint32_t *) bytes : 0;
  TP_DOMAIN *const d = domains[domain];
  const DB_TYPE type = TP_DOMAIN_TYPE (d);
  ROWSET_SLICE slice;
  int error = NO_ERROR;

  if (literal->is_null)
    {
      db_make_null (value);
      return NO_ERROR;
    }
  switch (type)
    {
    case DB_TYPE_SET:
    case DB_TYPE_MULTISET:
    case DB_TYPE_SEQUENCE:
      {
	const ROWSET_EXPR_ELEMENT *elements = (const ROWSET_EXPR_ELEMENT *) bytes;
	const uint32_t cnt = literal->size / sizeof (ROWSET_EXPR_ELEMENT);
	DB_COLLECTION *const collection = rowset_expr_collection_init (*free, type, d, cnt);
	DB_VALUE element;
	uint32_t i;

	*free += rowset_expr_collection_size (cnt);
	for (i = 0; i < cnt; i++)
	  {
	    if (TP_DOMAIN_TYPE (domains[elements[i].domain]) != (DB_TYPE) elements[i].type_id)
	      {
		return xasl_plan_corrupt ("an element of a collection has a domain of another type");
	      }
	    error = rex_link_value (plan, domains, elements[i].domain, elements[i].ref, free, &element);
	    if (error != NO_ERROR)
	      {
		return error;
	      }
	    if (TP_IS_SET_TYPE (elements[i].type_id) && !DB_IS_NULL (&element))
	      {
		rowset_expr_collection_sort (db_get_set (&element));
	      }
	    /* as or_get_set (), which leaves out an element that is not taken */
	    if (setobj_put_value (collection->set, (int) i, &element) < 0 && er_errid () == ER_OUT_OF_VIRTUAL_MEMORY)
	      {
		return ER_OUT_OF_VIRTUAL_MEMORY;
	      }
	  }
	set_make_collection (value, collection);
	break;
      }
    case DB_TYPE_NUMERIC:
    case DB_TYPE_BIT:
    case DB_TYPE_VARBIT:
      rex_literal_slice (literal, type, &slice);
      error = rowset_slice_dbval (type, d, &slice, value);
      break;
    case DB_TYPE_ENUMERATION:
      error = db_make_enumeration (value, (unsigned short) number, bytes + sizeof (number),
				   (int) (literal->size - sizeof (number)), TP_DOMAIN_CODESET (d),
				   TP_DOMAIN_COLLATION (d));
      break;
    case DB_TYPE_CHAR:
      error = db_make_char (value, d->precision, bytes, (int) literal->size, TP_DOMAIN_CODESET (d),
			    TP_DOMAIN_COLLATION (d));
      break;
    case DB_TYPE_VARCHAR:
      error = db_make_varchar (value, d->precision, bytes, (int) literal->size, TP_DOMAIN_CODESET (d),
			       TP_DOMAIN_COLLATION (d));
      break;
    default:
      /* of a fixed size */
      error = db_value_domain_init (value, type, d->precision, d->scale);
      memcpy (&value->data, bytes, literal->size);
      value->domain.general_info.is_null = 0;
      break;
    }
  value->need_clear = false;
  return error;
}

static int
rex_link_literal (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_VALUE * value, TP_DOMAIN ** domains, char **free,
		  ROWSET_COL * col)
{
  const ROWSET_EXPR_LITERAL *literal = rowset_expr_literal (plan, value->ref);
  const char *bytes = (const char *) (literal + 1);

  if (literal->is_null)
    {
      col->null_bits[0] = 1;
      return NO_ERROR;
    }
  switch (col->fmt)
    {
    case RCOL_FMT_FIXED:
      memcpy (col->data, bytes, col->elem_size);	/* the low half of the number of an ENUM */
      return col->type_id == DB_TYPE_ENUMERATION ? rex_check_enum (domains[value->domain], *(const uint32_t *) bytes)
	: NO_ERROR;
    case RCOL_FMT_SLICE:
      rex_literal_slice (literal, col->type_id, (ROWSET_SLICE *) col->data);
      break;
    default:
      return rex_link_value (plan, domains, value->domain, value->ref, free, (DB_VALUE *) col->data);
    }
  return NO_ERROR;
}

/*
 * rex_settle_rule () - how a comparison goes for values of these domains
 *   a(in), b(in): those of the two values: for REX_SOME the value and the collection
 *   constant(in): REX_SOME: the collection when it is a constant of the statement, else NULL
 */
static void
rex_settle_rule (ROWSET_EXPR_OP op, const ROWSET_EXPR_COMPARE * packed, const DOMAIN_COMPARE * compare,
		 const TP_DOMAIN * a, const TP_DOMAIN * b, const DB_VALUE * constant, ROWSET_EXPR_RULE * rule)
{
  DOMAIN_COMPARE_KEY key;

  switch (op)
    {
    case REX_COMPARE:
      rowset_str_cmp_settle (compare, a, b, &rule->compare);
      break;
    case REX_LIKE:
      rowset_str_like_settle (a, b, &rule->like);
      break;
    default:
      assert (op == REX_SOME);
      domain_compare_key_of (a, &key);
      rule->some.row = domain_compare_key_row (&key);
      rule->some.each = constant != NULL && rule->some.row >= 0
	? domain_compare_row_elements (rule->some.row, db_get_set (constant)) : NULL;
      rule->some.op = (REL_OP) (packed->rel_op - R_EQ_SOME + R_EQ);
      break;
    }
}

/* a comparison the compiler decided is run without a look at its values (domain_rules.h), so one that is not that of their
 * domains would read them as what they are not */
static int
rex_check_decision (const TP_DOMAIN * a, const TP_DOMAIN * b, const DOMAIN_COMPARE * compare)
{
  const TP_DOMAIN *const domains[2] = { a, b };
  DOMAIN_COMPARE decided;
  bool by_type;
  const int error = domain_decide_comparison (domains, &decided, &by_type);

  if (error != NO_ERROR)
    {
      return error;
    }
  domain_compare_set_operator_functions (&decided);
  return by_type && domain_compare_equal (&decided, compare) ? NO_ERROR
    : xasl_plan_corrupt ("a comparison is not that of its values");
}

/* the value when it is a constant collection of the statement, else NULL */
static DB_VALUE *
rex_constant_collection (const ROWSET_EXPR_VALUE * values, uint32_t value, const ROWSET * literals)
{
  const ROWSET_EXPR_VALUE *const v = &values[value];

  return v->kind != REX_LITERAL || !TP_IS_SET_TYPE (v->type_id) || (literals->cols[v->col]->null_bits[0] & 1) ? NULL
    : (DB_VALUE *) literals->cols[v->col]->data;
}

/* a step that compares whole collections would sort them, and all threads read the literals: sort them now. Only REX_SOME
 * takes the elements as they come */
static void
rex_sort_literals (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, const ROWSET_EXPR_STEP * step,
		   ROWSET * literals)
{
  const ROWSET_EXPR_VALUE *values = rowset_expr_values (plan, prog);
  const uint16_t *operands = rowset_expr_operands (plan, prog);
  const uint16_t names[2] = { step->a, step->b };
  const bool names_operands = (rowset_expr_step_facts (step->op)->facts & REX_STEP_OPERANDS) != 0;
  const uint16_t *read = names_operands ? operands + step->a : names;
  const uint32_t cnt = names_operands ? step->b
    : (step->op == REX_COMPARE || step->op == REX_SUBSET) ? 2 : step->op == REX_SOME ? 1 : 0;
  uint32_t i;

  for (i = 0; i < cnt; i++)
    {
      DB_VALUE *const value = read[i] == ROWSET_EXPR_NONE ? NULL : rex_constant_collection (values, read[i], literals);

      if (value != NULL)
	{
	  rowset_expr_collection_sort (db_get_set (value));
	}
    }
}

/* the domain of the operand i of a call; NULL for one that is not there */
static const TP_DOMAIN *
rex_operand_domain (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, TP_DOMAIN ** domains,
		    const ROWSET_EXPR_STEP * step, uint32_t i)
{
  const uint16_t operand = step->op == REX_CAST ? step->a : i < step->b
    ? rowset_expr_operands (plan, prog)[step->a + i] : ROWSET_EXPR_NONE;

  return operand == ROWSET_EXPR_NONE ? NULL : domains[rowset_expr_values (plan, prog)[operand].domain];
}

/* the number that the operator makes is converted only to a wider type, which a loop can make at once */
static bool
rex_result_widens (const ARITH_OP * op, int dst_type_id)
{
  const int rank = arith_decides_arith (op) ? rowset_type_rank (op->decided.arith.type) : 0;

  return rank != 0 && rank < rowset_type_rank (dst_type_id);
}

/* the operands of a concatenation, one behind the other, are a value of its domain as they are: its conversions change nothing
 * but the pad characters that a CHAR lacks, which the loop adds */
static bool
rex_concat_fits (const ARITH_OP * op, const TP_DOMAIN * const *sources)
{
  const TP_DOMAIN *const to = op->domain;
  INT64 precision = 0;
  int i;

  if ((op->opcode != T_CONCAT_WS && !arith_op_concatenates (op->opcode, TP_DOMAIN_TYPE (to)))
      || TP_DOMAIN_TYPE (to) != DB_TYPE_VARCHAR)
    {
      return false;
    }
  for (i = 0; i < 3; i++)
    {
      if (sources[i] == NULL)
	{
	  continue;
	}
      if (!TP_IS_CHAR_TYPE (TP_DOMAIN_TYPE (sources[i])) || TP_DOMAIN_CODESET (sources[i]) != TP_DOMAIN_CODESET (to)
	  || TP_DOMAIN_COLLATION (sources[i]) != TP_DOMAIN_COLLATION (to))
	{
	  return false;
	}
      precision +=
	sources[i]->precision == TP_FLOATING_PRECISION_VALUE ? DB_MAX_VARCHAR_PRECISION : sources[i]->precision;
    }
  return to->precision == TP_FLOATING_PRECISION_VALUE || to->precision == DB_MAX_VARCHAR_PRECISION
    || precision <= to->precision;
}

/* what the unpack of a tree finds for its node (stx_build_arith_type ()), for the call of a step */
static int
rex_link_call (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, TP_DOMAIN ** domains,
	       const ROWSET_EXPR_STEP * step, ROWSET_EXPR_CALLED * called)
{
  const ROWSET_EXPR_CALL *const call = &rowset_expr_calls (plan, prog)[step->aux];
  const TP_DOMAIN *const sources[3] = { rex_operand_domain (plan, prog, domains, step, 0),
    rex_operand_domain (plan, prog, domains, step, 1), rex_operand_domain (plan, prog, domains, step, 2)
  };
  const bool is_field = call->code == T_FIELD;
  int k, error;

  called->call = call;
  called->batch = NULL;
  called->op = ARITH_OP ();
  called->op.domain = domains[call->domain];
  switch (call->kind)
    {
    case REX_CALL_CAST:
    case REX_CALL_CONVERT:
      /* the converter of the operand (stx_build_regu_variable ()) or of the operator that casts it */
      called->op.conv_type[0] = TP_DOMAIN_TYPE (sources[0]);
      called->op.conv[0] = call->kind == REX_CALL_CAST
	? tp_value_find_converter (TP_DOMAIN_TYPE (sources[0]), called->op.domain, DOMAIN_CONVERT_ASSIGN)
	: fetch_find_operand_converter (sources[0], called->op.domain, call->code);
      /* an operand can have a stricter conversion than a cast */
      if (sources[0] != NULL && called->op.conv[0] != NULL
	  && rowset_expr_values (plan, prog)[step->dst].type_id == (uint32_t) TP_DOMAIN_TYPE (called->op.domain)
	  && called->op.conv[0] == tp_value_find_converter (TP_DOMAIN_TYPE (sources[0]), called->op.domain,
							    DOMAIN_CONVERT_ASSIGN))
	{
	  called->batch = rowset_fn_find_cast (TP_DOMAIN_TYPE (sources[0]), TP_DOMAIN_TYPE (called->op.domain));
	}
      return NO_ERROR;
    case REX_CALL_FUNCTION:
      called->function = qdata_value_function ((FUNC_CODE) call->code);
      return NO_ERROR;
    default:
      break;
    }
  called->op.opcode = (OPERATOR_TYPE) call->code;
  called->op.misc_operand = (MISC_OPERAND) call->misc;
  called->op.fails = call->fails;
  if (call->fails != NO_ERROR)
    {
      return NO_ERROR;
    }
  called->body = fetch_arith_op (called->op.opcode);
  fetch_arith_find_converters (&called->op, sources, sources[1] != NULL);
  if (arith_decides_arith (&called->op))
    {
      const DOMAIN_OPERAND operands[2] = {
	{sources[0], TP_DOMAIN_TYPE (sources[0]), -1, false}, {sources[1], TP_DOMAIN_TYPE (sources[1]), -1, false}
      };
      DOMAIN_OPERAND_COERCION coercion = DOMAIN_OPERAND_COERCION ();

      domain_resolve_operand_coercion (called->op.opcode, operands, &coercion);
      called->op.decided.arith = coercion.arith;
    }
  else if (is_field || call->code == T_NULLIF || call->code == T_LEAST || call->code == T_GREATEST)
    {
      for (k = 0; k < (is_field ? 2 : 1); k++)
	{
	  const TP_DOMAIN *const pair[2] = { sources[is_field ? 2 : 0], sources[is_field ? k : 1] };
	  bool by_type;

	  error = domain_decide_comparison (pair, &called->compares[k], &by_type);
	  if (error != NO_ERROR || !by_type)
	    {
	      return error != NO_ERROR ? error : xasl_plan_corrupt ("an operator compares values of no fixed type");
	    }
	  domain_compare_set_operator_functions (&called->compares[k]);
	}
      called->op.decided.compares = called->compares;
    }
  fetch_arith_find_result_converter (&called->op);
  if (((called->op.conv[0] == NULL && called->op.conv[1] == NULL && called->op.conv[2] == NULL
	&& (called->op.result_conv == NULL
	    || rex_result_widens (&called->op, rowset_expr_values (plan, prog)[step->dst].type_id)))
       || (called->op.domain != NULL && rex_concat_fits (&called->op, sources))) && step->b <= ROWSET_FN_ARGS)
    {
      int types[ROWSET_FN_ARGS];

      for (k = 0; k < (int) ROWSET_FN_ARGS; k++)
	{
	  types[k] = sources[k] == NULL ? RFN_ABSENT : (int) TP_DOMAIN_TYPE (sources[k]);
	}
      called->batch = rowset_fn_find (call->code, rowset_expr_values (plan, prog)[step->dst].type_id, types);
    }
  return NO_ERROR;
}

static int
rex_link_prog (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, TP_DOMAIN ** domains, char *base,
	       ROWSET_EXPR_LINK * link)
{
  const ROWSET_EXPR_STEP *steps = rowset_expr_steps (plan, prog);
  const ROWSET_EXPR_VALUE *values = rowset_expr_values (plan, prog);
  const ROWSET_DESC *literals = rowset_expr_desc (plan, prog->literals_off);
  ROWSET_EXPR_FN *fns = (ROWSET_EXPR_FN *) base;
  ROWSET_EXPR_ROW_FN *row_fns = (ROWSET_EXPR_ROW_FN *) (fns + prog->step_cnt);
  DOMAIN_COMPARE *compares;
  ROWSET_EXPR_RULE *rules;
  ROWSET_EXPR_CALLED *calls;
  uint32_t i;
  int error;

  compares = (DOMAIN_COMPARE *) (base + REX_ALIGN ((char *) (row_fns + prog->step_cnt) - base, ROWSET_ARRAY_ALIGN));
  rules = (ROWSET_EXPR_RULE *) (compares + prog->compare_cnt);
  link->fns = fns;
  link->row_fns = row_fns;
  link->compares = compares;
  link->rules = rules;
  calls = (ROWSET_EXPR_CALLED *) (rules + prog->compare_cnt);
  link->calls = calls;
  link->domains = domains;
  link->literals = NULL;

  for (i = 0; i < prog->value_cnt; i++)
    {
      if (TP_DOMAIN_TYPE (domains[values[i].domain])
	  != (values[i].type_id == ROWSET_TYPE_NUMBERS ? DB_TYPE_NUMERIC : (DB_TYPE) values[i].type_id))
	{
	  return xasl_plan_corrupt ("a value of a program has a domain of another type");
	}
    }
  if (literals != NULL)
    {
      ROWSET *rs = (ROWSET *) (base + REX_ALIGN ((char *) (calls + prog->call_cnt) - base, ROWSET_ARRAY_ALIGN));
      char *free = (char *) rs + rowset_layout (literals, (char *) rs);

      for (i = 0; i < prog->value_cnt; i++)
	{
	  if (values[i].kind == REX_LITERAL)
	    {
	      rs->cols[values[i].col]->domain = domains[values[i].domain];
	      error = rex_link_literal (plan, &values[i], domains, &free, rs->cols[values[i].col]);
	      if (error != NO_ERROR)
		{
		  return error;
		}
	    }
	}
      rs->cnt = 1;
      rowset_mask_fill (rs);
      link->literals = rs;
    }

  for (i = 0; i < prog->compare_cnt; i++)
    {
      rex_link_compare (&rowset_expr_compares (plan, prog)[i], domains, &compares[i]);
    }
  for (i = 0; i < prog->step_cnt; i++)
    {
      const ROWSET_EXPR_STEP *step = &steps[i];
      const uint32_t facts = rowset_expr_step_facts (step->op)->facts;
      ROWSET_EXPR_LOOPS loops;

      if (step->op == REX_COMPARE)
	{
	  error =
	    rex_check_decision (domains[values[step->a].domain], domains[values[step->b].domain], &compares[step->aux]);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}
      if (step->op == REX_COMPARE || step->op == REX_LIKE || step->op == REX_SOME)
	{
	  rex_settle_rule ((ROWSET_EXPR_OP) step->op, &rowset_expr_compares (plan, prog)[step->aux],
			   &compares[step->aux], domains[values[step->a].domain], domains[values[step->b].domain],
			   step->op == REX_SOME ? rex_constant_collection (values, step->b, link->literals) : NULL,
			   &rules[step->aux]);
	}
      if (step->op == REX_CALL || step->op == REX_CAST)
	{
	  error = rex_link_call (plan, prog, domains, step, &calls[step->aux]);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}
      rex_sort_literals (plan, prog, step, link->literals);
      loops = rex_loops_of (link, values, step);
      fns[i] = loops.batch;
      row_fns[i] = loops.row;
      if ((facts & REX_STEP_CONSTANT) && !rex_is_changing (plan, prog, step->dst))
	{
	  if (values[step->dst].kind == REX_TEMP)
	    {
	      fns[i] = rex_one_cell;
	    }
	  else if (i >= prog->start_cnt)
	    {
	      fns[i] = rex_once;
	      row_fns[i] = rex_once_row;
	    }
	}
      assert (fns[i] != NULL);
    }
  return NO_ERROR;
}

/*
 * rowset_expr_link () - make what the programs of a plan name in this process
 *   return: NO_ERROR, ER_QPROC_CORRUPT_PLAN_BLOB or ER_OUT_OF_VIRTUAL_MEMORY
 *   plan(in): a plan xasl_plan_validate () accepted
 *   domains(in): its domains, linked
 *   arena(in/out): what the table lies in; rowset_expr_link_size () bytes are enough
 *   links(out): one for each program; NULL for a plan without one
 */
int
rowset_expr_link (const XASL_PLAN_BLOB * plan, TP_DOMAIN ** domains, struct rtmem_arena *arena,
		  ROWSET_EXPR_LINK ** links)
{
  char *base;
  uint32_t i;
  int error;

  *links = NULL;
  if (plan->expr_cnt == 0)
    {
      return NO_ERROR;
    }
  *links = (ROWSET_EXPR_LINK *) rtmem_arena_alloc (arena, plan->expr_cnt * sizeof (ROWSET_EXPR_LINK), 16);
  if (*links == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  for (i = 0; i < plan->expr_cnt; i++)
    {
      const ROWSET_EXPR_PROG *prog = rowset_expr_prog (plan, i);
      const size_t size = rex_link_prog_size (plan, prog);

      base = (char *) rtmem_arena_alloc (arena, size, ROWSET_ARRAY_ALIGN);
      if (base == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      memset (base, 0, size);
      error = rex_link_prog (plan, prog, domains, base, &(*links)[i]);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  return NO_ERROR;
}

/******************************************************************************
 * the state in the context
 ******************************************************************************/

/* the operands of the call that has most */
static uint32_t
rex_max_args (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog)
{
  const ROWSET_EXPR_STEP *steps = rowset_expr_steps (plan, prog);
  uint32_t i, most = 0;

  for (i = 0; prog->call_cnt > 0 && i < prog->step_cnt; i++)
    {
      most = MAX (most, steps[i].op == REX_CAST ? 1U : steps[i].op == REX_CALL ? MAX (steps[i].b, 4U) : 0U);
    }
  return most;
}

/* the parts of a state, each aligned to a cache line */
typedef struct rex_state_parts
{
  size_t tables;		/* pointers, marks and generators */
  size_t bits;
  size_t masks;
  size_t rowsets[3];		/* fixed, pass, temps */
  size_t size;
} REX_STATE_PARTS;

static void
rex_state_parts (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog, REX_STATE_PARTS * parts)
{
  const uint32_t desc_off[3] = { prog->fixed_off, prog->pass_off, prog->temps_off };
  const ROW_SOURCE *node = xasl_plan_node (plan, plan->root_off);
  size_t size;
  int i;

  while (node->node_id != prog->node_id)
    {
      node = xasl_plan_next_node (plan, node);
    }
  parts->tables = REX_ALIGN (sizeof (ROWSET_EXPR_STATE), ROWSET_ARRAY_ALIGN);
  size = parts->tables + prog->rand_cnt * sizeof (struct drand48_data)
    + rex_max_args (plan, prog) * (sizeof (DB_VALUE) + sizeof (DB_VALUE *))
    + prog->value_cnt * (sizeof (ROWSET_COL *) + sizeof (ROWSET *) + sizeof (uint32_t))
    + prog->mask_cnt * sizeof (ROWSET_MASK *) + prog->regex_cnt * sizeof (cub_compiled_regex *)
    + prog->compare_cnt * (sizeof (ROWSET_EXPR_RULE *) + sizeof (ROWSET_EXPR_RULE));
  parts->bits = REX_ALIGN (size, ROWSET_ARRAY_ALIGN);
  size = parts->bits + prog->bits_cnt * 2 * sizeof (uint64_t)
    * ROWSET_EXPR_WORDS (rowset_expr_desc (plan, node->out_desc_off)->cap);
  parts->masks = REX_ALIGN (size, ROWSET_ARRAY_ALIGN);
  size = REX_ALIGN (parts->masks + (prog->mask_cnt - 1) * sizeof (ROWSET_MASK), ROWSET_ARRAY_ALIGN);
  for (i = 0; i < 3; i++)
    {
      parts->rowsets[i] = size;
      size +=
	desc_off[i] != XASL_PLAN_NULL_OFF ? (size_t) rowset_layout (rowset_expr_desc (plan, desc_off[i]), NULL) : 0;
    }
  parts->size = size;
}

/* the bytes of the context block for the states of the programs; they start at a cache line */
size_t
rowset_expr_states_size (const XASL_PLAN_BLOB * plan)
{
  REX_STATE_PARTS parts;
  size_t size = 0;
  uint32_t i;

  for (i = 0; i < plan->expr_cnt; i++)
    {
      rex_state_parts (plan, rowset_expr_prog (plan, i), &parts);
      size += parts.size;
    }
  return size;
}

/*
 * rowset_expr_layout () - lay out the states of the programs in a new context
 *   run(in): the execution of the context; its rowsets are laid out and share their columns
 *   links(in): the link table of the plan's programs
 *   rowset_of(in): gives the output rowset of a node
 *   states(out): one for each program
 *   base(in): rowset_expr_states_size () zeroed bytes at a cache line
 */
void
rowset_expr_layout (const EXEC_RUN * run, const ROWSET_EXPR_LINK * links, ROWSET_EXPR_NODE_FN rowset_of,
		    ROWSET_EXPR_STATE ** states, char *base)
{
  const XASL_PLAN_BLOB *plan = run->plan;
  uint32_t i, v;

  for (i = 0; i < plan->expr_cnt; i++)
    {
      const ROWSET_EXPR_PROG *prog = rowset_expr_prog (plan, i);
      const ROWSET_EXPR_VALUE *values = rowset_expr_values (plan, prog);
      const uint32_t desc_off[3] = { prog->fixed_off, prog->pass_off, prog->temps_off };
      ROWSET *rowsets[3] = { NULL, NULL, NULL };
      ROWSET_EXPR_STATE *x = (ROWSET_EXPR_STATE *) base;
      REX_STATE_PARTS parts;

      rex_state_parts (plan, prog, &parts);
      for (v = 0; v < 3; v++)
	{
	  if (desc_off[v] != XASL_PLAN_NULL_OFF)
	    {
	      rowsets[v] = (ROWSET *) (base + parts.rowsets[v]);
	      (void) rowset_layout (rowset_expr_desc (plan, desc_off[v]), (char *) rowsets[v]);
	      rowsets[v]->arena.heap_id = &run->heap_id;
	    }
	}
      x->link = &links[i];
      x->prog = prog;
      x->steps = rowset_expr_steps (plan, prog);
      x->values = values;
      x->run = run;
      x->rs = rowset_of (run, prog->node_id);
      x->words = ROWSET_EXPR_WORDS (x->rs->cap);
      x->start_cnt = prog->start_cnt;
      x->step_cnt = prog->step_cnt;
      x->max_level = prog->max_level;
      x->fixed = rowsets[0];
      x->pass_rs = rowsets[1];
      x->temps = rowsets[2];
      x->error_row = ROWSET_EXPR_NO_ROW;
      x->row_of_once = ROWSET_EXPR_NO_ROW;

      x->rands = (struct drand48_data *) (base + parts.tables);
      x->args = (DB_VALUE *) (x->rands + prog->rand_cnt);
      x->arg_ptrs = (DB_VALUE **) (x->args + rex_max_args (plan, prog));
      x->vals = (ROWSET_COL **) (x->arg_ptrs + rex_max_args (plan, prog));
      x->outer = (ROWSET **) (x->vals + prog->value_cnt);
      x->masks = (ROWSET_MASK **) (x->outer + prog->value_cnt);
      x->regexes = (cub_compiled_regex **) (x->masks + prog->mask_cnt);
      x->rules = (const ROWSET_EXPR_RULE **) (x->regexes + prog->regex_cnt);
      x->own_rules = (ROWSET_EXPR_RULE *) (x->rules + prog->compare_cnt);
      x->done = (uint32_t *) (x->own_rules + prog->compare_cnt);
      x->bits = (uint64_t *) (base + parts.bits);
      x->masks[0] = &x->rs->mask;
      for (v = 1; v < prog->mask_cnt; v++)
	{
	  x->masks[v] = (ROWSET_MASK *) (base + parts.masks) + (v - 1);
	}
      for (v = 0; v < prog->compare_cnt; v++)
	{
	  x->rules[v] = &x->link->rules[v];
	}
      for (v = 0; v < prog->value_cnt; v++)
	{
	  ROWSET *const of_kind[REX_VALUE_KIND_MAX] =
	    { x->rs, x->link->literals, x->fixed, x->fixed, x->pass_rs, x->pass_rs, x->temps };

	  x->vals[v] = of_kind[values[v].kind]->cols[values[v].col];
	  if (values[v].kind == REX_OUTER)
	    {
	      x->outer[v] = rowset_of (run, values[v].ref);
	    }
	  else if (values[v].kind == REX_ONCE || values[v].kind == REX_PASS || values[v].kind == REX_TEMP)
	    {
	      x->vals[v]->domain = x->link->domains[values[v].domain];
	    }
	}
      for (v = 0; v < prog->step_cnt; v++)
	{
	  if (x->steps[v].op >= REX_SET_NULL && values[x->steps[v].dst].kind == REX_COLUMN)
	    {
	      /* the program is the producer of the column */
	      x->vals[x->steps[v].dst]->domain = x->link->domains[values[x->steps[v].dst].domain];
	    }
	}
      if (x->temps != NULL)
	{
	  for (v = 0; v < x->temps->col_cnt; v++)
	    {
	      x->temps_own |= x->temps->cols[v]->fmt == RCOL_FMT_DBVAL;
	    }
	}
      /* what is computed once is one row; it stays when a batch ends */
      if (x->fixed != NULL)
	{
	  x->fixed->cnt = 1;
	}
      if (x->pass_rs != NULL)
	{
	  x->pass_rs->cnt = 1;
	}
      states[i] = x;
      base += parts.size;
    }
}

/*
 * rowset_expr_release () - the end of an execution: nothing of it stays in the state
 *
 * No value of fixed or pass is cleared: they own none (rowset_expr.h). Any thread of the query can call it.
 */
void
rowset_expr_release (ROWSET_EXPR_STATE * x)
{
  uint32_t v;

  rex_drop_error (x);
  for (v = 0; v < x->prog->regex_cnt; v++)
    {
      delete x->regexes[v];

      x->regexes[v] = NULL;
    }
  qdata_free_class_stats_memo (&x->vd);
  if (x->fixed != NULL)
    {
      rowset_arena_reset (&x->fixed->arena);
    }
  if (x->pass_rs != NULL)
    {
      rowset_arena_reset (&x->pass_rs->arena);
    }
  for (v = 0; v < x->prog->value_cnt; v++)
    {
      ROWSET_COL *col = x->vals[v];

      switch (x->values[v].kind)
	{
	case REX_OUTER:
	  col->data = NULL;
	  col->domain = NULL;
	  break;
	case REX_BIND:
	case REX_ONCE:
	case REX_PASS:
	  col->null_bits[0] = 1;
	  if (col->fmt == RCOL_FMT_SLICE)
	    {
	      memset (col->data, 0, sizeof (ROWSET_SLICE));
	    }
	  else if (col->fmt == RCOL_FMT_DBVAL)
	    {
	      db_make_null ((DB_VALUE *) col->data);
	    }
	  break;
	default:
	  break;
	}
    }
  x->opened = false;
  x->thread_p = NULL;
}

/******************************************************************************
 * the start of an execution and of a pass
 ******************************************************************************/

/* cell 0 of a constant column from a value that lives as long as the execution. The column takes the type and the
 * domain of the value: a string can be of another type than the plan expects (rowset_string.h) */
static int
rex_bind_value (const DB_VALUE * value, ROWSET_COL * col, const TP_DOMAIN * domain)
{
  col->domain = domain;
  col->type_id = (uint8_t) TP_DOMAIN_TYPE (domain);
  col->null_bits[0] = DB_IS_NULL (value) ? 1 : 0;
  if (DB_IS_NULL (value))
    {
      return NO_ERROR;
    }
  switch (col->fmt)
    {
    case RCOL_FMT_FIXED:
      /* the member of the value's data is the C type of the cell (rowset.h) */
      if (col->type_id == DB_TYPE_ENUMERATION)
	{
	  *(unsigned short *) col->data = db_get_enum_short (value);
	  break;
	}
      memcpy (col->data, &value->data, col->elem_size);
      break;
    case RCOL_FMT_SLICE:
      if (!TP_IS_CHAR_TYPE (TP_DOMAIN_TYPE (domain)))
	{
	  const uint32_t size = rowset_packed_size (value);
	  char *const bytes = (char *) rowset_arena_alloc (&col->owner->arena, size);

	  return bytes == NULL ? ER_OUT_OF_VIRTUAL_MEMORY
	    : rowset_pack_dbval (value, bytes, size, (ROWSET_SLICE *) col->data);
	}
      col->type_id = (uint8_t) DB_VALUE_DOMAIN_TYPE (value);
      if (value->data.ch.info.is_max_string)
	{
	  *(ROWSET_SLICE *) col->data = ROWSET_SLICE
	  {
	  "", 0, RCOL_SLICE_MAX};
	}
      else
	{
	  *(ROWSET_SLICE *) col->data = ROWSET_SLICE
	  {
	    value->data.ch.medium.buf != NULL ? value->data.ch.medium.buf : "",	/* one without bytes is no NULL */
	  (uint32_t) db_get_string_size (value), 0};
	}
      if (DB_VALUE_DOMAIN_TYPE (value) != TP_DOMAIN_TYPE (domain)
	  || db_get_string_collation (value) != TP_DOMAIN_COLLATION (domain))
	{
	  col->domain = tp_domain_resolve_value (value, NULL);
	}
      break;
    default:
      *(DB_VALUE *) col->data = *value;
      ((DB_VALUE *) col->data)->need_clear = false;
      break;
    }
  return NO_ERROR;
}

/* the comparisons with a bind value take the domain its value has */
static void
rex_settle_rules (ROWSET_EXPR_STATE * x)
{
  uint32_t i;

  for (i = x->start_cnt; i < x->step_cnt; i++)
    {
      const ROWSET_EXPR_STEP *step = &x->steps[i];

      if ((step->op == REX_COMPARE || step->op == REX_LIKE || step->op == REX_SOME)
	  && (x->values[step->a].kind == REX_BIND || x->values[step->b].kind == REX_BIND))
	{
	  const DB_VALUE *const constant = step->op == REX_SOME
	    ? rex_constant_collection (x->values, step->b, x->link->literals) : NULL;
	  const bool bind[2] = { x->values[step->a].kind == REX_BIND, x->values[step->b].kind == REX_BIND };
	  const TP_DOMAIN *a = bind[0] ? x->vals[step->a]->domain : x->link->domains[x->values[step->a].domain];
	  const TP_DOMAIN *b = bind[1] ? x->vals[step->b]->domain : x->link->domains[x->values[step->b].domain];

	  rex_settle_rule ((ROWSET_EXPR_OP) step->op, &rowset_expr_compares (x->run->plan, x->prog)[step->aux],
			   &x->link->compares[step->aux], a, b, constant, &x->own_rules[step->aux]);
	  x->rules[step->aux] = &x->own_rules[step->aux];
	}
    }
}

/* what an execution settles before its first row */
static int
rex_start (ROWSET_EXPR_STATE * x)
{
  const ROWSET_EXPR_PROG *prog = x->prog;
  uint32_t v, i;
  int error;

  x->max_depth = prm_get_integer_value (PRM_ID_MAX_RECURSION_SQL_DEPTH);
  x->pass = 1;
  memset (x->done, 0, prog->value_cnt * sizeof (uint32_t));
  for (v = 0; v < prog->value_cnt; v++)
    {
      if (x->values[v].kind == REX_BIND)
	{
	  const DB_VALUE *value;
	  const DB_TYPE type = (DB_TYPE) x->values[v].type_id;

	  if (x->values[v].ref >= x->run->dbval_cnt)
	    {
	      return xasl_plan_corrupt ("an execution without a bind value of its plan");
	    }
	  value = &x->run->dbvals[x->values[v].ref];
	  if (!DB_IS_NULL (value) && DB_VALUE_DOMAIN_TYPE (value) != type
	      && !(TP_IS_CHAR_TYPE (type) && TP_IS_CHAR_TYPE (DB_VALUE_DOMAIN_TYPE (value))))
	    {
	      /* a plan is for one list of types of its bind values */
	      assert (false);
	      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_INVALID_DATATYPE, 0);
	      return ER_QPROC_INVALID_DATATYPE;
	    }
	  error = rex_bind_value (value, x->vals[v], x->link->domains[x->values[v].domain]);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}
    }
  if (prog->call_cnt > 0)
    {
      x->vd.dbval_ptr = x->run->dbvals;
      x->vd.dbval_cnt = (int) x->run->dbval_cnt;
      x->vd.sys_datetime = x->run->stmt_const.sys_datetime;
      x->vd.sys_epochtime = x->run->stmt_const.sys_epochtime;
      x->vd.sys_tz_offset_set = false;
      x->vd.lrand = x->run->stmt_const.lrand;
      x->vd.drand = x->run->stmt_const.drand;
    }
  rex_settle_rules (x);
  for (i = 0; i < x->start_cnt; i++)
    {
      error = rex_run_one (x, &x->steps[i], 0);
      assert (error == NO_ERROR && x->error_row == ROWSET_EXPR_NO_ROW);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  x->opened = true;
  return NO_ERROR;
}

/*
 * rowset_expr_open () - a pass of the node starts; the first one of an execution settles the execution
 *   return: NO_ERROR or the error
 *
 * The rowsets the outer values are of have their cur_row, and their parent has materialized the columns.
 */
int
rowset_expr_open (THREAD_ENTRY * thread_p, const EXEC_RUN * run, ROWSET_EXPR_STATE * x)
{
  uint32_t v;
  int error;

  assert (x->run == run);
  x->thread_p = thread_p;
  x->xor_depth = 0;		/* what ended the last pass can have come in the middle of one */
  x->operand_error = NO_ERROR;
  rex_drop_error (x);
  if (!x->opened)
    {
      error = rex_start (x);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  if (x->pass_rs == NULL)
    {
      return NO_ERROR;
    }
  if (++x->pass == 0)
    {
      /* the number has gone round: 0 is not done and 1 the execution's, also of a generator with a seed */
      for (v = 0; v < x->prog->value_cnt; v++)
	{
	  x->done[v] = x->values[v].kind == REX_PASS ? 0 : x->done[v];
	}
      x->pass = 2;
    }
  rowset_arena_reset (&x->pass_rs->arena);
  for (v = 0; v < x->prog->value_cnt; v++)
    {
      if (x->values[v].kind == REX_OUTER)
	{
	  const ROWSET *rs = x->outer[v];
	  const uint32_t c = x->values[v].outer_col;
	  const ROWSET_COL *from = rs->cols[c];
	  ROWSET_COL *col = x->vals[v];

	  assert (rs->cur_row < rs->cnt && rowset_col_ready (rs, c));
	  col->data = (char *) from->data + (size_t) rowset_cell (from, rs->cur_row) * from->elem_size;
	  col->null_bits[0] = rowset_is_null (from, rs->cur_row);
	  col->domain = from->domain;
	}
    }
  return NO_ERROR;
}

/******************************************************************************
 * errors
 ******************************************************************************/

static void
rex_drop_error (ROWSET_EXPR_STATE * x)
{
  if (x->message != NULL)
    {
      (void) rtmem_free (x->run->heap_id, x->message);
      x->message = NULL;
    }
  x->error_row = ROWSET_EXPR_NO_ROW;
  x->error = NO_ERROR;
}

/* the rows from row on leave every mask. The ones a program does not use now lose them too, which nobody sees. In XOR the row
 * itself stays in the rowset, for its right side can have to decode a column for it */
static void
rex_keep_row (ROWSET_EXPR_STATE * x, uint32_t row)
{
  uint32_t m, w;

  x->error_row = row;
  for (m = 0; m < x->prog->mask_cnt; m++)
    {
      const uint32_t end = m == 0 && x->xor_depth > 0 ? row + 1 : row;
      ROWSET_MASK *mask = x->masks[m];
      uint32_t cnt = 0;

      for (w = 0; w < x->words; w++)
	{
	  mask->active_bits[w] = rowset_expr_rows_before (mask->active_bits[w], w, end);
	  cnt += (uint32_t) __builtin_popcountll (mask->active_bits[w]);
	}
      mask->active_cnt = (uint16_t) cnt;
    }
}

/* the outermost XOR ended with a kept error: its row leaves the rowset now */
void
rowset_expr_end_xor (ROWSET_EXPR_STATE * x)
{
  assert (x->xor_depth == 0 && x->error_row != ROWSET_EXPR_NO_ROW);
  rex_keep_row (x, x->error_row);
}

/*
 * rowset_expr_row_error () - a step found an error at a row: keep it instead of the kept one, which is of a later row or, on
 *			      the right side of XOR, of this one
 *   return: NO_ERROR
 *   row(in): the first row of the step that fails
 *   error(in): an error without arguments, which is not set: it is when it is raised, so a statement that never gets to the
 *		row leaves nothing in the log
 */
__attribute__ ((cold))
     int rowset_expr_row_error (ROWSET_EXPR_STATE * x, uint32_t row, int error)
{
  row = x->row_of_once != ROWSET_EXPR_NO_ROW ? x->row_of_once : row;
  assert (row < x->error_row || (row == x->error_row && x->xor_depth > 0));
  rex_drop_error (x);
  x->error = x->operand_error != NO_ERROR ? x->operand_error : error;
  x->error_cnt++;
  rex_keep_row (x, row);
  return NO_ERROR;
}

/*
 * rowset_expr_row_error_set () - as rowset_expr_row_error (), for an error that is set: its text is kept, and the thread has
 *				  no error then
 *   return: NO_ERROR; the error of what has to end the statement now, which is no error of a row; or
 *	     ER_OUT_OF_VIRTUAL_MEMORY
 *
 * A call can fail with an error of its own because the statement was interrupted or refused memory: so the state is asked
 * too, and not the code alone.
 */
__attribute__ ((cold))
     int rowset_expr_row_error_set (ROWSET_EXPR_STATE * x, uint32_t row)
{
  const int error = er_errid ();
  const char *text = er_msg ();
  size_t size;
  char *message;
  int stop;

  if (error == NO_ERROR)
    {
      /* some bodies refuse a value without a word; the row path ends the statement then too */
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
      return rowset_expr_row_error_set (x, row);
    }
  if (error == ER_INTERRUPTED || error == ER_OUT_OF_VIRTUAL_MEMORY)
    {
      return error;
    }
  stop = qexec_check_stop (x->thread_p, x->run);
  if (stop != NO_ERROR)
    {
      return stop;
    }
  if (x->operand_error != NO_ERROR)
    {
      er_clear ();
      return rowset_expr_row_error (x, row, error);	/* the one that takes its place has no arguments */
    }
  size = strlen (text) + 1;
  message = (char *) rtmem_alloc (x->run->heap_id, size);
  if (message == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  memcpy (message, text, size);
  (void) rowset_expr_row_error (x, row, error);
  x->message = message;
  x->severity = er_get_severity ();
  er_clear ();
  return NO_ERROR;
}

/*
 * rowset_expr_raise () - raise the kept error
 *   return: RS_ERROR
 */
RS_STATUS
rowset_expr_raise (ROWSET_EXPR_STATE * x)
{
  assert (x->error_row != ROWSET_EXPR_NO_ROW);
  if (x->message != NULL)
    {
      /* er_set () logged it when the step met it */
      er_set_without_log (x->error, x->severity, x->message);
    }
  else
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, x->error, 0);
    }
  rex_drop_error (x);
  return RS_ERROR;
}

/******************************************************************************
 * the run
 ******************************************************************************/

/* the look of the row path at each node it enters, for a statement so deep that a node of the program can be too deep */
static __attribute__ ((noinline))
     int rex_check_depth (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  if (thread_get_recursion_depth (x->thread_p) + step->level - 1 <= x->max_depth)
    {
      return NO_ERROR;
    }
  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_MAX_RECURSION_SQL_DEPTH, 1, x->max_depth);
  return rowset_expr_row_error_set (x, row);
}

/* a step for one row of such a statement */
static __attribute__ ((noinline))
     int rex_deep_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, ROWSET_EXPR_ROW_FN fn)
{
  const uint32_t error_cnt = x->error_cnt;
  const int error = rex_check_depth (x, step, 0);

  return error != NO_ERROR ? error : x->error_cnt != error_cnt ? ROWSET_EXPR_FAILED : fn (x, step);
}

/* where the one row goes on after an error in step i: at the end of the side of XOR it is in, for the other side runs too and
 * then XOR ends; else at the end of the program */
static __attribute__ ((cold))
     uint32_t rex_after_failure (ROWSET_EXPR_STATE * x, uint32_t i)
{
  uint32_t s;

  for (s = i; x->xor_depth > 0 && s > x->start_cnt; s--)
    {
      const ROWSET_EXPR_STEP *const step = &x->steps[s - 1];

      if (step->op == REX_NAME_ERROR)
	{
	  x->operand_error = NO_ERROR;	/* its end is jumped over */
	}
      else if ((step->op == REX_ROWS_ALL || step->op == REX_ROWS_AGAIN) && step->jump > i)
	{
	  x->xor_failed |= 1U;
	  return step->jump;
	}
    }
  x->xor_depth = 0;
  x->operand_error = NO_ERROR;
  rowset_expr_end_xor (x);
  return x->step_cnt;
}

/*
 * rowset_expr_run () - evaluate the program for the rows active in the node's rowset
 *   return: NO_ERROR, also with a kept error (rowset_expr_status ()); else what ends the statement
 *
 * Then the rows active are those the condition passed, and before the kept error.
 */
int
rowset_expr_run (THREAD_ENTRY * thread_p, ROWSET_EXPR_STATE * x)
{
  const ROWSET_EXPR_STEP *const steps = x->steps;
  const uint32_t step_cnt = x->step_cnt;
  ROWSET *const rs = x->rs;
  const uint32_t cnt = rs->cnt;
  uint32_t i = x->start_cnt;
  bool deep;
  int rc = NO_ERROR;

  assert (x->opened && x->error_row == ROWSET_EXPR_NO_ROW);
  assert (cnt <= 1 || !(x->prog->flags & ROWSET_EXPR_ROW_ORDER));
  assert (!(x->prog->flags & ROWSET_EXPR_NO_PAGE) || !pgbuf_holds_heap_or_btree_page (thread_p));
  if (rs->mask.active_cnt == 0)
    {
      return NO_ERROR;
    }
  x->thread_p = thread_p;
  x->cnt = cnt;
  if (x->temps != NULL)
    {
      x->temps->cnt = (uint16_t) cnt;
    }
  deep = thread_get_recursion_depth (thread_p) + (int) x->max_level - 1 > x->max_depth;

  if (cnt == 1)
    {
      const ROWSET_EXPR_ROW_FN *const fns = x->link->row_fns;

      while (i < step_cnt)
	{
	  rc = __builtin_expect (deep, 0) ? rex_deep_row (x, &steps[i], fns[i]) : fns[i] (x, &steps[i]);
	  if (rc == NO_ERROR)
	    {
	      i++;
	    }
	  else if (rc == ROWSET_EXPR_JUMP)
	    {
	      i = steps[i].jump;
	      rc = NO_ERROR;
	    }
	  else if (rc == ROWSET_EXPR_FAILED)
	    {
	      i = rex_after_failure (x, i);
	      rc = NO_ERROR;
	    }
	  else
	    {
	      rc = rc == ROWSET_EXPR_END ? NO_ERROR : rc;
	      break;
	    }
	}
    }
  else
    {
      const ROWSET_EXPR_FN *const fns = x->link->fns;

      while (i < step_cnt)
	{
	  const ROWSET_MASK *const rows = x->masks[steps[i].rows];

	  if (__builtin_expect (deep, 0) && rows->active_cnt > 0)
	    {
	      rc = rex_check_depth (x, &steps[i], rex_first_row (rows));
	      if (rc != NO_ERROR)
		{
		  break;
		}
	    }
	  rc = fns[i] (x, &steps[i], rows);
	  if (rc == NO_ERROR)
	    {
	      i++;
	    }
	  else if (rc == ROWSET_EXPR_JUMP)
	    {
	      i = steps[i].jump;
	      rc = NO_ERROR;
	    }
	  else
	    {
	      break;
	    }
	}
    }

  if (x->temps_own)
    {
      rowset_reset (x->temps);
    }
  return rc;
}
