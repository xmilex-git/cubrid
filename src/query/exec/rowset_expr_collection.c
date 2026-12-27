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
 * rowset_expr_collection.c - collections and objects: each wanted row as the row path does it (CBRD-28987)
 */

#include "rowset_expr_loops.h"
#include "rowset_expr_dbval.h"

#include <assert.h>

#include "dbtype.h"
#include "domain_rules.h"
#include "error_manager.h"
#include "heap_file.h"
#include "object_primitive.h"
#include "query_evaluator.h"
#include "set_object.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* SET {..}, MULTISET {..} and SEQUENCE {..}: the elements in their order, as qdata_convert_dbvals_to_set () puts them in */
static int
rex_collection_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  ROWSET_COL *const dst = x->vals[step->dst];
  const uint32_t cell = rowset_cell (dst, row);
  ROWSET_ARENA *const arena = &dst->owner->arena;	/* a copy in a column of the node is one of its own (rex_copy_dbval ()) */
  const uint16_t *const operands = rowset_expr_operands (x->run->plan, x->prog) + step->a;
  char *base = (char *) rowset_arena_alloc (arena, rowset_expr_collection_size (step->b));
  DB_COLLECTION *collection;
  DB_VALUE value;
  uint32_t i;
  int error;

  if (base == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  collection = rowset_expr_collection_init (base, (DB_TYPE) dst->type_id, (TP_DOMAIN *) dst->domain, step->b);
  for (i = 0; i < step->b; i++)
    {
      error = rex_get_value (x->vals[operands[i]], row, &value);
      if (error == NO_ERROR && value.need_clear)
	{
	  /* a string that was decoded for this call: the collection owns no memory */
	  char *const bytes = (char *) rowset_arena_alloc (arena, db_get_string_size (&value));
	  DB_VALUE decoded = value;

	  if (bytes == NULL)
	    {
	      (void) pr_clear_value (&decoded);
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  memcpy (bytes, db_get_string (&value), db_get_string_size (&value));
	  value.data.ch.medium.buf = bytes;
	  value.need_clear = false;
	  (void) pr_clear_value (&decoded);
	}
      if (error == NO_ERROR)
	{
	  error = setobj_put_value (collection->set, (int) i, &value);
	}
      if (error != NO_ERROR && error != SET_DUPLICATE_VALUE)
	{
	  return error;
	}
    }
  if (step->flags & REX_FLAG_SORTED)
    {
      rowset_expr_collection_sort (collection);
    }
  dst->null_bits[cell / 64U] &= ~((uint64_t) 1 << (cell % 64U));
  set_make_collection (&((DB_VALUE *) dst->data)[cell], collection);
  ((DB_VALUE *) dst->data)[cell].need_clear = false;
  return NO_ERROR;
}

static int
rex_is_null_object_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, DB_LOGICAL * result)
{
  const ROWSET_COL *const col = x->vals[step->a];

  *result = rowset_is_null (col, row)
    || !heap_is_object_not_null (x->thread_p, NULL, (const OID *) rowset_fixed (col, row)) ? V_TRUE : V_FALSE;
  return NO_ERROR;
}

static int
rex_exists_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, DB_LOGICAL * result)
{
  const ROWSET_COL *const col = x->vals[step->a];

  *result =
    rowset_is_null (col, row) ? V_UNKNOWN : set_size (db_get_set (rowset_dbval (col, row))) > 0 ? V_TRUE : V_FALSE;
  return NO_ERROR;
}

static int
rex_subset_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, DB_LOGICAL * result)
{
  const ROWSET_COL *const a = x->vals[step->a], *const b = x->vals[step->b];
  int compared;

  *result = V_UNKNOWN;
  if (rowset_is_null (a, row) || rowset_is_null (b, row))
    {
      return NO_ERROR;
    }
  compared = tp_set_compare (rowset_dbval (a, row), rowset_dbval (b, row), 1, 0);
  if (compared == DB_UNK)
    {
      return er_errid () == ER_OUT_OF_VIRTUAL_MEMORY ? ER_OUT_OF_VIRTUAL_MEMORY : NO_ERROR;
    }
  *result = compared == (step->aux == R_SUBSET || step->aux == R_SUBSETEQ ? DB_SUBSET : DB_SUPERSET)
    || (compared == DB_EQ && (step->aux == R_SUBSETEQ || step->aux == R_SUPERSETEQ)) ? V_TRUE : V_FALSE;
  return NO_ERROR;
}

/* what a collection without elements gives does not depend on the value */
static int
rex_some_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, DB_LOGICAL * result)
{
  const ROWSET_COL *const col = x->vals[step->a], *const elements = x->vals[step->b];
  const ROWSET_EXPR_ELEMENTS *const rule = &x->rules[step->aux]->some;
  DB_COLLECTION *collection;
  DB_VALUE item;
  int error;

  *result = V_UNKNOWN;
  if (rowset_is_null (elements, row))
    {
      return NO_ERROR;
    }
  collection = db_get_set (rowset_dbval (elements, row));
  if (set_size (collection) == 0)
    {
      *result = V_FALSE;
      return NO_ERROR;
    }
  if (rowset_is_null (col, row))
    {
      return NO_ERROR;
    }
  error = rex_get_value (col, row, &item);
  if (error == NO_ERROR)
    {
      *result = eval_item_some_element (x->thread_p, &item, collection, rule->op, rule->each, rule->row);
      rex_give_back (&item);
    }
  if (error == NO_ERROR && *result == V_ERROR)
    {
      ASSERT_ERROR_AND_SET (error);
    }
  return error;
}

ROWSET_EXPR_LOOPS
rex_collection_loops (int, int)
{
  return rex_loops_each_row < rex_collection_one > ();
}

ROWSET_EXPR_LOOPS
rex_is_null_object_loops (int, int)
{
  return rex_loops_each_test < rex_is_null_object_one > ();
}

ROWSET_EXPR_LOOPS
rex_exists_loops (int, int)
{
  return rex_loops_each_test < rex_exists_one > ();
}

ROWSET_EXPR_LOOPS
rex_subset_loops (int, int)
{
  return rex_loops_each_test < rex_subset_one > ();
}

ROWSET_EXPR_LOOPS
rex_some_loops (int, int)
{
  return rex_loops_each_test < rex_some_one > ();
}
