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
 * rowset_expr_value.c - the values of a program that no operator makes, a cell as a DB_VALUE and back, and the table of the
 * loops (CBRD-28933)
 */

#include "rowset_expr_loops.h"
#include "rowset_type.h"

#include <assert.h>
#include <string.h>

#include "dbtype.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "object_domain.h"
#include "object_primitive.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* one cell of a DBVAL column. One of the node's rowset is its own, for the temporary columns are gone when it is read */
static int
rex_copy_dbval (DB_VALUE * to, const DB_VALUE * from, bool own)
{
  if (own)
    {
      const int error = pr_clone_value (from, to);

      to->need_clear = to->need_clear || TP_IS_SET_TYPE (DB_VALUE_DOMAIN_TYPE (to));	/* rowset.h */
      return error;
    }
  *to = *from;
  to->need_clear = false;
  return NO_ERROR;
}

int
rex_load (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  /* the rowset as it is: a row that is not in rows but still in the rowset can be read by another part of the condition */
  return rowset_materialize_col (x->rs, x->values[step->a].col);
}

int
rex_set_null (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  memset (x->vals[step->dst]->null_bits, 0xff, rex_words (x) * sizeof (uint64_t));
  return NO_ERROR;
}

int
rex_copy (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const ROWSET_COL *const from = x->vals[step->a];
  ROWSET_COL *const to = x->vals[step->dst];
  const uint32_t from_mask = rex_cell_mask (from), words = rex_words (x), size = to->elem_size;
  const bool own = to->owner == x->rs;
  uint32_t w, row;
  int error;

  for (w = 0; w < words; w++)
    {
      const uint64_t active = rows->active_bits[w], nulls = rex_null_word (from, w);
      uint64_t todo = active & ~nulls;

      to->null_bits[w] = (to->null_bits[w] & ~active) | (nulls & active);
      for (; todo != 0; todo &= todo - 1)
	{
	  row = w * 64U + (uint32_t) __builtin_ctzll (todo);
	  if (size == sizeof (int))
	    {
	      ((int *) to->data)[row] = ((const int *) from->data)[row & from_mask];
	    }
	  else if (size == sizeof (DB_BIGINT))
	    {
	      ((DB_BIGINT *) to->data)[row] = ((const DB_BIGINT *) from->data)[row & from_mask];
	    }
	  else if (to->fmt != RCOL_FMT_DBVAL)
	    {
	      memcpy ((char *) to->data + (size_t) row * size,
		      (const char *) from->data + (size_t) (row & from_mask) * size, size);
	    }
	  else
	    {
	      error =
		rex_copy_dbval ((DB_VALUE *) to->data + row, (const DB_VALUE *) from->data + (row & from_mask), own);
	      if (error != NO_ERROR)
		{
		  return error;
		}
	    }
	}
    }
  return NO_ERROR;
}

int
rex_boolean (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const uint64_t *const t = REX_TRUE (x, step->a), *const u = REX_UNKNOWN (x, step->a);
  ROWSET_COL *const to = x->vals[step->dst];
  int *const d = (int *) to->data;
  const uint32_t cnt = x->cnt;
  uint32_t row;

  memcpy (to->null_bits, u, rex_words (x) * sizeof (uint64_t));
  for (row = 0; row < cnt; row++)
    {
      d[row] = (int) ((t[row / 64U] >> (row % 64U)) & 1);
    }
  return NO_ERROR;
}

int
rex_row_boolean (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  ROWSET_COL *const to = x->vals[step->dst];

  to->null_bits[0] = *REX_UNKNOWN (x, step->a) & 1;
  *(int *) to->data = (int) (*REX_TRUE (x, step->a) & 1);
  return NO_ERROR;
}

/* the operand of a date or time function begins, or with aux 0 ends */
int
rex_name_error (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  x->operand_error = -(int) step->aux;
  return NO_ERROR;
}

int
rex_name_error_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  x->operand_error = -(int) step->aux;
  return NO_ERROR;
}

/******************************************************************************
 * the loops of a step
 ******************************************************************************/

/* what the table has for a step that no plan holds, and a chooser for a type that the check refuses */
int
rex_no_step (ROWSET_EXPR_STATE *, const ROWSET_EXPR_STEP *, const ROWSET_MASK *)
{
  assert (false);
  return ROWSET_EXPR_FAILED;
}

/* *INDENT-OFF* */
template <REX_BATCH_LOOP BATCH, REX_ROW_LOOP ROW>
static ROWSET_EXPR_LOOPS
rex_one_way (int, int)
{
  return { BATCH, ROW };
}

/* by ROWSET_EXPR_OP */
static REX_CHOOSER *const rex_Loops[] = {
#define REX_LOOPS(batch, row) rex_one_way<batch, row>
#define X(name, dst, a, b, aux, flags, facts, effects, check, loops) loops,
  ROWSET_EXPR_STEPS (X)
#undef X
#undef REX_LOOPS
};
/* *INDENT-ON* */

static_assert (sizeof (rex_Loops) / sizeof (rex_Loops[0]) == REX_OP_MAX, "each step has loops");

static_assert (sizeof (rex_Loops) / sizeof (rex_Loops[0]) == REX_OP_MAX, "each step has loops");

/* what runs a step that rowset_expr_validate () accepted */
ROWSET_EXPR_LOOPS
rowset_expr_loops (const ROWSET_EXPR_VALUE * values, const ROWSET_EXPR_STEP * step)
{
  const bool makes_value = rowset_expr_step_facts (step->op)->dst == REX_VALUE;

  return rex_Loops[step->op] (step->type_id, makes_value ? values[step->dst].type_id : 0);
}

#if defined (CUBRID_UNIT_TEST_ENABLED)
int (*rowset_expr_Test_fn) (ROWSET_EXPR_STATE * x, uint32_t aux, uint32_t row, const ROWSET_COL * a, ROWSET_COL * dst);

static int
rex_test_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row)
{
  return rowset_expr_Test_fn (x, step->aux, row, x->vals[step->a], x->vals[step->dst]);
}

ROWSET_EXPR_LOOPS
rex_test_loops (int, int)
{
  return rex_loops_each_row < rex_test_one > ();
}
#endif
