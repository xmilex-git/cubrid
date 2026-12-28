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
 * xasl_plan_lower.c - from the optimizer's plan to row sources (CBRD-28934)
 */

#include "xasl_plan_lower.h"

#include <assert.h>

#include "parse_tree.h"
#include "query_graph.h"
#include "query_planner.h"
#include "xasl.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* a node of an optimizer's plan. words: what it is called when a statement stays on the row executor because of it. A sort has
 * no row: what it is for is a part of the block */
typedef struct plan_part
{
  QO_PLANTYPE type;
  int method;			/* QO_SCANMETHOD or QO_JOINMETHOD; 0 for a type without one */
  const char *words;
} PLAN_PART;

static const PLAN_PART lower_Plan_parts[] = {
  {QO_PLANTYPE_SCAN, QO_SCANMETHOD_SEQ_SCAN, "a sequential scan"},
  {QO_PLANTYPE_SCAN, QO_SCANMETHOD_INDEX_SCAN, "an index scan"},
  {QO_PLANTYPE_SCAN, QO_SCANMETHOD_INDEX_ORDERBY_SCAN, "an index scan in the order of ORDER BY"},
  {QO_PLANTYPE_SCAN, QO_SCANMETHOD_INDEX_GROUPBY_SCAN, "an index scan in the order of GROUP BY"},
  {QO_PLANTYPE_SCAN, QO_SCANMETHOD_INDEX_SCAN_INSPECT, "an index scan of the records of its keys"},
  {QO_PLANTYPE_SCAN, QO_SCANMETHOD_INDEX_ANALYTIC_SCAN, "an index scan in the order of a window"},
  {QO_PLANTYPE_JOIN, QO_JOINMETHOD_NL_JOIN, "a nested loop join"},
  {QO_PLANTYPE_JOIN, QO_JOINMETHOD_IDX_JOIN, "a nested loop join over an index"},
  {QO_PLANTYPE_JOIN, QO_JOINMETHOD_MERGE_JOIN, "a merge join"},
  {QO_PLANTYPE_JOIN, QO_JOINMETHOD_HASH_JOIN, "a hash join"},
  {QO_PLANTYPE_FOLLOW, 0, "a path expression"},
};

static_assert (sizeof (lower_Plan_parts) / sizeof (lower_Plan_parts[0])
	       == (QO_SCANMETHOD_INDEX_ANALYTIC_SCAN + 1) + (QO_JOINMETHOD_HASH_JOIN + 1) + (QO_PLANTYPE_WORST - 3),
	       "each node of an optimizer's plan has a row, but a sort");

/* what a block has above its join tree and beside it, read from its finished tree. The first that is there gives the words */
typedef struct block_part
{
  const char *words;
    bool (*is_there) (const XASL_NODE * xasl);
} BLOCK_PART;

static bool
has_subquery (const XASL_NODE * xasl)
{
  return xasl->aptr_list != NULL || xasl->dptr_list != NULL;
}

static bool
has_path (const XASL_NODE * xasl)
{
  return xasl->bptr_list != NULL || xasl->fptr_list != NULL;
}

static bool
has_connect_by (const XASL_NODE * xasl)
{
  return xasl->connect_by_ptr != NULL || XASL_IS_FLAGED (xasl, XASL_HAS_CONNECT_BY);
}

static bool
has_row_lock (const XASL_NODE * xasl)
{
  const ACCESS_SPEC_TYPE *spec;

  for (spec = xasl->spec_list; spec != NULL; spec = spec->next)
    {
      if (ACCESS_SPEC_IS_FLAGED (spec, ACCESS_SPEC_FLAG_FOR_UPDATE)
	  || ACCESS_SPEC_IS_FLAGED (spec, ACCESS_SPEC_FLAG_FOR_UPDATE_UNLESS_REEVALUATED))
	{
	  return true;
	}
    }
  return xasl->scan_op_type != S_SELECT || xasl->upd_del_class_cnt != 0 || xasl->mvcc_reev_extra_cls_cnt != 0
    || xasl->selected_upd_list != NULL || XASL_IS_FLAGED (xasl, XASL_IS_MERGE_QUERY);
}

static bool
has_group_by (const XASL_NODE * xasl)
{
  return xasl->proc.buildlist.groupby_list != NULL || xasl->proc.buildlist.g_agg_list != NULL;
}

static bool
has_window (const XASL_NODE * xasl)
{
  return xasl->proc.buildlist.a_eval_list != NULL;
}

static bool
has_distinct (const XASL_NODE * xasl)
{
  return xasl->option != Q_ALL;
}

static bool
has_order_by (const XASL_NODE * xasl)
{
  return xasl->orderby_list != NULL || xasl->after_iscan_list != NULL || xasl->ordbynum_pred != NULL
    || xasl->ordbynum_val != NULL || xasl->ordby_post_outptr_list != NULL;
}

static bool
has_limit (const XASL_NODE * xasl)
{
  return xasl->limit_row_count != NULL || xasl->limit_offset != NULL || xasl->instnum_pred != NULL
    || xasl->instnum_val != NULL;
}

static bool
has_late_condition (const XASL_NODE * xasl)
{
  return xasl->if_pred != NULL || xasl->during_join_pred != NULL || xasl->after_join_pred != NULL;
}

static const BLOCK_PART lower_Block_parts[] = {
  {"a subquery", has_subquery},
  {"a path expression", has_path},
  {"CONNECT BY", has_connect_by},
  {"rows that are locked or changed", has_row_lock},
  {"GROUP BY", has_group_by},
  {"a window function", has_window},
  {"DISTINCT", has_distinct},
  {"ORDER BY", has_order_by},
  {"LIMIT or ROWNUM", has_limit},
  {"a condition that is not the scan's", has_late_condition},
};

/*
 * xasl_plan_draft_block () - keep with a block's tree what the optimizer's plan of the block becomes
 *   xasl(in/out): the block's tree, which was made from plan
 *   plan(in): the optimizer's plan, NULL when it made none; it ends with this block
 */
void
xasl_plan_draft_block (XASL_NODE * xasl, QO_PLAN * plan)
{
  int method, i;

  while (plan != NULL && plan->plan_type == QO_PLANTYPE_SORT)
    {
      plan = plan->plan_un.sort.subplan;
    }
  if (plan == NULL)
    {
      return;
    }
  method = plan->plan_type == QO_PLANTYPE_SCAN ? (int) plan->plan_un.scan.scan_method
    : plan->plan_type == QO_PLANTYPE_JOIN ? (int) plan->plan_un.join.join_method : 0;
  for (i = 0; lower_Plan_parts[i].type != plan->plan_type || lower_Plan_parts[i].method != method; i++)
    {
      assert (i + 1 < (int) (sizeof (lower_Plan_parts) / sizeof (lower_Plan_parts[0])));
    }
  xasl->plan_part = &lower_Plan_parts[i];
}

/*
 * xasl_plan_refusal () - the judgment over a statement: is it native
 *   return: NULL when it is, else the words for the first thing that has no row source
 *   xasl(in): the statement's finished tree
 */
const char *
xasl_plan_refusal (const XASL_NODE * xasl)
{
  size_t i;

  switch (xasl->type)
    {
    case BUILDLIST_PROC:
      break;
    case BUILDVALUE_PROC:
      return "an aggregate without GROUP BY";
    case UNION_PROC:
    case DIFFERENCE_PROC:
    case INTERSECTION_PROC:
      return "a set operation";
    default:
      return "a statement that is no query block";
    }
  if (xasl->plan_part != NULL && xasl->plan_part->type != QO_PLANTYPE_SCAN)
    {
      /* before the parts of the block: a join puts the lists it makes of its inputs where the subqueries are */
      return xasl->plan_part->words;
    }
  for (i = 0; i < sizeof (lower_Block_parts) / sizeof (lower_Block_parts[0]); i++)
    {
      if (lower_Block_parts[i].is_there (xasl))
	{
	  return lower_Block_parts[i].words;
	}
    }
  /* a block that pt_plan_query () did not plan: SHOW, a schema query */
  return xasl->plan_part != NULL ? xasl->plan_part->words : "a query without an optimizer's plan";
}
