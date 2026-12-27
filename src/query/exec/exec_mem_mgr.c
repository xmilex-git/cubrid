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
 * exec_mem_mgr.c - the work memory of the row source executor's operators (CBRD-28929)
 */

#include "exec_mem_mgr.h"

#include <assert.h>

#include "qexec_ctx.h"
#include "qexec_trace.h"
#include "storage_common.h"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/*
 * exec_mem_budget_default_bytes () - the memory an operator of kind may hold by its existing parameter, read with the
 *				      calling session's values
 */
size_t
exec_mem_budget_default_bytes (OP_BUDGET_KIND kind)
{
  switch (kind)
    {
    case OP_BUDGET_HASH_JOIN:
      return (size_t) prm_get_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE);
    case OP_BUDGET_HASH_AGG:
    case OP_BUDGET_WINDOW:
      return (size_t) prm_get_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE);
    case OP_BUDGET_SORT:
    case OP_BUDGET_DML_IDX_SORT:
    case OP_BUDGET_SET_OP:
      /* the sort's buffers are DB_PAGESIZE pages */
      return (size_t) prm_get_integer_value (PRM_ID_SR_NBUFFERS) * DB_PAGESIZE;
    case OP_BUDGET_MATERIALIZE:
    case OP_BUDGET_PX_EXCHANGE_Q:
    case OP_BUDGET_RECURSIVE_WORKQ:
      /* the pages a list file keeps in memory before it writes to its temp file */
      return (size_t) prm_get_integer_value (PRM_ID_TEMP_MEM_BUFFER_PAGES) * DB_PAGESIZE;
    case OP_BUDGET_SUBQUERY_CACHE:
    case OP_BUDGET_RESULT_CACHE:
      return (size_t) prm_get_bigint_value (PRM_ID_MAX_SUBQUERY_CACHE_SIZE);
    default:
      assert (false);
      return 0;
    }
}

/*
 * exec_mem_area_acquire () - give an operator its work area when it opens
 *   ctx(in): the execution, whose query's account counts the area
 *   area(out): the operator's area, not acquired
 *   backed_by_heap(in): the memory is from ctx->heap_id, not from workmem_buf_alloc ()
 *   floor_bytes(in): what the operator cannot run without
 *   max_bytes(in): the most it takes, usually exec_mem_budget_default_bytes (); no less than its floor
 */
void
exec_mem_area_acquire (QUERY_EXEC_CTX * ctx, workmem_area_t * area, bool backed_by_heap, size_t floor_bytes,
		       size_t max_bytes)
{
  assert (!area->registered);

  (void) workmem_area_acquire (area, backed_by_heap, false, floor_bytes, MAX (floor_bytes, max_bytes),
			       rtmem_heap_get_account (ctx->heap_id));
  if (ctx->trace != NULL && ctx->running != NULL)
    {
      area->trace_peak = &ctx->trace->nodes[ctx->running->plan->node_id].memory_bytes;
    }
  ctx->live_area_cnt++;
}

/*
 * exec_mem_area_release () - give a work area back; one that is not acquired is left as it is
 */
void
exec_mem_area_release (QUERY_EXEC_CTX * ctx, workmem_area_t * area)
{
  if (!area->registered)
    {
      return;
    }
  workmem_area_release (area);
  ctx->live_area_cnt--;
}
