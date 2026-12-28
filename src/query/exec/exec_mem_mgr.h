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
 * exec_mem_mgr.h - the work memory of the row source executor's operators (CBRD-28929)
 *
 * An operator that holds rows in memory (a sort, a hash table, a window frame, a materialized input) takes a work area
 * (work_memory.h) when it opens and gives it back in its release:
 * - exec_mem_area_acquire () reserves its share of the server's work memory. It is counted in the account of the
 *   execution's query, which every parallel worker of the statement shares: a worker runs on a context of its own and
 *   takes areas of its own.
 * - Before the operator takes more memory it asks exec_mem_area_has_room (). false: it writes rows out (temp_store.h)
 *   instead. The answer follows the memory of the server, so an operator that takes no more asks at every rowset too, and
 *   writes rows out when its share has dropped below what it holds. With work_memory_policy=manual the share is the size of
 *   its parameter, whatever the server has left.
 * - What it holds it reports with workmem_area_add_used (). An area says where the memory comes from: from the
 *   execution's heap (ctx->heap_id), which counts every block itself, or from workmem_buf_alloc (). The area of a TEMP_STORE
 *   is always of the first kind.
 * - An operator is always let to hold its floor. What it cannot run without belongs in it: also the buffers of the
 *   partitions it writes, which it takes when it has no room left.
 * A statement over the limit of the server ends with ER_OUT_OF_VIRTUAL_MEMORY where it asks for a large block, or at its
 * next interrupt check.
 *
 * All other memory of an execution, the rowsets, their arenas and the buffers of a TEMP_STORE, is from the execution's heap too.
 */

#ifndef _EXEC_MEM_MGR_H_
#define _EXEC_MEM_MGR_H_

#include <stddef.h>
#include <stdint.h>

#include "work_memory.h"

struct query_exec_ctx;

/* what an operator holds rows for: its existing parameter is the most it takes */
typedef enum op_budget_kind
{
  OP_BUDGET_HASH_JOIN = 0,	/* max_hash_list_scan_size */
  OP_BUDGET_HASH_AGG,		/* max_agg_hash_size */
  OP_BUDGET_SORT,		/* sort_buffer_size */
  OP_BUDGET_WINDOW,		/* max_agg_hash_size, the analytic functions' streaming area */
  OP_BUDGET_MATERIALIZE,	/* temp_file_memory_size_in_pages */
  OP_BUDGET_PX_EXCHANGE_Q,	/* temp_file_memory_size_in_pages */
  OP_BUDGET_SUBQUERY_CACHE,	/* max_subquery_cache_size */
  OP_BUDGET_RECURSIVE_WORKQ,	/* temp_file_memory_size_in_pages */
  OP_BUDGET_RESULT_CACHE,	/* max_subquery_cache_size */
  OP_BUDGET_DML_IDX_SORT,	/* sort_buffer_size */
  OP_BUDGET_SET_OP,		/* sort_buffer_size */
  OP_BUDGET_KIND_MAX
} OP_BUDGET_KIND;

extern size_t exec_mem_budget_default_bytes (OP_BUDGET_KIND kind);
extern void exec_mem_area_acquire (struct query_exec_ctx *ctx, workmem_area_t * area, bool backed_by_heap,
				   size_t floor_bytes, size_t max_bytes);
extern void exec_mem_area_release (struct query_exec_ctx *ctx, workmem_area_t * area);

/* whether the operator may hold more_bytes beside what it has reported; 0: whether it may keep that. For the area of one
 * thread: lanes that share one (workmem_area_add_used_concurrent ()) ask workmem_area_check_grant () with their own sum */
static inline bool
exec_mem_area_has_room (workmem_area_t * area, size_t more_bytes)
{
  const size_t want = area->used_bytes + more_bytes;

  return want <= workmem_area_check_grant (area, want);
}

#endif /* _EXEC_MEM_MGR_H_ */
