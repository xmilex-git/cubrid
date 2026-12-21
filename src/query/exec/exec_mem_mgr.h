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
 * exec_mem_mgr.h - the work memory budget of the row source executor (CBRD-28929)
 *
 * An operator that holds rows in memory (a sort, a hash table, a window frame, a materialized input) acquires an
 * OP_MEM_BUDGET when it opens, charges what it holds to used_bytes, and spills or flushes when used_bytes reaches
 * target_bytes (exec_mem_budget_should_spill, checked at every rowset boundary). A budget is accounting only: the
 * operator allocates its memory itself.
 *
 * exec_mem_budget_acquire () is the one place where a budget's target is decided: from min_bytes to opt_bytes, and
 * opt_bytes is usually the operator's existing parameter (exec_mem_budget_default_bytes). The server-wide work memory
 * budget (pre-reservation, a global bound that lowers the targets under pressure) belongs to the work memory manager
 * of CBRD-28848 and enters there; until it does, the target is opt_bytes, which is what the operators of the legacy
 * executor are allowed.
 *
 * An EXEC_MEM_MGR is the budget handle of one execution, owned by its QUERY_EXEC_CTX: it counts the budgets acquired
 * and their targets, and the execution's own memory that is no work area and cannot spill (untunable_bytes: the
 * rowset arenas). Only the thread that runs the execution touches it and its budgets; a parallel worker runs on a
 * context of its own with its own EXEC_MEM_MGR, so what a worker holds and what the leader holds are never one budget.
 */

#ifndef _EXEC_MEM_MGR_H_
#define _EXEC_MEM_MGR_H_

#include <stdint.h>

#if !defined (NDEBUG)
#include <pthread.h>
#endif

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

typedef struct exec_mem_mgr EXEC_MEM_MGR;
typedef struct op_mem_budget OP_MEM_BUDGET;

struct exec_mem_mgr
{
  uint64_t granted_bytes;	/* the sum of the targets of the budgets acquired and not released */
  uint64_t untunable_bytes;	/* the execution's memory that is no work area: rowset arena slabs and chunks */
  uint32_t live_cnt;		/* budgets acquired and not released */
#if !defined (NDEBUG)
  pthread_t owner;		/* the thread that runs the execution */
#endif
};

struct op_mem_budget
{
  uint64_t target_bytes;	/* the operator keeps used_bytes below it */
  uint64_t used_bytes;
  uint64_t min_bytes;		/* the operator cannot run with less; the target is never below it */
  EXEC_MEM_MGR *mgr;		/* NULL while the budget is not acquired */
  uint32_t kind;		/* OP_BUDGET_KIND */
};

extern void exec_mem_mgr_init (EXEC_MEM_MGR * mgr);
extern void exec_mem_mgr_set_owner (EXEC_MEM_MGR * mgr);

extern uint64_t exec_mem_budget_default_bytes (OP_BUDGET_KIND kind);
extern void exec_mem_budget_acquire (EXEC_MEM_MGR * mgr, OP_MEM_BUDGET * budget, OP_BUDGET_KIND kind,
				     uint64_t min_bytes, uint64_t opt_bytes);
extern void exec_mem_budget_release (OP_MEM_BUDGET * budget);

/* the operator holds as much as its budget allows: spill or flush before taking more */
static inline bool
exec_mem_budget_should_spill (const OP_MEM_BUDGET * budget)
{
  return budget->used_bytes >= budget->target_bytes;
}

static inline void
exec_mem_budget_charge (OP_MEM_BUDGET * budget, uint64_t bytes)
{
  budget->used_bytes += bytes;
}

static inline void
exec_mem_budget_uncharge (OP_MEM_BUDGET * budget, uint64_t bytes)
{
  budget->used_bytes -= bytes;
}

#endif /* _EXEC_MEM_MGR_H_ */
