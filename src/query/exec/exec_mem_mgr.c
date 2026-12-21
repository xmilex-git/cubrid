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
 * exec_mem_mgr.c - the work memory budget of the row source executor (CBRD-28929)
 */

#include "exec_mem_mgr.h"

#include <assert.h>
#include <string.h>

#include "storage_common.h"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/*
 * exec_mem_mgr_init () - an execution's budget handle, owned by the calling thread
 */
void
exec_mem_mgr_init (EXEC_MEM_MGR * mgr)
{
  memset (mgr, 0, sizeof (*mgr));
  exec_mem_mgr_set_owner (mgr);
}

/*
 * exec_mem_mgr_set_owner () - the calling thread runs the next execution of mgr's context
 */
void
exec_mem_mgr_set_owner (EXEC_MEM_MGR * mgr)
{
  assert (mgr->live_cnt == 0);
#if !defined (NDEBUG)
  mgr->owner = pthread_self ();
#endif
}

/*
 * exec_mem_budget_default_bytes () - the memory an operator of kind may hold by its existing parameter, read with the
 *				      calling session's values
 */
uint64_t
exec_mem_budget_default_bytes (OP_BUDGET_KIND kind)
{
  switch (kind)
    {
    case OP_BUDGET_HASH_JOIN:
      return (uint64_t) prm_get_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE);
    case OP_BUDGET_HASH_AGG:
    case OP_BUDGET_WINDOW:
      return (uint64_t) prm_get_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE);
    case OP_BUDGET_SORT:
    case OP_BUDGET_DML_IDX_SORT:
    case OP_BUDGET_SET_OP:
      /* the sort's buffers are DB_PAGESIZE pages */
      return (uint64_t) prm_get_integer_value (PRM_ID_SR_NBUFFERS) * DB_PAGESIZE;
    case OP_BUDGET_MATERIALIZE:
    case OP_BUDGET_PX_EXCHANGE_Q:
    case OP_BUDGET_RECURSIVE_WORKQ:
      /* the pages a list file keeps in memory before it writes to its temp file */
      return (uint64_t) prm_get_integer_value (PRM_ID_TEMP_MEM_BUFFER_PAGES) * DB_PAGESIZE;
    case OP_BUDGET_SUBQUERY_CACHE:
    case OP_BUDGET_RESULT_CACHE:
      return (uint64_t) prm_get_bigint_value (PRM_ID_MAX_SUBQUERY_CACHE_SIZE);
    default:
      assert (false);
      return 0;
    }
}

/*
 * exec_mem_budget_acquire () - give an operator its budget when it opens
 *   mgr(in): the execution's handle, owned by the calling thread
 *   budget(out): the operator's budget, not acquired
 *   kind(in):
 *   min_bytes(in): what the operator cannot run without
 *   opt_bytes(in): what it holds at most, usually exec_mem_budget_default_bytes (kind)
 *
 * shortcut: the target is opt_bytes, as the legacy executor's operators are allowed; the server-wide budget of the
 * work memory manager (CBRD-28848) decides it here once that manager is in develop.
 */
void
exec_mem_budget_acquire (EXEC_MEM_MGR * mgr, OP_MEM_BUDGET * budget, OP_BUDGET_KIND kind, uint64_t min_bytes,
			 uint64_t opt_bytes)
{
  assert (budget->mgr == NULL);
  assert (pthread_equal (mgr->owner, pthread_self ()));

  budget->min_bytes = min_bytes;
  budget->target_bytes = MAX (min_bytes, opt_bytes);
  budget->used_bytes = 0;
  budget->kind = kind;
  budget->mgr = mgr;
  mgr->granted_bytes += budget->target_bytes;
  mgr->live_cnt++;
}

/*
 * exec_mem_budget_release () - give a budget back; one that is not acquired is left as it is
 */
void
exec_mem_budget_release (OP_MEM_BUDGET * budget)
{
  EXEC_MEM_MGR *mgr = budget->mgr;

  if (mgr == NULL)
    {
      return;
    }
  assert (pthread_equal (mgr->owner, pthread_self ()));
  mgr->granted_bytes -= budget->target_bytes;
  mgr->live_cnt--;
  budget->mgr = NULL;
}
