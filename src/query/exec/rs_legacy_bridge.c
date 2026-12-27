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
 * rs_legacy_bridge.c - RS_LEGACY_XASL_BRIDGE: a legacy XASL tree as a row source (CBRD-28929)
 *
 * Until every statement compiles to row sources, a statement reaches the legacy executor through this node. Its
 * next_fn runs qexec_execute_mainblock () on the XASL tree bound to the context; the tree writes every row into its
 * own list file, which stays the query's result as before, and the node answers RS_EOF. Removed with the legacy
 * executor (CBRD-28951).
 */

#include "qexec_ctx.h"

#include <string.h>

#include "error_manager.h"
#include "exec_test_hooks.h"
#include "query_executor.h"
#include "xasl.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

static RS_STATUS rs_legacy_bridge_next (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
					uint32_t max_rows);

const ROW_SOURCE_VTABLE rs_Legacy_bridge_vtable = {
  qexec_rs_open_nothing, rs_legacy_bridge_next, qexec_rs_close_nothing, qexec_rs_release_nothing, &qexec_No_trace
};

static RS_STATUS
rs_legacy_bridge_next (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state, uint32_t max_rows)
{
  RS_LEGACY_BRIDGE_STATE *bridge = (RS_LEGACY_BRIDGE_STATE *) state;

  /* the tree runs once; after it there is nothing more to return */
  state->next_fn = qexec_rs_next_eof;
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_LEGACY_BRIDGE);
  bridge->error = qexec_execute_mainblock (thread_p, ctx->legacy_xasl, ctx->legacy_xasl_state, NULL);
  return bridge->error == NO_ERROR ? RS_EOF : RS_ERROR;
}

/*
 * qexec_execute_legacy_bridge () - execute a legacy XASL tree under the row source executor
 *   return: what qexec_execute_mainblock () returned, or the error of setting up the context
 *   thread_p(in):
 *   plan(in): the statement's plan
 *   kept(in/out): the context a clone of the plan keeps, which this execution uses and releases; NULL to make one in the
 *		   memory of the query
 *   xasl(in): the tree unpacked from the plan's XASL stream; its list file receives the result
 *   xasl_state(in): its state, whose value descriptor has the same constants as stmt_const
 *   stmt_const(in): the constants qexec_execute_query () took for this execution
 */
int
qexec_execute_legacy_bridge (THREAD_ENTRY * thread_p, const XASL_PLAN_BLOB * plan, QUERY_EXEC_CTX * kept,
			     XASL_NODE * xasl, XASL_STATE * xasl_state, const STMT_CONST_SNAPSHOT * stmt_const)
{
  const HL_HEAPID heap_id = rtmem_qctx_to_heap_id (xasl_state->qctx);
  QUERY_EXEC_CTX *ctx = kept;
  int error;

  if (kept != NULL)
    {
      /* its last execution may have been on another thread, and its query has ended */
      assert (kept->plan == plan);
      qexec_ctx_reuse_reset (thread_p, heap_id, kept);
    }
  else
    {
      error = qexec_ctx_init (thread_p, heap_id, plan, NULL, &ctx);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  ctx->legacy_xasl = xasl;
  ctx->legacy_xasl_state = xasl_state;
  ctx->query_id = xasl_state->query_id;
  ctx->stmt_const = *stmt_const;
  ctx->dbvals = xasl_state->vd.dbval_ptr;
  ctx->dbval_cnt = (uint32_t) xasl_state->vd.dbval_cnt;

  qexec_ctx_enter (thread_p, ctx);
  error = qexec_rs_open (thread_p, ctx, ctx->root);
  if (error == NO_ERROR)
    {
      /* the bridge fills no rowset: its rows are in the tree's list file. Not through qexec_rs_next (): the tree
       * looks for a stop where the legacy executor does */
      ctx->running = ctx->root;
      if (ctx->root->next_fn (thread_p, ctx, ctx->root, 0) == RS_ERROR)
	{
	  error = ((RS_LEGACY_BRIDGE_STATE *) ctx->root)->error;
	}
      ctx->running = NULL;
    }
  qexec_ctx_leave (thread_p, ctx);
  if (kept != NULL)
    {
      /* what the operators took is of this query */
      (void) qexec_ctx_release (thread_p, kept);
    }
  else
    {
      qexec_ctx_destroy (thread_p, ctx);
    }
  return error;
}
