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

/* the plan of the XASL tree of a cache entry: one bridge node that runs the tree bound to the context */
typedef struct alignas (XASL_PLAN_ALIGN) qexec_bridge_plan
{
  XASL_PLAN_BLOB head;
  ROW_SOURCE root;
  RS_LEGACY_BRIDGE_SPEC spec;
  EXEC_SEG_DESC seg;
} QEXEC_BRIDGE_PLAN;

static RS_STATUS rs_legacy_bridge_next (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
					ROWSET * out, uint32_t max_rows);
static QEXEC_BRIDGE_PLAN qexec_bridge_plan_make (void);

const ROW_SOURCE_VTABLE rs_Legacy_bridge_vtable = {
  NULL, rs_legacy_bridge_next, NULL, NULL, NULL, NULL
};

/* made once when the library loads, before any thread starts, and only read after that */
static const QEXEC_BRIDGE_PLAN qexec_Bridge_plan = qexec_bridge_plan_make ();

static QEXEC_BRIDGE_PLAN
qexec_bridge_plan_make (void)
{
  QEXEC_BRIDGE_PLAN plan;

  memset (&plan, 0, sizeof (plan));
  plan.head.magic = XASL_PLAN_BLOB_MAGIC;
  plan.head.version = XASL_PLAN_BLOB_VERSION;
  plan.head.total_bytes = sizeof (plan);
  plan.head.root_off = offsetof (QEXEC_BRIDGE_PLAN, root);
  plan.head.node_cnt = 1;
  plan.head.seg_desc_off = offsetof (QEXEC_BRIDGE_PLAN, seg);
  plan.head.seg_cnt = 1;
  plan.head.meta_off = XASL_PLAN_NULL_OFF;	/* the cache entry of the XASL tree identifies the statement */
  plan.head.domain_off = XASL_PLAN_NULL_OFF;

  plan.root.type = RS_LEGACY_XASL_BRIDGE;
  plan.root.node_id = 0;
  plan.root.parent_off = XASL_PLAN_NULL_OFF;
  plan.root.first_child_off = XASL_PLAN_NULL_OFF;
  plan.root.next_sibling_off = XASL_PLAN_NULL_OFF;
  plan.root.spec_off = offsetof (QEXEC_BRIDGE_PLAN, spec);
  plan.root.state_slot.seg_byte_idx = 0;
  plan.root.state_slot.byte_offset = 0;
  plan.root.out_desc_off = XASL_PLAN_NULL_OFF;	/* its rows are in the tree's list file */

  plan.spec.stream_off = XASL_PLAN_NULL_OFF;

  plan.seg.kind = EXEC_SEG_RS_STATE;
  plan.seg.align = XASL_PLAN_ALIGN;
  plan.seg.byte_size = sizeof (RS_LEGACY_BRIDGE_STATE);

  plan.head.checksum = xasl_plan_checksum (&plan.head);
  return plan;
}

/*
 * qexec_legacy_bridge_plan () - the one-node plan qexec_execute_legacy_bridge () runs
 *   return: the plan
 *   byte_len(out): its length
 */
const XASL_PLAN_BLOB *
qexec_legacy_bridge_plan (size_t * byte_len)
{
  *byte_len = sizeof (qexec_Bridge_plan);
  return &qexec_Bridge_plan.head;
}

static RS_STATUS
rs_legacy_bridge_next (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state, ROWSET * out,
		       uint32_t max_rows)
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
 *   xasl(in): the statement's XASL tree; its list file receives the result
 *   xasl_state(in): its state, whose value descriptor has the same constants as stmt_const
 *   stmt_const(in): the constants qexec_execute_query () took for this execution
 */
int
qexec_execute_legacy_bridge (THREAD_ENTRY * thread_p, XASL_NODE * xasl, XASL_STATE * xasl_state,
			     const STMT_CONST_SNAPSHOT * stmt_const)
{
  QUERY_EXEC_CTX *ctx;
  int error;

  error = qexec_ctx_init (thread_p, rtmem_qctx_to_heap_id (xasl_state->qctx), &qexec_Bridge_plan.head, &ctx);
  if (error != NO_ERROR)
    {
      return error;
    }
  ctx->legacy_xasl = xasl;
  ctx->legacy_xasl_state = xasl_state;
  ctx->query_id = xasl_state->query_id;
  ctx->stmt_const = *stmt_const;

  error = qexec_rs_open (thread_p, ctx, ctx->root);
  if (error == NO_ERROR)
    {
      /* the bridge fills no rowset: its rows are in the tree's list file */
      if (ctx->root->next_fn (thread_p, ctx, ctx->root, NULL, 0) == RS_ERROR)
	{
	  error = ((RS_LEGACY_BRIDGE_STATE *) ctx->root)->error;
	}
    }
  qexec_ctx_destroy (thread_p, ctx);
  return error;
}
