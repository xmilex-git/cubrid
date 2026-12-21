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
 * qexec_ctx.h - the execution context of a read-only plan and the life cycle of its row sources (CBRD-28929)
 *
 * qexec_ctx_init () allocates one block for an execution of a plan: the context, its segment table, the list of
 * nodes to release and the segments the plan describes. Each node's ROW_SOURCE_STATE lies in that block, linked to
 * the states of its parent, first child and next sibling, so a run never computes an address from the plan again.
 *
 * Life cycle of a row source:
 * - open starts a pass; the parent opens the children it pulls from.
 * - next_fn returns rows: RS_MORE with a batch of 1 to max_rows rows in out while there are more, then RS_EOF with
 *   none, or RS_ERROR with the error set. It resets out before it fills it (rowset_reset), so the parent reads a
 *   batch before it asks for the next one; out is usually the node's own output rowset (state->out), and max_rows
 *   is at most out->cap. The parent calls state->next_fn directly. An operator whose way of producing rows is settled
 *   during the run stores another function there once, and every later call goes straight to it.
 * - close_pass ends a pass and keeps what the pass allocated, so a node opened again (the inner side of a nested
 *   loop, a correlated subquery) does not allocate it again.
 * - save_cursor / restore_cursor let go of what a node holds while its execution is suspended and take it back.
 *   A nested statement runs in a context of its own; before calling it, an operator saves its own subtree. A state
 *   already saved is not saved again, so a later save of the whole tree (the suspension of the outer cursor) and
 *   the restore after it handle each state once.
 * - release gives back everything at the end of an execution. Only the nodes whose type has a release are visited,
 *   children before their parents; release accepts a state that was never opened, and gives back the node's work
 *   memory budget (exec_mem_mgr.h). Then the output rowsets that can hold values (SLICE, DBVAL, deferred columns) are
 *   reset, on the thread that ran the execution.
 *
 * The block comes from malloc, not db_private_alloc: a context kept for the next execution of a prepared statement
 * may be reused and freed by another worker thread, and a private heap is freed only by the thread that owns it.
 */

#ifndef _QEXEC_CTX_H_
#define _QEXEC_CTX_H_

#include "exec_mem_mgr.h"
#include "rowset.h"
#include "thread_compat.hpp"
#include "xasl_plan_blob.h"

struct xasl_node;
struct xasl_state;

typedef struct query_exec_ctx QUERY_EXEC_CTX;
typedef struct row_source_state ROW_SOURCE_STATE;
typedef struct row_source_vtable ROW_SOURCE_VTABLE;

typedef enum rs_status
{
  RS_MORE = 0,
  RS_EOF = 1,
  RS_ERROR = -1
} RS_STATUS;

typedef RS_STATUS (*RS_NEXT_FN) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
				 ROWSET * out, uint32_t max_rows);

#define RS_STATE_OPEN    0x1	/* between open and close_pass */
#define RS_STATE_SAVED   0x2	/* between save_cursor and restore_cursor */

/* the head of every row source's state; the type's own fields follow it */
struct row_source_state
{
  RS_NEXT_FN next_fn;		/* first: the parent calls it directly */
  const ROW_SOURCE *plan;
  const ROW_SOURCE_VTABLE *vtbl;
  ROW_SOURCE_STATE *parent;
  ROW_SOURCE_STATE *first_child;
  ROW_SOURCE_STATE *next_sibling;
  ROWSET *out;			/* the node's output rowset, NULL for a node that returns no rows */
  uint32_t state_flags;		/* RS_STATE_* */
};

/* what a row source type does; a NULL entry does nothing and succeeds */
struct row_source_vtable
{
  uint32_t state_size;		/* the size of the type's state, which starts with ROW_SOURCE_STATE */
  uint32_t spec_size;		/* the size of a node's spec in the plan, 0 for none */
  int (*open) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  RS_NEXT_FN default_next;	/* installed into next_fn when the context is set up */
  int (*close_pass) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  int (*save_cursor) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  int (*restore_cursor) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  void (*release) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
};

struct query_exec_ctx
{
  char **segs;			/* segs[i]: segment i of the plan */
  const XASL_PLAN_BLOB *plan;
  ROW_SOURCE_STATE *root;
  ROW_SOURCE_STATE **close_nodes;	/* the nodes whose type has a release, in pre-order */
  ROWSET **clear_rowsets;	/* the output rowsets the end of an execution resets */
  uint32_t close_cnt;
  uint32_t clear_rowset_cnt;
  bool released;		/* the last execution has been released */
  EXEC_MEM_MGR mem_mgr;		/* the operators' budgets; the rowset arenas count in its untunable_bytes */

  /* the legacy XASL tree RS_LEGACY_XASL_BRIDGE runs; removed with it (CBRD-28951) */
  struct xasl_node *legacy_xasl;
  struct xasl_state *legacy_xasl_state;
};

static inline void *
qexec_ctx_slot (const QUERY_EXEC_CTX * ctx, SEG_SLOT_REF ref)
{
  return *(char **) ((char *) ctx->segs + ref.seg_byte_idx) + ref.byte_offset;
}

static inline const void *
qexec_rs_spec (const QUERY_EXEC_CTX * ctx, const ROW_SOURCE_STATE * state)
{
  return (const char *) ctx->plan + state->plan->spec_off;
}

extern const ROW_SOURCE_VTABLE *qexec_rs_vtable (uint32_t type);

extern int qexec_ctx_init (THREAD_ENTRY * thread_p, const XASL_PLAN_BLOB * plan, QUERY_EXEC_CTX ** ctx_out);
extern int qexec_ctx_release (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);
extern void qexec_ctx_reuse_reset (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);
extern void qexec_ctx_destroy (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);

extern int qexec_rs_open (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern int qexec_rs_close_pass (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern int qexec_rs_save_cursor (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * subtree);
extern int qexec_rs_restore_cursor (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * subtree);
extern RS_STATUS qexec_rs_next_eof (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
				    ROWSET * out, uint32_t max_rows);

extern const ROW_SOURCE_VTABLE rs_Legacy_bridge_vtable;
extern int qexec_execute_legacy_bridge (THREAD_ENTRY * thread_p, struct xasl_node *xasl, struct xasl_state *xasl_state);
extern const XASL_PLAN_BLOB *qexec_legacy_bridge_plan (size_t * byte_len);

#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: run a type with the test's own functions */
extern void exec_test_set_rs_vtable (ROW_SOURCE_TYPE type, const ROW_SOURCE_VTABLE * vtbl);
#endif

#endif /* _QEXEC_CTX_H_ */
