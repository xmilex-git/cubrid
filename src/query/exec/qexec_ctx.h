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
 *   children before their parents; release accepts a state that was never opened, and gives back the node's work area
 *   (exec_mem_mgr.h). Then the output rowsets that can hold values (SLICE, DBVAL, deferred columns) are
 *   reset, on the thread that ran the execution.
 *
 * Memory: what an execution allocates is from ctx->heap_id, the context of its query (rtmem_qctx_to_heap_id ()). Any
 * thread of the query may free it there, as the FETCH of a cursor needs, and it is counted once, in the account of the
 * query, with that of the parallel workers, whose contexts take the same heap. So an execution is released before its
 * query ends. The block of the context itself is from the heap its creator names: the query's too, or the arena of a
 * cached plan for a context that stays for the next execution of the plan. That one is counted with the plan cache.
 * Memory of the thread's private heap never lies in a context past a call, except the values of a DBVAL cell.
 *
 * Every execution starts with its query_id and its statement constants (STMT_CONST_SNAPSHOT) set in the context
 * before the root opens; both are only read from then on, so every thread that runs a part of the execution reads
 * the same ones.
 */

#ifndef _QEXEC_CTX_H_
#define _QEXEC_CTX_H_

#include "dbtype_def.h"
#include "exec_mem_mgr.h"
#include "query_list.h"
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

/* the state of RS_LEGACY_XASL_BRIDGE */
typedef struct rs_legacy_bridge_state
{
  ROW_SOURCE_STATE base;
  int error;			/* what qexec_execute_mainblock () returned */
} RS_LEGACY_BRIDGE_STATE;

/* what a row source type does; a NULL entry does nothing and succeeds. The sizes of its state and its spec are the
 * client's too (xasl_plan_rs_size ()) */
struct row_source_vtable
{
  int (*open) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  RS_NEXT_FN default_next;	/* installed into next_fn when the context is set up */
  int (*close_pass) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  int (*save_cursor) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  int (*restore_cursor) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  void (*release) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
};

/*
 * The constants of one execution, taken once at its start by qexec_stmt_const_take (): what SYS_DATETIME and the
 * values made of it, RAND () and DRAND () without a seed return, and for a plan whose meta asks for them
 * (XASL_PLAN_CONST_*), the session's time zone and the server's offset from UTC. A copy, not a lookup: a statement
 * whose rows are made after its start (by another worker, after a SET TIME ZONE between fetches) reads the values of
 * its start.
 */
typedef struct stmt_const_snapshot
{
  DB_DATETIME sys_datetime;
  DB_TIMESTAMP sys_epochtime;	/* the same instant in seconds */
  long lrand;
  double drand;
  uint32_t taken;		/* XASL_PLAN_CONST_*: the ones below that were taken */
  TZ_REGION session_tz_region;	/* XASL_PLAN_CONST_SESSION_TZ */
  int sys_tz_offset_mins;	/* XASL_PLAN_CONST_SYS_TZ_OFFSET */
} STMT_CONST_SNAPSHOT;

/* a larger context block does not stay with the plan between two executions, as no thread and no query keeps more free
 * memory than this */
#define QEXEC_CTX_MAX_KEPT_BYTES ((size_t) 1024 * 1024)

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
  uint32_t live_area_cnt;	/* work areas the operators have acquired and not released (exec_mem_mgr.h) */
  HL_HEAPID heap_id;		/* what the running execution allocates from: the context of its query */
  HL_HEAPID block_heap_id;	/* what this block is from */
  QUERY_ID query_id;		/* the execution's query, which owns the temp files of its operators (temp_spill.h) */
  STMT_CONST_SNAPSHOT stmt_const;	/* the execution's constants */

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

extern int qexec_stmt_const_take (THREAD_ENTRY * thread_p, uint32_t const_flags, STMT_CONST_SNAPSHOT * stmt_const);
extern size_t qexec_ctx_block_size (const XASL_PLAN_BLOB * plan);
extern int qexec_ctx_init (THREAD_ENTRY * thread_p, HL_HEAPID heap_id, const XASL_PLAN_BLOB * plan,
			   QUERY_EXEC_CTX ** ctx_out);
extern int qexec_ctx_release (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);
extern void qexec_ctx_reuse_reset (THREAD_ENTRY * thread_p, HL_HEAPID heap_id, QUERY_EXEC_CTX * ctx);
extern void qexec_ctx_destroy (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);

extern int qexec_rs_open (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern int qexec_rs_close_pass (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern int qexec_rs_save_cursor (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * subtree);
extern int qexec_rs_restore_cursor (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * subtree);
extern RS_STATUS qexec_rs_next_eof (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
				    ROWSET * out, uint32_t max_rows);

extern const ROW_SOURCE_VTABLE rs_Legacy_bridge_vtable;
extern int qexec_execute_legacy_bridge (THREAD_ENTRY * thread_p, const XASL_PLAN_BLOB * plan, QUERY_EXEC_CTX * kept,
					struct xasl_node *xasl, struct xasl_state *xasl_state,
					const STMT_CONST_SNAPSHOT * stmt_const);

#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: run a type with the test's own functions */
extern void exec_test_set_rs_vtable (ROW_SOURCE_TYPE type, const ROW_SOURCE_VTABLE * vtbl);
#endif

#endif /* _QEXEC_CTX_H_ */
