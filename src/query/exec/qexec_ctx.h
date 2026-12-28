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
 * the states of its parent, first child and next sibling, so a run never computes an address from the plan again. The
 * states of the plan's programs of expressions lie behind the segments.
 *
 * Life cycle of a row source:
 * - open starts a pass; the parent opens the children it pulls from. The next pass of a source that is open (the inner
 *   side of a nested loop, a correlated subquery) starts with another open, without a close between them. Open sees it:
 *   RS_STATE_OPEN is still set, and so are its children's. The node decides what it keeps: what it built from an input
 *   that is the same in every pass (a hash table, a sorted result) it returns again and leaves that child alone; a
 *   child whose rows it needs anew it opens again. After an open that failed the source is open too, so that its close
 *   ends what it had begun: a close_pass takes a state in which open stopped anywhere.
 * - next_fn puts a batch of at most max_rows rows (max_rows is at most the rowset's cap) into the node's output rowset,
 *   state->out: the plan settles where a node writes, so its parent knows the place before it asks. It returns
 *     RS_MORE	at least one row of the batch is active, and there may be more after it;
 *     RS_EOF	the pass has ended, and the batch is its last: it may be empty, or not. A node that knows its end tells
 *		it with the last row, so the inner side of a join on a unique key is asked once for each outer row;
 *     RS_ERROR	the error is set. The batch is not read, whatever it holds.
 *   So a parent reads the batch first and looks for the end after that:
 *     do
 *       status = qexec_rs_next (thread_p, ctx, child, max_rows);
 *       if (status == RS_ERROR) return RS_ERROR;
 *       the active rows of child->out, none or more
 *     while (status == RS_MORE);
 *   After RS_EOF it does not ask again before it has opened the node again. A call resets the rowset before it fills it
 *   (rowset_reset), so the parent is done with a batch before it asks for the next one. The parent calls next_fn through
 *   qexec_rs_next (). An operator whose way of producing rows is settled during the run stores another function in
 *   next_fn once, and every later call goes straight to it.
 * - close_pass ends the last pass of a node and keeps what it allocated, so a node opened again does not allocate it
 *   again. qexec_rs_close_pass () then closes the children that are open: a type's close_pass ends only its own part.
 * - The rows of a batch are valid until the next call for the node that returned it: its next, open, close_pass or
 *   release. A parent knows no more than this, and never where the bytes lie (a page, a copy, an arena). It must stay so:
 *   then only the scan changes on the day when it may return rows that lie in a page.
 * - Nobody holds a page when control goes from one node to another: not the node that returns, and not the parent that
 *   calls. Inside its own call a node fixes what it wants. A page fix holds a read latch, so a writer of the page would
 *   wait for the work of the other nodes, which has no limit; so a scan copies what its parent reads. A debug build
 *   checks it at each open, next and close_pass and at the return of next: the thread has as many pages fixed as at
 *   qexec_ctx_enter (), which are those of who started the execution. When a page can be held by a pin without a latch, a
 *   scan may keep its page until its next call; this text and qexec_check_held_pages () change then (ADR 0107).
 * - Between two calls a node holds nothing else that belongs to the thread that called it: memory of its private heap (but
 *   the DBVAL cells of its batch), a scan cache, a lock entry. Another thread may go on with the execution, and it can
 *   stop between two batches without a word to its nodes. A node that cannot keep to this says so in its own issue.
 * - release gives back everything at the end of an execution, after the close of the root and all that is open below
 *   it. Only the nodes whose type has a release are visited, children before their parents; release accepts a state
 *   that was never opened, and gives back the node's work area (exec_mem_mgr.h). Then the output rowsets that can hold
 *   values (SLICE, DBVAL, deferred columns) are reset, on the thread that ran the execution, and the states of the
 *   programs of expressions forget its bind values, its results and a kept error (rowset_expr.h).
 *
 * The running node: ctx->running is the node whose open, next_fn, close_pass or release runs now, NULL between the calls
 * of the driver. Each call of the driver sets it and puts back what was there, also after an error, so it is right again
 * in the parent. qexec_ctx_enter () makes the execution that of the thread (THREAD_ENTRY.exec_ctx) and
 * qexec_ctx_leave () the one before it, so a statement below another one never touches the node of the outer one. Who runs
 * an execution stays between the two for as long as it works on it: a cursor enters it again at each FETCH, on the thread
 * of that request, and a parallel worker enters the context of its own. An execution that nobody is in belongs to no
 * thread, and only such a one is freed. The crash output of the server names the running node and those above it
 * (qexec_print_running ()); in a core it is
 *   ((QUERY_EXEC_CTX *) thread_p->exec_ctx)->running->plan->node_id
 * The plan is there as long as somebody is in its execution. Only the thread itself reads and writes these fields.
 *
 * What every operator keeps to, so that a statement stops, encrypts and counts as on the legacy executor:
 * - Stop: an interrupt, killtran, query_timeout and runtime_memory_limit end a statement where qexec_check_stop () looks.
 *   qexec_rs_next () looks before every batch, so next_fn is never called without it. A loop of an operator that works
 *   on more than a page or ROWSET_MAX_CAP rows without a call of qexec_rs_next () (a sort of rows in memory, the walk
 *   of a hash table) calls qexec_check_stop () itself, once for each such part. On RS_ERROR or an error of the look an
 *   operator returns at once and cleans up nothing: that is what release is for.
 * - The look leaves the interrupt set, so each worker of a parallel statement finds it by itself. What ends the
 *   statement clears it (qexec_execute_query ()). A page fix or a new page of a list file that finds it does clear it:
 *   nobody else sees it then. So an operator hands an error on as RS_ERROR, never as the end of the rows, and a parallel
 *   section tells its other workers, also those in the middle of a subquery.
 * - close_pass and release at the end of an execution run with the interrupt check of the thread off: the interrupt
 *   or the deadline that ended it still stands, and would fail every page fix of the clean-up. They must not wait.
 * - TDE: rows go to disk only through temp_store.h or a list file of ctx->query_id. Both are encrypted when the query
 *   reads a TDE class; a temp file an operator made itself would not be.
 * - Counters (perf_monitor.h) are raised by the operator that takes the work over, as often as the legacy executor does:
 *     Num_query_selects	the root of a query block, at each end of the block without an error
 *     Num_query_sscans, _lscans, _setscans, _methscans	a scan, once for each execution of its block, not for each rescan
 *     Num_query_iscans	an index scan, twice for each execution of its block (the legacy one counts its open and its close)
 *     Num_query_nljoins, _mjoins	a join, once for each execution of its block
 *     Num_query_hashjoins, _partitioned, _parallel	a hash join, one of the three for each execution of its block
 *     Num_query_inserts, _updates, _deletes	a DML block, at its end without an error; MERGE one for each part
 *     Num_sort_io_pages, _data_pages	the page buffer, while the sort has thread_set_sort_stats_active () on
 *     Num_regu_*	the call of a stored procedure (fetch.c)
 *   The slow query log, the event log and tranlist read these counters and the transaction; an operator does nothing.
 *
 * Memory: what an execution allocates is from ctx->heap_id, the context of its query (rtmem_qctx_to_heap_id ()). Any
 * thread of the query may free it there, as the FETCH of a cursor needs, and it is counted once, in the account of the
 * query, with that of the parallel workers, whose contexts take the same heap. So an execution is released before its
 * query ends. The block of the context itself is from the heap its creator names: the query's too, or the arena of a
 * cached plan for a context that stays for the next execution of the plan. That one is counted with the plan cache.
 * Memory of the thread's private heap never lies in a context past a call, except the values of a DBVAL cell.
 *
 * Every execution starts with its query_id, its statement constants (STMT_CONST_SNAPSHOT) and its bind values set in the
 * context before the root opens; they are only read from then on, so every thread that runs a part of the execution
 * reads the same ones. The bind values are the caller's own: nothing copies or changes them, and the release forgets
 * them, so a context kept for the next execution never points at values that are gone. An execution that goes on after
 * the request that brought the values (a cursor whose rows are made as they are fetched) needs a copy of them, in the
 * memory of its query.
 */

#ifndef _QEXEC_CTX_H_
#define _QEXEC_CTX_H_

#include <stdio.h>

#include "dbtype_def.h"
#include "exec_mem_mgr.h"
#include "exec_run.h"
#include "query_list.h"
#include "rowset.h"
#include "thread_compat.hpp"
#include "xasl_plan_blob.h"

struct rowset_expr_state;
struct xasl_node;
struct xasl_plan_linked;
struct xasl_state;

typedef struct query_exec_ctx QUERY_EXEC_CTX;
typedef struct qexec_trace QEXEC_TRACE;
typedef struct row_source_state ROW_SOURCE_STATE;
typedef struct row_source_vtable ROW_SOURCE_VTABLE;

typedef RS_STATUS (*RS_NEXT_FN) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
				 uint32_t max_rows);

#define RS_STATE_OPEN    0x1	/* between the first open and close_pass */
#define RS_STATE_ENDED   0x2	/* between RS_EOF and the next open; only a debug build sets it, to check its callers */

/* the head of every row source's state; the type's own fields follow it */
struct row_source_state
{
  RS_NEXT_FN next_fn;		/* first; called by qexec_rs_next () */
  const ROW_SOURCE *plan;
  const ROW_SOURCE_VTABLE *vtbl;
  ROW_SOURCE_STATE *parent;
  ROW_SOURCE_STATE *first_child;
  ROW_SOURCE_STATE *next_sibling;
  ROWSET *out;			/* the node's output rowset, where next_fn puts its rows; NULL for a node that returns none */
  uint32_t state_flags;		/* RS_STATE_* */
};

/* the state of RS_LEGACY_XASL_BRIDGE */
typedef struct rs_legacy_bridge_state
{
  ROW_SOURCE_STATE base;
  int error;			/* what qexec_execute_mainblock () returned */
} RS_LEGACY_BRIDGE_STATE;

/* a number that a row source type counts itself */
typedef struct rs_trace_stat
{
  const char *name;		/* "Rows Read"; the key in JSON is made of it: rows_read */
  bool is_bytes;		/* a size: K is 1024, else 1000 */
} RS_TRACE_STAT;

/* what a trace shows of a row source type beside what it counts for every node */
typedef struct rs_trace_desc
{
  const RS_TRACE_STAT *stats;	/* what the type counts itself (QEXEC_TRACE_ADD ()): only what the numbers of every node do
				 * not tell */
  uint32_t stat_cnt;

  /* the name of the class or the index that a node of the type reads or writes; NULL for a type without one. Runs after
   * the release of the execution, on the thread that prints its trace */
  void (*object_name) (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, const ROW_SOURCE * node, char *name,
		       size_t size);
} RS_TRACE_DESC;

/* what a row source type does. An entry is never NULL: what has nothing to do names the function of qexec_Rs_nothing. The
 * other columns of its row are the client's too (row_source_types.h) */
struct row_source_vtable
{
  int (*open) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  RS_NEXT_FN default_next;	/* installed into next_fn when the context is set up */
  int (*close_pass) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
  void (*release) (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);

  const RS_TRACE_DESC *trace;	/* what a trace has of the type's own */
};

/* a larger context block does not stay with the plan between two executions, as no thread and no query keeps more free
 * memory than this */
#define QEXEC_CTX_MAX_KEPT_BYTES ((size_t) 1024 * 1024)

struct query_exec_ctx:public EXEC_RUN
{
  char **segs;			/* segs[i]: segment i of the plan */
  ROW_SOURCE_STATE *root;
  ROW_SOURCE_STATE *running;	/* the node that runs now */
  QEXEC_TRACE *trace;		/* what each node took, NULL when the statement is not on trace (qexec_trace.h) */
  QUERY_EXEC_CTX *outer;	/* what the thread that is in this execution was in before */
  ROW_SOURCE_STATE **close_nodes;	/* the nodes whose type has a release, in pre-order */
  ROWSET **clear_rowsets;	/* the output rowsets the end of an execution resets */
  uint32_t close_cnt;
  uint32_t clear_rowset_cnt;
  struct rowset_expr_state **exprs;	/* the states of the plan's programs (rowset_expr.h); a spec names one by its index */
  bool released;		/* the last execution has been released */
  bool entered;			/* a thread is between qexec_ctx_enter () and qexec_ctx_leave () */
#if !defined (NDEBUG)
  int held_pages;		/* the pages that thread had fixed when it entered */
#endif
  uint32_t live_area_cnt;	/* work areas the operators have acquired and not released (exec_mem_mgr.h) */
  HL_HEAPID block_heap_id;	/* what this block is from */
  QUERY_ID query_id;		/* the execution's query, which owns the temp files of its operators (temp_store.h) */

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
			   const struct xasl_plan_linked *linked, QUERY_EXEC_CTX ** ctx_out);
extern ROWSET *qexec_ctx_node_rowset (const QUERY_EXEC_CTX * ctx, uint32_t node_id);
extern int qexec_ctx_release (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);
extern void qexec_ctx_reuse_reset (THREAD_ENTRY * thread_p, HL_HEAPID heap_id, QUERY_EXEC_CTX * ctx);
extern void qexec_ctx_destroy (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);

extern void qexec_ctx_enter (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);
extern void qexec_ctx_leave (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);
extern void qexec_print_running (FILE * fp);

extern int qexec_rs_open (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern int qexec_rs_close_pass (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern RS_STATUS qexec_rs_next_eof (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
				    uint32_t max_rows);
#if !defined (NDEBUG)
extern void qexec_check_held_pages (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx);
extern void qexec_rs_check_call (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, const ROW_SOURCE_STATE * state);
extern void qexec_rs_check_batch (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
				  RS_STATUS status, uint32_t max_rows);
#endif

extern int qexec_rs_close_type (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern int qexec_rs_close_pass_traced (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern RS_STATUS qexec_rs_next_traced (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state,
				       uint32_t max_rows);

/* the next batch of a row source, in state->out: the only way a parent asks for one */
static inline RS_STATUS
qexec_rs_next (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state, uint32_t max_rows)
{
  ROW_SOURCE_STATE *const caller = ctx->running;
  RS_STATUS status;

#if !defined (NDEBUG)
  qexec_rs_check_call (thread_p, ctx, state);
#endif
  if (qexec_check_stop (thread_p, ctx) != NO_ERROR)
    {
      return RS_ERROR;
    }
  ctx->running = state;
  status = __builtin_expect (ctx->trace == NULL, 1) ? state->next_fn (thread_p, ctx, state, max_rows)
    : qexec_rs_next_traced (thread_p, ctx, state, max_rows);
  ctx->running = caller;
#if !defined (NDEBUG)
  qexec_rs_check_batch (thread_p, ctx, state, status, max_rows);
#endif
  return status;
}

extern const ROW_SOURCE_VTABLE rs_Legacy_bridge_vtable;

/* the default functions, of a pass that finds nothing */
extern const ROW_SOURCE_VTABLE qexec_Rs_nothing;
extern int qexec_rs_open_nothing (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern int qexec_rs_close_nothing (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern void qexec_rs_release_nothing (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);
extern const RS_TRACE_DESC qexec_No_trace;
extern int qexec_execute_legacy_bridge (THREAD_ENTRY * thread_p, const XASL_PLAN_BLOB * plan, QUERY_EXEC_CTX * kept,
					struct xasl_node *xasl, struct xasl_state *xasl_state,
					const STMT_CONST_SNAPSHOT * stmt_const);

#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: run a type with the test's own functions */
extern void exec_test_set_rs_vtable (ROW_SOURCE_TYPE type, const ROW_SOURCE_VTABLE * vtbl);
#endif

#endif /* _QEXEC_CTX_H_ */
