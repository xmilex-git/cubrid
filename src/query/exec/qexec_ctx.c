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
 * qexec_ctx.c - the execution context of a read-only plan and the life cycle of its row sources (CBRD-28929)
 */

#include "qexec_ctx.h"

#include <assert.h>
#include <string.h>
#include <time.h>

#include "error_manager.h"
#include "exec_test_hooks.h"
#include "log_impl.h"
#include "memory_alloc.h"
#include "page_buffer.h"
#include "qexec_trace.h"
#include "query_manager.h"
#include "rowset_expr.h"
#include "runtime_memory.h"
#include "thread_entry.hpp"
#include "thread_manager.hpp"
#include "tz_support.h"
#include "util_func.h"
#include "xasl_plan_link.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define QEXEC_CTX_SEG_AREA_ALIGN 64	/* the largest segment alignment */

static const ROW_SOURCE_VTABLE *const qexec_Rs_vtables[RS_TYPE_MAX] = {
  NULL,
  &rs_Legacy_bridge_vtable
};

#if defined (CUBRID_UNIT_TEST_ENABLED)
static const ROW_SOURCE_VTABLE *qexec_Test_rs_vtables[RS_TYPE_MAX];

void
exec_test_set_rs_vtable (ROW_SOURCE_TYPE type, const ROW_SOURCE_VTABLE * vtbl)
{
  qexec_Test_rs_vtables[type] = vtbl;
}
#endif /* CUBRID_UNIT_TEST_ENABLED */

static const ROWSET_DESC *qexec_node_out_desc (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node);
static ROWSET *qexec_ctx_rowset (const QUERY_EXEC_CTX * ctx, const ROWSET_DESC * desc);
static ROWSET_COL *qexec_ctx_shared_col (const QUERY_EXEC_CTX * ctx, const ROW_SOURCE * node, uint32_t col);
static void qexec_ctx_bind_states (QUERY_EXEC_CTX * ctx);
static ROW_SOURCE_STATE *qexec_ctx_node_state (const QUERY_EXEC_CTX * ctx, uint32_t node_off);

/*
 * qexec_rs_vtable () - the functions of a row source type
 *   return: the vtable, or NULL for a type this server cannot run
 *   type(in): ROW_SOURCE_TYPE
 */
const ROW_SOURCE_VTABLE *
qexec_rs_vtable (uint32_t type)
{
  if (type >= RS_TYPE_MAX)
    {
      return NULL;
    }
#if defined (CUBRID_UNIT_TEST_ENABLED)
  if (qexec_Test_rs_vtables[type] != NULL)
    {
      return qexec_Test_rs_vtables[type];
    }
#endif /* CUBRID_UNIT_TEST_ENABLED */
  return qexec_Rs_vtables[type];
}

static ROW_SOURCE_STATE *
qexec_ctx_node_state (const QUERY_EXEC_CTX * ctx, uint32_t node_off)
{
  if (node_off == XASL_PLAN_NULL_OFF)
    {
      return NULL;
    }
  return (ROW_SOURCE_STATE *) qexec_ctx_slot (ctx, xasl_plan_node (ctx->plan, node_off)->state_slot);
}

/* the description of a node's output rowset, NULL for a node that returns no rows */
static const ROWSET_DESC *
qexec_node_out_desc (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node)
{
  if (node->out_desc_off == XASL_PLAN_NULL_OFF)
    {
      return NULL;
    }
  return (const ROWSET_DESC *) ((const char *) plan + node->out_desc_off);
}

static ROWSET *
qexec_ctx_rowset (const QUERY_EXEC_CTX * ctx, const ROWSET_DESC * desc)
{
  SEG_SLOT_REF ref;

  if (desc == NULL)
    {
      return NULL;
    }
  ref.seg_byte_idx = desc->seg_byte_idx;
  ref.byte_offset = desc->byte_offset;
  return (ROWSET *) qexec_ctx_slot (ctx, ref);
}

/* the column that a shared column of node's rowset is: down from child to child, to the rowset that owns it */
static ROWSET_COL *
qexec_ctx_shared_col (const QUERY_EXEC_CTX * ctx, const ROW_SOURCE * node, uint32_t col)
{
  const ROWSET_DESC *desc = qexec_node_out_desc (ctx->plan, node);
  const ROWSET_COL_DESC *cdesc = &rowset_desc_cols (desc)[col];

  while (cdesc->flags & RCOL_FLAG_SHARED)
    {
      node = xasl_plan_child (ctx->plan, node, cdesc->child);
      col = cdesc->child_col;
      desc = qexec_node_out_desc (ctx->plan, node);
      cdesc = &rowset_desc_cols (desc)[col];
    }
  return qexec_ctx_rowset (ctx, desc)->cols[col];
}

/* points every state at its node, its functions, its output rowset and the states of its parent, first child and
 * next sibling */
static void
qexec_ctx_bind_states (QUERY_EXEC_CTX * ctx)
{
  const ROW_SOURCE *node;
  ROW_SOURCE_STATE *state;

  for (node = xasl_plan_node (ctx->plan, ctx->plan->root_off); node != NULL;
       node = xasl_plan_next_node (ctx->plan, node))
    {
      state = (ROW_SOURCE_STATE *) qexec_ctx_slot (ctx, node->state_slot);
      state->plan = node;
      state->vtbl = qexec_rs_vtable (node->type);
      state->next_fn = state->vtbl->default_next;
      state->parent = qexec_ctx_node_state (ctx, node->parent_off);
      state->first_child = qexec_ctx_node_state (ctx, node->first_child_off);
      state->next_sibling = qexec_ctx_node_state (ctx, node->next_sibling_off);
      state->out = qexec_ctx_rowset (ctx, qexec_node_out_desc (ctx->plan, node));
      state->state_flags = 0;
    }
}

/*
 * qexec_stmt_const_take () - take the constants of an execution at its start
 *   return: NO_ERROR, or ER_DATE_CONVERSION or the error of encoding the time
 *   thread_p(in):
 *   const_flags(in): XASL_PLAN_CONST_*, the optional constants the plan reads
 *   stmt_const(out):
 *
 * The time and the unseeded RAND () and DRAND () are taken for every execution, as the legacy executor takes them;
 * the session's time zone and the server's offset from UTC only when const_flags asks, since a statement that does
 * not read them would pay for nothing (asking the C library for the offset reads the zone file).
 */
int
qexec_stmt_const_take (THREAD_ENTRY * thread_p, uint32_t const_flags, STMT_CONST_SNAPSHOT * stmt_const)
{
  struct tm tm_val, *c_time_struct;
  struct drand48_data *rand_buf_p;
  time_t sec;
  int millisec;
  int error;

  util_get_second_and_ms_since_epoch (&sec, &millisec);
  c_time_struct = localtime_r (&sec, &tm_val);
  if (c_time_struct == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_DATE_CONVERSION, 0);
      return ER_DATE_CONVERSION;
    }
  stmt_const->sys_epochtime = (DB_TIMESTAMP) sec;
  error = db_datetime_encode (&stmt_const->sys_datetime, c_time_struct->tm_mon + 1, c_time_struct->tm_mday,
			      c_time_struct->tm_year + 1900, c_time_struct->tm_hour, c_time_struct->tm_min,
			      c_time_struct->tm_sec, millisec);
  if (error != NO_ERROR)
    {
      return error;
    }

  rand_buf_p = qmgr_get_rand_buf (thread_p);
  lrand48_r (rand_buf_p, &stmt_const->lrand);
  drand48_r (rand_buf_p, &stmt_const->drand);

  assert ((const_flags & ~XASL_PLAN_CONST_ALL) == 0);
  stmt_const->taken = const_flags;
  if (const_flags & XASL_PLAN_CONST_SESSION_TZ)
    {
      tz_get_session_tz_region (&stmt_const->session_tz_region);
    }
  if (const_flags & XASL_PLAN_CONST_SYS_TZ_OFFSET)
    {
      stmt_const->sys_tz_offset_mins = tz_get_offset_in_mins ();
    }
  return NO_ERROR;
}

/* the lengths of the two lists of a context: the nodes with a release and the output rowsets that can hold values */
static void
qexec_ctx_count_lists (const XASL_PLAN_BLOB * plan, uint32_t * close_cnt, uint32_t * clear_rowset_cnt)
{
  const ROW_SOURCE *node;
  const ROWSET_DESC *desc;

  *close_cnt = 0;
  *clear_rowset_cnt = 0;
  for (node = xasl_plan_node (plan, plan->root_off); node != NULL; node = xasl_plan_next_node (plan, node))
    {
      if (qexec_rs_vtable (node->type)->release != NULL)
	{
	  (*close_cnt)++;
	}
      desc = qexec_node_out_desc (plan, node);
      if (desc != NULL && rowset_desc_has_values (desc))
	{
	  (*clear_rowset_cnt)++;
	}
    }
}

/* the bytes in front of the segments: the context, the segment table and its two lists */
static size_t
qexec_ctx_head_size (const XASL_PLAN_BLOB * plan, uint32_t close_cnt, uint32_t clear_rowset_cnt)
{
  return sizeof (QUERY_EXEC_CTX) + plan->seg_cnt * sizeof (char *) + close_cnt * sizeof (ROW_SOURCE_STATE *)
    + clear_rowset_cnt * sizeof (ROWSET *) + plan->expr_cnt * sizeof (ROWSET_EXPR_STATE *);
}

/*
 * qexec_ctx_block_size () - the size of the one allocation of a plan's context
 *   return: bytes
 *   plan(in): a plan xasl_plan_validate () accepted
 */
size_t
qexec_ctx_block_size (const XASL_PLAN_BLOB * plan)
{
  const EXEC_SEG_DESC *segs = xasl_plan_segs (plan);
  size_t seg_area_size = 0;
  uint32_t close_cnt, clear_rowset_cnt, i;

  qexec_ctx_count_lists (plan, &close_cnt, &clear_rowset_cnt);
  for (i = 0; i < plan->seg_cnt; i++)
    {
      /* a size_t align: DB_ALIGN makes its mask in the type of align */
      seg_area_size = DB_ALIGN (seg_area_size, (size_t) segs[i].align) + segs[i].byte_size;
    }
  seg_area_size = DB_ALIGN (seg_area_size, (size_t) QEXEC_CTX_SEG_AREA_ALIGN) + rowset_expr_states_size (plan);
  return qexec_ctx_head_size (plan, close_cnt, clear_rowset_cnt) + QEXEC_CTX_SEG_AREA_ALIGN + seg_area_size;
}

/* the output rowset of the node node_id, which has one */
ROWSET *
qexec_ctx_node_rowset (const QUERY_EXEC_CTX * ctx, uint32_t node_id)
{
  const ROW_SOURCE *node = xasl_plan_node (ctx->plan, ctx->plan->root_off);

  while (node->node_id != node_id)
    {
      node = xasl_plan_next_node (ctx->plan, node);
    }
  return qexec_ctx_rowset (ctx, qexec_node_out_desc (ctx->plan, node));
}

/*
 * qexec_ctx_init () - set up the context of an execution of a plan
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 *   thread_p(in):
 *   heap_id(in): the heap of the context's block, which is also that of the execution until qexec_ctx_reuse_reset ()
 *		  names another. Only a test runs without a query: it gives 0
 *   plan(in): a plan xasl_plan_validate () accepted; it is only read
 *   linked(in): its link table, which lives as long as the context; NULL for a plan without a program of expressions
 *   ctx_out(out): the context, to be freed by qexec_ctx_destroy () on any thread of the query
 *
 * One allocation holds the context, the segment table, the release lists and the zeroed segments, in which every
 * output rowset is laid out.
 */
int
qexec_ctx_init (THREAD_ENTRY * thread_p, HL_HEAPID heap_id, const XASL_PLAN_BLOB * plan,
		const XASL_PLAN_LINKED * linked, QUERY_EXEC_CTX ** ctx_out)
{
  const EXEC_SEG_DESC *segs = xasl_plan_segs (plan);
  const ROW_SOURCE *node;
  const ROWSET_DESC *desc;
  QUERY_EXEC_CTX *ctx;
  size_t head_size, seg_off;
  uintptr_t seg_area;
  uint32_t close_cnt, clear_rowset_cnt, i, j;

#if !defined (CUBRID_UNIT_TEST_ENABLED)
  assert (heap_id != 0);	/* else nothing would count the context */
#endif
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_CTX_INIT);
  qexec_ctx_count_lists (plan, &close_cnt, &clear_rowset_cnt);
  head_size = qexec_ctx_head_size (plan, close_cnt, clear_rowset_cnt);
  ctx = EXEC_TEST_FAIL (EXEC_TEST_FAIL_CTX_ALLOC) ? NULL
    : (QUERY_EXEC_CTX *) rtmem_alloc (heap_id, qexec_ctx_block_size (plan));
  if (ctx == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;	/* set by the heap */
    }

  ctx->segs = (char **) (ctx + 1);
  ctx->close_nodes = (ROW_SOURCE_STATE **) (ctx->segs + plan->seg_cnt);
  ctx->clear_rowsets = (ROWSET **) (ctx->close_nodes + close_cnt);
  ctx->exprs = (ROWSET_EXPR_STATE **) (ctx->clear_rowsets + clear_rowset_cnt);
  ctx->plan = plan;
  ctx->running = NULL;
  ctx->trace = NULL;
  ctx->outer = NULL;
  ctx->entered = false;
  ctx->close_cnt = close_cnt;
  ctx->clear_rowset_cnt = clear_rowset_cnt;
  ctx->released = false;
  ctx->legacy_xasl = NULL;
  ctx->legacy_xasl_state = NULL;
  ctx->live_area_cnt = 0;
  ctx->heap_id = heap_id;
  ctx->block_heap_id = heap_id;
  ctx->account = rtmem_heap_get_account (heap_id);
  ctx->query_id = NULL_QUERY_ID;
  memset (&ctx->stmt_const, 0, sizeof (ctx->stmt_const));
  ctx->dbvals = NULL;
  ctx->dbval_cnt = 0;

  seg_area = DB_ALIGN ((uintptr_t) ctx + head_size, QEXEC_CTX_SEG_AREA_ALIGN);
  for (i = 0, seg_off = 0; i < plan->seg_cnt; i++)
    {
      seg_off = DB_ALIGN (seg_off, (size_t) segs[i].align);
      ctx->segs[i] = (char *) (seg_area + seg_off);
      memset (ctx->segs[i], 0, segs[i].byte_size);
      seg_off += segs[i].byte_size;
    }

  qexec_ctx_bind_states (ctx);
  ctx->root = qexec_ctx_node_state (ctx, plan->root_off);
  for (node = xasl_plan_node (plan, plan->root_off), i = 0, j = 0; node != NULL;
       node = xasl_plan_next_node (plan, node))
    {
      if (qexec_rs_vtable (node->type)->release != NULL)
	{
	  ctx->close_nodes[i++] = (ROW_SOURCE_STATE *) qexec_ctx_slot (ctx, node->state_slot);
	}
      desc = qexec_node_out_desc (plan, node);
      if (desc != NULL)
	{
	  (void) rowset_layout (desc, (char *) qexec_ctx_rowset (ctx, desc));
	  qexec_ctx_rowset (ctx, desc)->arena.heap_id = &ctx->heap_id;
	  if (rowset_desc_has_values (desc))
	    {
	      ctx->clear_rowsets[j++] = qexec_ctx_rowset (ctx, desc);
	    }
	}
    }

  /* every rowset is laid out: the shared columns can point at their owners' */
  for (node = xasl_plan_node (plan, plan->root_off); node != NULL; node = xasl_plan_next_node (plan, node))
    {
      desc = qexec_node_out_desc (plan, node);
      for (i = 0; desc != NULL && i < desc->col_cnt; i++)
	{
	  if (rowset_desc_cols (desc)[i].flags & RCOL_FLAG_SHARED)
	    {
	      qexec_ctx_rowset (ctx, desc)->cols[i] = qexec_ctx_shared_col (ctx, node, i);
	    }
	}
    }

  if (plan->expr_cnt > 0)
    {
      char *const states = (char *) (seg_area + DB_ALIGN (seg_off, (size_t) QEXEC_CTX_SEG_AREA_ALIGN));

      assert (linked != NULL);
      memset (states, 0, rowset_expr_states_size (plan));
      rowset_expr_layout (ctx, linked->exprs, states);
    }

  *ctx_out = ctx;
  return NO_ERROR;
}

/*
 * qexec_ctx_release () - end an execution: close the root with everything open below it, release the nodes on the
 *			  release list, children before their parents, then reset the output rowsets that can hold values
 *   return: NO_ERROR, or the first error a close_pass returned; every node is released either way
 *   thread_p(in):
 *   ctx(in):
 */
int
qexec_ctx_release (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx)
{
  /* the thread that ends an execution need not be the one that ran it */
  const bool enters = !ctx->entered && thread_p != NULL;
  ROW_SOURCE_STATE *state;
  int error;
  bool old_check_interrupt;
  uint32_t i;

  if (ctx->released)
    {
      return NO_ERROR;
    }
  ctx->released = true;
  assert (enters || thread_p == NULL || thread_p->exec_ctx == ctx);	/* nobody else is in it */
  if (enters)
    {
      qexec_ctx_enter (thread_p, ctx);
    }
  old_check_interrupt = logtb_set_check_interrupt (thread_p, false);

  error = qexec_rs_close_pass (thread_p, ctx, ctx->root);
  /* pre-order puts a node before its descendants, so the reverse order releases them first */
  for (i = ctx->close_cnt; i-- > 0;)
    {
      state = ctx->close_nodes[i];
      assert (!(state->state_flags & RS_STATE_OPEN));	/* an open node has only open nodes above it */
      ctx->running = state;
      state->vtbl->release (thread_p, ctx, state);
    }
  ctx->running = NULL;
  /* every node with a work area has a release, which gave it back */
  assert (ctx->live_area_cnt == 0);
  for (i = 0; i < ctx->clear_rowset_cnt; i++)
    {
      rowset_reset (ctx->clear_rowsets[i]);
    }
  for (i = 0; i < ctx->plan->expr_cnt; i++)
    {
      rowset_expr_release (ctx->exprs[i]);
    }
  ctx->dbvals = NULL;
  ctx->dbval_cnt = 0;
  (void) logtb_set_check_interrupt (thread_p, old_check_interrupt);
  if (enters)
    {
      qexec_ctx_leave (thread_p, ctx);
    }
  return error;
}

/*
 * qexec_ctx_reuse_reset () - make a context ready for the next execution of its plan without allocating
 *   thread_p(in):
 *   heap_id(in): the heap of the next execution
 *   ctx(in): a context of the plan; it may come from an execution on another thread
 *
 * Releases the last execution if its caller did not (its query must not have ended then), clears the state segments and
 * binds the states again; the rowset segments keep their layout, emptied by the release.
 */
void
qexec_ctx_reuse_reset (THREAD_ENTRY * thread_p, HL_HEAPID heap_id, QUERY_EXEC_CTX * ctx)
{
  const EXEC_SEG_DESC *segs = xasl_plan_segs (ctx->plan);
  uint32_t i;

  (void) qexec_ctx_release (thread_p, ctx);
  qexec_trace_end (ctx);
  assert (!ctx->entered);

  for (i = 0; i < ctx->plan->seg_cnt; i++)
    {
      if (segs[i].kind == EXEC_SEG_RS_STATE)
	{
	  memset (ctx->segs[i], 0, segs[i].byte_size);
	}
    }
  qexec_ctx_bind_states (ctx);
  ctx->heap_id = heap_id;
  ctx->account = rtmem_heap_get_account (heap_id);
  ctx->legacy_xasl = NULL;
  ctx->legacy_xasl_state = NULL;
  ctx->released = false;
}

/*
 * qexec_ctx_destroy () - release the last execution if its caller did not, and free the context
 *   thread_p(in):
 *   ctx(in):
 */
void
qexec_ctx_destroy (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx)
{
  (void) qexec_ctx_release (thread_p, ctx);
  qexec_trace_end (ctx);
  assert (!ctx->entered);	/* else a thread keeps a pointer to it */
  (void) rtmem_free (ctx->block_heap_id, ctx);
}

/*
 * qexec_ctx_enter () - the thread begins to work on an execution, or goes on with it
 *   thread_p(in):
 *   ctx(in): an execution no thread is in
 */
void
qexec_ctx_enter (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx)
{
  assert (!ctx->entered);
  ctx->entered = true;
  ctx->outer = thread_p->exec_ctx;
  thread_p->exec_ctx = ctx;
}

/*
 * qexec_ctx_leave () - the thread stops to work on the execution it entered last, on every way out
 */
void
qexec_ctx_leave (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx)
{
  assert (ctx->entered && thread_p->exec_ctx == ctx && ctx->running == NULL);
  thread_p->exec_ctx = ctx->outer;
  ctx->outer = NULL;
  ctx->entered = false;
}

/*
 * qexec_print_running () - the node that the calling thread runs, the nodes above it and the executions around it, for the
 *			    crash output of the server
 *   fp(in):
 *
 * Takes no lock and no memory and reads no page: the thread has crashed. A thread that is in no execution prints nothing.
 */
void
qexec_print_running (FILE * fp)
{
  const THREAD_ENTRY *thread_p = cubthread::find_entry ();
  const QUERY_EXEC_CTX *ctx;
  const ROW_SOURCE_STATE *state;
  const char *operation, *options;

  for (ctx = thread_p != NULL ? thread_p->exec_ctx : NULL; ctx != NULL; ctx = ctx->outer)
    {
      fprintf (fp, "\n%s: query_id %lld, ", ctx == thread_p->exec_ctx ? "running node" : "below the execution",
	       (long long) ctx->query_id);
      if (ctx->running == NULL)
	{
	  fprintf (fp, "between two calls of its nodes\n");
	  continue;
	}
      for (state = ctx->running; state != NULL; state = state->parent)
	{
	  operation = xasl_plan_rs_words (state->plan->type, &options);
	  fprintf (fp, "%s%u %s%s%s", state == ctx->running ? "" : " < ", XASL_PLAN_LINE_ID (state->plan->node_id),
		   operation, options[0] != '\0' ? " " : "", options);
	}
      fprintf (fp, "\n");
    }
}

/* The part of the look that a statement that goes on pays, for each row when a parent asks for one row at a time: false
 * when no reason to stop is there. true when one may be there, also that of another statement or of work that may not be
 * interrupted. Any order of the loads does: a reason that comes now is found by the next look. */
static inline bool
qexec_may_have_to_stop (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx)
{
  const rtmem_query_account_t *acc = ctx->account;
  const LOG_TDES *tdes = LOG_FIND_CURRENT_TDES (thread_p);
  INT64 now;

  return __atomic_load_n (&g_rtmem_pending_aborts, __ATOMIC_RELAXED) != 0
    || (acc != NULL && ((__atomic_load_n (&acc->flags, __ATOMIC_RELAXED) & RTMEM_ACC_FLAG_MUST_FAIL) != 0
			|| __atomic_load_n (&acc->no_memory, __ATOMIC_RELAXED) != 0))
    || (tdes != NULL && (tdes->interrupt || (tdes->query_timeout > 0 && logtb_is_query_deadline_passed (tdes, &now))));
}

/*
 * qexec_check_stop () - whether the statement has to end now: interrupted, over its query_timeout, refused memory, or
 *			 chosen to end for runtime_memory_limit
 *   return: NO_ERROR, or ER_INTERRUPTED with the error set; the end of the query names the limit if that was the reason
 *   thread_p(in):
 *   ctx(in): the execution, whose account the limit marks
 *
 * With the interrupt check of the thread off, only the memory still ends the statement, as in
 * qmgr_is_query_interrupted (). It only reads what other threads share. For a statement that goes on that is a few
 * loads and no write.
 */
int
qexec_check_stop (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx)
{
  bool continue_checking;

  if (__builtin_expect (!qexec_may_have_to_stop (thread_p, ctx), 1))
    {
      return NO_ERROR;
    }
  if (rtmem_heap_is_aborted_fast (ctx->heap_id, true) || rtmem_heap_must_fail (ctx->heap_id)
      || (logtb_get_check_interrupt (thread_p) && logtb_is_interrupted (thread_p, false, &continue_checking)))
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_INTERRUPTED, 0);
      return ER_INTERRUPTED;
    }
  return NO_ERROR;
}

/*
 * qexec_rs_open () - start a pass of a row source, also of one that is open
 *   return: NO_ERROR, or the error of the type's open; the state is open either way
 */
int
qexec_rs_open (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state)
{
  ROW_SOURCE_STATE *const caller = ctx->running;
  int error;

  ctx->running = state;
  if (ctx->trace != NULL)
    {
      error = qexec_rs_open_traced (thread_p, ctx, state);
    }
  else
    {
      error = state->vtbl->open != NULL ? state->vtbl->open (thread_p, ctx, state) : NO_ERROR;
    }
  ctx->running = caller;

  /* after a failure too: a child it had opened is closed with it */
  state->state_flags = RS_STATE_OPEN;
  return error;
}

/*
 * qexec_rs_close_pass () - end the pass of an open row source, then those of its open children; a closed one is left as
 *			    it is
 *   return: NO_ERROR, or the first error of a type's close_pass; the states are closed either way
 */
int
qexec_rs_close_pass (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state)
{
  ROW_SOURCE_STATE *const caller = ctx->running;
  int error;

  if (!(state->state_flags & RS_STATE_OPEN))
    {
      return NO_ERROR;
    }
  state->state_flags &= ~RS_STATE_OPEN;
  ctx->running = state;
  error = ctx->trace == NULL ? qexec_rs_close_type (thread_p, ctx, state)
    : qexec_rs_close_pass_traced (thread_p, ctx, state);
  ctx->running = caller;
  return error;
}

/* the close_pass of the type, then those of the children that are open; for qexec_rs_close_pass () */
int
qexec_rs_close_type (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state)
{
  ROW_SOURCE_STATE *child;
  int error, child_error;

  error = state->vtbl->close_pass != NULL ? state->vtbl->close_pass (thread_p, ctx, state) : NO_ERROR;
  for (child = state->first_child; child != NULL; child = child->next_sibling)
    {
      child_error = qexec_rs_close_pass (thread_p, ctx, child);
      if (error == NO_ERROR)
	{
	  error = child_error;
	}
    }
  return error;
}

/*
 * qexec_rs_next_eof () - the next_fn of a row source that has nothing more to return
 */
RS_STATUS
qexec_rs_next_eof (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state, uint32_t max_rows)
{
  if (state->out != NULL)
    {
      rowset_reset (state->out);
    }
  return RS_EOF;
}

#if !defined (NDEBUG)
/*
 * qexec_rs_check_call () - what a parent has to keep to when it asks for a batch
 *   return: the pages the thread has fixed, for qexec_rs_check_batch ()
 */
int
qexec_rs_check_call (THREAD_ENTRY * thread_p, const ROW_SOURCE_STATE * state)
{
  assert (state->state_flags & RS_STATE_OPEN);
  assert (!(state->state_flags & RS_STATE_ENDED));	/* it got RS_EOF and did not open the source again */
  return thread_p != NULL ? pgbuf_get_hold_count (thread_p) : 0;
}

/*
 * qexec_rs_check_batch () - what a row source has to keep to when it returns one
 *   held_pages(in): the pages the thread had fixed before the call
 */
void
qexec_rs_check_batch (THREAD_ENTRY * thread_p, ROW_SOURCE_STATE * state, RS_STATUS status, uint32_t max_rows,
		      int held_pages)
{
  if (status == RS_ERROR)
    {
      return;
    }
  assert (state->out == NULL || state->out->cnt <= max_rows);
  assert (state->out == NULL || status == RS_EOF || state->out->mask.active_cnt > 0);
  /* a page stays fixed between two calls */
  assert (thread_p == NULL || pgbuf_get_hold_count (thread_p) <= held_pages);
  if (status == RS_EOF)
    {
      state->state_flags |= RS_STATE_ENDED;
    }
}
#endif /* !NDEBUG */
