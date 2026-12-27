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
 * qexec_trace.c - what a traced execution counts for each node (CBRD-28964)
 */

#include "qexec_trace.h"

#include <assert.h>
#include <string.h>

#include "error_code.h"
#include "exec_test_hooks.h"
#include "perf_monitor.h"
#include "runtime_memory.h"
#include "thread_entry.hpp"
#include "thread_manager.hpp"
#include "tsc_timer.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* the clock and the counters of the thread before a call */
typedef struct qexec_trace_mark
{
  TSC_TICKS tick;
  UINT64 buffers;
  UINT64 reads;
} QEXEC_TRACE_MARK;

static inline void
qexec_trace_take_mark (THREAD_ENTRY * thread_p, QEXEC_TRACE_MARK * mark)
{
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_TRACE_CLOCK);
  mark->buffers = perfmon_get_from_statistic (thread_p, PSTAT_PB_NUM_FETCHES);
  mark->reads = perfmon_get_from_statistic (thread_p, PSTAT_PB_NUM_IOREADS);
  tsc_getticks (&mark->tick);
}

/* add what a call of state took since mark; its numbers */
static inline QEXEC_NODE_STATS *
qexec_trace_add_since (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, const ROW_SOURCE_STATE * state,
		       const QEXEC_TRACE_MARK * mark)
{
  QEXEC_NODE_STATS *stats = &ctx->trace->nodes[state->plan->node_id];
  TSC_TICKS now;

  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_TRACE_CLOCK);
  tsc_getticks (&now);
  stats->time_us += tsc_elapsed_utime (now, mark->tick);
  stats->buffers += perfmon_get_from_statistic (thread_p, PSTAT_PB_NUM_FETCHES) - mark->buffers;
  stats->reads += perfmon_get_from_statistic (thread_p, PSTAT_PB_NUM_IOREADS) - mark->reads;
  return stats;
}

/* how many numbers of its own the type of the node has */
static size_t
qexec_trace_own_cnt (const ROW_SOURCE * node)
{
  const RS_TRACE_DESC *desc = qexec_rs_vtable (node->type)->trace;

  return desc != NULL ? desc->stat_cnt : 0;
}

/*
 * qexec_trace_begin () - have an execution count for each node, when the statement is on trace
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 *   thread_p(in):
 *   ctx(in/out): an execution before its first open, with the heap of its query
 *
 * A plan whose root is the bridge has the trace of the row executor and none of this.
 */
int
qexec_trace_begin (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx)
{
  const XASL_PLAN_BLOB *plan = ctx->plan;
  const ROW_SOURCE *node;
  QEXEC_TRACE *trace;
  uint64_t *own;
  size_t own_cnt = 0, bytes;

  assert (ctx->trace == NULL);
  if (!thread_is_on_trace (thread_p) || ctx->root->plan->type == RS_LEGACY_XASL_BRIDGE)
    {
      return NO_ERROR;
    }
  for (node = ctx->root->plan; node != NULL; node = xasl_plan_next_node (plan, node))
    {
      own_cnt += qexec_trace_own_cnt (node);
    }
  bytes = sizeof (QEXEC_TRACE) + plan->node_cnt * sizeof (QEXEC_NODE_STATS) + own_cnt * sizeof (uint64_t);
  trace = (QEXEC_TRACE *) rtmem_alloc (ctx->heap_id, bytes);
  if (trace == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;	/* set by the heap */
    }
  memset (trace, 0, bytes);
  trace->node_cnt = plan->node_cnt;
  trace->nodes = (QEXEC_NODE_STATS *) (trace + 1);
  own = (uint64_t *) (trace->nodes + plan->node_cnt);
  for (node = ctx->root->plan; node != NULL; node = xasl_plan_next_node (plan, node))
    {
      own_cnt = qexec_trace_own_cnt (node);
      trace->nodes[node->node_id].own = own_cnt > 0 ? own : NULL;
      own += own_cnt;
    }
  ctx->trace = trace;
  return NO_ERROR;
}

/*
 * qexec_trace_end () - give the numbers of an execution back, after its release, which still counts the memory of the
 *			nodes; before its query ends
 */
void
qexec_trace_end (QUERY_EXEC_CTX * ctx)
{
  if (ctx->trace != NULL)
    {
      assert (ctx->released);
      (void) rtmem_free (ctx->heap_id, ctx->trace);
      ctx->trace = NULL;
    }
}

/*
 * qexec_trace_running () - the numbers of the node that the thread runs, for what a node takes from another module
 *   return: NULL when the thread runs none or its execution is not on trace
 */
QEXEC_NODE_STATS *
qexec_trace_running (THREAD_ENTRY * thread_p)
{
  const QUERY_EXEC_CTX *ctx = thread_p != NULL ? thread_p->exec_ctx : NULL;

  if (ctx == NULL || ctx->trace == NULL || ctx->running == NULL)
    {
      return NULL;
    }
  return &ctx->trace->nodes[ctx->running->plan->node_id];
}

/* the open of a type; an open that fails is a start too */
int
qexec_rs_open_traced (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state)
{
  QEXEC_TRACE_MARK mark;
  int error;

  qexec_trace_take_mark (thread_p, &mark);
  error = state->vtbl->open != NULL ? state->vtbl->open (thread_p, ctx, state) : NO_ERROR;
  qexec_trace_add_since (thread_p, ctx, state, &mark)->starts++;
  return error;
}

/* the next batch of a node; one that ends in an error has no row */
RS_STATUS
qexec_rs_next_traced (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state, uint32_t max_rows)
{
  QEXEC_TRACE_MARK mark;
  QEXEC_NODE_STATS *stats;
  RS_STATUS status;

  qexec_trace_take_mark (thread_p, &mark);
  status = state->next_fn (thread_p, ctx, state, max_rows);
  stats = qexec_trace_add_since (thread_p, ctx, state, &mark);
  stats->calls++;
  if (status != RS_ERROR && state->out != NULL && state->out->mask.active_cnt > 0)
    {
      stats->batches++;
      stats->rows += state->out->mask.active_cnt;
    }
  return status;
}

/* the end of a pass, with those of the children */
int
qexec_rs_close_pass_traced (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state)
{
  QEXEC_TRACE_MARK mark;
  int error;

  qexec_trace_take_mark (thread_p, &mark);
  error = qexec_rs_close_type (thread_p, ctx, state);
  (void) qexec_trace_add_since (thread_p, ctx, state, &mark);
  return error;
}
