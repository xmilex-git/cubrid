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
 * qexec_trace.h - what a traced execution counts for each node (CBRD-28964)
 *
 * The driver counts (qexec_rs_open (), qexec_rs_next (), qexec_rs_close_pass ()), so a row source does nothing for it: each
 * parent goes through the driver, also when a node stores another function in its next_fn. ctx->trace is NULL when the
 * session has no trace on, and then a pull pays the test of it and no more: no clock, no memory.
 *
 * Time, buffers and reads are differences around a call, so those of a node hold those of all nodes below it and of the
 * statements it runs. The page buffer counts for a thread on trace anyway, for a parallel worker in an array of its own.
 * What the release at the end of an execution takes is counted for no node.
 *
 * The numbers lie in one block from the memory of the query, by node_id, not in the context: a context that stays with a
 * cached plan has none of them. A row source type that has numbers of its own (the rows a scan read) names them in its
 * RS_TRACE_DESC and adds to them with QEXEC_TRACE_ADD ().
 *
 * The memory of a node is the most that one of its work areas held, and its temporary space what all its spills wrote to
 * files. The node is the one that acquired the area or opened the spill, whoever gives it back.
 *
 * The text is a table: the statement, then a line for each node in pre-order, its operation indented by the depth. Under it
 * stand the conditions, and the numbers that the types count themselves, by the Id of the line. A column that no line has a
 * number for is left out. The numbers are short: at most five digits and K, M, G or T. The JSON is an object for each line
 * with those below it in an array; every number in it is exact and there, 0 or not.
 *
 * A parallel worker runs on a context of its own and so counts into a block of its own, of the same plan. The leader adds
 * the blocks to its own after the workers ended: every number is a sum, but memory_bytes, a maximum (CBRD-28948).
 */

#ifndef _QEXEC_TRACE_H_
#define _QEXEC_TRACE_H_

#include <stdint.h>

#include "qexec_ctx.h"
#include "string_buffer.hpp"

typedef struct qexec_node_stats
{
  uint64_t starts;		/* calls of open */
  uint64_t calls;		/* calls of next_fn */
  uint64_t batches;		/* those that gave a row */
  uint64_t rows;
  uint64_t time_us;
  uint64_t buffers;		/* pages fetched */
  uint64_t reads;		/* pages read from disk */
  uint64_t memory_bytes;
  uint64_t temp_bytes;
  uint64_t *own;		/* the type's own numbers (RS_TRACE_DESC); NULL for none */
} QEXEC_NODE_STATS;

struct qexec_trace
{
  uint32_t node_cnt;
  QEXEC_NODE_STATS *nodes;	/* nodes[node_id] */
};

/* add n to a number of the row source's own, by its position in the RS_TRACE_DESC of its type */
#define QEXEC_TRACE_ADD(ctx, state, i, n) \
  do \
    { \
      if ((ctx)->trace != NULL) \
	{ \
	  (ctx)->trace->nodes[(state)->plan->node_id].own[(i)] += (n); \
	} \
    } \
  while (0)

extern int qexec_trace_begin (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx);
extern void qexec_trace_end (QUERY_EXEC_CTX * ctx);
extern QEXEC_NODE_STATS *qexec_trace_running (THREAD_ENTRY * thread_p);

extern void qexec_trace_print_text (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, string_buffer & out);
extern void qexec_trace_print_json (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, string_buffer & out);
#if defined (SERVER_MODE)
extern void qexec_trace_to_session (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx);
#endif

extern int qexec_rs_open_traced (THREAD_ENTRY * thread_p, QUERY_EXEC_CTX * ctx, ROW_SOURCE_STATE * state);

#endif /* _QEXEC_TRACE_H_ */
