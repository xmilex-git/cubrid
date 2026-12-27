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
#include <ctype.h>
#include <stdio.h>
#include <string.h>

#include "error_code.h"
#include "dbtype_def.h"
#include "exec_test_hooks.h"
#include "intl_support.h"
#include "language_support.h"
#include "memory_private_allocator.hpp"
#include "perf_monitor.h"
#include "runtime_memory.h"
#if defined (SERVER_MODE)
#include "session.h"
#endif /* SERVER_MODE */
#include "system_parameter.h"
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

/* the columns of the table that hold a number */
typedef enum
{
  TRACE_COL_STARTS,
  TRACE_COL_EST_ROWS,
  TRACE_COL_ROWS,
  TRACE_COL_TIME,
  TRACE_COL_BUFFERS,
  TRACE_COL_READS,
  TRACE_COL_MEMORY,
  TRACE_COL_TEMP,
  TRACE_COL_COUNT
} TRACE_COL;

/* as wide as every cell of the column */
static const char *const qexec_Trace_titles[TRACE_COL_COUNT] = {
  " Starts ", " E-Rows ", " A-Rows ", "   A-Time   ", " Buffers ", " Reads  ", " Used-Mem ", " Used-Tmp"
};

/* a line of the trace: the statement at first, then each node in pre-order */
typedef struct trace_line
{
  const ROW_SOURCE *node;	/* NULL for the statement */
  int depth;
  uint32_t id;
  const char *operation;
  const char *options;
  QEXEC_NODE_STATS stats;	/* the statement has those of the root, but the memory, which is that of one operator */
} TRACE_LINE;

#define TRACE_NUMBER_SIZE 32

/* a class or an index with the name of its owner */
#define TRACE_NAME_SIZE (2 * DB_MAX_IDENTIFIER_LENGTH + 2)

static void
qexec_trace_first_line (const QUERY_EXEC_CTX * ctx, TRACE_LINE * line)
{
  line->node = NULL;
  line->depth = 0;
  line->id = 0;
  line->operation = "SELECT STATEMENT";	/* a plan writes nothing yet: the root of one that does gives the words */
  line->options = "";
  line->stats = ctx->trace->nodes[ctx->root->plan->node_id];
  line->stats.memory_bytes = 0;
  line->stats.temp_bytes = 0;
}

/* the line after line; false behind the last one */
static bool
qexec_trace_next_line (const QUERY_EXEC_CTX * ctx, TRACE_LINE * line)
{
  const XASL_PLAN_BLOB *plan = ctx->plan;
  const ROW_SOURCE *node = line->node, *up;

  if (node == NULL)
    {
      node = ctx->root->plan;
      line->depth = 1;
    }
  else
    {
      if (node->first_child_off != XASL_PLAN_NULL_OFF)
	{
	  line->depth++;
	}
      else
	{
	  for (up = node; up->next_sibling_off == XASL_PLAN_NULL_OFF && up->parent_off != XASL_PLAN_NULL_OFF;
	       up = xasl_plan_node (plan, up->parent_off))
	    {
	      line->depth--;
	    }
	}
      node = xasl_plan_next_node (plan, node);
      if (node == NULL)
	{
	  return false;
	}
    }
  line->node = node;
  line->id = XASL_PLAN_LINE_ID (node->node_id);
  line->operation = xasl_plan_rs_words (node->type, &line->options);
  line->stats = ctx->trace->nodes[node->node_id];
  return true;
}

/* the two words of a line as one text */
static void
qexec_trace_operation (const TRACE_LINE * line, char *text)
{
  snprintf (text, TRACE_NAME_SIZE, "%s%s%s", line->operation, line->options[0] != '\0' ? " " : "", line->options);
}

/* the text of a condition of the line, NULL for none */
static const char *
qexec_trace_condition (const QUERY_EXEC_CTX * ctx, const TRACE_LINE * line, uint32_t ROW_SOURCE::*off)
{
  return line->node == NULL || line->node->*off == XASL_PLAN_NULL_OFF ? NULL
    : (const char *) ctx->plan + line->node->*off;
}

/* the name of what the node of the line reads or writes, "" for none */
static void
qexec_trace_name (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, const TRACE_LINE * line, char *name)
{
  const RS_TRACE_DESC *desc = line->node != NULL ? qexec_rs_vtable (line->node->type)->trace : NULL;

  name[0] = '\0';
  if (desc != NULL && desc->object_name != NULL)
    {
      desc->object_name (thread_p, ctx, line->node, name, TRACE_NAME_SIZE);
    }
}

/* a number in at most five digits and its unit, a blank for none: 99999, 100K, 9999K, 10M. kilo is 1000 for a count and
 * 1024 for a size. Cut, not rounded */
static void
qexec_trace_short (uint64_t number, uint32_t kilo, char *text)
{
  const char units[] = " KMGT";
  int unit = 0;

  if (number >= 100000)
    {
      do
	{
	  number /= kilo;
	  unit++;
	}
      while (number >= 10000 && units[unit + 1] != '\0');
    }
  snprintf (text, TRACE_NUMBER_SIZE, "%llu%c", (unsigned long long) number, units[unit]);
}

/* the number of a line for a column; false when the cell stays empty */
static bool
qexec_trace_cell (const TRACE_LINE * line, int col, char *cell)
{
  uint64_t hundredths;

  switch (col)
    {
    case TRACE_COL_STARTS:
      qexec_trace_short (line->stats.starts, 1000, cell);
      return true;
    case TRACE_COL_EST_ROWS:
      cell[0] = '\0';
      if (line->node == NULL || line->node->est_rows == 0)
	{
	  return false;
	}
      /* an estimate may be more than any integer */
      qexec_trace_short ((uint64_t) MIN (line->node->est_rows, 1e18f), 1000, cell);
      return true;
    case TRACE_COL_ROWS:
      qexec_trace_short (line->stats.rows, 1000, cell);
      return true;
    case TRACE_COL_TIME:
      hundredths = MAX ((line->stats.time_us + 5000) / 10000, 1);	/* never 0: it ran */
      snprintf (cell, TRACE_NUMBER_SIZE, "%02llu:%02llu:%02llu.%02llu", (unsigned long long) (hundredths / 360000),
		(unsigned long long) (hundredths / 6000 % 60), (unsigned long long) (hundredths / 100 % 60),
		(unsigned long long) (hundredths % 100));
      return true;
    case TRACE_COL_BUFFERS:
      qexec_trace_short (line->stats.buffers, 1000, cell);
      return line->stats.buffers > 0;
    case TRACE_COL_READS:
      qexec_trace_short (line->stats.reads, 1000, cell);
      return line->stats.reads > 0;
    case TRACE_COL_MEMORY:
      cell[0] = '\0';
      if (line->stats.memory_bytes > 0)
	{
	  qexec_trace_short (line->stats.memory_bytes, 1024, cell);
	  strcat (cell, "    ");	/* room for the passes, " (1)" */
	}
      return line->stats.memory_bytes > 0;
    case TRACE_COL_TEMP:
      cell[0] = '\0';
      if (line->stats.temp_bytes > 0)
	{
	  qexec_trace_short (line->stats.temp_bytes, 1024, cell);
	}
      return line->stats.temp_bytes > 0;
    default:
      assert (false);
      cell[0] = '\0';
      return false;
    }
}

/* the places a name takes on a screen: two for a character of three bytes of UTF-8, as the Korean ones */
static int
qexec_trace_width (const char *text)
{
  int width = 0;

  if (LANG_SYS_CODESET != INTL_CODESET_UTF8)
    {
      return (int) strlen (text);
    }
  for (; *text != '\0'; text++)
    {
      width += (*text & 0xC0) == 0x80 ? 0 : (unsigned char) *text >= 0xE0 ? 2 : 1;
    }
  return width;
}

static void
qexec_trace_rule (string_buffer & out, char mark, int width)
{
  while (width-- > 0)
    {
      out += mark;
    }
  out += '\n';
}

/* " text   " in width places and its two blanks */
static void
qexec_trace_put_text (string_buffer & out, const char *text, int width)
{
  out (" %s%*s ", text, width - qexec_trace_width (text), "");
}

/* the title in the middle of width places */
static void
qexec_trace_put_title (string_buffer & out, const char *title, int width)
{
  const int left = (width - (int) strlen (title)) / 2;

  out (" %*s%s%*s |", left, "", title, width - left - (int) strlen (title), "");
}

/* the key of a statistic in JSON: "Total Number of Input Rows", total_number_of_input_rows */
static void
qexec_trace_key_of (const char *name, char *key)
{
  bool is_gap = false;

  for (; *name != '\0'; name++)
    {
      if (!isalnum ((unsigned char) *name))
	{
	  is_gap = true;
	  continue;
	}
      if (is_gap)
	{
	  *key++ = '_';
	}
      *key++ = (char) tolower ((unsigned char) *name);
      is_gap = false;
    }
  *key = '\0';
}

/* the numbers that the operators counted themselves, a line for each that is not 0 */
static void
qexec_trace_print_tuning (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, string_buffer & out)
{
  int width[3] = { (int) strlen ("Operation"), (int) strlen ("Name"), (int) strlen ("Statistic") };
  char operation[TRACE_NAME_SIZE], name[TRACE_NAME_SIZE], number[TRACE_NUMBER_SIZE];
  const RS_TRACE_DESC *desc;
  TRACE_LINE line;
  bool is_first, has_line = false;
  int total = 0, pass;
  uint32_t i;

  /* the first pass measures, the second one prints */
  for (pass = 0; pass < 2; pass++)
    {
      if (pass == 1)
	{
	  if (!has_line)
	    {
	      return;
	    }
	  total = width[0] + width[1] + width[2] + 26;
	  out ("\nTuning Info (identified by operation id):\n");
	  qexec_trace_rule (out, '=', total);
	  out ("|  Id |");
	  qexec_trace_put_title (out, "Operation", width[0]);
	  qexec_trace_put_title (out, "Name", width[1]);
	  qexec_trace_put_title (out, "Statistic", width[2]);
	  out ("  Value  |\n");
	  qexec_trace_rule (out, '=', total);
	}
      qexec_trace_first_line (ctx, &line);
      while (qexec_trace_next_line (ctx, &line))
	{
	  desc = qexec_rs_vtable (line.node->type)->trace;
	  for (i = 0, is_first = true; desc != NULL && i < desc->stat_cnt; i++)
	    {
	      if (line.stats.own[i] == 0)
		{
		  continue;
		}
	      has_line = true;
	      qexec_trace_operation (&line, operation);
	      qexec_trace_name (thread_p, ctx, &line, name);
	      if (pass == 0)
		{
		  width[0] = MAX (width[0], (int) strlen (operation));
		  width[1] = MAX (width[1], qexec_trace_width (name));
		  width[2] = MAX (width[2], (int) strlen (desc->stats[i].name));
		  continue;
		}
	      if (is_first)
		{
		  out ("| %3u |", line.id);
		}
	      else
		{
		  out ("|     |");
		}
	      qexec_trace_put_text (out, is_first ? operation : "", width[0]);
	      out ("|");
	      qexec_trace_put_text (out, is_first ? name : "", width[1]);
	      out ("|");
	      qexec_trace_put_text (out, desc->stats[i].name, width[2]);
	      qexec_trace_short (line.stats.own[i], desc->stats[i].is_bytes ? 1024 : 1000, number);
	      out ("| %8s|\n", number);
	      is_first = false;
	    }
	}
    }
  qexec_trace_rule (out, '=', total);
}

/*
 * qexec_trace_print_text () - the trace of an execution as a table
 *   thread_p(in):
 *   ctx(in): an execution on trace, released
 *   out(in/out): the text is added; without memory it is lost, as string_buffer says
 */
void
qexec_trace_print_text (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, string_buffer & out)
{
  int op_width = (int) strlen ("Operation"), name_width = (int) strlen ("Name"), total;
  char text[TRACE_NAME_SIZE], cell[TRACE_NUMBER_SIZE];
  const char *access, *filter;
  bool shows[TRACE_COL_COUNT], has_title;
  TRACE_LINE line;
  int col, width;

  for (col = 0; col < TRACE_COL_COUNT; col++)
    {
      /* the other ones only when a line has a number for them */
      shows[col] = col == TRACE_COL_STARTS || col == TRACE_COL_ROWS || col == TRACE_COL_TIME;
    }
  qexec_trace_first_line (ctx, &line);
  do
    {
      qexec_trace_operation (&line, text);
      /* one more for a line without options */
      op_width = MAX (op_width, line.depth + (int) strlen (text) + (line.options[0] == '\0' ? 1 : 0));
      qexec_trace_name (thread_p, ctx, &line, text);
      name_width = MAX (name_width, qexec_trace_width (text));
      for (col = 0; col < TRACE_COL_COUNT; col++)
	{
	  shows[col] |= qexec_trace_cell (&line, col, cell);
	}
    }
  while (qexec_trace_next_line (ctx, &line));

  total = 12 + op_width + name_width;
  for (col = 0; col < TRACE_COL_COUNT; col++)
    {
      total += shows[col] ? (int) strlen (qexec_Trace_titles[col]) + 1 : 0;
    }
  qexec_trace_rule (out, '-', total);
  out ("| Id  | %-*s| %-*s |", op_width, "Operation", name_width, "Name");
  for (col = 0; col < TRACE_COL_COUNT; col++)
    {
      if (shows[col])
	{
	  out ("%s|", qexec_Trace_titles[col]);
	}
    }
  out ("\n");
  qexec_trace_rule (out, '-', total);
  qexec_trace_first_line (ctx, &line);
  do
    {
      const bool has_condition = qexec_trace_condition (ctx, &line, &ROW_SOURCE::access_off) != NULL
	|| qexec_trace_condition (ctx, &line, &ROW_SOURCE::filter_off) != NULL;

      qexec_trace_operation (&line, text);
      out ("|%c%3u | %*s%-*s|", has_condition ? '*' : ' ', line.id, line.depth, "", op_width - line.depth, text);
      qexec_trace_name (thread_p, ctx, &line, text);
      qexec_trace_put_text (out, text, name_width);
      out ("|");
      for (col = 0; col < TRACE_COL_COUNT; col++)
	{
	  if (shows[col])
	    {
	      (void) qexec_trace_cell (&line, col, cell);
	      width = (int) strlen (qexec_Trace_titles[col]);
	      out ("%*s|", col == TRACE_COL_TIME ? -width : width, cell);
	    }
	}
      out ("\n");
    }
  while (qexec_trace_next_line (ctx, &line));
  qexec_trace_rule (out, '-', total);

  has_title = false;
  qexec_trace_first_line (ctx, &line);
  while (qexec_trace_next_line (ctx, &line))
    {
      access = qexec_trace_condition (ctx, &line, &ROW_SOURCE::access_off);
      filter = qexec_trace_condition (ctx, &line, &ROW_SOURCE::filter_off);
      if (access == NULL && filter == NULL)
	{
	  continue;
	}
      if (!has_title)
	{
	  out ("\nPredicate Information (identified by operation id):\n");
	  qexec_trace_rule (out, '-', 51);
	  out ("\n");
	  has_title = true;
	}
      out ("%4u - ", line.id);
      if (access != NULL)
	{
	  out ("access(%s)\n%s", access, filter != NULL ? "       " : "");
	}
      if (filter != NULL)
	{
	  out ("filter(%s)\n", filter);
	}
    }
  qexec_trace_print_tuning (thread_p, ctx, out);
}

/* , "key": "text". A text that is not UTF-8, which JSON cannot carry, is left out as the trace of the row executor does */
static void
qexec_trace_json_string (string_buffer & out, int indent, const char *key, const char *text)
{
  if (text == NULL || text[0] == '\0'
      || intl_check_utf8 ((const unsigned char *) text, (int) strlen (text), NULL) != INTL_UTF8_VALID)
    {
      return;
    }
  out (",\n%*s\"%s\": \"", indent, "", key);
  for (; *text != '\0'; text++)
    {
      if (*text == '"' || *text == '\\')
	{
	  out ("\\%c", *text);
	}
      else if ((unsigned char) *text < 0x20)
	{
	  out ("\\u%04x", *text);
	}
      else
	{
	  out += *text;
	}
    }
  out ("\"");
}

static void
qexec_trace_json_number (string_buffer & out, int indent, const char *key, uint64_t number)
{
  out (",\n%*s\"%s\": %llu", indent, "", key, (unsigned long long) number);
}

/* the object of a line and of all below it; line is the one behind them after it, false when there is none */
static bool
qexec_trace_json_line (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, TRACE_LINE * line, int indent,
		       string_buffer & out)
{
  const RS_TRACE_DESC *desc = line->node != NULL ? qexec_rs_vtable (line->node->type)->trace : NULL;
  const int depth = line->depth;
  char name[TRACE_NAME_SIZE];
  bool has_more, is_first;
  uint32_t i;

  out ("{\n%*s\"id\": %u", indent, "", line->id);
  qexec_trace_json_string (out, indent, "operation", line->operation);
  qexec_trace_json_string (out, indent, "options", line->options);
  qexec_trace_name (thread_p, ctx, line, name);
  qexec_trace_json_string (out, indent, "object_name", name);
  if (line->node != NULL && line->node->est_rows != 0)
    {
      out (",\n%*s\"e_rows\": %.0f", indent, "", line->node->est_rows);
    }
  qexec_trace_json_number (out, indent, "starts", line->stats.starts);
  qexec_trace_json_number (out, indent, "a_rows", line->stats.rows);
  qexec_trace_json_number (out, indent, "calls", line->stats.calls);
  qexec_trace_json_number (out, indent, "batches", line->stats.batches);
  qexec_trace_json_number (out, indent, "a_time_us", line->stats.time_us);
  qexec_trace_json_number (out, indent, "buffers", line->stats.buffers);
  qexec_trace_json_number (out, indent, "reads", line->stats.reads);
  qexec_trace_json_number (out, indent, "used_mem", line->stats.memory_bytes);
  qexec_trace_json_number (out, indent, "used_tmp", line->stats.temp_bytes);
  qexec_trace_json_string (out, indent, "access_predicates",
			   qexec_trace_condition (ctx, line, &ROW_SOURCE::access_off));
  qexec_trace_json_string (out, indent, "filter_predicates",
			   qexec_trace_condition (ctx, line, &ROW_SOURCE::filter_off));
  if (desc != NULL && desc->stat_cnt > 0)
    {
      out (",\n%*s\"tuning_info\": {", indent, "");
      for (i = 0; i < desc->stat_cnt; i++)
	{
	  qexec_trace_key_of (desc->stats[i].name, name);
	  out ("%s\n%*s\"%s\": %llu", i == 0 ? "" : ",", indent + 2, "", name, (unsigned long long) line->stats.own[i]);
	}
      out ("\n%*s}", indent, "");
    }
  has_more = qexec_trace_next_line (ctx, line);
  if (has_more && line->depth > depth)
    {
      out (",\n%*s\"children\": [", indent, "");
      for (is_first = true; has_more && line->depth > depth; is_first = false)
	{
	  out ("%s\n%*s", is_first ? "" : ",", indent + 2, "");
	  has_more = qexec_trace_json_line (thread_p, ctx, line, indent + 4, out);
	}
      out ("\n%*s]", indent, "");
    }
  out ("\n%*s}", indent - 2, "");
  return has_more;
}

/*
 * qexec_trace_print_json () - the trace of an execution as an object: the statement, with the nodes below it
 */
void
qexec_trace_print_json (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx, string_buffer & out)
{
  TRACE_LINE line;

  qexec_trace_first_line (ctx, &line);
  (void) qexec_trace_json_line (thread_p, ctx, &line, 2, out);
}

#if defined (SERVER_MODE)
/*
 * qexec_trace_to_session () - keep the trace of an execution for SHOW TRACE, in the format of the session
 *   thread_p(in):
 *   ctx(in): an execution after its release, also one that ended with an error; without a trace nothing is done
 */
void
qexec_trace_to_session (THREAD_ENTRY * thread_p, const QUERY_EXEC_CTX * ctx)
{
  string_buffer out (cubmem::PRIVATE_BLOCK_ALLOCATOR);

  if (ctx->trace == NULL)
    {
      return;
    }
  if (thread_p->trace_format == QUERY_TRACE_JSON)
    {
      qexec_trace_print_json (thread_p, ctx, out);
    }
  else
    {
      qexec_trace_print_text (thread_p, ctx, out);
    }
  (void) session_set_trace_plan_detail (thread_p, NULL);	/* that of the statement before */
  (void) session_set_trace_stats (thread_p, out.get_buffer (), thread_p->trace_format);
}
#endif /* SERVER_MODE */
