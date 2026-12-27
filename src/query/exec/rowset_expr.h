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
 * rowset_expr.h - conditions and expressions over a batch of rows (CBRD-28933)
 *
 * One program (rowset_expr_plan.h) evaluates a node's condition and its expressions, for one row and for a batch. The
 * rows, values and errors are those of the row path (eval_pred (), fetch_peek_dbval ()) for the same tree. An operator:
 *
 *   open:	rowset_expr_open (thread_p, run, x)
 *   next:	if (rowset_expr_has_error (x)) return rowset_expr_raise (x);
 *		max_rows = rowset_expr_max_rows (x, max_rows);
 *		do
 *		  fill the node's rowset with at most max_rows rows, asking a child for at most max_rows
 *		  if (rowset_expr_run (thread_p, x) != NO_ERROR) return RS_ERROR;
 *		  status = rowset_expr_status (x, status);
 *		while (status == RS_MORE and no row of the rowset is active);
 *		return status;
 *
 * Errors. The row path takes the rows in order, in a row the condition and then the expressions in order; the first error
 * ends the statement, after the rows before it went to the parent; and a parent that stops earlier never sees it. A step
 * works on many rows before the next step starts. So:
 * - A step that finds an error at a row keeps it (rowset_expr_row_error ()). The rows from that one on leave every mask,
 *   the rowset's too; its cnt stays. The later steps go on with the rows before, and an error they find is at an earlier
 *   row, so it replaces the kept one. What stays is the first error of the row path, for the steps run in its order.
 * - XOR computes its right side after an error of its left one too, and the last error stays. So the rows of the right side
 *   are those up to the kept error, with its row: an error there at the same row replaces it (rowset_expr_plan.h). The
 *   row leaves the rowset when the outermost XOR ends, for a deferred column can be decoded for it until then.
 * - The rows before it are the batch. The error is raised by the next call, or at once when no row is left
 *   (rowset_expr_status ()). The next open and the release drop it.
 * - What has to end the statement is no error of a row: a step returns it, and the batch is lost.
 *
 * Steps have two forms, and the link chooses the functions (rowset_expr_loops.h):
 * - the batch form, fn (x, step, rows), for the rows of a mask. It may compute other rows too when that is cheaper and
 *   cannot be seen: the columns' cells of a row that is not in rows are not read by anybody. At its first row with an error
 *   it calls rowset_expr_row_error () and returns NO_ERROR; its results for the rows before are complete.
 * - the row form, fn (x, step), when the batch is one row. It reads and writes cell 0 and bit 0 and looks at no mask: who
 *   reaches a step has the row. After an error it returns ROWSET_EXPR_FAILED: the program goes on where XOR needs it, else
 *   it ends. A step without a row form is called in its batch form with a mask of one row.
 *
 * Beside computing. Some steps draw from a serial, change a variable, wait. The flags of a program say so
 * (rowset_expr_step_flags ()), and who runs it only reads them:
 * - ROWSET_EXPR_ROW_ORDER: others see how often a step runs, and before which one. The node works on one row at a time and
 *   asks its child for one, so the steps of a row come before those of the next, and none runs for a row that nobody asks
 *   for: after an error, or behind a LIMIT. The nodes above get their rows one by one too, so this holds for a statement:
 *   what a node does with a row comes before the next row is made below it. No parallel worker runs the program, and its
 *   statement ends before its first reply, for the client can stop fetching.
 * - ROWSET_EXPR_NO_PAGE: a step reads a page of the heap or waits for a lock. The thread holds no page of a heap or an index
 *   when the program runs, else two threads can wait for each other. So a scan that evaluates such a program on its rows
 *   takes them out of the page and lets it go first; deferred columns are decoded from the copy. No parallel worker runs
 *   it, as on the row path. A debug build checks the page.
 * - ROWSET_EXPR_SESSION: a step reads or changes the session, which no lock guards: no parallel worker runs the program. An
 *   execution that answers before its end reads it before that, for the next statement of the session changes it. A program
 *   that reads it without ROWSET_EXPR_ROW_ORDER reads it once (session_is_fixed in rowset_expr_compile.h).
 * A step that needs no order runs for the rows of its mask, and for no others. So a parent that can stop before the end of a
 * pass asks for no more rows than it takes.
 *
 * An operator without steps of its own (REX_CALL) runs its loop over raw values when it has one for its types (rowset_fn.h).
 * Else it calls the body that the row path calls. It gets the values of its operands as
 * DB_VALUEs, which point into their cells, and its value goes into the cell of dst: a string into the arena, what else owns
 * memory of the thread's heap stays in the cell, which gives it back. What the body allocates for itself it frees itself, but
 * for a compiled regular expression (below) and the statistics of a class that an execution has read (val_descr), which the
 * release frees; the library that allocates these two is not asked by the budget.
 * An error in the operand of a date or time function has the name that this function gives it (REX_NAME_ERROR).
 *
 * What a value lives in, and how long:
 * - a column of the node's rowset: as rowset.h says. A cell that is copied into it is its own; a string of it lies in the
 *   arena of the rowset, or where its source has it if that lives as long as the batch;
 * - a literal: in the link table (rowset_expr_link ()), which all threads read and nobody writes, its cur_row included;
 * - a bind value and what is computed once: in the rowset fixed, from the first open of an execution to its release. A
 *   fixed-size value is copied; a string or a DB_VALUE points into the caller's, which the release forgets;
 * - an outer value and what is computed for an open: in the rowset pass, until the next open. The outer value is not
 *   copied: its constant column points at the cell of the row cur_row of the other rowset, whose parent keeps it and has
 *   materialized the column. So every form reads it as cell 0;
 * - a temporary column: in the rowset temps, until the end of rowset_expr_run (), whichever way it ends. Its DBVAL cells may
 *   own memory of the thread's private heap, so nothing of that is left between two calls.
 * fixed and pass never own a DB_VALUE: what is computed into them is of a fixed size, a NUMERIC, or a string, a string of
 * bits, the name of an ENUM or a collection in their arena, which is of the memory of the query. The text of a kept error is
 * of it too.
 * - a collection of a constructor: in the arena of its rowset. Its elements point at what the operands point at. It is one
 *   piece of memory with room for all of them, so the functions of set_object.h fill it and allocate nothing. Nobody frees
 *   it, and nobody sorts it later: a comparison would, so it is made sorted for one;
 * - a compiled regular expression: in the state, from the first row that needs it to the release, or to another pattern.
 *   The library allocates it by itself, and the budget does not see it.
 *   shortcut: some KB for most patterns, but there is no bound with cppstd; charge it when a library tells its size.
 * What an operator reads after the run is in its rowset, never in a temporary column.
 */

#ifndef _ROWSET_EXPR_H_
#define _ROWSET_EXPR_H_

#include <stdint.h>

#include "fetch_arith_ops.h"
#include "exec_run.h"
#include "query_opfunc.h"
#include "rowset.h"
#include "rowset_expr_plan.h"
#include "rowset_fn.h"
#include "rowset_string.h"

struct drand48_data;
struct rtmem_arena;
struct tp_domain;

typedef struct rowset_expr_state ROWSET_EXPR_STATE;

#define ROWSET_EXPR_JUMP   1	/* the program goes on at the step's jump */
#define ROWSET_EXPR_END    2	/* the row form: the program ends for its row, which left the rowset */
#define ROWSET_EXPR_FAILED 3	/* the row form: an error is kept */

typedef int (*ROWSET_EXPR_FN) (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows);
typedef int (*ROWSET_EXPR_ROW_FN) (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step);

/* what runs a step: for a batch and for one row alone. Never NULL */
typedef struct rowset_expr_loops
{
  ROWSET_EXPR_FN batch;
  ROWSET_EXPR_ROW_FN row;
} ROWSET_EXPR_LOOPS;

/* how REX_SOME compares a value with the elements of a collection */
typedef struct rowset_expr_elements
{
  const DOMAIN_COMPARE *each;	/* the comparison with every element of a constant collection; NULL: each has its own */
  int row;			/* of the value's type in the table of comparisons (domain_compare_key_row ()) */
  REL_OP op;
} ROWSET_EXPR_ELEMENTS;

/* what a comparison settles before the rows: one with a bind value for each execution, else the link */
typedef union rowset_expr_rule
{
  ROWSET_STR_CMP compare;	/* REX_COMPARE */
  ROWSET_STR_LIKE like;		/* REX_LIKE */
  ROWSET_EXPR_ELEMENTS some;	/* REX_SOME */
} ROWSET_EXPR_RULE;

/* what a call needs of this process: the body, and the converters and comparisons for the domains of its operands */
typedef struct rowset_expr_called
{
  const ROWSET_EXPR_CALL *call;
  ARITH_OP op;			/* its value and its kept buffer are of each run */
  FETCH_ARITH_OP body;		/* of an operator; NULL when it fails for every value */
  QDATA_VALUE_FUNCTION function;	/* of a function that needs no more than the values */
  ROWSET_FN batch;		/* its loop over raw values (rowset_fn.h); NULL: the body, a row at a time */
  DOMAIN_COMPARE compares[2];	/* that op.decided names */
} ROWSET_EXPR_CALLED;

/* what a program names that only this process has; made with the link table of the plan, read by every execution */
typedef struct rowset_expr_link
{
  const ROWSET_EXPR_FN *fns;	/* fns[i]: the batch form of step i */
  const ROWSET_EXPR_ROW_FN *row_fns;
  const DOMAIN_COMPARE *compares;
  const ROWSET_EXPR_RULE *rules;	/* rules[i]: of comparison i */
  const ROWSET_EXPR_CALLED *calls;
  struct tp_domain **domains;	/* the plan's */
  ROWSET *literals;		/* NULL for none */
} ROWSET_EXPR_LINK;

#define ROWSET_EXPR_NO_ROW  UINT32_MAX

struct rowset_expr_state
{
  const ROWSET_EXPR_LINK *link;
  const ROWSET_EXPR_STEP *steps;
  ROWSET_COL **vals;		/* vals[v]: value v of the program */
  ROWSET_MASK **masks;		/* masks[0]: that of rs */
  uint64_t *bits;
  uint32_t words;		/* of one bitmap */
  uint32_t cnt;			/* the rows of the batch */
  ROWSET *rs;			/* the node's rowset */
  uint32_t start_cnt;
  uint32_t step_cnt;
  ROWSET *temps;		/* NULL for none, as fixed and pass */
  bool temps_own;		/* temps has a DBVAL column */
  bool opened;			/* this execution has opened the node */
  uint32_t max_level;
  int max_depth;		/* max_recursion_sql_depth */
  uint32_t row_of_once;		/* the row a step that runs once runs for; else ROWSET_EXPR_NO_ROW */
  uint32_t xor_depth;		/* the XORs that have begun and not ended */
  uint32_t xor_failed;		/* the row form: bit 0 says that a side of the innermost of them failed, bit 1 of the one
				 * around it, and so on. The kept error does not tell: it can be of a side of an outer one */

  int operand_error;		/* the name of an error in the operand that runs now (REX_NAME_ERROR), or NO_ERROR */

  /* the kept error */
  uint32_t error_cnt;		/* how many were kept: who looks before and after a call knows if it kept one */
  uint32_t error_row;		/* ROWSET_EXPR_NO_ROW for none */
  int error;
  int severity;			/* of an error with a text */
  char *message;		/* its text, of run->heap_id; NULL: the error has no arguments and was not set yet */

  const ROWSET_EXPR_RULE **rules;	/* rules[i]: the rule of comparison i, in the link or below */
  ROWSET_EXPR_RULE *own_rules;	/* those with a bind value */
  cub_compiled_regex **regexes;	/* NULL for one that is not compiled */
  DB_VALUE *args;		/* room for the operands of the call that has most */
  DB_VALUE **arg_ptrs;		/* ... and what the body gets */
  struct val_descr vd;		/* what a body reads of the execution; of a program with a call */
  uint32_t *done;		/* done[v]: a value computed once: the pass that did it (1 for the execution), 0 for not yet */
  uint32_t pass;		/* the number of the open, from 2 */
  struct drand48_data *rands;	/* the generators; done[dst] of its step tells that one has its seed */
  ROWSET *fixed;
  ROWSET *pass_rs;
  ROWSET **outer;		/* outer[v]: the rowset an outer value is read from */
  const ROWSET_EXPR_PROG *prog;
  const ROWSET_EXPR_VALUE *values;
  const EXEC_RUN *run;		/* the execution */
  THREAD_ENTRY *thread_p;	/* that of the running call */
};

/* the bitmaps of bits number n, TRUE; UNKNOWN is x->words behind it */
#define REX_TRUE(x, n)     ((x)->bits + (n))
#define REX_UNKNOWN(x, n)  ((x)->bits + (n) + (x)->words)

/* the output rowset of a node of the plan, which lies in the context of the execution */
typedef ROWSET *(*ROWSET_EXPR_NODE_FN) (const EXEC_RUN * run, uint32_t node_id);

extern size_t rowset_expr_link_size (const XASL_PLAN_BLOB * plan);
extern int rowset_expr_link (const XASL_PLAN_BLOB * plan, struct tp_domain **domains, struct rtmem_arena *arena,
			     ROWSET_EXPR_LINK ** links);
extern size_t rowset_expr_states_size (const XASL_PLAN_BLOB * plan);
extern void rowset_expr_layout (const EXEC_RUN * run, const ROWSET_EXPR_LINK * links, ROWSET_EXPR_NODE_FN rowset_of,
				ROWSET_EXPR_STATE ** states, char *base);
extern void rowset_expr_release (ROWSET_EXPR_STATE * x);

extern int rowset_expr_open (THREAD_ENTRY * thread_p, const EXEC_RUN * run, ROWSET_EXPR_STATE * x);
extern int rowset_expr_run (THREAD_ENTRY * thread_p, ROWSET_EXPR_STATE * x);
extern RS_STATUS rowset_expr_raise (ROWSET_EXPR_STATE * x);

extern int rowset_expr_row_error (ROWSET_EXPR_STATE * x, uint32_t row, int error);
extern int rowset_expr_row_error_set (ROWSET_EXPR_STATE * x, uint32_t row);
extern void rowset_expr_end_xor (ROWSET_EXPR_STATE * x);

extern size_t rowset_expr_collection_size (uint32_t cnt);
extern DB_COLLECTION *rowset_expr_collection_init (char *base, DB_TYPE type, struct tp_domain *domain, uint32_t cnt);
extern void rowset_expr_collection_sort (DB_COLLECTION * collection);

extern int rowset_expr_call_batch (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows);
extern int rowset_expr_cast_batch (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows);
extern ROWSET_EXPR_LOOPS rowset_expr_loops (const ROWSET_EXPR_VALUE * values, const ROWSET_EXPR_STEP * step);
extern int rowset_expr_row_by_batch (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step);

/* the rows of word w of a mask that are before row end */
static inline uint64_t
rowset_expr_rows_before (uint64_t bits, uint32_t w, uint32_t end)
{
  return w < end / 64U ? bits : w > end / 64U ? 0 : bits & (((uint64_t) 1 << (end % 64U)) - 1);
}

static inline bool
rowset_expr_has_error (const ROWSET_EXPR_STATE * x)
{
  return x->error_row != ROWSET_EXPR_NO_ROW;
}

/* how many rows the node may put into a batch and ask a child for */
static inline uint32_t
rowset_expr_max_rows (const ROWSET_EXPR_STATE * x, uint32_t max_rows)
{
  return (x->prog->flags & ROWSET_EXPR_ROW_ORDER) ? 1 : max_rows;
}

/* what the node returns for the batch it ran the program over; status is what it would return without an error */
static inline RS_STATUS
rowset_expr_status (ROWSET_EXPR_STATE * x, RS_STATUS status)
{
  if (__builtin_expect (x->error_row == ROWSET_EXPR_NO_ROW, 1))
    {
      return status;
    }
  return x->rs->mask.active_cnt > 0 ? RS_MORE : rowset_expr_raise (x);
}

#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: REX_TEST calls it for each row of the step: the step's aux, the row, the value of a and that of dst, whose
 * cell it fills. An error it returns is set */
extern int (*rowset_expr_Test_fn) (ROWSET_EXPR_STATE * x, uint32_t aux, uint32_t row, const ROWSET_COL * a,
				   ROWSET_COL * dst);
#endif

#endif /* _ROWSET_EXPR_H_ */
