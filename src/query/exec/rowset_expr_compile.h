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
 * rowset_expr_compile.h - the program of a node from the condition and the expressions of an XASL tree (CBRD-28933)
 *
 * This is the only part of the engine of batch expressions that knows REGU_VARIABLE and PRED_EXPR. Another source of
 * expressions brings a walk of its own and calls the same rowset_expr_emit.h.
 *
 * session_is_fixed: @name, ROW_COUNT () and LAST_INSERT_ID () are then read once for the execution, and the node keeps its
 * batches. Only who has the whole statement can say it, for another node can change what this one reads: that node's row
 * comes between two rows of this one. The statement, with every subquery and every block of it, has
 * - no assignment of a session variable (@name := ..), of whatever name;
 * - no stored procedure, function or method: it can run a SET, an INSERT or another statement of the session;
 * - no INSERT, UPDATE, DELETE or MERGE, whose AUTO_INCREMENT and triggers do the same;
 * - no EXEC_STATS () or TRACE_STATS ().
 * In doubt it is false, the safe value and that of a source filled with zeros: each row reads the session, one row at a time.
 */

#ifndef _ROWSET_EXPR_COMPILE_H_
#define _ROWSET_EXPR_COMPILE_H_

#include <stdint.h>

#include "regu_var.hpp"
#include "rowset.h"
#include "xasl_blob_builder.h"
#include "xasl_predicate.hpp"

/* where a leaf of the tree is read */
typedef struct rowset_expr_column
{
  bool outer;			/* of the rowset of node_id, at its cur_row; else of the node's own */
  bool deferred;		/* of the node's own: its owner decodes it late */
  uint32_t node_id;
  uint32_t col;
} ROWSET_EXPR_COLUMN;

/* the rows that stay: the three modes of a scan (QPROC_QUALIFICATION in query_evaluator.h, which only the server has) */
typedef enum rowset_expr_stay
{
  REX_STAY_TRUE = 0,		/* those that pass: QPROC_QUALIFIED */
  REX_STAY_FALSE,		/* those for which the condition is FALSE: QPROC_NOT_QUALIFIED */
  REX_STAY_ALL			/* all, and a column tells what it is: QPROC_QUALIFIED_OR_NOT */
} ROWSET_EXPR_STAY;

typedef struct rowset_expr_source
{
  const PRED_EXPR *where;	/* NULL for none */
  REGU_VARIABLE *const *values;	/* values[i] goes into the column value_cols[i] of the rowset, in this order */
  const uint32_t *value_cols;
  int value_cnt;
  bool session_is_fixed;	/* the statement does not change what it reads of the session (see above) */
  const ROWSET_DESC *rowset;	/* the output rowset of the node */
    bool (*find_column) (void *arg, const REGU_VARIABLE * leaf, ROWSET_EXPR_COLUMN * column);	/* false: it has none */
  void *arg;
  ROWSET_EXPR_STAY stay;
  uint32_t result_col;		/* REX_STAY_ALL: the INTEGER column that gets 1, 0 or NULL for UNKNOWN */
} ROWSET_EXPR_SOURCE;

extern int rowset_expr_compile (const ROWSET_EXPR_SOURCE * source, XASL_BLOB_BUILDER * builder, bool * native,
				uint32_t * index);

#endif /* _ROWSET_EXPR_COMPILE_H_ */
