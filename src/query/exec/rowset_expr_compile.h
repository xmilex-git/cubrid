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

typedef struct rowset_expr_source
{
  const PRED_EXPR *where;	/* NULL for none */
  REGU_VARIABLE *const *values;	/* values[i] goes into the column value_cols[i] of the rowset, in this order */
  const uint32_t *value_cols;
  int value_cnt;
  const ROWSET_DESC *rowset;	/* the output rowset of the node */
    bool (*find_column) (void *arg, const REGU_VARIABLE * leaf, ROWSET_EXPR_COLUMN * column);	/* false: it has none */
  void *arg;
} ROWSET_EXPR_SOURCE;

extern int rowset_expr_compile (const ROWSET_EXPR_SOURCE * source, XASL_BLOB_BUILDER * builder, bool * native,
				uint32_t * index);

#endif /* _ROWSET_EXPR_COMPILE_H_ */
