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
 * xasl_plan_lower.h - from the optimizer's plan to row sources (CBRD-28934)
 *
 * The only part of src/query/exec that knows QO_PLAN. The optimizer's plan of a query block ends with pt_plan_query (),
 * long before the statement is complete, so there are two steps:
 * - xasl_plan_draft_block (), while the plan of the block lives: what the block's join tree becomes, kept with its XASL_NODE;
 * - xasl_plan_refusal (), for the finished tree of the statement: the one judgment, native or bridge. A native statement has
 *   row sources only; any other one runs whole on the row executor (RS_LEGACY_XASL_BRIDGE). Nothing changes that later: a
 *   server that has a native plan reads every record itself.
 *
 * Two tables say what has row sources, one row for each part (xasl_plan_lower.c): the nodes of an optimizer's plan, and what a
 * block has above its join tree. To make a part native: its function in its row, or its row out of the second table.
 *
 * A native statement runs on one thread, also where the row executor takes a parallel scan, until CBRD-28948.
 */

#ifndef _XASL_PLAN_LOWER_H_
#define _XASL_PLAN_LOWER_H_

#include "optimizer.h"

struct xasl_node;

extern void xasl_plan_draft_block (struct xasl_node *xasl, QO_PLAN * plan);
extern const char *xasl_plan_refusal (const struct xasl_node *xasl);

#endif /* _XASL_PLAN_LOWER_H_ */
