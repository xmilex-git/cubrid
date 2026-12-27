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
 * xasl_plan_link.h - what a read-only plan names that only this server process has (CBRD-28929)
 *
 * A plan holds no pointer, so it names a domain by its bytes. xasl_plan_link () looks each one up once and keeps the
 * pointers beside the plan, which stays as it came. The caller links a plan before any other thread can find it; from
 * then on the table is only read, as the plan is, and lives as long, in the pool of the cached plans. So it holds only what is the same for every
 * session; what a session or an execution decides (its time zone, its constants) is in QUERY_EXEC_CTX (qexec_ctx.h).
 */

#ifndef _XASL_PLAN_LINK_H_
#define _XASL_PLAN_LINK_H_

#include <stddef.h>

#include "xasl_plan_blob.h"

struct tp_domain;

typedef struct xasl_plan_linked
{
  size_t mem_bytes;		/* what the table takes from the pool, for the accounting of the cache that keeps it */
  struct rtmem_arena *arena;	/* the table is in it */
  struct tp_domain **domains;	/* domains[i]: domain i of the plan's domain table, in the process's domain cache, which
				 * keeps it until the process ends */
  struct rowset_expr_link *exprs;	/* exprs[i]: what program i names (rowset_expr.h); NULL for a plan without one */
} XASL_PLAN_LINKED;

extern int xasl_plan_link (const XASL_PLAN_BLOB * plan, XASL_PLAN_LINKED ** linked);
extern void xasl_plan_unlink (XASL_PLAN_LINKED * linked);
extern int xasl_plan_accept (const XASL_PLAN_BLOB * plan, size_t byte_len, XASL_PLAN_LINKED ** linked);

#endif /* _XASL_PLAN_LINK_H_ */
