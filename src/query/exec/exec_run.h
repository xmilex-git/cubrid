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
 * exec_run.h - what the parts of an execution read of it: its plan, its memory, its bind values and its constants (CBRD-28986)
 *
 * The context of an execution (QUERY_EXEC_CTX, qexec_ctx.h) is an EXEC_RUN with what runs its nodes. A program of expressions
 * is below it and knows this alone.
 */

#ifndef _EXEC_RUN_H_
#define _EXEC_RUN_H_

#include <stdint.h>

#include "dbtype_def.h"
#include "system.h"
#include "thread_compat.hpp"
#include "tz_support.h"
#include "xasl_plan_blob.h"

struct rtmem_query_account;

/* what a node returns with its rows */
typedef enum rs_status
{
  RS_MORE = 0,
  RS_EOF = 1,
  RS_ERROR = -1
} RS_STATUS;

/*
 * The constants of one execution, taken once at its start by qexec_stmt_const_take (): what SYS_DATETIME and the
 * values made of it, RAND () and DRAND () without a seed return, and for a plan whose meta asks for them
 * (XASL_PLAN_CONST_*), the session's time zone and the server's offset from UTC. A copy, not a lookup: a statement
 * whose rows are made after its start (by another worker, after a SET TIME ZONE between fetches) reads the values of
 * its start.
 */
typedef struct stmt_const_snapshot
{
  DB_DATETIME sys_datetime;
  DB_TIMESTAMP sys_epochtime;	/* the same instant in seconds */
  long lrand;
  double drand;
  uint32_t taken;		/* XASL_PLAN_CONST_*: the ones below that were taken */
  TZ_REGION session_tz_region;	/* XASL_PLAN_CONST_SESSION_TZ */
  int sys_tz_offset_mins;	/* XASL_PLAN_CONST_SYS_TZ_OFFSET */
} STMT_CONST_SNAPSHOT;

typedef struct exec_run
{
  const XASL_PLAN_BLOB *plan;
  HL_HEAPID heap_id;		/* what the running execution allocates from: the context of its query */
  const struct rtmem_query_account *account;	/* that of heap_id, for qexec_check_stop () */
  STMT_CONST_SNAPSHOT stmt_const;	/* the execution's constants */
  const DB_VALUE *dbvals;	/* its bind values, the caller's; NULL when it has none, and from the release on */
  uint32_t dbval_cnt;
} EXEC_RUN;

extern int qexec_check_stop (THREAD_ENTRY * thread_p, const EXEC_RUN * run);

#endif /* _EXEC_RUN_H_ */
