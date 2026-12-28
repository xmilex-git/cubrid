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
 * xasl_plan_compile.c - makes what the client sends to the server for a statement (CBRD-28929)
 *
 * What has no row sources becomes one RS_LEGACY_XASL_BRIDGE node over its XASL stream, until CBRD-28951 removes the row
 * executor. xasl_plan_lower.h judges a statement; no operator runs one yet, so the bridge takes all of them, and says why.
 */

#include "xasl_plan_compile.h"

#include <string.h>

#include "domain_rules.h"
#include "error_manager.h"
#if defined (CS_MODE)
#include "network_cl.h"
#endif /* CS_MODE */
#include "system_parameter.h"
#include "xasl.h"
#include "xasl_blob_builder.h"
#include "xasl_plan_dump.h"
#include "xasl_plan_lower.h"
#include "xasl_stream.hpp"
#include "xasl_to_stream.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#if defined (CUBRID_UNIT_TEST_ENABLED)
void (*exec_test_Plan_compiled) (const XASL_PLAN_BLOB * plan);
#endif

static const REGU_VARIABLE *xasl_plan_result_column (const XASL_NODE * xasl, int pos);
static int xasl_plan_result_domains (XASL_BLOB_BUILDER * builder, const XASL_NODE * xasl, uint32_t ** domains,
				     int *col_cnt);
static int xasl_plan_wrap_stream (const XASL_NODE * xasl, const XASL_STREAM * stream, const char *refusal,
				  XASL_PLAN_BLOB ** plan);

/* the regu writing column pos of the statement's result, NULL when the result has no such column. The branches of a set
 * operation or a recursive CTE write one domain per column, settled before the tree was finished
 * (pt_check_list_branches ()), so the first branch speaks for all */
static const REGU_VARIABLE *
xasl_plan_result_column (const XASL_NODE * xasl, int pos)
{
  XASL_NODE *branch[2];
  const REGU_VARIABLE *column;

  do
    {
      column = domain_list_column_source (xasl, &pos, branch);
      xasl = branch[0];
    }
  while (column == NULL && xasl != NULL);
  return column;
}

/*
 * xasl_plan_result_domains () - put the domains of the statement's result columns into the plan's domain table
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 *   builder(in/out):
 *   xasl(in): the statement's root; one that returns no rows (an INSERT) has no column
 *   domains(out): each column's index in the table, to be freed; NULL for no column
 *   col_cnt(out):
 */
static int
xasl_plan_result_domains (XASL_BLOB_BUILDER * builder, const XASL_NODE * xasl, uint32_t ** domains, int *col_cnt)
{
  int cnt = 0, i;

  *domains = NULL;
  *col_cnt = 0;
  while (xasl_plan_result_column (xasl, cnt) != NULL)
    {
      cnt++;
    }
  if (cnt == 0)
    {
      return NO_ERROR;
    }
  *domains = (uint32_t *) db_private_alloc (NULL, cnt * sizeof (uint32_t));
  if (*domains == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, cnt * sizeof (uint32_t));
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  for (i = 0; i < cnt; i++)
    {
      (*domains)[i] = xasl_blob_builder_domain (builder, xasl_plan_result_column (xasl, i)->domain);
    }
  *col_cnt = cnt;
  return NO_ERROR;
}

/*
 * xasl_plan_wrap_stream () - the plan of a statement run by the legacy executor: a bridge node over its XASL stream
 *   return: NO_ERROR or the error
 *   xasl(in): the statement's root
 *   stream(in): what xts_map_xasl_to_stream () made of it
 *   refusal(in): why it has no row sources, for the dump
 *   plan(out): to be freed by db_private_free ()
 */
static int
xasl_plan_wrap_stream (const XASL_NODE * xasl, const XASL_STREAM * stream, const char *refusal, XASL_PLAN_BLOB ** plan)
{
  XASL_BLOB_BUILDER builder;
  RS_LEGACY_BRIDGE_SPEC spec;
  XASL_PLAN_META_SRC meta;
  uint32_t *out_domains;
  uint32_t bridge_off;
  int error;

  *plan = NULL;
  xasl_blob_builder_init (&builder);
  spec.stream_off = xasl_blob_builder_put (&builder, stream->buffer, stream->buffer_size);
  spec.stream_size = stream->buffer_size;
  bridge_off = xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_LEGACY_XASL_BRIDGE, &spec, NULL);
  xasl_blob_builder_explain (&builder, bridge_off, 0, refusal, NULL);

  memset (&meta, 0, sizeof (meta));
  error = xasl_plan_result_domains (&builder, xasl, &out_domains, &meta.out_col_cnt);
  if (error != NO_ERROR)
    {
      xasl_blob_builder_clear (&builder);
      return error;
    }
  meta.out_domains = out_domains;
  meta.xasl_flag = xasl->header.xasl_flag;
  meta.header_id = xasl->header.id;
  /* the stream's, not the tree's: writing the stream found out whether the statement calls a stored procedure */
  meta.stmt_flags = xasl_stream_get_stmt_flags (stream->buffer);
  meta.dbval_cnt = xasl->dbval_cnt;
  meta.creator_oid = xasl->creator_oid;
  meta.const_flags = 0;		/* the legacy evaluator reads the time zones itself */
  meta.class_cnt = xasl->n_oid_list;
  meta.class_oids = xasl->class_oid_list;
  meta.class_locks = xasl->class_locks;
  meta.tcards = xasl->tcard_list;
  meta.write_class_cnt = xasl->n_write_oid_list;
  meta.write_class_oids = xasl->write_class_oid_list;
  meta.read_class_cnt = xasl->n_read_oid_list;
  meta.read_class_oids = xasl->read_class_oid_list;

  error = xasl_blob_builder_finish (&builder, &meta, plan);
  if (out_domains != NULL)
    {
      db_private_free_and_init (NULL, out_domains);
    }
  return error;
}

/*
 * xasl_plan_compile () - make what the client sends to the server for a statement
 *   return: NO_ERROR or the error
 *   xasl(in): the statement's XASL tree
 *   stream(out): the bytes to send, to be freed by db_private_free (), a plan or not, even after an error
 *
 * With row_source_executor the statement's plan is sent, to a server that takes one; the server checks it
 * (xasl_plan_accept ()). Otherwise its XASL stream is.
 */
int
xasl_plan_compile (const XASL_NODE * xasl, XASL_STREAM * stream)
{
  XASL_PLAN_BLOB *plan;
  int error;

  error = xts_map_xasl_to_stream (xasl, stream);
  if (error != NO_ERROR || stream->buffer == NULL || !prm_get_bool_value (PRM_ID_ROW_SOURCE_EXECUTOR))
    {
      return error;
    }
#if defined (CS_MODE)
  if (!net_client_server_takes_plan ())
    {
      return NO_ERROR;
    }
#endif /* CS_MODE */

  error = xasl_plan_wrap_stream (xasl, stream, xasl_plan_refusal (xasl), &plan);
  if (error != NO_ERROR)
    {
      return error;
    }
#if defined (CUBRID_UNIT_TEST_ENABLED)
  if (exec_test_Plan_compiled != NULL)
    {
      exec_test_Plan_compiled (plan);
    }
#endif
  if (prm_get_bool_value (PRM_ID_XASL_DEBUG_DUMP))
    {
      xasl_plan_dump (stdout, plan, plan->total_bytes);
    }
  db_private_free_and_init (NULL, stream->buffer);
  stream->buffer = (char *) plan;
  stream->buffer_size = (int) plan->total_bytes;
  return NO_ERROR;
}
