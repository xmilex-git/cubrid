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
 * xasl_plan_link.c - what a read-only plan names that only this server process has (CBRD-28929)
 */

#include "xasl_plan_link.h"

#include "domain_rules.h"
#include "error_manager.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "object_representation.h"
#include "rowset_expr.h"
#include "runtime_memory.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

static int xasl_plan_link_domain (const XASL_PLAN_BLOB * plan, uint32_t index, TP_DOMAIN ** domain);

/*
 * xasl_plan_link_domain () - look up one domain of the plan's domain table
 *   return: NO_ERROR, ER_QPROC_CORRUPT_PLAN_BLOB for bytes that are not one domain, ER_QPROC_DOMAIN_UNRESOLVED for a
 *	     domain that leaves the type or the collation of its values to the execution, as the load of an XASL stream
 *	     refuses it (stx_map_stream_to_xasl ()), or ER_OUT_OF_VIRTUAL_MEMORY
 *   plan(in): a plan xasl_plan_validate () accepted: the bytes lie in it, but it did not read them
 *   index(in): the domain's index in the table
 *   domain(out): the cached domain
 */
static int
xasl_plan_link_domain (const XASL_PLAN_BLOB * plan, uint32_t index, TP_DOMAIN ** domain)
{
  const XASL_PLAN_DOMAIN *place = (const XASL_PLAN_DOMAIN *) ((const char *) plan + plan->domain_off) + index;
  OR_BUF buf;

  or_init (&buf, CONST_CAST (char *, (const char *) plan + place->off), (int) place->size);
  *domain = or_get_domain (&buf, NULL, NULL);
  if (*domain == NULL && er_errid () == ER_OUT_OF_VIRTUAL_MEMORY)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  if (*domain == NULL || buf.ptr != buf.endptr)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_CORRUPT_PLAN_BLOB, 1, "a domain's bytes are not one domain");
      return ER_QPROC_CORRUPT_PLAN_BLOB;
    }
  if (!domain_is_decided (*domain))
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_DOMAIN_UNRESOLVED, 4, "load", "", (int) index,
	      pr_type_name (TP_DOMAIN_TYPE (*domain)));
      return ER_QPROC_DOMAIN_UNRESOLVED;
    }
  return NO_ERROR;
}

/*
 * xasl_plan_link () - make the table of what the plan names in this process
 *   return: NO_ERROR, or the error of the first thing that cannot be linked
 *   plan(in): a plan xasl_plan_validate () accepted; it is only read
 *   linked(out): the table, to be freed by xasl_plan_unlink () on any thread; NULL on a failure
 */
int
xasl_plan_link (const XASL_PLAN_BLOB * plan, XASL_PLAN_LINKED ** linked)
{
  const size_t table_bytes = sizeof (XASL_PLAN_LINKED) + plan->domain_cnt * sizeof (TP_DOMAIN *);
  rtmem_arena_t *arena;
  XASL_PLAN_LINKED *table;
  uint32_t i;
  int error;

  *linked = NULL;
  arena = rtmem_arena_create (RTMEM_ARENA_HEAD_BYTES + table_bytes + rowset_expr_link_size (plan));
  if (arena == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;	/* set by the pool */
    }
  table = (XASL_PLAN_LINKED *) rtmem_arena_alloc (arena, table_bytes, 16);
  if (table == NULL)
    {
      rtmem_arena_destroy (arena);
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  table->arena = arena;
  table->domains = (TP_DOMAIN **) (table + 1);
  for (i = 0; i < plan->domain_cnt; i++)
    {
      error = xasl_plan_link_domain (plan, i, &table->domains[i]);
      if (error != NO_ERROR)
	{
	  xasl_plan_unlink (table);
	  return error;
	}
    }
  error = rowset_expr_link (plan, table->domains, arena, &table->exprs);
  if (error != NO_ERROR)
    {
      xasl_plan_unlink (table);
      return error;
    }
  rtmem_arena_close (arena);
  table->mem_bytes = rtmem_arena_get_held_bytes (arena);
  *linked = table;
  return NO_ERROR;
}

/*
 * xasl_plan_unlink () - give a table back; the plan it belongs to is not used any more
 *   linked(in): NULL for none
 */
void
xasl_plan_unlink (XASL_PLAN_LINKED * linked)
{
  if (linked != NULL)
    {
      rtmem_arena_destroy (linked->arena);
    }
}

/*
 * xasl_plan_accept () - check and link a plan a client sent, before anything else reads it
 *   return: NO_ERROR, or the error of the first thing that is wrong with it
 *   plan(in): the bytes received
 *   byte_len(in): how many there are
 *   linked(out): as xasl_plan_link () gives it
 */
int
xasl_plan_accept (const XASL_PLAN_BLOB * plan, size_t byte_len, XASL_PLAN_LINKED ** linked)
{
  int error;

  *linked = NULL;
  error = xasl_plan_validate (plan, byte_len);
  if (error != NO_ERROR)
    {
      return error;
    }
  if (xasl_plan_meta (plan) == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_CORRUPT_PLAN_BLOB, 1, "a statement's plan has no meta");
      return ER_QPROC_CORRUPT_PLAN_BLOB;
    }
  return xasl_plan_link (plan, linked);
}
