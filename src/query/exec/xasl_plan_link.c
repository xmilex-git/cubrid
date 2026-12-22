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

#include <stdlib.h>

#include "domain_rules.h"
#include "error_manager.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "object_representation.h"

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
 *   linked(out): the table, to be freed by free () on any thread; NULL on a failure
 */
int
xasl_plan_link (const XASL_PLAN_BLOB * plan, XASL_PLAN_LINKED ** linked)
{
  const size_t mem_bytes = sizeof (XASL_PLAN_LINKED) + plan->domain_cnt * sizeof (TP_DOMAIN *);
  XASL_PLAN_LINKED *table;
  uint32_t i;
  int error;

  *linked = NULL;
  table = (XASL_PLAN_LINKED *) malloc (mem_bytes);
  if (table == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, mem_bytes);
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  table->mem_bytes = mem_bytes;
  table->domains = (TP_DOMAIN **) (table + 1);
  for (i = 0; i < plan->domain_cnt; i++)
    {
      error = xasl_plan_link_domain (plan, i, &table->domains[i]);
      if (error != NO_ERROR)
	{
	  free_and_init (table);
	  return error;
	}
    }
  *linked = table;
  return NO_ERROR;
}
