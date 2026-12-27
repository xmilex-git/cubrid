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
 * xasl_blob_builder.h - writes a read-only plan (XASL_PLAN_BLOB) from its nodes (CBRD-28929)
 *
 *   xasl_blob_builder_init (&builder);
 *   root = xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, type, &spec, NULL);
 *   child = xasl_blob_builder_node (&builder, root, ...);
 *   error = xasl_blob_builder_finish (&builder, &meta, &plan);
 *
 * Nodes come in pre-order: a node before its children, a child with everything below it before its next sibling. So
 * each call settles the node's node_id, its links and its places in the state and rowset segments, and nothing is
 * laid out twice. A reference inside the plan is the offset a call returned; what a spec points at (an array, a
 * constant) is written before the node, with xasl_blob_builder_put ().
 *
 * The plan and the builder's tables are in the private memory of the caller (db_private_alloc ()): of the client's
 * workspace heap where a client compiles.
 *
 * The first failure is kept: the calls after it do nothing, and xasl_blob_builder_finish () returns it.
 */

#ifndef _XASL_BLOB_BUILDER_H_
#define _XASL_BLOB_BUILDER_H_

#include <stddef.h>
#include <stdint.h>

#include "rowset.h"
#include "xasl_plan_blob.h"

struct rowset_expr_prog;
struct tp_domain;

#define XASL_BLOB_MAX_TEXT_LEN     4000U	/* bytes of the text of one condition */
#define XASL_BLOB_MAX_TEXTS_BYTES  65536U	/* ... of all of a plan */

/* a domain the plan names, and where its bytes are */
typedef struct xasl_blob_domain
{
  const struct tp_domain *domain;
  XASL_PLAN_DOMAIN place;
} XASL_BLOB_DOMAIN;

typedef struct xasl_blob_builder
{
  char *buf;			/* the plan so far, from its header */
  uint32_t size;
  uint32_t cap;
  int error;			/* the first failure */
  uint32_t node_cnt;
  uint32_t root_off;
  uint32_t last_node_off;	/* the node added last */
  uint32_t state_bytes;		/* the size of the state segment */
  uint32_t rowset_bytes;	/* the size of the rowset segment, 0 for none */
  uint32_t text_bytes;		/* the texts of conditions so far */
  XASL_BLOB_DOMAIN *domains;
  uint32_t domain_cnt;
  uint32_t domain_cap;
  struct rowset_expr_prog *exprs;	/* the programs of expressions, whose tables are in the plan */
  uint32_t expr_cnt;
  uint32_t expr_cap;
} XASL_BLOB_BUILDER;

extern void xasl_blob_builder_init (XASL_BLOB_BUILDER * builder);
extern uint32_t xasl_blob_builder_put (XASL_BLOB_BUILDER * builder, const void *bytes, size_t len);
extern uint32_t xasl_blob_builder_node (XASL_BLOB_BUILDER * builder, uint32_t parent_off, uint32_t type,
					const void *spec, const ROWSET_DESC * out);
extern void xasl_blob_builder_explain (XASL_BLOB_BUILDER * builder, uint32_t node_off, double est_rows,
				       const char *access, const char *filter);
extern uint32_t xasl_blob_builder_domain (XASL_BLOB_BUILDER * builder, struct tp_domain *domain);
extern uint32_t xasl_blob_builder_expr (XASL_BLOB_BUILDER * builder, const struct rowset_expr_prog *prog);
extern int xasl_blob_builder_finish (XASL_BLOB_BUILDER * builder, const XASL_PLAN_META_SRC * meta,
				     XASL_PLAN_BLOB ** plan);
extern void xasl_blob_builder_clear (XASL_BLOB_BUILDER * builder);

#endif /* _XASL_BLOB_BUILDER_H_ */
