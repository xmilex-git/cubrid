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
 * xasl_blob_builder.c - writes a read-only plan (XASL_PLAN_BLOB) from its nodes (CBRD-28929)
 */

#include "xasl_blob_builder.h"

#include <assert.h>
#include <float.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

#include "error_manager.h"
#include "intl_support.h"
#include "language_support.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "object_representation.h"
#include "rowset_expr_plan.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define XASL_BLOB_MIN_CAP       1024U
#define XASL_BLOB_MIN_DOMAINS   16U
#define XASL_BLOB_MIN_EXPRS     8U
#define XASL_BLOB_CUT_MARK      "..."

/* the state segment starts at a cache line, as a rowset segment does */
#define XASL_BLOB_STATE_SEG_ALIGN  ROWSET_ARRAY_ALIGN

static void xasl_blob_builder_fail (XASL_BLOB_BUILDER * builder, size_t size);
static uint32_t xasl_blob_builder_reserve (XASL_BLOB_BUILDER * builder, size_t len);
static ROW_SOURCE *xasl_blob_builder_at (XASL_BLOB_BUILDER * builder, uint32_t node_off);
static void xasl_blob_builder_link (XASL_BLOB_BUILDER * builder, uint32_t parent_off, uint32_t node_off);

static void
xasl_blob_builder_fail (XASL_BLOB_BUILDER * builder, size_t size)
{
  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, size);
  builder->error = ER_OUT_OF_VIRTUAL_MEMORY;
}

static ROW_SOURCE *
xasl_blob_builder_at (XASL_BLOB_BUILDER * builder, uint32_t node_off)
{
  return (ROW_SOURCE *) (builder->buf + node_off);
}

/*
 * xasl_blob_builder_reserve () - len zeroed bytes at the end of the plan
 *   return: their offset, a multiple of XASL_PLAN_ALIGN, or XASL_PLAN_NULL_OFF on a failure
 *
 * Moves the buffer: no pointer into it is kept across a call.
 */
static uint32_t
xasl_blob_builder_reserve (XASL_BLOB_BUILDER * builder, size_t len)
{
  const uint32_t off = builder->size;
  size_t size, cap;
  char *buf;

  if (builder->error != NO_ERROR)
    {
      return XASL_PLAN_NULL_OFF;
    }
  if (len > (size_t) INT_MAX - off - XASL_PLAN_ALIGN)
    {
      /* a plan is at most INT_MAX bytes, as an XASL stream */
      xasl_blob_builder_fail (builder, len);
      return XASL_PLAN_NULL_OFF;
    }
  size = DB_ALIGN (off + len, (size_t) XASL_PLAN_ALIGN);
  if (size > builder->cap)
    {
      /* twice what is needed: a large stream is copied into the plan once, and what follows it does not move it */
      cap = MAX (size * 2, (size_t) XASL_BLOB_MIN_CAP);
      buf = (char *) db_private_realloc (NULL, builder->buf, cap);
      if (buf == NULL)
	{
	  xasl_blob_builder_fail (builder, cap);
	  return XASL_PLAN_NULL_OFF;
	}
      builder->buf = buf;
      builder->cap = (uint32_t) cap;
    }
  memset (builder->buf + off, 0, size - off);
  builder->size = (uint32_t) size;
  return off;
}

/*
 * xasl_blob_builder_init () - start a plan
 */
void
xasl_blob_builder_init (XASL_BLOB_BUILDER * builder)
{
  memset (builder, 0, sizeof (XASL_BLOB_BUILDER));
  builder->root_off = XASL_PLAN_NULL_OFF;
  builder->last_node_off = XASL_PLAN_NULL_OFF;
  (void) xasl_blob_builder_reserve (builder, sizeof (XASL_PLAN_BLOB));
}

/*
 * xasl_blob_builder_put () - write bytes a spec refers to
 *   return: their offset, a multiple of XASL_PLAN_ALIGN; XASL_PLAN_NULL_OFF for no bytes or on a failure
 */
uint32_t
xasl_blob_builder_put (XASL_BLOB_BUILDER * builder, const void *bytes, size_t len)
{
  uint32_t off;

  if (len == 0)
    {
      return XASL_PLAN_NULL_OFF;
    }
  off = xasl_blob_builder_reserve (builder, len);
  if (off != XASL_PLAN_NULL_OFF)
    {
      memcpy (builder->buf + off, bytes, len);
    }
  return off;
}

/* make the node at node_off the last child of the node at parent_off: its first child when the parent is the node
 * added last, else the next sibling of the child of parent_off that is above the node added last */
static void
xasl_blob_builder_link (XASL_BLOB_BUILDER * builder, uint32_t parent_off, uint32_t node_off)
{
  uint32_t prev_off = builder->last_node_off;

  if (prev_off == parent_off)
    {
      xasl_blob_builder_at (builder, parent_off)->first_child_off = node_off;
      return;
    }
  while (xasl_blob_builder_at (builder, prev_off)->parent_off != parent_off)
    {
      prev_off = xasl_blob_builder_at (builder, prev_off)->parent_off;
      assert (prev_off != XASL_PLAN_NULL_OFF);	/* else the nodes do not come in pre-order */
    }
  xasl_blob_builder_at (builder, prev_off)->next_sibling_off = node_off;
}

/*
 * xasl_blob_builder_node () - add the next node in pre-order
 *   return: its offset, or XASL_PLAN_NULL_OFF on a failure
 *   builder(in/out):
 *   parent_off(in): the parent's offset, XASL_PLAN_NULL_OFF for the root
 *   type(in): ROW_SOURCE_TYPE
 *   spec(in): the type's spec, as large as xasl_plan_rs_size () says; NULL for a type without one
 *   out(in): the shape of the node's output rowset, whose place in its segment is settled here; NULL for a node that
 *	      returns no rows
 */
uint32_t
xasl_blob_builder_node (XASL_BLOB_BUILDER * builder, uint32_t parent_off, uint32_t type, const void *spec,
			const ROWSET_DESC * out)
{
  uint32_t node_off, spec_off, out_off = XASL_PLAN_NULL_OFF, state_size, spec_size;
  uint64_t rowset_end;
  ROW_SOURCE *node;
  ROWSET_DESC *desc;

  if (builder->error != NO_ERROR)
    {
      return XASL_PLAN_NULL_OFF;
    }
  assert ((parent_off == XASL_PLAN_NULL_OFF) == (builder->node_cnt == 0));
  if (!xasl_plan_rs_size (type, &state_size, &spec_size))
    {
      assert (false);
      builder->error = ER_GENERIC_ERROR;
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
      return XASL_PLAN_NULL_OFF;
    }

  node_off = xasl_blob_builder_reserve (builder, sizeof (ROW_SOURCE));
  spec_off = xasl_blob_builder_put (builder, spec, spec_size);
  if (out != NULL)
    {
      out_off = xasl_blob_builder_put (builder, out, sizeof (ROWSET_DESC) + out->col_cnt * sizeof (ROWSET_COL_DESC));
    }
  if (builder->error != NO_ERROR)
    {
      return XASL_PLAN_NULL_OFF;
    }

  node = xasl_blob_builder_at (builder, node_off);
  node->type = type;
  node->node_id = builder->node_cnt++;
  node->parent_off = parent_off;
  node->first_child_off = XASL_PLAN_NULL_OFF;
  node->next_sibling_off = XASL_PLAN_NULL_OFF;
  node->spec_off = spec_off;
  node->state_slot.seg_byte_idx = 0;	/* segment 0 holds the states, segment 1 the rowsets */
  node->state_slot.byte_offset = builder->state_bytes;
  node->out_desc_off = out_off;
  node->est_rows = 0;
  node->access_off = XASL_PLAN_NULL_OFF;
  node->filter_off = XASL_PLAN_NULL_OFF;
  builder->state_bytes += DB_ALIGN (state_size, XASL_PLAN_ALIGN);
  if (out != NULL)
    {
      desc = (ROWSET_DESC *) (builder->buf + out_off);
      desc->seg_byte_idx = sizeof (void *);
      desc->byte_offset = builder->rowset_bytes;
      rowset_end = builder->rowset_bytes + rowset_layout (desc, NULL);
      if (rowset_end > UINT32_MAX)
	{
	  xasl_blob_builder_fail (builder, rowset_end);
	  return XASL_PLAN_NULL_OFF;
	}
      builder->rowset_bytes = (uint32_t) rowset_end;
    }

  if (parent_off == XASL_PLAN_NULL_OFF)
    {
      builder->root_off = node_off;
    }
  else
    {
      xasl_blob_builder_link (builder, parent_off, node_off);
    }
  builder->last_node_off = node_off;
  return node_off;
}

/* the text of a condition, cut to what a text and the plan have room for; the cut is at a character and shows as "..." */
static uint32_t
xasl_blob_builder_text (XASL_BLOB_BUILDER * builder, const char *text)
{
  const uint32_t left = XASL_BLOB_MAX_TEXTS_BYTES - builder->text_bytes;
  const size_t max_len = MIN (XASL_BLOB_MAX_TEXT_LEN, left);
  size_t len = text != NULL ? strlen (text) : 0, cut = 0;
  int char_size;
  uint32_t off;

  if (len == 0 || max_len < sizeof (XASL_BLOB_CUT_MARK))
    {
      return XASL_PLAN_NULL_OFF;	/* no text, or no room in the plan for a sign of one */
    }
  if (len > max_len)
    {
      while (true)
	{
	  (void) intl_next_char ((const unsigned char *) text + cut, LANG_SYS_CODESET, &char_size);
	  if (cut + char_size > max_len - strlen (XASL_BLOB_CUT_MARK))
	    {
	      break;
	    }
	  cut += char_size;
	}
      len = cut + strlen (XASL_BLOB_CUT_MARK);
    }
  off = xasl_blob_builder_reserve (builder, len + 1);	/* zeroed: the text is ended */
  if (off != XASL_PLAN_NULL_OFF)
    {
      memcpy (builder->buf + off, text, cut > 0 ? cut : len);
      if (cut > 0)
	{
	  memcpy (builder->buf + off + cut, XASL_BLOB_CUT_MARK, strlen (XASL_BLOB_CUT_MARK));
	}
      builder->text_bytes += (uint32_t) len;
    }
  return off;
}

/*
 * xasl_blob_builder_explain () - what a trace shows of a node beside what it counts
 *   builder(in/out):
 *   node_off(in): a node added before
 *   est_rows(in): the rows the optimizer expects of one open; 0 or less when it says nothing
 *   access(in): the text of the condition the node finds its rows by, NULL for none
 *   filter(in): ... of the condition it checks them with
 *
 * The plan stays in the plan cache for every session, so a text has no value of a host variable: it is printed with
 * parser->print_db_value NULL, which gives "?:0". A text is cut at XASL_BLOB_MAX_TEXT_LEN bytes, and those of a plan take
 * XASL_BLOB_MAX_TEXTS_BYTES together: the nodes that come after that have none.
 */
void
xasl_blob_builder_explain (XASL_BLOB_BUILDER * builder, uint32_t node_off, double est_rows, const char *access,
			   const char *filter)
{
  const uint32_t access_off = xasl_blob_builder_text (builder, access);
  const uint32_t filter_off = xasl_blob_builder_text (builder, filter);
  ROW_SOURCE *node;

  if (builder->error != NO_ERROR)
    {
      return;
    }
  node = xasl_blob_builder_at (builder, node_off);
  node->est_rows = est_rows > 0 ? (float) MIN (MAX (est_rows, 1.0), (double) FLT_MAX) : 0;
  node->access_off = access_off;
  node->filter_off = filter_off;
}

/*
 * xasl_blob_builder_domain () - the index of a domain in the plan's domain table, which gets it the first time
 *   return: the index; 0 on a failure
 *   builder(in/out):
 *   domain(in): a domain that lives until xasl_blob_builder_finish (); a cached domain (tp_domain_cache ()) is
 *		 written once however often it is named
 */
uint32_t
xasl_blob_builder_domain (XASL_BLOB_BUILDER * builder, struct tp_domain * domain)
{
  /* the server knows an object by its OID, as a stream says it (OR_PACK_DOMAIN_OBJECT_TO_OID) */
  TP_DOMAIN *packed = TP_DOMAIN_TYPE (domain) == DB_TYPE_OBJECT ? &tp_Oid_domain : domain;
  XASL_BLOB_DOMAIN *entry;
  const char *end;
  uint32_t i, cap;

  for (i = 0; i < builder->domain_cnt; i++)
    {
      if (builder->domains[i].domain == domain)
	{
	  return i;
	}
    }
  if (builder->error != NO_ERROR)
    {
      return 0;
    }
  if (builder->domain_cnt == builder->domain_cap)
    {
      cap = MAX (builder->domain_cap * 2, XASL_BLOB_MIN_DOMAINS);
      entry = (XASL_BLOB_DOMAIN *) db_private_realloc (NULL, builder->domains, cap * sizeof (XASL_BLOB_DOMAIN));
      if (entry == NULL)
	{
	  xasl_blob_builder_fail (builder, cap * sizeof (XASL_BLOB_DOMAIN));
	  return 0;
	}
      builder->domains = entry;
      builder->domain_cap = cap;
    }

  entry = &builder->domains[builder->domain_cnt];
  entry->domain = domain;
  entry->place.off = xasl_blob_builder_reserve (builder, or_packed_domain_size (packed, 0));
  if (builder->error != NO_ERROR)
    {
      return 0;
    }
  end = or_pack_domain (builder->buf + entry->place.off, packed, 0, 0);
  if (end == NULL)
    {
      ASSERT_ERROR_AND_SET (builder->error);
      return 0;
    }
  /* what was written: or_packed_domain_size () counts a word more for a NUMERIC without a scale (DB_DEFAULT_SCALE), and
   * the server takes only a domain that fills its size (xasl_plan_link ()) */
  entry->place.size = (uint32_t) (end - (builder->buf + entry->place.off));
  return builder->domain_cnt++;
}

/*
 * xasl_blob_builder_expr () - add a program of expressions to the node that is added next
 *   return: its index in the plan's table of programs, by which the node's spec names it; 0 on a failure
 *   prog(in): its tables are in the plan already (xasl_blob_builder_put ()); node_id is settled here
 */
uint32_t
xasl_blob_builder_expr (XASL_BLOB_BUILDER * builder, const ROWSET_EXPR_PROG * prog)
{
  ROWSET_EXPR_PROG *exprs;

  if (builder->error != NO_ERROR)
    {
      return 0;
    }
  if (builder->expr_cnt == builder->expr_cap)
    {
      const uint32_t cap = MAX (builder->expr_cap * 2, XASL_BLOB_MIN_EXPRS);

      exprs = (ROWSET_EXPR_PROG *) db_private_realloc (NULL, builder->exprs, cap * sizeof (ROWSET_EXPR_PROG));
      if (exprs == NULL)
	{
	  xasl_blob_builder_fail (builder, cap * sizeof (ROWSET_EXPR_PROG));
	  return 0;
	}
      builder->exprs = exprs;
      builder->expr_cap = cap;
    }
  builder->exprs[builder->expr_cnt] = *prog;
  builder->exprs[builder->expr_cnt].node_id = builder->node_cnt;
  return builder->expr_cnt++;
}

/*
 * xasl_blob_builder_finish () - write the segments, the domain table, the meta and the header
 *   return: NO_ERROR, or the first failure since xasl_blob_builder_init ()
 *   builder(in/out): cleared
 *   meta(in): NULL for a plan without one
 *   plan(out): the plan, to be freed by db_private_free () on the calling thread; NULL on a failure
 */
int
xasl_blob_builder_finish (XASL_BLOB_BUILDER * builder, const XASL_PLAN_META_SRC * meta, XASL_PLAN_BLOB ** plan)
{
  const uint32_t seg_cnt = builder->rowset_bytes > 0 ? 2 : 1;
  uint32_t seg_off, domain_off = XASL_PLAN_NULL_OFF, meta_off = XASL_PLAN_NULL_OFF, expr_off, i;
  EXEC_SEG_DESC *segs;
  XASL_PLAN_BLOB *head;
  int error;

  *plan = NULL;
  seg_off = xasl_blob_builder_reserve (builder, seg_cnt * sizeof (EXEC_SEG_DESC));
  if (builder->domain_cnt > 0)
    {
      domain_off = xasl_blob_builder_reserve (builder, builder->domain_cnt * sizeof (XASL_PLAN_DOMAIN));
    }
  expr_off = xasl_blob_builder_put (builder, builder->exprs, builder->expr_cnt * sizeof (ROWSET_EXPR_PROG));
  if (meta != NULL)
    {
      meta_off = xasl_blob_builder_reserve (builder, xasl_plan_meta_size (meta));
    }
  error = builder->error;
  if (error == NO_ERROR)
    {
      segs = (EXEC_SEG_DESC *) (builder->buf + seg_off);
      segs[0].kind = EXEC_SEG_RS_STATE;
      segs[0].align = XASL_BLOB_STATE_SEG_ALIGN;
      segs[0].byte_size = builder->state_bytes;
      if (seg_cnt == 2)
	{
	  segs[1].kind = EXEC_SEG_ROWSET;
	  segs[1].align = ROWSET_ARRAY_ALIGN;
	  segs[1].byte_size = builder->rowset_bytes;
	}
      for (i = 0; i < builder->domain_cnt; i++)
	{
	  ((XASL_PLAN_DOMAIN *) (builder->buf + domain_off))[i] = builder->domains[i].place;
	}

      head = (XASL_PLAN_BLOB *) builder->buf;
      head->magic = XASL_PLAN_BLOB_MAGIC;
      head->version = XASL_PLAN_BLOB_VERSION;
      head->total_bytes = builder->size;
      head->root_off = builder->root_off;
      head->node_cnt = builder->node_cnt;
      head->seg_desc_off = seg_off;
      head->seg_cnt = seg_cnt;
      head->meta_off = XASL_PLAN_NULL_OFF;
      head->domain_off = domain_off;
      head->domain_cnt = builder->domain_cnt;
      head->expr_off = expr_off;
      head->expr_cnt = builder->expr_cnt;
      if (meta != NULL)
	{
	  xasl_plan_meta_write (head, meta_off, meta);
	}
      head->checksum = xasl_plan_checksum (head);
      *plan = head;
      builder->buf = NULL;	/* the caller's now */
    }
  xasl_blob_builder_clear (builder);
  return error;
}

/*
 * xasl_blob_builder_clear () - drop a plan that will not be finished; a finished builder has nothing to drop
 */
void
xasl_blob_builder_clear (XASL_BLOB_BUILDER * builder)
{
  if (builder->buf != NULL)
    {
      db_private_free_and_init (NULL, builder->buf);
    }
  if (builder->domains != NULL)
    {
      db_private_free_and_init (NULL, builder->domains);
    }
  if (builder->exprs != NULL)
    {
      db_private_free_and_init (NULL, builder->exprs);
    }
}
