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
 * xasl_plan_dump.c - a read-only plan as text, for a developer (CBRD-28964)
 */

#include "xasl_plan_dump.h"

#include <limits.h>
#include <string.h>

#include "object_primitive.h"
#include "object_representation.h"
#include "rowset.h"
#include "arith_op.hpp"
#include "query_dump.h"
#include "rowset_expr_plan.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define DUMP_OUT_OF_PLAN "<out of the plan: %u>"

/* what is dumped: every read goes through dump_at () */
typedef struct plan_dump
{
  FILE *fp;
  const XASL_PLAN_BLOB *plan;
  size_t len;
} PLAN_DUMP;

/* cnt elements at off, or NULL when they do not lie in the plan behind its header */
static const void *
dump_at (const PLAN_DUMP * d, uint32_t off, uint64_t cnt, size_t elem_size)
{
  if (off % XASL_PLAN_ALIGN != 0 || off < sizeof (XASL_PLAN_BLOB) || off > d->len || cnt > (d->len - off) / elem_size)
    {
      return NULL;
    }
  return (const char *) d->plan + off;
}

/* the name of a type; a damaged plan has any number */
static const char *
dump_type (uint32_t type)
{
  return type == ROWSET_TYPE_NUMBERS ? "numbers" : type <=
    DB_TYPE_LAST ? pr_type_name ((DB_TYPE) type) : "<unknown type>";
}

static void
dump_segs (const PLAN_DUMP * d)
{
  static const char *const names[EXEC_SEG_KIND_MAX] = { "states", "rowsets" };
  const EXEC_SEG_DESC *segs = (const EXEC_SEG_DESC *) dump_at (d, d->plan->seg_desc_off, d->plan->seg_cnt,
							       sizeof (EXEC_SEG_DESC));
  uint32_t i;

  fprintf (d->fp, "segments: %u\n", d->plan->seg_cnt);
  if (segs == NULL)
    {
      fprintf (d->fp, "  " DUMP_OUT_OF_PLAN "\n", d->plan->seg_desc_off);
      return;
    }
  for (i = 0; i < d->plan->seg_cnt; i++)
    {
      fprintf (d->fp, "  %u: %s, %u bytes, align %u\n", i,
	       segs[i].kind < EXEC_SEG_KIND_MAX ? names[segs[i].kind] : "<unknown kind>", segs[i].byte_size,
	       segs[i].align);
    }
}

static void
dump_domains (const PLAN_DUMP * d)
{
  const XASL_PLAN_DOMAIN *domains;
  const char *bytes;
  uint32_t i;

  fprintf (d->fp, "domains: %u\n", d->plan->domain_cnt);
  if (d->plan->domain_cnt == 0)
    {
      return;
    }
  domains = (const XASL_PLAN_DOMAIN *) dump_at (d, d->plan->domain_off, d->plan->domain_cnt, sizeof (XASL_PLAN_DOMAIN));
  if (domains == NULL)
    {
      fprintf (d->fp, "  " DUMP_OUT_OF_PLAN "\n", d->plan->domain_off);
      return;
    }
  for (i = 0; i < d->plan->domain_cnt; i++)
    {
      bytes = (const char *) dump_at (d, domains[i].off, domains[i].size, 1);
      if (bytes == NULL || domains[i].size < OR_INT_SIZE)
	{
	  fprintf (d->fp, "  %u: " DUMP_OUT_OF_PLAN "\n", i, domains[i].off);
	  continue;
	}
      fprintf (d->fp, "  %u: %s, %u bytes at %u\n", i, dump_type (or_packed_domain_type (bytes)), domains[i].size,
	       domains[i].off);
    }
}

static void
dump_oids (const PLAN_DUMP * d, const char *title, uint32_t cnt, uint32_t off)
{
  const OID *oids;
  uint32_t i;

  if (cnt == 0)
    {
      return;
    }
  fprintf (d->fp, "  %s:", title);
  oids = (const OID *) dump_at (d, off, cnt, sizeof (OID));
  if (oids == NULL)
    {
      fprintf (d->fp, " " DUMP_OUT_OF_PLAN "\n", off);
      return;
    }
  for (i = 0; i < cnt; i++)
    {
      fprintf (d->fp, " %d|%d|%d", OID_AS_ARGS (&oids[i]));
    }
  fprintf (d->fp, "\n");
}

static void
dump_ints (const PLAN_DUMP * d, const char *title, uint32_t cnt, uint32_t off)
{
  const int32_t *ints;
  uint32_t i;

  if (cnt == 0)
    {
      return;
    }
  fprintf (d->fp, "  %s:", title);
  ints = (const int32_t *) dump_at (d, off, cnt, sizeof (int32_t));
  if (ints == NULL)
    {
      fprintf (d->fp, " " DUMP_OUT_OF_PLAN "\n", off);
      return;
    }
  for (i = 0; i < cnt; i++)
    {
      fprintf (d->fp, " %d", ints[i]);
    }
  fprintf (d->fp, "\n");
}

static void
dump_meta (const PLAN_DUMP * d)
{
  const XASL_PLAN_META *meta;

  if (d->plan->meta_off == XASL_PLAN_NULL_OFF)
    {
      fprintf (d->fp, "meta: none\n");
      return;
    }
  meta = (const XASL_PLAN_META *) dump_at (d, d->plan->meta_off, 1, sizeof (XASL_PLAN_META));
  if (meta == NULL)
    {
      fprintf (d->fp, "meta: " DUMP_OUT_OF_PLAN "\n", d->plan->meta_off);
      return;
    }
  fprintf (d->fp, "meta: id %d, xasl_flag 0x%x, stmt_flags 0x%x, const_flags 0x%x, %d bind values, creator %d|%d|%d\n",
	   meta->header_id, meta->xasl_flag, meta->stmt_flags, meta->const_flags, meta->dbval_cnt,
	   OID_AS_ARGS (&meta->creator_oid));
  dump_oids (d, "classes", meta->class_cnt, meta->class_oid_off);
  dump_ints (d, "their locks", meta->class_cnt, meta->class_lock_off);
  dump_ints (d, "their pages", meta->class_cnt, meta->tcard_off);
  dump_oids (d, "classes written", meta->write_class_cnt, meta->write_class_oid_off);
  dump_oids (d, "classes read", meta->read_class_cnt, meta->read_class_oid_off);
  dump_ints (d, "domains of the result", meta->out_col_cnt, meta->out_domain_off);
}

/* the description of a rowset, on one line */
static void
dump_rowset (const PLAN_DUMP * d, const char *title, uint32_t desc_off)
{
  const ROWSET_DESC *desc;
  const ROWSET_COL_DESC *cols;
  uint32_t i;

  if (desc_off == XASL_PLAN_NULL_OFF)
    {
      return;
    }
  desc = (const ROWSET_DESC *) dump_at (d, desc_off, 1, sizeof (ROWSET_DESC));
  if (desc == NULL || dump_at (d, desc_off, sizeof (ROWSET_DESC) + desc->col_cnt * sizeof (ROWSET_COL_DESC), 1) == NULL)
    {
      fprintf (d->fp, "%s: " DUMP_OUT_OF_PLAN "\n", title, desc_off);
      return;
    }
  fprintf (d->fp, "%s: %u rows at %u:%u", title, desc->cap, desc->seg_byte_idx / (uint32_t) sizeof (void *),
	   desc->byte_offset);
  if (desc->arena_bytes > 0)
    {
      fprintf (d->fp, ", arena %u", desc->arena_bytes);
    }
  cols = rowset_desc_cols (desc);
  for (i = 0; i < desc->col_cnt; i++)
    {
      fprintf (d->fp, "%s %s", i == 0 ? " (" : ",", dump_type (cols[i].type_id));
      if (cols[i].flags & RCOL_FLAG_CONST)
	{
	  fprintf (d->fp, " constant");
	}
      if (cols[i].flags & RCOL_FLAG_SHARED)
	{
	  fprintf (d->fp, " of child %u column %u", cols[i].child, cols[i].child_col);
	}
      if (i >= desc->du_start && i < desc->du_end)
	{
	  fprintf (d->fp, " deferred");
	}
    }
  fprintf (d->fp, " )\n");
}

/* the name of a step's operation, NULL for one that has none here: the number is printed */
static const char *
dump_op_name (uint32_t op)
{
  switch (op)
    {
    case REX_FILTER_PART:
      return "FILTER_PART";
    case REX_FILTER_LAST:
      return "FILTER_LAST";
    case REX_ROWS_NOT_FALSE:
      return "ROWS_NOT_FALSE";
    case REX_ROWS_NOT_TRUE:
      return "ROWS_NOT_TRUE";
    case REX_ROWS_TRUE:
      return "ROWS_TRUE";
    case REX_ROWS_ALL:
      return "ROWS_ALL";
    case REX_ROWS_AGAIN:
      return "ROWS_AGAIN";
    case REX_ROWS_NULL:
      return "ROWS_NULL";
    case REX_ROWS_ELEMENTS:
      return "ROWS_ELEMENTS";
    case REX_ROWS_NOT_NULL:
      return "ROWS_NOT_NULL";
    case REX_AND:
      return "AND";
    case REX_OR:
      return "OR";
    case REX_NOT:
      return "NOT";
    case REX_XOR:
      return "XOR";
    case REX_IS:
      return "IS";
    case REX_IS_NULL:
      return "IS_NULL";
    case REX_IS_NULL_OBJECT:
      return "IS_NULL_OBJECT";
    case REX_EXISTS:
      return "EXISTS";
    case REX_SUBSET:
      return "SUBSET";
    case REX_SOME:
      return "SOME";
    case REX_LIKE:
      return "LIKE";
    case REX_RLIKE:
      return "RLIKE";
    case REX_EQ:
      return "EQ";
    case REX_NE:
      return "NE";
    case REX_LT:
      return "LT";
    case REX_LE:
      return "LE";
    case REX_NULLSAFE_EQ:
      return "NULLSAFE_EQ";
    case REX_COMPARE:
      return "COMPARE";
    case REX_NAME_ERROR:
      return "NAME_ERROR";
    case REX_LOAD:
      return "LOAD";
    case REX_SET_NULL:
      return "SET_NULL";
    case REX_COPY:
      return "COPY";
    case REX_WIDEN:
      return "WIDEN";
    case REX_ADD:
      return "ADD";
    case REX_SUB:
      return "SUB";
    case REX_MUL:
      return "MUL";
    case REX_DIV:
      return "DIV";
    case REX_BOOLEAN:
      return "BOOLEAN";
    case REX_CAST:
      return "CAST";
    case REX_COLLECTION:
      return "COLLECTION";
    case REX_CALL:
      return "CALL";
    case REX_NEXT_VALUE:
      return "NEXT_VALUE";
    case REX_CURRENT_VALUE:
      return "CURRENT_VALUE";
    case REX_SET_VARIABLE:
      return "SET_VARIABLE";
    case REX_GET_VARIABLE:
      return "GET_VARIABLE";
    case REX_ROW_COUNT:
      return "ROW_COUNT";
    case REX_LAST_INSERT_ID:
      return "LAST_INSERT_ID";
    case REX_RAND_ONCE:
      return "RAND_ONCE";
    case REX_RAND:
      return "RAND";
    case REX_RAND_SEQUENCE:
      return "RAND_SEQUENCE";
    case REX_SYS_GUID:
      return "SYS_GUID";
    case REX_MAKE_FILE:
      return "MAKE_FILE";
    default:
      return NULL;
    }
}

static void
dump_values (const PLAN_DUMP * d, const ROWSET_EXPR_PROG * prog)
{
  static const char *const names[REX_VALUE_KIND_MAX] = { "column", "literal", "bind", "once", "outer", "pass", "temp" };
  const ROWSET_EXPR_VALUE *value = (const ROWSET_EXPR_VALUE *) dump_at (d, prog->value_off, prog->value_cnt,
									sizeof (ROWSET_EXPR_VALUE));
  uint32_t i;

  if (value == NULL)
    {
      fprintf (d->fp, "      values: " DUMP_OUT_OF_PLAN "\n", prog->value_off);
      return;
    }
  for (i = 0; i < prog->value_cnt; i++, value++)
    {
      fprintf (d->fp, "      value %u: %s %u, %s, domain %u", i,
	       value->kind < REX_VALUE_KIND_MAX ? names[value->kind] : "<unknown kind>", value->col,
	       dump_type (value->type_id), value->domain);
      if (value->kind == REX_OUTER)
	{
	  fprintf (d->fp, ", column %u of node %u", value->outer_col, XASL_PLAN_LINE_ID (value->ref));
	}
      else if (value->kind == REX_BIND)
	{
	  fprintf (d->fp, ", position %u", value->ref);
	}
      fprintf (d->fp, "%s\n", value->deferred ? ", deferred" : "");
    }
}

/* what a call calls, by its number when the plan has another one there */
static void
dump_call (const PLAN_DUMP * d, const ROWSET_EXPR_CALL * call)
{
  static const char *const casts[REX_CAST_MAX] = { "force", "plain", "auto", "null for an error" };

  if (call->kind == REX_CALL_OPERATOR && arith_op_rule ((OPERATOR_TYPE) call->code) != NULL)
    {
      fprintf (d->fp, " %s", qdump_arith_opcode_name ((OPERATOR_TYPE) call->code));
    }
  else if (call->kind == REX_CALL_FUNCTION && call->code > PT_MIN && call->code < PT_LAST_FUNC_CODE)
    {
      fprintf (d->fp, " %s", fcode_get_uppercase_name ((FUNC_CODE) call->code));
    }
  else if (call->kind == REX_CALL_CAST && call->code < REX_CAST_MAX)
    {
      fprintf (d->fp, " %s", casts[call->code]);
    }
  else
    {
      fprintf (d->fp, " %s 0x%x", call->kind == REX_CALL_CONVERT ? "convert" : "<unknown call>", call->code);
    }
}

static void
dump_steps (const PLAN_DUMP * d, const ROWSET_EXPR_PROG * prog)
{
  const ROWSET_EXPR_STEP *step = (const ROWSET_EXPR_STEP *) dump_at (d, prog->step_off, prog->step_cnt,
								     sizeof (ROWSET_EXPR_STEP));
  const ROWSET_EXPR_CALL *calls = (const ROWSET_EXPR_CALL *) dump_at (d, prog->call_off, prog->call_cnt,
								      sizeof (ROWSET_EXPR_CALL));
  const char *name;
  uint32_t i;

  if (step == NULL)
    {
      fprintf (d->fp, "      steps: " DUMP_OUT_OF_PLAN "\n", prog->step_off);
      return;
    }
  for (i = 0; i < prog->step_cnt; i++, step++)
    {
      name = dump_op_name (step->op);
      fprintf (d->fp, "      step %u%s: ", i, i < prog->start_cnt ? " (start)" : "");
      if (name != NULL)
	{
	  fprintf (d->fp, "%s", name);
	}
      else
	{
	  fprintf (d->fp, "operation %u", step->op);
	}
      if ((step->op == REX_CALL || step->op == REX_CAST) && calls != NULL && step->aux < prog->call_cnt)
	{
	  dump_call (d, &calls[step->aux]);
	}
      if (step->type_id != 0)
	{
	  fprintf (d->fp, " %s", dump_type (step->type_id));
	}
      fprintf (d->fp, " dst %u a %u b %u aux %u rows %u level %u", step->dst, step->a, step->b, step->aux, step->rows,
	       step->level);
      if (step->flags != 0)
	{
	  fprintf (d->fp, " flags 0x%x", step->flags);
	}
      if (step->jump != 0)
	{
	  fprintf (d->fp, " jump %u", step->jump);
	}
      fprintf (d->fp, "\n");
    }
}

/* the programs of a node */
static void
dump_progs (const PLAN_DUMP * d, uint32_t node_id)
{
  const ROWSET_EXPR_PROG *prog = (const ROWSET_EXPR_PROG *) dump_at (d, d->plan->expr_off, d->plan->expr_cnt,
								     sizeof (ROWSET_EXPR_PROG));
  uint32_t i;

  for (i = 0; prog != NULL && i < d->plan->expr_cnt; i++, prog++)
    {
      if (prog->node_id != node_id)
	{
	  continue;
	}
      fprintf (d->fp, "    program %u: %s%s%s%u values, %u steps, %u masks, %u pairs of bits, %u generators\n", i,
	       prog->flags & ROWSET_EXPR_ROW_ORDER ? "row order, " : "",
	       prog->flags & ROWSET_EXPR_NO_PAGE ? "no page, " : "",
	       prog->flags & ROWSET_EXPR_SESSION ? "session, " : "", prog->value_cnt, prog->step_cnt, prog->mask_cnt,
	       prog->bits_cnt, prog->rand_cnt);
      dump_rowset (d, "      literals", prog->literals_off);
      dump_rowset (d, "      fixed", prog->fixed_off);
      dump_rowset (d, "      pass", prog->pass_off);
      dump_rowset (d, "      temporaries", prog->temps_off);
      dump_values (d, prog);
      dump_steps (d, prog);
    }
}

/* the text of a condition */
static void
dump_text (const PLAN_DUMP * d, const char *title, uint32_t off)
{
  const char *text;
  const char *end;

  if (off == XASL_PLAN_NULL_OFF)
    {
      return;
    }
  text = (const char *) dump_at (d, off, 1, 1);
  end = text != NULL ? (const char *) memchr (text, '\0', d->len - off) : NULL;
  if (end == NULL)
    {
      fprintf (d->fp, "    %s: " DUMP_OUT_OF_PLAN "\n", title, off);
      return;
    }
  fprintf (d->fp, "    %s: %s\n", title, text);
}

static void
dump_node (const PLAN_DUMP * d, const ROW_SOURCE * node, uint32_t off, int depth)
{
  const char *options;
  const char *const operation = xasl_plan_rs_words (node->type, &options);

  fprintf (d->fp, "  %u: %*s%s%s%s, at %u, spec %d, state %u:%u\n", XASL_PLAN_LINE_ID (node->node_id), 2 * depth, "",
	   operation, options[0] != '\0' ? " " : "", options, off, (int) node->spec_off,
	   node->state_slot.seg_byte_idx / (uint32_t) sizeof (void *), node->state_slot.byte_offset);
  if (node->est_rows != 0)
    {
      fprintf (d->fp, "    estimate: %.0f rows\n", node->est_rows);
    }
  dump_text (d, "access", node->access_off);
  dump_text (d, "filter", node->filter_off);
  dump_rowset (d, "    rows", node->out_desc_off);
  dump_progs (d, node->node_id);
}

/* the tree in pre-order; its links may be anything, so it ends after as many steps as nodes fit into the plan */
static void
dump_tree (const PLAN_DUMP * d)
{
  const ROW_SOURCE *node;
  uint32_t off = d->plan->root_off, steps = (uint32_t) (d->len / sizeof (ROW_SOURCE)) * 2;
  int depth = 0;
  bool down = true;

  fprintf (d->fp, "nodes: %u\n", d->plan->node_cnt);
  for (; off != XASL_PLAN_NULL_OFF && steps > 0; steps--)
    {
      node = (const ROW_SOURCE *) dump_at (d, off, 1, sizeof (ROW_SOURCE));
      if (node == NULL)
	{
	  fprintf (d->fp, "  " DUMP_OUT_OF_PLAN "\n", off);
	  return;
	}
      if (down)
	{
	  dump_node (d, node, off, depth);
	  if (node->first_child_off != XASL_PLAN_NULL_OFF)
	    {
	      off = node->first_child_off;
	      depth++;
	      continue;
	    }
	}
      if (depth <= 0)
	{
	  return;
	}
      down = node->next_sibling_off != XASL_PLAN_NULL_OFF;
      off = down ? node->next_sibling_off : node->parent_off;
      depth -= down ? 0 : 1;
    }
  if (steps == 0)
    {
      fprintf (d->fp, "  <the links of the nodes make no tree>\n");
    }
}

/*
 * xasl_plan_dump () - print a plan
 *   fp(in):
 *   plan(in): the plan, valid or not, aligned to XASL_PLAN_ALIGN
 *   byte_len(in): the bytes that may be read
 */
void
xasl_plan_dump (FILE * fp, const XASL_PLAN_BLOB * plan, size_t byte_len)
{
  const PLAN_DUMP d = { fp, plan, byte_len };

  if (plan == NULL || (uintptr_t) plan % XASL_PLAN_ALIGN != 0 || byte_len < sizeof (XASL_PLAN_BLOB))
    {
      fprintf (fp, "no plan: the buffer is misaligned or shorter than the header\n");
      return;
    }
  fprintf (fp, "plan: magic 0x%x%s, version %u, %u bytes, checksum 0x%x", plan->magic,
	   plan->magic == XASL_PLAN_BLOB_MAGIC ? "" : " (not a plan)", plan->version, plan->total_bytes,
	   plan->checksum);
  if (plan->total_bytes != byte_len)
    {
      fprintf (fp, " (%llu bytes are given)", (unsigned long long) byte_len);
    }
  else if (byte_len <= INT_MAX && xasl_plan_checksum (plan) != plan->checksum)
    {
      fprintf (fp, " (it should be 0x%x)", xasl_plan_checksum (plan));
    }
  fprintf (fp, "\n");
  dump_segs (&d);
  dump_domains (&d);
  dump_meta (&d);
  dump_tree (&d);
  if (plan->expr_cnt > 0 && dump_at (&d, plan->expr_off, plan->expr_cnt, sizeof (ROWSET_EXPR_PROG)) == NULL)
    {
      fprintf (fp, "programs: %u, " DUMP_OUT_OF_PLAN "\n", plan->expr_cnt, plan->expr_off);
    }
}
