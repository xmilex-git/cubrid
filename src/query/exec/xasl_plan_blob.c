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
 * xasl_plan_blob.c - checks of a read-only plan (CBRD-28929)
 */

#include "xasl_plan_blob.h"

#include <assert.h>
#include <float.h>
#include <limits.h>
#include <string.h>

#include "crypt_opfunc.h"
#include "error_manager.h"
#include "lock_table.h"
#include "qexec_ctx.h"
#include "rowset.h"
#include "rowset_expr_plan.h"
#include "xasl.h"
#include "xasl_stream.hpp"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#if defined (CUBRID_UNIT_TEST_ENABLED)
static struct
{
  uint32_t state_size;		/* 0: not set */
  uint32_t spec_size;
} xasl_Test_rs_sizes[RS_TYPE_MAX];
static bool xasl_Test_rs_passes_rows[RS_TYPE_MAX];

void
exec_test_set_rs_size (ROW_SOURCE_TYPE type, uint32_t state_size, uint32_t spec_size)
{
  xasl_Test_rs_sizes[type].state_size = state_size;
  xasl_Test_rs_sizes[type].spec_size = spec_size;
}

void
exec_test_set_rs_passes_rows (ROW_SOURCE_TYPE type, bool passes_rows)
{
  xasl_Test_rs_passes_rows[type] = passes_rows;
}
#endif /* CUBRID_UNIT_TEST_ENABLED */

static bool xasl_plan_in_range (const XASL_PLAN_BLOB * plan, uint32_t off, uint64_t size);
static int xasl_plan_check_rowset (const XASL_PLAN_BLOB * plan, uint32_t desc_off, uint32_t * seg_byte_idx,
				   uint64_t * rowset_end);
static int xasl_plan_check_shared_cols (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node);
static int xasl_plan_check_domains (const XASL_PLAN_BLOB * plan);
static int xasl_plan_check_meta (const XASL_PLAN_BLOB * plan);
static bool xasl_plan_text_ok (const XASL_PLAN_BLOB * plan, uint32_t off);
static bool xasl_plan_bridge_spec_ok (const XASL_PLAN_BLOB * plan, const RS_LEGACY_BRIDGE_SPEC * spec);
static uint32_t xasl_plan_meta_put (XASL_PLAN_BLOB * plan, uint32_t * at, const void *src, int cnt, size_t elem_size);

/* what a plan knows of a row source type, by ROW_SOURCE_TYPE */
static const struct
{
  const char *words;
  const char *options;
  bool passes_rows;
  uint32_t state_size;
  uint32_t spec_size;
} xasl_Rs_types[] =
{
#define X(name, words, options, passes_rows, state_size, spec_size, vtable) \
  {words, options, passes_rows, state_size, spec_size},
  ROW_SOURCE_TYPES (X)
#undef X
};

static_assert (sizeof (xasl_Rs_types) / sizeof (xasl_Rs_types[0]) == RS_TYPE_MAX, "each type has a row");

/*
 * xasl_plan_rs_size () - the sizes of a row source type, which the client lays a plan out by and the server checks
 *   return: false for a type a plan cannot have
 *   type(in): ROW_SOURCE_TYPE
 *   state_size(out): the size of the type's state, which starts with ROW_SOURCE_STATE
 *   spec_size(out): the size of a node's spec in the plan, 0 for none
 */
bool
xasl_plan_rs_size (uint32_t type, uint32_t * state_size, uint32_t * spec_size)
{
#if defined (CUBRID_UNIT_TEST_ENABLED)
  if (type < RS_TYPE_MAX && xasl_Test_rs_sizes[type].state_size != 0)
    {
      *state_size = xasl_Test_rs_sizes[type].state_size;
      *spec_size = xasl_Test_rs_sizes[type].spec_size;
      return true;
    }
#endif /* CUBRID_UNIT_TEST_ENABLED */
  if (type >= RS_TYPE_MAX || xasl_Rs_types[type].state_size == 0)
    {
      return false;
    }
  *state_size = xasl_Rs_types[type].state_size;
  *spec_size = xasl_Rs_types[type].spec_size;
  return true;
}

/*
 * xasl_plan_rs_passes_rows () - whether its output columns can be those of its children (row_source_types.h)
 *   type(in): ROW_SOURCE_TYPE
 */
bool
xasl_plan_rs_passes_rows (uint32_t type)
{
#if defined (CUBRID_UNIT_TEST_ENABLED)
  if (type < RS_TYPE_MAX && xasl_Test_rs_passes_rows[type])
    {
      return true;
    }
#endif /* CUBRID_UNIT_TEST_ENABLED */
  return type < RS_TYPE_MAX && xasl_Rs_types[type].passes_rows;
}

/*
 * xasl_plan_rs_words () - what a trace, a dump and the crash output call a node
 *   return: the operation; never NULL, also for a type a plan cannot have
 *   type(in): ROW_SOURCE_TYPE
 *   options(out): what tells its variants apart, "" for none
 */
const char *
xasl_plan_rs_words (uint32_t type, const char **options)
{
  const uint32_t row = type < RS_TYPE_MAX ? type : (uint32_t) RS_INVALID;

  *options = xasl_Rs_types[row].options;
  return xasl_Rs_types[row].words;
}

int
xasl_plan_corrupt (const char *reason)
{
  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_CORRUPT_PLAN_BLOB, 1, reason);
  return ER_QPROC_CORRUPT_PLAN_BLOB;
}

/* [off, off + size) lies in the plan after its header, and off is aligned */
static bool
xasl_plan_in_range (const XASL_PLAN_BLOB * plan, uint32_t off, uint64_t size)
{
  return off % XASL_PLAN_ALIGN == 0 && off >= sizeof (XASL_PLAN_BLOB) && (uint64_t) off + size <= plan->total_bytes;
}

/*
 * xasl_plan_check_rowset_shape () - check that the description of a rowset lies in the plan and that rowset_layout () can
 *				     lay it out; its place is not looked at
 *   return: NO_ERROR or ER_QPROC_CORRUPT_PLAN_BLOB
 */
int
xasl_plan_check_rowset_shape (const XASL_PLAN_BLOB * plan, uint32_t desc_off)
{
  const ROWSET_DESC *desc;
  const ROWSET_COL_DESC *cols;
  uint32_t i;

  if (!xasl_plan_in_range (plan, desc_off, sizeof (ROWSET_DESC)))
    {
      return xasl_plan_corrupt ("rowset description out of range");
    }
  desc = (const ROWSET_DESC *) ((const char *) plan + desc_off);
  if (!xasl_plan_in_range (plan, desc_off, sizeof (ROWSET_DESC) + (uint64_t) desc->col_cnt * sizeof (ROWSET_COL_DESC)))
    {
      return xasl_plan_corrupt ("rowset columns out of range");
    }
  if (desc->col_cnt == 0 || desc->cap == 0 || desc->cap > ROWSET_MAX_CAP || desc->du_start > desc->du_end
      || desc->du_end > desc->col_cnt || desc->arena_bytes % ROWSET_VALUE_ALIGN != 0)
    {
      return xasl_plan_corrupt ("rowset shape out of bounds");
    }
  cols = rowset_desc_cols (desc);
  for (i = 0; i < desc->col_cnt; i++)
    {
      if ((cols[i].type_id > DB_TYPE_LAST && cols[i].type_id != ROWSET_TYPE_NUMBERS) || cols[i].reserved != 0
	  || (cols[i].flags != 0 && cols[i].flags != RCOL_FLAG_CONST && cols[i].flags != RCOL_FLAG_SHARED))
	{
	  return xasl_plan_corrupt ("unknown rowset column type or flag");
	}
      if (cols[i].flags != RCOL_FLAG_SHARED && (cols[i].child != 0 || cols[i].child_col != 0))
	{
	  return xasl_plan_corrupt ("a rowset column of its own names a child");
	}
    }
  return NO_ERROR;
}

/*
 * xasl_plan_check_rowset () - check a node's output rowset: its description lies in the plan and has a shape the
 *			       executor can lay out, and its place lies in the rowset segment after the previous one's
 *   return: NO_ERROR or ER_QPROC_CORRUPT_PLAN_BLOB
 *   desc_off(in): the node's out_desc_off
 *   seg_byte_idx(in/out): the rowset segment of the rowsets met before, XASL_PLAN_NULL_OFF before the first
 *   rowset_end(in/out): where the previous rowset ends in that segment
 */
static int
xasl_plan_check_rowset (const XASL_PLAN_BLOB * plan, uint32_t desc_off, uint32_t * seg_byte_idx, uint64_t * rowset_end)
{
  const ROWSET_DESC *desc;
  const EXEC_SEG_DESC *seg;
  uint64_t size;
  int error;

  error = xasl_plan_check_rowset_shape (plan, desc_off);
  if (error != NO_ERROR)
    {
      return error;
    }
  desc = (const ROWSET_DESC *) ((const char *) plan + desc_off);
  if (desc->seg_byte_idx % sizeof (void *) != 0 || desc->seg_byte_idx / sizeof (void *) >= plan->seg_cnt)
    {
      return xasl_plan_corrupt ("rowset segment out of range");
    }
  seg = &xasl_plan_segs (plan)[desc->seg_byte_idx / sizeof (void *)];
  if (seg->kind != EXEC_SEG_ROWSET)
    {
      return xasl_plan_corrupt ("a rowset is not in a rowset segment");
    }
  if (*seg_byte_idx == XASL_PLAN_NULL_OFF)
    {
      *seg_byte_idx = desc->seg_byte_idx;
    }
  size = rowset_layout (desc, NULL);
  if (desc->seg_byte_idx != *seg_byte_idx || desc->byte_offset % ROWSET_ARRAY_ALIGN != 0
      || desc->byte_offset < *rowset_end || desc->byte_offset + size > seg->byte_size)
    {
      return xasl_plan_corrupt ("rowset out of its segment or not after the previous node's");
    }
  *rowset_end = desc->byte_offset + size;
  return NO_ERROR;
}

/*
 * xasl_plan_check_shared_cols () - check the shared columns of a node's output rowset, one step down for each
 *   return: NO_ERROR or ER_QPROC_CORRUPT_PLAN_BLOB
 *   node(in): a node of a plan whose tree and rowsets were checked
 */
static int
xasl_plan_check_shared_cols (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node)
{
  const ROWSET_DESC *desc, *child_desc;
  const ROWSET_COL_DESC *cols;
  const ROW_SOURCE *child;
  uint32_t i;

  if (node->out_desc_off == XASL_PLAN_NULL_OFF)
    {
      return NO_ERROR;
    }
  desc = (const ROWSET_DESC *) ((const char *) plan + node->out_desc_off);
  cols = rowset_desc_cols (desc);
  for (i = 0; i < desc->col_cnt; i++)
    {
      if (cols[i].flags != RCOL_FLAG_SHARED)
	{
	  continue;
	}
      if (!xasl_plan_rs_passes_rows (node->type))
	{
	  return xasl_plan_corrupt ("a node that does not pass its children's rows on shares a column");
	}
      if (i >= desc->du_start && i < desc->du_end)
	{
	  return xasl_plan_corrupt ("a shared column in a deferred region");
	}
      child = xasl_plan_child (plan, node, cols[i].child);
      if (child == NULL || child->out_desc_off == XASL_PLAN_NULL_OFF)
	{
	  return xasl_plan_corrupt ("a shared column of a child that returns no rows");
	}
      child_desc = (const ROWSET_DESC *) ((const char *) plan + child->out_desc_off);
      if (cols[i].child_col >= child_desc->col_cnt || child_desc->cap != desc->cap
	  || rowset_desc_cols (child_desc)[cols[i].child_col].type_id != cols[i].type_id)
	{
	  return xasl_plan_corrupt ("a shared column differs from the child's");
	}
    }
  return NO_ERROR;
}

/* an array of cnt elements at off: NULL for none, else in the plan */
bool
xasl_plan_array_in_range (const XASL_PLAN_BLOB * plan, uint32_t off, uint32_t cnt, size_t elem_size)
{
  return cnt == 0 ? off == XASL_PLAN_NULL_OFF : xasl_plan_in_range (plan, off, (uint64_t) cnt * elem_size);
}

static int
xasl_plan_check_domains (const XASL_PLAN_BLOB * plan)
{
  const XASL_PLAN_DOMAIN *domains = (const XASL_PLAN_DOMAIN *) ((const char *) plan + plan->domain_off);
  uint32_t i;

  if (!xasl_plan_array_in_range (plan, plan->domain_off, plan->domain_cnt, sizeof (XASL_PLAN_DOMAIN)))
    {
      return xasl_plan_corrupt ("domain table out of range");
    }
  for (i = 0; i < plan->domain_cnt; i++)
    {
      if (domains[i].size == 0 || !xasl_plan_in_range (plan, domains[i].off, domains[i].size))
	{
	  return xasl_plan_corrupt ("domain out of range");
	}
    }
  return NO_ERROR;
}

/* a text at off: none, or one that ends in the plan */
static bool
xasl_plan_text_ok (const XASL_PLAN_BLOB * plan, uint32_t off)
{
  return off == XASL_PLAN_NULL_OFF
    || (xasl_plan_in_range (plan, off, 1) && memchr ((const char *) plan + off, '\0', plan->total_bytes - off) != NULL);
}

/* the bridge's stream lies in the plan, or it has none */
static bool
xasl_plan_bridge_spec_ok (const XASL_PLAN_BLOB * plan, const RS_LEGACY_BRIDGE_SPEC * spec)
{
  return spec->stream_size > 0 && xasl_plan_array_in_range (plan, spec->stream_off, spec->stream_size, 1);
}

/*
 * xasl_plan_legacy_stream () - the XASL stream of a plan the legacy executor runs
 *   return: the stream, which lies in the plan and is only read; NULL when the plan's root is another row source
 *   plan(in): a plan xasl_plan_validate () accepted
 *   stream_size(out):
 */
char *
xasl_plan_legacy_stream (const XASL_PLAN_BLOB * plan, int *stream_size)
{
  const ROW_SOURCE *root = xasl_plan_node (plan, plan->root_off);
  const RS_LEGACY_BRIDGE_SPEC *spec;

  if (root->type != RS_LEGACY_XASL_BRIDGE)
    {
      return NULL;
    }
  spec = (const RS_LEGACY_BRIDGE_SPEC *) ((const char *) plan + root->spec_off);
  *stream_size = (int) spec->stream_size;
  return CONST_CAST (char *, (const char *)plan + spec->stream_off);
}

/*
 * xasl_plan_check_meta () - check the plan's meta: it and its arrays lie in the plan, and its values are ones the
 *			     server can act on
 *   return: NO_ERROR or ER_QPROC_CORRUPT_PLAN_BLOB
 */
static int
xasl_plan_check_meta (const XASL_PLAN_BLOB * plan)
{
  const XASL_PLAN_META *meta;
  const int32_t *locks, *tcards;
  const uint32_t *out_domains;
  uint32_t i;

  if (plan->meta_off == XASL_PLAN_NULL_OFF)
    {
      return NO_ERROR;
    }
  if (!xasl_plan_in_range (plan, plan->meta_off, sizeof (XASL_PLAN_META)))
    {
      return xasl_plan_corrupt ("meta out of range");
    }
  meta = xasl_plan_meta (plan);
  if (meta->dbval_cnt < 0 || (meta->const_flags & ~XASL_PLAN_CONST_ALL) != 0 || meta->reserved != 0)
    {
      return xasl_plan_corrupt ("meta value out of bounds");
    }
  if (!xasl_plan_array_in_range (plan, meta->class_oid_off, meta->class_cnt, sizeof (OID))
      || !xasl_plan_array_in_range (plan, meta->class_lock_off, meta->class_cnt, sizeof (int32_t))
      || !xasl_plan_array_in_range (plan, meta->tcard_off, meta->class_cnt, sizeof (int32_t))
      || !xasl_plan_array_in_range (plan, meta->write_class_oid_off, meta->write_class_cnt, sizeof (OID))
      || !xasl_plan_array_in_range (plan, meta->read_class_oid_off, meta->read_class_cnt, sizeof (OID))
      || !xasl_plan_array_in_range (plan, meta->out_domain_off, meta->out_col_cnt, sizeof (uint32_t)))
    {
      return xasl_plan_corrupt ("meta array out of range");
    }
  locks = xasl_plan_meta_ints (plan, meta->class_lock_off);
  tcards = xasl_plan_meta_ints (plan, meta->tcard_off);
  for (i = 0; i < meta->class_cnt; i++)
    {
      if (locks[i] < 0 || locks[i] >= LOCK_COUNT)
	{
	  return xasl_plan_corrupt ("unknown class lock");
	}
      if (tcards[i] < 0 && tcards[i] != XASL_CLASS_NO_TCARD && tcards[i] != XASL_SERIAL_OID_TCARD)
	{
	  return xasl_plan_corrupt ("negative tcard that is not a mark");
	}
    }
  out_domains = (const uint32_t *) ((const char *) plan + meta->out_domain_off);
  for (i = 0; i < meta->out_col_cnt; i++)
    {
      if (out_domains[i] >= plan->domain_cnt)
	{
	  return xasl_plan_corrupt ("a result column's domain is not in the domain table");
	}
    }
  return NO_ERROR;
}

/*
 * xasl_plan_checksum () - CRC-32 of the plan's bytes after the checksum field
 *   return: the checksum
 *   plan(in): a plan whose total_bytes is at least the header and at most INT_MAX
 */
uint32_t
xasl_plan_checksum (const XASL_PLAN_BLOB * plan)
{
  int crc;

  crypt_crc32 ((const char *) plan + XASL_PLAN_CHECKSUM_START, (int) (plan->total_bytes - XASL_PLAN_CHECKSUM_START),
	       &crc);
  return (uint32_t) crc;
}

/*
 * xasl_plan_validate () - check that a plan can be executed without reading or writing outside it or its context
 *   return: NO_ERROR, or ER_QPROC_CORRUPT_PLAN_BLOB with the first rule it breaks
 *   plan(in): the plan, aligned to XASL_PLAN_ALIGN
 *   byte_len(in): the length of the buffer that holds it
 *
 * Allocates nothing and visits each node and segment once, then the programs. A node met twice (a cycle) or out of pre-order breaks
 * the node_id rule at once, so the walk ends after at most node_cnt nodes.
 */
int
xasl_plan_validate (const XASL_PLAN_BLOB * plan, size_t byte_len)
{
  const EXEC_SEG_DESC *segs;
  const EXEC_SEG_DESC *state_seg;
  const ROW_SOURCE *node;
  uint32_t state_size, spec_size;
  uint32_t off, next_off, state_seg_byte_idx, state_end, rowset_seg_byte_idx, visited, i;
  uint64_t rowset_end;
  int error;

  if (plan == NULL || (uintptr_t) plan % XASL_PLAN_ALIGN != 0 || byte_len < sizeof (XASL_PLAN_BLOB))
    {
      return xasl_plan_corrupt ("the buffer is misaligned or shorter than the header");
    }
  if (plan->magic != XASL_PLAN_BLOB_MAGIC)
    {
      return xasl_plan_corrupt ("bad magic");
    }
  if (plan->version != XASL_PLAN_BLOB_VERSION)
    {
      return xasl_plan_corrupt ("unknown version");
    }
  if (plan->total_bytes != byte_len || plan->total_bytes > INT_MAX)
    {
      return xasl_plan_corrupt ("total_bytes differs from the buffer length");
    }
  if (xasl_plan_checksum (plan) != plan->checksum)
    {
      return xasl_plan_corrupt ("checksum mismatch");
    }

  if (plan->seg_cnt == 0 || !xasl_plan_in_range (plan, plan->seg_desc_off,
						 (uint64_t) plan->seg_cnt * sizeof (EXEC_SEG_DESC)))
    {
      return xasl_plan_corrupt ("segment table out of range");
    }
  segs = xasl_plan_segs (plan);
  for (i = 0; i < plan->seg_cnt; i++)
    {
      if (segs[i].kind >= EXEC_SEG_KIND_MAX)
	{
	  return xasl_plan_corrupt ("unknown segment kind");
	}
      if (segs[i].align < 8 || segs[i].align > 64 || (segs[i].align & (segs[i].align - 1)) != 0)
	{
	  return xasl_plan_corrupt ("segment alignment is not a power of two from 8 to 64");
	}
      if (segs[i].kind == EXEC_SEG_ROWSET && segs[i].align != ROWSET_ARRAY_ALIGN)
	{
	  return xasl_plan_corrupt ("a rowset segment does not start at a cache line");
	}
    }

  if (plan->reserved != 0)
    {
      return xasl_plan_corrupt ("reserved header field is not 0");
    }
  error = xasl_plan_check_domains (plan);
  if (error != NO_ERROR)
    {
      return error;
    }
  error = xasl_plan_check_meta (plan);
  if (error != NO_ERROR)
    {
      return error;
    }

  if (plan->node_cnt == 0 || !xasl_plan_in_range (plan, plan->root_off, sizeof (ROW_SOURCE)))
    {
      return xasl_plan_corrupt ("no root");
    }
  off = plan->root_off;
  node = xasl_plan_node (plan, off);
  if (node->parent_off != XASL_PLAN_NULL_OFF || node->next_sibling_off != XASL_PLAN_NULL_OFF)
    {
      return xasl_plan_corrupt ("the root has a parent or a sibling");
    }
  state_seg_byte_idx = node->state_slot.seg_byte_idx;
  if (state_seg_byte_idx % sizeof (void *) != 0 || state_seg_byte_idx / sizeof (void *) >= plan->seg_cnt)
    {
      return xasl_plan_corrupt ("state segment out of range");
    }
  state_seg = &segs[state_seg_byte_idx / sizeof (void *)];
  if (state_seg->kind != EXEC_SEG_RS_STATE)
    {
      return xasl_plan_corrupt ("the states are not in a state segment");
    }

  state_end = 0;
  rowset_seg_byte_idx = XASL_PLAN_NULL_OFF;
  rowset_end = 0;
  for (visited = 0;; visited++)
    {
      /* node is at off, reached from a node already checked */
      if (visited == plan->node_cnt || node->node_id != visited)
	{
	  return xasl_plan_corrupt ("node_id is not the node's position in pre-order");
	}
      if (!xasl_plan_rs_size (node->type, &state_size, &spec_size))
	{
	  return xasl_plan_corrupt ("unknown row source type");
	}
      if (!xasl_plan_array_in_range (plan, node->spec_off, spec_size, 1))
	{
	  return xasl_plan_corrupt ("spec out of range");
	}
      if (node->type == RS_LEGACY_XASL_BRIDGE
	  && !xasl_plan_bridge_spec_ok (plan, (const RS_LEGACY_BRIDGE_SPEC *) ((const char *) plan + node->spec_off)))
	{
	  return xasl_plan_corrupt ("the bridge's stream out of range");
	}
      if (node->est_rows != 0 && !(node->est_rows >= 1 && node->est_rows <= FLT_MAX))
	{
	  return xasl_plan_corrupt ("an estimate that is no number of rows");	/* also for a NaN */
	}
      if (!xasl_plan_text_ok (plan, node->access_off) || !xasl_plan_text_ok (plan, node->filter_off))
	{
	  return xasl_plan_corrupt ("the text of a condition does not end in the plan");
	}
      if (node->state_slot.seg_byte_idx != state_seg_byte_idx || node->state_slot.byte_offset % XASL_PLAN_ALIGN != 0
	  || node->state_slot.byte_offset < state_end
	  || (uint64_t) node->state_slot.byte_offset + state_size > state_seg->byte_size)
	{
	  return xasl_plan_corrupt ("state slot out of its segment or not after the previous node's");
	}
      state_end = node->state_slot.byte_offset + state_size;
      if (node->out_desc_off != XASL_PLAN_NULL_OFF)
	{
	  error = xasl_plan_check_rowset (plan, node->out_desc_off, &rowset_seg_byte_idx, &rowset_end);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}

      /* the next node in pre-order: the first child, else the next sibling of the nearest node that has one */
      if (node->first_child_off != XASL_PLAN_NULL_OFF)
	{
	  next_off = node->first_child_off;
	  if (!xasl_plan_in_range (plan, next_off, sizeof (ROW_SOURCE))
	      || xasl_plan_node (plan, next_off)->parent_off != off)
	    {
	      return xasl_plan_corrupt ("a first child out of range or under another parent");
	    }
	  off = next_off;
	  node = xasl_plan_node (plan, off);
	  continue;
	}
      /* every parent on the way up was checked before its children */
      while (off != plan->root_off && node->next_sibling_off == XASL_PLAN_NULL_OFF)
	{
	  off = node->parent_off;
	  node = xasl_plan_node (plan, off);
	}
      if (off == plan->root_off)
	{
	  break;
	}
      next_off = node->next_sibling_off;
      if (!xasl_plan_in_range (plan, next_off, sizeof (ROW_SOURCE))
	  || xasl_plan_node (plan, next_off)->parent_off != node->parent_off)
	{
	  return xasl_plan_corrupt ("a sibling out of range or under another parent");
	}
      off = next_off;
      node = xasl_plan_node (plan, off);
    }

  if (visited + 1 != plan->node_cnt)
    {
      return xasl_plan_corrupt ("node_cnt differs from the nodes of the tree");
    }
  for (node = xasl_plan_node (plan, plan->root_off); node != NULL; node = xasl_plan_next_node (plan, node))
    {
      error = xasl_plan_check_shared_cols (plan, node);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  return rowset_expr_validate (plan);
}

/*
 * xasl_plan_child () - a child of a node by its position
 *   return: the child, or NULL when the node has not so many
 *   index(in): counted from 0
 */
const ROW_SOURCE *
xasl_plan_child (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node, uint32_t index)
{
  uint32_t off = node->first_child_off;

  for (; off != XASL_PLAN_NULL_OFF && index > 0; index--)
    {
      off = xasl_plan_node (plan, off)->next_sibling_off;
    }
  return off == XASL_PLAN_NULL_OFF ? NULL : xasl_plan_node (plan, off);
}

/*
 * xasl_plan_next_node () - the node after node in pre-order
 *   return: the next node, or NULL after the last one
 *   plan(in): a plan xasl_plan_validate () accepted
 *   node(in): a node of plan
 */
const ROW_SOURCE *
xasl_plan_next_node (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node)
{
  if (node->first_child_off != XASL_PLAN_NULL_OFF)
    {
      return xasl_plan_node (plan, node->first_child_off);
    }
  while (node->next_sibling_off == XASL_PLAN_NULL_OFF)
    {
      if (node->parent_off == XASL_PLAN_NULL_OFF)
	{
	  return NULL;
	}
      node = xasl_plan_node (plan, node->parent_off);
    }
  return xasl_plan_node (plan, node->next_sibling_off);
}

/* the bytes one array of the meta takes, at a multiple of XASL_PLAN_ALIGN */
#define XASL_PLAN_META_ARRAY_SIZE(cnt, elem_size) \
  ((uint32_t) (((cnt) * (elem_size) + XASL_PLAN_ALIGN - 1) / XASL_PLAN_ALIGN * XASL_PLAN_ALIGN))

/*
 * xasl_plan_meta_size () - the bytes xasl_plan_meta_write () writes for src
 *   return: a multiple of XASL_PLAN_ALIGN
 */
uint32_t
xasl_plan_meta_size (const XASL_PLAN_META_SRC * src)
{
  return (sizeof (XASL_PLAN_META) + XASL_PLAN_META_ARRAY_SIZE (src->class_cnt, sizeof (OID))
	  + 2 * XASL_PLAN_META_ARRAY_SIZE (src->class_cnt, sizeof (int32_t))
	  + XASL_PLAN_META_ARRAY_SIZE (src->write_class_cnt, sizeof (OID))
	  + XASL_PLAN_META_ARRAY_SIZE (src->read_class_cnt, sizeof (OID))
	  + XASL_PLAN_META_ARRAY_SIZE (src->out_col_cnt, sizeof (uint32_t)));
}

/* copy one array to *at, move *at past it; the array's offset, XASL_PLAN_NULL_OFF for none */
static uint32_t
xasl_plan_meta_put (XASL_PLAN_BLOB * plan, uint32_t * at, const void *src, int cnt, size_t elem_size)
{
  const uint32_t off = *at;

  if (cnt == 0)
    {
      return XASL_PLAN_NULL_OFF;
    }
  memcpy ((char *) plan + off, src, cnt * elem_size);
  *at += XASL_PLAN_META_ARRAY_SIZE (cnt, elem_size);
  return off;
}

/*
 * xasl_plan_meta_write () - write the plan's meta and its arrays at meta_off
 *   plan(in/out): a plan with xasl_plan_meta_size (src) bytes from meta_off, a multiple of XASL_PLAN_ALIGN; the
 *		   caller computes its checksum after
 *   meta_off(in):
 *   src(in): the meta, with no negative count
 */
void
xasl_plan_meta_write (XASL_PLAN_BLOB * plan, uint32_t meta_off, const XASL_PLAN_META_SRC * src)
{
  XASL_PLAN_META *meta = (XASL_PLAN_META *) ((char *) plan + meta_off);
  uint32_t at = meta_off + sizeof (XASL_PLAN_META);

  assert (meta_off % XASL_PLAN_ALIGN == 0 && src->class_cnt >= 0 && src->write_class_cnt >= 0
	  && src->read_class_cnt >= 0 && src->out_col_cnt >= 0);
  memset (meta, 0, sizeof (XASL_PLAN_META));
  meta->xasl_flag = src->xasl_flag;
  meta->header_id = src->header_id;
  meta->stmt_flags = src->stmt_flags;
  meta->dbval_cnt = src->dbval_cnt;
  meta->creator_oid = src->creator_oid;
  meta->const_flags = src->const_flags;
  meta->class_cnt = src->class_cnt;
  meta->class_oid_off = xasl_plan_meta_put (plan, &at, src->class_oids, src->class_cnt, sizeof (OID));
  meta->class_lock_off = xasl_plan_meta_put (plan, &at, src->class_locks, src->class_cnt, sizeof (int32_t));
  meta->tcard_off = xasl_plan_meta_put (plan, &at, src->tcards, src->class_cnt, sizeof (int32_t));
  meta->write_class_cnt = src->write_class_cnt;
  meta->write_class_oid_off = xasl_plan_meta_put (plan, &at, src->write_class_oids, src->write_class_cnt, sizeof (OID));
  meta->read_class_cnt = src->read_class_cnt;
  meta->read_class_oid_off = xasl_plan_meta_put (plan, &at, src->read_class_oids, src->read_class_cnt, sizeof (OID));
  meta->out_col_cnt = src->out_col_cnt;
  meta->out_domain_off = xasl_plan_meta_put (plan, &at, src->out_domains, src->out_col_cnt, sizeof (uint32_t));
  plan->meta_off = meta_off;
}

/*
 * xasl_plan_meta_stmt_info () - the statement information of a plan, as xasl_stream_get_stmt_info () makes it from an
 *				 XASL stream: every class it reads or writes, and the ones it writes
 *   plan(in): a plan with a meta that xasl_plan_validate () accepted
 *   stmt_info(out):
 */
void
xasl_plan_meta_stmt_info (const XASL_PLAN_BLOB * plan, XASL_STMT_INFO * stmt_info)
{
  const XASL_PLAN_META *meta = xasl_plan_meta (plan);
  const OID *oids = xasl_plan_meta_oids (plan, meta->class_oid_off);
  const int32_t *locks = xasl_plan_meta_ints (plan, meta->class_lock_off);
  const OID *write_oids = xasl_plan_meta_oids (plan, meta->write_class_oid_off);
  const OID *read_oids = xasl_plan_meta_oids (plan, meta->read_class_oid_off);
  uint32_t i;

  stmt_info->stmt_flags = meta->stmt_flags;
  stmt_info->class_oids.assign (oids, oids + meta->class_cnt);
  stmt_info->write_class_oids.clear ();
  for (i = 0; i < meta->class_cnt; i++)
    {
      if (locks[i] == IX_LOCK)
	{
	  stmt_info->write_class_oids.push_back (oids[i]);
	}
    }
  stmt_info->write_class_oids.insert (stmt_info->write_class_oids.end (), write_oids,
				      write_oids + meta->write_class_cnt);
  stmt_info->class_oids.insert (stmt_info->class_oids.end (), read_oids, read_oids + meta->read_class_cnt);
}
