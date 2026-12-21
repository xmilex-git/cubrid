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

#include <limits.h>

#include "crypt_opfunc.h"
#include "error_manager.h"
#include "qexec_ctx.h"
#include "rowset.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

static int xasl_plan_corrupt (const char *reason);
static bool xasl_plan_in_range (const XASL_PLAN_BLOB * plan, uint32_t off, uint64_t size);
static int xasl_plan_check_rowset (const XASL_PLAN_BLOB * plan, uint32_t desc_off, uint32_t * seg_byte_idx,
				   uint64_t * rowset_end);

static int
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
  const ROWSET_COL_DESC *cols;
  const EXEC_SEG_DESC *seg;
  uint64_t size;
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
      if (cols[i].type_id > DB_TYPE_LAST || (cols[i].flags & ~RCOL_FLAG_CONST) != 0 || cols[i].reserved != 0)
	{
	  return xasl_plan_corrupt ("unknown rowset column type or flag");
	}
    }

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
 * Allocates nothing and visits each node and segment once. A node met twice (a cycle) or out of pre-order breaks
 * the node_id rule at once, so the walk ends after at most node_cnt nodes.
 */
int
xasl_plan_validate (const XASL_PLAN_BLOB * plan, size_t byte_len)
{
  const EXEC_SEG_DESC *segs;
  const EXEC_SEG_DESC *state_seg;
  const ROW_SOURCE *node;
  const ROW_SOURCE_VTABLE *vtbl;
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
      vtbl = qexec_rs_vtable (node->type);
      if (vtbl == NULL)
	{
	  return xasl_plan_corrupt ("unknown row source type");
	}
      if (vtbl->spec_size == 0 ? node->spec_off != XASL_PLAN_NULL_OFF
	  : !xasl_plan_in_range (plan, node->spec_off, vtbl->spec_size))
	{
	  return xasl_plan_corrupt ("spec out of range");
	}
      if (node->state_slot.seg_byte_idx != state_seg_byte_idx || node->state_slot.byte_offset % XASL_PLAN_ALIGN != 0
	  || node->state_slot.byte_offset < state_end
	  || (uint64_t) node->state_slot.byte_offset + vtbl->state_size > state_seg->byte_size)
	{
	  return xasl_plan_corrupt ("state slot out of its segment or not after the previous node's");
	}
      state_end = node->state_slot.byte_offset + vtbl->state_size;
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
  return NO_ERROR;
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
