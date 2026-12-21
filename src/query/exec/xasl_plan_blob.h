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
 * xasl_plan_blob.h - the read-only plan of the row source executor (CBRD-28929)
 *
 * A plan is one byte buffer without absolute pointers: every reference inside it is a byte offset from the start of
 * the buffer, a multiple of XASL_PLAN_ALIGN. xasl_plan_validate () checks a plan once where it enters the server;
 * from then on it is only read, so any number of executions on any number of threads share one copy. What an
 * execution changes lives in its QUERY_EXEC_CTX (qexec_ctx.h), in the segments the plan describes.
 *
 * Layout rules the validator enforces:
 * - the nodes form one tree: each node names its parent, its first child and its next sibling, and node_id is the
 *   node's position in pre-order (the root is 0, a node comes before its children, a child before its next sibling);
 * - every node's ROW_SOURCE_STATE lies in the same EXEC_SEG_RS_STATE segment, in pre-order and without overlap;
 * - a node that returns rows describes its output ROWSET (ROWSET_DESC, rowset.h); every such rowset lies in the same
 *   EXEC_SEG_ROWSET segment, in pre-order and without overlap, and takes the bytes rowset_layout () gives it.
 */

#ifndef _XASL_PLAN_BLOB_H_
#define _XASL_PLAN_BLOB_H_

#include <stddef.h>
#include <stdint.h>

#define XASL_PLAN_BLOB_MAGIC     0x58504C42U	/* "XPLB" */
#define XASL_PLAN_BLOB_VERSION   1U
#define XASL_PLAN_NULL_OFF       0xFFFFFFFFU
#define XASL_PLAN_ALIGN          8U

/* what a segment of the execution context holds; the kind decides what a re-execution does with it */
typedef enum exec_seg_kind
{
  EXEC_SEG_RS_STATE = 0,	/* the ROW_SOURCE_STATE of every node; cleared on re-execution */
  EXEC_SEG_ROWSET = 1,		/* the output ROWSET of every node that has one; laid out once and kept on re-execution */
  EXEC_SEG_KIND_MAX
} EXEC_SEG_KIND;

typedef struct exec_seg_desc
{
  uint32_t kind;		/* EXEC_SEG_KIND */
  uint32_t align;		/* a power of two from 8 to 64; the segment starts at a multiple of it */
  uint32_t byte_size;
} EXEC_SEG_DESC;

/* a place in a segment of the execution context: seg_byte_idx is the segment's index times sizeof (void *), so the
 * address is one load from the segment table and one add (qexec_ctx_slot) */
typedef struct seg_slot_ref
{
  uint32_t seg_byte_idx;
  uint32_t byte_offset;
} SEG_SLOT_REF;

typedef enum row_source_type
{
  RS_LEGACY_XASL_BRIDGE = 1,	/* runs a legacy XASL tree; removed with the legacy executor (CBRD-28951) */
#if defined (CUBRID_UNIT_TEST_ENABLED)
  RS_MOCK_VALUES,		/* unit_tests/exec: a leaf that returns numbered rows */
  RS_MOCK_CAPTURE,		/* unit_tests/exec: a node that returns the rows of its children, one child after another */
#endif
  RS_TYPE_MAX
} ROW_SOURCE_TYPE;

/* one node of the plan tree */
typedef struct row_source
{
  uint32_t type;		/* ROW_SOURCE_TYPE */
  uint32_t node_id;		/* the node's position in pre-order */
  uint32_t parent_off;		/* XASL_PLAN_NULL_OFF for the root */
  uint32_t first_child_off;	/* XASL_PLAN_NULL_OFF for a leaf */
  uint32_t next_sibling_off;	/* XASL_PLAN_NULL_OFF for the last child */
  uint32_t spec_off;		/* the type's spec_size bytes of payload, XASL_PLAN_NULL_OFF when spec_size is 0 */
  SEG_SLOT_REF state_slot;	/* the node's ROW_SOURCE_STATE */
  uint32_t out_desc_off;	/* the ROWSET_DESC of the rows it returns, XASL_PLAN_NULL_OFF for none */
  uint32_t reserved;		/* 0; keeps a node a multiple of XASL_PLAN_ALIGN */
} ROW_SOURCE;

typedef struct xasl_plan_blob
{
  uint32_t magic;		/* XASL_PLAN_BLOB_MAGIC */
  uint32_t version;		/* XASL_PLAN_BLOB_VERSION */
  uint32_t total_bytes;		/* the plan's length, this header included */
  uint32_t checksum;		/* CRC-32 of the bytes after this field, up to total_bytes */
  uint32_t root_off;
  uint32_t node_cnt;
  uint32_t seg_desc_off;	/* EXEC_SEG_DESC[seg_cnt] */
  uint32_t seg_cnt;
} XASL_PLAN_BLOB;

#define XASL_PLAN_CHECKSUM_START (offsetof (XASL_PLAN_BLOB, checksum) + sizeof (uint32_t))

static inline const ROW_SOURCE *
xasl_plan_node (const XASL_PLAN_BLOB * plan, uint32_t off)
{
  return (const ROW_SOURCE *) ((const char *) plan + off);
}

static inline const EXEC_SEG_DESC *
xasl_plan_segs (const XASL_PLAN_BLOB * plan)
{
  return (const EXEC_SEG_DESC *) ((const char *) plan + plan->seg_desc_off);
}

extern int xasl_plan_validate (const XASL_PLAN_BLOB * plan, size_t byte_len);
extern uint32_t xasl_plan_checksum (const XASL_PLAN_BLOB * plan);
extern const ROW_SOURCE *xasl_plan_next_node (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node);

#endif /* _XASL_PLAN_BLOB_H_ */
