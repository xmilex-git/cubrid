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
 *   EXEC_SEG_ROWSET segment, in pre-order and without overlap, and takes the bytes rowset_layout () gives it;
 * - only a node whose type passes the rows of its children on (xasl_plan_rs_passes_rows ()) has shared columns, each a
 *   column of a child's rowset of the same cap, of the same type and outside of its own deferred region. A child lies
 *   below its parent, so the way to the owner of a column only goes down and ends;
 * - every domain of the domain table lies in the plan;
 * - an estimate is 0 or a number from 1 on, and the text of a condition ends in the plan;
 * - the programs of the nodes' expressions keep to rowset_expr_plan.h;
 * - the plan's XASL_PLAN_META and its arrays lie in the plan, every lock is a LOCK, every tcard is a page count or
 *   one of the two marks the XASL generator writes, and every result column names a domain of the table.
 *
 * The client writes a plan (xasl_blob_builder.h) and the server runs it, so this file and rowset.h are of both; what
 * a row source type does is the server's alone (ROW_SOURCE_VTABLE, qexec_ctx.h).
 */

#ifndef _XASL_PLAN_BLOB_H_
#define _XASL_PLAN_BLOB_H_

#include <stddef.h>
#include <stdint.h>

#include "dbtype_def.h"

struct xasl_stmt_info;

#define XASL_PLAN_BLOB_MAGIC     0x58504C42U	/* "XPLB" */
#define XASL_PLAN_BLOB_VERSION   2U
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
  uint32_t spec_off;		/* the type's spec, as large as xasl_plan_rs_size () says; XASL_PLAN_NULL_OFF for none */
  SEG_SLOT_REF state_slot;	/* the node's ROW_SOURCE_STATE */
  uint32_t out_desc_off;	/* the ROWSET_DESC of the rows it returns, XASL_PLAN_NULL_OFF for none */
  float est_rows;		/* the rows the optimizer expects of one open, at least 1; 0: it says nothing */
  uint32_t access_off;		/* the text of the condition the node finds its rows by, ended by a NUL, for who reads a trace
				 * or a dump; XASL_PLAN_NULL_OFF for none */
  uint32_t filter_off;		/* ... of the condition it checks the rows with */
} ROW_SOURCE;

/* the spec of RS_LEGACY_XASL_BRIDGE */
typedef struct rs_legacy_bridge_spec
{
  uint32_t stream_off;		/* the XASL stream it runs, as xts_map_xasl_to_stream () made it */
  uint32_t stream_size;
} RS_LEGACY_BRIDGE_SPEC;

/* one domain of the plan's domain table: the bytes or_pack_domain () writes for it, as in an XASL stream; what names a
 * domain in the plan does it by its index in the table */
typedef struct xasl_plan_domain
{
  uint32_t off;
  uint32_t size;
} XASL_PLAN_DOMAIN;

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
  uint32_t meta_off;		/* XASL_PLAN_META, XASL_PLAN_NULL_OFF for none, which the server does not take from a client
				 * (xasl_plan_accept ()) */
  uint32_t domain_off;		/* XASL_PLAN_DOMAIN[domain_cnt], XASL_PLAN_NULL_OFF when domain_cnt is 0 */
  uint32_t domain_cnt;
  uint32_t reserved;		/* 0; keeps the header a multiple of XASL_PLAN_ALIGN */
  uint32_t expr_off;		/* ROWSET_EXPR_PROG[expr_cnt] (rowset_expr_plan.h), in the order of their nodes; XASL_PLAN_NULL_OFF
				 * when expr_cnt is 0 */
  uint32_t expr_cnt;
} XASL_PLAN_BLOB;

/* the statement constants an execution takes at its start besides the time and RAND (): only for a plan that reads
 * them, since each costs a lookup a statement that does not read it need not pay (STMT_CONST_SNAPSHOT, qexec_ctx.h) */
#define XASL_PLAN_CONST_SESSION_TZ     0x1	/* the session's time zone */
#define XASL_PLAN_CONST_SYS_TZ_OFFSET  0x2	/* the server's offset from UTC, which TZ_OFFSET reads */
#define XASL_PLAN_CONST_ALL            (XASL_PLAN_CONST_SESSION_TZ | XASL_PLAN_CONST_SYS_TZ_OFFSET)

/*
 * What a plan tells about its statement besides its rows: what the server reads from the header of an XASL stream and
 * from the header of its root node (xts_map_xasl_to_stream ()). The client decides a recompilation by xasl_flag, the
 * cache locks the classes and checks their size against tcard (xcache_check_recompilation_threshold ()), and the
 * statement information of the prepare reply is made from the class lists (xasl_plan_meta_stmt_info ()). The plan has
 * no identity of its own: like the XASL stream, it is the plan of the cache entry that holds it, found by its XASL_ID.
 */
typedef struct xasl_plan_meta
{
  int32_t xasl_flag;		/* the root's XASL_NODE_HEADER: the flags the client decides a recompilation by */
  int32_t header_id;		/* ... and its id */
  int32_t stmt_flags;		/* XASL_STMT_* */
  int32_t dbval_cnt;		/* the values an execution binds: host variables, auto-parameterized literals */
  OID creator_oid;		/* the user who compiled the plan */
  uint32_t const_flags;		/* XASL_PLAN_CONST_* */
  uint32_t class_cnt;		/* the classes and serials the plan locks */
  uint32_t class_oid_off;	/* OID[class_cnt], XASL_PLAN_NULL_OFF when class_cnt is 0 */
  uint32_t class_lock_off;	/* int32_t[class_cnt]: the LOCK each is locked with */
  uint32_t tcard_off;		/* int32_t[class_cnt]: its pages when the plan was made, or XASL_CLASS_NO_TCARD or
				 * XASL_SERIAL_OID_TCARD */
  uint32_t write_class_cnt;	/* the classes it writes that the class list does not lock IX */
  uint32_t write_class_oid_off;	/* OID[write_class_cnt] */
  uint32_t read_class_cnt;	/* the classes it reads that the class list misses */
  uint32_t read_class_oid_off;	/* OID[read_class_cnt] */
  uint32_t out_col_cnt;		/* the columns of the statement's result, 0 for a statement without one */
  uint32_t out_domain_off;	/* uint32_t[out_col_cnt]: the index of each column's domain in the domain table */
  uint32_t reserved;		/* 0 */
} XASL_PLAN_META;

/* what xasl_plan_meta_write () writes; a count of 0 takes a NULL array */
typedef struct xasl_plan_meta_src
{
  int xasl_flag;
  int header_id;
  int stmt_flags;
  int dbval_cnt;
  OID creator_oid;
  uint32_t const_flags;
  int class_cnt;
  const OID *class_oids;
  const int *class_locks;
  const int *tcards;
  int write_class_cnt;
  const OID *write_class_oids;
  int read_class_cnt;
  const OID *read_class_oids;
  int out_col_cnt;
  const uint32_t *out_domains;
} XASL_PLAN_META_SRC;

/* the Id of a node in a trace, a dump and the crash output: 0 is the statement */
#define XASL_PLAN_LINE_ID(node_id) ((node_id) + 1)

#define XASL_PLAN_CHECKSUM_START (offsetof (XASL_PLAN_BLOB, checksum) + sizeof (uint32_t))

/* the plan at bytes, or NULL when they are an XASL stream. A client sends either one in the same place: an XASL stream
 * starts with the big-endian size of its header, which the magic would make more than 1 GB */
static inline const XASL_PLAN_BLOB *
xasl_plan_of (const char *bytes)
{
  const XASL_PLAN_BLOB *plan = (const XASL_PLAN_BLOB *) bytes;

  return plan->magic == XASL_PLAN_BLOB_MAGIC ? plan : NULL;
}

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

/* the plan's meta, NULL when it has none */
static inline const XASL_PLAN_META *
xasl_plan_meta (const XASL_PLAN_BLOB * plan)
{
  return plan->meta_off == XASL_PLAN_NULL_OFF ? NULL : (const XASL_PLAN_META *) ((const char *) plan + plan->meta_off);
}

static inline const OID *
xasl_plan_meta_oids (const XASL_PLAN_BLOB * plan, uint32_t off)
{
  return off == XASL_PLAN_NULL_OFF ? NULL : (const OID *) ((const char *) plan + off);
}

static inline const int32_t *
xasl_plan_meta_ints (const XASL_PLAN_BLOB * plan, uint32_t off)
{
  return off == XASL_PLAN_NULL_OFF ? NULL : (const int32_t *) ((const char *) plan + off);
}

extern bool xasl_plan_rs_size (uint32_t type, uint32_t * state_size, uint32_t * spec_size);
extern bool xasl_plan_rs_passes_rows (uint32_t type);
extern const char *xasl_plan_rs_words (uint32_t type, const char **options);
extern const ROW_SOURCE *xasl_plan_child (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node, uint32_t index);
extern int xasl_plan_validate (const XASL_PLAN_BLOB * plan, size_t byte_len);
extern int xasl_plan_corrupt (const char *reason);
extern bool xasl_plan_array_in_range (const XASL_PLAN_BLOB * plan, uint32_t off, uint32_t cnt, size_t elem_size);
extern int xasl_plan_check_rowset_shape (const XASL_PLAN_BLOB * plan, uint32_t desc_off);
extern uint32_t xasl_plan_checksum (const XASL_PLAN_BLOB * plan);
extern char *xasl_plan_legacy_stream (const XASL_PLAN_BLOB * plan, int *stream_size);
extern const ROW_SOURCE *xasl_plan_next_node (const XASL_PLAN_BLOB * plan, const ROW_SOURCE * node);
extern uint32_t xasl_plan_meta_size (const XASL_PLAN_META_SRC * src);
extern void xasl_plan_meta_write (XASL_PLAN_BLOB * plan, uint32_t meta_off, const XASL_PLAN_META_SRC * src);
extern void xasl_plan_meta_stmt_info (const XASL_PLAN_BLOB * plan, struct xasl_stmt_info *stmt_info);

#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: the sizes of a type the test runs with its own functions */
extern void exec_test_set_rs_size (ROW_SOURCE_TYPE type, uint32_t state_size, uint32_t spec_size);
extern void exec_test_set_rs_passes_rows (ROW_SOURCE_TYPE type, bool passes_rows);
#endif

#endif /* _XASL_PLAN_BLOB_H_ */
