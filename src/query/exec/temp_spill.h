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
 * temp_spill.h - the rows a blocking operator moves out of memory, in partitions it writes and reads back in order
 *		  (CBRD-28929)
 *
 * A TEMP_SPILL has part_cnt partitions with one column layout. Each partition is a list file, opened when the first
 * row is written to it, so its tuples have the list file format (qfile_tuple_layout.h) and its pages the list file's
 * life: the first temp_file_memory_size_in_pages pages stay in memory, the rest go to a temp file of the query, which
 * temp_file_max_size_in_pages bounds and which is encrypted when the query reads a TDE class (the query entry's
 * includes_tde_class, as for every list file of the query).
 *
 * A partition is written first, then read: the first read of a partition ends its writing. A row comes in as an active
 * row of a rowset whose columns are all ready (rowset_col_ready) and have the partition's types, or as a tuple already
 * in the list file format, copied as it is (a partition written again from another spill). A read hands up to max_rows
 * rows to a rowset, none at the end of the partition; the tuples of the batch are copied into the spill's read buffer,
 * so the rowset points into it (ROWSET_INPUT.stable_lo/hi) and deferred columns decode from it until the next read.
 * temp_spill_tell () gives the place after the last row read and temp_spill_seek () goes back to such a place, so a
 * partition can be read again from any row read before.
 *
 * No call returns with a page of a partition fixed. The buffers are from the heap the caller names, that of the
 * execution, and the in-memory pages of each partition from the context of the query. Both count in the work area the
 * caller passes, which is backed by the heap for that reason: the heap counts the same bytes for the limit of the
 * server. An operator that spills because it has no room left still needs them, so they belong in the floor of its
 * area. The thread pays its growth debt before each write. temp_spill_destroy () gives back every partition, its pages and its temp file
 * on every path: the end of the operator, an early end (LIMIT), an error or an interrupt. Only the thread that runs the
 * execution uses a spill.
 */

#ifndef _TEMP_SPILL_H_
#define _TEMP_SPILL_H_

#include <stddef.h>
#include <stdint.h>

#include "dbtype_def.h"
#include "query_list.h"
#include "storage_common.h"
#include "thread_compat.hpp"
#include "work_memory.h"

struct rowset;

typedef struct temp_spill_part TEMP_SPILL_PART;

/* a place in a partition: before the row after the last row read */
typedef struct temp_spill_pos
{
  uint32_t part_id;
  int32_t scan_position;	/* SCAN_POSITION of the partition's scan: before the first row, on a row, after the last */
  VPID vpid;			/* the page of the last row read */
  int32_t page_offset;		/* its offset in that page */
  int32_t tplno;		/* its number in that page */
  uint64_t row_ordinal;		/* the rows read before the place */
} TEMP_SPILL_POS;

typedef struct temp_spill
{
  TEMP_SPILL_PART *parts;	/* NULL when not open */
  uint32_t part_cnt;
  QUERY_ID query_id;
  QFILE_TUPLE_VALUE_TYPE_LIST *type_list;	/* the layout of every partition, owned by the caller */
  workmem_area_t *area;		/* reports the buffers and the partitions' memory pages; NULL for none */
  HL_HEAPID heap_id;		/* the buffers are from it */
  DB_VALUE *row_vals;		/* type_cnt values: a row being written */
  const char **batch_tuples;	/* ROWSET_MAX_CAP tuples of the batch being read, in read_buf */
  char *read_buf;
  size_t read_buf_cap;
  size_t held_bytes;		/* what the spill has reported to area */
  uint64_t *trace_temp_bytes;	/* gets what the partitions wrote to temp files; NULL for none */
} TEMP_SPILL;

extern int temp_spill_open (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, QUERY_ID query_id, HL_HEAPID heap_id,
			    QFILE_TUPLE_VALUE_TYPE_LIST * type_list, uint32_t part_cnt, workmem_area_t * area);
extern int temp_spill_write_rowset (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id,
				    const struct rowset *rs);
extern int temp_spill_write_raw_tuples (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id,
					const QFILE_TUPLE * tuples, uint32_t tuple_cnt);
extern int temp_spill_read_rowset (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id, struct rowset *rs,
				   uint32_t max_rows);
extern void temp_spill_tell (const TEMP_SPILL * spill, uint32_t part_id, TEMP_SPILL_POS * pos);
extern int temp_spill_seek (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, const TEMP_SPILL_POS * pos);
extern uint64_t temp_spill_part_rows (const TEMP_SPILL * spill, uint32_t part_id);
extern void temp_spill_destroy (THREAD_ENTRY * thread_p, TEMP_SPILL * spill);

#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: the list file of a partition, NULL before its first row */
extern QFILE_LIST_ID *bridge_temp_spill_part_list (const TEMP_SPILL * spill, uint32_t part_id);
#endif

#endif /* _TEMP_SPILL_H_ */
