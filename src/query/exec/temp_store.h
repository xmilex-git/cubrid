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
 * temp_store.h - the records an operator holds, in partitions, in memory and in one temp file (CBRD-28929)
 *
 * A TEMP_STORE keeps records (row_format.h) and knows of them only their length. A join and an aggregate have a partition for a
 * part of the hashes, a sort one for each run, a materialized input has one. A partition gives its records back in the order in
 * which they came.
 *
 * Slots and clusters. A partition is a chain: clusters on disk, the oldest first, then slots in memory; new records go to the last
 * slot. A slot is a buffer for the content of 1, 2 or 4 pages. When it is written out it is a cluster of so many pages. A record
 * never crosses a cluster, but may cross a page in it; one that is longer than a slot gets a slot of its own. A reader takes a whole
 * cluster into its buffer, so each record lies in one piece.
 *
 * Memory. Slots stay in memory while the area of the operator has room (exec_mem_area_has_room ()), so what fits is never written.
 * Without room the full slots of one partition go to disk: of one that is on disk already, else of the one that has the most. When
 * the share of the operator falls below a slot for each partition, the slots get the size of one page. A page for each partition, a
 * slot for a long record and the buffer of a reader are never refused: they belong in the floor of the area.
 * All memory is from the heap of the execution, and is reported to the area, which is backed by that heap.
 *
 * Disk. All partitions share one temp file of the query, made at the first write, so the limit of temp space and TDE hold as for
 * a list file. A reader that is the last one (is_last) gives the pages back to the store as it goes, without a write of what nobody
 * reads again, and the next write takes them. The file goes back whole with temp_store_close (): on every path, an early end, an error
 * and an interrupt too. After an error nothing else is permitted.
 *
 * What a record's address is good for. temp_store_reserve () gives room that the caller fills before its next call for the store.
 * temp_reader_next () gives records that are good until the next call for the reader or a call that puts records. But the slots of
 * a partition that is all in memory do not move: a hash table may point into them until somebody puts records again.
 *
 * A TEMP_READER stays at its address until it is closed or the store is, which closes it: not a local of an inner block.
 *
 * No call returns with a page fixed. Only the thread that runs the execution uses a store.
 */

#ifndef _TEMP_STORE_H_
#define _TEMP_STORE_H_

#include <stdint.h>

#include "row_format.h"
#include "storage_common.h"
#include "thread_compat.hpp"
#include "tde.h"
#include "work_memory.h"

struct qmgr_temp_file;

#define TEMP_STORE_MAX_SLOT_PAGES  4U
#define TEMP_STORE_MIN_PARTS       8U
#define TEMP_STORE_MAX_PARTS       64U	/* of a cut by hash; a sort may have more runs */

typedef struct temp_store_slot TEMP_STORE_SLOT;
struct temp_store_slot
{
  TEMP_STORE_SLOT *next;
  uint32_t pages;		/* its room is the content of so many */
  uint32_t used;		/* bytes */
  uint32_t records;
  uint32_t pad;
};				/* the bytes follow */

typedef struct temp_store_part
{
  TEMP_STORE_SLOT *first;	/* the oldest slot in memory */
  TEMP_STORE_SLOT *last;	/* takes the next records */
  uint32_t slot_cnt;
  uint32_t cluster_cnt;		/* on disk */
  VPID first_vpid;		/* the first page of the oldest cluster */
  VPID next_vpid;		/* where the next cluster begins, once one was written */
  uint64_t record_cnt;		/* all that were put */
  uint64_t bytes;
  uint64_t disk_bytes;		/* what of them was written */
} TEMP_STORE_PART;

typedef struct temp_reader TEMP_READER;

typedef struct temp_store
{
  TEMP_STORE_PART *parts;	/* NULL when not open */
  uint32_t part_cnt;
  uint32_t part_cap;
  uint32_t slot_pages;		/* of a new slot */
  uint32_t write_cnt;		/* clusters written; a reader sees by it that a slot may have gone */
  TEMP_STORE_SLOT *pool;	/* empty slots of slot_pages */
  TEMP_READER *readers;		/* the open ones */
  workmem_area_t *area;		/* NULL for none */
  HL_HEAPID heap_id;
  QUERY_ID query_id;
  struct qmgr_temp_file *file;	/* NULL until the first write */
  TDE_ALGORITHM tde_algo;
  VPID *free_pages;		/* a stack of pages of the file that hold nothing */
  uint32_t free_cnt;
  uint32_t free_cap;
  uint64_t held_bytes;		/* reported to area */
  uint64_t page_cnt;		/* pages of the file in use, and the most there were */
  uint64_t max_page_cnt;
  uint64_t *trace_temp_bytes;	/* gets the most, as bytes; NULL for none */
} TEMP_STORE;

/* reads a partition from its first record on. The members are for temp_store.c */
struct temp_reader
{
  TEMP_READER *next;
  TEMP_STORE *store;
  uint32_t part;
  bool is_last;			/* nobody reads the partition again */
  bool is_loaded;		/* bytes and used are those of cluster */
  bool is_in_memory;		/* bytes is that of slot */
  uint32_t cluster;		/* clusters and slots counted from the oldest; 0 for a last reader, which takes them away */
  uint32_t offset;		/* of the next record in it */
  const char *bytes;
  uint32_t used;
  uint32_t write_cnt;		/* of the store, when slot was looked up */
  TEMP_STORE_SLOT *slot;
  uint32_t known_cluster;	/* cluster or one before it, whose place is known ... */
  VPID known_vpid;		/* ... NULL: nothing was on disk yet */
  VPID next_vpid;		/* the cluster after the one from disk that is loaded */
  char *buffer;			/* of clusters from disk */
  size_t buffer_bytes;
};

/* a place in a partition, also after the slot it is in went to disk */
typedef struct temp_reader_pos
{
  uint32_t cluster;
  uint32_t offset;
  uint32_t known_cluster;
  VPID known_vpid;
} TEMP_READER_POS;

extern void temp_store_plan (size_t area_bytes, uint64_t expected_bytes, uint32_t * part_cnt, uint32_t * slot_pages);
extern size_t temp_store_floor_bytes (uint32_t part_cnt);
extern int temp_store_open (THREAD_ENTRY * thread_p, TEMP_STORE * store, QUERY_ID query_id, HL_HEAPID heap_id,
			    workmem_area_t * area, uint32_t part_cnt, uint32_t slot_pages);
extern int temp_store_reserve (THREAD_ENTRY * thread_p, TEMP_STORE * store, const uint16_t * parts,
			       const uint32_t * length, uint32_t cnt, char **records, uint32_t * done);
extern int temp_store_put_batch (THREAD_ENTRY * thread_p, TEMP_STORE * store, const ROW_FORMAT * format,
				 const ROWSET_COL * const *cols, const uint16_t * rows, uint32_t cnt,
				 const uint64_t * hash, const uint16_t * parts);
extern int temp_store_put_record (THREAD_ENTRY * thread_p, TEMP_STORE * store, uint32_t part, const char *record);
extern int temp_store_add_part (TEMP_STORE * store, uint32_t * part);
extern int temp_store_write_out (THREAD_ENTRY * thread_p, TEMP_STORE * store, uint32_t part);
extern void temp_store_close (THREAD_ENTRY * thread_p, TEMP_STORE * store);

extern void temp_reader_open (TEMP_STORE * store, uint32_t part, bool is_last, TEMP_READER * reader);
extern int temp_reader_next (THREAD_ENTRY * thread_p, TEMP_READER * reader, const char **records, uint32_t max_cnt,
			     uint32_t * cnt);
extern void temp_reader_tell (const TEMP_READER * reader, TEMP_READER_POS * pos);
extern void temp_reader_seek (TEMP_READER * reader, const TEMP_READER_POS * pos);
extern void temp_reader_close (TEMP_READER * reader);

#endif /* _TEMP_STORE_H_ */
