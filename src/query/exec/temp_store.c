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
 * temp_store.c - the records an operator holds, in partitions, in memory and in one temp file (CBRD-28929)
 */

#include "temp_store.h"

#include <assert.h>
#include <string.h>

#include "error_manager.h"
#include "exec_mem_mgr.h"
#include "exec_test_hooks.h"
#include "file_manager.h"
#include "log_manager.h"
#include "page_buffer.h"
#include "qexec_trace.h"
#include "query_manager.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* the head of each page; only the first one of a cluster has the last four */
typedef struct ts_page_head
{
  VPID next_page;		/* of the cluster */
  VPID next_cluster;
  uint32_t used;		/* bytes of the cluster */
  uint32_t pages;
  uint32_t records;
  uint32_t pad;
} TS_PAGE_HEAD;

#define TS_PAYLOAD        ((uint32_t) (DB_PAGESIZE - sizeof (TS_PAGE_HEAD)))
#define TS_ALLOC_PAGES    8	/* taken from the file at once */
/* shortcut: pages given back beyond so many (64 MB) are used again only when the file ends; more when a measurement shows it */
#define TS_MAX_FREE_PAGES 4096U

static inline char *
ts_slot_bytes (TEMP_STORE_SLOT * slot)
{
  return (char *) (slot + 1);
}

static inline size_t
ts_slot_size (uint32_t pages)
{
  return sizeof (TEMP_STORE_SLOT) + (size_t) pages *TS_PAYLOAD;
}

static inline uint32_t
ts_pages_of (uint32_t bytes)
{
  return (bytes + TS_PAYLOAD - 1U) / TS_PAYLOAD;
}

static inline bool
ts_has_room (TEMP_STORE * store, size_t more_bytes)
{
  return store->area == NULL || exec_mem_area_has_room (store->area, more_bytes);
}

/* memory of the store: counted in its area */
static void *
ts_alloc (TEMP_STORE * store, void *old, size_t old_bytes, size_t bytes)
{
  void *const block = rtmem_realloc (store->heap_id, old, bytes);

  if (block != NULL)
    {
      store->held_bytes += bytes - old_bytes;
      (void) workmem_area_add_used (store->area, (int64_t) bytes - (int64_t) old_bytes);
    }
  return block;
}

static void
ts_free (TEMP_STORE * store, void *block, size_t bytes)
{
  if (block != NULL)
    {
      (void) rtmem_free (store->heap_id, block);
      store->held_bytes -= bytes;
      (void) workmem_area_add_used (store->area, -(int64_t) bytes);
    }
}

/******************************************************************************
 * the temp file: clusters
 ******************************************************************************/

/* a page of the file that holds nothing */
static int
ts_take_page (THREAD_ENTRY * thread_p, TEMP_STORE * store, VPID * vpid)
{
  VPID fresh[TS_ALLOC_PAGES];
  int error, i;

  if (store->free_cnt == 0)
    {
      if (store->free_cap < TS_ALLOC_PAGES)
	{
	  VPID *const pages = (VPID *) ts_alloc (store, NULL, 0, TS_ALLOC_PAGES * sizeof (VPID));

	  if (pages == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  store->free_pages = pages;
	  store->free_cap = TS_ALLOC_PAGES;
	}
      error = file_alloc_multiple (thread_p, &store->file->temp_vfid, NULL, NULL, TS_ALLOC_PAGES, fresh);
      if (error != NO_ERROR)
	{
	  if (er_errid () == ER_FILE_NOT_ENOUGH_PAGES_IN_VOLUME)
	    {
	      /* as qmgr_get_new_page () */
	      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_OUT_OF_TEMP_SPACE, 0);
	      error = ER_QPROC_OUT_OF_TEMP_SPACE;
	    }
	  return error;
	}
      for (i = TS_ALLOC_PAGES - 1; i >= 0; i--)
	{
	  store->free_pages[store->free_cnt++] = fresh[i];
	}
    }
  *vpid = store->free_pages[--store->free_cnt];
  store->page_cnt++;
  store->max_page_cnt = MAX (store->max_page_cnt, store->page_cnt);
  return NO_ERROR;
}

/* nobody reads the page again */
static void
ts_give_page (TEMP_STORE * store, const VPID * vpid)
{
  if (store->free_cnt == store->free_cap && store->free_cap < TS_MAX_FREE_PAGES)
    {
      const uint32_t cap = store->free_cap * 2;
      VPID *const pages = (VPID *) ts_alloc (store, store->free_pages, store->free_cap * sizeof (VPID),
					     cap * sizeof (VPID));

      if (pages != NULL)
	{
	  store->free_pages = pages;
	  store->free_cap = cap;
	}
      else
	{
	  er_clear ();		/* only the page is lost, until the file goes back */
	}
    }
  if (store->free_cnt < store->free_cap)
    {
      store->free_pages[store->free_cnt++] = *vpid;
      store->page_cnt--;
    }
}

static int
ts_open_file (THREAD_ENTRY * thread_p, TEMP_STORE * store)
{
  int error;

  store->file = qmgr_create_new_temp_file (thread_p, store->query_id, TEMP_FILE_MEMBUF_NONE);
  if (store->file == NULL)
    {
      ASSERT_ERROR_AND_SET (error);
      return error;
    }
  error = qmgr_make_temp_file (thread_p, store->file);
  if (error == NO_ERROR && store->file->tde_encrypted)
    {
      error = file_get_tde_algorithm (thread_p, &store->file->temp_vfid, PGBUF_UNCONDITIONAL_LATCH, &store->tde_algo);
    }
  return error;
}

static int
ts_write_page (THREAD_ENTRY * thread_p, const TEMP_STORE * store, const VPID * vpid, const TS_PAGE_HEAD * head,
	       const char *bytes, uint32_t size)
{
  LOG_DATA_ADDR addr;
  PAGE_PTR page;
  int error;

  page = pgbuf_fix (thread_p, vpid, NEW_PAGE, PGBUF_LATCH_WRITE, PGBUF_UNCONDITIONAL_LATCH);
  if (page == NULL)
    {
      ASSERT_ERROR_AND_SET (error);
      return error;
    }
  (void) pgbuf_set_page_ptype (thread_p, page, PAGE_AREA);
  pgbuf_set_tde_algorithm (thread_p, page, store->tde_algo, true);
  memcpy (page, head, sizeof (*head));
  memcpy (page + sizeof (*head), bytes, size);
  addr.vfid = NULL;
  addr.pgptr = page;
  addr.offset = 0;
  log_skip_logging (thread_p, &addr);
  pgbuf_set_dirty (thread_p, page, FREE);
  return NO_ERROR;
}

/*
 * ts_write_cluster () - the one place that writes: a slot becomes the last cluster of its partition
 *
 * Its first page is written last, for its head names the next cluster, whose place is taken here too.
 */
static int
ts_write_cluster (THREAD_ENTRY * thread_p, TEMP_STORE * store, TEMP_STORE_PART * part, TEMP_STORE_SLOT * slot)
{
  const char *const bytes = ts_slot_bytes (slot);
  const uint32_t pages = ts_pages_of (slot->used);
  TS_PAGE_HEAD head, rest;
  VPID vpid;
  uint32_t i;
  int error = NO_ERROR;

  assert (slot->used > 0);
  if (EXEC_TEST_FAIL (EXEC_TEST_FAIL_SPILL_WRITE))
    {
      return ER_GENERIC_ERROR;
    }
  WORKMEM_PAY_GROWTH_DEBT (thread_p);
  if (store->file == NULL)
    {
      error = ts_open_file (thread_p, store);
    }
  if (error == NO_ERROR && VPID_ISNULL (&part->next_vpid))
    {
      error = ts_take_page (thread_p, store, &part->next_vpid);
      part->first_vpid = part->next_vpid;
    }
  if (error != NO_ERROR)
    {
      return error;
    }

  memset (&head, 0, sizeof (head));
  VPID_SET_NULL (&head.next_page);
  VPID_SET_NULL (&head.next_cluster);
  rest = head;
  if (pages > 1)
    {
      error = ts_take_page (thread_p, store, &head.next_page);
    }
  vpid = head.next_page;
  for (i = 1; i < pages && error == NO_ERROR; i++)
    {
      VPID_SET_NULL (&rest.next_page);
      if (i + 1 < pages)
	{
	  error = ts_take_page (thread_p, store, &rest.next_page);
	}
      if (error == NO_ERROR)
	{
	  error = ts_write_page (thread_p, store, &vpid, &rest, bytes + (size_t) i * TS_PAYLOAD,
				 MIN (slot->used - i * TS_PAYLOAD, TS_PAYLOAD));
	}
      vpid = rest.next_page;
    }
  if (error == NO_ERROR)
    {
      error = ts_take_page (thread_p, store, &head.next_cluster);
    }
  if (error != NO_ERROR)
    {
      return error;
    }
  head.used = slot->used;
  head.pages = pages;
  head.records = slot->records;
  error = ts_write_page (thread_p, store, &part->next_vpid, &head, bytes, MIN (slot->used, TS_PAYLOAD));
  if (error != NO_ERROR)
    {
      return error;
    }
  part->next_vpid = head.next_cluster;
  part->cluster_cnt++;
  part->disk_bytes += slot->used;
  store->write_cnt++;
  return NO_ERROR;
}

/* a page as it is, with its head; is_last: without a write of a page that is still dirty */
static int
ts_read_page (THREAD_ENTRY * thread_p, const VPID * vpid, bool is_last, char *to)
{
  PAGE_PTR page;
  int error;

  if (is_last)
    {
      if (pgbuf_copy_temp_page_to_area_and_discard (thread_p, vpid, to) == NULL)
	{
	  ASSERT_ERROR_AND_SET (error);
	  return error;
	}
      return NO_ERROR;
    }
  page = pgbuf_fix (thread_p, vpid, OLD_PAGE, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
  if (page == NULL)
    {
      ASSERT_ERROR_AND_SET (error);
      return error;
    }
  memcpy (to, page, DB_PAGESIZE);
  pgbuf_unfix (thread_p, page);
  return NO_ERROR;
}

/*
 * ts_read_cluster () - the one place that reads: the cluster at vpid into the buffer of the reader
 *   head(out): of its first page
 *
 * Each page is copied to where its content continues that of the page before; its head lies over the end of that for a moment.
 */
static int
ts_read_cluster (THREAD_ENTRY * thread_p, TEMP_READER * reader, VPID vpid, TS_PAGE_HEAD * head)
{
  TEMP_STORE *const store = reader->store;
  TS_PAGE_HEAD rest;
  char covered[sizeof (TS_PAGE_HEAD)];
  uint32_t i, pages = 1;
  int error;

  if (EXEC_TEST_FAIL (EXEC_TEST_FAIL_SPILL_READ))
    {
      return ER_GENERIC_ERROR;
    }
  for (i = 0; i < pages; i++)
    {
      const size_t need = sizeof (TS_PAGE_HEAD) + (size_t) pages * TS_PAYLOAD;
      char *to;

      if (need > reader->buffer_bytes)
	{
	  char *const buffer = (char *) ts_alloc (store, reader->buffer, reader->buffer_bytes, need);

	  if (buffer == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  reader->buffer = buffer;
	  reader->buffer_bytes = need;
	}
      to = reader->buffer + (size_t) i *TS_PAYLOAD;
      memcpy (covered, to, sizeof (covered));
      error = ts_read_page (thread_p, &vpid, reader->is_last, to);
      if (error != NO_ERROR)
	{
	  return error;
	}
      memcpy (&rest, to, sizeof (rest));
      if (reader->is_last)
	{
	  ts_give_page (store, &vpid);
	}
      if (i == 0)
	{
	  *head = rest;
	  pages = head->pages;
	}
      else
	{
	  memcpy (to, covered, sizeof (covered));
	}
      vpid = rest.next_page;
    }
  assert (VPID_ISNULL (&vpid) && pages == ts_pages_of (head->used));
  reader->bytes = reader->buffer + sizeof (TS_PAGE_HEAD);
  reader->used = head->used;
  return NO_ERROR;
}

/******************************************************************************
 * slots
 ******************************************************************************/

static TEMP_STORE_SLOT *
ts_unlink_first (TEMP_STORE_PART * part)
{
  TEMP_STORE_SLOT *const slot = part->first;

  part->first = slot->next;
  part->slot_cnt--;
  if (part->first == NULL)
    {
      part->last = NULL;
    }
  return slot;
}

/* an empty slot: kept for the next one that is needed */
static void
ts_drop_slot (TEMP_STORE * store, TEMP_STORE_SLOT * slot)
{
  if (slot->pages == store->slot_pages)
    {
      slot->next = store->pool;
      store->pool = slot;
    }
  else
    {
      ts_free (store, slot, ts_slot_size (slot->pages));
    }
}

static void
ts_free_pool (TEMP_STORE * store)
{
  while (store->pool != NULL)
    {
      TEMP_STORE_SLOT *const slot = store->pool;

      store->pool = slot->next;
      ts_free (store, slot, ts_slot_size (slot->pages));
    }
}

/* the oldest slots of a partition go to disk until left_cnt are left */
static int
ts_write_slots (THREAD_ENTRY * thread_p, TEMP_STORE * store, TEMP_STORE_PART * part, uint32_t left_cnt)
{
  while (part->slot_cnt > left_cnt)
    {
      const int error = ts_write_cluster (thread_p, store, part, part->first);

      if (error != NO_ERROR)
	{
	  return error;
	}
      ts_drop_slot (store, ts_unlink_first (part));
    }
  return NO_ERROR;
}

/* the partition whose full slots go to disk; NULL when none has one */
static TEMP_STORE_PART *
ts_find_victim (TEMP_STORE * store)
{
  TEMP_STORE_PART *victim = NULL;
  uint32_t p;

  for (p = 0; p < store->part_cnt; p++)
    {
      TEMP_STORE_PART *const part = &store->parts[p];

      if (part->slot_cnt > 1
	  && (victim == NULL || (part->cluster_cnt > 0) > (victim->cluster_cnt > 0)
	      || ((part->cluster_cnt > 0) == (victim->cluster_cnt > 0) && part->slot_cnt > victim->slot_cnt)))
	{
	  victim = part;
	}
    }
  return victim;
}

/*
 * ts_add_slot () - a new last slot for a partition
 *   return: NO_ERROR or an error
 *   may_write(in): all records in the slots are filled, so slots may go to disk. Without that *is_added can be false: no room
 */
static int
ts_add_slot (THREAD_ENTRY * thread_p, TEMP_STORE * store, TEMP_STORE_PART * part, uint32_t pages, bool may_write,
	     bool * is_added)
{
  const size_t bytes = ts_slot_size (pages);
  TEMP_STORE_SLOT *slot = NULL;
  bool is_refused = false;
  int error;

  *is_added = false;
  while (slot == NULL)
    {
      if (store->pool != NULL && pages == store->slot_pages && (is_refused || ts_has_room (store, 0)))
	{
	  slot = store->pool;
	  store->pool = slot->next;
	  break;
	}
      if (store->pool != NULL && !ts_has_room (store, bytes))
	{
	  ts_free_pool (store);
	  continue;
	}
      if (is_refused || ts_has_room (store, bytes))
	{
	  slot = (TEMP_STORE_SLOT *) ts_alloc (store, NULL, 0, bytes);
	  if (slot == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  break;
	}
      if (!may_write)
	{
	  return NO_ERROR;
	}
      TEMP_STORE_PART *const victim = ts_find_victim (store);

      /* none has a full slot but this one, whose last slot is full now; what it needs is never refused */
      is_refused = victim == NULL;
      error = ts_write_slots (thread_p, store, is_refused ? part : victim, is_refused ? 0 : 1);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }

  slot->next = NULL;
  slot->pages = pages;
  slot->used = 0;
  slot->records = 0;
  if (part->last != NULL)
    {
      part->last->next = slot;
    }
  else
    {
      part->first = slot;
    }
  part->last = slot;
  part->slot_cnt++;
  *is_added = true;
  return NO_ERROR;
}

/* the share fell below what the store holds */
static int
ts_shrink (THREAD_ENTRY * thread_p, TEMP_STORE * store)
{
  TEMP_STORE_PART *victim;
  uint32_t p;
  int error;

  ts_free_pool (store);
  while (!ts_has_room (store, 0) && (victim = ts_find_victim (store)) != NULL)
    {
      error = ts_write_slots (thread_p, store, victim, 1);
      if (error != NO_ERROR)
	{
	  return error;
	}
      ts_free_pool (store);
    }
  if (ts_has_room (store, 0) || store->slot_pages == 1)
    {
      return NO_ERROR;
    }
  /* less than a slot for each partition: from now on one page */
  store->slot_pages = 1;
  for (p = 0; p < store->part_cnt; p++)
    {
      error = ts_write_slots (thread_p, store, &store->parts[p], 0);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  ts_free_pool (store);
  return NO_ERROR;
}

/******************************************************************************
 * the store
 ******************************************************************************/

/*
 * temp_store_plan () - in how many partitions an input is cut, and the size of a slot
 *   area_bytes(in): what the operator may hold
 *   expected_bytes(in): of the input; a wrong guess costs time only
 *   part_cnt(out): a power of 2 from TEMP_STORE_MIN_PARTS to TEMP_STORE_MAX_PARTS
 *   slot_pages(out): 4, 2 or 1
 *
 * A partition shall fit into the area, and each have a slot and a half: one that is filled while another one waits for the disk.
 */
void
temp_store_plan (size_t area_bytes, uint64_t expected_bytes, uint32_t * part_cnt, uint32_t * slot_pages)
{
  uint32_t parts = TEMP_STORE_MIN_PARTS, pages = TEMP_STORE_MAX_SLOT_PAGES;

  while (parts < TEMP_STORE_MAX_PARTS && expected_bytes / parts > area_bytes)
    {
      parts *= 2;
    }
  while (parts * (ts_slot_size (pages) + ts_slot_size (pages) / 2) > area_bytes)
    {
      if (pages > 1)
	{
	  pages /= 2;
	}
      else if (parts > TEMP_STORE_MIN_PARTS)
	{
	  parts /= 2;
	}
      else
	{
	  break;
	}
    }
  *part_cnt = parts;
  *slot_pages = pages;
}

/*
 * temp_store_floor_bytes () - what a store of part_cnt partitions with one reader cannot run without, for the floor of an area
 */
size_t
temp_store_floor_bytes (uint32_t part_cnt)
{
  return part_cnt * (sizeof (TEMP_STORE_PART) + ts_slot_size (1)) + sizeof (TS_PAGE_HEAD) + TS_PAYLOAD
    + TS_ALLOC_PAGES * sizeof (VPID);
}

/*
 * temp_store_open () - an empty store
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 *   query_id(in): the query whose temp file it uses
 *   heap_id(in): the heap of the execution
 *   area(in): the work area of the operator, backed by that heap; the operator gives it back after temp_store_close (). NULL for none
 *   part_cnt(in): 1 or more; temp_store_add_part () adds some
 *   slot_pages(in): 1, 2 or 4
 */
int
temp_store_open (THREAD_ENTRY * thread_p, TEMP_STORE * store, QUERY_ID query_id, HL_HEAPID heap_id,
		 workmem_area_t * area, uint32_t part_cnt, uint32_t slot_pages)
{
  QEXEC_NODE_STATS *const node = qexec_trace_running (thread_p);
  uint32_t p;

  assert (part_cnt > 0 && slot_pages >= 1 && slot_pages <= TEMP_STORE_MAX_SLOT_PAGES);
  assert (area == NULL || area->backed_by_heap);	/* the heap has counted these bytes */
  memset (store, 0, sizeof (*store));
  store->heap_id = heap_id;
  store->area = area;
  store->query_id = query_id;
  store->slot_pages = slot_pages;
  store->tde_algo = TDE_ALGORITHM_NONE;
  store->trace_temp_bytes = node != NULL ? &node->temp_bytes : NULL;
  store->parts = (TEMP_STORE_PART *) ts_alloc (store, NULL, 0, part_cnt * sizeof (TEMP_STORE_PART));
  if (store->parts == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;	/* set by the heap */
    }
  store->part_cap = part_cnt;
  for (p = 0; p < part_cnt; p++)
    {
      uint32_t part;

      (void) temp_store_add_part (store, &part);
    }
  return NO_ERROR;
}

/*
 * temp_store_add_part () - one partition more: a run
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 */
int
temp_store_add_part (TEMP_STORE * store, uint32_t * part)
{
  TEMP_STORE_PART *added;

  if (store->part_cnt == store->part_cap)
    {
      TEMP_STORE_PART *const parts =
	(TEMP_STORE_PART *) ts_alloc (store, store->parts, store->part_cap * sizeof (*parts),
				      2 * store->part_cap * sizeof (*parts));

      if (parts == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      store->parts = parts;
      store->part_cap *= 2;
    }
  added = &store->parts[store->part_cnt];
  memset (added, 0, sizeof (*added));
  VPID_SET_NULL (&added->first_vpid);
  VPID_SET_NULL (&added->next_vpid);
  *part = store->part_cnt++;
  return NO_ERROR;
}

/* room for one record; NULL without an error: a slot must go to disk first, and may_write is false (ts_add_slot ()) */
static inline int
ts_reserve (THREAD_ENTRY * thread_p, TEMP_STORE * store, uint32_t part_no, uint32_t length, bool may_write,
	    char **record)
{
  TEMP_STORE_PART *const part = &store->parts[part_no];
  TEMP_STORE_SLOT *slot = part->last;

  assert (part_no < store->part_cnt && length > 0 && length % ROW_RECORD_ALIGN == 0);
  *record = NULL;
  if (slot == NULL || (size_t) slot->used + length > (size_t) slot->pages * TS_PAYLOAD)
    {
      bool is_added;
      const int error = ts_add_slot (thread_p, store, part, MAX (store->slot_pages, ts_pages_of (length)), may_write,
				     &is_added);

      if (error != NO_ERROR || !is_added)
	{
	  return error;
	}
      slot = part->last;
    }
  *record = ts_slot_bytes (slot) + slot->used;
  slot->used += length;
  slot->records++;
  part->record_cnt++;
  part->bytes += length;
  return NO_ERROR;
}

/*
 * temp_store_reserve () - room for records, in their order
 *   return: NO_ERROR, or the error of a write
 *   parts(in), length(in): of each record; a length is a multiple of ROW_RECORD_ALIGN
 *   records(out): where to write the first *done records, which must be filled before the next call
 *   done(out): 1 or more. Not all: a slot must go to disk first, and it can when these are filled
 */
int
temp_store_reserve (THREAD_ENTRY * thread_p, TEMP_STORE * store, const uint16_t * parts, const uint32_t * length,
		    uint32_t cnt, char **records, uint32_t * done)
{
  uint32_t i;
  int error = NO_ERROR;

  assert (cnt > 0);
  if (!ts_has_room (store, 0))
    {
      error = ts_shrink (thread_p, store);
    }
  for (i = 0; i < cnt && error == NO_ERROR; i++)
    {
      error = ts_reserve (thread_p, store, parts[i], length[i], i == 0, &records[i]);
      if (records[i] == NULL)
	{
	  break;
	}
    }
  *done = i;
  return error;
}

/*
 * temp_store_put_batch () - rows of a batch, each into its partition
 *   return: NO_ERROR, or the error of a write
 *   rows(in): cnt rows of the batch
 *   hash(in): hash[r] of row r of the batch; NULL when the format has none
 *   parts(in): parts[i] of rows[i]
 */
int
temp_store_put_batch (THREAD_ENTRY * thread_p, TEMP_STORE * store, const ROW_FORMAT * format,
		      const ROWSET_COL * const *cols, const uint16_t * rows, uint32_t cnt, const uint64_t * hash,
		      const uint16_t * parts)
{
  uint32_t length[ROWSET_MAX_CAP], i, done;
  char *records[ROWSET_MAX_CAP];
  int error;

  assert (cnt <= ROWSET_MAX_CAP);
  error = row_format_sizes (format, cols, rows, cnt, length);
  for (i = 0; i < cnt && error == NO_ERROR; i += done)
    {
      error = temp_store_reserve (thread_p, store, parts + i, length + i, cnt - i, records, &done);
      if (error == NO_ERROR)
	{
	  row_format_fill (format, cols, rows + i, done, length + i, hash, records);
	}
    }
  return error;
}

/*
 * temp_store_put_record () - a record that is finished, copied as it is
 */
int
temp_store_put_record (THREAD_ENTRY * thread_p, TEMP_STORE * store, uint32_t part, const char *record)
{
  const uint32_t length = row_record_length (record);
  char *copy;
  int error = NO_ERROR;

  if (!ts_has_room (store, 0))
    {
      error = ts_shrink (thread_p, store);
    }
  if (error == NO_ERROR)
    {
      error = ts_reserve (thread_p, store, part, length, true, &copy);
    }
  if (error == NO_ERROR)
    {
      memcpy (copy, record, length);
    }
  return error;
}

/*
 * temp_store_write_out () - all that a partition has in memory goes to disk
 */
int
temp_store_write_out (THREAD_ENTRY * thread_p, TEMP_STORE * store, uint32_t part)
{
  const int error = ts_write_slots (thread_p, store, &store->parts[part], 0);

  if (error == NO_ERROR && !ts_has_room (store, 0))
    {
      ts_free_pool (store);
    }
  return error;
}

/*
 * temp_store_close () - give back the records, the readers and the temp file; a store that was never opened (zeros) or is closed
 *			 already is left as it is
 */
void
temp_store_close (THREAD_ENTRY * thread_p, TEMP_STORE * store)
{
  uint32_t p;

  if (store->parts == NULL)
    {
      return;
    }
  while (store->readers != NULL)
    {
      temp_reader_close (store->readers);
    }
  for (p = 0; p < store->part_cnt; p++)
    {
      while (store->parts[p].first != NULL)
	{
	  ts_drop_slot (store, ts_unlink_first (&store->parts[p]));
	}
    }
  ts_free_pool (store);
  if (store->file != NULL)
    {
      (void) qmgr_free_list_temp_file (thread_p, store->query_id, store->file);
    }
  if (store->trace_temp_bytes != NULL)
    {
      *store->trace_temp_bytes += store->max_page_cnt * DB_PAGESIZE;
    }
  ts_free (store, store->free_pages, store->free_cap * sizeof (VPID));
  ts_free (store, store->parts, store->part_cap * sizeof (TEMP_STORE_PART));
  assert (store->held_bytes == 0);
  memset (store, 0, sizeof (*store));
}

/******************************************************************************
 * readers
 ******************************************************************************/

/*
 * temp_reader_open () - read a partition from its first record; nothing is put into it any more
 *   is_last(in): nobody reads it after this reader: its slots and its pages go back as the reader leaves them. It cannot seek
 *   reader(out): temp_store_close () closes it too
 */
void
temp_reader_open (TEMP_STORE * store, uint32_t part, bool is_last, TEMP_READER * reader)
{
  assert (part < store->part_cnt && store->readers != reader);	/* an open one is closed first */
  memset (reader, 0, sizeof (*reader));
  reader->store = store;
  reader->part = part;
  reader->is_last = is_last;
  VPID_SET_NULL (&reader->known_vpid);
  reader->next = store->readers;
  store->readers = reader;
}

/* a last reader takes the oldest cluster or slot away */
static int
ts_load_and_take (THREAD_ENTRY * thread_p, TEMP_READER * reader, TEMP_STORE_PART * part)
{
  TS_PAGE_HEAD head;
  int error;

  if (reader->slot != NULL)
    {
      ts_drop_slot (reader->store, reader->slot);
      reader->slot = NULL;
    }
  if (part->cluster_cnt > 0)
    {
      error = ts_read_cluster (thread_p, reader, part->first_vpid, &head);
      if (error != NO_ERROR)
	{
	  return error;
	}
      part->first_vpid = head.next_cluster;
      part->cluster_cnt--;
      if (part->cluster_cnt == 0)
	{
	  /* the place of a cluster that does not come */
	  ts_give_page (reader->store, &part->next_vpid);
	  VPID_SET_NULL (&part->next_vpid);
	}
      reader->is_loaded = true;
    }
  else if (part->first != NULL)
    {
      reader->slot = ts_unlink_first (part);
      reader->bytes = ts_slot_bytes (reader->slot);
      reader->used = reader->slot->used;
      reader->is_loaded = true;
    }
  return NO_ERROR;
}

/* the cluster or the slot that the reader is at; it stays not loaded at the end of the partition */
static int
ts_load (THREAD_ENTRY * thread_p, TEMP_READER * reader, const TEMP_STORE_PART * part)
{
  TS_PAGE_HEAD head;
  uint32_t i;
  int error;

  if (reader->cluster >= part->cluster_cnt)
    {
      const uint32_t nth = reader->cluster - part->cluster_cnt;

      if (nth >= part->slot_cnt)
	{
	  return NO_ERROR;
	}
      reader->slot = part->first;
      for (i = 0; i < nth; i++)
	{
	  reader->slot = reader->slot->next;
	}
      reader->bytes = ts_slot_bytes (reader->slot);
      reader->used = reader->slot->used;
      reader->is_loaded = reader->is_in_memory = true;
      reader->write_cnt = reader->store->write_cnt;
      reader->known_cluster = part->cluster_cnt;	/* the oldest slot will go there */
      reader->known_vpid = part->next_vpid;
      return NO_ERROR;
    }

  if (VPID_ISNULL (&reader->known_vpid) || reader->known_cluster > reader->cluster)
    {
      reader->known_cluster = 0;
      reader->known_vpid = part->first_vpid;
    }
  while (true)
    {
      error = ts_read_cluster (thread_p, reader, reader->known_vpid, &head);
      if (error != NO_ERROR)
	{
	  return error;
	}
      if (reader->known_cluster == reader->cluster)
	{
	  break;
	}
      reader->known_cluster++;
      reader->known_vpid = head.next_cluster;
    }
  reader->next_vpid = head.next_cluster;
  reader->is_loaded = true;
  reader->is_in_memory = false;
  return NO_ERROR;
}

/* to the next cluster or slot, which is loaded already when it is a slot */
static void
ts_leave (TEMP_READER * reader)
{
  reader->is_loaded = false;
  reader->offset = 0;
  if (reader->is_last)
    {
      return;
    }
  reader->cluster++;
  if (!reader->is_in_memory)
    {
      reader->known_cluster = reader->cluster;
      reader->known_vpid = reader->next_vpid;
    }
  else if (reader->slot->next != NULL)
    {
      reader->slot = reader->slot->next;
      reader->bytes = ts_slot_bytes (reader->slot);
      reader->used = reader->slot->used;
      reader->is_loaded = true;
    }
}

/*
 * temp_reader_next () - the next records
 *   return: NO_ERROR, or the error of a read
 *   records(out): room for max_cnt; where they are, see the head of temp_store.h
 *   cnt(out): 1 to max_cnt, 0 at the end of the partition. Not max_cnt: a cluster ends
 */
int
temp_reader_next (THREAD_ENTRY * thread_p, TEMP_READER * reader, const char **records, uint32_t max_cnt, uint32_t * cnt)
{
  TEMP_STORE_PART *const part = &reader->store->parts[reader->part];
  uint32_t n = 0, offset;
  int error;

  *cnt = 0;
  if (!reader->is_last && reader->is_loaded && reader->is_in_memory && reader->write_cnt != reader->store->write_cnt)
    {
      reader->is_loaded = false;	/* its slot may be on disk now */
    }
  while (!reader->is_loaded || reader->offset == reader->used)
    {
      if (reader->is_loaded)
	{
	  ts_leave (reader);
	  continue;
	}
      error = reader->is_last ? ts_load_and_take (thread_p, reader, part) : ts_load (thread_p, reader, part);
      if (error != NO_ERROR || !reader->is_loaded)
	{
	  return error;
	}
    }

  for (offset = reader->offset; n < max_cnt && offset < reader->used; n++)
    {
      records[n] = reader->bytes + offset;
      offset += row_record_length (records[n]);
    }
  assert (offset <= reader->used);
  reader->offset = offset;
  *cnt = n;
  return NO_ERROR;
}

/*
 * temp_reader_tell () - the place of the next record
 */
void
temp_reader_tell (const TEMP_READER * reader, TEMP_READER_POS * pos)
{
  assert (!reader->is_last);
  pos->cluster = reader->cluster;
  pos->offset = reader->offset;
  pos->known_cluster = reader->known_cluster;
  pos->known_vpid = reader->known_vpid;
}

/*
 * temp_reader_seek () - go to a place that a reader of the same partition told
 */
void
temp_reader_seek (TEMP_READER * reader, const TEMP_READER_POS * pos)
{
  assert (!reader->is_last);
  if (reader->cluster != pos->cluster)
    {
      reader->is_loaded = false;
      reader->cluster = pos->cluster;
      reader->known_cluster = pos->known_cluster;
      reader->known_vpid = pos->known_vpid;
    }
  reader->offset = pos->offset;
}

void
temp_reader_close (TEMP_READER * reader)
{
  TEMP_STORE *const store = reader->store;
  TEMP_READER **link;

  if (store == NULL)
    {
      return;
    }
  for (link = &store->readers; *link != reader; link = &(*link)->next)
    {
      assert (*link != NULL);
    }
  *link = reader->next;
  if (reader->is_last && reader->slot != NULL)
    {
      ts_drop_slot (store, reader->slot);
    }
  ts_free (store, reader->buffer, reader->buffer_bytes);
  memset (reader, 0, sizeof (*reader));
}
