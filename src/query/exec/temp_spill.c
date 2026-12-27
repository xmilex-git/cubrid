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
 * temp_spill.c - the rows a blocking operator moves out of memory, in partitions it writes and reads back in order
 *		  (CBRD-28929)
 */

#include "temp_spill.h"

#include <assert.h>
#include <string.h>

#include "error_manager.h"
#include "exec_test_hooks.h"
#include "list_file.h"
#include "qfile_tuple_layout.h"
#include "qexec_trace.h"
#include "query_manager.h"
#include "rowset.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define TEMP_SPILL_TUPLE_ALIGN 8	/* a tuple of a read batch starts at a multiple of it in the read buffer */

struct temp_spill_part
{
  QFILE_LIST_ID *list;		/* NULL until the first row is written */
  QFILE_LIST_SCAN_ID scan;	/* open from the first read or seek on */
  bool reading;
  uint64_t rows_read;		/* the rows before the scan's place */
};

static void temp_spill_add_held (TEMP_SPILL * spill, size_t bytes);
static int temp_spill_error (void);
static int temp_spill_begin_write (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id,
				   QFILE_LIST_ID ** list);
static int temp_spill_begin_read (THREAD_ENTRY * thread_p, TEMP_SPILL_PART * part);
static int temp_spill_reserve_read_buf (TEMP_SPILL * spill, size_t bytes);

static void
temp_spill_add_held (TEMP_SPILL * spill, size_t bytes)
{
  spill->held_bytes += bytes;
  (void) workmem_area_add_used (spill->area, (int64_t) bytes);	/* the operator looks at its share, not the spill */
}

/* the error a list file call that failed set; some of their failures set none */
static int
temp_spill_error (void)
{
  int error = er_errid ();

  if (error == NO_ERROR)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
      error = ER_GENERIC_ERROR;
    }
  return error;
}

/*
 * temp_spill_open () - make a spill of part_cnt empty partitions
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 *   spill(out):
 *   query_id(in): the query whose temp files the partitions are
 *   heap_id(in): the heap of the execution
 *   type_list(in): the columns of every partition; the caller keeps it until temp_spill_destroy ()
 *   part_cnt(in): 1 or more
 *   area(in): the operator's work area, which reports what the spill holds in memory; NULL for none. The operator
 *	       releases it after temp_spill_destroy ()
 */
int
temp_spill_open (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, QUERY_ID query_id, HL_HEAPID heap_id,
		 QFILE_TUPLE_VALUE_TYPE_LIST * type_list, uint32_t part_cnt, workmem_area_t * area)
{
  const size_t bytes = part_cnt * sizeof (TEMP_SPILL_PART) + type_list->type_cnt * sizeof (DB_VALUE)
    + ROWSET_MAX_CAP * sizeof (const char *);
  QEXEC_NODE_STATS *node;
  char *block;

  assert (part_cnt > 0 && type_list->type_cnt > 0);
  assert (area == NULL || area->backed_by_heap);	/* the heap has counted these bytes */
  memset (spill, 0, sizeof (*spill));

  block = (char *) rtmem_alloc (heap_id, bytes);
  if (block == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;	/* set by the heap */
    }
  memset (block, 0, bytes);
  spill->parts = (TEMP_SPILL_PART *) block;
  spill->row_vals = (DB_VALUE *) (block + part_cnt * sizeof (TEMP_SPILL_PART));
  spill->batch_tuples = (const char **) (spill->row_vals + type_list->type_cnt);
  spill->part_cnt = part_cnt;
  spill->query_id = query_id;
  spill->type_list = type_list;
  spill->area = area;
  spill->heap_id = heap_id;
  node = qexec_trace_running (thread_p);
  spill->trace_temp_bytes = node != NULL ? &node->temp_bytes : NULL;
  temp_spill_add_held (spill, bytes);
  return NO_ERROR;
}

/* opens a partition's list file at its first row, takes its last page back after that */
static int
temp_spill_begin_write (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id, QFILE_LIST_ID ** list)
{
  TEMP_SPILL_PART *part = &spill->parts[part_id];

  assert (part_id < spill->part_cnt && !part->reading);
  WORKMEM_PAY_GROWTH_DEBT (thread_p);
  if (part->list == NULL)
    {
      part->list = qfile_open_list (thread_p, spill->type_list, NULL, spill->query_id, QFILE_FLAG_ALL, NULL);
      if (part->list == NULL)
	{
	  return temp_spill_error ();
	}
      temp_spill_add_held (spill, (size_t) part->list->tfile_vfid->membuf_npages * DB_PAGESIZE);
    }
  else if (qfile_reopen_list_as_append_mode (thread_p, part->list) != NO_ERROR)
    {
      return temp_spill_error ();
    }
  *list = part->list;
  return NO_ERROR;
}

/*
 * temp_spill_write_rowset () - append the active rows of rs to a partition
 *   return: NO_ERROR or the error of the write; after an error the spill is only destroyed
 *   rs(in): every column ready, with the partition's types
 *
 * shortcut: a row is packed through a DB_VALUE per cell by the list file's assembler; a column-wise packer comes with
 * the first operator whose spill a measurement shows bound by this loop (RS_SORT, CBRD-28941).
 */
int
temp_spill_write_rowset (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id, const ROWSET * rs)
{
  const int n = spill->type_list->type_cnt;
  QFILE_LIST_ID *list;
  QFILE_TUPLE_COL_SRC *src;
  uint32_t row;
  int c, error;

  assert (rs->col_cnt == (uint32_t) n);
  if (rs->mask.active_cnt == 0)
    {
      return NO_ERROR;
    }
  error = temp_spill_begin_write (thread_p, spill, part_id, &list);
  if (error != NO_ERROR)
    {
      return error;
    }

  src = qfile_tpl_descr_col_src (&list->tpl_descr, n);
  if (src == NULL)
    {
      error = temp_spill_error ();
      goto end;
    }
  for (row = 0; row < rs->cnt; row++)
    {
      if (!rowset_row_active (rs, row))
	{
	  continue;
	}
      for (c = 0; c < n; c++)
	{
	  const ROWSET_COL *const col = rs->cols[c];

	  if (col->type_id == DB_TYPE_NUMERIC || col->type_id == DB_TYPE_JSON)
	    {
	      /* the slice is what the list file has */
	      const ROWSET_SLICE *const slice = rowset_is_null (col, row) ? NULL : rowset_slice (col, row);

	      qfile_col_src_set_raw (&src[c], slice != NULL ? slice->ptr : NULL, slice != NULL ? (int) slice->len : 0,
				     slice == NULL);
	      continue;
	    }
	  error = rowset_get_dbval (rs, (uint32_t) c, row, &spill->row_vals[c]);
	  if (error != NO_ERROR)
	    {
	      goto end;
	    }
	  qfile_col_src_set_value (&src[c], &spill->row_vals[c]);
	}
      if (EXEC_TEST_FAIL (EXEC_TEST_FAIL_SPILL_WRITE))
	{
	  error = ER_GENERIC_ERROR;
	  goto end;
	}
      error = qfile_add_col_src_tuple_to_list (thread_p, list, n);
      if (error != NO_ERROR)
	{
	  error = temp_spill_error ();
	  goto end;
	}
    }

end:
  qfile_close_list (thread_p, list);
  return error;
}

/*
 * temp_spill_write_raw_tuples () - append tuples in the partition's list file format, byte for byte
 *   return: NO_ERROR or the error of the write; after an error the spill is only destroyed
 */
int
temp_spill_write_raw_tuples (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id, const QFILE_TUPLE * tuples,
			     uint32_t tuple_cnt)
{
  QFILE_LIST_ID *list;
  uint32_t i;
  int error;

  if (tuple_cnt == 0)
    {
      return NO_ERROR;
    }
  error = temp_spill_begin_write (thread_p, spill, part_id, &list);
  if (error != NO_ERROR)
    {
      return error;
    }
  for (i = 0; i < tuple_cnt; i++)
    {
      if (EXEC_TEST_FAIL (EXEC_TEST_FAIL_SPILL_WRITE))
	{
	  error = ER_GENERIC_ERROR;
	  break;
	}
      if (qfile_add_tuple_to_list (thread_p, list, tuples[i]) != NO_ERROR)
	{
	  error = temp_spill_error ();
	  break;
	}
    }
  qfile_close_list (thread_p, list);
  return error;
}

/* the first read or seek of a partition ends its writing and opens its scan */
static int
temp_spill_begin_read (THREAD_ENTRY * thread_p, TEMP_SPILL_PART * part)
{
  if (part->reading)
    {
      return NO_ERROR;
    }
  if (qfile_open_list_scan (part->list, &part->scan) != NO_ERROR)
    {
      return temp_spill_error ();
    }
  part->reading = true;
  part->rows_read = 0;
  return NO_ERROR;
}

static int
temp_spill_reserve_read_buf (TEMP_SPILL * spill, size_t bytes)
{
  size_t cap;
  char *buf;

  if (bytes <= spill->read_buf_cap)
    {
      return NO_ERROR;
    }
  cap = MAX (bytes, MAX ((size_t) DB_PAGESIZE, 2 * spill->read_buf_cap));
  buf = (char *) rtmem_realloc (spill->heap_id, spill->read_buf, cap);
  if (buf == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  temp_spill_add_held (spill, cap - spill->read_buf_cap);
  spill->read_buf = buf;
  spill->read_buf_cap = cap;
  return NO_ERROR;
}

/*
 * temp_spill_read_rowset () - the next rows of a partition, into rs
 *   return: NO_ERROR, or the error of the read
 *   rs(out): 1 to max_rows rows, none at the end of the partition; valid until the spill's next call
 *   max_rows(in): 1 to rs->cap
 */
int
temp_spill_read_rowset (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, uint32_t part_id, ROWSET * rs, uint32_t max_rows)
{
  TEMP_SPILL_PART *part = &spill->parts[part_id];
  QFILE_TUPLE_RECORD tuple = QFILE_TUPLE_RECORD_INITIALIZER;
  ROWSET_INPUT in;
  size_t used = 0, len;
  uint32_t cnt = 0, i;
  SCAN_CODE code;
  int error = NO_ERROR;

  assert (part_id < spill->part_cnt && max_rows >= 1 && max_rows <= rs->cap);
  rowset_reset (rs);
  if (part->list == NULL)
    {
      return NO_ERROR;
    }
  error = temp_spill_begin_read (thread_p, part);
  if (error != NO_ERROR)
    {
      return error;
    }
  if (part->scan.position == S_ON && part->scan.curr_pgptr == NULL
      && qfile_start_scan_fix (thread_p, &part->scan) != NO_ERROR)
    {
      return temp_spill_error ();
    }

  /* each tuple is copied out of its page (a tuple longer than a page out of the scan's own buffer), so the scan's
   * page is let go before the call returns */
  while (cnt < max_rows)
    {
      if (EXEC_TEST_FAIL (EXEC_TEST_FAIL_SPILL_READ))
	{
	  error = ER_GENERIC_ERROR;
	  break;
	}
      code = qfile_scan_list_next (thread_p, &part->scan, &tuple, PEEK);
      if (code == S_END)
	{
	  break;
	}
      if (code != S_SUCCESS)
	{
	  error = temp_spill_error ();
	  break;
	}
      len = QFILE_GET_TUPLE_LENGTH (tuple.tpl);
      error = temp_spill_reserve_read_buf (spill, used + len);
      if (error != NO_ERROR)
	{
	  break;
	}
      memcpy (spill->read_buf + used, tuple.tpl, len);
      /* an offset until the buffer stops moving */
      spill->batch_tuples[cnt++] = (const char *) (uintptr_t) used;
      used = DB_ALIGN (used + len, (size_t) TEMP_SPILL_TUPLE_ALIGN);
    }
  if (part->scan.position == S_ON)
    {
      qfile_end_scan_fix (thread_p, &part->scan);
    }
  part->rows_read += cnt;
  if (error != NO_ERROR || cnt == 0)
    {
      return error;
    }

  for (i = 0; i < cnt; i++)
    {
      spill->batch_tuples[i] = spill->read_buf + (uintptr_t) spill->batch_tuples[i];
    }
  in.layout = &part->scan.list_id.type_list;
  in.tuples = spill->batch_tuples;
  in.tuple_cnt = cnt;
  in.stable_lo = spill->read_buf;
  in.stable_hi = spill->read_buf + used;
  return rowset_unpack (rs, &in, 0);
}

/*
 * temp_spill_tell () - the place after the last row read from a partition; before its first row when none was read
 */
void
temp_spill_tell (const TEMP_SPILL * spill, uint32_t part_id, TEMP_SPILL_POS * pos)
{
  const TEMP_SPILL_PART *part = &spill->parts[part_id];

  assert (part_id < spill->part_cnt);
  memset (pos, 0, sizeof (*pos));
  pos->part_id = part_id;
  pos->row_ordinal = part->rows_read;
  if (!part->reading)
    {
      pos->scan_position = S_BEFORE;
      VPID_SET_NULL (&pos->vpid);
      return;
    }
  pos->scan_position = part->scan.position;
  pos->vpid = part->scan.curr_vpid;
  pos->page_offset = part->scan.curr_offset;
  pos->tplno = part->scan.curr_tplno;
}

/*
 * temp_spill_seek () - go back (or forward) to a place temp_spill_tell () gave for the same partition
 *   return: NO_ERROR, or the error of the page fix
 */
int
temp_spill_seek (THREAD_ENTRY * thread_p, TEMP_SPILL * spill, const TEMP_SPILL_POS * pos)
{
  TEMP_SPILL_PART *part = &spill->parts[pos->part_id];
  QFILE_TUPLE_RECORD tuple = QFILE_TUPLE_RECORD_INITIALIZER;
  QFILE_TUPLE_POSITION place;
  int error;

  assert (pos->part_id < spill->part_cnt);
  if (part->list == NULL)
    {
      return NO_ERROR;
    }
  error = temp_spill_begin_read (thread_p, part);
  if (error != NO_ERROR)
    {
      return error;
    }
  /* the jump compares the target page with the scan's own, which must be fixed for that */
  if (part->scan.position == S_ON && part->scan.curr_pgptr == NULL
      && qfile_start_scan_fix (thread_p, &part->scan) != NO_ERROR)
    {
      return temp_spill_error ();
    }

  place.status = S_STARTED;
  place.position = (SCAN_POSITION) pos->scan_position;
  place.vpid = pos->vpid;
  place.offset = pos->page_offset;
  place.tpl = NULL;
  place.tplno = pos->tplno;
  error = qfile_jump_scan_tuple_position (thread_p, &part->scan, &place, &tuple, PEEK) == S_ERROR
    ? temp_spill_error () : NO_ERROR;
  if (part->scan.position == S_ON)
    {
      qfile_end_scan_fix (thread_p, &part->scan);
    }
  part->rows_read = pos->row_ordinal;
  return error;
}

/*
 * temp_spill_part_rows () - the rows written to a partition
 */
uint64_t
temp_spill_part_rows (const TEMP_SPILL * spill, uint32_t part_id)
{
  const QFILE_LIST_ID *list = spill->parts[part_id].list;

  return list != NULL ? (uint64_t) list->tuple_cnt : 0;
}

/*
 * temp_spill_destroy () - give back every partition, its pages and its temp file, and the spill's memory; a spill
 *			   never opened or already destroyed is left as it is
 */
void
temp_spill_destroy (THREAD_ENTRY * thread_p, TEMP_SPILL * spill)
{
  TEMP_SPILL_PART *part;
  uint32_t i;

  if (spill->parts == NULL)
    {
      return;
    }
  for (i = 0; i < spill->part_cnt; i++)
    {
      part = &spill->parts[i];
      if (part->reading)
	{
	  qfile_close_scan (thread_p, &part->scan);
	}
      if (part->list != NULL)
	{
	  if (spill->trace_temp_bytes != NULL && part->list->page_cnt > part->list->tfile_vfid->membuf_npages)
	    {
	      *spill->trace_temp_bytes += (uint64_t) (part->list->page_cnt - part->list->tfile_vfid->membuf_npages)
		* DB_PAGESIZE;
	    }
	  qfile_close_list (thread_p, part->list);
	  qfile_destroy_list (thread_p, part->list);
	  QFILE_FREE_AND_INIT_LIST_ID (part->list);
	}
    }
  (void) rtmem_free (spill->heap_id, spill->read_buf);
  (void) rtmem_free (spill->heap_id, spill->parts);
  (void) workmem_area_add_used (spill->area, -(int64_t) spill->held_bytes);
  memset (spill, 0, sizeof (*spill));
}

#if defined (CUBRID_UNIT_TEST_ENABLED)
QFILE_LIST_ID *
bridge_temp_spill_part_list (const TEMP_SPILL * spill, uint32_t part_id)
{
  return spill->parts[part_id].list;
}
#endif /* CUBRID_UNIT_TEST_ENABLED */
