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
 * rowset.c - the layout of a rowset in its segment, its reset and its arena (CBRD-28929)
 */

#include "rowset.h"

#include "dbtype.h"
#include "error_manager.h"
#include "object_primitive.h"
#include "object_representation.h"
#include "rowset_numeric.h"
#include "runtime_memory.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define ROWSET_ARENA_MIN_CHUNK  16384U	/* an overflow chunk holds at least this, so small values share one */

#define ROWSET_ALIGN_UP(off, align) (((off) + (align) - 1) & ~(uint64_t) ((align) - 1))

/* an overflow chunk of an arena; its bytes follow the header, which keeps them ROWSET_VALUE_ALIGN aligned */
struct rowset_arena_chunk
{
  ROWSET_ARENA_CHUNK *next;
  size_t cap;
  size_t pos;
};

/*
 * rowset_col_fmt_of_type () - the format of a column of a type
 *   return: ROWSET_COL_FMT
 *   type_id(in): DB_TYPE
 *   elem_size(out): the bytes of one element of the column's data
 *
 * See rowset.h.
 */
ROWSET_COL_FMT
rowset_col_fmt_of_type (int type_id, uint16_t * elem_size)
{
  switch (type_id)
    {
    case DB_TYPE_SHORT:
      *elem_size = sizeof (short);
      return RCOL_FMT_FIXED;
    case DB_TYPE_INTEGER:
      *elem_size = sizeof (int);
      return RCOL_FMT_FIXED;
    case DB_TYPE_BIGINT:
      *elem_size = sizeof (DB_BIGINT);
      return RCOL_FMT_FIXED;
    case DB_TYPE_FLOAT:
      *elem_size = sizeof (float);
      return RCOL_FMT_FIXED;
    case DB_TYPE_DOUBLE:
      *elem_size = sizeof (double);
      return RCOL_FMT_FIXED;
    case DB_TYPE_DATE:
      *elem_size = sizeof (DB_DATE);
      return RCOL_FMT_FIXED;
    case DB_TYPE_TIME:
      *elem_size = sizeof (DB_TIME);
      return RCOL_FMT_FIXED;
    case DB_TYPE_TIMESTAMP:
    case DB_TYPE_TIMESTAMPLTZ:
      *elem_size = sizeof (DB_UTIME);
      return RCOL_FMT_FIXED;
    case DB_TYPE_DATETIME:
    case DB_TYPE_DATETIMELTZ:
      *elem_size = sizeof (DB_DATETIME);
      return RCOL_FMT_FIXED;
    case DB_TYPE_TIMESTAMPTZ:
      *elem_size = sizeof (DB_TIMESTAMPTZ);
      return RCOL_FMT_FIXED;
    case DB_TYPE_DATETIMETZ:
      *elem_size = sizeof (DB_DATETIMETZ);
      return RCOL_FMT_FIXED;
    case DB_TYPE_MONETARY:
      *elem_size = sizeof (DB_MONETARY);
      return RCOL_FMT_FIXED;
    case DB_TYPE_OID:
      *elem_size = sizeof (OID);
      return RCOL_FMT_FIXED;
    case DB_TYPE_ENUMERATION:
      *elem_size = sizeof (unsigned short);
      return RCOL_FMT_FIXED;
    case DB_TYPE_NULL:
      *elem_size = 0;
      return RCOL_FMT_FIXED;
    case DB_TYPE_NUMERIC:
    case DB_TYPE_BIT:
    case DB_TYPE_VARBIT:
    case DB_TYPE_JSON:
    case DB_TYPE_CHAR:
    case DB_TYPE_VARCHAR:
    case DB_TYPE_NCHAR_DEPRECATED:
    case DB_TYPE_VARNCHAR_DEPRECATED:
      *elem_size = sizeof (ROWSET_SLICE);
      return RCOL_FMT_SLICE;
    case ROWSET_TYPE_NUMBERS:
      *elem_size = ROWSET_NUM_VALUE + sizeof (int16_t);
      return RCOL_FMT_NUMBERS;
    default:
      *elem_size = sizeof (DB_VALUE);
      return RCOL_FMT_DBVAL;
    }
}

/* the bytes rowset_pack_dbval () writes for a value of a SLICE column that is not NULL */
uint32_t
rowset_packed_size (const DB_VALUE * value)
{
  const DB_TYPE type = DB_VALUE_DOMAIN_TYPE (value);

  switch (type)
    {
    case DB_TYPE_NUMERIC:
      return (uint32_t) pr_type_from_id (type)->get_index_size_of_value (value);
    case DB_TYPE_JSON:
      return (uint32_t) pr_type_from_id (type)->get_disk_size_of_value (value);
    default:
      return (uint32_t) db_get_string_size (value);	/* a string, and the bytes of a BIT */
    }
}

/*
 * rowset_pack_dbval () - the form a SLICE column has a value in
 *   return: NO_ERROR or ER_code
 *   bytes(out), size(in): rowset_packed_size () bytes at ROWSET_VALUE_ALIGN
 */
int
rowset_pack_dbval (const DB_VALUE * value, char *bytes, uint32_t size, ROWSET_SLICE * slice)
{
  const DB_TYPE type = DB_VALUE_DOMAIN_TYPE (value);
  int error = NO_ERROR, bits = 0;
  OR_BUF buf;

  slice->ptr = bytes;
  slice->len = size;
  slice->flags = 0;
  or_init (&buf, bytes, (int) size);
  switch (type)
    {
    case DB_TYPE_NUMERIC:
      error = pr_type_from_id (type)->index_writeval (&buf, (DB_VALUE *) value);
      break;
    case DB_TYPE_JSON:
      error = pr_type_from_id (type)->data_writeval (&buf, (DB_VALUE *) value);
      break;
    case DB_TYPE_BIT:
    case DB_TYPE_VARBIT:
      memcpy (bytes, db_get_bit (value, &bits), size);
      slice->len = (uint32_t) bits;
      break;
    default:
      if (value->data.ch.info.is_max_string)
	{
	  slice->flags = RCOL_SLICE_MAX;
	  slice->len = 0;
	}
      else if (size > 0)
	{
	  memcpy (bytes, db_get_string (value), size);
	}
      break;
    }
  return error;
}

/*
 * rowset_desc_has_values () - whether a rowset of desc can hold values its reset must give back: a SLICE or DBVAL
 *			       column of its own, or deferred columns (their tuples may be copied into the arena)
 */
bool
rowset_desc_has_values (const ROWSET_DESC * desc)
{
  const ROWSET_COL_DESC *cdesc = rowset_desc_cols (desc);
  uint16_t elem_size;
  ROWSET_COL_FMT fmt;
  uint32_t i;

  if (desc->du_start < desc->du_end)
    {
      return true;
    }
  for (i = 0; i < desc->col_cnt; i++)
    {
      fmt = rowset_col_fmt_of_type (cdesc[i].type_id, &elem_size);
      if (!(cdesc[i].flags & RCOL_FLAG_SHARED) && (fmt == RCOL_FMT_SLICE || fmt == RCOL_FMT_DBVAL))
	{
	  return true;
	}
    }
  return false;
}

/*
 * rowset_layout () - lay a rowset out at base, or only measure it
 *   return: the bytes the rowset takes, a multiple of ROWSET_ARRAY_ALIGN
 *   desc(in): a description xasl_plan_validate () accepted, or that it is checking
 *   base(in): a zeroed, ROWSET_ARRAY_ALIGN aligned place of at least that many bytes, or NULL to only measure
 *
 * The rowset, its column table, its own columns, the deferred region's arrays, each own column's NULL bits and data, and
 * the arena slab, in that order. A shared column takes only its place in the column table, which is left NULL here:
 * qexec_ctx_init () points it at the owner's column. The validator and qexec_ctx_init () both call this, so the size the
 * one checks is the size the other lays out.
 */
uint64_t
rowset_layout (const ROWSET_DESC * desc, char *base)
{
  const ROWSET_COL_DESC *cdesc = rowset_desc_cols (desc);
  ROWSET *rs = (ROWSET *) base;
  ROWSET_COL *col = NULL;
  const uint64_t null_bytes = (uint64_t) (desc->cap + 63U) / 64U * sizeof (uint64_t);
  uint64_t off;
  uint16_t elem_size;
  uint32_t i, r;

  off = ROWSET_ALIGN_UP (sizeof (ROWSET), sizeof (void *));
  if (base != NULL)
    {
      rs->cols = (ROWSET_COL **) (base + off);
      rs->col_cnt = desc->col_cnt;
      rs->cap = desc->cap;
    }
  off += (uint64_t) desc->col_cnt * sizeof (ROWSET_COL *);
  for (i = 0; i < desc->col_cnt; i++)
    {
      if (!(cdesc[i].flags & RCOL_FLAG_SHARED))
	{
	  if (base != NULL)
	    {
	      rs->cols[i] = (ROWSET_COL *) (base + off);
	      rs->cols[i]->owner = rs;
	      rs->cols[i]->pos = (uint16_t) i;
	    }
	  off += sizeof (ROWSET_COL);
	}
    }

  if (desc->du_start < desc->du_end)
    {
      off = ROWSET_ALIGN_UP (off, sizeof (void *));
      if (base != NULL)
	{
	  rs->delay = (ROWSET_DELAY_CTX *) (base + off);
	  rs->delay->tuples = (const char **) (base + off + sizeof (ROWSET_DELAY_CTX));
	  rs->delay->next_off = (uint32_t *) (rs->delay->tuples + desc->cap);
	  rs->delay->du_start = desc->du_start;
	  rs->delay->du_end = desc->du_end;
	  rs->delay->expanded_up_to = desc->du_start;
	}
      off += sizeof (ROWSET_DELAY_CTX) + (uint64_t) desc->cap * (sizeof (const char *) + sizeof (uint32_t));
    }

  for (i = 0; i < desc->col_cnt; i++)
    {
      const ROWSET_COL_FMT fmt = rowset_col_fmt_of_type (cdesc[i].type_id, &elem_size);

      if (cdesc[i].flags & RCOL_FLAG_SHARED)
	{
	  continue;
	}
      off = ROWSET_ALIGN_UP (off, sizeof (uint64_t));
      if (base != NULL)
	{
	  col = rs->cols[i];
	  col->fmt = (uint8_t) fmt;
	  col->type_id = cdesc[i].type_id;
	  col->elem_size = elem_size;
	  col->flags = cdesc[i].flags;
	  col->null_bits = (uint64_t *) (base + off);
	}
      off = ROWSET_ALIGN_UP (off + null_bytes, ROWSET_ARRAY_ALIGN);
      if (base != NULL)
	{
	  col->data = base + off;
	  if (fmt == RCOL_FMT_DBVAL)
	    {
	      /* a DBVAL cell is always a valid value: NULL until a batch fills it, NULL again after the reset */
	      for (r = 0; r < desc->cap; r++)
		{
		  db_make_null ((DB_VALUE *) col->data + r);
		}
	    }
	  else if (fmt == RCOL_FMT_NUMBERS)
	    {
	      ((ROWSET_NUM *) col->data)->cap = desc->cap;
	    }
	}
      off += fmt == RCOL_FMT_NUMBERS ? ROWSET_NUM_HEAD : 0;
      off += (uint64_t) desc->cap * elem_size;
    }

  off = ROWSET_ALIGN_UP (off, ROWSET_ARRAY_ALIGN);
  if (base != NULL)
    {
      rs->arena.base = base + off;
      rs->arena.cap = desc->arena_bytes;
      rs->arena.pos = 0;
      rs->arena.overflow = NULL;
      rs->arena.heap_id = NULL;
      rs->has_values = rowset_desc_has_values (desc);
      rs->cnt = 0;
    }
  off += desc->arena_bytes;
  return ROWSET_ALIGN_UP (off, ROWSET_ARRAY_ALIGN);
}

/*
 * rowset_reset () - empty a rowset before the next batch, or at the end of an execution
 *   rs(in):
 *
 * Clears the DBVAL cells the last batch filled and frees the arena's overflow chunks; the thread that filled the
 * batch calls it, since a DBVAL cell may own memory of that thread's private heap. A shared column is its owner's to
 * clear.
 */
void
rowset_reset (ROWSET * rs)
{
  ROWSET_COL *col;
  DB_VALUE *cell;
  uint32_t i, r, cells;

  if (rs->has_values)
    {
      for (i = 0; i < rs->col_cnt; i++)
	{
	  col = rs->cols[i];
	  if (col->fmt != RCOL_FMT_DBVAL || col->owner != rs)
	    {
	      continue;
	    }
	  cells = (col->flags & RCOL_FLAG_CONST) ? (rs->cnt > 0) : rs->cnt;
	  for (r = 0; r < cells; r++)
	    {
	      cell = (DB_VALUE *) col->data + r;
	      if (cell->need_clear || !TP_IS_SET_TYPE (DB_VALUE_DOMAIN_TYPE (cell)))	/* rowset.h */
		{
		  (void) pr_clear_value (cell);
		}
	      db_make_null (cell);
	    }
	}
      rowset_arena_reset (&rs->arena);
      if (rs->delay != NULL)
	{
	  rs->delay->expanded_up_to = rs->delay->du_start;
	}
    }
  rs->cnt = 0;
  rs->cur_row = 0;
  rowset_mask_fill (rs);
}

/*
 * rowset_arena_alloc_overflow () - the slow path of rowset_arena_alloc (): a value the slab cannot hold
 *   return: len bytes, or NULL with ER_OUT_OF_VIRTUAL_MEMORY set
 *
 * A chunk is from the heap of the execution, which any thread of the query may free (qexec_ctx.h).
 */
void *
rowset_arena_alloc_overflow (ROWSET_ARENA * arena, size_t len)
{
  ROWSET_ARENA_CHUNK *chunk = arena->overflow;
  size_t chunk_cap;
  char *bytes;

  if (chunk != NULL && chunk->pos + len <= chunk->cap)
    {
      bytes = (char *) (chunk + 1) + chunk->pos;
      chunk->pos = ROWSET_ALIGN_UP (chunk->pos + len, ROWSET_VALUE_ALIGN);
      return bytes;
    }

  chunk_cap = MAX (len, MAX (arena->cap, ROWSET_ARENA_MIN_CHUNK));
  chunk = (ROWSET_ARENA_CHUNK *) rtmem_alloc (*arena->heap_id, sizeof (ROWSET_ARENA_CHUNK) + chunk_cap);
  if (chunk == NULL)
    {
      return NULL;		/* the error is set, also when the limit of the server refused it */
    }
  chunk->next = arena->overflow;
  chunk->cap = chunk_cap;
  chunk->pos = ROWSET_ALIGN_UP (len, ROWSET_VALUE_ALIGN);
  arena->overflow = chunk;
  return chunk + 1;
}

/*
 * rowset_arena_reset () - give back every value of the batch: the slab from its start, the overflow chunks freed
 */
void
rowset_arena_reset (ROWSET_ARENA * arena)
{
  ROWSET_ARENA_CHUNK *chunk, *next;

  for (chunk = arena->overflow; chunk != NULL; chunk = next)
    {
      next = chunk->next;
      (void) rtmem_free (*arena->heap_id, chunk);
    }
  arena->overflow = NULL;
#if !defined (NDEBUG)
  if (arena->pos > 0)
    {
      memset (arena->base, 0xDB, MIN (arena->pos, arena->cap));	/* rowset.h: a pointer that outlived its owner shows */
    }
#endif
  arena->pos = 0;
}
