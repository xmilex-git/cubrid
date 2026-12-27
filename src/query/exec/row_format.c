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
 * row_format.c - a row of a batch as one record of bytes, and back (CBRD-28929)
 */

#include "row_format.h"

#include <assert.h>

#include "error_manager.h"
#include "memory_alloc.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* ANDed with a row it gives the row's cell */
static inline uint32_t
rf_cell_mask (const ROWSET_COL * col)
{
  return (col->flags & RCOL_FLAG_CONST) ? 0 : UINT32_MAX;
}

/* whether any cell of the batch is NULL */
static bool
rf_has_null (const ROWSET_COL * col)
{
  const uint32_t words = (col->flags & RCOL_FLAG_CONST) ? 1 : (col->owner->cnt + 63U) / 64U;
  uint64_t any = 0;
  uint32_t w;

  for (w = 0; w < words; w++)
    {
      any |= col->null_bits[w];
    }
  return any != 0;
}

static inline uint32_t
rf_bytes (const ROW_FORMAT_COL * c, uint32_t len)
{
  return c->is_bits ? (len + 7U) / 8U : len;
}

/* the place of the bytes of a slice that begins at `at` */
static inline uint32_t
rf_slice_start (const ROW_FORMAT_COL * c, uint32_t at, bool is_long)
{
  at += is_long ? 1U + (uint32_t) sizeof (uint32_t) : 1U;
  return c->is_aligned ? DB_ALIGN (at, 4U) : at;
}

static inline bool
rf_is_long (const ROWSET_SLICE * slice)
{
  return slice->len >= ROW_SLICE_LONG || slice->flags != 0;
}

/*
 * row_format_init () - settle where each column stands
 *   return: false when a column is kept as a DB_VALUE: it has no bytes to copy
 *   room(in): col_cnt of them, as long as the format lives
 *   cols(in): columns like those of the batches; only their format, their type and the size of their cells are read
 *   extra_bytes(in): a multiple of ROW_RECORD_ALIGN
 */
bool
row_format_init (ROW_FORMAT * format, ROW_FORMAT_COL * room, const ROWSET_COL * const *cols, uint32_t col_cnt,
		 bool has_hash, uint32_t extra_bytes)
{
  uint32_t c, at;

  assert (extra_bytes % ROW_RECORD_ALIGN == 0);
  format->cols = room;
  format->col_cnt = col_cnt;
  format->has_hash = has_hash;
  format->extra_offset = ROW_RECORD_HASH + (has_hash ? (uint32_t) sizeof (uint64_t) : 0);
  format->null_offset = format->extra_offset + extra_bytes;
  at = format->null_offset + (col_cnt + 7U) / 8U;
  for (c = 0; c < col_cnt; c++)
    {
      if (cols[c]->fmt != RCOL_FMT_FIXED && cols[c]->fmt != RCOL_FMT_SLICE)
	{
	  return false;
	}
      room[c].is_slice = cols[c]->fmt == RCOL_FMT_SLICE;
      room[c].is_bits = rowset_type_is_bits (cols[c]->type_id);
      room[c].is_aligned = cols[c]->type_id == DB_TYPE_JSON;
      room[c].size = room[c].is_slice ? 0 : (uint8_t) cols[c]->elem_size;
      room[c].offset = at;
      at += room[c].size;
    }
  format->slice_offset = at;
  return true;
}

/*
 * row_format_sizes () - the length of the record of each row
 *   return: NO_ERROR, or ER_OUT_OF_VIRTUAL_MEMORY for a row of 2 GB
 *   rows(in): cnt rows of the batch, whose columns are all ready
 *   length(out): length[i] of the record of rows[i]
 */
int
row_format_sizes (const ROW_FORMAT * format, const ROWSET_COL * const *cols, const uint16_t * rows, uint32_t cnt,
		  uint32_t * length)
{
  uint32_t c, i;

  for (i = 0; i < cnt; i++)
    {
      length[i] = format->slice_offset;
    }
  for (c = 0; c < format->col_cnt; c++)
    {
      const ROW_FORMAT_COL *const f = &format->cols[c];
      const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) cols[c]->data;
      const uint32_t mask = rf_cell_mask (cols[c]);

      assert (rowset_col_ready (cols[c]->owner, cols[c]->pos));
      if (!f->is_slice)
	{
	  continue;
	}
      for (i = 0; i < cnt; i++)
	{
	  const ROWSET_SLICE *const slice = &slices[rows[i] & mask];
	  uint64_t end;

	  if (rowset_is_null (cols[c], rows[i]))
	    {
	      continue;
	    }
	  assert (slice->flags == 0 || (slice->flags == RCOL_SLICE_MAX) == (slice->len == 0));
	  end = (uint64_t) rf_slice_start (f, length[i], rf_is_long (slice)) + rf_bytes (f, slice->len);
	  if (__builtin_expect (end > ROW_RECORD_MATCHED - 2 * ROW_RECORD_ALIGN, 0))
	    {
	      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, (size_t) end);
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  length[i] = (uint32_t) end;
	}
    }
  for (i = 0; i < cnt; i++)
    {
      length[i] = DB_ALIGN (length[i], ROW_RECORD_ALIGN);
    }
  return NO_ERROR;
}

/* *INDENT-OFF* */
template <uint32_t SIZE>
static void
rf_put_cells (const char *cells, uint32_t mask, const uint16_t *rows, uint32_t cnt, uint32_t offset, char *const *records)
{
  uint32_t i;

  for (i = 0; i < cnt; i++)
    {
      memcpy (records[i] + offset, cells + (size_t) (rows[i] & mask) * SIZE, SIZE);
    }
}

template <uint32_t SIZE>
static void
rf_get_cells (const char *const *records, uint32_t cnt, uint32_t offset, char *cells)
{
  uint32_t i;

  for (i = 0; i < cnt; i++)
    {
      memcpy (cells + (size_t) i * SIZE, records[i] + offset, SIZE);
    }
}

/* f (SIZE) with the size of a cell as a constant */
template <typename F>
static inline void
rf_visit_size (uint32_t size, F f)
{
  switch (size)
    {
    case 0:
      break;
    case 2:
      f (std::integral_constant<uint32_t, 2> ());
      break;
    case 4:
      f (std::integral_constant<uint32_t, 4> ());
      break;
    case 8:
      f (std::integral_constant<uint32_t, 8> ());
      break;
    case 12:
      f (std::integral_constant<uint32_t, 12> ());
      break;
    case 16:
      f (std::integral_constant<uint32_t, 16> ());
      break;
    default:
      assert (size == 24);
      f (std::integral_constant<uint32_t, 24> ());
      break;
    }
}
/* *INDENT-ON* */

/*
 * row_format_fill () - write the records of rows
 *   length(in): of row_format_sizes ()
 *   hash(in): hash[r] of row r of the batch; NULL when the format has none
 *   records(in): records[i] has room for length[i] bytes
 */
void
row_format_fill (const ROW_FORMAT * format, const ROWSET_COL * const *cols, const uint16_t * rows, uint32_t cnt,
		 const uint32_t * length, const uint64_t * hash, char *const *records)
{
  /* whole words: they end inside of the record, whose length is a multiple of a word, and the cells are written after them */
  const uint32_t null_end = format->null_offset + DB_ALIGN ((format->col_cnt + 7U) / 8U, ROW_RECORD_ALIGN);
  const uint32_t zero = 0;
  uint32_t at[ROWSET_MAX_CAP];
  uint32_t c, i;

  assert (cnt <= ROWSET_MAX_CAP && format->has_hash == (hash != NULL));
  for (i = 0; i < cnt; i++)
    {
      char *const record = records[i];

      assert ((uintptr_t) record % ROW_RECORD_ALIGN == 0);
      memcpy (record, &length[i], sizeof (length[i]));
      for (c = format->null_offset; c < null_end; c += ROW_RECORD_ALIGN)
	{
	  memcpy (record + c, &zero, sizeof (zero));
	}
      at[i] = format->slice_offset;
    }
  if (format->has_hash)
    {
      for (i = 0; i < cnt; i++)
	{
	  memcpy (records[i] + ROW_RECORD_HASH, &hash[rows[i]], sizeof (hash[0]));
	}
    }

  for (c = 0; c < format->col_cnt; c++)
    {
      const ROW_FORMAT_COL *const f = &format->cols[c];
      const ROWSET_COL *const col = cols[c];
      const uint32_t mask = rf_cell_mask (col);
      const bool has_null = rf_has_null (col);

      if (!f->is_slice)
	{
	  const char *const cells = (const char *) col->data;

	  assert (f->size == col->elem_size);
	  /* *INDENT-OFF* */
	  rf_visit_size (f->size, [&] (auto size)
	    {
	      rf_put_cells<decltype (size)::value> (cells, mask, rows, cnt, f->offset, records);
	    });
	  /* *INDENT-ON* */
	}
      if (has_null)
	{
	  for (i = 0; i < cnt; i++)
	    {
	      if (rowset_is_null (col, rows[i]))
		{
		  records[i][format->null_offset + c / 8U] |= (char) (1 << (c % 8U));
		  memset (records[i] + f->offset, 0, f->size);
		}
	    }
	}
      if (f->is_slice)
	{
	  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;

	  for (i = 0; i < cnt; i++)
	    {
	      const ROWSET_SLICE *const slice = &slices[rows[i] & mask];
	      uint32_t start, bytes;

	      if (has_null && rowset_is_null (col, rows[i]))
		{
		  continue;
		}
	      start = rf_slice_start (f, at[i], rf_is_long (slice));
	      bytes = rf_bytes (f, slice->len);
	      if (rf_is_long (slice))
		{
		  const uint32_t word = slice->len | (slice->flags != 0 ? ROW_SLICE_ENCODED : 0);

		  records[i][at[i]] = (char) ROW_SLICE_LONG;
		  memcpy (records[i] + at[i] + 1, &word, sizeof (word));
		}
	      else
		{
		  records[i][at[i]] = (char) slice->len;
		}
	      memcpy (records[i] + start, slice->ptr, bytes);
	      at[i] = start + bytes;
	      assert (at[i] <= length[i]);
	    }
	}
    }
}

/*
 * row_format_read () - columns of records as columns of a batch
 *   first_col(in), end_col(in): the columns [first_col, end_col) of the format
 *   to(out): to[c - first_col] gets column c, record i in row i; NULL for one that nobody reads. They have room for cnt rows and are
 *	      no constant ones. Slices point into the records
 */
void
row_format_read (const ROW_FORMAT * format, const char *const *records, uint32_t cnt, uint32_t first_col,
		 uint32_t end_col, ROWSET_COL * const *to)
{
  uint32_t at[ROWSET_MAX_CAP];
  uint32_t c, i, w, last_slice = 0;
  uint32_t seen_at = 0;		/* the byte of NULL bits that any_null is of */
  unsigned char any_null = 0;	/* of all records */
  bool has_slice = false;

  assert (cnt <= ROWSET_MAX_CAP && end_col <= format->col_cnt);
  for (c = first_col; c < end_col; c++)
    {
      const ROW_FORMAT_COL *const f = &format->cols[c];
      ROWSET_COL *const col = to[c - first_col];
      const uint32_t null_at = format->null_offset + c / 8U;

      if (col == NULL)
	{
	  continue;
	}
      assert (!(col->flags & RCOL_FLAG_CONST));
      if (seen_at != null_at)
	{
	  seen_at = null_at;
	  any_null = 0;
	  for (i = 0; i < cnt; i++)
	    {
	      any_null |= (unsigned char) records[i][null_at];
	    }
	}
      for (w = 0; w * 64U < cnt; w++)
	{
	  const uint32_t n = ((any_null >> (c % 8U)) & 1) ? MIN (cnt - w * 64U, 64U) : 0;
	  uint64_t nulls = 0;

	  for (i = 0; i < n; i++)
	    {
	      nulls |= (uint64_t) (((unsigned char) records[w * 64U + i][null_at] >> (c % 8U)) & 1) << i;
	    }
	  col->null_bits[w] = nulls;
	}
      if (f->is_slice)
	{
	  has_slice = true;
	  last_slice = c;
	  continue;
	}
      assert (f->size == col->elem_size);
      /* *INDENT-OFF* */
      rf_visit_size (f->size, [&] (auto size)
	{
	  rf_get_cells<decltype (size)::value> (records, cnt, f->offset, (char *) col->data);
	});
      /* *INDENT-ON* */
    }
  if (!has_slice)
    {
      return;
    }

  /* a slice stands behind those of all columns before it */
  for (i = 0; i < cnt; i++)
    {
      at[i] = format->slice_offset;
    }
  for (c = 0; c <= last_slice; c++)
    {
      const ROW_FORMAT_COL *const f = &format->cols[c];
      ROWSET_SLICE *const slices = (c >= first_col && to[c - first_col] != NULL)
	? (ROWSET_SLICE *) to[c - first_col]->data : NULL;

      if (!f->is_slice)
	{
	  continue;
	}
      for (i = 0; i < cnt; i++)
	{
	  const char *const record = records[i];
	  uint32_t len, start;
	  bool is_long, is_encoded = false;

	  if (((unsigned char) record[format->null_offset + c / 8U] >> (c % 8U)) & 1)
	    {
	      continue;
	    }
	  len = (unsigned char) record[at[i]];
	  is_long = len == ROW_SLICE_LONG;
	  if (is_long)
	    {
	      memcpy (&len, record + at[i] + 1, sizeof (len));
	      is_encoded = (len & ROW_SLICE_ENCODED) != 0;
	      len &= ~ROW_SLICE_ENCODED;
	    }
	  start = rf_slice_start (f, at[i], is_long);
	  if (slices != NULL)
	    {
	      slices[i].ptr = record + start;
	      slices[i].len = len;
	      slices[i].flags = !is_encoded ? 0 : len > 0 ? RCOL_SLICE_ENCODED : RCOL_SLICE_MAX;
	    }
	  at[i] = start + rf_bytes (f, len);
	}
    }
}
