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
 * rowset_unpack.c - list file tuples into a rowset, deferred columns on demand, a cell as a DB_VALUE (CBRD-28929)
 *
 * rowset_unpack () decodes a batch of tuples column by column with the list file's own walker
 * (qfile_slot_get_column_data). The kernel that runs is chosen once per batch from the rowset and the input, among
 * the instances of ru_unpack (). A deferred column is only positioned: each row keeps where its walk
 * stands (ROWSET_DELAY_CTX), and rowset_materialize_col () goes on from there for the rows still active.
 *
 * A value a rowset points at lives as long as the batch: in the input when its tuple lies in the input's stable
 * range, else in the rowset's arena, copied there when the tuple is decoded.
 */

#include "rowset.h"
#include "rowset_type.h"

#include <assert.h>
#include <string.h>

#include "dbtype.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "object_primitive.h"
#include "object_representation.h"
#include "qfile_tuple_layout.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define RU_CURSOR_PREFIX UINT32_MAX	/* the walk reaches the column at a constant offset, without a cursor */

typedef int (*RU_KERNEL) (ROWSET * rs, const ROWSET_INPUT * in);

static int ru_bind_layout (ROWSET * rs, const QFILE_TUPLE_VALUE_TYPE_LIST * layout);
static int ru_decode_slice (ROWSET * rs, ROWSET_COL * col, uint32_t cell, const char *body, int size, bool stable);
static int ru_decode_dbval (ROWSET * rs, ROWSET_COL * col, uint32_t cell, const QFILE_COL_LAYOUT * cl,
			    const char *body, int size, bool stable);
static int ru_expand_row (ROWSET * rs, uint32_t row, uint32_t col, bool first);

/* bytes that stay valid for the batch: in place when their tuple does, else a copy in the arena (NULL: out of
 * memory, with the error set) */
static inline const char *
ru_stable_bytes (ROWSET * rs, const char *bytes, size_t len, bool stable)
{
  char *copy;

  if (stable || len == 0)
    {
      return bytes;
    }
  copy = (char *) rowset_arena_alloc (&rs->arena, len);
  if (copy != NULL)
    {
      memcpy (copy, bytes, len);
    }
  return copy;
}

/* a FIXED value from its list file encoding (data_writeval, network byte order) into its element */
static inline void
ru_decode_fixed (const ROWSET_COL * col, uint32_t cell, const char *body)
{
  char *const dst = (char *) col->data + (size_t) cell * col->elem_size;

  /* *INDENT-OFF* */
  rowset_visit_type (col->type_id, [=] (auto type)
    {
      if constexpr (decltype (type)::is_fixed)
	{
	  decltype (type)::read (body, (typename decltype (type)::cell *) dst);
	}
    });
  /* *INDENT-ON* */
}

/* a string's characters: in place when it is stored plain, decompressed into the arena otherwise */
static int
ru_decode_slice (ROWSET * rs, ROWSET_COL * col, uint32_t cell, const char *body, int size, bool stable)
{
  ROWSET_SLICE *slice = (ROWSET_SLICE *) col->data + cell;
  const unsigned char prefix = (unsigned char) body[0];
  OR_BUF buf;
  int compressed_size, len, error;
  char *chars;

  /* a plain short string is its length byte and its characters; anything else may be the LOB stream envelope */
  if (!(prefix < OR_MINIMUM_STRING_LENGTH_FOR_COMPRESSION && size == 1 + prefix)
      && col->type_id == DB_TYPE_VARCHAR && pr_varchar_body_is_lob_stream (body, size))
    {
      slice->ptr = ru_stable_bytes (rs, body, size, stable);
      slice->len = size;
      slice->flags = RCOL_SLICE_ENCODED;
      return slice->ptr != NULL ? NO_ERROR : ER_OUT_OF_VIRTUAL_MEMORY;
    }

  or_init (&buf, (char *) body, size);
  error = or_get_varchar_compression_lengths (&buf, &compressed_size, &len);
  if (error != NO_ERROR)
    {
      return error;
    }
  slice->len = (uint32_t) len;
  slice->flags = 0;
  if (compressed_size == 0)
    {
      slice->ptr = ru_stable_bytes (rs, buf.ptr, len, stable);
      return slice->ptr != NULL ? NO_ERROR : ER_OUT_OF_VIRTUAL_MEMORY;
    }

  /* the decompression writes a NUL after the characters */
  chars = (char *) rowset_arena_alloc (&rs->arena, (size_t) len + 1);
  if (chars == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  error = pr_get_compressed_data_from_buffer (&buf, chars, compressed_size, len);
  slice->ptr = chars;
  return error;
}

/* a type whose slice is what the list file has: NUMERIC, JSON; or the bits behind their number */
static int
ru_decode_packed (ROWSET * rs, ROWSET_COL * col, uint32_t cell, const char *body, int size, bool stable)
{
  ROWSET_SLICE *const slice = (ROWSET_SLICE *) col->data + cell;
  OR_BUF buf;
  int bits, error = NO_ERROR;

  slice->flags = 0;
  slice->len = (uint32_t) size;
  if (rowset_type_is_bits (col->type_id))
    {
      or_init (&buf, (char *) body, size);
      if (col->type_id == DB_TYPE_VARBIT)
	{
	  bits = or_get_varbit_length (&buf, &error);
	}
      else if (col->domain->precision != TP_FLOATING_PRECISION_VALUE)
	{
	  bits = col->domain->precision;
	}
      else
	{
	  error = or_get_data (&buf, (char *) &bits, sizeof (bits));	/* as the index form of the type has it */
	}
      if (error != NO_ERROR || bits < 0 || BITS_TO_BYTES (bits) > buf.endptr - buf.ptr)
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_TF_BUFFER_UNDERFLOW, 0);
	  return ER_TF_BUFFER_UNDERFLOW;
	}
      body = buf.ptr;
      size = BITS_TO_BYTES (bits);
      slice->len = (uint32_t) bits;
    }
  slice->ptr = ru_stable_bytes (rs, body, size, stable);
  return slice->ptr != NULL ? NO_ERROR : ER_OUT_OF_VIRTUAL_MEMORY;
}

/* a value of a type without a vector form, read by its type into its cell; it points into bytes as stable as the
 * batch, and what its type allocates is freed by the reset */
static int
ru_decode_dbval (ROWSET * rs, ROWSET_COL * col, uint32_t cell, const QFILE_COL_LAYOUT * cl, const char *body,
		 int size, bool stable)
{
  const char *bytes = ru_stable_bytes (rs, body, size, stable);
  DB_VALUE *const value = (DB_VALUE *) col->data + cell;
  int error;

  if (bytes == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  error = qfile_col_read_body (cl, bytes, size, col->domain, value, false);
  value->need_clear = value->need_clear || TP_IS_SET_TYPE (DB_VALUE_DOMAIN_TYPE (value));	/* rowset.h */
  return error;
}

/* the value of column c at body into row r */
static inline int
ru_put (ROWSET * rs, const QFILE_COL_LAYOUT * layout, uint32_t c, uint32_t r, const char *body, int size, bool is_null,
	bool stable)
{
  ROWSET_COL *const col = rs->cols[c];
  const uint32_t cell = rowset_cell (col, r);
  const uint64_t bit = (uint64_t) 1 << (cell % 64U);

  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_ROWSET_DECODE);
  if (is_null)
    {
      /* a DBVAL cell is NULL already */
      col->null_bits[cell / 64U] |= bit;
      return NO_ERROR;
    }
  col->null_bits[cell / 64U] &= ~bit;
  switch (col->fmt)
    {
    case RCOL_FMT_FIXED:
      ru_decode_fixed (col, cell, body);
      return NO_ERROR;
    case RCOL_FMT_SLICE:
      return TP_IS_CHAR_TYPE (col->type_id) ? ru_decode_slice (rs, col, cell, body, size, stable)
	: ru_decode_packed (rs, col, cell, body, size, stable);
    default:
      return ru_decode_dbval (rs, col, cell, layout, body, size, stable);
    }
}

/* decodes column c of the tuple slot stands on into row r; a constant column only from the first row */
static inline int
ru_unpack_col (ROWSET * rs, QFILE_TUPLE_RECORD * slot, uint32_t c, uint32_t r, bool first, bool stable)
{
  const char *body;
  int size;
  bool is_null;

  if ((rs->cols[c]->flags & RCOL_FLAG_CONST) && !first)
    {
      return NO_ERROR;
    }
  body = qfile_slot_get_column_data (slot, (int) c, &size, &is_null);
  return ru_put (rs, &slot->type_list->column_layout_array[c], c, r, body, size, is_null, stable);
}

/*
 * ru_unpack_first () - decode columns [0, end) of the tuple slot stands on into row r
 *
 * They follow each other, so each starts where the one before ended: qfile_slot_get_column_data () would step over that one a
 * second time. slot's walk stands at column end afterwards.
 */
/* *INDENT-OFF* */
template <bool SINGLE_ROW>
static int
ru_unpack_first (ROWSET * rs, QFILE_TUPLE_RECORD * slot, uint32_t end, uint32_t row, bool stable)
{
  const uint32_t r = SINGLE_ROW ? 0 : row;	/* what follows from row 0 folds away */
  const QFILE_COL_LAYOUT *const layouts = slot->type_list->column_layout_array;
  const char *const tpl = slot->tpl;
  const unsigned char *bitmap;
  uint32_t c, prefix;
  int off, hdr, size, error;

  qfile_slot_start (slot);
  prefix = MIN (end, (uint32_t) slot->fixed_length_col_cnt);
  for (c = 0; c < prefix; c++)
    {
      if ((rs->cols[c]->flags & RCOL_FLAG_CONST) && r != 0)
	{
	  continue;
	}
      error =
	ru_put (rs, &layouts[c], c, r, tpl + slot->data_offset + layouts[c].byte_offset_in_values, layouts[c].size,
		false, stable);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  if (end <= (uint32_t) slot->fixed_length_col_cnt)
    {
      return NO_ERROR;
    }

  bitmap = slot->has_null ? QFILE_TUPLE_BITMAP (tpl, slot->type_list->hdr_size) : NULL;
  off = slot->cached_byte_offset_in_tuple;
  for (; c < end; c++)
    {
      const bool is_null = bitmap != NULL && !QFILE_BITMAP_IS_BOUND (bitmap, c);

      size = hdr = 0;
      if (!is_null)
	{
	  off = DB_ALIGN (off, layouts[c].alignby);
	  size = layouts[c].kind == QFILE_COL_FIXED ? layouts[c].size : qfile_var_hdr_decode (tpl + off, &hdr);
	  assert (off + hdr + size <= QFILE_GET_TUPLE_LENGTH (tpl));
	}
      if (!(rs->cols[c]->flags & RCOL_FLAG_CONST) || r == 0)
	{
	  error = ru_put (rs, &layouts[c], c, r, tpl + off + hdr, size, is_null, stable);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}
      off += hdr + size;
    }
  slot->cached_column_index_in_tuple = (int16_t) end;
  slot->cached_byte_offset_in_tuple = off;
  return NO_ERROR;
}
/* *INDENT-ON* */

/* positions slot's walk at column col and returns where it stands, for ru_resume () */
static inline uint32_t
ru_cursor (QFILE_TUPLE_RECORD * slot, uint32_t col)
{
  int size;
  bool is_null;

  (void) qfile_slot_get_column_data (slot, (int) col, &size, &is_null);
  /* the walker caches the start of the column it walked to, except for a column of the constant-offset prefix */
  return (int) col < slot->fixed_length_col_cnt ? RU_CURSOR_PREFIX : (uint32_t) slot->cached_byte_offset_in_tuple;
}

/* points slot at row r's tuple, its walk standing at column col where ru_cursor () left it */
static inline void
ru_resume (QFILE_TUPLE_RECORD * slot, const ROWSET_DELAY_CTX * delay, uint32_t r, uint32_t col)
{
  qfile_slot_set_tuple_ptr_and_layout (slot, (char *) delay->tuples[r], 0, delay->layout);
  qfile_slot_start (slot);
  if (delay->next_off[r] != RU_CURSOR_PREFIX && (int) col > slot->cached_column_index_in_tuple)
    {
      slot->cached_column_index_in_tuple = (int16_t) col;
      slot->cached_byte_offset_in_tuple = (int32_t) delay->next_off[r];
    }
}

/* *INDENT-OFF* */
/*
 * ru_unpack () - rowset_unpack () for one kind of rowset and input; its tests of the kind fold away
 *   SINGLE_ROW	the rowset's cap is 1: one tuple, no row loop
 *   HAS_DELAYED	the rowset has a deferred region: columns [du_start, du_end) are only positioned
 *   ZERO_COPY	the input names a stable range: a value of a tuple inside it is pointed at, not copied
 *   KEY_ONLY	only columns [0, du_start) are decoded; nothing is kept for the others (with HAS_DELAYED)
 */
template <bool SINGLE_ROW, bool HAS_DELAYED, bool ZERO_COPY, bool KEY_ONLY>
static int
ru_unpack (ROWSET * rs, const ROWSET_INPUT * in)
{
  const QFILE_TUPLE_VALUE_TYPE_LIST *layout = in->layout;
  const uint32_t rows = SINGLE_ROW ? 1 : in->tuple_cnt;
  const uint32_t eager_end = (HAS_DELAYED || KEY_ONLY) ? rs->delay->du_start : rs->col_cnt;
  QFILE_TUPLE_RECORD slot = QFILE_TUPLE_RECORD_INITIALIZER;
  const char *tpl;
  uint32_t r, c;
  int error;
  bool stable;

  for (r = 0; r < rows; r++)
    {
      /* counted before its values, so a reset after a failure clears the DBVAL cells this row filled */
      rs->cnt = (uint16_t) (r + 1);
      tpl = in->tuples[r];
      stable = ZERO_COPY && tpl >= in->stable_lo && tpl + QFILE_GET_TUPLE_LENGTH (tpl) <= in->stable_hi;
      if (HAS_DELAYED && !KEY_ONLY && !stable)
	{
	  /* the deferred values are decoded after the input has moved on: the tuple goes into the arena first */
	  tpl = ru_stable_bytes (rs, tpl, QFILE_GET_TUPLE_LENGTH (tpl), false);
	  if (tpl == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  stable = true;
	}
      qfile_slot_set_tuple_ptr_and_layout (&slot, (char *) tpl, 0, layout);

      error = ru_unpack_first<SINGLE_ROW> (rs, &slot, eager_end, r, stable);
      if (error != NO_ERROR)
	{
	  return error;
	}

      if (HAS_DELAYED && !KEY_ONLY)
	{
	  rs->delay->tuples[r] = tpl;
	  rs->delay->next_off[r] = ru_cursor (&slot, rs->delay->du_start);
	  for (c = rs->delay->du_end; c < rs->col_cnt; c++)
	    {
	      error = ru_unpack_col (rs, &slot, c, r, r == 0, stable);
	      if (error != NO_ERROR)
		{
		  return error;
		}
	    }
	}
    }

  if (HAS_DELAYED)
    {
      /* a key-only batch keeps no tuples, so its deferred columns cannot be materialized */
      rs->delay->layout = KEY_ONLY ? NULL : layout;
    }
  rowset_mask_fill (rs);
  return NO_ERROR;
}

/* by kind: single row << 3 | deferred region << 2 | stable range << 1 | key only, which without a deferred region is the
 * plain one */
static const RU_KERNEL ru_Kernels[16] = {
  ru_unpack<false, false, false, false>,
  ru_unpack<false, false, false, false>,
  ru_unpack<false, false, true, false>,
  ru_unpack<false, false, true, false>,
  ru_unpack<false, true, false, false>,
  ru_unpack<false, true, false, true>,
  ru_unpack<false, true, true, false>,
  ru_unpack<false, true, true, true>,
  ru_unpack<true, false, false, false>,
  ru_unpack<true, false, false, false>,
  ru_unpack<true, false, true, false>,
  ru_unpack<true, false, true, false>,
  ru_unpack<true, true, false, false>,
  ru_unpack<true, true, false, true>,
  ru_unpack<true, true, true, false>,
  ru_unpack<true, true, true, true>
};
/* *INDENT-ON* */

/* every column of the rowset, none of them shared, reads the input's column of the same position, in the format its type
 * gives it */
static int
ru_bind_layout (ROWSET * rs, const QFILE_TUPLE_VALUE_TYPE_LIST * layout)
{
  const QFILE_COL_LAYOUT *cl;
  ROWSET_COL *col;
  uint32_t c;

  if (!layout->layout_ready || layout->type_cnt != rs->col_cnt)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_CORRUPT_PLAN_BLOB, 1, "rowset columns differ from its input");
      return ER_QPROC_CORRUPT_PLAN_BLOB;
    }
  for (c = 0; c < rs->col_cnt; c++)
    {
      col = rs->cols[c];
      cl = &layout->column_layout_array[c];
      if (col->owner != rs || cl->type_id != col->type_id || (col->fmt == RCOL_FMT_FIXED && cl->kind != QFILE_COL_FIXED)
	  || (col->fmt == RCOL_FMT_SLICE && (cl->kind != QFILE_COL_VAR
					     || (cl->value_format != QFILE_VALUE_DIRECT
						 && col->type_id != DB_TYPE_JSON))))
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_CORRUPT_PLAN_BLOB, 1,
		  "rowset columns differ from its input");
	  return ER_QPROC_CORRUPT_PLAN_BLOB;
	}
      col->domain = layout->domp[c];
    }
  return NO_ERROR;
}

/*
 * rowset_unpack () - fill a rowset with a batch of list file tuples
 *   return: NO_ERROR, or the error of a value's decoding (the rowset is empty then)
 *   rs(in/out): the rowset; its cap bounds the batch
 *   in(in): the tuples, their layout and the range that outlives the batch
 *   flags(in): ROWSET_UNPACK_KEY_ONLY, for a rowset with a deferred region
 *
 * The columns of the deferred region are positioned, not decoded. Every row becomes active.
 */
int
rowset_unpack (ROWSET * rs, const ROWSET_INPUT * in, int flags)
{
  const bool key_only = (flags & ROWSET_UNPACK_KEY_ONLY) != 0;
  int error;

  assert (in->tuple_cnt >= 1 && in->tuple_cnt <= rs->cap);
  assert (!key_only || rs->delay != NULL);
  rowset_reset (rs);
  error = ru_bind_layout (rs, in->layout);
  if (error != NO_ERROR)
    {
      return error;
    }
  error = ru_Kernels[(rs->cap == 1) << 3 | (rs->delay != NULL) << 2 | (in->stable_lo != NULL) << 1 | key_only] (rs, in);
  if (error != NO_ERROR)
    {
      rowset_reset (rs);
    }
  return error;
}

/* goes on with row r's walk from expanded_up_to to col */
static int
ru_expand_row (ROWSET * rs, uint32_t r, uint32_t col, bool first)
{
  ROWSET_DELAY_CTX *delay = rs->delay;
  QFILE_TUPLE_RECORD slot = QFILE_TUPLE_RECORD_INITIALIZER;
  uint32_t c;
  int error;

  ru_resume (&slot, delay, r, delay->expanded_up_to);
  for (c = delay->expanded_up_to; c <= col; c++)
    {
      /* the tuples of the deferred region were made stable when the batch was unpacked */
      error = ru_unpack_col (rs, &slot, c, r, first, true);
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  if (col + 1 < delay->du_end)
    {
      delay->next_off[r] = ru_cursor (&slot, col + 1);
    }
  return NO_ERROR;
}

#if !defined (NDEBUG)
/* whether every row active in rs was active when the last deferred column was decoded */
static bool
ru_is_expanded_for (const ROWSET_DELAY_CTX * delay, const ROWSET * rs)
{
  uint32_t w;

  for (w = 0; w < (rs->cap + 63U) / 64U; w++)
    {
      if ((rs->mask.active_bits[w] & ~delay->expanded_for.active_bits[w]) != 0)
	{
	  return false;
	}
    }
  return true;
}
#endif

/*
 * rowset_materialize_col () - decode a deferred column, and the deferred columns before it, for the active rows
 *   return: NO_ERROR, or the error of a value's decoding
 *   rs(in/out): the rowset of the node that is about to read the column, or of one below it
 *   col(in): a column of rs; one that is not deferred or is decoded already costs nothing. A shared one is decoded in the
 *	      rowset that owns it, whose tuples and offsets it goes on from
 *
 * The rows active in rs are decoded; the ones its mask or a mask below it excluded are skipped and their values never
 * decoded. rs is the rowset as it came, before a part of a condition excluded rows from it (rowset.h). With every row
 * active the loop reads no mask bit.
 */
int
rowset_materialize_col (ROWSET * rs, uint32_t col)
{
  ROWSET *owner = rs->cols[col]->owner;
  const uint32_t pos = rs->cols[col]->pos;
  uint64_t bits;
  uint32_t r, w;
  int error;
  bool first = true;

  if (owner->delay == NULL || pos < owner->delay->du_start || pos >= owner->delay->du_end)
    {
      return NO_ERROR;
    }
  assert (rs->cnt == owner->cnt);
  /* else a row active here was left out of the last expansion, and its values would be read undecoded */
  assert (owner->delay->expanded_up_to == owner->delay->du_start || ru_is_expanded_for (owner->delay, rs));
  if (pos < owner->delay->expanded_up_to)
    {
      return NO_ERROR;
    }
  if (owner->delay->layout == NULL)
    {
      /* a key-only batch has no tuples to decode from */
      assert (false);
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
      return ER_GENERIC_ERROR;
    }

  if (rowset_all_active (rs))
    {
      for (r = 0; r < rs->cnt; r++)
	{
	  error = ru_expand_row (owner, r, pos, r == 0);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}
    }
  else
    {
      /* *INDENT-OFF* */
      error = rowset_each_row (rs->mask.active_bits, rs->cnt, &r, [&] (uint32_t row)
	{
	  const bool is_first = first;

	  first = false;
	  return ru_expand_row (owner, row, pos, is_first);
	});
      /* *INDENT-ON* */
      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  owner->delay->expanded_up_to = (uint16_t) (pos + 1);
#if !defined (NDEBUG)
  owner->delay->expanded_for = rs->mask;
#endif
  return NO_ERROR;
}

/*
 * rowset_slice_dbval () - the value a slice points at as a DB_VALUE, which points at the same bytes
 *   return: NO_ERROR or ER_code
 *   out(out): a JSON value is made from the document and is the caller's (need_clear)
 */
int
rowset_slice_dbval (int type_id, const TP_DOMAIN * dom, const ROWSET_SLICE * slice, DB_VALUE * out)
{
  OR_BUF buf;

  switch (type_id)
    {
    case DB_TYPE_NUMERIC:
      or_init (&buf, (char *) slice->ptr, (int) slice->len);
      return dom->type->index_readval (&buf, out, (TP_DOMAIN *) dom, (int) slice->len, false, NULL, 0);
    case DB_TYPE_JSON:
      or_init (&buf, (char *) slice->ptr, (int) slice->len);
      return dom->type->data_readval (&buf, out, (TP_DOMAIN *) dom, -1, false, NULL, 0);
    case DB_TYPE_BIT:
      return db_make_bit (out, dom->precision, slice->ptr, (int) slice->len);
    case DB_TYPE_VARBIT:
      return db_make_varbit (out, dom->precision, slice->ptr, (int) slice->len);
    default:
      break;
    }
  if (slice->flags & RCOL_SLICE_ENCODED)
    {
      or_init (&buf, (char *) slice->ptr, (int) slice->len);
      return dom->type->index_readval (&buf, out, (TP_DOMAIN *) dom, (int) slice->len, false, NULL, 0);
    }
  if (slice->flags & RCOL_SLICE_MAX)
    {
      return db_value_domain_max (out, (DB_TYPE) type_id, dom->precision, 0, TP_DOMAIN_CODESET (dom),
				  TP_DOMAIN_COLLATION (dom), NULL);
    }
  if (type_id == DB_TYPE_CHAR || type_id == DB_TYPE_NCHAR_DEPRECATED)
    {
      db_make_char (out, dom->precision, slice->ptr, (int) slice->len, TP_DOMAIN_CODESET (dom),
		    TP_DOMAIN_COLLATION (dom));
      /* as the CHAR reader leaves it: a stored CHAR (n) is padded to n characters */
      out->data.ch.medium.length = dom->precision;
      return NO_ERROR;
    }
  return db_make_varchar (out, dom->precision, slice->ptr, (int) slice->len, TP_DOMAIN_CODESET (dom),
			  TP_DOMAIN_COLLATION (dom));
}

/* the element number of an ENUM as a DB_VALUE; its text is that of the domain */
int
rowset_enum_dbval (const TP_DOMAIN * dom, unsigned short number, DB_VALUE * out)
{
  char bytes[OR_SHORT_SIZE];
  OR_BUF buf;

  OR_PUT_SHORT (bytes, number);
  or_init (&buf, bytes, sizeof (bytes));
  return dom->type->data_readval (&buf, out, (TP_DOMAIN *) dom, -1, false, NULL, 0);
}

/*
 * rowset_get_dbval () - a cell as a DB_VALUE, for code that reads DB_VALUEs
 *   return: NO_ERROR, or the error of reading an encoded slice
 *   rs(in): the rowset
 *   col(in): a column rowset_col_ready () accepts
 *   row(in): a row the batch filled
 *   out(out): the value, valid as long as the batch; it points into the rowset, except an encoded slice, which its
 *	       type reads into memory of its own: it has need_clear then, and the caller gives it to pr_clear_value ()
 */
int
rowset_get_dbval (const ROWSET * rs, uint32_t col, uint32_t row, DB_VALUE * out)
{
  const ROWSET_COL *c = rs->cols[col];
  const TP_DOMAIN *dom = c->domain;

  assert (rowset_col_ready (rs, col) && row < rs->cnt);
  if (rowset_is_null (c, row))
    {
      db_make_null (out);
      return NO_ERROR;
    }

  switch (c->fmt)
    {
    case RCOL_FMT_FIXED:
      if (c->type_id == DB_TYPE_ENUMERATION)
	{
	  return rowset_enum_dbval (dom, *(const unsigned short *) rowset_fixed (c, row), out);
	}
      /* *INDENT-OFF* */
      return rowset_visit_type (c->type_id, [=] (auto type) -> int
	{
	  typedef decltype (type) TYPE;

	  if constexpr (TYPE::elem_size != 0 && !std::is_same<TYPE, rowset_type<DB_TYPE_ENUMERATION>>::value)
	    {
	      return TYPE::to_dbval ((const typename TYPE::cell *) rowset_fixed (c, row), out);
	    }
	  assert (false);
	  return ER_FAILED;
	});
      /* *INDENT-ON* */

    case RCOL_FMT_SLICE:
      return rowset_slice_dbval (c->type_id, dom, rowset_slice (c, row), out);

    case RCOL_FMT_NUMBERS:
      assert (false);		/* rex_takes_numbers () */
      return ER_FAILED;

    default:
      *out = *rowset_dbval (c, row);
      out->need_clear = false;
      return NO_ERROR;
    }
}
