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
 * rowset_numeric.h - NUMERIC values that are computed with, a batch at once (CBRD-28986)
 *
 * A NUMERIC column has the bytes a list file has for each value (rowset.h). The first operation over it makes numbers of them,
 * in one of three forms for the whole batch, and the ones after it go on with these. Who needs the stored form again, a column of
 * the select list or a function, has it written one time.
 *
 * - RNUM_INT64, RNUM_INT128: a signed integer for each value, all with one scale. Values with different scales are brought to the
 *   greatest one; scales[] then says the scale each has of its own, for the scale of a result can be seen, as in 1 + 2.50 and 1 + 2.
 * - RNUM_RAW: a coefficient of up to 40 digits with a scale for each value.
 *
 * An operation starts with the narrower form that both sides have and takes the next one when a value of the batch does not fit:
 * the statement goes on, and the next batch starts from the narrowest again. As long as an integer fits, nothing is rounded, so
 * the value and its scale are those that float_numeric_db_value_add () and its kind give; RNUM_RAW calls their cores.
 *
 * A NULL and a row that is not asked for has an integer that fits, so a loop needs no test for each row. At worst such a row
 * takes the batch to the next form.
 *
 * Measured, cycles for a value with the read of both operands, + over 15 digits: integers 31, words with a scale each 68, the
 * stored bytes 153.
 */

#ifndef _ROWSET_NUMERIC_H_
#define _ROWSET_NUMERIC_H_

#include "numeric_opfunc.h"
#include "rowset.h"

typedef enum rowset_num_form
{
  RNUM_INT64 = 0,
  RNUM_INT128 = 1,
  RNUM_RAW = 2
} ROWSET_NUM_FORM;

typedef enum rowset_num_op
{
  RNUM_ADD,
  RNUM_SUB,
  RNUM_MUL,
  RNUM_DIV
} ROWSET_NUM_OP;

/******************************************************************************
 * the stored form: its size and sign, its number of digits and the sign of its scale, its scale, its digits. Nothing else in this
 * directory knows a byte of it. It stands in the header, for the client checks the literals of a plan too
 ******************************************************************************/

#define ROWSET_NUM_STORED_MAX  (NUMERIC_HEADER_SIZE + DB_NUMERIC_BUF_SIZE)

static inline int
rowset_num_stored_scale (const unsigned char *bytes)
{
  return (bytes[1] & NUMERIC_HEADER_SCALE_SIGN_BIT_MASK) ? -(int) bytes[2] : (int) bytes[2];
}

static inline int
rowset_num_stored_digits (const unsigned char *bytes)
{
  return bytes[1] & 0x7F;
}

static inline bool
rowset_num_stored_is_negative (const unsigned char *bytes)
{
  return (bytes[0] & NUMERIC_VALUE_SIGN_BIT_MASK) != 0;
}

/* the coefficient of a stored value of at most 38 digits */
static inline unsigned __int128
rowset_num_stored_coefficient (const unsigned char *bytes)
{
  uint64_t high, low;
  uint32_t last;

  switch (bytes[0] & 0x7F)
    {
    case 4:
      return bytes[3];
    case 8:
      memcpy (&last, bytes + 4, sizeof (last));
      return ((uint64_t) bytes[3] << 32) | NUMERIC_BSWAP32 (last);
    case 12:
      memcpy (&low, bytes + 4, sizeof (low));
      return ((unsigned __int128) bytes[3] << 64) | NUMERIC_BSWAP64 (low);
    case 16:
      memcpy (&last, bytes + 4, sizeof (last));
      memcpy (&low, bytes + 8, sizeof (low));
      return ((unsigned __int128) (((uint64_t) bytes[3] << 32) | NUMERIC_BSWAP32 (last)) << 64) | NUMERIC_BSWAP64 (low);
    default:
      assert ((bytes[0] & 0x7F) == 20 && bytes[3] == 0);
      memcpy (&high, bytes + 4, sizeof (high));
      memcpy (&low, bytes + 12, sizeof (low));
      return ((unsigned __int128) NUMERIC_BSWAP64 (high) << 64) | NUMERIC_BSWAP64 (low);
    }
}

/* one value as an operand of a core of numeric_opfunc.h; room: DB_NUMERIC_BUF_SIZE bytes for its digits, as long as the view is read */
static inline void
rowset_num_stored_view (const unsigned char *bytes, unsigned char *room, NUMERIC_VIEW * view)
{
  (void) numeric_repr_read_disk (room, bytes + NUMERIC_HEADER_SIZE, bytes[0] & 0x7F);
  view->digits = room;
  view->precision = rowset_num_stored_digits (bytes);
  view->scale = rowset_num_stored_scale (bytes);
  view->is_negative = rowset_num_stored_is_negative (bytes);
}

static inline void
rowset_num_stored_read (const unsigned char *bytes, NUMERIC_RAW * raw)
{
  (void) numeric_repr_read_disk (raw->digits, bytes + NUMERIC_HEADER_SIZE, bytes[0] & 0x7F);
  raw->is_negative = rowset_num_stored_is_negative (bytes);
  raw->precision = rowset_num_stored_digits (bytes);
  raw->scale = (int16_t) rowset_num_stored_scale (bytes);
}

/* returns the bytes that it writes, at most ROWSET_NUM_STORED_MAX */
static inline uint32_t
rowset_num_stored_write (const NUMERIC_VIEW & view, unsigned char *bytes)
{
  const int size = numeric_repr_disk_size_by_precision (view.precision);

  bytes[0] = (unsigned char) (size | (view.is_negative ? NUMERIC_VALUE_SIGN_BIT_MASK : 0));
  bytes[1] = (unsigned char) (view.precision | (view.scale < 0 ? NUMERIC_HEADER_SCALE_SIGN_BIT_MASK : 0));
  bytes[2] = (unsigned char) (view.scale < 0 ? -view.scale : view.scale);
  numeric_repr_write_disk (bytes + NUMERIC_HEADER_SIZE, view.digits, size);
  return (uint32_t) size;
}

/* a value of size bytes that can be read */
static inline bool
rowset_num_stored_is_sound (const unsigned char *bytes, uint32_t size)
{
  const int digits = size > NUMERIC_HEADER_SIZE ? rowset_num_stored_digits (bytes) : 0;

  return digits >= 1 && digits <= DB_MAX_NUMERIC_PRECISION && (bytes[0] & 0x7FU) == size
    && (uint32_t) numeric_repr_disk_size_by_precision (digits) == size;
}

/* whether all values of a domain of this precision have the scale of the domain; else each has its own */
static inline bool
rowset_num_has_one_scale (int precision)
{
  return precision >= 1 && precision <= DB_MAX_FIXED_NUMERIC_PRECISION;
}

/* whether two values of these domains are equal exactly when their compared bytes are: 1.5 and 1.50 have different bytes */
static inline bool
rowset_num_stored_tells (int precision_a, int scale_a, int precision_b, int scale_b)
{
  return rowset_num_has_one_scale (precision_a) && rowset_num_has_one_scale (precision_b) && scale_a == scale_b;
}

/* how many of the first bytes of a stored value are compared */
static inline uint32_t
rowset_num_stored_compared (const unsigned char *, uint32_t size)
{
  return size;
}

/* a value that has one form only, whatever its scale is: the coefficient without the zeros at its end */
typedef struct rowset_num_decimal
{
  uint64_t low;
  uint64_t high;
  uint64_t rest;		/* the bits above them, the scale and the sign */
} ROWSET_NUM_DECIMAL;

/* the bytes of a column of numbers for cap rows */
static inline size_t
rowset_num_bytes (uint32_t cap)
{
  return ROWSET_NUM_HEAD + (size_t) cap *(ROWSET_NUM_VALUE + sizeof (int16_t));
}

static inline int64_t *
rowset_num_int64 (const ROWSET_NUM * num)
{
  return (int64_t *) ((char *) num + ROWSET_NUM_HEAD);
}

static inline __int128 *
rowset_num_int128 (const ROWSET_NUM * num)
{
  return (__int128 *) ((char *) num + ROWSET_NUM_HEAD);
}

static inline NUMERIC_RAW *
rowset_num_raw (const ROWSET_NUM * num)
{
  return (NUMERIC_RAW *) ((char *) num + ROWSET_NUM_HEAD);
}

static inline int16_t *
rowset_num_scales (const ROWSET_NUM * num)
{
  return (int16_t *) ((char *) num + ROWSET_NUM_HEAD + (size_t) num->cap * ROWSET_NUM_VALUE);
}

extern void rowset_num_load (ROWSET_NUM * num, const ROWSET_COL * col, const uint64_t * wanted, uint32_t cnt);
extern int rowset_num_compute (ROWSET_NUM_OP op, const ROWSET_NUM * a, bool a_is_const, const ROWSET_NUM * b,
			       bool b_is_const, ROWSET_NUM * dst, const uint64_t * wanted, uint32_t cnt,
			       uint64_t * nulls, uint32_t * error_row);
extern void rowset_num_compare (const ROWSET_NUM * a, bool a_is_const, const ROWSET_NUM * b, bool b_is_const,
				uint64_t * less, uint64_t * equal, const uint64_t * wanted, uint32_t cnt);
extern bool rowset_num_load_scaled (const ROWSET_COL * col, int scale, bool is_wide, const uint64_t * wanted,
				    uint32_t cnt, void *values);
extern void rowset_num_load_decimal (const ROWSET_COL * col, const uint64_t * wanted, uint32_t cnt,
				     ROWSET_NUM_DECIMAL * values);
extern int rowset_num_store (const ROWSET_NUM * num, ROWSET_ARENA * arena, ROWSET_SLICE * slices,
			     const uint64_t * wanted, uint32_t cnt);

#endif /* _ROWSET_NUMERIC_H_ */
