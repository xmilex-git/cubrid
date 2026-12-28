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
 * - RNUM_INT64, RNUM_INT128: a signed integer for each value, all with one scale. A value does not tell the scale it was written
 *   with, so it does not matter that the scale of the batch is greater than that of a value.
 * - RNUM_RAW: a coefficient of up to 40 digits with a scale for each value.
 *
 * An operation starts with the narrower form that both sides have and takes the next one when a value of the batch does not fit:
 * the statement goes on, and the next batch starts from the narrowest again. As long as an integer fits, nothing is rounded, so
 * the value is the one that float_numeric_db_value_add () and its kind give; RNUM_RAW calls their cores.
 *
 * A NULL and a row that is not asked for has an integer that fits, so a loop needs no test for each row. At worst such a row
 * takes the batch to the next form.
 *
 * A column is read as a batch, with the scale of its domain or the greatest that a value of the batch shows: the count of the
 * bytes and the sign of a value say what to cut and to subtract, so nothing is tested for it, and the digits of two values are
 * joined at once.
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
 * the stored form (numeric_disk_write ()). Nothing else in this directory knows a byte of it, but the batch read in rowset_numeric.c
 *
 * Equal values have equal bytes. An order takes the bytes behind the length byte.
 ******************************************************************************/

#define ROWSET_NUM_STORED_MAX  NUMERIC_DISK_MAX_SIZE
#define ROWSET_NUM_INTEGER_MAX 16U	/* a BIGINT has up to 13 */

/* a stored value as an integer and a scale that it shows; false when it has more than 38 digits */
static inline bool
rowset_num_stored_integer (const unsigned char *bytes, unsigned __int128 * coefficient, int *scale, bool * is_negative)
{
  uint64_t small;
  int digits;

  if (numeric_disk_read_u64 (bytes, &small, scale, is_negative))
    {
      *coefficient = small;
      return true;
    }
  return numeric_disk_read_u128 (bytes, coefficient, scale, is_negative, &digits);
}

/* the decimals that the bytes show, negative for a value that ends before the point */
static inline int
rowset_num_stored_scale (const unsigned char *bytes)
{
  return numeric_disk_scale (bytes, numeric_disk_pairs (bytes));
}

/* one value as an operand of a core of numeric_opfunc.h; room: DB_NUMERIC_BUF_SIZE bytes for its digits, as long as the view is read */
static inline void
rowset_num_stored_view (const unsigned char *bytes, unsigned char *room, NUMERIC_VIEW * view)
{
  view->digits = room;
  (void) numeric_disk_read (bytes, room, &view->scale, &view->is_negative, &view->precision);
}

static inline void
rowset_num_stored_read (const unsigned char *bytes, NUMERIC_RAW * raw)
{
  int scale, digits;

  (void) numeric_disk_read (bytes, raw->digits, &scale, &raw->is_negative, &digits);
  raw->precision = (uint8_t) digits;
  raw->scale = (int16_t) scale;
}

/* returns the bytes that it writes, at most ROWSET_NUM_STORED_MAX */
static inline uint32_t
rowset_num_stored_write (const NUMERIC_VIEW & view, unsigned char *bytes)
{
  return (uint32_t) numeric_disk_write (bytes, view.digits, view.scale, view.is_negative);
}

/* where the compared bytes begin, and how many there are */
static inline const unsigned char *
rowset_num_stored_compared (const unsigned char *bytes, uint32_t * size)
{
  *size = (uint32_t) numeric_disk_compared_size (bytes);
  return bytes + 1;
}

/* whether all values of a domain of this precision have the scale of the domain; else each has its own */
static inline bool
rowset_num_has_one_scale (int precision)
{
  return precision >= 1 && precision <= DB_MAX_FIXED_NUMERIC_PRECISION;
}

/* the bytes of a column of numbers for cap rows */
static inline size_t
rowset_num_bytes (uint32_t cap)
{
  return ROWSET_NUM_HEAD + (size_t) cap *ROWSET_NUM_VALUE;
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

extern void rowset_num_load (ROWSET_NUM * num, const ROWSET_COL * col, const uint64_t * wanted, uint32_t cnt);
extern int rowset_num_compute (ROWSET_NUM_OP op, const ROWSET_NUM * a, bool a_is_const, const ROWSET_NUM * b,
			       bool b_is_const, ROWSET_NUM * dst, const uint64_t * wanted, uint32_t cnt,
			       uint32_t * error_row);
extern void rowset_num_compare (const ROWSET_NUM * a, bool a_is_const, const ROWSET_NUM * b, bool b_is_const,
				uint64_t * less, uint64_t * equal, const uint64_t * wanted, uint32_t cnt);
extern bool rowset_num_load_scaled (const ROWSET_COL * col, int scale, bool is_wide, const uint64_t * wanted,
				    uint32_t cnt, void *values);
extern void rowset_num_from_integers (const ROWSET_COL * col, const uint64_t * wanted, uint32_t cnt,
				      ROWSET_SLICE * slices, unsigned char *bytes);
extern int rowset_num_store (const ROWSET_NUM * num, ROWSET_ARENA * arena, ROWSET_SLICE * slices,
			     const uint64_t * wanted, uint32_t cnt);

#endif /* _ROWSET_NUMERIC_H_ */
