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
 * the stored form (numeric_disk_write ()): the bytes order the values, and equal values have equal bytes up to the end mark. Nothing
 * else in this directory knows a byte of it. It stands in the header, for the client checks the literals of a plan too
 ******************************************************************************/

#define ROWSET_NUM_STORED_MAX  NUMERIC_DISK_MAX_SIZE

/* a stored value as an integer and its scale; false when it has more than 38 digits */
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

static inline int
rowset_num_stored_scale (const unsigned char *bytes)
{
  unsigned __int128 coefficient;
  int scale;
  bool is_negative;

  (void) rowset_num_stored_integer (bytes, &coefficient, &scale, &is_negative);
  return scale;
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

/* a value of size bytes that can be read */
static inline bool
rowset_num_stored_is_sound (const unsigned char *bytes, uint32_t size)
{
  unsigned char room[2 * ROWSET_NUM_STORED_MAX + sizeof (uint64_t)] = { 0 };	/* zeros end any value */
  NUMERIC_RAW raw;
  int scale, digits;

  if (size < 3 || size > ROWSET_NUM_STORED_MAX)
    {
      return false;
    }
  memcpy (room, bytes, size);
  memset (room + size, bytes[0] < NUMERIC_DISK_ZERO ? NUMERIC_DISK_END_NEGATIVE : 0, sizeof (room) - size);
  return (uint32_t) numeric_disk_size (room) == size && numeric_disk_read (room, raw.digits, &scale, &raw.is_negative, &digits);
}

/* whether all values of a domain of this precision have the scale of the domain; else each has its own */
static inline bool
rowset_num_has_one_scale (int precision)
{
  return precision >= 1 && precision <= DB_MAX_FIXED_NUMERIC_PRECISION;
}

/* whether two values of these domains are equal exactly when their compared bytes are: 1.5 and 1.50 have the same ones */
static inline bool
rowset_num_stored_tells (int, int, int, int)
{
  return true;
}

/* how many of the first bytes of a stored value are compared */
static inline uint32_t
rowset_num_stored_compared (const unsigned char *bytes, uint32_t size)
{
  /* the last byte, or the two of a zero, tell how the value is printed */
  assert ((uint32_t) numeric_disk_size (bytes) == size);
  return bytes[0] == NUMERIC_DISK_ZERO ? 1 : size - 1;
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
