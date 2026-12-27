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
 * rowset_numeric.c - NUMERIC arithmetic over a batch (rowset_numeric.h)
 */

#include "rowset_numeric.h"

#include <assert.h>
#include <string.h>

#include "error_manager.h"
#include "exec_test_hooks.h"
#include "object_representation.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

typedef __int128 rn_int128;
typedef unsigned __int128 rn_uint128;

#define RN_MAX_DIGITS_64   18	/* any value of so many digits fits an int64_t */
#define RN_MAX_DIGITS_128  38
#define RN_WORDS(cnt)      (((cnt) + 63U) / 64U)

static inline int
rn_header_scale (const unsigned char *bytes)
{
  return (bytes[1] & NUMERIC_HEADER_SCALE_SIGN_BIT_MASK) ? -(int) bytes[2] : (int) bytes[2];
}

/* the coefficient of a stored value of at most 38 digits */
static inline rn_uint128
rn_coefficient (const unsigned char *bytes, uint32_t size)
{
  uint64_t high, low;
  uint32_t last;

  switch (size)
    {
    case 4:
      return bytes[3];
    case 8:
      memcpy (&last, bytes + 4, sizeof (last));
      return ((uint64_t) bytes[3] << 32) | NUMERIC_BSWAP32 (last);
    case 12:
      memcpy (&low, bytes + 4, sizeof (low));
      return ((rn_uint128) bytes[3] << 64) | NUMERIC_BSWAP64 (low);
    case 16:
      memcpy (&last, bytes + 4, sizeof (last));
      memcpy (&low, bytes + 8, sizeof (low));
      return ((rn_uint128) (((uint64_t) bytes[3] << 32) | NUMERIC_BSWAP32 (last)) << 64) | NUMERIC_BSWAP64 (low);
    default:
      assert (size == 20 && bytes[3] == 0);
      memcpy (&high, bytes + 4, sizeof (high));
      memcpy (&low, bytes + 12, sizeof (low));
      return ((rn_uint128) NUMERIC_BSWAP64 (high) << 64) | NUMERIC_BSWAP64 (low);
    }
}

/* *INDENT-OFF* */
typedef enum rn_fit
{
  RN_FITS,
  RN_TOO_WIDE,			/* a value has more digits than the integer */
  RN_OTHER_SCALE		/* not all have the scale of the first */
} RN_FIT;

/* the integers of stored values, with the scale of all or, when they are mixed, brought to the greatest */
template <typename T, bool IS_MIXED>
static RN_FIT
rn_load_integers (const ROWSET_SLICE *slices, T *values, int scale, const uint64_t *wanted, uint32_t cnt)
{
  const int max_digits = sizeof (T) == sizeof (int64_t) ? RN_MAX_DIGITS_64 : RN_MAX_DIGITS_128;

  uint32_t row;

  return (RN_FIT) rowset_each_row (wanted, cnt, &row, [=] (uint32_t row)
{
    const unsigned char *const bytes = (const unsigned char *) slices[row].ptr;
    const int up = scale - rn_header_scale (bytes);
    T value;

    if (!IS_MIXED && up != 0)
      {
	return RN_OTHER_SCALE;
      }
    if ((bytes[1] & 0x7F) + up > max_digits)
      {
	return RN_TOO_WIDE;
      }
    value = (T) rn_coefficient (bytes, bytes[0] & 0x7FU);
    if (IS_MIXED)
      {
	value *= (T) numeric_pow10_u128.value[up];
      }
    values[row] = (bytes[0] & NUMERIC_VALUE_SIGN_BIT_MASK) ? -value : value;
    return RN_FITS;
  });
}

/* the values as T with one scale, that of the first or the greatest */
template <typename T>
static RN_FIT
rn_try_integers (ROWSET_NUM *num, T *values, const ROWSET_SLICE *slices, const uint64_t *wanted, uint32_t cnt)
{
  memset (values, 0, cnt * sizeof (*values));
  if (!num->is_mixed)
    {
      const RN_FIT fit = rn_load_integers<T, false> (slices, values, num->scale, wanted, cnt);

      if (fit != RN_OTHER_SCALE)
	{
	  return fit;
	}
      num->is_mixed = true;
      rowset_each_row (wanted, cnt, [&] (uint32_t row)
{
	const int scale = rn_header_scale ((const unsigned char *) slices[row].ptr);

	rowset_num_scales (num)[row] = (int16_t) scale;
	num->scale = (int16_t) MAX (num->scale, scale);
      });
    }
  return rn_load_integers<T, true> (slices, values, num->scale, wanted, cnt);
}
/* *INDENT-ON* */

static void
rn_load_raw (const ROWSET_SLICE * slices, NUMERIC_RAW * values, const uint64_t * wanted, uint32_t cnt)
{
  /* *INDENT-OFF* */
  rowset_each_row (wanted, cnt, [=] (uint32_t row)
    {
      const unsigned char *const bytes = (const unsigned char *) slices[row].ptr;
      NUMERIC_RAW *const raw = &values[row];

      (void) numeric_repr_read_disk (raw->digits, bytes + NUMERIC_HEADER_SIZE, bytes[0] & 0x7F);
      raw->is_negative = (bytes[0] & NUMERIC_VALUE_SIGN_BIT_MASK) != 0;
      raw->precision = bytes[1] & 0x7F;
      raw->scale = (int16_t) rn_header_scale (bytes);
    });
  /* *INDENT-ON* */
}

/*
 * rowset_num_load () - the numbers of a column
 *   num(out): num->cap is set
 *   col(in): NUMERIC, or SHORT, INTEGER or BIGINT, which are numbers of scale 0; a constant one has only its row 0 asked for
 *   wanted(in): the rows that are asked for and are not NULL
 */
void
rowset_num_load (ROWSET_NUM * num, const ROWSET_COL * col, const uint64_t * wanted, uint32_t cnt)
{
  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;
  int64_t *const values = rowset_num_int64 (num);
  uint32_t w = 0;

  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_NUMBERS_MADE);
  num->form = RNUM_INT64;
  num->is_mixed = false;
  num->scale = 0;
  while (w < RN_WORDS (cnt) && wanted[w] == 0)
    {
      w++;
    }
  if (col->type_id != DB_TYPE_NUMERIC || w == RN_WORDS (cnt))
    {
      memset (values, 0, cnt * sizeof (*values));
      /* *INDENT-OFF* */
      rowset_each_row (wanted, cnt, [=] (uint32_t row)
	{
	  values[row] = col->type_id == DB_TYPE_INTEGER ? ((const int *) col->data)[row]
	    : col->type_id == DB_TYPE_BIGINT ? ((const DB_BIGINT *) col->data)[row] : ((const short *) col->data)[row];
	});
      /* *INDENT-ON* */
      return;
    }

  /* the values of a column NUMERIC (p, s) have one scale */
  num->scale =
    (int16_t) rn_header_scale ((const unsigned char *) slices[w * 64U + (uint32_t) __builtin_ctzll (wanted[w])].ptr);
  if (rn_try_integers (num, values, slices, wanted, cnt) == RN_FITS)
    {
      return;
    }
  num->form = RNUM_INT128;
  if (rn_try_integers (num, rowset_num_int128 (num), slices, wanted, cnt) == RN_FITS)
    {
      return;
    }
  num->form = RNUM_RAW;
  num->is_mixed = false;
  rn_load_raw (slices, rowset_num_raw (num), wanted, cnt);
}

static inline void
rn_put_coefficient (unsigned char *digits, rn_uint128 coefficient)
{
  const uint64_t high = NUMERIC_BSWAP64 ((uint64_t) (coefficient >> 64));
  const uint64_t low = NUMERIC_BSWAP64 ((uint64_t) coefficient);

  digits[0] = 0;
  memcpy (digits + 1, &high, sizeof (high));
  memcpy (digits + 9, &low, sizeof (low));
}

/* an integer with the scale the value has of its own */
static inline rn_uint128
rn_own_coefficient (const ROWSET_NUM * num, uint32_t row, bool * is_negative, int *scale)
{
  const rn_int128 value = num->form == RNUM_INT64 ? rowset_num_int64 (num)[row] : rowset_num_int128 (num)[row];
  rn_uint128 coefficient = value < 0 ? -(rn_uint128) value : (rn_uint128) value;

  *is_negative = value < 0;
  *scale = num->scale;
  if (num->is_mixed)
    {
      *scale = rowset_num_scales (num)[row];
      if (*scale != num->scale)
	{
	  /* what it was multiplied with; a product that is 0 has the scale 0 */
	  coefficient = coefficient == 0 ? 0 : coefficient / numeric_pow10_u128.value[num->scale - *scale];
	}
    }
  return coefficient;
}

static inline int
rn_count_digits (rn_uint128 coefficient)
{
  const uint64_t high = (uint64_t) (coefficient >> 64);
  const int bits = high != 0 ? 128 - NUMERIC_CLZ64 (high) : 64 - NUMERIC_CLZ64 ((uint64_t) coefficient | 1);
  int digits = ((bits - 1) * 1233 >> 12) + 1;

  while (digits <= NUMERIC_POW10_U128_MAX && coefficient >= numeric_pow10_u128.value[digits])
    {
      digits++;
    }
  return digits;
}

/* the value of a row as an operand of a core; room is for an integer */
static inline NUMERIC_VIEW
rn_view (const ROWSET_NUM * num, uint32_t row, unsigned char *room)
{
  NUMERIC_VIEW view;

  if (num->form == RNUM_RAW)
    {
      const NUMERIC_RAW *const raw = &rowset_num_raw (num)[row];

      view.digits = raw->digits;
      view.precision = raw->precision;
      view.scale = raw->scale;
      view.is_negative = raw->is_negative;
    }
  else
    {
      const rn_uint128 coefficient = rn_own_coefficient (num, row, &view.is_negative, &view.scale);

      rn_put_coefficient (room, coefficient);
      view.digits = room;
      view.precision = rn_count_digits (coefficient);
    }
  return view;
}

static int
rn_compute_raw (ROWSET_NUM_OP op, const ROWSET_NUM * a, uint32_t a_mask, const ROWSET_NUM * b, uint32_t b_mask,
		ROWSET_NUM * dst, const uint64_t * wanted, uint32_t cnt, uint64_t * nulls, uint32_t * error_row)
{
  static const int errors[] = { ER_QPROC_OVERFLOW_ADDITION, ER_QPROC_OVERFLOW_SUBTRACTION,
    ER_QPROC_OVERFLOW_MULTIPLICATION, ER_QPROC_OVERFLOW_DIVISION
  };
  NUMERIC_RAW *const values = rowset_num_raw (dst);
  unsigned char room[2][DB_NUMERIC_BUF_SIZE];

  dst->form = RNUM_RAW;
  dst->is_mixed = false;
  /* *INDENT-OFF* */
  return rowset_each_row (wanted, cnt, error_row, [&] (uint32_t row) -> int
    {
      const NUMERIC_VIEW x = rn_view (a, row & a_mask, room[0]), y = rn_view (b, row & b_mask, room[1]);
      int error;

      if (op == RNUM_DIV && y.precision == 1 && y.digits[DB_NUMERIC_BUF_SIZE - 1] == 0)
	{
	  return ER_QPROC_ZERO_DIVIDE;
	}
      error = op == RNUM_MUL ? numeric_raw_mul (&x, &y, &values[row])
	: op == RNUM_DIV ? numeric_raw_div (&x, &y, &values[row]) : numeric_raw_add (&x, &y, op == RNUM_SUB, &values[row]);
      if (error != NO_ERROR)
	{
	  er_clear ();		/* a warning */
	  return errors[op];
	}
      if (values[row].scale < DB_MIN_NUMERIC_SCALE)
	{
	  nulls[row / 64U] |= (uint64_t) 1 << (row % 64U);	/* as float_numeric_db_value_mul () */
	}
      return NO_ERROR;
    });
  /* *INDENT-ON* */
}

/* *INDENT-OFF* */
/* the loop for one shape of the two sides; the compiler sees A and B as arrays or as one value. false: a value does not fit */
template <typename T, typename A, typename B>
static inline bool
rn_loop (ROWSET_NUM_OP op, const A *__restrict a, uint32_t a_mask, T a_up, const B *__restrict b, uint32_t b_mask, T b_up,
	 T *__restrict d, uint32_t cnt)
{
  bool overflow = false;
  T x, y;

  if (op == RNUM_MUL)
    {
      for (uint32_t row = 0; row < cnt; row++)
	{
	  overflow |= __builtin_mul_overflow ((T) a[row & a_mask], (T) b[row & b_mask], &d[row]);
	}
    }
  else if (a_up == 1 && b_up == 1)
    {
      for (uint32_t row = 0; row < cnt; row++)
	{
	  overflow |= op == RNUM_ADD ? __builtin_add_overflow ((T) a[row & a_mask], (T) b[row & b_mask], &d[row])
	    : __builtin_sub_overflow ((T) a[row & a_mask], (T) b[row & b_mask], &d[row]);
	}
    }
  else
    {
      for (uint32_t row = 0; row < cnt; row++)
	{
	  overflow |= __builtin_mul_overflow ((T) a[row & a_mask], a_up, &x);
	  overflow |= __builtin_mul_overflow ((T) b[row & b_mask], b_up, &y);
	  overflow |= op == RNUM_ADD ? __builtin_add_overflow (x, y, &d[row]) : __builtin_sub_overflow (x, y, &d[row]);
	}
    }
  return !overflow;
}

template <typename T>
static bool
rn_compute_integers (ROWSET_NUM_OP op, const ROWSET_NUM *a, uint32_t a_mask, const ROWSET_NUM *b, uint32_t b_mask, T *d,
		     int a_up, int b_up, uint32_t cnt)
{
  const int most = sizeof (T) == sizeof (int64_t) ? RN_MAX_DIGITS_64 : RN_MAX_DIGITS_128;

  if (a_up > most || b_up > most)
    {
      return false;
    }
  const T x = (T) numeric_pow10_u128.value[a_up], y = (T) numeric_pow10_u128.value[b_up];

  if (a->form == RNUM_INT64)
    {
      return b->form == RNUM_INT64
	     ? rn_loop<T> (op, rowset_num_int64 (a), a_mask, x, rowset_num_int64 (b), b_mask, y, d, cnt)
	     : rn_loop<T> (op, rowset_num_int64 (a), a_mask, x, rowset_num_int128 (b), b_mask, y, d, cnt);
    }
  return b->form == RNUM_INT64
	 ? rn_loop<T> (op, rowset_num_int128 (a), a_mask, x, rowset_num_int64 (b), b_mask, y, d, cnt)
	 : rn_loop<T> (op, rowset_num_int128 (a), a_mask, x, rowset_num_int128 (b), b_mask, y, d, cnt);
}
/* *INDENT-ON* */

/* the scale each value of a sum or a product has of its own. false: an integer cannot say it. A product that is 0 has the scale 0,
 * which can be above that of all, and one with a scale below DB_MIN_NUMERIC_SCALE is NULL */
static bool
rn_settle_scales (ROWSET_NUM_OP op, const ROWSET_NUM * a, uint32_t a_mask, const ROWSET_NUM * b, uint32_t b_mask,
		  ROWSET_NUM * dst, const uint64_t * wanted, uint32_t cnt)
{
  int16_t *const scales = rowset_num_scales (dst);
  bool has_zero = false;
  int least = dst->scale;

  if (op == RNUM_MUL)
    {
      /* *INDENT-OFF* */
      rowset_each_row (wanted, cnt, [&] (uint32_t row)
	{
	  has_zero |= dst->form == RNUM_INT64 ? rowset_num_int64 (dst)[row] == 0 : rowset_num_int128 (dst)[row] == 0;
	});
      /* *INDENT-ON* */
    }
  dst->is_mixed = a->is_mixed || b->is_mixed || has_zero;
  if (!dst->is_mixed)
    {
      return true;
    }
  /* *INDENT-OFF* */
  rowset_each_row (wanted, cnt, [&] (uint32_t row)
    {
      const int x = a->is_mixed ? rowset_num_scales (a)[row & a_mask] : a->scale;
      const int y = b->is_mixed ? rowset_num_scales (b)[row & b_mask] : b->scale;
      const bool is_zero = dst->form == RNUM_INT64 ? rowset_num_int64 (dst)[row] == 0 : rowset_num_int128 (dst)[row] == 0;
      const int scale = op != RNUM_MUL ? MAX (x, y) : is_zero ? 0 : x + y;

      scales[row] = (int16_t) scale;
      least = MIN (least, scale);
    });
  /* *INDENT-ON* */
  return !(has_zero && dst->scale < 0) && least >= DB_MIN_NUMERIC_SCALE;
}

/*
 * rowset_num_compute () - a op b for the rows of a batch
 *   return: NO_ERROR, or the error of the first row that raises one, which is not set
 *   a_is_const(in), b_is_const(in): it has one value
 *   dst(out): dst->cap is set; it is neither a nor b
 *   wanted(in): the rows that are asked for and have both operands
 *   nulls(in/out): gets the bit of a product whose scale is below DB_MIN_NUMERIC_SCALE, which is NULL
 *   error_row(out): the row of the error; the rows before it have their values
 */
int
rowset_num_compute (ROWSET_NUM_OP op, const ROWSET_NUM * a, bool a_is_const, const ROWSET_NUM * b, bool b_is_const,
		    ROWSET_NUM * dst, const uint64_t * wanted, uint32_t cnt, uint64_t * nulls, uint32_t * error_row)
{
  const uint32_t a_mask = a_is_const ? 0 : UINT32_MAX, b_mask = b_is_const ? 0 : UINT32_MAX;
  const int scale = op == RNUM_MUL ? a->scale + b->scale : MAX (a->scale, b->scale);
  const int a_up = op == RNUM_MUL ? 0 : scale - a->scale, b_up = op == RNUM_MUL ? 0 : scale - b->scale;

  assert (dst != a && dst != b);
  if (op != RNUM_DIV && a->form != RNUM_RAW && b->form != RNUM_RAW && scale <= DB_MAX_NUMERIC_SCALE
      && scale >= DB_MIN_NUMERIC_SCALE)
    {
      dst->scale = (int16_t) scale;
      dst->form = RNUM_INT64;
      if (a->form == RNUM_INT128 || b->form == RNUM_INT128
	  || !rn_compute_integers < int64_t > (op, a, a_mask, b, b_mask, rowset_num_int64 (dst), a_up, b_up, cnt))
	{
	  dst->form = RNUM_INT128;
	  if (!rn_compute_integers < rn_int128 > (op, a, a_mask, b, b_mask, rowset_num_int128 (dst), a_up, b_up, cnt))
	    {
	      dst->form = RNUM_RAW;
	    }
	}
      if (dst->form != RNUM_RAW && rn_settle_scales (op, a, a_mask, b, b_mask, dst, wanted, cnt))
	{
	  return NO_ERROR;
	}
    }
  return rn_compute_raw (op, a, a_mask, b, b_mask, dst, wanted, cnt, nulls, error_row);
}

/* *INDENT-OFF* */
/* false: a value does not fit T with the scale of both */
template <typename T, typename A, typename B>
static inline bool
rn_compare_loop (const A *__restrict a, uint32_t a_mask, T a_up, const B *__restrict b, uint32_t b_mask, T b_up,
		 uint64_t *__restrict less, uint64_t *__restrict equal, uint32_t cnt)
{
  bool overflow = false;

  for (uint32_t w = 0, first = 0; first < cnt; w++, first += 64U)
    {
      const uint32_t n = cnt - first < 64U ? cnt - first : 64U;
      uint64_t lt = 0, eq = 0;

      for (uint32_t i = 0; i < n; i++)
	{
	  T x = (T) a[(first + i) & a_mask], y = (T) b[(first + i) & b_mask];

	  if (a_up != 1 || b_up != 1)
	    {
	      overflow |= __builtin_mul_overflow (x, a_up, &x);
	      overflow |= __builtin_mul_overflow (y, b_up, &y);
	    }
	  lt |= (uint64_t) (x < y) << i;
	  eq |= (uint64_t) (x == y) << i;
	}
      less[w] = lt;
      equal[w] = eq;
    }
  return !overflow;
}

template <typename T>
static bool
rn_compare_integers (const ROWSET_NUM *a, uint32_t a_mask, const ROWSET_NUM *b, uint32_t b_mask, uint64_t *less,
		     uint64_t *equal, int a_up, int b_up, uint32_t cnt)
{
  const int most = sizeof (T) == sizeof (int64_t) ? RN_MAX_DIGITS_64 : RN_MAX_DIGITS_128;

  if (a_up > most || b_up > most)
    {
      return false;
    }
  const T x = (T) numeric_pow10_u128.value[a_up], y = (T) numeric_pow10_u128.value[b_up];

  if (a->form == RNUM_INT64)
    {
      return b->form == RNUM_INT64
	     ? rn_compare_loop<T> (rowset_num_int64 (a), a_mask, x, rowset_num_int64 (b), b_mask, y, less, equal, cnt)
	     : rn_compare_loop<T> (rowset_num_int64 (a), a_mask, x, rowset_num_int128 (b), b_mask, y, less, equal, cnt);
    }
  return b->form == RNUM_INT64
	 ? rn_compare_loop<T> (rowset_num_int128 (a), a_mask, x, rowset_num_int64 (b), b_mask, y, less, equal, cnt)
	 : rn_compare_loop<T> (rowset_num_int128 (a), a_mask, x, rowset_num_int128 (b), b_mask, y, less, equal, cnt);
}
/* *INDENT-ON* */

/*
 * rowset_num_compare () - which rows have a < b and which a = b
 *   less(out), equal(out): a bit for each row; only those of wanted have a meaning
 */
void
rowset_num_compare (const ROWSET_NUM * a, bool a_is_const, const ROWSET_NUM * b, bool b_is_const, uint64_t * less,
		    uint64_t * equal, const uint64_t * wanted, uint32_t cnt)
{
  const uint32_t a_mask = a_is_const ? 0 : UINT32_MAX, b_mask = b_is_const ? 0 : UINT32_MAX;
  const int scale = MAX (a->scale, b->scale);
  unsigned char room[2][DB_NUMERIC_BUF_SIZE];

  if (a->form != RNUM_RAW && b->form != RNUM_RAW
      && ((a->form == RNUM_INT64 && b->form == RNUM_INT64
	   && rn_compare_integers < int64_t > (a, a_mask, b, b_mask, less, equal, scale - a->scale, scale - b->scale,
					       cnt))
	  || rn_compare_integers < rn_int128 > (a, a_mask, b, b_mask, less, equal, scale - a->scale, scale - b->scale,
						cnt)))
    {
      return;
    }
  memset (less, 0, RN_WORDS (cnt) * sizeof (*less));
  memset (equal, 0, RN_WORDS (cnt) * sizeof (*equal));
  /* *INDENT-OFF* */
  rowset_each_row (wanted, cnt, [&] (uint32_t row)
    {
      const NUMERIC_VIEW x = rn_view (a, row & a_mask, room[0]), y = rn_view (b, row & b_mask, room[1]);
      const int order = numeric_raw_compare (&x, &y);

      less[row / 64U] |= (uint64_t) (order < 0) << (row % 64U);
      equal[row / 64U] |= (uint64_t) (order == 0) << (row % 64U);
    });
  /* *INDENT-ON* */
}

/*
 * rowset_num_store () - the stored form of the numbers (rowset.h)
 *   return: NO_ERROR or ER_OUT_OF_VIRTUAL_MEMORY
 *   arena(in/out): takes the bytes, in one piece
 */
int
rowset_num_store (const ROWSET_NUM * num, ROWSET_ARENA * arena, ROWSET_SLICE * slices, const uint64_t * wanted,
		  uint32_t cnt)
{
  unsigned char room[DB_NUMERIC_BUF_SIZE];
  uint32_t rows = 0, w;
  char *bytes;

  for (w = 0; w < RN_WORDS (cnt); w++)
    {
      rows += (uint32_t) __builtin_popcountll (wanted[w]);
    }
  bytes = (char *) rowset_arena_alloc (arena, (size_t) rows * (NUMERIC_HEADER_SIZE + DB_NUMERIC_BUF_SIZE));
  if (bytes == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  /* *INDENT-OFF* */
  rowset_each_row (wanted, cnt, [&] (uint32_t row)
    {
      const NUMERIC_VIEW view = rn_view (num, row, room);
      const int size = numeric_repr_disk_size_by_precision (view.precision);

      bytes[0] = (char) (size | (view.is_negative ? NUMERIC_VALUE_SIGN_BIT_MASK : 0));
      bytes[1] = (char) (view.precision | (view.scale < 0 ? NUMERIC_HEADER_SCALE_SIGN_BIT_MASK : 0));
      bytes[2] = (char) (view.scale < 0 ? -view.scale : view.scale);
      numeric_repr_write_disk ((unsigned char *) bytes + NUMERIC_HEADER_SIZE, view.digits, size);
      slices[row].ptr = bytes;
      slices[row].len = (uint32_t) size;
      slices[row].flags = 0;
      bytes += size;
    });
  /* *INDENT-ON* */
  return NO_ERROR;
}
