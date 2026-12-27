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

  return (RN_FIT) rowset_each_row<true> (wanted, cnt, &row, [=] (uint32_t row)
  {
    const unsigned char *const bytes = (const unsigned char *) slices[row].ptr;
    rn_uint128 coefficient;
    int own_scale, up;
    bool is_negative;
    T value;

    if (!rowset_num_stored_integer (bytes, &coefficient, &own_scale, &is_negative))
      {
	return RN_TOO_WIDE;
      }
    up = scale - own_scale;
    if (!IS_MIXED && up != 0)
      {
	return RN_OTHER_SCALE;
      }
    if (up > max_digits || coefficient >= numeric_pow10_u128.value[max_digits - up])
      {
	return RN_TOO_WIDE;
      }
    value = (T) coefficient;
    if (IS_MIXED)
      {
	value *= (T) numeric_pow10_u128.value[up];
      }
    values[row] = is_negative ? -value : value;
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
	const int scale = rowset_num_stored_scale ((const unsigned char *) slices[row].ptr);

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
      rowset_num_stored_read ((const unsigned char *) slices[row].ptr, &values[row]);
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
    (int16_t) rowset_num_stored_scale ((const unsigned char *)
				       slices[w * 64U + (uint32_t) __builtin_ctzll (wanted[w])].ptr);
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

/* *INDENT-OFF* */
/* f (row, value) for the wanted rows of a column of SHORT, INTEGER or BIGINT */
template <typename F>
static inline void
rn_each_integer (const ROWSET_COL *col, const uint64_t *wanted, uint32_t cnt, F f)
{
  const void *const data = col->data;

  switch (col->type_id)
    {
    case DB_TYPE_SHORT:
      rowset_each_row<true> (wanted, cnt, [=] (uint32_t row) { f (row, ((const short *) data)[row]); });
      break;
    case DB_TYPE_INTEGER:
      rowset_each_row<true> (wanted, cnt, [=] (uint32_t row) { f (row, ((const int *) data)[row]); });
      break;
    default:
      assert (col->type_id == DB_TYPE_BIGINT);
      rowset_each_row<true> (wanted, cnt, [=] (uint32_t row) { f (row, ((const DB_BIGINT *) data)[row]); });
      break;
    }
}

template <typename T>
static bool
rn_load_scaled (const ROWSET_COL *col, int scale, const uint64_t *wanted, uint32_t cnt, T *values)
{
  const int max_digits = sizeof (T) == sizeof (int64_t) ? RN_MAX_DIGITS_64 : RN_MAX_DIGITS_128;
  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;
  uint32_t row;

  if (col->type_id != DB_TYPE_NUMERIC)
    {
      const T unit = (T) numeric_pow10_u128.value[scale];

      rn_each_integer (col, wanted, cnt, [=] (uint32_t row, int64_t value) { values[row] = value * unit; });
      return true;
    }
  return rowset_each_row<true> (wanted, cnt, &row, [=] (uint32_t row) -> int
  {
    const unsigned char *const bytes = (const unsigned char *) slices[row].ptr;
    rn_uint128 coefficient;
    int own_scale, up;
    bool is_negative;
    T value;

    if (!rowset_num_stored_integer (bytes, &coefficient, &own_scale, &is_negative))
      {
	return RN_TOO_WIDE;
      }
    up = scale - own_scale;
    if (up < 0 || up > max_digits || coefficient >= numeric_pow10_u128.value[max_digits - up])
      {
	return RN_TOO_WIDE;
      }
    value = (T) coefficient * (T) numeric_pow10_u128.value[up];
    values[row] = is_negative ? -value : value;
    return RN_FITS;
  }) == RN_FITS;
}
/* *INDENT-ON* */

/*
 * rowset_num_load_scaled () - the integers of a column's values, all with one scale
 *   return: false when a value has a greater scale, or more digits than the integer; who settles the scale by the domains
 *	     never sees it
 *   col(in): NUMERIC, SHORT, INTEGER or BIGINT; of a constant one only row 0 is asked for
 *   is_wide(in): __int128 with up to 38 digits, else int64_t with up to 18, and a BIGINT of scale 0
 *   wanted(in): the rows that are asked for and are not NULL
 *   values(out): of the wanted rows only
 */
bool
rowset_num_load_scaled (const ROWSET_COL * col, int scale, bool is_wide, const uint64_t * wanted, uint32_t cnt,
			void *values)
{
  assert (scale >= 0 && scale <= (is_wide ? RN_MAX_DIGITS_128 : RN_MAX_DIGITS_64));
  return is_wide ? rn_load_scaled (col, scale, wanted, cnt, (rn_int128 *) values)
    : rn_load_scaled (col, scale, wanted, cnt, (int64_t *) values);
}

/* coefficient + top * 2^128, with the scale and the sign, without the zeros at its end */
static void
rn_put_decimal (rn_uint128 coefficient, uint64_t top, int scale, bool is_negative, ROWSET_NUM_DECIMAL * to)
{
  int zeros;

  while (top != 0)
    {
      const rn_uint128 upper = ((rn_uint128) top << 64) | (uint64_t) (coefficient >> 64);
      const rn_uint128 lower = (upper % 10U << 64) | (uint64_t) coefficient;

      if (lower % 10U != 0)
	{
	  break;
	}
      top = (uint64_t) (upper / 10U >> 64);
      coefficient = ((upper / 10U) << 64) | (uint64_t) (lower / 10U);
      scale--;
    }
  if (top == 0 && coefficient == 0)
    {
      scale = 0;
      is_negative = false;
    }
  else if (top == 0)
    {
      for (zeros = 32; zeros > 0; zeros /= 2)
	{
	  /* what 10^n divides has n zero bits at its end */
	  if (((uint64_t) coefficient & (((uint64_t) 1 << zeros) - 1)) == 0
	      && coefficient % numeric_pow10_u128.value[zeros] == 0)
	    {
	      coefficient /= numeric_pow10_u128.value[zeros];
	      scale -= zeros;
	    }
	}
    }
  to->low = (uint64_t) coefficient;
  to->high = (uint64_t) (coefficient >> 64);
  to->rest = top << 32 | (uint64_t) (uint16_t) scale << 1 | (is_negative ? 1 : 0);
}

/*
 * rowset_num_load_decimal () - a column's values in the one form that equal values have, of whatever scales
 *   col(in), wanted(in), values(out): as in rowset_num_load_scaled ()
 */
void
rowset_num_load_decimal (const ROWSET_COL * col, const uint64_t * wanted, uint32_t cnt, ROWSET_NUM_DECIMAL * values)
{
  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;

  /* *INDENT-OFF* */
  if (col->type_id != DB_TYPE_NUMERIC)
    {
      rn_each_integer (col, wanted, cnt, [=] (uint32_t row, int64_t value)
	{
	  rn_put_decimal (value < 0 ? -(uint64_t) value : (uint64_t) value, 0, 0, value < 0, &values[row]);
	});
      return;
    }
  rowset_each_row (wanted, cnt, [=] (uint32_t row)
    {
      NUMERIC_RAW raw;
      uint64_t high, low;

      rowset_num_stored_read ((const unsigned char *) slices[row].ptr, &raw);
      memcpy (&high, raw.digits + 1, sizeof (high));
      memcpy (&low, raw.digits + 9, sizeof (low));
      rn_put_decimal (((rn_uint128) NUMERIC_BSWAP64 (high) << 64) | NUMERIC_BSWAP64 (low), raw.digits[0], raw.scale,
		      raw.is_negative, &values[row]);
    });
  /* *INDENT-ON* */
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

/* *INDENT-OFF* */
/* core (x, y, &value): one of the cores of numeric_opfunc.c; error: what a refusal of it is */
template <typename CORE>
static int
rn_compute_raw (const ROWSET_NUM * a, uint32_t a_mask, const ROWSET_NUM * b, uint32_t b_mask, ROWSET_NUM * dst,
		const uint64_t * wanted, uint32_t cnt, uint64_t * nulls, uint32_t * error_row, int refused, CORE core)
{
  NUMERIC_RAW *const values = rowset_num_raw (dst);
  unsigned char room[2][DB_NUMERIC_BUF_SIZE];

  dst->form = RNUM_RAW;
  dst->is_mixed = false;
  return rowset_each_row (wanted, cnt, error_row, [&] (uint32_t row) -> int
    {
      const NUMERIC_VIEW x = rn_view (a, row & a_mask, room[0]), y = rn_view (b, row & b_mask, room[1]);
      const int error = core (x, y, &values[row]);

      if (error != NO_ERROR)
	{
	  er_clear ();		/* a warning */
	  return error == ER_QPROC_ZERO_DIVIDE ? error : refused;
	}
      if (values[row].scale < DB_MIN_NUMERIC_SCALE)
	{
	  nulls[row / 64U] |= (uint64_t) 1 << (row % 64U);	/* as float_numeric_db_value_mul () */
	}
      return NO_ERROR;
    });
}
/* *INDENT-ON* */

/* *INDENT-OFF* */
/* d = f (a, b) for the rows; true when one overflows. f is compiled into the loop */
template <typename T, typename A, typename B, typename F>
static inline __attribute__ ((always_inline)) bool
rn_each (const A *__restrict a, uint32_t a_mask, const B *__restrict b, uint32_t b_mask, T *__restrict d, uint32_t cnt, F f)
{
  bool overflow = false;

  for (uint32_t row = 0; row < cnt; row++)
    {
      overflow |= f ((T) a[row & a_mask], (T) b[row & b_mask], &d[row]);
    }
  return overflow;
}

/* the loops for one shape of the two sides; the compiler sees A and B as arrays or as one value. false: a value does not fit */
template <typename T, typename A, typename B>
static inline bool
rn_loop (ROWSET_NUM_OP op, const A *__restrict a, uint32_t a_mask, T a_up, const B *__restrict b, uint32_t b_mask, T b_up,
	 T *__restrict d, uint32_t cnt)
{
  const auto add = [] (T x, T y, T *z) { return __builtin_add_overflow (x, y, z); };
  const auto sub = [] (T x, T y, T *z) { return __builtin_sub_overflow (x, y, z); };
  /* ... of what has the scale of the result */
  const auto scaled = [=] (auto f)
    {
      return [=] (T x, T y, T *z)
	{
	  const bool a_is_out = __builtin_mul_overflow (x, a_up, &x), b_is_out = __builtin_mul_overflow (y, b_up, &y);

	  return a_is_out | b_is_out | f (x, y, z);
	};
    };

  if (op == RNUM_MUL)
    {
      return !rn_each (a, a_mask, b, b_mask, d, cnt, [] (T x, T y, T *z) { return __builtin_mul_overflow (x, y, z); });
    }
  if (a_up == 1 && b_up == 1)
    {
      return op == RNUM_ADD ? !rn_each (a, a_mask, b, b_mask, d, cnt, add) : !rn_each (a, a_mask, b, b_mask, d, cnt, sub);
    }
  return op == RNUM_ADD ? !rn_each (a, a_mask, b, b_mask, d, cnt, scaled (add))
    : !rn_each (a, a_mask, b, b_mask, d, cnt, scaled (sub));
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

/* *INDENT-OFF* */
/* the scale each value of a sum or a product has of its own. false: an integer cannot say it. A product that is 0 has the scale 0,
 * which can be above that of all, and one with a scale below DB_MIN_NUMERIC_SCALE is NULL */
template <typename T>
static bool
rn_settle_scales (const T *values, ROWSET_NUM_OP op, const ROWSET_NUM *a, uint32_t a_mask, const ROWSET_NUM *b,
		  uint32_t b_mask, ROWSET_NUM *dst, const uint64_t *wanted, uint32_t cnt)
{
  bool has_zero = false;

  if (op == RNUM_MUL)
    {
      rowset_each_row<true> (wanted, cnt, [&] (uint32_t row) { has_zero |= values[row] == 0; });
    }
  dst->is_mixed = a->is_mixed || b->is_mixed || has_zero;
  if (!dst->is_mixed)
    {
      return true;
    }

  /* a side with one scale is read as one with a scale for each row */
  const int16_t *const a_scales = a->is_mixed ? rowset_num_scales (a) : &a->scale;
  const int16_t *const b_scales = b->is_mixed ? rowset_num_scales (b) : &b->scale;
  int16_t *const scales = rowset_num_scales (dst);
  int least = dst->scale;

  a_mask = a->is_mixed ? a_mask : 0;
  b_mask = b->is_mixed ? b_mask : 0;
  if (op == RNUM_MUL)
    {
      rowset_each_row (wanted, cnt, [&] (uint32_t row)
	{
	  const int scale = values[row] == 0 ? 0 : a_scales[row & a_mask] + b_scales[row & b_mask];

	  scales[row] = (int16_t) scale;
	  least = MIN (least, scale);
	});
    }
  else
    {
      rowset_each_row (wanted, cnt, [&] (uint32_t row)
	{
	  const int scale = MAX (a_scales[row & a_mask], b_scales[row & b_mask]);

	  scales[row] = (int16_t) scale;
	  least = MIN (least, scale);
	});
    }
  return !(has_zero && dst->scale < 0) && least >= DB_MIN_NUMERIC_SCALE;
}
/* *INDENT-ON* */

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
      if ((dst->form == RNUM_INT64
	   && rn_settle_scales (rowset_num_int64 (dst), op, a, a_mask, b, b_mask, dst, wanted, cnt))
	  || (dst->form == RNUM_INT128
	      && rn_settle_scales (rowset_num_int128 (dst), op, a, a_mask, b, b_mask, dst, wanted, cnt)))
	{
	  return NO_ERROR;
	}
    }
  /* *INDENT-OFF* */
  switch (op)
    {
    case RNUM_ADD:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, nulls, error_row, ER_QPROC_OVERFLOW_ADDITION,
			     [] (const NUMERIC_VIEW &x, const NUMERIC_VIEW &y, NUMERIC_RAW *z)
			     { return numeric_raw_add (&x, &y, false, z); });
    case RNUM_SUB:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, nulls, error_row, ER_QPROC_OVERFLOW_SUBTRACTION,
			     [] (const NUMERIC_VIEW &x, const NUMERIC_VIEW &y, NUMERIC_RAW *z)
			     { return numeric_raw_add (&x, &y, true, z); });
    case RNUM_MUL:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, nulls, error_row, ER_QPROC_OVERFLOW_MULTIPLICATION,
			     [] (const NUMERIC_VIEW &x, const NUMERIC_VIEW &y, NUMERIC_RAW *z)
			     { return numeric_raw_mul (&x, &y, z); });
    default:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, nulls, error_row, ER_QPROC_OVERFLOW_DIVISION,
			     [] (const NUMERIC_VIEW &x, const NUMERIC_VIEW &y, NUMERIC_RAW *z)
			     {
			       return y.precision == 1 && y.digits[DB_NUMERIC_BUF_SIZE - 1] == 0 ? ER_QPROC_ZERO_DIVIDE
				 : numeric_raw_div (&x, &y, z);
			     });
    }
  /* *INDENT-ON* */
}

/* *INDENT-OFF* */
/* false: a value does not fit T with the scale of both */
template <bool IS_SCALED, typename T, typename A, typename B>
static bool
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

	  if (IS_SCALED)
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

template <typename T, typename A, typename B>
static inline bool
rn_compare_shape (const A *a, uint32_t a_mask, T a_up, const B *b, uint32_t b_mask, T b_up, uint64_t *less, uint64_t *equal,
		  uint32_t cnt)
{
  return a_up == 1 && b_up == 1 ? rn_compare_loop<false> (a, a_mask, a_up, b, b_mask, b_up, less, equal, cnt)
    : rn_compare_loop<true> (a, a_mask, a_up, b, b_mask, b_up, less, equal, cnt);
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
	     ? rn_compare_shape<T> (rowset_num_int64 (a), a_mask, x, rowset_num_int64 (b), b_mask, y, less, equal, cnt)
	     : rn_compare_shape<T> (rowset_num_int64 (a), a_mask, x, rowset_num_int128 (b), b_mask, y, less, equal, cnt);
    }
  return b->form == RNUM_INT64
	 ? rn_compare_shape<T> (rowset_num_int128 (a), a_mask, x, rowset_num_int64 (b), b_mask, y, less, equal, cnt)
	 : rn_compare_shape<T> (rowset_num_int128 (a), a_mask, x, rowset_num_int128 (b), b_mask, y, less, equal, cnt);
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
  bytes = (char *) rowset_arena_alloc (arena, (size_t) rows * ROWSET_NUM_STORED_MAX);
  if (bytes == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  /* *INDENT-OFF* */
  rowset_each_row<true> (wanted, cnt, [&] (uint32_t row)
    {
      const uint32_t size = rowset_num_stored_write (rn_view (num, row, room), (unsigned char *) bytes);

      slices[row].ptr = bytes;
      slices[row].len = size;
      slices[row].flags = 0;
      bytes += size;
    });
  /* *INDENT-ON* */
  return NO_ERROR;
}
