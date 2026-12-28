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

#if defined (__SSE2__)
#include <emmintrin.h>
#endif

#include "error_manager.h"
#include "exec_test_hooks.h"
#include "object_primitive.h"
#include "object_representation.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

typedef __int128 rn_int128;
typedef unsigned __int128 rn_uint128;

#define RN_MAX_DIGITS_64   18	/* any value of so many digits fits an int64_t */
#define RN_MAX_DIGITS_128  38
#define RN_WORDS(cnt)      (((cnt) + 63U) / 64U)

/* *INDENT-OFF* */
/* what the count of the compared bytes and the sign say of a value of up to 16 pairs: the bytes to keep, and what to subtract from each
 * once those of a negative value are turned (~(101 - P) = P + 154). In two words, the greatest pair first */
struct rn_shape
{
  uint64_t keep[2];
  uint64_t bias[2];
};

struct rn_shapes
{
  rn_shape of[2][NUMERIC_DISK_MAX_SIZE];

  constexpr rn_shapes () : of ()
  {
    for (int negative = 0; negative < 2; negative++)
      {
	for (int size = 0; size < NUMERIC_DISK_MAX_SIZE; size++)
	  {
	    const int pairs = size - 1 - negative;

	    for (int word = 0; word < 2; word++)
	      {
		const int here = pairs - 8 * word;
		const uint64_t keep = here <= 0 ? 0 : here >= 8 ? ~(uint64_t) 0 : ~(~(uint64_t) 0 >> (8 * here));

		of[negative][size].keep[word] = keep;
		of[negative][size].bias[word] = keep & 0x0101010101010101ULL * (negative ? 154 : 1);
	      }
	  }
      }
  }
};
static constexpr rn_shapes rn_Shapes;

#define RN_BATCH_SCALE_MAX    100	/* above it a zero needs a test of its own (rn_read_pairs ()) */

/* each of the cnt numbers has 8 pairs of digits, a byte each: they become integers below 10^16 */
static void
rn_join_pairs (uint64_t *numbers, uint32_t cnt)
{
  uint32_t i = 0;

#if defined (__SSE2__)
  const __m128i zero = _mm_setzero_si128 (), hundreds = _mm_set1_epi32 (100 << 16 | 1);
  const __m128i ten_thousands = _mm_set1_epi32 (10000 << 16 | 1), rest = _mm_set1_epi64x (100000000);

  for (; i + 2 <= cnt; i += 2)
    {
      __m128i two = _mm_loadu_si128 ((const __m128i *) (numbers + i));

      two = _mm_packs_epi32 (_mm_madd_epi16 (_mm_unpacklo_epi8 (two, zero), hundreds),
			     _mm_madd_epi16 (_mm_unpackhi_epi8 (two, zero), hundreds));
      two = _mm_madd_epi16 (two, ten_thousands);
      two = _mm_add_epi64 (_mm_mul_epu32 (_mm_srli_epi64 (two, 32), rest), _mm_srli_epi64 (_mm_slli_epi64 (two, 32), 32));
      _mm_storeu_si128 ((__m128i *) (numbers + i), two);
    }
#endif
  for (; i < cnt; i++)
    {
      numbers[i] = numeric_disk_join_pairs (numbers[i]);
    }
}

/* the pairs of the wanted values, the last one at the place of the scale: WORDS words for each, the lowest first.
 * false: a value has more than 8 * WORDS pairs there. signs: whether one is negative */
template <int WORDS>
static bool
rn_read_pairs (const ROWSET_SLICE *slices, uint64_t *pairs, int scale, const uint64_t *wanted, uint32_t cnt, bool *signs)
{
  /* a value has e + 1 pairs before the point; its shift is 64 * WORDS less 8 for each pair up to the place of the scale */
  const int base = 64 * WORDS - 8 * (1 + (scale + 1) / 2 - NUMERIC_DISK_BIAS);
  int too_wide = 0;
  uint64_t turned = 0;

  assert (scale >= 0 && scale <= RN_BATCH_SCALE_MAX);
  rowset_each_row<true> (wanted, cnt, [&] (uint32_t row)
  {
    const unsigned char *disk = (const unsigned char *) slices[row].ptr;
    unsigned char room[32];

    if (!numeric_disk_may_read_words (disk))
      {
	memset (room, 0, sizeof (room));
	memcpy (room, disk, numeric_disk_compared_size (disk) + 1);
	disk = room;
      }

    const uint64_t turn = (uint64_t) 0 - (disk[1] < NUMERIC_DISK_ZERO);
    const rn_shape &shape = rn_Shapes.of[turn & 1][disk[0]];
    const int shift = base - 8 * (int) (unsigned char) (disk[1] ^ turn);

    /* a value of the column's type has no more decimals than the type */
    assert (rowset_num_stored_scale ((const unsigned char *) slices[row].ptr) <= scale + scale % 2);
    const uint64_t high = ((numeric_disk_get_be64 (disk + 2) ^ turn) & shape.keep[0]) - shape.bias[0];

    too_wide |= shift;		/* its sign; a zero has a great shift and no pair */
    turned |= turn;
    if (WORDS == 1)
      {
	pairs[row] = high >> (shift & 63);
      }
    else
      {
	const uint64_t low = ((numeric_disk_get_be64 (disk + 10) ^ turn) & shape.keep[1]) - shape.bias[1];
	const rn_uint128 both = ((rn_uint128) high << 64 | low) >> (shift & 127);

	pairs[2 * row] = (uint64_t) both;
	pairs[2 * row + 1] = (uint64_t) (both >> 64);
      }
  });
  *signs = turned != 0;
  return too_wide >= 0;
}

/*
 * rn_read_batch () - the values of a column as integers of one scale, which is not less than that of any of them
 *   return: false when a value has more pairs than are read here; rn_load_rows () reads it then
 */
template <typename T>
static bool
rn_read_batch (const ROWSET_SLICE *slices, T *values, int scale, const uint64_t *wanted, uint32_t cnt)
{
  constexpr int WORDS = sizeof (T) / sizeof (uint64_t);
  bool signs;

  memset (values, 0, cnt * sizeof (*values));
  if (!rn_read_pairs<WORDS> (slices, (uint64_t *) values, scale, wanted, cnt, &signs))
    {
      return false;
    }
  rn_join_pairs ((uint64_t *) values, cnt * WORDS);
  if (WORDS == 2)
    {
      for (uint32_t row = 0; row < cnt; row++)
	{
	  const uint64_t *const parts = (const uint64_t *) &values[row];

	  values[row] = (T) ((rn_uint128) parts[1] * 10000000000000000ULL + parts[0]);
	}
    }
  if (scale % 2 != 0)
    {
      /* the last pair has one digit behind the scale, a zero */
      for (uint32_t row = 0; row < cnt; row++)
	{
	  assert (values[row] % 10 == 0);
	  values[row] /= 10;
	}
    }
  if (signs)
    {
      rowset_each_row<true> (wanted, cnt, [=] (uint32_t row)
	{
	  if (((const unsigned char *) slices[row].ptr)[1] < NUMERIC_DISK_ZERO)
	    {
	      values[row] = -values[row];
	    }
	});
    }
  return true;
}

/* the same, a value at a time; false: a value has more digits than T holds, or a greater scale */
template <typename T>
static bool
rn_load_rows (const ROWSET_SLICE *slices, T *values, int scale, const uint64_t *wanted, uint32_t cnt)
{
  const int max_digits = sizeof (T) == sizeof (int64_t) ? RN_MAX_DIGITS_64 : RN_MAX_DIGITS_128;
  uint32_t row;

  return rowset_each_row<true> (wanted, cnt, &row, [=] (uint32_t row) -> int
  {
    rn_uint128 coefficient;
    int own_scale;
    bool is_negative;

    if (!rowset_num_stored_integer ((const unsigned char *) slices[row].ptr, &coefficient, &own_scale, &is_negative)
	|| !numeric_u128_to_scale (&coefficient, own_scale, scale)
	|| coefficient >= numeric_pow10_u128.value[max_digits])
      {
	return ER_FAILED;
      }
    values[row] = is_negative ? -(T) coefficient : (T) coefficient;
    return NO_ERROR;
  }) == NO_ERROR;
}

/* the greatest scale that a wanted value shows, 0 or more */
static int
rn_shown_scale (const ROWSET_SLICE *slices, const uint64_t *wanted, uint32_t cnt)
{
  int scale = 0;

  rowset_each_row<true> (wanted, cnt, [&] (uint32_t row)
    {
      scale = MAX (scale, rowset_num_stored_scale ((const unsigned char *) slices[row].ptr));
    });
  return scale;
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

  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_NUMBERS_MADE);
  num->form = RNUM_INT64;
  num->scale = 0;
  if (col->type_id != DB_TYPE_NUMERIC)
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

  num->scale = (int16_t) (col->domain != NULL && TP_DOMAIN_TYPE (col->domain) == DB_TYPE_NUMERIC
			  && rowset_num_has_one_scale (col->domain->precision)
			  ? MAX (col->domain->scale, 0) : rn_shown_scale (slices, wanted, cnt));
  /* *INDENT-OFF* */
  if (num->scale <= RN_BATCH_SCALE_MAX && rn_read_batch<int64_t> (slices, values, num->scale, wanted, cnt))
    {
      return;
    }
  num->form = RNUM_INT128;
  if ((num->scale <= RN_BATCH_SCALE_MAX
       && rn_read_batch<rn_int128> (slices, rowset_num_int128 (num), num->scale, wanted, cnt))
      || rn_load_rows<rn_int128> (slices, rowset_num_int128 (num), num->scale, wanted, cnt))
    {
      return;
    }
  /* *INDENT-ON* */
  num->form = RNUM_RAW;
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
  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;

  if (col->type_id != DB_TYPE_NUMERIC)
    {
      const T unit = (T) numeric_pow10_u128.value[scale];

      rn_each_integer (col, wanted, cnt, [=] (uint32_t row, int64_t value) { values[row] = value * unit; });
      return true;
    }
  return (scale <= RN_BATCH_SCALE_MAX && rn_read_batch (slices, values, scale, wanted, cnt))
	 || rn_load_rows (slices, values, scale, wanted, cnt);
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

static inline void
rn_put_coefficient (unsigned char *digits, rn_uint128 coefficient)
{
  const uint64_t high = NUMERIC_BSWAP64 ((uint64_t) (coefficient >> 64));
  const uint64_t low = NUMERIC_BSWAP64 ((uint64_t) coefficient);

  digits[0] = 0;
  memcpy (digits + 1, &high, sizeof (high));
  memcpy (digits + 9, &low, sizeof (low));
}

/*
 * rowset_num_from_integers () - the stored form of a column of SHORT, INTEGER or BIGINT, for a comparison with a NUMERIC
 *   wanted(in): the rows that are asked for and are not NULL
 *   slices(out): of the wanted rows
 *   bytes(out): room for ROWSET_NUM_INTEGER_MAX bytes for each row
 */
void
rowset_num_from_integers (const ROWSET_COL * col, const uint64_t * wanted, uint32_t cnt, ROWSET_SLICE * slices,
			  unsigned char *bytes)
{
  /* *INDENT-OFF* */
  rn_each_integer (col, wanted, cnt, [=] (uint32_t row, int64_t value)
    {
      unsigned char room[DB_NUMERIC_BUF_SIZE], *const to = bytes + (size_t) row * ROWSET_NUM_INTEGER_MAX;
      unsigned char disk[ROWSET_NUM_STORED_MAX];

      rn_put_coefficient (room, value < 0 ? -(uint64_t) value : (uint64_t) value);
      slices[row].len = (uint32_t) numeric_disk_write (disk, room, 0, value < 0);
      assert (slices[row].len <= ROWSET_NUM_INTEGER_MAX);
      memcpy (to, disk, ROWSET_NUM_INTEGER_MAX);
      slices[row].ptr = (const char *) to;
      slices[row].flags = 0;
    });
  /* *INDENT-ON* */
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
      const rn_int128 value = num->form == RNUM_INT64 ? rowset_num_int64 (num)[row] : rowset_num_int128 (num)[row];
      const rn_uint128 coefficient = value < 0 ? -(rn_uint128) value : (rn_uint128) value;

      view.scale = num->scale;
      view.is_negative = value < 0;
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
		const uint64_t * wanted, uint32_t cnt, uint32_t * error_row, int refused, CORE core)
{
  NUMERIC_RAW *const values = rowset_num_raw (dst);
  unsigned char room[2][DB_NUMERIC_BUF_SIZE];

  dst->form = RNUM_RAW;
  return rowset_each_row (wanted, cnt, error_row, [&] (uint32_t row) -> int
    {
      const NUMERIC_VIEW x = rn_view (a, row & a_mask, room[0]), y = rn_view (b, row & b_mask, room[1]);
      const int error = core (x, y, &values[row]);

      if (error != NO_ERROR)
	{
	  er_clear ();		/* a warning */
	  return error == ER_QPROC_ZERO_DIVIDE ? error : refused;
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

/*
 * rowset_num_compute () - a op b for the rows of a batch
 *   return: NO_ERROR, or the error of the first row that raises one, which is not set
 *   a_is_const(in), b_is_const(in): it has one value
 *   dst(out): dst->cap is set; it is neither a nor b
 *   wanted(in): the rows that are asked for and have both operands
 *   error_row(out): the row of the error; the rows before it have their values
 */
int
rowset_num_compute (ROWSET_NUM_OP op, const ROWSET_NUM * a, bool a_is_const, const ROWSET_NUM * b, bool b_is_const,
		    ROWSET_NUM * dst, const uint64_t * wanted, uint32_t cnt, uint32_t * error_row)
{
  const uint32_t a_mask = a_is_const ? 0 : UINT32_MAX, b_mask = b_is_const ? 0 : UINT32_MAX;
  const int scale = op == RNUM_MUL ? a->scale + b->scale : MAX (a->scale, b->scale);
  const int a_up = op == RNUM_MUL ? 0 : scale - a->scale, b_up = op == RNUM_MUL ? 0 : scale - b->scale;

  assert (dst != a && dst != b);
  if (op != RNUM_DIV && a->form != RNUM_RAW && b->form != RNUM_RAW && numeric_scale_is_near (scale))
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
      if (dst->form != RNUM_RAW)
	{
	  return NO_ERROR;
	}
    }
  /* *INDENT-OFF* */
  switch (op)
    {
    case RNUM_ADD:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, error_row, ER_QPROC_OVERFLOW_ADDITION,
			     [] (const NUMERIC_VIEW &x, const NUMERIC_VIEW &y, NUMERIC_RAW *z)
			     { return numeric_raw_add (&x, &y, false, z); });
    case RNUM_SUB:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, error_row, ER_QPROC_OVERFLOW_SUBTRACTION,
			     [] (const NUMERIC_VIEW &x, const NUMERIC_VIEW &y, NUMERIC_RAW *z)
			     { return numeric_raw_add (&x, &y, true, z); });
    case RNUM_MUL:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, error_row, ER_QPROC_OVERFLOW_MULTIPLICATION,
			     [] (const NUMERIC_VIEW &x, const NUMERIC_VIEW &y, NUMERIC_RAW *z)
			     { return numeric_raw_mul (&x, &y, z); });
    default:
      return rn_compute_raw (a, a_mask, b, b_mask, dst, wanted, cnt, error_row, ER_QPROC_OVERFLOW_DIVISION,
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
