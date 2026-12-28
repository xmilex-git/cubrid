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
 * rowset_key.c - the hash and the equality of key columns, for a batch (CBRD-28929)
 */

#include "rowset_key.h"

#include <assert.h>
#include <string.h>

#include "error_manager.h"
#include "memory_hash.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "rowset_numeric.h"
#include "rowset_type.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* h = SEED; for each column h = fold (value ^ h, STEP); at the end fold (h, LAST). Without the last one the keys i * 1000 lie in
 * clusters in the top bits, which choose the partition */
#define RK_SEED   0x9e3779b97f4a7c15ULL
#define RK_STEP   0xd6e8feb86659fd93ULL
#define RK_LAST   0xa0761d6478bd642fULL
#define RK_NULL   0x5851f42d4c957f2dULL	/* in the place of a value */

#define RK_WORDS(cnt)   (((cnt) + 63U) / 64U)

#define RK_DIGITS_64    18	/* any value of so many digits fits an int64_t */
#define RK_DIGITS_128   38

/* *INDENT-OFF* */
/* both halves of the product: each bit of the result depends on all bits of a */
static inline uint64_t
rk_fold (uint64_t a, uint64_t b)
{
#if defined (__x86_64__)
  uint64_t low, high;

  /* GCC 8 stores both halves of an __int128 product and loads them again */
  __asm__ ("mulq %3" : "=a" (low), "=d" (high) : "%0" (a), "rm" (b) : "cc");
  return low ^ high;
#else
  const unsigned __int128 product = (unsigned __int128) a * b;

  return (uint64_t) product ^ (uint64_t) (product >> 64);
#endif
}
/* *INDENT-ON* */

static inline uint64_t
rk_null_word (const ROWSET_COL * col, uint32_t w)
{
  return (col->flags & RCOL_FLAG_CONST) ? (uint64_t) 0 - (col->null_bits[0] & 1) : col->null_bits[w];
}

/* ANDed with a row it gives the row's cell */
static inline uint32_t
rk_cell_mask (const ROWSET_COL * col)
{
  return (col->flags & RCOL_FLAG_CONST) ? 0 : UINT32_MAX;
}

/* *INDENT-OFF* */
/******************************************************************************
 * the hash
 ******************************************************************************/

/* the hash of a row: f (h, row) goes on with the value from that of the columns before. The first and the last step of a key are in the
 * same loop: a loop for each costs 8 instructions more for an INTEGER */
template <bool IS_FIRST, bool IS_LAST, typename F>
static inline __attribute__ ((always_inline)) void
rk_hash_loop (const uint64_t *rows, uint32_t cnt, uint64_t *hash, F f)
{
  rowset_each_row<true> (rows, cnt, [=] (uint32_t row)
    {
      const uint64_t h = f (IS_FIRST ? RK_SEED : hash[row], row);

      hash[row] = IS_LAST ? rk_fold (h, RK_LAST) : h;
    });
}

template <typename F>
static inline __attribute__ ((always_inline)) void
rk_hash_at (const uint64_t *rows, uint32_t cnt, int at, uint64_t *hash, F f)
{
  switch (at)
    {
    case ROWSET_KEY_FIRST | ROWSET_KEY_LAST:
      rk_hash_loop<true, true> (rows, cnt, hash, f);
      break;
    case ROWSET_KEY_FIRST:
      rk_hash_loop<true, false> (rows, cnt, hash, f);
      break;
    case ROWSET_KEY_LAST:
      rk_hash_loop<false, true> (rows, cnt, hash, f);
      break;
    default:
      rk_hash_loop<false, false> (rows, cnt, hash, f);
      break;
    }
}

/* f for the rows that have a value; those that are NULL go on with RK_NULL */
template <typename F>
static inline __attribute__ ((always_inline)) void
rk_hash_rows (const ROWSET_COL *col, const ROWSET_MASK *rows, uint32_t cnt, int at, uint64_t *hash, F f)
{
  uint64_t some[ROWSET_MASK_WORDS], none[ROWSET_MASK_WORDS], any_null = 0;
  uint32_t w;

  for (w = 0; w < RK_WORDS (cnt); w++)
    {
      const uint64_t nulls = rk_null_word (col, w);

      some[w] = rows->active_bits[w] & ~nulls;
      none[w] = rows->active_bits[w] & nulls;
      any_null |= none[w];
    }
  rk_hash_at (some, cnt, at, hash, f);
  if (any_null != 0)
    {
      rk_hash_at (none, cnt, at, hash, [] (uint64_t h, uint32_t) { return rk_fold (h ^ RK_NULL, RK_STEP); });
    }
}

template <typename CELL>
static inline uint64_t
rk_fold_cell (uint64_t h, const CELL &cell)
{
  const auto value = rowset_order_key (cell);

  if constexpr (std::is_floating_point<decltype (value)>::value)
    {
      /* one zero and one NaN */
      const double normal = mht_normalize_double (value);
      uint64_t bits;

      memcpy (&bits, &normal, sizeof (bits));
      return rk_fold (h ^ bits, RK_STEP);
    }
  else if constexpr (sizeof (value) == sizeof (__int128))
    {
      return rk_fold (rk_fold (h ^ (uint64_t) value, RK_STEP) ^ (uint64_t) (value >> 64), RK_STEP);
    }
  else
    {
      return rk_fold (h ^ (uint64_t) value, RK_STEP);
    }
}

template <typename CELL>
static int
rk_hash_cells (const ROWSET_KEY *, const ROWSET_COL *col, const ROWSET_MASK *rows, uint32_t cnt, int at, uint64_t *hash,
	       uint32_t *)
{
  const CELL *const cells = (const CELL *) col->data;
  const uint32_t mask = rk_cell_mask (col);

  rk_hash_rows (col, rows, cnt, at, hash, [=] (uint64_t h, uint32_t row) { return rk_fold_cell (h, cells[row & mask]); });
  return NO_ERROR;
}

/* each space of 8 bytes as a NUL, which weighs the same */
static inline uint64_t
rk_no_spaces (uint64_t word)
{
  const uint64_t low = 0x7f7f7f7f7f7f7f7fULL, other = word ^ 0x2020202020202020ULL;
  const uint64_t is_space = ~(((other & low) + low) | other | low);	/* 0x80 in the place of each */

  return word ^ is_space >> 2;
}

/* the size counts, for the last word overlaps the one before */
template <bool IS_TEXT>
static inline uint64_t
rk_fold_bytes (uint64_t h, const char *bytes, uint32_t size)
{
  uint64_t word = 0;
  uint32_t at, half;

  h ^= size * RK_LAST;
  if (size >= sizeof (word))
    {
      for (at = 0; at < size - sizeof (word); at += sizeof (word))
	{
	  memcpy (&word, bytes + at, sizeof (word));
	  h = rk_fold (h ^ (IS_TEXT ? rk_no_spaces (word) : word), RK_STEP);
	}
      memcpy (&word, bytes + size - sizeof (word), sizeof (word));
    }
  else if (size >= sizeof (half))
    {
      memcpy (&half, bytes, sizeof (half));
      word = (uint64_t) half << 32;
      memcpy (&half, bytes + size - sizeof (half), sizeof (half));
      word |= half;
    }
  else
    {
      for (at = 0; at < size; at++)
	{
	  word = word << 8 | (unsigned char) bytes[at];
	}
    }
  return rk_fold (h ^ (IS_TEXT ? rk_no_spaces (word) : word), RK_STEP);
}

/* the values of a slice whose bytes tell whether two are equal */
struct rk_numeric
{
  static inline bool is_sound (const ROWSET_KEY *, const ROWSET_SLICE *slice)
  {
    return numeric_disk_is_sound ((const unsigned char *) slice->ptr, slice->len);
  }
  static inline const char *bytes (const ROWSET_SLICE *slice, uint32_t *size)
  {
    return (const char *) rowset_num_stored_compared ((const unsigned char *) slice->ptr, size);
  }
};

struct rk_bits
{
  static inline bool is_sound (const ROWSET_KEY *, const ROWSET_SLICE *)
  {
    return true;
  }
  /* whole bytes, as bit_compare () */
  static inline const char *bytes (const ROWSET_SLICE *slice, uint32_t *size)
  {
    *size = (slice->len + 7U) / 8U;
    return slice->ptr;
  }
};

template <typename FORM>
static int
rk_hash_slices (const ROWSET_KEY *key, const ROWSET_COL *col, const ROWSET_MASK *rows, uint32_t cnt, int at,
		uint64_t *hash, uint32_t *)
{
  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;
  const uint32_t mask = rk_cell_mask (col);

  rk_hash_rows (col, rows, cnt, at, hash, [=] (uint64_t h, uint32_t row)
    {
      const ROWSET_SLICE *const slice = &slices[row & mask];
      uint32_t size;
      const char *const bytes = FORM::bytes (slice, &size);

      assert (FORM::is_sound (key, slice));
      return rk_fold_bytes<false> (h, bytes, size);
    });
  return NO_ERROR;
}

/* strings of a rule that weighs each byte as itself (rowset_str_weighs_bytes ()) */
template <bool IS_TI>
static int
rk_hash_text (const ROWSET_KEY *, const ROWSET_COL *col, const ROWSET_MASK *rows, uint32_t cnt, int at, uint64_t *hash,
	      uint32_t *error_row)
{
  const ROWSET_SLICE *const slices = (const ROWSET_SLICE *) col->data;
  const uint32_t mask = rk_cell_mask (col);
  int error = NO_ERROR;

  rk_hash_rows (col, rows, cnt, at, hash, [=, &error] (uint64_t h, uint32_t row)
    {
      const ROWSET_SLICE *slice = &slices[row & mask];
      ROWSET_SLICE plain;
      uint32_t size;

      if (__builtin_expect (slice->flags != 0, 0))
	{
	  if (error != NO_ERROR)
	    {
	      return h;
	    }
	  error = rowset_str_plain (col, row, &plain);
	  if (error != NO_ERROR)
	    {
	      *error_row = row;
	      return h;
	    }
	  slice = &plain;
	}
      size = slice->len;
      while (IS_TI && size > 0 && (slice->ptr[size - 1] == ' ' || slice->ptr[size - 1] == 0))
	{
	  size--;
	}
      return rk_fold_bytes<true> (h, slice->ptr, size);
    });
  return error;
}

static int
rk_hash_by_rule (const ROWSET_KEY *key, const ROWSET_COL *col, const ROWSET_MASK *rows, uint32_t cnt, int at, uint64_t *hash,
		 uint32_t *error_row)
{
  uint64_t values[ROWSET_MAX_CAP];
  const int error = rowset_str_hash (&key->rule, col, rows, cnt, values, error_row);

  if (error != NO_ERROR)
    {
      return error;
    }
  rk_hash_rows (col, rows, cnt, at, hash, [&] (uint64_t h, uint32_t row) { return rk_fold (h ^ values[row], RK_STEP); });
  return NO_ERROR;
}

/******************************************************************************
 * the equality
 ******************************************************************************/

/* is_equal (cell of a, cell of b) for the rows where both have a value; two NULLs are equal */
template <typename F>
static inline __attribute__ ((always_inline)) void
rk_equal_rows (const ROWSET_COL *a, const ROWSET_COL *b, ROWSET_MASK *rows, uint32_t cnt, F is_equal)
{
  const uint32_t mask_a = rk_cell_mask (a), mask_b = rk_cell_mask (b);
  uint32_t w;

  for (w = 0; w < RK_WORDS (cnt); w++)
    {
      const uint64_t null_a = rk_null_word (a, w), null_b = rk_null_word (b, w);
      uint64_t todo = rows->active_bits[w] & ~(null_a | null_b), equal = rows->active_bits[w] & null_a & null_b;

      if (todo == ~(uint64_t) 0)
	{
	  for (uint32_t at = 0; at < 64U; at++)
	    {
	      equal |= (uint64_t) is_equal ((w * 64U + at) & mask_a, (w * 64U + at) & mask_b) << at;
	    }
	  todo = 0;
	}
      for (; todo != 0; todo &= todo - 1)
	{
	  const uint32_t at = (uint32_t) __builtin_ctzll (todo), row = w * 64U + at;

	  equal |= (uint64_t) is_equal (row & mask_a, row & mask_b) << at;
	}
      rows->active_bits[w] = equal;
    }
}

template <typename CELL>
static inline int
rk_same_cell (const CELL &a, const CELL &b)
{
  return rowset_is_eq::test (rowset_order_key (a), rowset_order_key (b));
}

template <typename CELL>
static int
rk_equal_cells (const ROWSET_KEY *, const ROWSET_COL *a, const ROWSET_COL *b, ROWSET_MASK *rows, uint32_t cnt, uint32_t *)
{
  const CELL *const cells_a = (const CELL *) a->data, *const cells_b = (const CELL *) b->data;

  rk_equal_rows (a, b, rows, cnt, [=] (uint32_t i, uint32_t j) { return rk_same_cell (cells_a[i], cells_b[j]); });
  return NO_ERROR;
}

static inline bool
rk_same_bytes (const char *a, const char *b, uint32_t size)
{
  uint64_t word_a, word_b;
  uint32_t half_a[2], half_b[2], at;

  if (size < sizeof (word_a))
    {
      if (size < sizeof (half_a[0]))
	{
	  for (at = 0; at < size && a[at] == b[at]; at++)
	    {
	      ;
	    }
	  return at == size;
	}
      /* two halves that overlap: no call for a short key */
      memcpy (&half_a[0], a, sizeof (half_a[0]));
      memcpy (&half_b[0], b, sizeof (half_b[0]));
      memcpy (&half_a[1], a + size - sizeof (half_a[1]), sizeof (half_a[1]));
      memcpy (&half_b[1], b + size - sizeof (half_b[1]), sizeof (half_b[1]));
      return ((half_a[0] ^ half_b[0]) | (half_a[1] ^ half_b[1])) == 0;
    }
  for (at = 0;; at = MIN (at + (uint32_t) sizeof (word_a), size - (uint32_t) sizeof (word_a)))
    {
      memcpy (&word_a, a + at, sizeof (word_a));
      memcpy (&word_b, b + at, sizeof (word_b));
      if (word_a != word_b)
	{
	  return false;
	}
      if (at + sizeof (word_a) == size)
	{
	  return true;
	}
    }
}

template <typename FORM>
static int
rk_equal_slices (const ROWSET_KEY *, const ROWSET_COL *a, const ROWSET_COL *b, ROWSET_MASK *rows, uint32_t cnt, uint32_t *)
{
  const ROWSET_SLICE *const slices_a = (const ROWSET_SLICE *) a->data, *const slices_b = (const ROWSET_SLICE *) b->data;

  rk_equal_rows (a, b, rows, cnt, [=] (uint32_t i, uint32_t j)
    {
      uint32_t size_a, size_b;
      const char *const bytes_a = FORM::bytes (&slices_a[i], &size_a), *const bytes_b = FORM::bytes (&slices_b[j], &size_b);

      return size_a == size_b && rk_same_bytes (bytes_a, bytes_b, size_a);
    });
  return NO_ERROR;
}

static int
rk_equal_by_rule (const ROWSET_KEY *key, const ROWSET_COL *a, const ROWSET_COL *b, ROWSET_MASK *rows, uint32_t cnt,
		  uint32_t *error_row)
{
  uint64_t equal[ROWSET_MASK_WORDS], unknown[ROWSET_MASK_WORDS];
  const int error = rowset_str_compare (&key->rule, R_EQ_TORDER, a, b, rows, cnt, equal, unknown, error_row);

  if (error != NO_ERROR)
    {
      return error;
    }
  memcpy (rows->active_bits, equal, RK_WORDS (cnt) * sizeof (uint64_t));
  return NO_ERROR;
}

/******************************************************************************
 * two types in one form
 ******************************************************************************/

/* a FLOAT, a DOUBLE or a MONETARY as a DOUBLE, a SHORT or an INTEGER as a BIGINT */
template <typename FROM, typename TO>
static int
rk_make_wider (const ROWSET_KEY *, const ROWSET_COL *from, const uint64_t *wanted, uint32_t cnt, void *cells)
{
  const FROM *const values = (const FROM *) from->data;
  TO *const to = (TO *) cells;

  rowset_each_row<true> (wanted, cnt, [=] (uint32_t row) { to[row] = rowset_order_key (values[row]); });
  return NO_ERROR;
}

template <bool IS_WIDE>
static int
rk_make_scaled (const ROWSET_KEY *key, const ROWSET_COL *from, const uint64_t *wanted, uint32_t cnt, void *cells)
{
  if (!rowset_num_load_scaled (from, key->scale, IS_WIDE, wanted, cnt, cells))
    {
      /* a value that its domain does not hold */
      assert (false);
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
      return ER_GENERIC_ERROR;
    }
  return NO_ERROR;
}

/* an integer as a NUMERIC: the slices, and their bytes behind them */
static int
rk_make_stored (const ROWSET_KEY *, const ROWSET_COL *from, const uint64_t *wanted, uint32_t cnt, void *cells)
{
  static_assert (sizeof (ROWSET_SLICE) + ROWSET_NUM_INTEGER_MAX <= ROWSET_KEY_CELL_MAX, "the room of a made cell");
  ROWSET_SLICE *const slices = (ROWSET_SLICE *) cells;

  rowset_num_from_integers (from, wanted, cnt, slices, (unsigned char *) (slices + cnt));
  return NO_ERROR;
}

template <typename CELL>
static void
rk_use_cells (ROWSET_KEY *key, int made_type)
{
  key->hash = rk_hash_cells<CELL>;
  key->equal = rk_equal_cells<CELL>;
  key->made_type = (uint8_t) made_type;
  key->made_size = sizeof (CELL);
}

static ROWSET_KEY_MAKE
rk_wider_of (DB_TYPE type)
{
  switch (type)
    {
    case DB_TYPE_SHORT:
      return rk_make_wider<short, DB_BIGINT>;
    case DB_TYPE_INTEGER:
      return rk_make_wider<int, DB_BIGINT>;
    case DB_TYPE_FLOAT:
      return rk_make_wider<float, double>;
    case DB_TYPE_MONETARY:
      return rk_make_wider<DB_MONETARY, double>;
    default:
      assert (type == DB_TYPE_BIGINT || type == DB_TYPE_DOUBLE);
      return NULL;
    }
}
/* *INDENT-ON* */

static inline bool
rk_is_integer (DB_TYPE type)
{
  return type == DB_TYPE_SHORT || type == DB_TYPE_INTEGER || type == DB_TYPE_BIGINT;
}

/* the most digits before the point; the scale; false: each value has its own */
static bool
rk_digits_of (const TP_DOMAIN * domain, int *whole, int *scale)
{
  *scale = 0;
  switch (TP_DOMAIN_TYPE (domain))
    {
    case DB_TYPE_SHORT:
      *whole = TP_SMALLINT_PRECISION;
      return true;
    case DB_TYPE_INTEGER:
      *whole = TP_INTEGER_PRECISION;
      return true;
    case DB_TYPE_BIGINT:
      *whole = TP_BIGINT_PRECISION;
      return true;
    default:
      *whole = MAX (domain->precision - domain->scale, 0);
      *scale = domain->scale;
      return rowset_num_has_one_scale (domain->precision) && domain->scale >= 0;
    }
}

/* a NUMERIC with an integer or with a NUMERIC */
static void
rk_settle_numeric (const TP_DOMAIN * domain_a, const TP_DOMAIN * domain_b, ROWSET_KEY * key)
{
  const bool is_numeric_a = TP_DOMAIN_TYPE (domain_a) == DB_TYPE_NUMERIC;
  const bool is_numeric_b = TP_DOMAIN_TYPE (domain_b) == DB_TYPE_NUMERIC;
  int whole[2], scale[2], digits = RK_DIGITS_128 + 1;

  if (!(is_numeric_a && is_numeric_b) && rk_digits_of (domain_a, &whole[0], &scale[0])
      && rk_digits_of (domain_b, &whole[1], &scale[1]))
    {
      key->scale = (int16_t) MAX (scale[0], scale[1]);
      digits = MAX (whole[0], whole[1]) + key->scale;
    }
  /* *INDENT-OFF* */
  if (digits <= RK_DIGITS_64)
    {
      rk_use_cells<DB_BIGINT> (key, DB_TYPE_BIGINT);
      key->make[0] = key->make[1] = rk_make_scaled<false>;
    }
  else if (digits <= RK_DIGITS_128)
    {
      rk_use_cells<__int128> (key, ROWSET_TYPE_KEY);
      key->make[0] = key->make[1] = rk_make_scaled<true>;
    }
  else
    {
      /* the compared bytes tell, whatever the scales are */
      key->hash = rk_hash_slices<rk_numeric>;
      key->equal = rk_equal_slices<rk_numeric>;
      key->made_type = is_numeric_a && is_numeric_b ? 0 : DB_TYPE_NUMERIC;
      key->make[0] = is_numeric_a ? NULL : rk_make_stored;
      key->make[1] = is_numeric_b ? NULL : rk_make_stored;
    }
  /* *INDENT-ON* */
}

/*
 * rowset_key_settle () - settle how the values of two columns meet as a key
 *   return: false for a pair that has no key here: two families of types, which the statement converts to one first, and a type
 *	     that a batch keeps as a DB_VALUE (a collection, a LOB)
 *   compare(in): the comparison decided for the pair (domain_decide_hash_join_key ()); the key keeps the pointer
 *   domain_a(in), domain_b(in): the domains that the values of the two sides have (rowset_string.h); one column with itself
 *				 for a GROUP BY
 *   key(out):
 */
bool
rowset_key_settle (const DOMAIN_COMPARE * compare, const TP_DOMAIN * domain_a, const TP_DOMAIN * domain_b,
		   ROWSET_KEY * key)
{
  const DB_TYPE type_a = TP_DOMAIN_TYPE (domain_a), type_b = TP_DOMAIN_TYPE (domain_b);
  const bool is_floating_a = type_a == DB_TYPE_FLOAT || type_a == DB_TYPE_DOUBLE || type_a == DB_TYPE_MONETARY;
  const bool is_floating_b = type_b == DB_TYPE_FLOAT || type_b == DB_TYPE_DOUBLE || type_b == DB_TYPE_MONETARY;
  uint16_t cell_size;

  memset (key, 0, sizeof (*key));
  if ((rk_is_integer (type_a) || type_a == DB_TYPE_NUMERIC) && (rk_is_integer (type_b) || type_b == DB_TYPE_NUMERIC)
      && (type_a == DB_TYPE_NUMERIC || type_b == DB_TYPE_NUMERIC))
    {
      rk_settle_numeric (domain_a, domain_b, key);
      return true;
    }
  if (type_a != type_b && ((rk_is_integer (type_a) && rk_is_integer (type_b)) || (is_floating_a && is_floating_b)))
    {
      /* *INDENT-OFF* */
      if (is_floating_a)
	{
	  rk_use_cells<double> (key, DB_TYPE_DOUBLE);
	}
      else
	{
	  rk_use_cells<DB_BIGINT> (key, DB_TYPE_BIGINT);
	}
      /* *INDENT-ON* */
      key->make[0] = rk_wider_of (type_a);
      key->make[1] = rk_wider_of (type_b);
      return true;
    }
  if (rowset_type_is_bits (type_a) && rowset_type_is_bits (type_b))
    {
      /* *INDENT-OFF* */
      key->hash = rk_hash_slices<rk_bits>;
      key->equal = rk_equal_slices<rk_bits>;
      /* *INDENT-ON* */
      return true;
    }
  if ((TP_IS_CHAR_TYPE (type_a) && TP_IS_CHAR_TYPE (type_b)) || (type_a == DB_TYPE_JSON && type_b == DB_TYPE_JSON))
    {
      rowset_str_cmp_settle (compare, domain_a, domain_b, &key->rule);
      if (type_a != DB_TYPE_JSON && key->rule.coll == NULL)
	{
	  return false;		/* two codesets: equal strings have different hashes */
	}
      /* *INDENT-OFF* */
      key->hash = !rowset_str_weighs_bytes (&key->rule) ? rk_hash_by_rule
	: key->rule.ti ? rk_hash_text<true> : rk_hash_text<false>;
      /* *INDENT-ON* */
      key->equal = rk_equal_by_rule;
      return true;
    }
  if (type_a != type_b || rowset_col_fmt_of_type (type_a, &cell_size) != RCOL_FMT_FIXED)
    {
      return false;
    }

  /* *INDENT-OFF* */
  rowset_visit_type (type_a, [=] (auto type)
    {
      typedef typename decltype (type)::cell CELL;

      if constexpr (!std::is_void<CELL>::value)
	{
	  key->hash = rk_hash_cells<CELL>;
	  key->equal = rk_equal_cells<CELL>;
	}
    });
  /* *INDENT-ON* */
  return key->hash != NULL;
}

/*
 * rowset_key_make () - the key of a side, for a batch
 *   return: NO_ERROR or an error
 *   key(in): key->make[side] is not NULL
 *   from(in): the column of the side
 *   rows(in): the rows to make
 *   to(in/out): data (ROWSET_KEY_ALIGN) and null_bits have room for the batch; the rest is set here. It lives as long as they do
 */
int
rowset_key_make (const ROWSET_KEY * key, int side, const ROWSET_COL * from, const ROWSET_MASK * rows, uint32_t cnt,
		 ROWSET_COL * to)
{
  uint64_t wanted[ROWSET_MASK_WORDS];
  uint32_t w;

  assert (key->make[side] != NULL && rowset_col_ready (from->owner, from->pos));
  assert ((uintptr_t) to->data % ROWSET_KEY_ALIGN == 0);
  to->fmt = key->made_type == DB_TYPE_NUMERIC ? RCOL_FMT_SLICE : RCOL_FMT_FIXED;
  to->type_id = key->made_type;
  to->elem_size = key->made_type == DB_TYPE_NUMERIC ? (uint16_t) sizeof (ROWSET_SLICE) : key->made_size;
  to->flags = from->flags & RCOL_FLAG_CONST;
  to->owner = from->owner;
  to->pos = from->pos;
  to->domain = NULL;
  if (to->flags & RCOL_FLAG_CONST)
    {
      to->null_bits[0] = from->null_bits[0];
      wanted[0] = ~from->null_bits[0] & 1;
      return key->make[side] (key, from, wanted, 1, to->data);
    }
  for (w = 0; w < RK_WORDS (cnt); w++)
    {
      to->null_bits[w] = from->null_bits[w];
      wanted[w] = rows->active_bits[w] & ~from->null_bits[w];
    }
  return key->make[side] (key, from, wanted, cnt, to->data);
}

/*
 * rowset_key_hash () - the hash of the keys of a batch
 *   return: NO_ERROR, or the error of a value that cannot be read
 *   keys(in), cols(in): key_cnt of them; the made column where a side has one
 *   rows(in): the rows to hash
 *   hash(out): room for cnt; hash[r] for each of the rows
 *   error_row(out): the row of the error
 */
int
rowset_key_hash (const ROWSET_KEY * keys, const ROWSET_COL * const *cols, uint32_t key_cnt, const ROWSET_MASK * rows,
		 uint32_t cnt, uint64_t * hash, uint32_t * error_row)
{
  uint32_t k;

  assert (key_cnt > 0);
  for (k = 0; k < key_cnt; k++)
    {
      const int at = (k == 0 ? ROWSET_KEY_FIRST : 0) | (k + 1 == key_cnt ? ROWSET_KEY_LAST : 0);
      const int error = keys[k].hash (&keys[k], cols[k], rows, cnt, at, hash, error_row);

      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  return NO_ERROR;
}

/*
 * rowset_key_equal () - which rows have equal keys in two batches
 *   return: NO_ERROR, or the error of a value that cannot be compared
 *   a(in), b(in): key_cnt columns each, the made one where a side has one; row r of a is compared with row r of b
 *   rows(in): the rows to compare
 *   equal(out): the rows whose columns are all equal; a column is compared only for the rows that the ones before it left
 *   error_row(out): the row of the error
 */
int
rowset_key_equal (const ROWSET_KEY * keys, const ROWSET_COL * const *a, const ROWSET_COL * const *b, uint32_t key_cnt,
		  const ROWSET_MASK * rows, uint32_t cnt, ROWSET_MASK * equal, uint32_t * error_row)
{
  uint32_t k, w;

  memcpy (equal->active_bits, rows->active_bits, RK_WORDS (cnt) * sizeof (uint64_t));
  for (k = 0; k < key_cnt; k++)
    {
      const int error = keys[k].equal (&keys[k], a[k], b[k], equal, cnt, error_row);

      if (error != NO_ERROR)
	{
	  return error;
	}
    }
  equal->active_cnt = 0;
  for (w = 0; w < RK_WORDS (cnt); w++)
    {
      equal->active_cnt += (uint16_t) __builtin_popcountll (equal->active_bits[w]);
    }
  return NO_ERROR;
}
