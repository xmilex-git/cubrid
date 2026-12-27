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
 * rowset.h - the rows a row source hands to its parent at once (CBRD-28929)
 *
 * A ROWSET holds up to cap rows as one array per column. cap is 1 for a single-row plan and up to ROWSET_MAX_CAP for
 * a batch; both run the same code, and the one-element arrays of a cap 1 rowset are its inline slots. Every array,
 * the arena slab and the rowset itself are laid out once in an EXEC_SEG_ROWSET segment of the execution context
 * (rowset_layout), so filling a batch allocates nothing.
 *
 * A column's format follows from its type (rowset_col_fmt_of_type) and never changes:
 * - RCOL_FMT_FIXED: a type of a small fixed size, as its C type in host byte order: numbers, dates and times, OID, MONETARY.
 *   An ENUM is its number, an unsigned short; the text is that of the domain. A pointer and a length would be about as long as
 *   these values. The NULL type has a size of 0: it is its NULL bits.
 * - RCOL_FMT_SLICE: every other type, a ROWSET_SLICE: where the bytes of the value are, and how many. A value keeps the form it
 *   is stored in until somebody needs more, so a column that only passes through costs no conversion, and goes to a list file as
 *   it is:
 *     a string      its characters, decompressed;
 *     BIT           its bits; the length counts bits;
 *     NUMERIC       the bytes a list file has for it: a header with sign, digits and scale, then the coefficient, big endian;
 *     JSON          the serialized document, 4-aligned.
 *   A NULL is only the NULL bit, for a length of 0 is an empty string.
 * - RCOL_FMT_DBVAL: a DB_VALUE, what is left: collections and LOBs. For a collection need_clear says that the cell owns it.
 *   pr_clear_value () does not look at that and gives a collection back in any case, so nobody calls it for one without the
 *   flag.
 *
 * Who reads a form: a hash and a sort key of a NUMERIC take the header and the coefficient (numeric_hash_magnitude (),
 * float_numeric_normalize_for_sort ()), and two of one scale are equal when their bytes are; a spill and an output list copy
 * the bytes of a NUMERIC and a JSON document, and swap a FIXED value.
 *
 * Whose bytes a slice points at: they live until the next reset of the rowset that owns the column. They are in the input of the
 * producer when that says so (rowset_input.stable_lo: a page it holds a copy of or a work buffer, which it gives back only
 * after the reset), else in the arena of that rowset. A scan that reads pages copies the page or the row before it lets go of
 * the page. What is computed once lies in an arena that lives as long as the execution or the open. A debug build overwrites an
 * arena when it is reset, so a pointer that outlived its owner reads 0xDB.
 *
 * A batch: the producer calls rowset_reset (), fills rows [0, cnt) and marks them active (rowset_mask_fill). A filter
 * excludes rows from the mask; an excluded row is never read again. The batch stays valid until the producer's next
 * call, close_pass or release, or the end of the execution (qexec_ctx_release), whichever comes first.
 *
 * Columns [du_start, du_end) may be deferred: the producer keeps where each row's values start (ROWSET_DELAY_CTX) and
 * decodes them only when a consumer asks for one of them, only for the rows still active (rowset_materialize_col).
 *
 * A column of a node that passes the rows of its children on (a filter, a limit, a view, a nested loop) may be a column
 * of a child's rowset: a shared column (RCOL_FLAG_SHARED). The plan names the child and its column, which may be shared
 * too, and cols[c] is the ROWSET_COL of the rowset that owns it, so reading it takes no step more and nothing is copied.
 * - Both rowsets have the same cap, and row r is the same row in both. The node takes the child's rows
 *   (rowset_take_rows) after the reset of its own rowset, and excludes rows from its own mask only.
 * - Only the owner fills the column, and only its reset clears it. The values live as long as the owner's batch: the node
 *   asks the child for the next one when it is asked itself.
 * - A node whose rows are not its child's batch of the moment (a sort, a hash table, a spill, a set operation) shares
 *   nothing; the validator refuses it.
 * So a filter copies no value. A nested loop whose inner side gives at most one row shares the columns of the outer batch
 * and copies the inner row's into columns of its own; with more inner rows it shares the inner batch, and the outer row's
 * columns are its own, constant ones (RCOL_FLAG_CONST).
 *
 * A mask only gets smaller on the way up, and rowset_materialize_col () decodes for the rows active in the rowset it is
 * given, not for all of the owner's. So what a node asks for is decoded for every reader above it, provided that the node
 * asks before it excludes rows by a part of a condition: to evaluate OR or CASE for some of the rows, it keeps those in a
 * mask of its own and asks with the rowset as it is, else the rows it had decided already are read undecoded.
 *
 * cur_row is the row of the batch a parent works on when it runs another child for each row (the inner side of a nested
 * loop, a correlated subquery). The parent sets it in the rowset of the child that gives it the rows, and a node below
 * the other child reads its outer values there: it names that rowset and the column in it, whoever owns the column. The
 * parent materializes the deferred columns that side reads, once for the batch, before it opens it.
 */

#ifndef _ROWSET_H_
#define _ROWSET_H_

#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#include "dbtype_def.h"
#include "system.h"

struct tp_domain;
struct qfile_tuple_value_type_list;

#define ROWSET_DEFAULT_CAP    256U
#define ROWSET_MAX_CAP        1024U
#define ROWSET_MASK_WORDS     (ROWSET_MAX_CAP / 64U)
#define ROWSET_ARRAY_ALIGN    64U	/* the rowset, each column's arrays and the arena slab start at a cache line */
#define ROWSET_VALUE_ALIGN    8U	/* every arena allocation */

typedef enum rowset_col_fmt
{
  RCOL_FMT_FIXED = 0,
  RCOL_FMT_SLICE = 1,
  RCOL_FMT_DBVAL = 2,
  RCOL_FMT_NUMBERS = 3		/* NUMERIC values that a program computes with (rowset_numeric.h); never a column of a node */
} ROWSET_COL_FMT;

#define ROWSET_TYPE_NUMBERS   0xFF	/* the type_id of an RCOL_FMT_NUMBERS column, whose domain is a NUMERIC */

#define RCOL_FLAG_CONST       0x1	/* every row has the value of row 0: only row 0 is filled and read */
#define RCOL_FLAG_SHARED      0x2	/* in the plan only: the column is one of a child's rowset */

#define RCOL_SLICE_ENCODED    0x1	/* the value as its column stores it, read only through rowset_get_dbval ()
					 * (a VARCHAR that carries a LOB stream marker) */
#define RCOL_SLICE_MAX        0x2	/* the maximum string, above every other: the bound of a LIKE in a constant column. It
					 * has no bytes; read only through rowset_get_dbval () */

typedef struct rowset_slice
{
  const char *ptr;		/* not NUL-terminated; not NULL unless the value is */
  uint32_t len;			/* bytes; of a BIT bits */
  uint32_t flags;		/* RCOL_SLICE_* */
} ROWSET_SLICE;

/* the head of the data of an RCOL_FMT_NUMBERS column; the values follow it, then a scale for each */
typedef struct rowset_num
{
  uint8_t form;			/* ROWSET_NUM_FORM (rowset_numeric.h) */
  bool is_mixed;		/* integers: scales[] is set */
  int16_t scale;		/* integers: that of all values */
  uint32_t cap;
} ROWSET_NUM;

#define ROWSET_NUM_HEAD       64U	/* the values begin at a cache line */
#define ROWSET_NUM_VALUE      32U	/* the room of a value in the widest form */

typedef struct rowset ROWSET;

typedef struct rowset_col
{
  uint8_t fmt;			/* ROWSET_COL_FMT */
  uint8_t type_id;		/* DB_TYPE */
  uint16_t elem_size;		/* the bytes of one element of data */
  uint16_t flags;		/* RCOL_FLAG_CONST */
  uint16_t pos;			/* its position in the rowset that owns it */
  ROWSET *owner;		/* the rowset it lies in; the others that have it share it */
  const struct tp_domain *domain;	/* the domain the producer read the values with */
  uint64_t *null_bits;		/* bit r set: row r is NULL */
  void *data;			/* cap elements: the FIXED value, a ROWSET_SLICE or a DB_VALUE */
} ROWSET_COL;

typedef struct rowset_mask
{
  uint16_t active_cnt;		/* beside the first word, which is all a small rowset uses */
  uint64_t active_bits[ROWSET_MASK_WORDS];	/* bit r set: row r is active; no bit at or past cnt is set */
} ROWSET_MASK;

/* where each row's deferred values start; rows of one batch decode the same columns, so one column index serves all */
typedef struct rowset_delay_ctx
{
  const struct qfile_tuple_value_type_list *layout;	/* the layout of the input tuples */
  const char **tuples;		/* tuples[r]: row r's tuple, in a buffer that outlives the batch */
  uint32_t *next_off;		/* next_off[r]: the offset in tuples[r] where column expanded_up_to starts */
  uint16_t du_start;
  uint16_t du_end;
  uint16_t expanded_up_to;	/* columns [du_start, expanded_up_to) are decoded for the rows of expanded_for */
  ROWSET_MASK expanded_for;	/* the rows of the last expansion; a debug build checks that who reads has no others */
} ROWSET_DELAY_CTX;

typedef struct rowset_arena_chunk ROWSET_ARENA_CHUNK;

/* a bump allocator for the values of one batch; reset in O(1) when the next batch starts */
typedef struct rowset_arena
{
  char *base;			/* the slab in the rowset's segment, ROWSET_ARRAY_ALIGN aligned */
  size_t cap;
  size_t pos;
  ROWSET_ARENA_CHUNK *overflow;	/* chunks for what the slab cannot hold, freed by the reset */
  const HL_HEAPID *heap_id;	/* the heap the chunks are from: that of the running execution */
} ROWSET_ARENA;

struct rowset
{
  ROWSET_COL **cols;		/* cols[c]: column c, in this rowset or in the one it is shared from */
  ROWSET_DELAY_CTX *delay;	/* NULL when no column is deferred */
  uint16_t col_cnt;
  uint16_t cap;
  uint16_t cnt;			/* rows [0, cnt) are filled */
  uint16_t has_values;		/* a SLICE or DBVAL column or a deferred region: the reset has work to do */
  ROWSET_ARENA arena;
  uint16_t cur_row;		/* the row the parent runs another child for */
  ROWSET_MASK mask;
};

/* the plan's description of a row source's output rowset; ROWSET_COL_DESC[col_cnt] follows it */
typedef struct rowset_desc
{
  uint32_t seg_byte_idx;	/* where the rowset lies: an EXEC_SEG_ROWSET segment (a SEG_SLOT_REF) */
  uint32_t byte_offset;
  uint16_t col_cnt;
  uint16_t cap;
  uint16_t du_start;		/* du_start == du_end: no deferred column */
  uint16_t du_end;
  uint32_t arena_bytes;		/* the slab, a multiple of ROWSET_VALUE_ALIGN */
} ROWSET_DESC;

typedef struct rowset_col_desc
{
  uint8_t type_id;		/* DB_TYPE */
  uint8_t flags;		/* RCOL_FLAG_CONST or RCOL_FLAG_SHARED or none */
  uint16_t child;		/* a shared column: the node's child it comes from, counted from 0; else 0 */
  uint16_t child_col;		/* ... and the column of that child's rowset */
  uint16_t reserved;		/* 0 */
} ROWSET_COL_DESC;

static inline const ROWSET_COL_DESC *
rowset_desc_cols (const ROWSET_DESC * desc)
{
  return (const ROWSET_COL_DESC *) (desc + 1);
}

/* a batch of list file tuples (the format of qfile_tuple_layout.h) for rowset_unpack () */
typedef struct rowset_input
{
  const struct qfile_tuple_value_type_list *layout;	/* the layout of every tuple; one column per rowset column */
  const char *const *tuples;	/* tuples[i]: the i-th tuple */
  uint32_t tuple_cnt;		/* 1 to the rowset's cap */
  const char *stable_lo;	/* a tuple inside [stable_lo, stable_hi) outlives the batch: the rowset points into it */
  const char *stable_hi;	/* (a page copy, a work buffer); stable_lo NULL: no tuple does, every value is copied */
} ROWSET_INPUT;

#define ROWSET_UNPACK_KEY_ONLY 0x1	/* decode only the columns before the deferred region; the rest are never read */

extern int rowset_unpack (ROWSET * rs, const ROWSET_INPUT * in, int flags);
extern int rowset_materialize_col (ROWSET * rs, uint32_t col);
extern uint32_t rowset_packed_size (const DB_VALUE * value);
extern int rowset_pack_dbval (const DB_VALUE * value, char *bytes, uint32_t size, ROWSET_SLICE * slice);
extern int rowset_slice_dbval (int type_id, const struct tp_domain *domain, const ROWSET_SLICE * slice, DB_VALUE * out);
extern int rowset_enum_dbval (const struct tp_domain *domain, unsigned short number, DB_VALUE * out);
extern int rowset_get_dbval (const ROWSET * rs, uint32_t col, uint32_t row, DB_VALUE * out);

/* whether col can be read: it is not deferred, or a consumer has materialized it */
static inline bool
rowset_col_ready (const ROWSET * rs, uint32_t col)
{
  const uint32_t pos = rs->cols[col]->pos;
  const ROWSET_DELAY_CTX *delay = rs->cols[col]->owner->delay;

  return delay == NULL || pos < delay->du_start || pos >= delay->du_end || pos < delay->expanded_up_to;
}

/* the length of a slice counts bits */
static inline bool
rowset_type_is_bits (int type_id)
{
  return type_id == DB_TYPE_BIT || type_id == DB_TYPE_VARBIT;
}

extern ROWSET_COL_FMT rowset_col_fmt_of_type (int type_id, uint16_t * elem_size);
extern bool rowset_desc_has_values (const ROWSET_DESC * desc);
extern uint64_t rowset_layout (const ROWSET_DESC * desc, char *base);
extern void rowset_reset (ROWSET * rs);

extern void *rowset_arena_alloc_overflow (ROWSET_ARENA * arena, size_t len);
extern void rowset_arena_reset (ROWSET_ARENA * arena);

/*
 * rowset_arena_alloc () - len bytes for a value of the current batch, ROWSET_VALUE_ALIGN aligned
 *   return: the bytes, or NULL with ER_OUT_OF_VIRTUAL_MEMORY set
 */
static inline void *
rowset_arena_alloc (ROWSET_ARENA * arena, size_t len)
{
  size_t pos = arena->pos;

  if (pos + len <= arena->cap)
    {
      arena->pos = (pos + len + ROWSET_VALUE_ALIGN - 1) & ~(size_t) (ROWSET_VALUE_ALIGN - 1);
      return arena->base + pos;
    }
  return rowset_arena_alloc_overflow (arena, len);
}

/* rows [0, rs->cnt) become the active rows. Only the words of rs->cap are written, one for a single-row plan: the ones
 * past them stay 0 from the layout */
static inline void
rowset_mask_fill (ROWSET * rs)
{
  const uint32_t words = (rs->cap + 63U) / 64U;
  uint32_t full = rs->cnt / 64U, i;

  for (i = 0; i < full; i++)
    {
      rs->mask.active_bits[i] = ~(uint64_t) 0;
    }
  if (rs->cnt % 64U != 0)
    {
      rs->mask.active_bits[full++] = (~(uint64_t) 0) >> (64U - rs->cnt % 64U);
    }
  for (i = full; i < words; i++)
    {
      rs->mask.active_bits[i] = 0;
    }
  rs->mask.active_cnt = rs->cnt;
}

/* rs, empty after its reset, gets the rows of from, a child's rowset it shares columns with. Rows rs excludes afterwards
 * stay active in from */
static inline void
rowset_take_rows (ROWSET * rs, const ROWSET * from)
{
  assert (rs->cap == from->cap && rs->cnt == 0);
  rs->cnt = from->cnt;
  rs->mask.active_cnt = from->mask.active_cnt;
  memcpy (rs->mask.active_bits, from->mask.active_bits, (rs->cap + 63U) / 64U * sizeof (uint64_t));
}

static inline bool
rowset_row_active (const ROWSET * rs, uint32_t row)
{
  return (rs->mask.active_bits[row / 64U] >> (row % 64U)) & 1;
}

/* row leaves the batch; its deferred values are never decoded */
static inline void
rowset_mask_exclude (ROWSET * rs, uint32_t row)
{
  if (rowset_row_active (rs, row))
    {
      rs->mask.active_bits[row / 64U] &= ~((uint64_t) 1 << (row % 64U));
      rs->mask.active_cnt--;
    }
}

static inline bool
rowset_all_active (const ROWSET * rs)
{
  return rs->mask.active_cnt == rs->cnt;
}

/* the element that holds row's value: row 0 for a constant column */
static inline uint32_t
rowset_cell (const ROWSET_COL * col, uint32_t row)
{
  return (col->flags & RCOL_FLAG_CONST) ? 0 : row;
}

static inline bool
rowset_is_null (const ROWSET_COL * col, uint32_t row)
{
  uint32_t cell = rowset_cell (col, row);

  return (col->null_bits[cell / 64U] >> (cell % 64U)) & 1;
}

/* *INDENT-OFF* */
/*
 * rowset_each_row () - the one walk over the wanted rows of a batch: f (row) for each in their order
 *   return: NO_ERROR, or the first other value that f returned; the walk ends there
 *   HAS_DENSE: a word whose 64 rows are all wanted is counted through. For a small f alone: f is compiled in twice. (Measured: 4 to
 *		7 % fewer instructions for sums and products of NUMERIC, 2 % more where f calls a core)
 *   wanted(in): no bit at or past cnt is set
 *   error_row(out): the row of that value; not written without one
 *
 * f is compiled into the walk. (A range for a for statement was measured: 2 to 10 instructions more for a row.)
 */
template <bool HAS_DENSE = false, typename F>
static inline __attribute__ ((always_inline)) int
rowset_each_row (const uint64_t * wanted, uint32_t cnt, uint32_t * error_row, F f)
{
  const uint32_t words = (cnt + 63U) / 64U;
  uint32_t w, row;
  int error;

  for (w = 0; w < words; w++)
    {
      uint64_t todo = wanted[w];

      if (HAS_DENSE && todo == ~(uint64_t) 0)
	{
	  for (row = w * 64U; row < (w + 1) * 64U; row++)
	    {
	      error = f (row);
	      if (__builtin_expect (error != 0, 0))
		{
		  *error_row = row;
		  return error;
		}
	    }
	  continue;
	}
      for (; todo != 0; todo &= todo - 1)
	{
	  row = w * 64U + (uint32_t) __builtin_ctzll (todo);
	  error = f (row);
	  if (__builtin_expect (error != 0, 0))
	    {
	      *error_row = row;
	      return error;
	    }
	}
    }
  return 0;
}

/* ... of a body that cannot fail */
template <bool HAS_DENSE = false, typename F>
static inline __attribute__ ((always_inline)) void
rowset_each_row (const uint64_t * wanted, uint32_t cnt, F f)
{
  uint32_t row;

  (void) rowset_each_row<HAS_DENSE> (wanted, cnt, &row, [&] (uint32_t row) { f (row); return 0; });
}
/* *INDENT-ON* */

static inline const void *
rowset_fixed (const ROWSET_COL * col, uint32_t row)
{
  return (const char *) col->data + (size_t) rowset_cell (col, row) * col->elem_size;
}

static inline const ROWSET_SLICE *
rowset_slice (const ROWSET_COL * col, uint32_t row)
{
  return (const ROWSET_SLICE *) col->data + rowset_cell (col, row);
}

static inline const DB_VALUE *
rowset_dbval (const ROWSET_COL * col, uint32_t row)
{
  return (const DB_VALUE *) col->data + rowset_cell (col, row);
}

#endif /* _ROWSET_H_ */
