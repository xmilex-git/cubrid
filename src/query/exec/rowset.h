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
 * - RCOL_FMT_FIXED: the value as the C type a DB_VALUE holds it in, in host byte order;
 * - RCOL_FMT_SLICE: a ROWSET_SLICE pointing at the characters of a string, in the producer's input when that input
 *   outlives the batch, else in the rowset's arena;
 * - RCOL_FMT_DBVAL: a DB_VALUE, for every type no operator reads in vector form yet.
 *
 * A batch: the producer calls rowset_reset (), fills rows [0, cnt) and marks them active (rowset_mask_fill). A filter
 * excludes rows from the mask; an excluded row is never read again. The batch stays valid until the producer's next
 * call, close_pass or release, or the end of the execution (qexec_ctx_release), whichever comes first.
 *
 * Columns [du_start, du_end) may be deferred: the producer keeps where each row's values start (ROWSET_DELAY_CTX) and
 * decodes them only when a consumer asks for one of them, only for the rows still active (rowset_materialize_col).
 */

#ifndef _ROWSET_H_
#define _ROWSET_H_

#include <stddef.h>
#include <stdint.h>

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
  RCOL_FMT_DBVAL = 2
} ROWSET_COL_FMT;

#define RCOL_FLAG_CONST       0x1	/* every row has the value of row 0: only row 0 is filled and read */

#define RCOL_SLICE_ENCODED    0x1	/* the value as its column stores it, read only through rowset_get_dbval ()
					 * (a VARCHAR that carries a LOB stream marker) */

typedef struct rowset_slice
{
  const char *ptr;		/* not NUL-terminated */
  uint32_t len;			/* bytes */
  uint32_t flags;		/* RCOL_SLICE_* */
} ROWSET_SLICE;

typedef struct rowset_col
{
  uint8_t fmt;			/* ROWSET_COL_FMT */
  uint8_t type_id;		/* DB_TYPE */
  uint16_t elem_size;		/* the bytes of one element of data */
  uint16_t flags;		/* RCOL_FLAG_* */
  const struct tp_domain *domain;	/* the domain the producer read the values with */
  uint64_t *null_bits;		/* bit r set: row r is NULL */
  void *data;			/* cap elements: the FIXED value, a ROWSET_SLICE or a DB_VALUE */
} ROWSET_COL;

typedef struct rowset_mask
{
  uint64_t active_bits[ROWSET_MASK_WORDS];	/* bit r set: row r is active; no bit at or past cnt is set */
  uint16_t active_cnt;
} ROWSET_MASK;

/* where each row's deferred values start; rows of one batch decode the same columns, so one column index serves all */
typedef struct rowset_delay_ctx
{
  const struct qfile_tuple_value_type_list *layout;	/* the layout of the input tuples */
  const char **tuples;		/* tuples[r]: row r's tuple, in a buffer that outlives the batch */
  uint32_t *next_off;		/* next_off[r]: the offset in tuples[r] where column expanded_up_to starts */
  uint16_t du_start;
  uint16_t du_end;
  uint16_t expanded_up_to;	/* columns [du_start, expanded_up_to) are decoded for every active row */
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

typedef struct rowset
{
  ROWSET_COL *cols;
  ROWSET_DELAY_CTX *delay;	/* NULL when no column is deferred */
  uint16_t col_cnt;
  uint16_t cap;
  uint16_t cnt;			/* rows [0, cnt) are filled */
  uint16_t has_values;		/* a SLICE or DBVAL column or a deferred region: the reset has work to do */
  ROWSET_ARENA arena;
  ROWSET_MASK mask;
} ROWSET;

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
  uint8_t flags;		/* RCOL_FLAG_* */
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
extern int rowset_get_dbval (const ROWSET * rs, uint32_t col, uint32_t row, DB_VALUE * out);

/* whether col can be read: it is not deferred, or a consumer has materialized it */
static inline bool
rowset_col_ready (const ROWSET * rs, uint32_t col)
{
  return rs->delay == NULL || col < rs->delay->du_start || col >= rs->delay->du_end || col < rs->delay->expanded_up_to;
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
