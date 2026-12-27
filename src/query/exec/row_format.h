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
 * row_format.h - a row of a batch as one record of bytes, and back (CBRD-28929)
 *
 * A join, an aggregate, a sort and a materialized input keep their rows as records, in memory and in a temp file. A record is
 *
 *   uint32   its length, a multiple of ROW_RECORD_ALIGN; ROW_RECORD_MATCHED is a mark of the join
 *   uint64   the hash of its key, if the format has one
 *   extra    bytes of the user, the accumulators of an aggregate; row_format_fill () does not write them
 *   bits     one for each column: it is NULL
 *   fixed    the cell of each column of a fixed size, as the batch has it, in the byte order of the host. A NULL one is zeros
 *   slices   for each other column its length and its bytes, nothing for a NULL: a byte with the length, or ROW_SLICE_LONG and a uint32
 *	      with the length and ROW_SLICE_ENCODED (RCOL_SLICE_ENCODED). The bytes of a JSON document start at a multiple of 4.
 *	      An encoded string has bytes, so one without is the maximum string (RCOL_SLICE_MAX, LIKE_MATCH_UPPER_BOUND ())
 *
 * All but the slices stands at a place that is settled once, when the operator opens. The format knows sizes and NULL and no
 * type: a cell is copied as it is. Who has a key puts its columns first (rowset_key.h) and reads those alone to compare them.
 *
 * Rows are named by a list: rows[i] is the row of the batch, records[i] its record. A record starts at a multiple of
 * ROW_RECORD_ALIGN in memory. Slices that row_format_read () gives point into the record.
 */

#ifndef _ROW_FORMAT_H_
#define _ROW_FORMAT_H_

#include <stdint.h>
#include <string.h>

#include "rowset.h"

#define ROW_RECORD_ALIGN      4U
#define ROW_RECORD_MATCHED    0x80000000U
#define ROW_RECORD_HASH       4U	/* the place of the hash */

#define ROW_SLICE_LONG        0xFFU
#define ROW_SLICE_ENCODED     0x80000000U

typedef struct row_format_col
{
  uint32_t offset;		/* of a fixed cell */
  uint8_t size;			/* of a fixed cell; a NULL column has 0 */
  bool is_slice;
  bool is_bits;			/* the length of the slice counts bits */
  bool is_aligned;		/* JSON */
} ROW_FORMAT_COL;

typedef struct row_format
{
  ROW_FORMAT_COL *cols;
  uint32_t col_cnt;
  uint32_t extra_offset;	/* also where the head ends */
  uint32_t null_offset;
  uint32_t slice_offset;	/* the bytes before the slices */
  bool has_hash;
} ROW_FORMAT;

extern bool row_format_init (ROW_FORMAT * format, ROW_FORMAT_COL * room, const ROWSET_COL * const *cols,
			     uint32_t col_cnt, bool has_hash, uint32_t extra_bytes);
extern int row_format_sizes (const ROW_FORMAT * format, const ROWSET_COL * const *cols, const uint16_t * rows,
			     uint32_t cnt, uint32_t * length);
extern void row_format_fill (const ROW_FORMAT * format, const ROWSET_COL * const *cols, const uint16_t * rows,
			     uint32_t cnt, const uint32_t * length, const uint64_t * hash, char *const *records);
extern void row_format_read (const ROW_FORMAT * format, const char *const *records, uint32_t cnt, uint32_t first_col,
			     uint32_t end_col, ROWSET_COL * const *to);

static inline uint32_t
row_record_length (const char *record)
{
  uint32_t head;

  memcpy (&head, record, sizeof (head));
  return head & ~ROW_RECORD_MATCHED;
}

static inline uint64_t
row_record_hash (const char *record)
{
  uint64_t hash;

  memcpy (&hash, record + ROW_RECORD_HASH, sizeof (hash));
  return hash;
}

static inline bool
row_record_is_matched (const char *record)
{
  uint32_t head;

  memcpy (&head, record, sizeof (head));
  return (head & ROW_RECORD_MATCHED) != 0;
}

static inline void
row_record_set_matched (char *record)
{
  const uint32_t head = row_record_length (record) | ROW_RECORD_MATCHED;

  memcpy (record, &head, sizeof (head));
}

/* the rows of a mask as a list; list has room for cnt */
static inline uint32_t
row_list_of_mask (const uint64_t * rows, uint32_t cnt, uint16_t * list)
{
  uint32_t n = 0;

  /* *INDENT-OFF* */
  rowset_each_row<true> (rows, cnt, [&] (uint32_t row) { list[n++] = (uint16_t) row; });
  /* *INDENT-ON* */
  return n;
}

#endif /* _ROW_FORMAT_H_ */
