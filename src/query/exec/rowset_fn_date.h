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
 * rowset_fn_date.h - how a loop reads a date or a time: for rowset_fn_date.c and rowset_fn_date_cast.c, and nobody else
 *
 * rfn_local<TYPE> reads a cell as the date and time that the session sees. What it needs for all rows (the time zone of the
 * session) it takes before the first row. rfn_each_value () is the walk over the rows whose operands are not NULL.
 */

#ifndef _ROWSET_FN_DATE_H_
#define _ROWSET_FN_DATE_H_

#include "rowset_fn.h"

#include <string.h>

#include "date_opfunc.h"
#include "db_date_status.h"
#include "rowset_type.h"
#include "tz_support.h"

/* *INDENT-OFF* */
/* f (row) for the wanted rows whose operands are not NULL; the others get their NULL bits here, a word at a time */
template <typename F>
static inline __attribute__ ((always_inline)) int
rfn_each_value (ROWSET_FN_CALL *call, const ROWSET_COL *a, const ROWSET_COL *b, F f)
{
  uint64_t left[ROWSET_MASK_WORDS];

  for (uint32_t w = 0; w < (call->cnt + 63U) / 64U; w++)
    {
      uint64_t nulls = (a->flags & RCOL_FLAG_CONST) ? (uint64_t) 0 - (a->null_bits[0] & 1) : a->null_bits[w];

      if (b != NULL)
	{
	  nulls |= (b->flags & RCOL_FLAG_CONST) ? (uint64_t) 0 - (b->null_bits[0] & 1) : b->null_bits[w];
	}
      call->dst->null_bits[w] = (call->dst->null_bits[w] & ~call->rows[w]) | (nulls & call->rows[w]);
      left[w] = call->rows[w] & ~nulls;
    }
  return rowset_each_row (left, call->cnt, &call->error_row, f);
}

/* the text of a row: in the buffer first, for its size is known only at its end */
static inline int
rfn_put_text (ROWSET_FN_CALL *call, uint32_t row, const char *text, int length)
{
  char *const copy = (char *) rowset_arena_alloc (call->arena, length);

  if (copy == NULL)
    {
      return ER_OUT_OF_VIRTUAL_MEMORY;
    }
  memcpy (copy, text, length);
  rowset_fn_put_bytes (call->dst, row, copy, (uint32_t) length, false);
  return NO_ERROR;
}

/* the cells of a column of a fixed size, one for every row of a constant */
template <int TYPE>
struct rfn_cells
{
  typedef typename rowset_type<TYPE>::cell cell;
  const cell *cells;
  uint32_t mask;

  explicit rfn_cells (const ROWSET_COL *col)
    : cells ((const cell *) col->data), mask ((col->flags & RCOL_FLAG_CONST) ? 0 : UINT32_MAX) {}
  inline const cell &operator[] (uint32_t row) const { return cells[row & mask]; }
};

/******************************************************************************
 * a cell as the date and time of the session. read (row, &local, error): false for one that has none, with the reason in error
 ******************************************************************************/

template <int TYPE>
struct rfn_local;

template <>
struct rfn_local<DB_TYPE_DATE> : rfn_cells<DB_TYPE_DATE>
{
  using rfn_cells::rfn_cells;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    local->date = (*this)[row];
    local->time = 0;
    return true;
  }
};

template <>
struct rfn_local<DB_TYPE_TIME> : rfn_cells<DB_TYPE_TIME>
{
  using rfn_cells::rfn_cells;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    local->date = 0;
    local->time = (*this)[row] % SECONDS_OF_ONE_DAY * 1000;
    return true;
  }
};

template <>
struct rfn_local<DB_TYPE_DATETIME> : rfn_cells<DB_TYPE_DATETIME>
{
  using rfn_cells::rfn_cells;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    *local = (*this)[row];
    return true;
  }
};

/* a timestamp that the zone cannot show is the zero date */
template <>
struct rfn_local<DB_TYPE_TIMESTAMP> : rfn_cells<DB_TYPE_TIMESTAMP>
{
  TZ_REGION region;

  explicit rfn_local (const ROWSET_COL *col) : rfn_cells (col) { tz_get_session_tz_region (&region); }
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    (void) db_date_as_local<DB_TYPE_TIMESTAMP> ((*this)[row], &region, local, error);
    return true;
  }
};

template <>
struct rfn_local<DB_TYPE_TIMESTAMPLTZ> : rfn_local<DB_TYPE_TIMESTAMP>
{
  using rfn_local<DB_TYPE_TIMESTAMP>::rfn_local;
};

template <>
struct rfn_local<DB_TYPE_TIMESTAMPTZ> : rfn_cells<DB_TYPE_TIMESTAMPTZ>
{
  using rfn_cells::rfn_cells;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    return db_date_as_local<DB_TYPE_TIMESTAMPTZ> ((*this)[row], NULL, local, error) == NO_ERROR;
  }
};

template <>
struct rfn_local<DB_TYPE_DATETIMELTZ> : rfn_cells<DB_TYPE_DATETIMELTZ>
{
  using rfn_cells::rfn_cells;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    return db_date_as_local<DB_TYPE_DATETIMELTZ> ((*this)[row], NULL, local, error) == NO_ERROR;
  }
};

template <>
struct rfn_local<DB_TYPE_DATETIMETZ> : rfn_cells<DB_TYPE_DATETIMETZ>
{
  using rfn_cells::rfn_cells;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    return db_date_as_local<DB_TYPE_DATETIMETZ> ((*this)[row], NULL, local, error) == NO_ERROR;
  }
};

/* a string as a date and time */
template <>
struct rfn_local<RFN_STRING>
{
  const ROWSET_COL *col;

  explicit rfn_local (const ROWSET_COL *from) : col (from) {}
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    const ROWSET_SLICE *const s = rowset_slice (col, row);

    return db_date_parse_datetime_parts_core (s->ptr, (int) s->len, local, NULL, NULL, NULL, NULL, error) == NO_ERROR;
  }
};
/* *INDENT-ON* */

#endif /* _ROWSET_FN_DATE_H_ */
