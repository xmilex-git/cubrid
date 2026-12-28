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
 * session) it takes before the first row, and it keeps the rule of the zone from row to row (rfn_zone). rfn_each_value () is the walk over the rows whose operands are not NULL.
 */

#ifndef _ROWSET_FN_DATE_H_
#define _ROWSET_FN_DATE_H_

#include "rowset_fn.h"

#include <string.h>

#include "date_opfunc.h"
#include "db_date_status.h"
#include "error_manager.h"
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
  rfn_cells (ROWSET_FN_CALL *, const ROWSET_COL *col) : rfn_cells (col) {}
  inline const cell &operator[] (uint32_t row) const { return cells[row & mask]; }
};

/******************************************************************************
 * the time zone of the session over a batch
 ******************************************************************************/

/*
 * How to go from UTC to the zone of the session (FROM_UTC), or from there to UTC. To look for the rule of a time costs more than a
 * thousand instructions, but a rule (TZ_ID) holds for months, and it comes again a year later at the earliest. So when two times
 * of a quarter have the same rule, each time between them has it. A span grows with each row outside of it whose rule is
 * looked for; the rows inside only add.
 */
template <bool FROM_UTC>
struct rfn_zone
{
  struct span
  {
    DB_BIGINT first, last;	/* seconds; first > last: no span */
    int offset;			/* the seconds to add */
    TZ_ID tz_id;
  };
  enum { QUARTERS = 64, QUARTER_BITS = 23 };	/* 97 days */

  span *spans;			/* two for each quarter; NULL: not worth it for so few rows */

  /* call: NULL when no row will ask */
  explicit rfn_zone (ROWSET_FN_CALL *call) : spans (NULL)
  {
    if (call == NULL || call->cnt < 16)
      {
	return;
      }
    spans = (span *) rowset_arena_alloc (call->arena, 2 * QUARTERS * sizeof (span));
    if (spans == NULL)
      {
	er_clear ();		/* each row looks for its rule */
	return;
      }
    for (int i = 0; i < 2 * QUARTERS; i++)
      {
	spans[i].first = 1;
	spans[i].last = 0;
      }
  }

  /* NULL: the caller converts the value alone, which also knows the error */
  inline const span *find (const DB_DATETIME &at) const
  {
    if (spans == NULL || at.date == 0)
      {
	return NULL;
      }
    const DB_BIGINT second = (DB_BIGINT) at.date * SECONDS_OF_ONE_DAY + at.time / 1000;
    span *const two = spans + 2 * ((second >> QUARTER_BITS) % QUARTERS);

    if (__builtin_expect (two[0].first <= second && second <= two[0].last, 1))
      {
	return two;
      }
    return two[1].first <= second && second <= two[1].last ? two + 1 : look (two, second, at);
  }

  static __attribute__ ((noinline)) const span *look (span *two, DB_BIGINT second, const DB_DATETIME &at)
  {
    const DB_DATETIME from = { at.date, at.time - at.time % 1000 };
    const DB_BIGINT quarter = second >> QUARTER_BITS;
    date_conversion_error error;
    DB_DATETIMETZ zoned;
    int of_quarter = 0;

    if (FROM_UTC ? tz_create_session_tzid_for_datetime_core (&from, true, &zoned.tz_id, &error) != NO_ERROR
	|| tz_utc_datetimetz_to_local_core (&from, &zoned.tz_id, &zoned.datetime, &error) != NO_ERROR
	: tz_create_datetimetz_from_ses_core (&from, &zoned, &error) != NO_ERROR)
      {
	return NULL;
      }
    for (int i = 0; i < 2; i++)
      {
	if (two[i].first <= two[i].last && (two[i].first >> QUARTER_BITS) == quarter)
	  {
	    if (two[i].tz_id == zoned.tz_id)
	      {
		two[i].first = MIN (two[i].first, second);
		two[i].last = MAX (two[i].last, second);
		return two + i;
	      }
	    of_quarter = i == 0 ? 1 : of_quarter;
	  }
      }
    two[of_quarter].first = two[of_quarter].last = second;
    two[of_quarter].offset = (int) ((DB_BIGINT) zoned.datetime.date * SECONDS_OF_ONE_DAY + zoned.datetime.time / 1000 - second);
    two[of_quarter].tz_id = zoned.tz_id;
    return two + of_quarter;
  }

  static inline void add (const DB_DATETIME &at, const span *by, DB_DATETIME *to)
  {
    int ms = (int) at.time + by->offset * 1000;
    DB_DATE date = at.date;

    if (ms < 0)
      {
	ms += MILLISECONDS_OF_ONE_DAY;
	date--;
      }
    else if (ms >= MILLISECONDS_OF_ONE_DAY)
      {
	ms -= MILLISECONDS_OF_ONE_DAY;
	date++;
      }
    to->date = date;
    to->time = (unsigned int) ms;
  }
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
  rfn_zone<true> zone;

  rfn_local (ROWSET_FN_CALL *call, const ROWSET_COL *col) : rfn_cells (col), zone (call) { tz_get_session_tz_region (&region); }
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    DB_DATETIME utc;

    db_timestamp_as_utc ((*this)[row], &utc);
    const rfn_zone<true>::span *const by = zone.find (utc);

    if (__builtin_expect (by != NULL, 1))
      {
	zone.add (utc, by, local);
	return true;
      }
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
  rfn_zone<true> zone;

  rfn_local (ROWSET_FN_CALL *call, const ROWSET_COL *col) : rfn_cells (col), zone (call) {}
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    const DB_DATETIME &utc = (*this)[row];
    const rfn_zone<true>::span *const by = zone.find (utc);

    if (__builtin_expect (by != NULL, 1))
      {
	zone.add (utc, by, local);
	return true;
      }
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

  rfn_local (ROWSET_FN_CALL *, const ROWSET_COL *from) : col (from) {}
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    const ROWSET_SLICE *const s = rowset_slice (col, row);

    return db_date_parse_datetime_parts_core (s->ptr, (int) s->len, local, NULL, NULL, NULL, NULL, error) == NO_ERROR;
  }
};
/* *INDENT-ON* */

#endif /* _ROWSET_FN_DATE_H_ */
