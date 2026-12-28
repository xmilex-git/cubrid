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
 * rowset_fn_date_cast.c - conversions from and to dates and times over a batch (rowset_fn.h)
 */

#include "rowset_fn_date.h"

#include "object_domain.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* *INDENT-OFF* */
/* put (row, to): false for a value that does not fit, whose row goes through the conversion of the row path */
template <typename TO, typename F>
static inline __attribute__ ((always_inline)) int
rfn_cast_each (ROWSET_FN_CALL *call, F put)
{
  TO *const d = (TO *) call->dst->data;

  return rfn_each_value (call, call->args[0], NULL, [=] (uint32_t row) -> int
    {
      return __builtin_expect (put (row, d + row), 1) ? NO_ERROR : ROWSET_FN_ROW_FAILS;
    });
}

/* a value with the zone of the session, by a rule that is known; false: by db_date_assign () */
template <int SRC, int DST, bool FROM_UTC, typename FROM, typename TO>
static inline bool
rfn_cast_by_rule (const rfn_zone<FROM_UTC> &zone, const FROM &from, TO *to, bool *has_value)
{
  constexpr bool has_zone = DST == DB_TYPE_TIMESTAMPTZ || DST == DB_TYPE_DATETIMETZ;
  constexpr bool to_seconds = DST == DB_TYPE_TIMESTAMP || DST == DB_TYPE_TIMESTAMPLTZ || DST == DB_TYPE_TIMESTAMPTZ;
  DB_DATETIME at, other;

  if constexpr (SRC == DB_TYPE_TIMESTAMP || SRC == DB_TYPE_TIMESTAMPLTZ)
    {
      db_timestamp_as_utc (from, &at);
    }
  else if constexpr (SRC == DB_TYPE_DATE)
    {
      at.date = from;
      at.time = 0;
    }
  else
    {
      at = from;
    }
  const typename rfn_zone<FROM_UTC>::span *const by = zone.find (at);

  if (__builtin_expect (by == NULL, 0))
    {
      return false;
    }
  if constexpr (FROM_UTC && has_zone)
    {
      other = at;		/* it stays in UTC */
    }
  else
    {
      zone.add (at, by, &other);
    }

  *has_value = true;
  if constexpr (to_seconds)
    {
      const DB_TIME time = other.time / 1000;
      date_conversion_error error;
      DB_UTIME utime;

      *has_value = db_timestamp_encode_utc_core (&other.date, &time, &utime, &error) == NO_ERROR;
      if constexpr (has_zone)
	{
	  to->timestamp = utime;
	  to->tz_id = by->tz_id;
	}
      else
	{
	  *to = utime;
	}
    }
  else if constexpr (DST == DB_TYPE_DATETIMETZ)
    {
      to->datetime = other;
      to->tz_id = by->tz_id;
    }
  else if constexpr (DST == DB_TYPE_DATE)
    {
      *to = other.date;
    }
  else if constexpr (DST == DB_TYPE_TIME)
    {
      *to = other.time / 1000;
    }
  else
    {
      *to = other;
    }
  return true;
}

template <int SRC, int DST>
static int
rfn_cast_date (ROWSET_FN_CALL *call)
{
  typedef typename rowset_type<DST>::cell TO;
  constexpr bool is_local = SRC == DB_TYPE_DATE || SRC == DB_TYPE_DATETIME;
  constexpr bool to_local = DST == DB_TYPE_DATE || DST == DB_TYPE_TIME || DST == DB_TYPE_DATETIME;
  constexpr bool has_zone = DST == DB_TYPE_TIMESTAMPTZ || DST == DB_TYPE_DATETIMETZ;
  constexpr bool is_of_session = is_local ? !to_local
    : (SRC != DB_TYPE_TIMESTAMPTZ && SRC != DB_TYPE_DATETIMETZ && (to_local || has_zone));
  const rfn_cells<SRC> from (call->args[0]);
  const rfn_zone<!is_local> zone (is_of_session ? call : NULL);
  TZ_REGION session;

  tz_get_session_tz_region (&session);
  return rfn_cast_each<TO> (call, [=] (uint32_t row, TO *to) -> bool
    {
      date_conversion_error error;

      if constexpr (is_of_session)
	{
	  bool has_value;

	  if (rfn_cast_by_rule<SRC, DST> (zone, from[row], to, &has_value))
	    {
	      return has_value;
	    }
	}
      return db_date_assign<(DB_TYPE) SRC, (DB_TYPE) DST> (from[row], &session, to, &error) == NO_ERROR;
    });
}

template <int DST>
static int
rfn_cast_text_to_date (ROWSET_FN_CALL *call)
{
  typedef typename rowset_type<DST>::cell TO;
  const ROWSET_COL *const from = call->args[0];

  return rfn_cast_each<TO> (call, [=] (uint32_t row, TO *to) -> bool
    {
      const ROWSET_SLICE *const s = rowset_slice (from, row);
      date_conversion_error error;

      return db_date_of_text<(DB_TYPE) DST> (s->ptr, (int) s->len, to, &error) == NO_ERROR;
    });
}

/* to VARCHAR */
template <int SRC>
static int
rfn_cast_date_to_text (ROWSET_FN_CALL *call)
{
  const rfn_cells<SRC> from (call->args[0]);
  const rfn_zone<true> zone (SRC == DB_TYPE_TIMESTAMP || SRC == DB_TYPE_TIMESTAMPLTZ || SRC == DB_TYPE_DATETIMELTZ ? call : NULL);
  const int precision = call->dst->domain->precision;
  TZ_REGION session;

  tz_get_session_tz_region (&session);
  return rfn_each_value (call, call->args[0], NULL, [=] (uint32_t row) -> int
    {
      char text[DB_DEFAULT_TEXT];
      date_conversion_error error;
      int length = -1;

      if constexpr (SRC == DB_TYPE_TIMESTAMP)
	{
	  DB_DATETIME local;
	  bool has_value;

	  if (rfn_cast_by_rule<SRC, DB_TYPE_DATETIME> (zone, from[row], &local, &has_value))
	    {
	      length = db_local_timestamp_text (local, text);
	    }
	}
      else if constexpr (SRC == DB_TYPE_TIMESTAMPLTZ || SRC == DB_TYPE_DATETIMELTZ)
	{
	  constexpr DB_TYPE ZONED = SRC == DB_TYPE_TIMESTAMPLTZ ? DB_TYPE_TIMESTAMPTZ : DB_TYPE_DATETIMETZ;
	  typename rowset_type<ZONED>::cell zoned;
	  bool has_value;

	  if (rfn_cast_by_rule<SRC, ZONED> (zone, from[row], &zoned, &has_value) && has_value)
	    {
	      length = db_date_as_text<ZONED> (zoned, &session, text, &error);
	    }
	}
      if (length < 0)
	{
	  length = db_date_as_text<(DB_TYPE) SRC> (from[row], &session, text, &error);
	}

      if (length == 0 || (precision != TP_FLOATING_PRECISION_VALUE && length > precision))
	{
	  return ROWSET_FN_ROW_FAILS;
	}
      return rfn_put_text (call, row, text, length);
    });
}

#define RFN_CASTS_TO(dst) \
  { DB_TYPE_CHAR, dst, rfn_cast_text_to_date<dst> }, \
  { DB_TYPE_VARCHAR, dst, rfn_cast_text_to_date<dst> }, \
  { DB_TYPE_TIMESTAMP, dst, rfn_cast_date<DB_TYPE_TIMESTAMP, dst> }, \
  { DB_TYPE_TIMESTAMPLTZ, dst, rfn_cast_date<DB_TYPE_TIMESTAMPLTZ, dst> }, \
  { DB_TYPE_TIMESTAMPTZ, dst, rfn_cast_date<DB_TYPE_TIMESTAMPTZ, dst> }, \
  { DB_TYPE_DATETIME, dst, rfn_cast_date<DB_TYPE_DATETIME, dst> }, \
  { DB_TYPE_DATETIMELTZ, dst, rfn_cast_date<DB_TYPE_DATETIMELTZ, dst> }, \
  { DB_TYPE_DATETIMETZ, dst, rfn_cast_date<DB_TYPE_DATETIMETZ, dst> }

#define RFN_CAST_OF_DATE(dst) { DB_TYPE_DATE, dst, rfn_cast_date<DB_TYPE_DATE, dst> }
#define RFN_CAST_TO_TEXT(src) { src, DB_TYPE_VARCHAR, rfn_cast_date_to_text<src> }

const ROWSET_FN_CAST_ENTRY rowset_fn_Date_casts[] =
{
  RFN_CASTS_TO (DB_TYPE_DATE),
  RFN_CASTS_TO (DB_TYPE_TIME),
  RFN_CASTS_TO (DB_TYPE_TIMESTAMP),
  RFN_CASTS_TO (DB_TYPE_TIMESTAMPLTZ),
  RFN_CASTS_TO (DB_TYPE_TIMESTAMPTZ),
  RFN_CASTS_TO (DB_TYPE_DATETIME),
  RFN_CASTS_TO (DB_TYPE_DATETIMELTZ),
  RFN_CASTS_TO (DB_TYPE_DATETIMETZ),
  RFN_CAST_OF_DATE (DB_TYPE_TIMESTAMP),
  RFN_CAST_OF_DATE (DB_TYPE_TIMESTAMPLTZ),
  RFN_CAST_OF_DATE (DB_TYPE_TIMESTAMPTZ),
  RFN_CAST_OF_DATE (DB_TYPE_DATETIME),
  RFN_CAST_OF_DATE (DB_TYPE_DATETIMELTZ),
  RFN_CAST_OF_DATE (DB_TYPE_DATETIMETZ),
  RFN_CAST_TO_TEXT (DB_TYPE_DATE),
  RFN_CAST_TO_TEXT (DB_TYPE_TIME),
  RFN_CAST_TO_TEXT (DB_TYPE_TIMESTAMP),
  RFN_CAST_TO_TEXT (DB_TYPE_TIMESTAMPLTZ),
  RFN_CAST_TO_TEXT (DB_TYPE_TIMESTAMPTZ),
  RFN_CAST_TO_TEXT (DB_TYPE_DATETIME),
  RFN_CAST_TO_TEXT (DB_TYPE_DATETIMELTZ),
  RFN_CAST_TO_TEXT (DB_TYPE_DATETIMETZ),
  { 0, 0, NULL }
};
/* *INDENT-ON* */
