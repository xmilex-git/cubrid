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

template <int SRC, int DST>
static int
rfn_cast_date (ROWSET_FN_CALL *call)
{
  typedef typename rowset_type<DST>::cell TO;
  const rfn_cells<SRC> from (call->args[0]);
  TZ_REGION session;

  tz_get_session_tz_region (&session);
  return rfn_cast_each<TO> (call, [=] (uint32_t row, TO *to) -> bool
    {
      date_conversion_error error;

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
  const int precision = call->dst->domain->precision;
  TZ_REGION session;

  tz_get_session_tz_region (&session);
  return rfn_each_value (call, call->args[0], NULL, [=] (uint32_t row) -> int
    {
      char text[DB_DEFAULT_TEXT];
      date_conversion_error error;
      const int length = db_date_as_text<(DB_TYPE) SRC> (from[row], &session, text, &error);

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
