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
 * rowset_fn_date.c - functions of dates and times over a batch, and + and - with a date or a time (rowset_fn.h)
 *
 * A function of one date has two parts: a reader (rowset_fn_date.h) gives the date and time that the session sees, and a core
 * of date_opfunc.h computes with it.
 */

#include "rowset_fn_date.h"

#include "arith_op.hpp"
#include "error_manager.h"
#include "string_opfunc.h"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* the function has no value for the row: NULL, or its error */
static int
rfn_no_value (ROWSET_COL * dst, uint32_t row, int error, bool is_null)
{
  if (is_null)
    {
      rowset_fn_put_null (dst, row);
      return NO_ERROR;
    }
  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, error, 0);
  return error;
}

/* *INDENT-OFF* */
/* QUARTER: nothing but a space may follow the date in a string */
template <int TYPE>
struct rfn_local_alone : rfn_local<TYPE>
{
  using rfn_local<TYPE>::rfn_local;
};

template <>
struct rfn_local_alone<RFN_STRING> : rfn_local<RFN_STRING>
{
  using rfn_local<RFN_STRING>::rfn_local;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    const ROWSET_SLICE *const s = rowset_slice (col, row);
    const char *end = NULL;

    return db_date_parse_datetime_parts_core (s->ptr, (int) s->len, local, NULL, NULL, NULL, &end, error) == NO_ERROR
      && (end == NULL || db_date_text_ends (end, s->ptr + s->len));
  }
};

/* the same for a function of a time: a string is read as a time */
template <int TYPE>
struct rfn_local_time : rfn_local<TYPE>
{
  using rfn_local<TYPE>::rfn_local;
};

template <>
struct rfn_local_time<RFN_STRING> : rfn_local<RFN_STRING>
{
  using rfn_local<RFN_STRING>::rfn_local;
  inline bool read (uint32_t row, DB_DATETIME *local, date_conversion_error *error) const
  {
    const ROWSET_SLICE *const s = rowset_slice (col, row);
    DB_TIME time;
    int ms = 0;

    if (db_date_parse_time_core (s->ptr, (int) s->len, &time, &ms, error) != NO_ERROR)
      {
	return false;
      }
    local->date = 0;
    local->time = time % SECONDS_OF_ONE_DAY * 1000 + ms;
    return true;
  }
};

/******************************************************************************
 * functions of one date or time
 ******************************************************************************/

/* CONVERSION: the error of a cell that has no date */
template <typename READER, int CONVERSION, int (*CORE) (const DB_DATETIME &, int *)>
static int
rfn_part (ROWSET_FN_CALL *call)
{
  const READER from (call, call->args[1]);
  int *const d = (int *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[1], NULL, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;
      const int error = from.read (row, &local, &error_of_cell) ? CORE (local, d + row) : CONVERSION;

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });
}

template <int TYPE, int (*CORE) (const DB_DATETIME &, int *)>
static int
rfn_of_date (ROWSET_FN_CALL *call)
{
  return rfn_part<rfn_local<TYPE>, ER_DATE_CONVERSION, CORE> (call);
}

template <int TYPE, int (*CORE) (const DB_DATETIME &, int *)>
static int
rfn_of_time (ROWSET_FN_CALL *call)
{
  return rfn_part<rfn_local_time<TYPE>, ER_TIME_CONVERSION, CORE> (call);
}

/* DATE (), TIME (): the text of the part, SIZE characters at most */
template <typename READER, int CONVERSION, int (*CORE) (const DB_DATETIME &, char *), int SIZE>
static int
rfn_part_text (ROWSET_FN_CALL *call)
{
  const READER from (call, call->args[1]);
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[1], NULL, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;
      char *text;

      if (!from.read (row, &local, &error_of_cell))
	{
	  return rfn_no_value (call->dst, row, CONVERSION, is_null);
	}
      text = (char *) rowset_arena_alloc (call->arena, SIZE);
      if (text == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      rowset_fn_put_bytes (call->dst, row, text, (uint32_t) CORE (local, text), false);
      return NO_ERROR;
    });
}

template <int TYPE>
static int
rfn_date_text (ROWSET_FN_CALL *call)
{
  return rfn_part_text<rfn_local<TYPE>, ER_DATE_CONVERSION, db_local_date_text, DB_LOCAL_DATE_TEXT> (call);
}

template <int TYPE>
static int
rfn_time_text (ROWSET_FN_CALL *call)
{
  return rfn_part_text<rfn_local_time<TYPE>, ER_TIME_CONVERSION, db_local_time_text, DB_LOCAL_TIME_TEXT> (call);
}

/* a part for EXTRACT: a value that has none is the error of its conversion, whatever return_null_on_function_errors says */
template <int TYPE, int (*CORE) (const DB_DATETIME &, int *)>
static int
rfn_extract_part (ROWSET_FN_CALL *call)
{
  const rfn_local<TYPE> from (call, call->args[1]);
  int *const d = (int *) call->dst->data;

  return rfn_each_value (call, call->args[1], NULL, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;

      if (!from.read (row, &local, &error_of_cell))
	{
	  error_of_cell.publish ();
	  return error_of_cell.code;
	}
      return CORE (local, d + row);
    });
}

template <int TYPE>
static int
rfn_extract (ROWSET_FN_CALL *call)
{
  switch (call->misc)
    {
    case YEAR:
      return rfn_extract_part<TYPE, db_local_year> (call);
    case MONTH:
      return rfn_extract_part<TYPE, db_local_month> (call);
    case DAY:
      return rfn_extract_part<TYPE, db_local_day> (call);
    case HOUR:
      return rfn_extract_part<TYPE, db_local_hour> (call);
    case MINUTE:
      return rfn_extract_part<TYPE, db_local_minute> (call);
    case SECOND:
      return rfn_extract_part<TYPE, db_local_second> (call);
    default:
      assert (call->misc == MILLISECOND);
      return rfn_extract_part<TYPE, db_local_millisecond> (call);
    }
}

/* the text decides how it is read by the part that is asked for */
template <>
int
rfn_extract<RFN_STRING> (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[1];
  const MISC_OPERAND part = (MISC_OPERAND) call->misc;
  int *const d = (int *) call->dst->data;
  const int error = rfn_each_value (call, from, NULL, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (from, row);

      return db_string_extract (part, s->ptr, (int) s->len, d + row);
    });

  if (error == NO_ERROR)
    {
      er_clear ();		/* the forms that were tried first */
    }
  return error;
}

static int
rfn_last_day (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_DATE> from (call->args[1]);
  DB_DATE *const d = (DB_DATE *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[1], NULL, [=] (uint32_t row) -> int
    {
      const DB_DATE date = from[row];

      if (__builtin_expect (date == 0, 0))
	{
	  return rfn_no_value (call->dst, row, ER_ATTEMPT_TO_USE_ZERODATE, is_null);
	}
      d[row] = db_date_last_day (date);
      return NO_ERROR;
    });
}

static int
rfn_from_days (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_INTEGER> from (call->args[1]);
  DB_DATE *const d = (DB_DATE *) call->dst->data;

  return rfn_each_value (call, call->args[1], NULL, [=] (uint32_t row) -> int
    {
      d[row] = db_date_from_days (from[row]);
      return NO_ERROR;
    });
}

/* WEEK (date, mode): a NULL mode is that of the system */
template <int TYPE>
static int
rfn_week (ROWSET_FN_CALL *call)
{
  const rfn_local<TYPE> from (call, call->args[0]);
  const ROWSET_COL *const mode = call->args[1];
  int *const d = (int *) call->dst->data;
  const int system_mode = prm_get_integer_value (PRM_ID_DEFAULT_WEEK_FORMAT);
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[0], NULL, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;
      const int error = !from.read (row, &local, &error_of_cell) ? ER_DATE_CONVERSION
	: db_local_week (local, rowset_is_null (mode, row) ? system_mode : *(const int *) rowset_fixed (mode, row), d + row);

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });
}

static int
rfn_datediff (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_DATE> a (call->args[0]), b (call->args[1]);
  int *const d = (int *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      const int error = db_local_datediff ({ a[row], 0 }, { b[row], 0 }, d + row);

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });
}

/******************************************************************************
 * intervals and months
 ******************************************************************************/

/* the function has no value for the row and the error is set already */
static int
rfn_no_value_set (ROWSET_COL *dst, uint32_t row, int error, bool is_null)
{
  if (is_null)
    {
      er_clear ();
      rowset_fn_put_null (dst, row);
      return NO_ERROR;
    }
  return error;
}

/* the interval of a row; that of a constant is made one time, before the first row */
template <int AMOUNT, bool IS_ADDDATE>
struct rfn_interval
{
  const ROWSET_COL *amounts;
  int unit;
  bool is_minus;
  bool is_once;
  int error;
  DB_INTERVAL once;

  rfn_interval (const ROWSET_FN_CALL *call, bool minus)
    : amounts (call->args[1]), unit (IS_ADDDATE ? 0 : *(const int *) rowset_fixed (call->args[2], 0)), is_minus (minus),
      is_once ((amounts->flags & RCOL_FLAG_CONST) != 0 && !rowset_is_null (amounts, 0)), error (NO_ERROR), once { 0, 0 }
  {
    if (is_once)
      {
	error = make (0, &once);
      }
  }

  inline int read (uint32_t row, DB_INTERVAL *by) const
  {
    if (is_once)
      {
	*by = once;
	return error;
      }
    return make (row, by);
  }

  inline int make (uint32_t row, DB_INTERVAL *by) const
  {
    int rc = NO_ERROR;

    if constexpr (AMOUNT == RFN_STRING)
      {
	const ROWSET_SLICE *const s = rowset_slice (amounts, row);

	rc = db_interval_of_text (unit, s->ptr, (int) s->len, by);
      }
    else
      {
	const DB_BIGINT amount = rfn_cells<AMOUNT> (amounts)[row];

	if constexpr (IS_ADDDATE)
	  {
	    *by = { 0, amount * MILLISECONDS_OF_ONE_DAY };
	  }
	else
	  {
	    rc = db_interval_of_number (unit, amount, by);
	  }
      }
    if (is_minus && rc == NO_ERROR)
      {
	*by = { -by->months, -by->ms };
      }
    return rc;
  }
};

/* ADDDATE, SUBDATE, DATE_ADD and DATE_SUB. A zone is added to in its UTC, and a TIMESTAMP too */
template <int TYPE, int TO, int AMOUNT, bool IS_ADDDATE, bool IS_MINUS>
static int
rfn_shift (ROWSET_FN_CALL *call)
{
  const rfn_interval<AMOUNT, IS_ADDDATE> interval (call, IS_MINUS);
  const rfn_cells<TYPE> from (call->args[0]);
  typename rowset_type<TO>::cell *const d = (typename rowset_type<TO>::cell *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);
  constexpr bool is_timestamp = TYPE == DB_TYPE_TIMESTAMP || TYPE == DB_TYPE_TIMESTAMPLTZ || TYPE == DB_TYPE_TIMESTAMPTZ;
  constexpr int zero_date = IS_ADDDATE ? ER_ATTEMPT_TO_USE_ZERODATE
    : is_timestamp ? ER_TIMESTAMP_CONVERSION : ER_DATE_CONVERSION;

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      DB_DATETIMETZ at;
      DB_INTERVAL by;
      int error = interval.read (row, &by);

      if (__builtin_expect (error != NO_ERROR, 0))
	{
	  return rfn_no_value (call->dst, row, error, is_null || error == ER_FAILED);
	}
      if constexpr (TYPE == DB_TYPE_DATE)
	{
	  at.datetime = { from[row], 0 };
	}
      else if constexpr (TYPE == DB_TYPE_DATETIMETZ)
	{
	  at = from[row];
	}
      else if constexpr (TYPE == DB_TYPE_TIMESTAMPTZ)
	{
	  db_timestamp_as_utc (from[row].timestamp, &at.datetime);
	  at.tz_id = from[row].tz_id;
	}
      else if constexpr (is_timestamp)
	{
	  db_timestamp_as_utc (from[row], &at.datetime);
	}
      else
	{
	  at.datetime = from[row];
	}

      if (__builtin_expect (db_local_is_zero (at.datetime), 0))
	{
	  return rfn_no_value (call->dst, row, zero_date, is_null);
	}
      error = db_local_shift (&at.datetime, by);
      if (__builtin_expect (error != NO_ERROR, 0) && !(TYPE == DB_TYPE_DATE && error == ER_DATE_CONVERSION))
	{
	  return rfn_no_value (call->dst, row, error, is_null);
	}

      if constexpr (TO == DB_TYPE_DATE)
	{
	  d[row] = at.datetime.date;
	}
      else if constexpr (TO == DB_TYPE_DATETIMETZ)
	{
	  error = tz_datetimetz_fix_zone (&at, &d[row]);
	  return error == NO_ERROR ? NO_ERROR : rfn_no_value_set (call->dst, row, error, is_null);
	}
      else if constexpr (TYPE == DB_TYPE_TIMESTAMP)
	{
	  error = tz_datetimeltz_to_local (&at.datetime, &d[row]);
	  return error == NO_ERROR ? NO_ERROR : rfn_no_value_set (call->dst, row, error, is_null);
	}
      else
	{
	  d[row] = at.datetime;
	}
      return NO_ERROR;
    });
}

/* the same with a string that has a date */
template <int AMOUNT, bool IS_ADDDATE, bool IS_MINUS>
static int
rfn_shift_text (ROWSET_FN_CALL *call)
{
  const rfn_interval<AMOUNT, IS_ADDDATE> interval (call, IS_MINUS);
  const ROWSET_COL *const from = call->args[0];
  const bool is_of_days = IS_ADDDATE || db_interval_is_of_days (interval.unit);
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);
  const int rc = rfn_each_value (call, from, call->args[1], [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (from, row);
      DB_INTERVAL by;
      char text[DB_SHIFTED_TEXT], *copy;
      int length, error = interval.read (row, &by);

      if (error != NO_ERROR)
	{
	  return rfn_no_value (call->dst, row, error, is_null || error == ER_FAILED);
	}
      error = db_date_shift_text (s->ptr, (int) s->len, by, is_of_days, IS_ADDDATE, text, &length);
      if (error != NO_ERROR)
	{
	  return rfn_no_value_set (call->dst, row, error, is_null);
	}
      copy = (char *) rowset_arena_alloc (call->arena, length);
      if (copy == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      memcpy (copy, text, length);
      rowset_fn_put_bytes (call->dst, row, copy, (uint32_t) length, false);
      return NO_ERROR;
    });

  if (rc == NO_ERROR)
    {
      er_clear ();		/* the forms that were tried first */
    }
  return rc;
}

static int
rfn_add_months (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_DATE> from (call->args[0]);
  const rfn_cells<DB_TYPE_INTEGER> months (call->args[1]);
  DB_DATE *const d = (DB_DATE *) call->dst->data;

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      const int error = db_date_add_months (from[row], months[row], d + row);

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, false);
    });
}

static int
rfn_months_between (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_DATE> a (call->args[0]), b (call->args[1]);
  double *const d = (double *) call->dst->data;

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      d[row] = db_date_months_between (a[row], b[row]);
      return NO_ERROR;
    });
}

/******************************************************************************
 * TIMESTAMP, TIMEDIFF and the seconds of a time
 ******************************************************************************/

/* the time that TIMESTAMP adds */
template <int TYPE>
static inline int
rfn_time_amount (const ROWSET_COL *col, uint32_t row, bool *is_minus, DB_BIGINT *amount)
{
  if constexpr (TYPE == RFN_STRING)
    {
      const ROWSET_SLICE *const s = rowset_slice (col, row);

      return db_time_amount_of_text (s->ptr, (int) s->len, is_minus, amount);
    }
  else if constexpr (TYPE == DB_TYPE_TIME)
    {
      *is_minus = false;
      *amount = (DB_BIGINT) (rfn_cells<TYPE> (col)[row] % SECONDS_OF_ONE_DAY) * 1000;
      return NO_ERROR;
    }
  else if constexpr (TYPE == DB_TYPE_FLOAT || TYPE == DB_TYPE_DOUBLE)
    {
      return db_time_amount_of_double (rfn_cells<TYPE> (col)[row], is_minus, amount);
    }
  else
    {
      return db_time_amount_of_number (rfn_cells<TYPE> (col)[row], 0, is_minus, amount);
    }
}

/* a constant time, which TIMESTAMP (date) has too, is read before the first row */
template <int TYPE, int AMOUNT>
static int
rfn_timestamp (ROWSET_FN_CALL *call)
{
  const rfn_local<TYPE> from (call, call->args[0]);
  const ROWSET_COL *const amounts = call->args[1];
  const bool is_once = (amounts->flags & RCOL_FLAG_CONST) != 0 && !rowset_is_null (amounts, 0);
  DB_DATETIME *const d = (DB_DATETIME *) call->dst->data;
  bool once_is_minus = false;
  DB_BIGINT once = 0;
  const int once_error = is_once ? rfn_time_amount<AMOUNT> (amounts, 0, &once_is_minus, &once) : NO_ERROR;

  return rfn_each_value (call, call->args[0], amounts, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;
      bool is_minus = once_is_minus;
      DB_BIGINT amount = once;
      int error = once_error;

      if (!from.read (row, &local, &error_of_cell))
	{
	  if (TYPE == RFN_STRING)
	    {
	      error_of_cell.publish ();
	      return ER_FAILED;
	    }
	  return rfn_no_value (call->dst, row, ER_DATE_CONVERSION, false);
	}
      if (!is_once)
	{
	  error = rfn_time_amount<AMOUNT> (amounts, row, &is_minus, &amount);
	}
      if (error == NO_ERROR)
	{
	  error = db_local_add_amount (local, is_minus, amount, d + row);
	}
      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, false);
    });
}

template <int TYPE>
static int
rfn_timediff (ROWSET_FN_CALL *call)
{
  const rfn_local<TYPE> a (call, call->args[0]), b (call, call->args[1]);
  DB_TIME *const d = (DB_TIME *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME left, right;
      const int error = a.read (row, &left, &error_of_cell) && b.read (row, &right, &error_of_cell)
	? db_local_timediff (left, right, d + row) : ER_TIME_CONVERSION;

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });
}

/* each side is a time, a date or both, as its text says */
template <>
int
rfn_timediff<RFN_STRING> (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const a = call->args[0], *const b = call->args[1];
  DB_TIME *const d = (DB_TIME *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);
  const int rc = rfn_each_value (call, a, b, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (a, row), *const t = rowset_slice (b, row);
      DB_DATETIME left, right;
      DB_TYPE left_kind, right_kind;
      int error = ER_TIME_CONVERSION;

      if (db_timediff_of_text (s->ptr, (int) s->len, &left, &left_kind)
	  && db_timediff_of_text (t->ptr, (int) t->len, &right, &right_kind))
	{
	  error = left_kind != right_kind ? ER_QPROC_INVALID_PARAMETER : db_local_timediff (left, right, d + row);
	}
      return error == NO_ERROR ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });

  if (rc == NO_ERROR)
    {
      er_clear ();		/* a string that is not a time may be a date */
    }
  return rc;
}

static int
rfn_sec_to_time (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_INTEGER> from (call->args[1]);
  DB_TIME *const d = (DB_TIME *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[1], NULL, [=] (uint32_t row) -> int
    {
      const int error = db_time_from_seconds (from[row], d + row);

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });
}

/******************************************************************************
 * UNIX_TIMESTAMP, FROM_UNIXTIME
 ******************************************************************************/

/* a date and time of the session, or of UTC for a type with a zone, as the seconds since 1970 */
template <int TYPE>
static int
rfn_unix_timestamp (ROWSET_FN_CALL *call)
{
  const rfn_cells<TYPE> from (call->args[1]);
  int *const d = (int *) call->dst->data;
  const rfn_zone<false> zone (TYPE == DB_TYPE_DATE || TYPE == DB_TYPE_DATETIME ? call : NULL);
  TZ_REGION region;

  tz_get_session_tz_region (&region);
  return rfn_each_value (call, call->args[1], NULL, [=] (uint32_t row) -> int
    {
      if constexpr (TYPE == DB_TYPE_TIMESTAMP || TYPE == DB_TYPE_TIMESTAMPLTZ)
	{
	  d[row] = (int) from[row];
	  return NO_ERROR;
	}
      else if constexpr (TYPE == DB_TYPE_TIMESTAMPTZ)
	{
	  d[row] = (int) from[row].timestamp;
	  return NO_ERROR;
	}
      else
	{
	  date_conversion_error error_of_cell;
	  DB_DATETIME at;
	  DB_TIMESTAMP seconds;
	  int error;

	  if constexpr (TYPE == DB_TYPE_DATE)
	    {
	      at = { from[row], 0 };
	    }
	  else if constexpr (TYPE == DB_TYPE_DATETIMETZ)
	    {
	      at = from[row].datetime;
	    }
	  else
	    {
	      at = from[row];
	    }
	  DB_TIME time = at.time / 1000;

	  if constexpr (TYPE == DB_TYPE_DATE || TYPE == DB_TYPE_DATETIME)
	    {
	      const rfn_zone<false>::span *const by = zone.find (at);

	      if (__builtin_expect (by != NULL, 1))
		{
		  zone.add (at, by, &at);
		  time = at.time / 1000;
		  error = db_timestamp_encode_utc_core (&at.date, &time, &seconds, &error_of_cell);
		}
	      else
		{
		  error = db_timestamp_encode_w_reg_core (&at.date, &time, &region, &seconds, NULL, &error_of_cell);
		}
	    }
	  else
	    {
	      error = db_timestamp_encode_utc_core (&at.date, &time, &seconds, &error_of_cell);
	    }
	  if (__builtin_expect (error != NO_ERROR, 0))
	    {
	      error_of_cell.publish ();
	      return error;
	    }
	  d[row] = (int) seconds;
	  return NO_ERROR;
	}
    });
}

/* FROM_UNIXTIME (seconds) */
static int
rfn_from_unixtime (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_INTEGER> from (call->args[0]);
  DB_TIMESTAMP *const d = (DB_TIMESTAMP *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[0], NULL, [=] (uint32_t row) -> int
    {
      if (__builtin_expect (from[row] < 0, 0))
	{
	  return rfn_no_value (call->dst, row, ER_TIMESTAMP_CONVERSION, is_null);
	}
      d[row] = (DB_TIMESTAMP) from[row];
      return NO_ERROR;
    });
}

/******************************************************************************
 * TO_CHAR
 ******************************************************************************/

/* the format of a batch, or that of a row when it is no constant. What it needs is taken from the arena, and taken again only for
 * a longer format */
struct rfn_to_char
{
  ROWSET_ARENA *arena;
  const ROWSET_COL *texts;
  DB_TYPE type;
  int size;			/* of the longest format that copy and parts can take; -1: none */
  char *copy;
  DB_FORMAT_PART *parts;
  int room;			/* of buffer */
  char *buffer;
  DB_TO_CHAR_FORMAT format;

  /* ER_OUT_OF_VIRTUAL_MEMORY is set, any other error is not */
  int prepare (uint32_t row)
  {
    const ROWSET_SLICE *const s = rowset_slice (texts, row);

    if ((int) s->len > size)
      {
	size = (int) s->len;
	copy = (char *) rowset_arena_alloc (arena, size + 1);
	parts = (DB_FORMAT_PART *) rowset_arena_alloc (arena, (size + 1) * sizeof (DB_FORMAT_PART));
	if (copy == NULL || parts == NULL)
	  {
	    return ER_OUT_OF_VIRTUAL_MEMORY;
	  }
      }
    return db_to_char_prepare (s->ptr, (int) s->len, TP_DOMAIN_CODESET (texts->domain), type, copy, parts, &format);
  }

  /* the names of a format that many rows use are made one time each */
  int keep_names ()
  {
    for (int i = 0; i < format.cnt; i++)
      {
	const int kind = format.parts[i].kind;

	if (kind == DT_MONTH || kind == DT_MON || kind == DT_DAY || kind == DT_DY || kind == DT_AM)
	  {
	    DB_FORMAT_NAME *const names = (DB_FORMAT_NAME *) rowset_arena_alloc (arena, DB_FORMAT_NAMES * sizeof (DB_FORMAT_NAME));

	    if (names == NULL)
	      {
		return ER_OUT_OF_VIRTUAL_MEMORY;
	      }
	    for (int id = 0; id < DB_FORMAT_NAMES; id++)
	      {
		names[id].size = -1;
	      }
	    format.parts[i].names = names;
	  }
      }
    return NO_ERROR;
  }
};

/* without a format. A NULL type for the format says so, or that the format is NULL */
template <int TYPE>
static int
rfn_to_char_default (ROWSET_FN_CALL *call)
{
  const rfn_cells<TYPE> from (call->args[0]);
  INTL_LANG lang;
  bool has_format = false;
  const int lang_error = db_to_char_language (*(const int *) rowset_fixed (call->args[2], 0), &lang, &has_format);

  return rfn_each_value (call, call->args[0], NULL, [=] (uint32_t row) -> int
    {
      char text[DB_DEFAULT_TEXT];
      int length, error = lang_error;

      if (error == NO_ERROR && has_format)
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      if (error == NO_ERROR)
	{
	  error = db_date_default_text ((DB_TYPE) TYPE, &from[row], text, &length);
	}
      return error == NO_ERROR ? rfn_put_text (call, row, text, length) : rfn_no_value (call->dst, row, error, false);
    });
}

template <int TYPE>
static int
rfn_to_char_format (ROWSET_FN_CALL *call)
{
  const rfn_local<TYPE> from (call, call->args[0]);
  const rfn_cells<TYPE> cells (call->args[0]);
  const ROWSET_COL *const texts = call->args[1];
  const bool is_once = (texts->flags & RCOL_FLAG_CONST) != 0 && !rowset_is_null (texts, 0);
  /* a value without a time zone has no other error than those of its format */
  constexpr bool is_plain = TYPE == DB_TYPE_DATE || TYPE == DB_TYPE_TIME || TYPE == DB_TYPE_DATETIME || TYPE == DB_TYPE_TIMESTAMP;
  rfn_to_char state = { call->arena, texts, (DB_TYPE) TYPE, -1, NULL, NULL, -1, NULL, { } };
  rfn_to_char *const work = &state;
  bool has_format = false;
  const int lang_error = db_to_char_language (*(const int *) rowset_fixed (call->args[2], 0), &state.format.lang, &has_format);
  int once_error = NO_ERROR;

  assert (lang_error != NO_ERROR || has_format);	/* else the format has no type */
  state.format.codeset = TP_DOMAIN_CODESET (call->dst->domain);
  if (is_once)
    {
      once_error = state.prepare (0);
      if (once_error == NO_ERROR && call->cnt > 16)
	{
	  once_error = state.keep_names ();
	}
    }

  return rfn_each_value (call, call->args[0], lang_error == NO_ERROR ? texts : NULL, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;
      DB_ZONE_TEXT zone;
      int room, length, error = lang_error != NO_ERROR ? lang_error : is_once ? once_error : work->prepare (row);

      if (__builtin_expect (error != NO_ERROR, 0))
	{
	  return error == ER_OUT_OF_VIRTUAL_MEMORY ? error : rfn_no_value (call->dst, row, error, false);
	}
      if (is_plain && !work->format.needs_zone)
	{
	  (void) from.read (row, &local, &error_of_cell);
	}
      else
	{
	  error = db_to_char_value ((DB_TYPE) TYPE, &cells[row], work->format.needs_zone, &local, &zone);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}
      error = db_to_char_room (&work->format, &zone, &room);
      if (__builtin_expect (error != NO_ERROR, 0))
	{
	  return rfn_no_value (call->dst, row, error, false);
	}
      if (room > work->room)
	{
	  work->buffer = (char *) rowset_arena_alloc (call->arena, room + DB_TO_CHAR_PAD);
	  if (work->buffer == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  work->room = room;
	}
      error = db_to_char_put (&work->format, local, &zone, room, work->buffer, &length);
      if (__builtin_expect (error == NO_ERROR, 1))
	{
	  return rfn_put_text (call, row, work->buffer, length);
	}
      if (error == ER_FAILED)
	{
	  rowset_fn_put_null (call->dst, row);	/* the zero date */
	  return NO_ERROR;
	}
      return error;
    });
}

/******************************************************************************
 * DATE_FORMAT, TIME_FORMAT, FROM_UNIXTIME with a format
 ******************************************************************************/

/* IS_UNIX: the values are the seconds of FROM_UNIXTIME, whose errors can be a NULL */
template <int TYPE, bool IS_DATE, bool IS_UNIX>
static int
rfn_date_format (ROWSET_FN_CALL *call)
{
  struct state
  {
    int part_cnt;		/* that parts can take; -1: none */
    DB_FORMAT_PART *parts;
    int room;			/* of buffer; -1: none */
    char *buffer;
    DB_DATE_FORMAT format;
  };
  const rfn_local<TYPE> from (call, call->args[0]);
  const typename std::conditional<TYPE == RFN_STRING, const ROWSET_COL *, rfn_cells<TYPE>>::type cells (call->args[0]);
  const ROWSET_COL *const texts = call->args[1];
  const TP_DOMAIN *const domain = call->dst->domain;
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (domain->collation_flag != TP_DOMAIN_COLL_LEAVE ? domain : texts->domain);
  const int flag = rowset_is_null (call->args[2], 0) ? 0 : *(const int *) rowset_fixed (call->args[2], 0);
  const bool is_once = (texts->flags & RCOL_FLAG_CONST) != 0;
  const bool is_null = IS_UNIX && prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);
  /* a value without a time zone has no error */
  constexpr bool is_plain = TYPE == DB_TYPE_DATE || TYPE == DB_TYPE_TIME || TYPE == DB_TYPE_DATETIME || TYPE == DB_TYPE_TIMESTAMP;
  state batch = { -1, NULL, -1, NULL, { } };
  state *const work = &batch;

  /* the error of a language is that of the first row that has a value */
  auto start = [=] () -> int
    {
      return work->format.locale != NULL ? NO_ERROR : db_date_format_locale (flag, codeset, &work->format);
    };
  auto prepare = [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (texts, row);

      const int part_cnt = db_date_format_part_cnt (s->ptr, (int) s->len);

      if (part_cnt > work->part_cnt)
	{
	  work->part_cnt = part_cnt;
	  work->parts = (DB_FORMAT_PART *) rowset_arena_alloc (call->arena, part_cnt * sizeof (DB_FORMAT_PART));
	  if (work->parts == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	}
      db_date_format_prepare (s->ptr, (int) s->len, IS_DATE, work->parts, &work->format);
      if (work->format.room > work->room)
	{
	  work->room = work->format.room;
	  work->buffer = (char *) rowset_arena_alloc (call->arena, work->room + 1);
	  if (work->buffer == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	}
      return NO_ERROR;
    };

  return rfn_each_value (call, call->args[0], IS_UNIX ? NULL : texts, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;
      DB_ZONE_TEXT zone;
      int error;

      if constexpr (IS_UNIX)
	{
	  if (__builtin_expect ((int) *(const DB_UTIME *) &cells[row] < 0, 0))
	    {
	      return rfn_no_value (call->dst, row, ER_TIMESTAMP_CONVERSION, is_null);
	    }
	  if (rowset_is_null (texts, row))
	    {
	      rowset_fn_put_null (call->dst, row);
	      return NO_ERROR;
	    }
	}
      if (!is_once || work->part_cnt < 0)
	{
	  error = start ();
	  if (error == NO_ERROR)
	    {
	      error = prepare (row);
	    }
	  if (error != NO_ERROR)
	    {
	      if (is_null && error != ER_OUT_OF_VIRTUAL_MEMORY)
		{
		  er_clear ();
		  rowset_fn_put_null (call->dst, row);
		  return NO_ERROR;
		}
	      return error;
	    }
	}
      if (is_plain && !work->format.needs_zone)
	{
	  (void) from.read (row, &local, &error_of_cell);
	}
      else if (TYPE == DB_TYPE_DATE)
	{
	  return rfn_no_value (call->dst, row, ER_QSTR_INVALID_DATA_TYPE, false);	/* a date has no zone */
	}
      else
	{
	  if constexpr (TYPE == RFN_STRING)
	    {
	      const ROWSET_SLICE *const s = rowset_slice (cells, row);

	      error = db_text_as_local (s->ptr, (int) s->len, IS_DATE, work->format.needs_zone, &local, &zone);
	    }
	  else
	    {
	      error = db_to_char_value ((DB_TYPE) TYPE, &cells[row], work->format.needs_zone, &local, &zone);
	    }
	  if (error != NO_ERROR)
	    {
	      if (is_null)
		{
		  er_clear ();
		  rowset_fn_put_null (call->dst, row);
		  return NO_ERROR;
		}
	      return error;
	    }
	}
      return rfn_put_text (call, row, work->buffer, db_date_format_put (&work->format, local, &zone, work->buffer));
    });
}

/* the string of a row with a NUL behind it, as a core that reads digits and names needs it */
struct rfn_terminated
{
  ROWSET_ARENA *arena;
  int room;			/* the bytes that a string can have; 0: no memory yet */
  char *text;

  explicit rfn_terminated (ROWSET_ARENA *a) : arena (a), room (0), text (NULL) {}

  /* NULL: no memory */
  const char *copy (const char *from, int size)
  {
    db_date_parse_trim (&from, &size);
    if (size >= room)
      {
	text = (char *) rowset_arena_alloc (arena, MAX (size + 1, DB_PARSE_COPY));
	if (text == NULL)
	  {
	    return NULL;
	  }
	room = MAX (size + 1, DB_PARSE_COPY);
      }
    memcpy (text, from, size);
    text[size] = '\0';
    return text;
  }
};

/******************************************************************************
 * TO_DATE, TO_TIME, TO_TIMESTAMP, TO_DATETIME and those with a time zone
 ******************************************************************************/

template <int TYPE>
static int
rfn_parse_date (ROWSET_FN_CALL *call)
{
  struct state
  {
    int size;			/* of the longest format that copy and parts can take; -1: none */
    char *copy;
    DB_FORMAT_PART *parts;
    rfn_terminated text;
    bool is_locale_good, is_ready;
    DB_PARSE_FORMAT format;
  };
  const ROWSET_COL *const from = call->args[0], *const texts = call->args[1];
  typename rowset_type<TYPE>::cell *const d = (typename rowset_type<TYPE>::cell *) call->dst->data;
  state batch = { -1, NULL, NULL, rfn_terminated (call->arena), false, false, { } };
  state *const work = &batch;
  bool has_format = false;
  const int lang_error = db_to_char_language (*(const int *) rowset_fixed (call->args[2], 0), &batch.format.lang, &has_format);
  const bool is_once = !has_format || (texts->flags & RCOL_FLAG_CONST) != 0;

  batch.format.type = (DB_TYPE) TYPE;
  batch.format.codeset = TP_DOMAIN_CODESET (from->domain);

  /* the memory is set, any other error is not */
  auto prepare = [=] (const char *text, int size, INTL_CODESET codeset) -> int
    {
      if (size > work->size && size <= DB_PARSE_FORMAT_MAX)
	{
	  work->size = size;
	  work->copy = (char *) rowset_arena_alloc (call->arena, size + 1);
	  work->parts = (DB_FORMAT_PART *) rowset_arena_alloc (call->arena, (size + 1) * sizeof (DB_FORMAT_PART));
	  if (work->copy == NULL || work->parts == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	}
      const int error = db_date_parse_prepare (text, size, codeset, work->copy, work->parts, &work->format);

      work->is_ready = error == NO_ERROR && is_once;
      return error;
    };

  return rfn_each_value (call, from, NULL, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (from, row);
      const int size = (int) s->len;
      int error = lang_error != NO_ERROR ? lang_error : db_date_parse_size (size);

      if (__builtin_expect (error != NO_ERROR, 0))
	{
	  return rfn_no_value (call->dst, row, error, false);
	}
      if (!work->is_locale_good)
	{
	  error = db_date_parse_locale (work->format.lang, work->format.codeset);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	  work->is_locale_good = true;
	}

      const char *const text = work->text.copy (s->ptr, size);

      if (text == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}

      if (!has_format)
	{
	  if (db_date_parse_default ((DB_TYPE) TYPE, work->format.codeset, text, d + row))
	    {
	      return NO_ERROR;
	    }
	  if (!work->is_ready)
	    {
	      INTL_CODESET codeset;
	      const char *of_language;

	      error = db_date_parse_language_format (&work->format, &of_language, &codeset);
	      if (error == NO_ERROR)
		{
		  error = prepare (of_language, (int) strlen (of_language), codeset);
		}
	    }
	}
      else if (rowset_is_null (texts, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      else if (!work->is_ready)
	{
	  const ROWSET_SLICE *const f = rowset_slice (texts, row);

	  error = prepare (f->ptr, (int) f->len, TP_DOMAIN_CODESET (texts->domain));
	}
      if (__builtin_expect (error != NO_ERROR, 0))
	{
	  return error == ER_OUT_OF_VIRTUAL_MEMORY ? error : rfn_no_value (call->dst, row, error, false);
	}
      return db_date_parse_put (&work->format, text, d + row);
    });
}

/******************************************************************************
 * STR_TO_DATE
 ******************************************************************************/

template <int TYPE>
static int
rfn_str_to_date (ROWSET_FN_CALL *call)
{
  struct state
  {
    int size;			/* of the longest format that copy can take; -1: none */
    char *copy;
    rfn_terminated text;
    bool is_locale_good, is_ready;
    DB_STR_TO_DATE_FORMAT format;
  };
  const ROWSET_COL *const from = call->args[0], *const texts = call->args[1];
  typename rowset_type<TYPE>::cell *const d = (typename rowset_type<TYPE>::cell *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);
  const bool is_once = (texts->flags & RCOL_FLAG_CONST) != 0;
  state batch = { -1, NULL, rfn_terminated (call->arena), false, false, { } };
  state *const work = &batch;
  bool dummy;

  batch.format.type = (DB_TYPE) TYPE;
  batch.format.lang = lang_get_lang_id_from_flag (*(const int *) rowset_fixed (call->args[2], 0), &dummy, &dummy);
  batch.format.codeset = TP_DOMAIN_CODESET (from->domain);
  batch.format.is_null = is_null;

  return rfn_each_value (call, from, texts, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (from, row);
      int error;

      if (!work->is_locale_good)
	{
	  error = db_date_parse_locale (work->format.lang, work->format.codeset);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	  work->is_locale_good = true;
	}
      const char *const text = work->text.copy (s->ptr, (int) s->len);

      if (text == NULL)
	{
	  return ER_OUT_OF_VIRTUAL_MEMORY;
	}
      if (!work->is_ready)
	{
	  const ROWSET_SLICE *const f = rowset_slice (texts, row);

	  if ((int) f->len > work->size)
	    {
	      work->size = (int) f->len;
	      work->copy = (char *) rowset_arena_alloc (call->arena, work->size + 1);
	      if (work->copy == NULL)
		{
		  return ER_OUT_OF_VIRTUAL_MEMORY;
		}
	    }
	  error = db_str_to_date_prepare (f->ptr, (int) f->len, work->copy, &work->format);
	  if (error != NO_ERROR)
	    {
	      return rfn_no_value (call->dst, row, error, is_null);
	    }
	  work->is_ready = is_once;
	}

      error = db_str_to_date_put (&work->format, text, d + row);
      if (error == DB_NO_VALUE)
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      return error;
    });
}

/******************************************************************************
 * TRUNC, ROUND of a date
 ******************************************************************************/

template <int TYPE, bool IS_ROUND>
static int
rfn_date_to_unit (ROWSET_FN_CALL *call)
{
  const rfn_local<TYPE> from (call, call->args[0]);
  const rfn_cells<TYPE> cells (call->args[0]);
  const ROWSET_COL *const texts = call->args[1];
  DB_DATE *const d = (DB_DATE *) call->dst->data;
  const INTL_CODESET codeset = TP_DOMAIN_CODESET (texts->domain);
  /* the word for a day: a VARCHAR of TRUNC does not have it */
  const bool has_default = IS_ROUND || TP_DOMAIN_TYPE (texts->domain) == DB_TYPE_CHAR;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);
  const bool is_once = (texts->flags & RCOL_FLAG_CONST) != 0 && !rowset_is_null (texts, 0);
  constexpr bool is_plain = TYPE == DB_TYPE_DATE || TYPE == DB_TYPE_DATETIME || TYPE == DB_TYPE_TIMESTAMP
			    || TYPE == DB_TYPE_TIMESTAMPLTZ;
  TIMESTAMP_FORMAT unit_of_all = DT_INVALID;

  auto read_unit = [=] (uint32_t row, TIMESTAMP_FORMAT *unit) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (texts, row);

      if (has_default && s->len == 7 && strncasecmp (s->ptr, "default", 7) == 0)
	{
	  *unit = DT_DD;
	  return NO_ERROR;
	}
      return db_date_unit_of_text (s->ptr, (int) s->len, codeset, unit);
    };
  const int error_of_all = is_once ? read_unit (0, &unit_of_all) : NO_ERROR;

  return rfn_each_value (call, call->args[0], texts, [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME local;
      TIMESTAMP_FORMAT unit = unit_of_all;
      const int unit_error = is_once ? error_of_all : read_unit (row, &unit);
      int error = IS_ROUND ? unit_error : NO_ERROR;

      if (is_plain)
	{
	  (void) from.read (row, &local, &error_of_cell);
	}
      else if (error == NO_ERROR && db_to_char_value ((DB_TYPE) TYPE, &cells[row], false, &local, NULL) != NO_ERROR)
	{
	  if (!is_null)
	    {
	      return er_errid ();
	    }
	  er_clear ();
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      error = error != NO_ERROR ? error : unit_error;
      if (error == NO_ERROR)
	{
	  error = IS_ROUND ? db_local_round (unit, local, d + row) : db_date_truncate (unit, local.date, d + row);
	}
      if (__builtin_expect (error == NO_ERROR, 1))
	{
	  return NO_ERROR;
	}
      if (error == ER_IT_DATA_OVERFLOW && !is_null)
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, error, 1, pr_type_name (DB_TYPE_DATE));
	  return error;
	}
      return rfn_no_value (call->dst, row, error, is_null);
    });
}

/******************************************************************************
 * + and -
 ******************************************************************************/

/* the zero date, with which nothing is computed; a time and a number have none */
template <int TYPE>
static inline bool
rfn_is_zero_date (const typename rowset_type<TYPE>::cell &cell)
{
  if constexpr (TYPE == DB_TYPE_DATE || TYPE == DB_TYPE_TIMESTAMP)
    {
      return cell == 0;
    }
  else if constexpr (TYPE == DB_TYPE_DATETIME)
    {
      return db_local_is_zero (cell);
    }
  return false;
}

/* LEFT and RIGHT are the types as the core takes them. SWAPPED: the statement has them the other way round (1 + date) */
template <int LEFT, int RIGHT, typename TO, typename CORE, bool SWAPPED = false>
static int
rfn_date_arith (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const left = call->args[SWAPPED ? 1 : 0], *const right = call->args[SWAPPED ? 0 : 1];
  const rfn_cells<LEFT> a (left);
  const rfn_cells<RIGHT> b (right);
  TO *const d = (TO *) call->dst->data;

  return rfn_each_value (call, left, right, [=] (uint32_t row) -> int
    {
      if (__builtin_expect (rfn_is_zero_date<LEFT> (a[row]) || rfn_is_zero_date<RIGHT> (b[row]), 0))
	{
	  return rfn_no_value (call->dst, row, ER_ATTEMPT_TO_USE_ZERODATE,
			       prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS));
	}
      const int error = CORE::compute (a[row], b[row], d + row);
      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, false);
    });
}

#define RFN_ARITH_CORE(name, LEFT, RIGHT, TO, expression) \
  struct name { static inline int compute (LEFT left, RIGHT right, TO *to) { return expression; } }

RFN_ARITH_CORE (rfn_date_plus, DB_DATE, DB_BIGINT, DB_DATE, db_date_add_days (left, right, to));
RFN_ARITH_CORE (rfn_date_minus, DB_DATE, DB_BIGINT, DB_DATE, db_date_subtract_days (left, right, to));
RFN_ARITH_CORE (rfn_time_plus, DB_TIME, DB_BIGINT, DB_TIME, db_time_add_seconds (left, right, to));
RFN_ARITH_CORE (rfn_time_minus, DB_TIME, DB_BIGINT, DB_TIME, db_time_subtract_seconds (left, right, to));
RFN_ARITH_CORE (rfn_timestamp_plus, DB_UTIME, DB_BIGINT, DB_UTIME, db_timestamp_add_seconds (left, right, to));
RFN_ARITH_CORE (rfn_timestamp_minus, DB_UTIME, DB_BIGINT, DB_UTIME, db_timestamp_subtract_seconds (left, right, to));
RFN_ARITH_CORE (rfn_datetime_plus, const DB_DATETIME &, DB_BIGINT, DB_DATETIME, db_datetime_add_ms (left, right, to));
RFN_ARITH_CORE (rfn_datetime_minus, const DB_DATETIME &, DB_BIGINT, DB_DATETIME, db_datetime_subtract_ms (left, right, to));
/* the difference of two dates, times or timestamps in their units: an INTEGER, which the statement takes as a BIGINT */
RFN_ARITH_CORE (rfn_difference, unsigned int, unsigned int, DB_BIGINT, (*to = (int) (left - right), NO_ERROR));
RFN_ARITH_CORE (rfn_datetime_difference, const DB_DATETIME &, const DB_DATETIME &, DB_BIGINT,
		(*to = db_datetime_as_ms (left) - db_datetime_as_ms (right), NO_ERROR));
RFN_ARITH_CORE (rfn_datetime_date_difference, const DB_DATETIME &, DB_DATE, DB_BIGINT,
		(*to = db_datetime_as_ms (left) - (DB_BIGINT) right * MILLISECONDS_OF_ONE_DAY, NO_ERROR));

/******************************************************************************
 * MAKEDATE, MAKETIME, ADDTIME, NEW_TIME, FROM_TZ
 ******************************************************************************/

static int
rfn_make_date (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_INTEGER> years (call->args[0]), days (call->args[1]);
  DB_DATE *const d = (DB_DATE *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      const int error = db_date_of_year_day (years[row], days[row], d + row);

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });
}

static int
rfn_make_time (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_INTEGER> hours (call->args[0]), minutes (call->args[1]);
  const ROWSET_COL *const seconds = call->args[2];
  DB_TIME *const d = (DB_TIME *) call->dst->data;
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      if (rowset_is_null (seconds, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      const int error = db_time_of_parts (hours[row], minutes[row], *(const int *) rowset_fixed (seconds, row), d + row);

      return __builtin_expect (error == NO_ERROR, 1) ? NO_ERROR : rfn_no_value (call->dst, row, error, is_null);
    });
}

template <int TYPE, int TIME_TYPE>
static int
rfn_add_time (ROWSET_FN_CALL *call)
{
  const typename std::conditional<TYPE == RFN_STRING, const ROWSET_COL *, rfn_cells<TYPE>>::type from (call->args[0]);
  const rfn_local_time<TIME_TYPE> times (call, call->args[1]);
  const rfn_zone<true> zone (TYPE == DB_TYPE_TIMESTAMP ? call : NULL);
  const bool is_null = prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS);

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      date_conversion_error error_of_cell;
      DB_DATETIME time;
      int error = NO_ERROR;

      if constexpr (TYPE == RFN_STRING)
	{
	  const ROWSET_SLICE *const s = rowset_slice (from, row);
	  char text[DB_DEFAULT_TEXT];
	  DB_DATETIMETZ at;
	  DB_TYPE kind;
	  int length;

	  error = db_addtime_read (s->ptr, (int) s->len, &at, &kind);
	  if (error == NO_ERROR)
	    {
	      error = !times.read (row, &time, &error_of_cell) ? ER_QSTR_INVALID_DATA_TYPE
		: db_addtime_put (kind, &at, time.time / 1000, text, &length);
	    }
	  if (error == NO_ERROR)
	    {
	      return rfn_put_text (call, row, text, length);
	    }
	}
      else if (!times.read (row, &time, &error_of_cell))
	{
	  error = ER_QSTR_INVALID_DATA_TYPE;
	}
      else
	{
	  constexpr bool has_zone = TYPE == DB_TYPE_DATETIMETZ || TYPE == DB_TYPE_TIMESTAMPTZ;
	  typedef typename rowset_type<TYPE == DB_TYPE_TIME ? DB_TYPE_TIME : has_zone ? DB_TYPE_DATETIMETZ : DB_TYPE_DATETIME>::cell TO;
	  TO *const to = (TO *) call->dst->data + row;

	  error = db_date_add_time<(DB_TYPE) TYPE> (from[row], (int) (time.time / 1000), to);
	  if constexpr (TYPE == DB_TYPE_TIMESTAMP)
	    {
	      if (error == NO_ERROR)
		{
		  const DB_DATETIME utc = *to;
		  const rfn_zone<true>::span *const by = zone.find (utc);

		  if (by != NULL)
		    {
		      zone.add (utc, by, to);
		    }
		  else
		    {
		      error = tz_datetimeltz_to_local_core (&utc, to, &error_of_cell);
		    }
		}
	    }
	}
      if (__builtin_expect (error == NO_ERROR, 1))
	{
	  return NO_ERROR;
	}
      return rfn_no_value_set (call->dst, row, rfn_no_value (call->dst, row, error, false), is_null);
    });
}

/* the names of zones: read one time when they are constants */
struct rfn_region
{
  const ROWSET_COL *col;
  bool is_read;
  TZ_REGION region;

  explicit rfn_region (const ROWSET_COL *names) : col (names), is_read (false) {}
  /* the error is set */
  int read (uint32_t row)
  {
    if (is_read)
      {
	return NO_ERROR;
      }
    const ROWSET_SLICE *const s = rowset_slice (col, row);
    const int error = tz_str_to_region (s->ptr, (int) s->len, &region);

    is_read = error == NO_ERROR && (col->flags & RCOL_FLAG_CONST) != 0;
    return error;
  }
};

/* a time is one of the day of now */
template <int TYPE>
static int
rfn_new_time (ROWSET_FN_CALL *call)
{
  typedef typename rowset_type<TYPE>::cell TO;
  const rfn_cells<TYPE> from (call->args[0]);
  const ROWSET_COL *const targets = call->args[2];
  TO *const d = (TO *) call->dst->data;
  rfn_region regions[2] = { rfn_region (call->args[1]), rfn_region (targets) };
  rfn_region *const region = regions;
  const DB_DATE today = TYPE == DB_TYPE_TIME ? tz_get_current_date () : 0;

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      int error;

      if (rowset_is_null (targets, row))
	{
	  rowset_fn_put_null (call->dst, row);
	  return NO_ERROR;
	}
      error = region[0].read (row);
      if (error == NO_ERROR)
	{
	  error = region[1].read (row);
	}
      if (error != NO_ERROR)
	{
	  return error;
	}
      if constexpr (TYPE == DB_TYPE_DATETIME)
	{
	  return db_datetime_new_zone (from[row], &region[0].region, &region[1].region, d + row);
	}
      else
	{
	  const DB_DATETIME at = { today, from[row] * 1000 };
	  DB_DATETIME to;

	  error = tz_conv_tz_datetime_w_region (&at, &region[0].region, &region[1].region, &to, NULL, NULL);
	  d[row] = to.time / 1000;
	  return error;
	}
    });
}

static int
rfn_from_tz (ROWSET_FN_CALL *call)
{
  const rfn_cells<DB_TYPE_DATETIME> from (call->args[0]);
  DB_DATETIMETZ *const d = (DB_DATETIMETZ *) call->dst->data;
  rfn_region of (call->args[1]);
  rfn_region *const region = &of;

  return rfn_each_value (call, call->args[0], call->args[1], [=] (uint32_t row) -> int
    {
      const int error = region->read (row);

      return error != NO_ERROR ? error : tz_create_datetimetz (&from[row], NULL, 0, &region->region, d + row, NULL);
    });
}

/* UNIX_TIMESTAMP of a string */
static int
rfn_unix_timestamp_of_text (ROWSET_FN_CALL *call)
{
  const ROWSET_COL *const from = call->args[1];
  int *const d = (int *) call->dst->data;

  return rfn_each_value (call, from, NULL, [=] (uint32_t row) -> int
    {
      const ROWSET_SLICE *const s = rowset_slice (from, row);

      return db_unix_timestamp_of_text (s->ptr, (int) s->len, d + row);
    });
}

/******************************************************************************
 * the tables
 ******************************************************************************/

/* a function for each type that has a date. of (TYPE) names its loop */
#define RFN_DATE_ROWS(opcode, result, of) \
  { opcode, result, { RFN_ABSENT, DB_TYPE_DATE, RFN_ABSENT }, of (DB_TYPE_DATE) }, \
  RFN_DATETIME_ROWS (opcode, result, of)

#define RFN_TIME_ROWS(opcode, result, of) \
  { opcode, result, { RFN_ABSENT, DB_TYPE_TIME, RFN_ABSENT }, of (DB_TYPE_TIME) }, \
  RFN_DATETIME_ROWS (opcode, result, of)

#define RFN_DATETIME_ROWS(opcode, result, of) \
  { opcode, result, { RFN_ABSENT, DB_TYPE_DATETIME, RFN_ABSENT }, of (DB_TYPE_DATETIME) }, \
  { opcode, result, { RFN_ABSENT, DB_TYPE_TIMESTAMP, RFN_ABSENT }, of (DB_TYPE_TIMESTAMP) }, \
  { opcode, result, { RFN_ABSENT, DB_TYPE_TIMESTAMPLTZ, RFN_ABSENT }, of (DB_TYPE_TIMESTAMPLTZ) }, \
  { opcode, result, { RFN_ABSENT, DB_TYPE_TIMESTAMPTZ, RFN_ABSENT }, of (DB_TYPE_TIMESTAMPTZ) }, \
  { opcode, result, { RFN_ABSENT, DB_TYPE_DATETIMELTZ, RFN_ABSENT }, of (DB_TYPE_DATETIMELTZ) }, \
  { opcode, result, { RFN_ABSENT, DB_TYPE_DATETIMETZ, RFN_ABSENT }, of (DB_TYPE_DATETIMETZ) }, \
  { opcode, result, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, of (RFN_STRING) }

#define RFN_YEAR(type)		rfn_of_date<type, db_local_year>
#define RFN_MONTH(type)		rfn_of_date<type, db_local_month>
#define RFN_DAY(type)		rfn_of_date<type, db_local_day>
#define RFN_QUARTER(type)	rfn_part<rfn_local_alone<type>, ER_DATE_CONVERSION, db_local_quarter>
#define RFN_WEEKDAY(type)	rfn_of_date<type, db_local_weekday>
#define RFN_DAYOFWEEK(type)	rfn_of_date<type, db_local_dayofweek>
#define RFN_DAYOFYEAR(type)	rfn_of_date<type, db_local_dayofyear>
#define RFN_TO_DAYS(type)	rfn_of_date<type, db_local_to_days>
#define RFN_HOUR(type)		rfn_of_time<type, db_local_hour>
#define RFN_MINUTE(type)	rfn_of_time<type, db_local_minute>
#define RFN_SECOND(type)	rfn_of_time<type, db_local_second>
#define RFN_DATE_TEXT(type)	rfn_date_text<type>
#define RFN_TIME_TEXT(type)	rfn_time_text<type>

#define RFN_EXTRACT(type)	rfn_extract<type>

#define RFN_WEEK_ROW(type) \
  { T_WEEK, DB_TYPE_INTEGER, { type, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_week<type> }

/* date + number, number + date and date - number, for each integer type */
#define RFN_NUMBER_ROWS(type, cell, plus, minus) \
  RFN_ONE_NUMBER_ROWS (type, cell, DB_TYPE_SHORT, plus, minus), \
  RFN_ONE_NUMBER_ROWS (type, cell, DB_TYPE_INTEGER, plus, minus), \
  RFN_ONE_NUMBER_ROWS (type, cell, DB_TYPE_BIGINT, plus, minus)

#define RFN_ONE_NUMBER_ROWS(type, cell, number, plus, minus) \
  { T_ADD, type, { type, number, RFN_ABSENT }, rfn_date_arith<type, number, cell, plus> }, \
  { T_ADD, type, { number, type, RFN_ABSENT }, rfn_date_arith<type, number, cell, plus, true> }, \
  { T_SUB, type, { type, number, RFN_ABSENT }, rfn_date_arith<type, number, cell, minus> }

/* ADDDATE and SUBDATE, DATE_ADD and DATE_SUB */
#define RFN_ADDDATE_ROWS(type, to) \
  { T_ADDDATE, to, { type, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_shift<type, to, DB_TYPE_INTEGER, true, false> }, \
  { T_SUBDATE, to, { type, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_shift<type, to, DB_TYPE_INTEGER, true, true> }

#define RFN_INTERVAL_ROWS(type, to) \
  RFN_AMOUNT_ROWS (type, to, DB_TYPE_SHORT), \
  RFN_AMOUNT_ROWS (type, to, DB_TYPE_INTEGER), \
  RFN_AMOUNT_ROWS (type, to, DB_TYPE_BIGINT), \
  RFN_AMOUNT_ROWS (type, to, RFN_STRING)

#define RFN_AMOUNT_ROWS(type, to, amount) \
  { T_DATE_ADD, to, { type, amount, DB_TYPE_INTEGER }, rfn_shift<type, to, amount, false, false> }, \
  { T_DATE_SUB, to, { type, amount, DB_TYPE_INTEGER }, rfn_shift<type, to, amount, false, true> }

#define RFN_TEXT_AMOUNT_ROWS(amount) \
  { T_DATE_ADD, RFN_STRING, { RFN_STRING, amount, DB_TYPE_INTEGER }, rfn_shift_text<amount, false, false> }, \
  { T_DATE_SUB, RFN_STRING, { RFN_STRING, amount, DB_TYPE_INTEGER }, rfn_shift_text<amount, false, true> }

#define RFN_TIMESTAMP_ROWS(type) \
  RFN_TIMESTAMP_ROW (type, DB_TYPE_SHORT), \
  RFN_TIMESTAMP_ROW (type, DB_TYPE_INTEGER), \
  RFN_TIMESTAMP_ROW (type, DB_TYPE_BIGINT), \
  RFN_TIMESTAMP_ROW (type, DB_TYPE_FLOAT), \
  RFN_TIMESTAMP_ROW (type, DB_TYPE_DOUBLE), \
  RFN_TIMESTAMP_ROW (type, DB_TYPE_TIME), \
  RFN_TIMESTAMP_ROW (type, RFN_STRING)

#define RFN_TIMESTAMP_ROW(type, amount) \
  { T_TIMESTAMP, DB_TYPE_DATETIME, { type, amount, RFN_ABSENT }, rfn_timestamp<type, amount> }

#define RFN_TIMEDIFF_ROW(type) \
  { T_TIMEDIFF, DB_TYPE_TIME, { type, type, RFN_ABSENT }, rfn_timediff<type> }

#define RFN_UNIX_ROW(type) \
  { T_UNIX_TIMESTAMP, DB_TYPE_INTEGER, { RFN_ABSENT, type, RFN_ABSENT }, rfn_unix_timestamp<type> }

/* a format that is a NULL has no type */
#define RFN_TO_CHAR_ROWS(type) \
  { T_TO_CHAR, RFN_STRING, { type, RFN_STRING, DB_TYPE_INTEGER }, rfn_to_char_format<type> }, \
  { T_TO_CHAR, RFN_STRING, { type, DB_TYPE_NULL, DB_TYPE_INTEGER }, rfn_to_char_default<type> }

#define RFN_DATE_FORMAT_ROW(type) \
  { T_DATE_FORMAT, RFN_STRING, { type, RFN_STRING, DB_TYPE_INTEGER }, rfn_date_format<type, true, false> }
#define RFN_TIME_FORMAT_ROW(type) \
  { T_TIME_FORMAT, RFN_STRING, { type, RFN_STRING, DB_TYPE_INTEGER }, rfn_date_format<type, false, false> }

#define RFN_ADDTIME_ROW(result, type, time) { T_ADDTIME, result, { type, time, RFN_ABSENT }, rfn_add_time<type, time> }

#define RFN_PARSE_ROWS(opcode, type) \
  { opcode, type, { RFN_STRING, RFN_STRING, DB_TYPE_INTEGER }, rfn_parse_date<type> }, \
  { opcode, type, { RFN_STRING, DB_TYPE_NULL, DB_TYPE_INTEGER }, rfn_parse_date<type> }

#define RFN_STR_TO_DATE_ROW(type) \
  { T_STR_TO_DATE, type, { RFN_STRING, RFN_STRING, DB_TYPE_INTEGER }, rfn_str_to_date<type> }

#define RFN_UNIT_ROWS(type) \
  { T_TRUNC, DB_TYPE_DATE, { type, RFN_STRING, RFN_ABSENT }, rfn_date_to_unit<type, false> }, \
  { T_ROUND, DB_TYPE_DATE, { type, RFN_STRING, RFN_ABSENT }, rfn_date_to_unit<type, true> }

const ROWSET_FN_ENTRY rowset_fn_Dates[] =
{
  RFN_DATE_ROWS (T_YEAR, DB_TYPE_INTEGER, RFN_YEAR),
  RFN_DATE_ROWS (T_MONTH, DB_TYPE_INTEGER, RFN_MONTH),
  RFN_DATE_ROWS (T_DAY, DB_TYPE_INTEGER, RFN_DAY),
  RFN_DATE_ROWS (T_QUARTER, DB_TYPE_INTEGER, RFN_QUARTER),
  RFN_DATE_ROWS (T_WEEKDAY, DB_TYPE_INTEGER, RFN_WEEKDAY),
  RFN_DATE_ROWS (T_DAYOFWEEK, DB_TYPE_INTEGER, RFN_DAYOFWEEK),
  RFN_DATE_ROWS (T_DAYOFYEAR, DB_TYPE_INTEGER, RFN_DAYOFYEAR),
  RFN_DATE_ROWS (T_TODAYS, DB_TYPE_INTEGER, RFN_TO_DAYS),
  RFN_TIME_ROWS (T_HOUR, DB_TYPE_INTEGER, RFN_HOUR),
  RFN_TIME_ROWS (T_MINUTE, DB_TYPE_INTEGER, RFN_MINUTE),
  RFN_TIME_ROWS (T_SECOND, DB_TYPE_INTEGER, RFN_SECOND),
  RFN_DATE_ROWS (T_DATE, RFN_STRING, RFN_DATE_TEXT),
  RFN_TIME_ROWS (T_TIME, RFN_STRING, RFN_TIME_TEXT),
  { T_EXTRACT, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_DATE, RFN_ABSENT }, rfn_extract<DB_TYPE_DATE> },
  RFN_TIME_ROWS (T_EXTRACT, DB_TYPE_INTEGER, RFN_EXTRACT),
  { T_LAST_DAY, DB_TYPE_DATE, { RFN_ABSENT, DB_TYPE_DATE, RFN_ABSENT }, rfn_last_day },
  { T_FROMDAYS, DB_TYPE_DATE, { RFN_ABSENT, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_from_days },
  RFN_WEEK_ROW (DB_TYPE_DATE),
  RFN_WEEK_ROW (DB_TYPE_DATETIME),
  RFN_WEEK_ROW (DB_TYPE_TIMESTAMP),
  RFN_WEEK_ROW (DB_TYPE_TIMESTAMPLTZ),
  RFN_WEEK_ROW (DB_TYPE_TIMESTAMPTZ),
  RFN_WEEK_ROW (DB_TYPE_DATETIMELTZ),
  RFN_WEEK_ROW (DB_TYPE_DATETIMETZ),
  RFN_WEEK_ROW (RFN_STRING),
  { T_DATEDIFF, DB_TYPE_INTEGER, { DB_TYPE_DATE, DB_TYPE_DATE, RFN_ABSENT }, rfn_datediff },
  RFN_NUMBER_ROWS (DB_TYPE_DATE, DB_DATE, rfn_date_plus, rfn_date_minus),
  RFN_NUMBER_ROWS (DB_TYPE_TIME, DB_TIME, rfn_time_plus, rfn_time_minus),
  RFN_NUMBER_ROWS (DB_TYPE_TIMESTAMP, DB_UTIME, rfn_timestamp_plus, rfn_timestamp_minus),
  RFN_NUMBER_ROWS (DB_TYPE_DATETIME, DB_DATETIME, rfn_datetime_plus, rfn_datetime_minus),
  { T_SUB, DB_TYPE_BIGINT, { DB_TYPE_DATE, DB_TYPE_DATE, RFN_ABSENT },
    rfn_date_arith<DB_TYPE_DATE, DB_TYPE_DATE, DB_BIGINT, rfn_difference> },
  { T_SUB, DB_TYPE_BIGINT, { DB_TYPE_TIME, DB_TYPE_TIME, RFN_ABSENT },
    rfn_date_arith<DB_TYPE_TIME, DB_TYPE_TIME, DB_BIGINT, rfn_difference> },
  { T_SUB, DB_TYPE_BIGINT, { DB_TYPE_TIMESTAMP, DB_TYPE_TIMESTAMP, RFN_ABSENT },
    rfn_date_arith<DB_TYPE_TIMESTAMP, DB_TYPE_TIMESTAMP, DB_BIGINT, rfn_difference> },
  { T_SUB, DB_TYPE_BIGINT, { DB_TYPE_DATETIME, DB_TYPE_DATETIME, RFN_ABSENT },
    rfn_date_arith<DB_TYPE_DATETIME, DB_TYPE_DATETIME, DB_BIGINT, rfn_datetime_difference> },
  { T_SUB, DB_TYPE_BIGINT, { DB_TYPE_DATETIME, DB_TYPE_DATE, RFN_ABSENT },
    rfn_date_arith<DB_TYPE_DATETIME, DB_TYPE_DATE, DB_BIGINT, rfn_datetime_date_difference> },
  RFN_ADDDATE_ROWS (DB_TYPE_DATE, DB_TYPE_DATE),
  RFN_ADDDATE_ROWS (DB_TYPE_DATETIME, DB_TYPE_DATETIME),
  RFN_ADDDATE_ROWS (DB_TYPE_TIMESTAMP, DB_TYPE_DATETIME),
  RFN_ADDDATE_ROWS (DB_TYPE_DATETIMELTZ, DB_TYPE_DATETIMELTZ),
  RFN_ADDDATE_ROWS (DB_TYPE_TIMESTAMPLTZ, DB_TYPE_DATETIMELTZ),
  RFN_ADDDATE_ROWS (DB_TYPE_DATETIMETZ, DB_TYPE_DATETIMETZ),
  RFN_ADDDATE_ROWS (DB_TYPE_TIMESTAMPTZ, DB_TYPE_DATETIMETZ),
  { T_ADDDATE, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_shift_text<DB_TYPE_INTEGER, true, false> },
  { T_SUBDATE, RFN_STRING, { RFN_STRING, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_shift_text<DB_TYPE_INTEGER, true, true> },
  RFN_INTERVAL_ROWS (DB_TYPE_DATE, DB_TYPE_DATE),
  RFN_INTERVAL_ROWS (DB_TYPE_DATE, DB_TYPE_DATETIME),
  RFN_INTERVAL_ROWS (DB_TYPE_DATETIME, DB_TYPE_DATETIME),
  RFN_INTERVAL_ROWS (DB_TYPE_TIMESTAMP, DB_TYPE_DATETIME),
  RFN_INTERVAL_ROWS (DB_TYPE_DATETIMELTZ, DB_TYPE_DATETIMELTZ),
  RFN_INTERVAL_ROWS (DB_TYPE_TIMESTAMPLTZ, DB_TYPE_DATETIMELTZ),
  RFN_INTERVAL_ROWS (DB_TYPE_DATETIMETZ, DB_TYPE_DATETIMETZ),
  RFN_INTERVAL_ROWS (DB_TYPE_TIMESTAMPTZ, DB_TYPE_DATETIMETZ),
  RFN_TEXT_AMOUNT_ROWS (DB_TYPE_SHORT),
  RFN_TEXT_AMOUNT_ROWS (DB_TYPE_INTEGER),
  RFN_TEXT_AMOUNT_ROWS (DB_TYPE_BIGINT),
  RFN_TEXT_AMOUNT_ROWS (RFN_STRING),
  { T_ADD_MONTHS, DB_TYPE_DATE, { DB_TYPE_DATE, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_add_months },
  { T_MONTHS_BETWEEN, DB_TYPE_DOUBLE, { DB_TYPE_DATE, DB_TYPE_DATE, RFN_ABSENT }, rfn_months_between },
  RFN_TIMESTAMP_ROWS (DB_TYPE_DATE),
  RFN_TIMESTAMP_ROWS (DB_TYPE_DATETIME),
  RFN_TIMESTAMP_ROWS (DB_TYPE_TIMESTAMP),
  RFN_TIMESTAMP_ROWS (DB_TYPE_TIMESTAMPLTZ),
  RFN_TIMESTAMP_ROWS (DB_TYPE_TIMESTAMPTZ),
  RFN_TIMESTAMP_ROWS (DB_TYPE_DATETIMELTZ),
  RFN_TIMESTAMP_ROWS (DB_TYPE_DATETIMETZ),
  RFN_TIMESTAMP_ROWS (RFN_STRING),
  RFN_TIMEDIFF_ROW (DB_TYPE_TIME),
  RFN_TIMEDIFF_ROW (DB_TYPE_DATE),
  RFN_TIMEDIFF_ROW (DB_TYPE_DATETIME),
  RFN_TIMEDIFF_ROW (DB_TYPE_TIMESTAMP),
  RFN_TIMEDIFF_ROW (DB_TYPE_TIMESTAMPLTZ),
  RFN_TIMEDIFF_ROW (DB_TYPE_TIMESTAMPTZ),
  RFN_TIMEDIFF_ROW (DB_TYPE_DATETIMELTZ),
  RFN_TIMEDIFF_ROW (DB_TYPE_DATETIMETZ),
  RFN_TIMEDIFF_ROW (RFN_STRING),
  { T_TIMETOSEC, DB_TYPE_INTEGER, { RFN_ABSENT, DB_TYPE_TIME, RFN_ABSENT }, rfn_of_time<DB_TYPE_TIME, db_local_seconds> },
  { T_TIMETOSEC, DB_TYPE_INTEGER, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_of_time<RFN_STRING, db_local_seconds> },
  { T_SECTOTIME, DB_TYPE_TIME, { RFN_ABSENT, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_sec_to_time },
  RFN_UNIX_ROW (DB_TYPE_DATE),
  RFN_UNIX_ROW (DB_TYPE_DATETIME),
  RFN_UNIX_ROW (DB_TYPE_TIMESTAMP),
  RFN_UNIX_ROW (DB_TYPE_TIMESTAMPLTZ),
  RFN_UNIX_ROW (DB_TYPE_TIMESTAMPTZ),
  RFN_UNIX_ROW (DB_TYPE_DATETIMELTZ),
  RFN_UNIX_ROW (DB_TYPE_DATETIMETZ),
  { T_FROM_UNIXTIME, DB_TYPE_TIMESTAMP, { DB_TYPE_INTEGER, RFN_ABSENT, DB_TYPE_INTEGER }, rfn_from_unixtime },
  RFN_TO_CHAR_ROWS (DB_TYPE_DATE),
  RFN_TO_CHAR_ROWS (DB_TYPE_TIME),
  RFN_TO_CHAR_ROWS (DB_TYPE_DATETIME),
  RFN_TO_CHAR_ROWS (DB_TYPE_TIMESTAMP),
  RFN_TO_CHAR_ROWS (DB_TYPE_DATETIMELTZ),
  RFN_TO_CHAR_ROWS (DB_TYPE_DATETIMETZ),
  RFN_TO_CHAR_ROWS (DB_TYPE_TIMESTAMPLTZ),
  RFN_TO_CHAR_ROWS (DB_TYPE_TIMESTAMPTZ),
  RFN_DATE_FORMAT_ROW (DB_TYPE_DATE),
  RFN_DATE_FORMAT_ROW (DB_TYPE_DATETIME),
  RFN_DATE_FORMAT_ROW (DB_TYPE_TIMESTAMP),
  RFN_DATE_FORMAT_ROW (DB_TYPE_DATETIMELTZ),
  RFN_DATE_FORMAT_ROW (DB_TYPE_DATETIMETZ),
  RFN_DATE_FORMAT_ROW (DB_TYPE_TIMESTAMPLTZ),
  RFN_DATE_FORMAT_ROW (DB_TYPE_TIMESTAMPTZ),
  RFN_DATE_FORMAT_ROW (RFN_STRING),
  RFN_TIME_FORMAT_ROW (RFN_STRING),
  RFN_TIME_FORMAT_ROW (DB_TYPE_TIME),
  RFN_TIME_FORMAT_ROW (DB_TYPE_DATETIME),
  RFN_TIME_FORMAT_ROW (DB_TYPE_TIMESTAMP),
  RFN_TIME_FORMAT_ROW (DB_TYPE_DATETIMELTZ),
  RFN_TIME_FORMAT_ROW (DB_TYPE_DATETIMETZ),
  RFN_TIME_FORMAT_ROW (DB_TYPE_TIMESTAMPLTZ),
  RFN_TIME_FORMAT_ROW (DB_TYPE_TIMESTAMPTZ),
  { T_FROM_UNIXTIME, RFN_STRING, { DB_TYPE_INTEGER, RFN_STRING, DB_TYPE_INTEGER }, rfn_date_format<DB_TYPE_TIMESTAMP, true, true> },
  RFN_PARSE_ROWS (T_TO_DATE, DB_TYPE_DATE),
  RFN_PARSE_ROWS (T_TO_TIME, DB_TYPE_TIME),
  RFN_PARSE_ROWS (T_TO_TIMESTAMP, DB_TYPE_TIMESTAMP),
  RFN_PARSE_ROWS (T_TO_DATETIME, DB_TYPE_DATETIME),
  RFN_PARSE_ROWS (T_TO_TIMESTAMP_TZ, DB_TYPE_TIMESTAMPTZ),
  RFN_PARSE_ROWS (T_TO_DATETIME_TZ, DB_TYPE_DATETIMETZ),
  RFN_STR_TO_DATE_ROW (DB_TYPE_DATE),
  RFN_STR_TO_DATE_ROW (DB_TYPE_TIME),
  RFN_STR_TO_DATE_ROW (DB_TYPE_DATETIME),
  RFN_STR_TO_DATE_ROW (DB_TYPE_DATETIMETZ),
  RFN_UNIT_ROWS (DB_TYPE_DATE),
  RFN_UNIT_ROWS (DB_TYPE_DATETIME),
  RFN_UNIT_ROWS (DB_TYPE_TIMESTAMP),
  RFN_UNIT_ROWS (DB_TYPE_DATETIMELTZ),
  RFN_UNIT_ROWS (DB_TYPE_DATETIMETZ),
  RFN_UNIT_ROWS (DB_TYPE_TIMESTAMPLTZ),
  RFN_UNIT_ROWS (DB_TYPE_TIMESTAMPTZ),
  { T_MAKEDATE, DB_TYPE_DATE, { DB_TYPE_INTEGER, DB_TYPE_INTEGER, RFN_ABSENT }, rfn_make_date },
  { T_MAKETIME, DB_TYPE_TIME, { DB_TYPE_INTEGER, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, rfn_make_time },
  RFN_ADDTIME_ROW (DB_TYPE_TIME, DB_TYPE_TIME, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (DB_TYPE_TIME, DB_TYPE_TIME, RFN_STRING),
  RFN_ADDTIME_ROW (DB_TYPE_DATETIME, DB_TYPE_DATE, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (DB_TYPE_DATETIME, DB_TYPE_DATETIME, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (DB_TYPE_DATETIME, DB_TYPE_TIMESTAMP, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (DB_TYPE_DATETIMELTZ, DB_TYPE_DATETIMELTZ, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (DB_TYPE_DATETIMELTZ, DB_TYPE_TIMESTAMPLTZ, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (DB_TYPE_DATETIMETZ, DB_TYPE_DATETIMETZ, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (DB_TYPE_DATETIMETZ, DB_TYPE_TIMESTAMPTZ, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (RFN_STRING, RFN_STRING, DB_TYPE_TIME),
  RFN_ADDTIME_ROW (RFN_STRING, RFN_STRING, RFN_STRING),
  { T_NEW_TIME, DB_TYPE_DATETIME, { DB_TYPE_DATETIME, RFN_STRING, RFN_STRING }, rfn_new_time<DB_TYPE_DATETIME> },
  { T_NEW_TIME, DB_TYPE_TIME, { DB_TYPE_TIME, RFN_STRING, RFN_STRING }, rfn_new_time<DB_TYPE_TIME> },
  { T_FROM_TZ, DB_TYPE_DATETIMETZ, { DB_TYPE_DATETIME, RFN_STRING, RFN_ABSENT }, rfn_from_tz },
  { T_UNIX_TIMESTAMP, DB_TYPE_INTEGER, { RFN_ABSENT, RFN_STRING, RFN_ABSENT }, rfn_unix_timestamp_of_text },
  { 0, RFN_ABSENT, { RFN_ABSENT, RFN_ABSENT, RFN_ABSENT }, NULL }
};
/* *INDENT-ON* */
