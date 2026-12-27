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
 * date_opfunc.h - the cores of the date and time functions
 *
 * The cores of the date and time functions, for a DB_VALUE (string_opfunc.c, query_opfunc.c, fetch_arith_ops.c) and for a batch
 * (rowset_fn_date.c). They take raw values and return NO_ERROR or the error, which the caller sets. They are inline because
 * a batch calls them for each row.
 *
 * A DB_DATETIME local is a date and a time of the day as the session sees them; both are 0 for the zero date.
 */

#ifndef _DATE_OPFUNC_H_
#define _DATE_OPFUNC_H_

#include "chartype.h"
#include "db_date.h"
#include "dbtype_def.h"
#include "error_code.h"
#include "numeric_opfunc.h"
#include "object_representation.h"
#include "string_opfunc.h"

/* the first day of the Gregorian calendar, October 15, 1582. The day before it is October 4 */
#define DB_DATE_GREGORIAN  2299161

/* the month, day and year of a date; 0 for the zero date */
static inline void
db_date_split (DB_DATE date, int *month, int *day, int *year)
{
  if (__builtin_expect (date - DB_DATE_MIN <= DB_DATE_MAX - DB_DATE_MIN, 1))
    {
      /* a year begins with March here, so that its months have their days in a pattern: 2141 / 65536 of a month for each day */
      const unsigned int julian = date + 1401
	+ (date >= DB_DATE_GREGORIAN ? (4 * date + 274277) / 146097 * 3 / 4 - 38 : 0);
      const unsigned int quarters = 4 * julian + 3;
      const unsigned int day_of_year = quarters % 1461 / 4;
      const unsigned int months = 2141 * day_of_year + 197913;
      const unsigned int next_year = day_of_year >= 306;	/* January and February */

      *year = (int) (quarters / 1461 - 4716 + next_year);
      *month = (int) ((months >> 16) - 12 * next_year);
      *day = (int) ((months & 0xFFFF) / 2141 + 1);
      return;
    }
  julian_decode ((int) date, month, day, year, NULL);
}

/* 0 for a Sunday, by the Gregorian calendar for the days before it too */
static inline int
db_date_day_of_week (DB_DATE date)
{
  int month, day, year;

  if (__builtin_expect (date >= DB_DATE_GREGORIAN && date <= DB_DATE_MAX, 1))
    {
      return (int) ((date + 1) % 7);
    }
  db_date_split (date, &month, &day, &year);
  return db_get_day_of_week (year, month, day);
}

/* the days since year 0, as TO_DAYS counts them: by the Gregorian calendar for the days before it too */
static inline int
db_date_to_days (DB_DATE date)
{
  int month, day, year;

  if (__builtin_expect (date >= DB_DATE_GREGORIAN && date <= DB_DATE_MAX, 1))
    {
      return (int) date - 1721060;
    }
  db_date_split (date, &month, &day, &year);
  return year * 365 + (year - 1) / 4 - (year - 1) / 100 + (year - 1) / 400 + db_get_day_of_year (year, month, day);
}

/* a time of the day from seconds in (- SECONDS_OF_ONE_DAY, 2 * SECONDS_OF_ONE_DAY) */
static inline DB_TIME
db_time_within_day (int seconds)
{
  seconds += seconds < 0 ? (int) SECONDS_OF_ONE_DAY : 0;
  return (DB_TIME) (seconds >= (int) SECONDS_OF_ONE_DAY ? seconds - (int) SECONDS_OF_ONE_DAY : seconds);
}

static inline bool
db_local_is_zero (const DB_DATETIME & local)
{
  return local.date == 0 && local.time == 0;
}

static inline int
db_local_year (const DB_DATETIME & local, int *value)
{
  int month, day;

  db_date_split (local.date, &month, &day, value);
  return NO_ERROR;
}

static inline int
db_local_month (const DB_DATETIME & local, int *value)
{
  int day, year;

  db_date_split (local.date, value, &day, &year);
  return NO_ERROR;
}

static inline int
db_local_day (const DB_DATETIME & local, int *value)
{
  int month, year;

  db_date_split (local.date, &month, value, &year);
  return NO_ERROR;
}

static inline int
db_local_hour (const DB_DATETIME & local, int *value)
{
  *value = (int) (local.time / 3600000 % 24);
  return NO_ERROR;
}

static inline int
db_local_minute (const DB_DATETIME & local, int *value)
{
  *value = (int) (local.time / 60000 % 60);
  return NO_ERROR;
}

static inline int
db_local_second (const DB_DATETIME & local, int *value)
{
  *value = (int) (local.time / 1000 % 60);
  return NO_ERROR;
}

static inline int
db_local_millisecond (const DB_DATETIME & local, int *value)
{
  *value = (int) (local.time % 1000);
  return NO_ERROR;
}

/* EXTRACT */
static inline int
db_local_part (MISC_OPERAND part, const DB_DATETIME & local, int *value)
{
  switch (part)
    {
    case YEAR:
      return db_local_year (local, value);
    case MONTH:
      return db_local_month (local, value);
    case DAY:
      return db_local_day (local, value);
    case HOUR:
      return db_local_hour (local, value);
    case MINUTE:
      return db_local_minute (local, value);
    case SECOND:
      return db_local_second (local, value);
    case MILLISECOND:
      return db_local_millisecond (local, value);
    default:
      return ER_QPROC_INVALID_DATATYPE;
    }
}

static inline int
db_local_quarter (const DB_DATETIME & local, int *value)
{
  int month, day, year;

  db_date_split (local.date, &month, &day, &year);
  *value = (month + 2) / 3;	/* 0 for the zero date */
  return NO_ERROR;
}

/* WEEKDAY: 0 for a Monday */
static inline int
db_local_weekday (const DB_DATETIME & local, int *value)
{
  const int day = db_date_day_of_week (local.date);

  *value = day == 0 ? 6 : day - 1;
  return __builtin_expect (db_local_is_zero (local), 0) ? ER_ATTEMPT_TO_USE_ZERODATE : NO_ERROR;
}

/* DAYOFWEEK: 1 for a Sunday */
static inline int
db_local_dayofweek (const DB_DATETIME & local, int *value)
{
  *value = db_date_day_of_week (local.date) + 1;
  return __builtin_expect (db_local_is_zero (local), 0) ? ER_ATTEMPT_TO_USE_ZERODATE : NO_ERROR;
}

static inline int
db_local_dayofyear (const DB_DATETIME & local, int *value)
{
  int month, day, year;

  db_date_split (local.date, &month, &day, &year);
  *value = db_get_day_of_year (year, month, day);
  return __builtin_expect (db_local_is_zero (local), 0) ? ER_ATTEMPT_TO_USE_ZERODATE : NO_ERROR;
}

static inline int
db_local_to_days (const DB_DATETIME & local, int *value)
{
  *value = db_date_to_days (local.date);
  return __builtin_expect (db_local_is_zero (local), 0) ? ER_ATTEMPT_TO_USE_ZERODATE : NO_ERROR;
}

/* WEEK. mode(in): 0 to 7, else an error */
static inline int
db_local_week (const DB_DATETIME & local, int mode, int *value)
{
  int month, day, year;

  if (db_local_is_zero (local))
    {
      return ER_ATTEMPT_TO_USE_ZERODATE;
    }
  if (mode < 0 || mode > 7)
    {
      return ER_DATE_CONVERSION;
    }
  db_date_split (local.date, &month, &day, &year);
  *value = db_get_week_of_year (year, month, day, mode);
  return NO_ERROR;
}

/* DATEDIFF: the days from right to left. A zero date is refused when the time of right is 0 */
static inline int
db_local_datediff (const DB_DATETIME & left, const DB_DATETIME & right, int *value)
{
  *value = db_date_to_days (left.date) - db_date_to_days (right.date);
  return __builtin_expect ((left.date == 0 || right.date == 0)
			   && right.time == 0, 0) ? ER_ATTEMPT_TO_USE_ZERODATE : NO_ERROR;
}

/* the last day of the month of a date that is not the zero date */
static inline DB_DATE
db_date_last_day (DB_DATE date)
{
  int month, day, year, last;

  db_date_split (date, &month, &day, &year);
  if (month == 2)
    {
      last = year % 4 == 0 && (year < 1700 || year % 100 != 0 || year % 400 == 0) ? 29 : 28;
    }
  else
    {
      last = 30 + ((month + (month >> 3)) & 1);
    }
  return __builtin_expect (date >= DB_DATE_GREGORIAN, 1) ? date - day + last : (DB_DATE) julian_encode (month, last,
													year);
}

/* two digits of a number below 100 */
static inline char *
db_put_two_digits (char *text, unsigned int number)
{
  text[0] = (char) ('0' + number / 10);
  text[1] = (char) ('0' + number % 10);
  return text + 2;
}

/* DATE (): MM/DD/YYYY, without a NUL. Returns its length */
#define DB_LOCAL_DATE_TEXT  10
static inline int
db_local_date_text (const DB_DATETIME & local, char *text)
{
  int month, day, year;

  db_date_split (local.date, &month, &day, &year);
  text = db_put_two_digits (text, month);
  *text++ = '/';
  text = db_put_two_digits (text, day);
  *text++ = '/';
  text = db_put_two_digits (text, year / 100);
  (void) db_put_two_digits (text, year % 100);
  return DB_LOCAL_DATE_TEXT;
}

/* TIME (): HH:MM:SS, with .mmm when the milliseconds are not 0; without a NUL. Returns its length */
#define DB_LOCAL_TIME_TEXT  12
static inline int
db_local_time_text (const DB_DATETIME & local, char *text)
{
  const unsigned int seconds = local.time / 1000, ms = local.time % 1000;

  text = db_put_two_digits (text, seconds / 3600 % 24);
  *text++ = ':';
  text = db_put_two_digits (text, seconds / 60 % 60);
  *text++ = ':';
  text = db_put_two_digits (text, seconds % 60);
  if (ms == 0)
    {
      return DB_LOCAL_TIME_TEXT - 4;
    }
  *text++ = '.';
  *text++ = (char) ('0' + ms / 100);
  (void) db_put_two_digits (text, ms % 100);
  return DB_LOCAL_TIME_TEXT;
}

/* a date ends at from in its string: nothing follows it but a space. end(in): behind the string */
static inline bool
db_date_text_ends (const char *from, const char *end)
{
  return from >= end || *from == '\0' || char_isspace (*from);
}

/* FROM_DAYS: the zero date for days that are before year 1 or after year 9999 */
static inline DB_DATE
db_date_from_days (int days)
{
  return days < 366 || days > (int) (DB_DATE_MAX - DB_DATE_MIN) + 364 ? 0 : (DB_DATE) (DB_DATE_MIN + days - 364);
}

/* a date plus and minus days */
static inline int
db_date_add_days (DB_DATE date, DB_BIGINT days, DB_DATE * result)
{
  if (__builtin_expect (days > (DB_BIGINT) DB_DATE_MAX - date, 0))
    {
      return ER_QPROC_OVERFLOW_ADDITION;
    }
  if (__builtin_expect (days < (DB_BIGINT) DB_DATE_MIN - date, 0))
    {
      return ER_QPROC_DATE_UNDERFLOW;
    }
  *result = (DB_DATE) (date + days);
  return NO_ERROR;
}

static inline int
db_date_subtract_days (DB_DATE date, DB_BIGINT days, DB_DATE * result)
{
  if (__builtin_expect (days < (DB_BIGINT) date - DB_DATE_MAX, 0))
    {
      return ER_QPROC_OVERFLOW_ADDITION;
    }
  if (__builtin_expect (days > (DB_BIGINT) date - DB_DATE_MIN, 0))
    {
      return ER_QPROC_DATE_UNDERFLOW;
    }
  *result = (DB_DATE) (date - days);
  return NO_ERROR;
}

/* a time of the day plus and minus seconds; it goes round at midnight */
static inline int
db_time_add_seconds (DB_TIME time, DB_BIGINT seconds, DB_TIME * result)
{
  *result = db_time_within_day ((int) (time % SECONDS_OF_ONE_DAY) + (int) (seconds % (DB_BIGINT) SECONDS_OF_ONE_DAY));
  return NO_ERROR;
}

static inline int
db_time_subtract_seconds (DB_TIME time, DB_BIGINT seconds, DB_TIME * result)
{
  *result = db_time_within_day ((int) (time % SECONDS_OF_ONE_DAY) - (int) (seconds % (DB_BIGINT) SECONDS_OF_ONE_DAY));
  return NO_ERROR;
}

/* a timestamp plus and minus seconds. What is subtracted is taken as a DB_UTIME */
static inline int
db_timestamp_subtract_utime (DB_UTIME utime, DB_UTIME seconds, DB_UTIME * result)
{
  *result = utime - seconds;
  return __builtin_expect (seconds > utime, 0) ? ER_QPROC_TIME_UNDERFLOW : NO_ERROR;
}

static inline int
db_timestamp_add_seconds (DB_UTIME utime, DB_BIGINT seconds, DB_UTIME * result)
{
  if (seconds < 0)
    {
      return db_timestamp_subtract_utime (utime, (DB_UTIME) (seconds == DB_BIGINT_MIN ? DB_BIGINT_MAX : -seconds),
					  result);
    }
  if (__builtin_expect (seconds > (DB_BIGINT) DB_INT32_MAX - utime, 0))
    {
      return ER_QPROC_OVERFLOW_ADDITION;
    }
  *result = (DB_UTIME) (utime + seconds);
  return NO_ERROR;
}

static inline int
db_timestamp_subtract_seconds (DB_UTIME utime, DB_BIGINT seconds, DB_UTIME * result)
{
  if (seconds < 0)
    {
      return db_timestamp_add_seconds (utime, seconds == DB_BIGINT_MIN ? DB_BIGINT_MAX : -seconds, result);
    }
  return db_timestamp_subtract_utime (utime, (DB_UTIME) seconds, result);
}

static inline DB_BIGINT
db_datetime_as_ms (const DB_DATETIME & datetime)
{
  return ((DB_BIGINT) datetime.date) * MILLISECONDS_OF_ONE_DAY + datetime.time;
}

/* a datetime from its milliseconds */
static inline int
db_datetime_from_ms (DB_BIGINT ms, DB_DATETIME * result)
{
  const DB_BIGINT date = ms / (DB_BIGINT) MILLISECONDS_OF_ONE_DAY;

  if (__builtin_expect (date > DB_DATE_MAX || date < DB_DATE_MIN, 0))
    {
      return ER_QPROC_TIME_UNDERFLOW;
    }
  result->date = (DB_DATE) date;
  result->time = (unsigned int) (ms - date * (DB_BIGINT) MILLISECONDS_OF_ONE_DAY);
  return NO_ERROR;
}

/* a datetime plus and minus milliseconds */
static inline int
db_datetime_add_ms (const DB_DATETIME & datetime, DB_BIGINT ms, DB_DATETIME * result)
{
  DB_BIGINT sum;

  return OR_ADD_OVERFLOW (db_datetime_as_ms (datetime), ms, &sum) ? ER_QPROC_TIME_UNDERFLOW : db_datetime_from_ms (sum,
														   result);
}

static inline int
db_datetime_subtract_ms (const DB_DATETIME & datetime, DB_BIGINT ms, DB_DATETIME * result)
{
  DB_BIGINT sum;

  return OR_SUB_OVERFLOW (db_datetime_as_ms (datetime), ms, &sum) ? ER_QPROC_TIME_UNDERFLOW : db_datetime_from_ms (sum,
														   result);
}

#endif /* _DATE_OPFUNC_H_ */
