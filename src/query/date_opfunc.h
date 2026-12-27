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
#include "db_date_status.h"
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

/* the last day of a month, 0 for the month 0. By the rule of the Julian calendar before 1700 */
static inline int
db_last_day_of_month (int month, int year)
{
  if (month == 2)
    {
      return year % 4 == 0 && (year < 1700 || year % 100 != 0 || year % 400 == 0) ? 29 : 28;
    }
  return month == 0 ? 0 : 30 + ((month + (month >> 3)) & 1);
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
  int month, day, year;

  db_date_split (date, &month, &day, &year);

  const int last = db_last_day_of_month (month, year);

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

/******************************************************************************
 * intervals and months
 ******************************************************************************/

/* the days that TO_DAYS counts, taken from the number of a day of the Gregorian calendar */
#define DB_DATE_OF_DAYS  1721060

/* what is added to a date: months, or milliseconds when there are no months */
typedef struct db_interval DB_INTERVAL;
struct db_interval
{
  DB_BIGINT months;
  DB_BIGINT ms;
};

/* in string_opfunc.c */
extern int db_date_shift_days_at_the_ends (DB_DATE * date, DB_BIGINT days, DB_BIGINT to);
extern int db_interval_of_number (int unit, DB_BIGINT amount, DB_INTERVAL * interval);
extern int db_interval_of_text (int unit, const char *text, int size, DB_INTERVAL * interval);
extern bool db_interval_is_of_days (int unit);
#define DB_SHIFTED_TEXT  64
extern int db_date_shift_text (const char *text, int size, const DB_INTERVAL & by, bool is_of_days, bool is_adddate,
			       char *to, int *length);
extern int db_time_amount_of_text (const char *text, int size, bool * is_minus, DB_BIGINT * amount);
extern bool db_timediff_of_text (const char *text, int size, DB_DATETIME * local, DB_TYPE * kind);

/* a date from its parts; the zero date and ER_DATE_CONVERSION for a day that the calendar does not have */
static inline int
db_date_join (int month, int day, int year, DB_DATE * date)
{
  if (__builtin_expect (year > 1582, 1))
    {
      const int before_march = month <= 2;
      const int y = year + 4800 - before_march, m = month + 12 * before_march - 3;

      *date = (DB_DATE) (day + (153 * m + 2) / 5 + 365 * y + y / 4 - y / 100 + y / 400 - 32045);
      return NO_ERROR;
    }
  date_conversion_error error;
  return db_date_encode_core (date, month, day, year, &error);
}

/* a date plus months: the day is at most the last one of the new month, by the Gregorian calendar */
static inline int
db_date_shift_months (DB_DATE * date, DB_BIGINT months)
{
  int month, day, year;

  db_date_split (*date, &month, &day, &year);

  const DB_BIGINT all = (DB_BIGINT) year * 12 + month - 1 + months;

  if (__builtin_expect (all < 0 || all >= 10000 * 12, 0))
    {
      return ER_OBJ_INVALID_ARGUMENTS;
    }
  year = (int) all / 12;
  month = (int) all % 12 + 1;

  const int last = month == 2 ? 28 + (year % 4 == 0 && (year % 100 != 0 || year % 400 == 0))
    : db_last_day_of_month (month, year);

  return db_date_join (month, day > last ? last : day, year, date);
}

/* a date plus days, by the Gregorian calendar for the days before it too */
static inline int
db_date_shift_days (DB_DATE * date, DB_BIGINT days)
{
  const DB_BIGINT to = db_date_to_days (*date) + days;

  if (__builtin_expect (to >= DB_DATE_GREGORIAN - DB_DATE_OF_DAYS && to < (DB_BIGINT) DB_DATE_MAX - DB_DATE_OF_DAYS, 1))
    {
      *date = (DB_DATE) (to + DB_DATE_OF_DAYS);
      return NO_ERROR;
    }
  return db_date_shift_days_at_the_ends (date, days, to);
}

/* a date and time plus an interval. ER_OBJ_INVALID_ARGUMENTS: it leaves the years of a date. ER_DATE_CONVERSION: the calendar
 * does not have the day; the date is 0 then and the time is that of the sum */
static inline int
db_local_shift (DB_DATETIME * local, const DB_INTERVAL & by)
{
  if (by.months != 0)
    {
      return db_date_shift_months (&local->date, by.months);
    }

  const DB_BIGINT ms = local->time + by.ms;
  DB_BIGINT days = ms / (DB_BIGINT) MILLISECONDS_OF_ONE_DAY;
  DB_BIGINT rest = ms - days * (DB_BIGINT) MILLISECONDS_OF_ONE_DAY;

  if (rest < 0)
    {
      rest += MILLISECONDS_OF_ONE_DAY;
      days--;
    }
  local->time = (unsigned int) rest;
  return db_date_shift_days (&local->date, days);
}

/* a timestamp as a date and time of UTC */
static inline void
db_timestamp_as_utc (DB_UTIME utime, DB_DATETIME * utc)
{
  DB_TIME time;

  db_timestamp_decode_utc (&utime, &utc->date, &time);
  utc->time = time * 1000;
}

/* ADD_MONTHS: the last day of a month gives the last day of the new month */
static inline int
db_date_add_months (DB_DATE date, int months, DB_DATE * result)
{
  int month, day, year;

  db_date_split (date, &month, &day, &year);

  const bool is_last = day == db_last_day_of_month (month, year);
  const DB_BIGINT all = (DB_BIGINT) year * 12 + month - 1 + months;

  if (__builtin_expect (all < 12 || all >= 10000 * 12, 0))
    {
      return ER_DATE_EXCEED_LIMIT;
    }
  year = (int) all / 12;
  month = (int) all % 12 + 1;

  const int last = db_last_day_of_month (month, year);

  (void) db_date_join (month, is_last || day > last ? last : day, year, result);
  return NO_ERROR;
}

static inline double
db_date_months_between (DB_DATE left, DB_DATE right)
{
  int month1, day1, year1, month2, day2, year2;

  db_date_split (left, &month1, &day1, &year1);
  db_date_split (right, &month2, &day2, &year2);
  if (day1 == day2 || (day1 == db_last_day_of_month (month1, year1) && day2 == db_last_day_of_month (month2, year2)))
    {
      return (double) (year1 * 12 + month1 - year2 * 12 - month2);
    }
  return (double) ((year1 - year2) * 12.0) + (double) (month1 - month2) + (double) ((day1 - day2) / 31.0);
}

/******************************************************************************
 * times
 ******************************************************************************/

/* the time that TIMESTAMP adds. hours(in): any; minutes and seconds within 0 and 59, or ER_QPROC_INVALID_PARAMETER */
static inline int
db_time_amount (int hours, int minutes, int seconds, int ms, DB_BIGINT * amount)
{
  if (__builtin_expect (minutes < 0 || minutes > 59 || seconds < 0 || seconds > 59, 0))
    {
      return ER_QPROC_INVALID_PARAMETER;
    }
  *amount = ((DB_BIGINT) hours * 3600 + minutes * 60 + seconds) * 1000 + ms;
  return NO_ERROR;
}

/* the same from a number whose digits are HHMMSS */
static inline int
db_time_amount_of_number (DB_BIGINT number, int ms, bool * is_minus, DB_BIGINT * amount)
{
  const UINT64 digits = number < 0 ? 0 - (UINT64) number : (UINT64) number;

  *is_minus = number < 0;
  return db_time_amount ((int) (digits / 10000), (int) (digits / 100 % 100), (int) (digits % 100),
			 number < 0 ? -ms : ms, amount);
}

static inline int
db_time_amount_of_double (double number, bool * is_minus, DB_BIGINT * amount)
{
  return db_time_amount_of_number ((DB_BIGINT) number, ((long) (number * 1000.0)) % 1000, is_minus, amount);
}

/* TIMESTAMP (local, amount): only an amount above 0 changes the value */
static inline int
db_local_add_amount (const DB_DATETIME & local, bool is_minus, DB_BIGINT amount, DB_DATETIME * result)
{
  if (amount <= 0)
    {
      *result = local;
      return NO_ERROR;
    }
  return is_minus ? db_datetime_subtract_ms (local, amount, result) : db_datetime_add_ms (local, amount, result);
}

/* TIMEDIFF: a TIME, so the difference is within 0 and 23:59:59. The seconds are those of an int */
static inline int
db_local_timediff (const DB_DATETIME & left, const DB_DATETIME & right, DB_TIME * result)
{
  const int days = left.date == right.date ? 0 : db_date_to_days (left.date) - db_date_to_days (right.date);
  const unsigned int seconds = (unsigned int) days * SECONDS_OF_ONE_DAY + left.time / 1000 - right.time / 1000;

  *result = seconds;
  return __builtin_expect (seconds >= SECONDS_OF_ONE_DAY, 0) ? ER_TIME_CONVERSION : NO_ERROR;
}

/* TIME_TO_SEC */
static inline int
db_local_seconds (const DB_DATETIME & local, int *value)
{
  *value = (int) (local.time / 1000 % SECONDS_OF_ONE_DAY);
  return NO_ERROR;
}

/* SEC_TO_TIME */
static inline int
db_time_from_seconds (int seconds, DB_TIME * result)
{
  *result = (DB_TIME) seconds;
  return __builtin_expect ((unsigned int) seconds >= SECONDS_OF_ONE_DAY, 0) ? ER_TIME_CONVERSION : NO_ERROR;
}

#endif /* _DATE_OPFUNC_H_ */
