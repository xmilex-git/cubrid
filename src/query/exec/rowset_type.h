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
 * rowset_type.h - what the engine knows of a type in a batch, in one place (CBRD-28986)
 *
 * rowset_type<TYPE> describes a DB_TYPE of a RCOL_FMT_FIXED column:
 *   cell	the C type of an element
 *   has_order	its cells are compared by rowset_order<cell>, which is the order of its cmpval
 *   number_rank	0, or for a type that + - * / compute with its place among them: each one widens to those above it
 *   read ()	a value from its bytes in a list file (data_writeval, network byte order)
 *   to_dbval ()	a cell as a DB_VALUE
 * A type of another format has rowset_type_other: no cell, no order. rowset_visit_type () calls a function with the
 * description of a type that is known only at run time. It is called where a loop is chosen, or for a value alone, never for
 * each row. The layers above the values (joins, sorts, aggregates, spills) do not know types and do not include this file.
 *
 * To add a type: its rowset_type<> and its case in rowset_visit_type ().
 */

#ifndef _ROWSET_TYPE_H_
#define _ROWSET_TYPE_H_

#include <float.h>
#include <math.h>
#include <type_traits>

#include "dbtype.h"
#include "object_representation.h"
#include "rowset.h"

/* *INDENT-OFF* */

/******************************************************************************
 * the order of a cell
 ******************************************************************************/

/* what is compared of a cell */
template <typename CELL>
static inline CELL
rowset_order_key (CELL cell)
{
  return cell;
}

static inline uint64_t
rowset_order_key (const DB_DATETIME &cell)
{
  return ((uint64_t) cell.date << 32) | cell.time;
}

static inline DB_UTIME
rowset_order_key (const DB_TIMESTAMPTZ &cell)
{
  return cell.timestamp;
}

static inline uint64_t
rowset_order_key (const DB_DATETIMETZ &cell)
{
  return rowset_order_key (cell.datetime);
}

/* only for equality: these two have no has_order */
static inline double
rowset_order_key (const DB_MONETARY &cell)
{
  return cell.amount;
}

static inline uint64_t
rowset_order_key (const OID &cell)
{
  uint64_t key;

  static_assert (sizeof (cell) == sizeof (key), "an OID has no gap");
  memcpy (&key, &cell, sizeof (key));
  return key;
}

/* 1 or 0; a NaN equals a NaN and is above every other value. mirrored: the test of (b, a) that says what this one says of (a, b) */
struct rowset_is_eq
{
  typedef rowset_is_eq mirrored;

  template <typename KEY>
  static inline int test (KEY a, KEY b)
  {
    if constexpr (std::is_floating_point<KEY>::value)
      {
	return (a == b) | ((a != a) & (b != b));
      }
    return a == b;
  }
};

struct rowset_is_ne
{
  typedef rowset_is_ne mirrored;

  template <typename KEY>
  static inline int test (KEY a, KEY b)
  {
    return !rowset_is_eq::test (a, b);
  }
};

struct rowset_is_gt;
struct rowset_is_ge;

struct rowset_is_lt
{
  typedef rowset_is_gt mirrored;

  template <typename KEY>
  static inline int test (KEY a, KEY b)
  {
    if constexpr (std::is_floating_point<KEY>::value)
      {
	return (a < b) | ((b != b) & (a == a));
      }
    return a < b;
  }
};

/* a <= b as !(b < a), which is the order of a NaN too */
struct rowset_is_le
{
  typedef rowset_is_ge mirrored;

  template <typename KEY>
  static inline int test (KEY a, KEY b)
  {
    return !rowset_is_lt::test (b, a);
  }
};

struct rowset_is_gt
{
  template <typename KEY>
  static inline int test (KEY a, KEY b)
  {
    return rowset_is_lt::test (b, a);
  }
};

struct rowset_is_ge
{
  template <typename KEY>
  static inline int test (KEY a, KEY b)
  {
    return !rowset_is_lt::test (a, b);
  }
};

/******************************************************************************
 * the types
 ******************************************************************************/

template <typename CELL, bool HAS_ORDER, int NUMBER_RANK = 0>
struct rowset_type_fixed
{
  typedef CELL cell;
  static constexpr bool is_fixed = true;
  static constexpr bool has_order = HAS_ORDER;
  static constexpr int number_rank = NUMBER_RANK;
  static constexpr uint16_t elem_size = sizeof (CELL);
};

/* a type whose cells are slices, numbers or DB_VALUEs */
struct rowset_type_other
{
  typedef void cell;
  static constexpr bool is_fixed = false;
  static constexpr bool has_order = false;
  static constexpr int number_rank = 0;
  static constexpr uint16_t elem_size = 0;
};

template <int TYPE>
struct rowset_type : rowset_type_other
{
};

/* a column of NULLs: no data */
template <>
struct rowset_type<DB_TYPE_NULL>
{
  typedef void cell;
  static constexpr bool is_fixed = true;
  static constexpr bool has_order = false;
  static constexpr int number_rank = 0;
  static constexpr uint16_t elem_size = 0;
  static inline void read (const char *, void *) {}
};

template <>
struct rowset_type<DB_TYPE_SHORT> : rowset_type_fixed<short, true, 1>
{
  static inline void read (const char *stored, short *to) { *to = OR_GET_SHORT (stored); }
  static inline int to_dbval (const short *from, DB_VALUE *to) { return db_make_short (to, *from); }
};

template <>
struct rowset_type<DB_TYPE_INTEGER> : rowset_type_fixed<int, true, 2>
{
  static inline void read (const char *stored, int *to) { *to = OR_GET_INT (stored); }
  static inline int to_dbval (const int *from, DB_VALUE *to) { return db_make_int (to, *from); }
};

template <>
struct rowset_type<DB_TYPE_BIGINT> : rowset_type_fixed<DB_BIGINT, true, 3>
{
  static inline void read (const char *stored, DB_BIGINT *to) { OR_GET_BIGINT (stored, to); }
  static inline int to_dbval (const DB_BIGINT *from, DB_VALUE *to) { return db_make_bigint (to, *from); }
};

template <>
struct rowset_type<DB_TYPE_FLOAT> : rowset_type_fixed<float, true, 4>
{
  static inline void read (const char *stored, float *to) { OR_GET_FLOAT (stored, to); }
  static inline int to_dbval (const float *from, DB_VALUE *to) { return db_make_float (to, *from); }
};

template <>
struct rowset_type<DB_TYPE_DOUBLE> : rowset_type_fixed<double, true, 5>
{
  static inline void read (const char *stored, double *to) { OR_GET_DOUBLE (stored, to); }
  static inline int to_dbval (const double *from, DB_VALUE *to) { return db_make_double (to, *from); }
};

template <>
struct rowset_type<DB_TYPE_DATE> : rowset_type_fixed<DB_DATE, true>
{
  static inline void read (const char *stored, DB_DATE *to) { OR_GET_DATE (stored, to); }
  static inline int to_dbval (const DB_DATE *from, DB_VALUE *to) { return db_value_put_encoded_date (to, from); }
};

template <>
struct rowset_type<DB_TYPE_TIME> : rowset_type_fixed<DB_TIME, true>
{
  static inline void read (const char *stored, DB_TIME *to) { OR_GET_TIME (stored, to); }
  static inline int to_dbval (const DB_TIME *from, DB_VALUE *to) { return db_value_put_encoded_time (to, from); }
};

template <>
struct rowset_type<DB_TYPE_TIMESTAMP> : rowset_type_fixed<DB_UTIME, true>
{
  static inline void read (const char *stored, DB_UTIME *to) { OR_GET_UTIME (stored, to); }
  static inline int to_dbval (const DB_UTIME *from, DB_VALUE *to) { return db_make_timestamp (to, *from); }
};

template <>
struct rowset_type<DB_TYPE_TIMESTAMPLTZ> : rowset_type_fixed<DB_UTIME, true>
{
  static inline void read (const char *stored, DB_UTIME *to) { OR_GET_UTIME (stored, to); }
  static inline int to_dbval (const DB_UTIME *from, DB_VALUE *to) { return db_make_timestampltz (to, *from); }
};

template <>
struct rowset_type<DB_TYPE_TIMESTAMPTZ> : rowset_type_fixed<DB_TIMESTAMPTZ, true>
{
  static inline void read (const char *stored, DB_TIMESTAMPTZ *to) { OR_GET_TIMESTAMPTZ (stored, to); }
  static inline int to_dbval (const DB_TIMESTAMPTZ *from, DB_VALUE *to) { return db_make_timestamptz (to, from); }
};

template <>
struct rowset_type<DB_TYPE_DATETIME> : rowset_type_fixed<DB_DATETIME, true>
{
  static inline void read (const char *stored, DB_DATETIME *to) { OR_GET_DATETIME (stored, to); }
  static inline int to_dbval (const DB_DATETIME *from, DB_VALUE *to) { return db_make_datetime (to, from); }
};

template <>
struct rowset_type<DB_TYPE_DATETIMELTZ> : rowset_type_fixed<DB_DATETIME, true>
{
  static inline void read (const char *stored, DB_DATETIME *to) { OR_GET_DATETIME (stored, to); }
  static inline int to_dbval (const DB_DATETIME *from, DB_VALUE *to) { return db_make_datetimeltz (to, from); }
};

template <>
struct rowset_type<DB_TYPE_DATETIMETZ> : rowset_type_fixed<DB_DATETIMETZ, true>
{
  static inline void read (const char *stored, DB_DATETIMETZ *to) { OR_GET_DATETIMETZ (stored, to); }
  static inline int to_dbval (const DB_DATETIMETZ *from, DB_VALUE *to) { return db_make_datetimetz (to, from); }
};

template <>
struct rowset_type<DB_TYPE_MONETARY> : rowset_type_fixed<DB_MONETARY, false>
{
  static inline void read (const char *stored, DB_MONETARY *to) { OR_GET_MONETARY (stored, to); }
  static inline int to_dbval (const DB_MONETARY *from, DB_VALUE *to) { return db_make_monetary (to, from->type, from->amount); }
};

template <>
struct rowset_type<DB_TYPE_OID> : rowset_type_fixed<OID, false>
{
  static inline void read (const char *stored, OID *to) { OR_GET_OID (stored, to); }
  static inline int to_dbval (const OID *from, DB_VALUE *to) { return db_make_oid (to, from); }
};

/* the number of the element; its text is that of the domain, so rowset_enum_dbval () makes the DB_VALUE */
template <>
struct rowset_type<DB_TYPE_ENUMERATION> : rowset_type_fixed<unsigned short, false>
{
  static inline void read (const char *stored, unsigned short *to) { *to = (unsigned short) OR_GET_SHORT (stored); }
};

/* a number of FROM is one of TO by a conversion of C that cannot fail */
template <typename FROM, typename TO>
static constexpr bool
rowset_type_widens ()
{
  return FROM::number_rank != 0 && FROM::number_rank < TO::number_rank;
}

/* f (rowset_type<type_id> ()) */
template <typename F>
static inline auto
rowset_visit_type (int type_id, F f)
{
  switch (type_id)
    {
    case DB_TYPE_NULL:
      return f (rowset_type<DB_TYPE_NULL> ());
    case DB_TYPE_SHORT:
      return f (rowset_type<DB_TYPE_SHORT> ());
    case DB_TYPE_INTEGER:
      return f (rowset_type<DB_TYPE_INTEGER> ());
    case DB_TYPE_BIGINT:
      return f (rowset_type<DB_TYPE_BIGINT> ());
    case DB_TYPE_FLOAT:
      return f (rowset_type<DB_TYPE_FLOAT> ());
    case DB_TYPE_DOUBLE:
      return f (rowset_type<DB_TYPE_DOUBLE> ());
    case DB_TYPE_DATE:
      return f (rowset_type<DB_TYPE_DATE> ());
    case DB_TYPE_TIME:
      return f (rowset_type<DB_TYPE_TIME> ());
    case DB_TYPE_TIMESTAMP:
      return f (rowset_type<DB_TYPE_TIMESTAMP> ());
    case DB_TYPE_TIMESTAMPLTZ:
      return f (rowset_type<DB_TYPE_TIMESTAMPLTZ> ());
    case DB_TYPE_TIMESTAMPTZ:
      return f (rowset_type<DB_TYPE_TIMESTAMPTZ> ());
    case DB_TYPE_DATETIME:
      return f (rowset_type<DB_TYPE_DATETIME> ());
    case DB_TYPE_DATETIMELTZ:
      return f (rowset_type<DB_TYPE_DATETIMELTZ> ());
    case DB_TYPE_DATETIMETZ:
      return f (rowset_type<DB_TYPE_DATETIMETZ> ());
    case DB_TYPE_MONETARY:
      return f (rowset_type<DB_TYPE_MONETARY> ());
    case DB_TYPE_OID:
      return f (rowset_type<DB_TYPE_OID> ());
    case DB_TYPE_ENUMERATION:
      return f (rowset_type<DB_TYPE_ENUMERATION> ());
    default:
      return f (rowset_type_other ());
    }
}

/* number_rank of a type that is known only at run time */
static inline int
rowset_type_rank (int type_id)
{
  return rowset_visit_type (type_id, [] (auto type) { return decltype (type)::number_rank; });
}

/* *INDENT-ON* */

#endif /* _ROWSET_TYPE_H_ */
