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
 * object_domain_convert.h - the value converters (object_domain_convert.cpp) and what the casts of object_domain.c
 *                           share with them. Include only from the conversion code and the domain rules.
 */

#ifndef _OBJECT_DOMAIN_CONVERT_H_
#define _OBJECT_DOMAIN_CONVERT_H_

#include <math.h>
#include <type_traits>

#include "db_date_status.h"
#include "dbtype.h"
#include "numeric_opfunc.h"	/* DB_DATA_STATUS */
#include "object_domain.h"
#include "object_primitive.h"	/* struct pr_type, which TP_DOMAIN_TYPE reads */
#include "object_representation.h"	/* db_string_put_cs_and_collation */
#include "system_parameter.h"

/* The conversion a caller asks for: a cast's, an implicit coercion's, a comparison's or an arithmetic operand's */
enum DOMAIN_CONVERT_MODE
{
  DOMAIN_CONVERT_ASSIGN,	/* a cast or an assignment (tp_value_cast) */
  DOMAIN_CONVERT_IMPLICIT,	/* tp_value_coerce: ASSIGN, but for the pairs implicit coercion refuses and for
				 * collections, whose elements coerce implicitly */
  DOMAIN_CONVERT_COMPARE,	/* the coercion a comparison makes: strict */
  DOMAIN_CONVERT_OPERAND	/* the coercion an arithmetic operand takes: strict */
};

/* TP_IS_DATETIME_TYPE and TP_IMPLICIT_COERCION_NOT_ALLOWED (tp_implicit_coercion_not_allowed): object_domain.h */

/*
 * TP_COMPARE_COERCION
 *    Which operand tp_value_compare_with_error coerces before comparing two values of different types.
 *    The rule is shared with the server domain resolver so that one copy of it exists.
 */
typedef enum tp_compare_coercion
{
  TP_COMPARE_COERCE_NONE,	/* comparable as they are */
  TP_COMPARE_COERCE_TO_DOUBLE,	/* character vs number: the character operand first, then the other, to DOUBLE */
  TP_COMPARE_COERCE_FIRST_TO_DATE,	/* character first operand to the date/time type of the second */
  TP_COMPARE_COERCE_SECOND_TO_DATE,	/* character second operand to the date/time type of the first */
  TP_COMPARE_COERCE_SECOND_TO_FIRST,	/* second operand to the more general type of the first */
  TP_COMPARE_COERCE_FIRST_TO_SECOND	/* first operand to the type of the second */
} TP_COMPARE_COERCION;
TP_COMPARE_COERCION tp_value_compare_common_domain (DB_TYPE type1, DB_TYPE type2);

TP_VALUE_CONVERTER tp_value_find_converter (DB_TYPE src_type, const TP_DOMAIN * desired_domain,
					    DOMAIN_CONVERT_MODE mode);
TP_VALUE_CONVERTER tp_value_numeric_fit_converter (void);

/*
 * tp_value_convert () - run a converter the caller found before its rows
 *   return: the converter's status; a date or time conversion that failed with an error is DOMAIN_INCOMPATIBLE:
 *	     only a cast (tp_value_cast_internal) publishes that error. DOMAIN_TRUNCATED comes back as it is: the
 *	     acceptance of a truncation (TP_FORCE_COERCION, allow_truncated_string) is the cast's, so a caller here
 *	     refuses it like any other status but DOMAIN_COMPATIBLE (tp_domain_status_er_set: ER_IT_DATA_OVERFLOW)
 *   converter(in): not NULL
 *   target(in): the domain result takes
 *   result(out): a value that holds nothing (a fresh DB_VALUE, or one the caller cleared): it is initialized to the
 *		  target domain here, not cleared; it is not source
 *
 * Inline: the rows of a resolved conversion call it for every value.
 */
inline TP_DOMAIN_STATUS
tp_value_convert (TP_VALUE_CONVERTER converter, const TP_DOMAIN * target, const DB_VALUE * source, DB_VALUE * result)
{
  db_value_domain_init (result, TP_DOMAIN_TYPE (target), target->precision, target->scale);
  if (TP_IS_CHAR_TYPE (TP_DOMAIN_TYPE (target)))
    {
      db_string_put_cs_and_collation (result, TP_DOMAIN_CODESET (target), TP_DOMAIN_COLLATION (target));
    }
  date_conversion_error error;
  const TP_DOMAIN_STATUS status = converter (source, result, target, &error);
  return status == DOMAIN_ERROR && error.code != NO_ERROR ? DOMAIN_INCOMPATIBLE : status;
}

/* ENUM -> its name -> DOUBLE, ASSIGN: the ENUM operand of ENUM + string without plus_as_concat */
TP_VALUE_CONVERTER domain_enumeration_name_converter (void);

/* INDEX_PREFIX's prefix of a CHAR -> VARCHAR of its bytes, the column of INDEX_PREFIX (until CBRD-27694) */
TP_VALUE_CONVERTER domain_char_prefix_converter (void);

/* The IGNORE_TRAILING_SPACE value the first conversion of the process saw: the casts and the converters keep it.
 * Inline: a cast takes the snapshot at every value. */
inline bool
tp_conversion_ignore_trailing_space ()
{
  static bool value = prm_get_bool_value (PRM_ID_IGNORE_TRAILING_SPACE);
  return value;
}

/* shared by the casts of object_domain.c and the converters */
bool tp_json_unwrap_scalar (const DB_VALUE * src, bool bool_as_string, DB_VALUE * scalar);

bool tp_json_scalar_to_number (const DB_VALUE * scalar, DB_VALUE * number);
bool tp_string_is_discrete_number (const DB_VALUE * src, DB_BIGINT * num_value);
/* *INDENT-OFF* */
template <typename T>
int tp_string_to_real (const DB_VALUE *src, T *num_value, DB_DATA_STATUS *data_stat);
/* *INDENT-ON* */

int tp_atobi (const DB_VALUE * src, DB_BIGINT * num_value, DB_DATA_STATUS * data_stat);
char *tp_ltoa (DB_BIGINT value, char *string, int radix);
void format_floating_point (char *new_string, char *rve, int ndigits, int decpt, int sign);
int bfmt_print (int bfmt, const DB_VALUE * the_db_bit, char *string, int max_size);
char *tp_ftoa_buffer (const DB_VALUE * src, DB_VALUE * result);
char *tp_dtoa_buffer (const DB_VALUE * src, DB_VALUE * result);
void tp_ftoa_varchar (const DB_VALUE * src, DB_VALUE * result);
void tp_dtoa_varchar (const DB_VALUE * src, DB_VALUE * result);

/* *INDENT-OFF* */
/* Whether a floating point value is out of the INTEGER range. A value above DB_INT32_MAX overflows even when it would
 * round down into the range, as it does for SMALLINT and NUMERIC: the conversions narrow ROUND (value), so the bound is
 * DB_INT32_MAX itself. It is exact in double (in float it rounds up to 2^31, which would let 2^31 through), and the
 * range is tested from the inside so that a NaN, which fails every comparison, is an overflow too. */
inline bool
tp_double_int_overflow (double number)
{
  return ! (number >= DB_INT32_MIN && number <= DB_INT32_MAX);
}

template <DB_TYPE DST, typename T>
inline bool
tp_numeric_overflow (T number)
{
  if constexpr (DST == DB_TYPE_SHORT)
    {
      /* The SHORT limits are exact in float and double; the range is tested from the inside so that a NaN, which
       * fails every comparison, is an overflow, as it is for INTEGER and BIGINT below. */
      if constexpr (std::is_floating_point<T>::value)
	{
	  return ! (number >= DB_INT16_MIN && number <= DB_INT16_MAX);
	}
      return OR_CHECK_SHORT_OVERFLOW (number);
    }
  else if constexpr (DST == DB_TYPE_INTEGER)
    {
      if constexpr (std::is_floating_point<T>::value)
	{
	  return tp_double_int_overflow (number);
	}
      return OR_CHECK_INT_OVERFLOW (number);
    }
  else if constexpr (DST == DB_TYPE_BIGINT)
    {
      /* DB_BIGINT_MAX is representable in neither float nor double, so comparing a floating point value against it
       * compares against 2^63 and lets that value through. The _FROM_FP form compares against 2^63 itself. */
      if constexpr (std::is_floating_point<T>::value)
	{
	  return OR_CHECK_BIGINT_OVERFLOW_FROM_FP (number);
	}
      return OR_CHECK_BIGINT_OVERFLOW (number);
    }
  else if constexpr (DST == DB_TYPE_FLOAT)
    {
      /* A DOUBLE or MONETARY overflows only when it rounds to infinity as a float, as a string read by strtof (), a
       * NUMERIC and loaddb do: a value just above FLT_MAX rounds to it. */
      if constexpr (std::is_same<T, double>::value)
	{
	  return isinf ((float) number);
	}
      return OR_CHECK_FLOAT_OVERFLOW (number);
    }
  else
    {
      static_assert (DST == DB_TYPE_DOUBLE || DST == DB_TYPE_MONETARY, "missing numeric range check");
      return false;
    }
}

/*
 * tp_assign_number () - a number as one of another type, as a cast or an assignment (DOMAIN_CONVERT_ASSIGN) makes it
 *   return: false when it is out of the range of the type
 *   DST: SHORT, INTEGER, BIGINT, FLOAT or DOUBLE
 *
 * The core of the converters between these types, for a DB_VALUE and for a batch (rowset_fn_cast.c). A MONETARY is its amount.
 */
template <DB_TYPE DST, typename FROM, typename TO>
inline bool
tp_assign_number (FROM number, TO *to)
{
  if constexpr (DST == DB_TYPE_SHORT || DST == DB_TYPE_INTEGER || DST == DB_TYPE_BIGINT)
    {
      if (tp_numeric_overflow<DST> (number))
	{
	  return false;
	}
      if constexpr (std::is_floating_point<FROM>::value)
	{
	  TO integral = static_cast<TO> (number > 0 ? number + .5 : number - .5);
	  /* Preserve the legacy assignment overflow checks, including AIX's saturating casts. */
	  if constexpr (DST == DB_TYPE_BIGINT || (DST == DB_TYPE_INTEGER && std::is_same<FROM, float>::value))
	    {
#if defined (AIX)
	      if (number == static_cast<FROM> (DST == DB_TYPE_BIGINT ? DB_BIGINT_MAX : DB_INT32_MAX))
		{
		  integral = static_cast<TO> (DST == DB_TYPE_BIGINT ? DB_BIGINT_MIN : DB_INT32_MIN);
		}
#endif
	      if (OR_CHECK_ASSIGN_OVERFLOW (integral, number))
		{
		  return false;
		}
	    }
	  *to = integral;
	  return true;
	}
    }
  else if constexpr (DST == DB_TYPE_FLOAT && std::is_same<FROM, double>::value)
    {
      if (tp_numeric_overflow<DST> (number))
	{
	  return false;
	}
    }
  *to = static_cast<TO> (number);
  return true;
}
/* *INDENT-ON* */

#endif /* _OBJECT_DOMAIN_CONVERT_H_ */
