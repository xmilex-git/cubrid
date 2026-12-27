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
 * exec_key_values.hpp - values of every type that a join or a GROUP BY can have as a key, for tests over all pairs of domains
 *
 * key_domains (): the domains. key_values (domain, seed, random_cnt): the values of one, NULL not among them: the limits of the type, values that
 * are equal in another domain or with other bytes (1.0 and 1.00, "a" and "a  ", -0.0, NaN), and random ones out of a small range, so that
 * two lists have equal values. Most are made from a text by tp_value_coerce (), one that does not fit the domain is left out.
 * row_path_key: what the hash join of the row path makes of a pair of domains.
 */

#ifndef _EXEC_KEY_VALUES_HPP_
#define _EXEC_KEY_VALUES_HPP_

#include "gtest/gtest.h"

#include <cmath>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <vector>

#include "db_date.h"
#include "db_json.hpp"
#include "dbtype.h"
#include "domain_rules.h"
#include "error_manager.h"
#include "exec_diff.hpp"
#include "language_support.h"
#include "object_domain.h"
#include "object_primitive.h"

namespace exec_test
{
  // a list of values that clears them
  class key_value_list
  {
    public:
      key_value_list () = default;
      key_value_list (key_value_list &&) = default;
      key_value_list (const key_value_list &) = delete;
      key_value_list &operator= (key_value_list &&other)
      {
	m_values.swap (other.m_values);
	return *this;
      }
      ~key_value_list ()
      {
	for (DB_VALUE &value : m_values)
	  {
	    pr_clear_value (&value);
	  }
      }
      // takes over what *value holds
      void add (DB_VALUE *value)
      {
	m_values.push_back (*value);
	db_make_null (value);
      }
      const std::vector<DB_VALUE> &get () const
      {
	return m_values;
      }

    private:
      std::vector<DB_VALUE> m_values;
  };

  inline std::vector<TP_DOMAIN *> key_domains ()
  {
    std::vector<TP_DOMAIN *> domains;
    for (DB_TYPE type :
	 {
		 DB_TYPE_SHORT, DB_TYPE_INTEGER, DB_TYPE_BIGINT, DB_TYPE_FLOAT, DB_TYPE_DOUBLE, DB_TYPE_MONETARY, DB_TYPE_DATE,
		 DB_TYPE_TIME,
		 DB_TYPE_TIMESTAMP, DB_TYPE_TIMESTAMPTZ, DB_TYPE_TIMESTAMPLTZ, DB_TYPE_DATETIME, DB_TYPE_DATETIMETZ, DB_TYPE_DATETIMELTZ,
		 DB_TYPE_JSON, DB_TYPE_OID
	 })
      {
	domains.push_back (tp_domain_resolve_default (type));
      }

    // (18, 0) and (18, 18): the most that 64 bits take; (38, 0) and (38, 38): 128 bits; an INT with (9, 8) needs 18 digits, with (10, 9) 19
    const int numerics[][2] = { { 1, 0 }, { 5, 2 }, { 9, 8 }, { 10, 0 }, { 10, 2 }, { 10, 9 }, { 15, 2 }, { 18, 0 }, { 18, 4 }, { 18, 18 }, { 19, 0 },
      { 20, 4 }, { 38, 0 }, { 38, 10 }, { 38, 30 }, { 38, 38 }
    };
    for (const int (&n)[2] : numerics)
      {
	domains.push_back (tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, n[0], n[1], nullptr, 0));
      }
    // without a precision: each value has its own scale
    for (int precision :
	 {
		 TP_FLOATING_PRECISION_VALUE, DB_DEFAULT_NUMERIC_PRECISION
	 })
      {
	domains.push_back (tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, precision, 0, nullptr, 0));
      }

    for (int collation :
	 {
		 LANG_COLL_ISO_BINARY, LANG_COLL_UTF8_BINARY, LANG_COLL_UTF8_EN_CI
	 })
      {
	domains.push_back (tp_domain_resolve (DB_TYPE_CHAR, nullptr, 8, 0, nullptr, collation));
	domains.push_back (tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 8, 0, nullptr, collation));
	domains.push_back (tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 4000, 0, nullptr, collation));
      }
    for (int bits :
	 {
		 1, 8, 12, 32
	 })
      {
	domains.push_back (tp_domain_resolve (DB_TYPE_BIT, nullptr, bits, 0, nullptr, 0));
	domains.push_back (tp_domain_resolve (DB_TYPE_VARBIT, nullptr, bits, 0, nullptr, 0));
      }
    static TP_DOMAIN *const colors = [] ()
    {
      TP_DOMAIN *made = tp_domain_new (DB_TYPE_ENUMERATION);
      DB_ENUMERATION names = { (DB_ENUM_ELEMENT *) malloc (3 * sizeof (DB_ENUM_ELEMENT)), LANG_COLL_UTF8_BINARY, 3 };
      const char *const texts[] = { "a", "1", "ab" };
      for (int i = 0; i < 3; i++)
	{
	  DB_SET_ENUM_ELEM_SHORT (&names.elements[i], (unsigned short) (i + 1));
	  char *const text = (char *) malloc (strlen (texts[i]) + 1);
	  strcpy (text, texts[i]);
	  DB_SET_ENUM_ELEM_STRING (&names.elements[i], text);
	  DB_SET_ENUM_ELEM_STRING_SIZE (&names.elements[i], (int) strlen (text));
	  DB_SET_ENUM_ELEM_CODESET (&names.elements[i], INTL_CODESET_UTF8);
	}
      made->enumeration = names;
      made->codeset = INTL_CODESET_UTF8;
      made->collation_id = LANG_COLL_UTF8_BINARY;
      return tp_domain_cache (made);
    }
    ();
    domains.push_back (colors);
    return domains;
  }

  // the type of a domain as a column definition says it; "" for one that no column of the table has: a NUMERIC without a
  // precision, an object
  inline std::string key_domain_sql (const TP_DOMAIN *domain)
  {
    const DB_TYPE type = TP_DOMAIN_TYPE (domain);
    const std::string precision = std::to_string (domain->precision);
    switch (type)
      {
      case DB_TYPE_NUMERIC:
	return domain->precision < 1
	       || domain->precision > DB_MAX_FIXED_NUMERIC_PRECISION ? "" : "numeric(" + precision + "," + std::to_string (
		       domain->scale) + ")";
      case DB_TYPE_CHAR:
      case DB_TYPE_VARCHAR:
	return (type == DB_TYPE_CHAR ? "char(" : "varchar(") + precision + ") collate " + lang_get_collation_name (
		       domain->collation_id);
      case DB_TYPE_OID:
	return "";
      case DB_TYPE_ENUMERATION:
	return "enum ('a', '1', 'ab') collate utf8_bin";
      case DB_TYPE_BIT:
	return "bit(" + precision + ")";
      case DB_TYPE_VARBIT:
	return "bit varying(" + precision + ")";
      case DB_TYPE_TIMESTAMPTZ:
	return "timestamp with time zone";
      case DB_TYPE_TIMESTAMPLTZ:
	return "timestamp with local time zone";
      case DB_TYPE_DATETIMETZ:
	return "datetime with time zone";
      case DB_TYPE_DATETIMELTZ:
	return "datetime with local time zone";
      default:
	return pr_type_name (type);
      }
  }

  // whether SQL lets a column of one domain be compared with a column of the other; it needs the table of key_domain_table ()
  inline bool sql_compares (size_t p, size_t q)
  {
    const std::string sql = "select 1 from key_domain a, key_domain b where a.c" + std::to_string (
				    p) + " = b.c" + std::to_string (q);
    DB_SESSION *session = db_open_buffer (sql.c_str ());
    const bool is_accepted = session != nullptr && db_compile_statement (session) > 0;
    if (session != nullptr)
      {
	db_close_session (session);
      }
    er_clear ();
    return is_accepted;
  }

  inline void key_domain_table (const std::vector<TP_DOMAIN *> &domains)
  {
    std::string sql;
    for (size_t i = 0; i < domains.size (); i++)
      {
	const std::string type = key_domain_sql (domains[i]);
	sql += type.empty () ? "" : (sql.empty () ? "c" : ", c") + std::to_string (i) + " " + type;
      }
    ASSERT_EQ (run_sql ("drop table if exists key_domain").error, NO_ERROR);
    const sql_result made = run_sql (("create table key_domain (" + sql + ")").c_str ());
    ASSERT_EQ (made.error, NO_ERROR) << db_error_string (3);
  }

  inline void add_from (key_value_list &list, const DB_VALUE *from, TP_DOMAIN *domain)
  {
    DB_VALUE value;
    db_make_null (&value);
    if (tp_value_coerce (from, &value, domain) == DOMAIN_COMPATIBLE && !DB_IS_NULL (&value))
      {
	list.add (&value);
      }
    pr_clear_value (&value);
    er_clear ();
  }

  inline void add_text (key_value_list &list, const std::string &text, TP_DOMAIN *domain)
  {
    DB_VALUE from;
    db_make_varchar (&from, DB_MAX_VARCHAR_PRECISION, text.c_str (), (int) text.size (), LANG_SYS_CODESET,
		     LANG_SYS_COLLATION);
    add_from (list, &from, domain);
    pr_clear_value (&from);
  }

  // numbers as text: the limits of each type and their neighbors, powers of ten, one value with several scales
  inline std::vector<std::string> number_texts (std::mt19937 &random, int random_cnt)
  {
    std::vector<std::string> texts = { "0", "0.0", "0.00", "1", "1.0", "1.00", "1.5", "1.50", "1.500", "0.1", "0.10", "0.01", "0.001", "99.99",
				       "100", "100.00", "32767", "32768", "2147483647", "2147483648", "2147483647.00", "4294967296",
				       "9007199254740992", "9007199254740993", "9223372036854775807", "9223372036854775808",
				       "0.00000001", "0.000000000000000001", "0.00000000000000000000000000000000000001",
				       // 1 and 2 to the power of 64 more; past 128 bits, with and without a zero at the end
				       "18446744073709551617", "999999999999999999999999999999999999999", "999999999999999999999999999999999999999.0",
				       "9999999999999999999999999999999999999990", "9999999999999999999999999999999999999999"
				     };
    std::string power = "1", nines;
    for (int digits = 1; digits <= 38; digits++)
      {
	nines += "9";
	texts.push_back (nines);
	texts.push_back (power);
	texts.push_back ("0." + nines);
	power += "0";
      }
    for (int i = 0; i < random_cnt; i++)
      {
	// few whole numbers and few fractions, with 0 to 4 digits behind the point: many are equal to one of another list
	std::string fraction = std::to_string (random () % 4 * 25);
	fraction = std::string (2 - std::min<size_t> (2, fraction.size ()), '0') + fraction + "00";
	const size_t scale = random () % 5;
	texts.push_back (std::to_string (random () % 40) + (scale == 0 ? "" : "." + fraction.substr (0, scale)));
      }
    const size_t positive = texts.size ();
    for (size_t i = 0; i < positive; i++)
      {
	texts.push_back ("-" + texts[i]);
      }
    return texts;
  }

  // values that no text gives: the two zeros, NaN of two signs and fractions, infinity, the limits of the format
  inline void add_floating (key_value_list &list, DB_TYPE type)
  {
    double nan2 = std::nan ("");
    uint64_t bits;
    memcpy (&bits, &nan2, sizeof (bits));
    bits ^= ((uint64_t) 1 << 63) | 0x12345;
    memcpy (&nan2, &bits, sizeof (bits));
    for (double d :
	 {
		 0.0, -0.0, std::nan (""), nan2, std::numeric_limits<double>::infinity (), -std::numeric_limits<double>::infinity (),
		 std::numeric_limits<double>::max (), std::numeric_limits<double>::lowest (), std::numeric_limits<double>::denorm_min (),
		 (double) std::numeric_limits<float>::max (), (double) std::numeric_limits<float>::min (), 0.1, (double) 0.1f
	 })
      {
	DB_VALUE value;
	if (type == DB_TYPE_FLOAT)
	  {
	    db_make_float (&value, (float) d);
	  }
	else if (type == DB_TYPE_DOUBLE)
	  {
	    db_make_double (&value, d);
	  }
	else
	  {
	    // one amount in two currencies is one key
	    db_make_monetary (&value, DB_CURRENCY_DOLLAR, d);
	    list.add (&value);
	    db_make_monetary (&value, DB_CURRENCY_WON, d);
	  }
	list.add (&value);
      }
  }

  // moments as text; those with a zone name one instant in several zones
  inline std::vector<std::string> moment_texts (std::mt19937 &random, int random_cnt)
  {
    std::vector<std::string> texts = { "0001-01-01", "1970-01-01 00:00:01", "2038-01-19 03:14:07", "9999-12-31 23:59:59.999", "2026-12-28",
				       "2026-12-28 00:00:00.000", "2026-12-28 09:00:00 +09:00", "2026-12-28 00:00:00 +00:00",
				       "2026-12-27 19:00:00 -05:00", "2026-12-28 09:00:00 Asia/Seoul", "2026-12-28 00:00:00.001", "00:00:00",
				       "23:59:59", "09:00:00"
				     };
    for (int i = 0; i < random_cnt; i++)
      {
	char text[64];
	snprintf (text, sizeof (text), "2026-12-%02d %02d:00:00.%03d", 1 + (int) (random () % 3), (int) (random () % 3),
		  (int) (random () % 2));
	texts.push_back (text);
	snprintf (text, sizeof (text), "%02d:00:%02d", (int) (random () % 3), (int) (random () % 3));
	texts.push_back (text);
      }
    return texts;
  }

  // strings: trailing spaces, letters of one weight, NUL, the empty string, lengths around the borders of a hash (4, 8, 16) and of a length byte
  inline std::vector<std::string> string_texts (std::mt19937 &random, int random_cnt)
  {
    std::vector<std::string> texts = { "", " ", "   ", "a", "a ", "a   ", "A", "ab", "aB", "a b", "1", "1.0", "\xc3\xa9", "\xc3\x89", std::string (1, '\0'),
				       std::string ("a\0", 2), std::string ("a\0b", 3)
				     };
    for (size_t length :
	 {
		 3, 4, 5, 7, 8, 9, 15, 16, 17, 127, 128, 255, 256, 257, 3999
	 })
      {
	texts.push_back (std::string (length, 'x'));
	texts.push_back (std::string (length - 1, 'x') + "y");
	texts.push_back ("y" + std::string (length - 1, 'x'));
      }
    for (int i = 0; i < random_cnt; i++)
      {
	std::string text;
	for (int left = (int) (random () % 5); left > 0; left--)
	  {
	    text += "aAb "[random () % 4];
	  }
	texts.push_back (text);
      }
    return texts;
  }

  inline void add_bits (key_value_list &list, const TP_DOMAIN *domain, std::mt19937 &random, int random_cnt)
  {
    const int most = domain->precision;
    // the first bit alone in as many bits as each other domain has: equal to its value of i == 2
    const int widths[] = { 1, 8, 12, 32 };
    for (int i = 0; i < 8 + random_cnt; i++)
      {
	// of a VARBIT any number of bits: B'1' and B'10' have the same byte
	const int bits = TP_DOMAIN_TYPE (domain) == DB_TYPE_BIT
			 || i < 4 ? most : i < 8 ? MIN (widths[i - 4], most) : 1 + (int) (random () % (unsigned) most);
	char bytes[8] = { 0 };
	for (int b = 0; b < bits; b++)
	  {
	    const bool is_set = i == 0 ? false : i == 1 ? true : i == 2 || (i >= 4
				&& i < 8) ? b == 0 : i == 3 ? b == bits - 1 : random () % 4 == 0;
	    bytes[b / 8] |= (char) (is_set ? 0x80 >> (b % 8) : 0);
	  }
	DB_VALUE from, value;
	if (TP_DOMAIN_TYPE (domain) == DB_TYPE_BIT)
	  {
	    db_make_bit (&from, most, bytes, bits);
	  }
	else
	  {
	    db_make_varbit (&from, most, bytes, bits);
	  }
	EXPECT_EQ (pr_clone_value (&from, &value), NO_ERROR);
	list.add (&value);
      }
  }

  inline key_value_list key_values (TP_DOMAIN *domain, unsigned seed, int random_cnt)
  {
    std::mt19937 random (seed);
    key_value_list list;
    const DB_TYPE type = TP_DOMAIN_TYPE (domain);

    switch (type)
      {
      case DB_TYPE_FLOAT:
      case DB_TYPE_DOUBLE:
      case DB_TYPE_MONETARY:
	add_floating (list, type);
      /* FALLTHRU */
      case DB_TYPE_SHORT:
      case DB_TYPE_INTEGER:
      case DB_TYPE_BIGINT:
      case DB_TYPE_NUMERIC:
	for (const std::string &text : number_texts (random, random_cnt))
	  {
	    add_text (list, text, domain);
	  }
	break;
      case DB_TYPE_CHAR:
      case DB_TYPE_VARCHAR:
	for (const std::string &text : string_texts (random, random_cnt))
	  {
	    add_text (list, text, domain);
	  }
	// SQL compares a string with a moment: some that are one
	for (const std::string &text : moment_texts (random, random_cnt))
	  {
	    add_text (list, text, domain);
	  }
	add_text (list, "12/28/26", domain);
	add_text (list, "09:00:00", domain);
	break;
      case DB_TYPE_BIT:
      case DB_TYPE_VARBIT:
	add_bits (list, domain, random, random_cnt);
	break;
      case DB_TYPE_JSON:
	for (const char *text :
	     {
		     "1", "1.0", "1.5", "0", "-0.0", "100", "\"1\"", "\"a\"", "\"ab\"", "\"\"", "true", "false", "[]", "[1, 2]", "[1.0, 2]",
		     "[2, 1]", "{}",
		     "{\"a\": 1, \"b\": 2}", "{\"b\": 2, \"a\": 1}", "{\"a\": 1}", "9223372036854775807", "\"2026-12-28\""
	     })
	  {
	    DB_VALUE value;
	    EXPECT_EQ (db_json_val_from_str (text, (int) strlen (text), &value), NO_ERROR) << text;
	    list.add (&value);
	  }
	break;
      case DB_TYPE_OID:
	for (int i = 0; i < 4 + random_cnt; i++)
	  {
	    const OID oid = { (int) (random () % 3), (short) (random () % 3), (short) (random () % 2) };
	    DB_VALUE value;
	    db_make_oid (&value, &oid);
	    list.add (&value);
	  }
	break;
      case DB_TYPE_ENUMERATION:
	for (int i = 1; i <= DOM_GET_ENUM_ELEMS_COUNT (domain); i++)
	  {
	    const DB_ENUM_ELEMENT *const element = &DOM_GET_ENUM_ELEM (domain, i);
	    DB_VALUE peek, value;
	    db_make_enumeration (&peek, (unsigned short) i, DB_GET_ENUM_ELEM_STRING (element),
				 DB_GET_ENUM_ELEM_STRING_SIZE (element),
				 TP_DOMAIN_CODESET (domain), TP_DOMAIN_COLLATION (domain));
	    EXPECT_EQ (pr_clone_value (&peek, &value), NO_ERROR);
	    list.add (&value);
	  }
	break;
      case DB_TYPE_TIMESTAMP:
      case DB_TYPE_TIMESTAMPLTZ:
      case DB_TYPE_TIMESTAMPTZ:
	// SQL compares an integer with a timestamp, by its seconds
	for (DB_TIMESTAMP seconds :
	     {
		     1, 100, 32767, 2147483647
	     })
	  {
	    DB_VALUE from;
	    db_make_timestamp (&from, seconds);
	    add_from (list, &from, domain);
	  }
      /* FALLTHRU */
      default:
	for (const std::string &text : moment_texts (random, random_cnt))
	  {
	    add_text (list, text, domain);
	  }
	break;
      }
    EXPECT_FALSE (list.get ().empty ()) << domain_text (domain);
    return list;
  }

  // the key of a pair of domains as the hash join of the row path has it
  class row_path_key
  {
    public:
      row_path_key (const TP_DOMAIN *probe, const TP_DOMAIN *build)
      {
	const TP_DOMAIN *common;
	m_domain[0] = probe;
	m_domain[1] = build;
	m_is_accepted = domain_hashable_resolve (probe, build, &common);
	if (m_is_accepted)
	  {
	    EXPECT_EQ (domain_decide_hash_join_key (probe, build, &m_common, m_conv_kind, &m_compare), NO_ERROR);
	  }
	er_clear ();
      }
      bool is_accepted () const
      {
	return m_is_accepted;
      }
      const DOMAIN_COMPARE *compare () const
      {
	return &m_compare;
      }
      // whether the join converts a side before it hashes
      bool converts (int side) const
      {
	return m_conv_kind[side] != DOMAIN_HASH_KEY_AS_IS;
      }
      // the domain of the values that it hashes
      const TP_DOMAIN *domain (int side) const
      {
	return converts (side) ? m_common : m_domain[side];
      }
      // whether the join finds the two values equal; a value that the common domain does not take equals none
      bool equal (const DB_VALUE *probe, const DB_VALUE *build) const
      {
	const DB_VALUE *sides[2] = { probe, build };
	DB_VALUE converted[2];
	bool is_good = true;
	for (int i = 0; i < 2; i++)
	  {
	    db_make_null (&converted[i]);
	    if (m_conv_kind[i] != DOMAIN_HASH_KEY_AS_IS)
	      {
		is_good = is_good && tp_value_coerce (sides[i], &converted[i], const_cast<TP_DOMAIN *> (m_common)) == DOMAIN_COMPATIBLE;
		sides[i] = &converted[i];
	      }
	  }
	const bool is_equal = is_good && domain_compare_values (&m_compare, sides[0], sides[1], 0, nullptr) == DB_EQ;
	pr_clear_value (&converted[0]);
	pr_clear_value (&converted[1]);
	er_clear ();
	return is_equal;
      }

    private:
      bool m_is_accepted;
      const TP_DOMAIN *m_domain[2];
      const TP_DOMAIN *m_common = nullptr;
      int m_conv_kind[2] = { DOMAIN_HASH_KEY_AS_IS, DOMAIN_HASH_KEY_AS_IS };
      DOMAIN_COMPARE m_compare {};
  };
}

#endif /* _EXEC_KEY_VALUES_HPP_ */
