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
 * test_exec_collation.cpp - what a collation compares equal hashes alike and has one sort key (CBRD-28989)
 *
 * The operators of the executor compare strings with the collation's fastcmp and hash them with its mht2str, and a sort
 * compares lang_sort_key_put () keys where the collation has them. CollationRule holds these functions to each other
 * for every collation the process knows, the built-in ones and those of the locale library, with trailing spaces ignored
 * and counted. The strings are random sequences over a few characters at a time, so that many pairs are equal without
 * the same bytes: spaces, NULs, letters of one weight, contractions, characters of weight 0, and bytes that are no
 * valid UTF-8 or EUC-KR.
 * CollationLike: the byte matcher of LIKE answers as the collation's strmatch does, with and without an escape.
 *
 * The locale library of an install has no collation with contractions and without expansions. To test one, make a
 * library with "cubrid genlocale" from an LDML whose collation has TailoringContractions="use" and no CUBRIDExpansions,
 * and name it in the file EXEC_TEST_LOCALES points at.
 */

#include "gtest/gtest.h"

#include "exec_server_env.hpp"

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <random>
#include <string>
#include <vector>

#include "dbtype.h"
#include "error_manager.h"
#include "language_support.h"
#include "query_evaluator.h"
#include "string_opfunc.h"

using namespace exec_test;

namespace
{
  using bytes = std::string;
#define BYTES(literal) bytes (literal, sizeof (literal) - 1)

  const unsigned char *ustr (const bytes &s)
  {
    return reinterpret_cast<const unsigned char *> (s.data ());
  }

  std::string hex (const bytes &s)
  {
    std::string out;
    char two[4];
    for (unsigned char c : s)
      {
	snprintf (two, sizeof (two), "%02x", c);
	out += two;
      }
    return "x'" + out + "'";
  }

  std::vector<const LANG_COLLATION *> every_collation ()
  {
    std::vector<const LANG_COLLATION *> colls;
    for (int id = 0; id < LANG_MAX_COLLATIONS; id++)
      {
	const LANG_COLLATION *coll = lang_get_collation (id);
	// an id nothing registered answers with the default collation
	if (coll != nullptr && coll->coll.coll_id == id)
	  {
	    colls.push_back (coll);
	  }
      }
    return colls;
  }

  // the characters strings of coll are made of; malformed: bytes that are no character of the codeset among them
  std::vector<bytes> characters (const LANG_COLLATION *coll, bool malformed)
  {
    std::vector<bytes> chars = { BYTES (" "), BYTES ("\0"), BYTES ("a"), BYTES ("A"), BYTES ("b"), BYTES ("z"),
				 BYTES ("Z"), BYTES ("i"), BYTES ("I"), BYTES ("\x01"), BYTES ("-"), BYTES ("0")
			       };
    if (coll->codeset == INTL_CODESET_UTF8)
      {
	for (const char *c :
	     { "\u00e9", "e", "E", "\u0301", "\u00c9", "\u00df", "s", "\u00e6", "\u0131", "\u0130", "\u00a0", "\u3000", "\u304b",
	       "\u304c", "\u30ab", "\u3099", "\uac00", "\u200b", "\u00ad", "\U0001f600", "\u0c95", "\u1780"
	     })
	  {
	    chars.push_back (c);
	  }
	const COLL_DATA &data = coll->coll;
	for (int i = 0; i < data.count_contr; i += std::max (1, data.count_contr / 12))
	  {
	    const bytes contr (data.contr_list[i].c_buf, data.contr_list[i].size);
	    chars.push_back (contr);
	    chars.push_back (contr.substr (0, (size_t) intl_Len_utf8_char[ustr (contr)[0]]));
	  }
	if (malformed)
	  {
	    for (const bytes &c :
		 {
			 BYTES ("\x80"), BYTES ("\xa0"), BYTES ("\xe3"), BYTES ("\xe3\x81"), BYTES ("\xff")
		 })
	      {
		chars.push_back (c);
	      }
	    // a character in more bytes than it needs: the comparison of a collation with expansions goes on at a wrong
	    // byte after one (lang_strmatch_utf8_uca_w_level () steps over the same prefix by the bytes of one string)
	    if (coll->coll.uca_exp_num <= 1)
	      {
		for (const bytes &c :
		     {
			     BYTES ("\xc1"), BYTES ("\xc1\x81"), BYTES ("\xc0\x80"), BYTES ("\xf0")
		     })
		  {
		    chars.push_back (c);
		  }
	      }
	  }
      }
    else if (coll->codeset == INTL_CODESET_KSC5601_EUC)
      {
	for (const bytes &c :
	     {
		     BYTES ("\xa1\xa1"), BYTES ("\xb0\xa1"), BYTES ("\xb0\xa2"), BYTES ("\xc8\xfe"), BYTES ("\x8f\xa1\xa1")
	     })
	  {
	    chars.push_back (c);
	  }
	if (malformed)
	  {
	    for (const bytes &c :
		 {
			 BYTES ("\xa1"), BYTES ("\xb0"), BYTES ("\x8f"), BYTES ("\x8f\xa1"), BYTES ("\x80"), BYTES ("\xff")
		 })
	      {
		chars.push_back (c);
	      }
	  }
      }
    else
      {
	for (const bytes &c :
	     {
		     BYTES ("\x80"), BYTES ("\xa0"), BYTES ("\xe9"), BYTES ("\xc9"), BYTES ("\xff")
	     })
	  {
	    chars.push_back (c);
	  }
      }
    return chars;
  }

  // strings of up to 6 characters out of 4 of chars
  std::vector<bytes> similar_strings (const std::vector<bytes> &chars, std::mt19937 &rng, int count)
  {
    std::vector<bytes> few;
    for (int i = 0; i < 4; i++)
      {
	few.push_back (chars[rng () % chars.size ()]);
      }
    few.push_back (" ");
    std::vector<bytes> strings;
    for (int i = 0; i < count; i++)
      {
	bytes s;
	for (int n = (int) (rng () % 7); n > 0; n--)
	  {
	    s += few[rng () % few.size ()];
	  }
	strings.push_back (s);
      }
    return strings;
  }

  int sign (int v)
  {
    return (v > 0) - (v < 0);
  }

  bytes sort_key (const LANG_COLLATION *coll, LANG_SORT_KEY_KIND kind, bool ti, const bytes &s)
  {
    unsigned char key[256];
    const int len = lang_sort_key_put (coll, kind, ti, ustr (s), (int) s.size (), key, sizeof (key), INT_MAX, nullptr,
				       nullptr);
    EXPECT_LE (len, (int) sizeof (key));
    return bytes (reinterpret_cast<char *> (key), (size_t) len);
  }

  void check_rules (bool malformed)
  {
    int with_expansions = 0, with_contractions = 0, loaded_plain = 0, built_in = 0;
    for (const LANG_COLLATION *coll : every_collation ())
      {
	std::mt19937 rng (28989);
	const std::vector<bytes> chars = characters (coll, malformed);
	long equal = 0, equal_other_bytes = 0, bad_hash = 0, bad_key = 0;
	const LANG_SORT_KEY_KIND kinds[2] = { lang_sort_key_kind (coll, false), lang_sort_key_kind (coll, true) };

	for (int group = 0; group < 400; group++)
	  {
	    const std::vector<bytes> strings = similar_strings (chars, rng, 40);
	    std::vector<UINT64> hashes;
	    std::vector<bytes> keys[2];
	    for (const bytes &s : strings)
	      {
		hashes.push_back (coll->mht2str (coll, ustr (s), (int) s.size ()));
		for (int ti = 0; ti < 2 && kinds[ti] != LANG_SORT_KEY_NONE; ti++)
		  {
		    keys[ti].push_back (sort_key (coll, kinds[ti], ti != 0, s));
		  }
	      }
	    for (size_t i = 0; i < strings.size (); i++)
	      {
		for (size_t j = i; j < strings.size (); j++)
		  {
		    const bytes &a = strings[i], &b = strings[j];
		    for (int ti = 0; ti < 2; ti++)
		      {
			const int cmp = sign (coll->fastcmp (coll, ustr (a), (int) a.size (), ustr (b), (int) b.size (), ti != 0));
			if (a == b)
			  {
			    // what lets a comparison answer from the bytes
			    EXPECT_EQ (cmp, 0) << coll->coll.coll_name << " " << hex (a);
			  }
			if (cmp == 0)
			  {
			    equal++;
			    equal_other_bytes += a != b;
			    if (hashes[i] != hashes[j] && bad_hash++ < 3)
			      {
				ADD_FAILURE () << coll->coll.coll_name << " ti " << ti << ": " << hex (a) << " = " << hex (b)
					       << ", hashed apart";
			      }
			  }
			if (kinds[ti] == LANG_SORT_KEY_NONE)
			  {
			    continue;
			  }
			if (sign (keys[ti][i].compare (keys[ti][j])) != cmp && bad_key++ < 3)
			  {
			    ADD_FAILURE () << coll->coll.coll_name << " ti " << ti << ": " << hex (a) << " to " << hex (b) << " is "
					   << cmp << ", their keys " << hex (keys[ti][i]) << " and " << hex (keys[ti][j]);
			  }
		      }
		  }
	      }
	  }
	printf ("%-22s id %3d: %6ld equal pairs, %6ld of other bytes, hash failures %ld, key %s, key failures %ld\n",
		coll->coll.coll_name, coll->coll.coll_id, equal, equal_other_bytes, bad_hash,
		kinds[0] == LANG_SORT_KEY_NONE ? "none" : "yes", bad_key);
	EXPECT_GT (equal_other_bytes, 100) << coll->coll.coll_name << ": the strings do not test it";
	built_in += coll->built_in;
	with_expansions += !coll->built_in && coll->coll.uca_exp_num > 1;
	with_contractions += !coll->built_in && coll->coll.uca_exp_num <= 1 && coll->coll.count_contr > 0;
	loaded_plain += !coll->built_in && coll->coll.uca_exp_num <= 1 && coll->coll.count_contr == 0;
      }
    EXPECT_EQ (built_in, LANG_COLL_BUILTIN_MAX + 1);
    EXPECT_GT (loaded_plain, 0);
    if (getenv ("EXEC_TEST_LOCALES") != nullptr)
      {
	EXPECT_GT (with_contractions, 0);
      }
    else
      {
	EXPECT_GT (with_expansions, 0);
      }
  }

  int like (const bytes &src, const bytes &pattern, const bytes *escape, INTL_CODESET codeset, int coll_id)
  {
    DB_VALUE v[3];
    db_make_varchar (&v[0], DB_MAX_VARCHAR_PRECISION, src.data (), (int) src.size (), codeset, coll_id);
    db_make_varchar (&v[1], DB_MAX_VARCHAR_PRECISION, pattern.data (), (int) pattern.size (), codeset, coll_id);
    if (escape != nullptr)
      {
	db_make_varchar (&v[2], DB_MAX_VARCHAR_PRECISION, escape->data (), (int) escape->size (), codeset, coll_id);
      }
    int result = V_ERROR;
    (void) db_string_like (&v[0], &v[1], escape != nullptr ? &v[2] : nullptr, &result);
    return result;
  }
}

TEST (CollationRule, EqualStringsHashAlikeAndHaveOneKey)
{
  check_rules (false);
}

TEST (CollationRule, EqualStringsHashAlikeAndHaveOneKeyInMalformedText)
{
  check_rules (true);
}

TEST (CollationLike, TheByteMatcherAnswersAsStrmatch)
{
  const int slot = LANG_MAX_COLLATIONS - 1;
  LANG_COLLATION *const kept = lang_Collations[slot];
  int kinds = 0;

  for (const LANG_COLLATION *coll : every_collation ())
    {
      if (coll->byte_lockstep_kind == LANG_LOCKSTEP_NONE)
	{
	  continue;
	}
      kinds |= 1 << coll->byte_lockstep_kind;
      // the same collation under another id, without the byte matcher: LIKE takes its strmatch
      LANG_COLLATION plain = *coll;
      plain.coll.coll_id = slot;
      plain.byte_lockstep_kind = LANG_LOCKSTEP_NONE;
      lang_Collations[slot] = &plain;

      std::mt19937 rng (28987);
      const std::vector<bytes> chars = characters (coll, false);
      const std::vector<bytes> escapes = { "\\", "!", "a", " ", "%", "_" };
      long matched = 0, bad = 0;
      for (int group = 0; group < 400; group++)
	{
	  const std::vector<bytes> strings = similar_strings (chars, rng, 12);
	  for (int p = 0; p < 12; p++)
	    {
	      const bytes *escape = p % 3 == 0 ? nullptr : &escapes[rng () % escapes.size ()];
	      bytes pattern;
	      for (int n = (int) (rng () % 5); n > 0; n--)
		{
		  const unsigned pick = rng () % 6;
		  pattern += pick == 0 ? "%" : pick == 1 ? "_" : strings[rng () % strings.size ()].substr (0, 0);
		  if (pick == 2 && escape != nullptr)
		    {
		      pattern += *escape;
		    }
		  if (pick > 1)
		    {
		      pattern += strings[rng () % strings.size ()];
		    }
		}
	      for (const bytes &s : strings)
		{
		  const int got = like (s, pattern, escape, coll->codeset, coll->coll.coll_id);
		  const int expected = like (s, pattern, escape, coll->codeset, slot);
		  matched += expected == V_TRUE;
		  if (got != expected && bad++ < 5)
		    {
		      ADD_FAILURE () << coll->coll.coll_name << ": " << hex (s) << " like " << hex (pattern) << " escape "
				     << (escape != nullptr ? hex (*escape) : "none") << " is " << got << ", strmatch says " << expected;
		    }
		}
	    }
	}
      printf ("%-22s %ld matches, %ld failures\n", coll->coll.coll_name, matched, bad);
      EXPECT_GT (matched, 1000);
    }
  lang_Collations[slot] = kept;
  EXPECT_EQ (kinds, (1 << LANG_LOCKSTEP_UTF8) | (1 << LANG_LOCKSTEP_SB) | (1 << LANG_LOCKSTEP_BINARY));
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ("execdb", true));
  return RUN_ALL_TESTS ();
}
