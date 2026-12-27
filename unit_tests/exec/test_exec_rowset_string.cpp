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
 * test_exec_rowset_string.cpp - the batch functions for strings answer as the row path (CBRD-28989)
 *
 * StringBatch: rowset_str_compare () gives for every row, operator and pair of columns what tp_value_compare_with_error ()
 * gives for the two values, with its error where a pair does not compare: every collation, CHAR and VARCHAR, collations that
 * merge and that do not, conversions, a comparison left to the values, the maximum string, a bind value of another type;
 * with NULLs, inactive rows, constant, shared and deferred columns and rows whose slice is encoded. What the rule finds
 * equal hashes alike on both sides, as mht_valhash64 () does. rowset_str_like () answers as db_string_like ().
 * The items with _ti run the same tests with ignore_trailing_space=yes, which a process reads once.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"
#include "exec_tuple_set.hpp"

#include <functional>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "dbtype.h"
#include "domain_rules.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "internal_lob_marker.h"
#include "language_support.h"
#include "memory_hash.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "rowset_string.h"
#include "string_opfunc.h"
#include "system_parameter.h"

using namespace exec_test;

namespace
{
  const REL_OP every_op[] = { R_EQ, R_NE, R_LT, R_LE, R_GT, R_GE, R_EQ_TORDER, R_NULLSAFE_EQ };

  TP_DOMAIN *string_domain (DB_TYPE type, int coll_id, int codeset = -1)
  {
    TP_DOMAIN *dom = tp_domain_construct (type, nullptr, type == DB_TYPE_CHAR ? 12 : 1000, 0, nullptr);
    dom->codeset = (unsigned char) (codeset >= 0 ? codeset : lang_get_collation (coll_id)->codeset);
    dom->collation_id = coll_id;
    return tp_domain_cache (dom);
  }

  // a column of cap rows (or one row) in a rowset of its own, filled by make; make leaves a NULL as it is
  struct column
  {
    std::unique_ptr<rowset_buffer> buffer;
    std::vector<std::string> text;	// what the slices point at

    column (TP_DOMAIN *dom, uint32_t cnt, uint32_t cap, bool constant,
	    const std::function<void (uint32_t, DB_VALUE *)> &make)
    {
      out_shape shape = out_of ({ TP_DOMAIN_TYPE (dom) }, (uint16_t) cap);
      shape.cols[0].flags = constant ? RCOL_FLAG_CONST : 0;
      buffer.reset (new rowset_buffer (shape));
      ROWSET *rs = buffer->rs ();
      ROWSET_COL *c = rs->cols[0];
      const uint32_t cells = constant ? 1 : cnt;
      rowset_reset (rs);
      c->domain = dom;
      text.resize (cells);
      rs->cnt = (uint16_t) cnt;
      rowset_mask_fill (rs);
      for (uint32_t r = 0; r < cells; r++)
	{
	  DB_VALUE v;
	  db_make_null (&v);
	  make (r, &v);
	  c->null_bits[r / 64] &= ~ (1ULL << (r % 64));
	  if (DB_IS_NULL (&v))
	    {
	      c->null_bits[r / 64] |= 1ULL << (r % 64);
	    }
	  else if (c->fmt == RCOL_FMT_SLICE && !TP_IS_CHAR_TYPE (c->type_id))
	    {
	      text[r].resize (rowset_packed_size (&v) + 1);
	      EXPECT_EQ (rowset_pack_dbval (&v, &text[r][0], (uint32_t) text[r].size () - 1, (ROWSET_SLICE *) c->data + r),
			 NO_ERROR);
	      pr_clear_value (&v);
	    }
	  else if (c->fmt == RCOL_FMT_SLICE)
	    {
	      ROWSET_SLICE *slice = (ROWSET_SLICE *) c->data + r;
	      *slice = ROWSET_SLICE { "", 0, RCOL_SLICE_MAX };
	      if (!v.data.ch.info.is_max_string)
		{
		  text[r].assign (db_get_string (&v), (size_t) db_get_string_size (&v));
		  *slice = ROWSET_SLICE { text[r].data (), (uint32_t) text[r].size (), 0 };
		}
	      pr_clear_value (&v);
	    }
	  else if (c->fmt == RCOL_FMT_FIXED)
	    {
	      switch (TP_DOMAIN_TYPE (dom))
		{
		case DB_TYPE_INTEGER:
		  ((int *) c->data)[r] = db_get_int (&v);
		  break;
		case DB_TYPE_DOUBLE:
		  ((double *) c->data)[r] = db_get_double (&v);
		  break;
		case DB_TYPE_DATE:
		  ((DB_DATE *) c->data)[r] = *db_get_date (&v);
		  break;
		case DB_TYPE_ENUMERATION:
		  ((unsigned short *) c->data)[r] = db_get_enum_short (&v);
		  pr_clear_value (&v);
		  break;
		case DB_TYPE_OID:
		  ((OID *) c->data)[r] = *db_get_oid (&v);
		  break;
		default:
		  ADD_FAILURE () << "no such column";
		}
	    }
	  else
	    {
	      ((DB_VALUE *) c->data)[r] = v;
	    }
	}
    }

    ROWSET_COL *col ()
    {
      return buffer->rs ()->cols[0];
    }
  };

  // strings over a few characters: spaces, NULs, letters of both cases, two-byte characters, numbers and a date
  std::string text_of (std::mt19937 &rng)
  {
    static const std::string parts[] = { " ", std::string (1, '\0'), "a", "A", "b", "\u00e9", "\u00c9", "a", " ", "  " };
    static const std::string whole[] = { "1", "12", "1.5", "2026-12-27", "red", "blue", "abcdefghijkl", "ABCDEFGHIJKL" };
    if (rng () % 4 == 0)
      {
	return whole[rng () % 8];
      }
    std::string s;
    for (int n = (int) (rng () % 5); n > 0; n--)
      {
	s += parts[rng () % 10];
      }
    return s;
  }

  std::function<void (uint32_t, DB_VALUE *)> strings (TP_DOMAIN *dom, std::mt19937 &rng, bool nulls = true)
  {
    return [dom, &rng, nulls] (uint32_t, DB_VALUE *v)
    {
      if (nulls && rng () % 6 == 0)
	{
	  return;
	}
      std::string s = text_of (rng);
      if (TP_DOMAIN_CODESET (dom) != INTL_CODESET_UTF8)
	{
	  // the two-byte characters are no text of another codeset
	  for (char &c : s)
	    {
	      c = (unsigned char) c >= 0x80 ? 'e' : c;
	    }
	}
      DB_VALUE peek;
      if (TP_DOMAIN_TYPE (dom) == DB_TYPE_CHAR)
	{
	  s.resize (12, ' ');
	  db_make_char (&peek, 12, s.data (), (int) s.size (), TP_DOMAIN_CODESET (dom), TP_DOMAIN_COLLATION (dom));
	}
      else
	{
	  db_make_varchar (&peek, dom->precision, s.data (), (int) s.size (), TP_DOMAIN_CODESET (dom), TP_DOMAIN_COLLATION (dom));
	}
      ASSERT_EQ (pr_clone_value (&peek, v), NO_ERROR);
    };
  }

  // some rows of [0, cnt)
  ROWSET_MASK some_rows (uint32_t cnt, std::mt19937 &rng)
  {
    ROWSET_MASK mask {};
    for (uint32_t r = 0; r < cnt; r++)
      {
	if (rng () % 5 != 0)
	  {
	    mask.active_bits[r / 64] |= 1ULL << (r % 64);
	    mask.active_cnt++;
	  }
      }
    return mask;
  }

  uint32_t error_row;	// where the last call failed

  bool bit (const uint64_t *bits, uint32_t r)
  {
    return (bits[r / 64] >> (r % 64)) & 1;
  }

  // op read from a comparison's result, as SQL reads it: V_TRUE, V_FALSE or V_UNKNOWN
  DB_LOGICAL reads (REL_OP op, DB_VALUE_COMPARE_RESULT c, bool null_a, bool null_b)
  {
    if (op == R_NULLSAFE_EQ)
      {
	return c == DB_EQ || (null_a && null_b) ? V_TRUE : V_FALSE;
      }
    if (c == DB_UNK)
      {
	return V_UNKNOWN;
      }
    const bool is = op == R_EQ || op == R_EQ_TORDER ? c == DB_EQ : op == R_NE ? c != DB_EQ : op == R_LT ? c == DB_LT
		    : op == R_LE ? c != DB_GT : op == R_GT ? c == DB_GT : c != DB_LT;
    return is ? V_TRUE : V_FALSE;
  }

  struct tally
  {
    long yes = 0, no = 0, unknown = 0;
    int error = NO_ERROR;	// the last error a batch ended with
  };

  // every operator over the rows, against tp_value_compare_with_error () on the two values
  void check_compare (const ROWSET_STR_CMP &rule, ROWSET_COL *a, ROWSET_COL *b, const ROWSET_MASK &rows, uint32_t cnt,
		      tally &sum, int coercion = 1)
  {
    for (REL_OP op : every_op)
      {
	uint64_t is_true[ROWSET_MASK_WORDS], is_unknown[ROWSET_MASK_WORDS];
	std::memset (is_true, 0xa5, sizeof (is_true));
	std::memset (is_unknown, 0xa5, sizeof (is_unknown));
	er_clear ();
	const int error = rowset_str_compare (&rule, op, a, b, &rows, cnt, is_true, is_unknown, &error_row);
	const int set = er_errid ();
	int expected_error = NO_ERROR;
	if (cnt == 1 && rows.active_cnt == 1)
	  {
	    uint64_t one_true = 7, one_unknown = 7;
	    ASSERT_EQ (rowset_str_compare_row (&rule, op, a, b, &one_true, &one_unknown), error);
	    if (error == NO_ERROR)
	      {
		ASSERT_EQ (one_true, is_true[0]) << "op " << op;
		ASSERT_EQ (one_unknown, is_unknown[0]) << "op " << op;
	      }
	  }
	for (uint32_t r = 0; r < (cnt + 63) / 64 * 64; r++)
	  {
	    if (r >= cnt || !bit (rows.active_bits, r))
	      {
		if (error == NO_ERROR)
		  {
		    ASSERT_FALSE (bit (is_true, r) || bit (is_unknown, r)) << "row " << r << " was not asked for";
		  }
		continue;
	      }
	    DB_VALUE va, vb;
	    ASSERT_EQ (rowset_get_dbval (a->owner, a->pos, rowset_cell (a, r), &va), NO_ERROR);
	    ASSERT_EQ (rowset_get_dbval (b->owner, b->pos, rowset_cell (b, r), &vb), NO_ERROR);
	    bool can_compare = true;
	    er_clear ();
	    const DB_VALUE_COMPARE_RESULT c = tp_value_compare_with_error (&va, &vb, coercion, op == R_EQ_TORDER, &can_compare);
	    const bool null_a = DB_IS_NULL (&va), null_b = DB_IS_NULL (&vb);
	    pr_clear_value (&va);
	    pr_clear_value (&vb);
	    if (!can_compare)
	      {
		expected_error = er_errid ();
		EXPECT_EQ (error_row, r);
		break;
	      }
	    // also when a later row fails: the caller still needs the rows before it
	    const DB_LOGICAL expected = reads (op, c, null_a, null_b);
	    const DB_LOGICAL got = bit (is_true, r) ? V_TRUE : bit (is_unknown, r) ? V_UNKNOWN : V_FALSE;
	    ASSERT_FALSE (bit (is_true, r) && bit (is_unknown, r)) << r;
	    ASSERT_EQ (got, expected) << "op " << op << " row " << r;
	    (expected == V_TRUE ? sum.yes : expected == V_FALSE ? sum.no : sum.unknown)++;
	  }
	ASSERT_EQ (error, expected_error) << "op " << op;
	if (error != NO_ERROR)
	  {
	    EXPECT_EQ (set, error);
	    sum.error = error;
	  }
      }
    er_clear ();
  }

  // what the rule finds equal has one hash on both sides, that of mht_valhash64 () under the rule's collation
  void check_hash (const ROWSET_STR_CMP &rule, ROWSET_COL *a, ROWSET_COL *b, const ROWSET_MASK &rows, uint32_t cnt)
  {
    uint64_t is_true[ROWSET_MASK_WORDS], is_unknown[ROWSET_MASK_WORDS], hash[2][ROWSET_MAX_CAP];
    ROWSET_COL *cols[2] = { a, b };
    ASSERT_EQ (rowset_str_compare (&rule, R_EQ, a, b, &rows, cnt, is_true, is_unknown, &error_row), NO_ERROR);
    for (int side = 0; side < 2; side++)
      {
	ASSERT_EQ (rowset_str_hash (&rule, cols[side], &rows, cnt, hash[side], &error_row), NO_ERROR);
      }
    for (uint32_t r = 0; r < cnt; r++)
      {
	if (!bit (rows.active_bits, r))
	  {
	    continue;
	  }
	if (bit (is_true, r))
	  {
	    ASSERT_EQ (hash[0][r], hash[1][r]) << r;
	  }
	for (int side = 0; side < 2; side++)
	  {
	    DB_VALUE v;
	    ASSERT_EQ (rowset_get_dbval (cols[side]->owner, cols[side]->pos, rowset_cell (cols[side], r), &v), NO_ERROR);
	    if (!DB_IS_NULL (&v))
	      {
		db_string_put_cs_and_collation (&v, rule.coll->codeset, rule.coll->coll.coll_id);
	      }
	    ASSERT_EQ (hash[side][r], mht_valhash64 (&v)) << r;
	    pr_clear_value (&v);
	  }
      }
  }

  DOMAIN_COMPARE decide (TP_DOMAIN *a, TP_DOMAIN *b)
  {
    const TP_DOMAIN *const pair[2] = { a, b };
    DOMAIN_COMPARE compare;
    bool by_type;
    EXPECT_EQ (domain_decide_comparison (pair, &compare, &by_type), NO_ERROR);
    return compare;
  }

  // a pair of columns in every shape: counts of rows, constant sides
  void check_pair (TP_DOMAIN *dom_a, TP_DOMAIN *dom_b, const std::function<void (uint32_t, DB_VALUE *)> &make_a,
		   const std::function<void (uint32_t, DB_VALUE *)> &make_b, const DOMAIN_COMPARE &compare, std::mt19937 &rng,
		   tally &sum, int coercion = 1)
  {
    ROWSET_STR_CMP rule;
    rowset_str_cmp_settle (&compare, dom_a, dom_b, &rule);
    for (uint32_t cnt :
	 {
		 1U, 64U, 200U, 1024U
	 })
      {
	for (int constant = 0; constant < 4; constant++)
	  {
	    column a (dom_a, cnt, cnt == 200 ? 256 : cnt, (constant & 1) != 0, make_a);
	    column b (dom_b, cnt, cnt == 200 ? 256 : cnt, (constant & 2) != 0, make_b);
	    const ROWSET_MASK rows = some_rows (cnt, rng);
	    ASSERT_NO_FATAL_FAILURE (check_compare (rule, a.col (), b.col (), rows, cnt, sum, coercion));
	    if (rule.coll != nullptr)
	      {
		ASSERT_NO_FATAL_FAILURE (check_hash (rule, a.col (), b.col (), rows, cnt));
	      }
	  }
      }
  }

  void check_strings (TP_DOMAIN *dom_a, TP_DOMAIN *dom_b, std::mt19937 &rng, tally &sum)
  {
    const DOMAIN_COMPARE compare = decide (dom_a, dom_b);
    check_pair (dom_a, dom_b, strings (dom_a, rng), strings (dom_b, rng), compare, rng, sum);
  }
}

TEST (StringBatch, EveryCollationAndTypeComparesAsTheRowPath)
{
  int colls = 0;
  for (int id = 0; id < LANG_MAX_COLLATIONS; id++)
    {
      const LANG_COLLATION *coll = lang_get_collation (id);
      if (coll == nullptr || coll->coll.coll_id != id)
	{
	  continue;
	}
      colls++;
      for (DB_TYPE type_a :
	   {
		   DB_TYPE_VARCHAR, DB_TYPE_CHAR
	   })
	{
	  for (DB_TYPE type_b :
	       {
		       DB_TYPE_VARCHAR, DB_TYPE_CHAR
	       })
	    {
	      std::mt19937 rng ((unsigned) id);
	      tally sum;
	      TP_DOMAIN *dom_a = string_domain (type_a, id), *dom_b = string_domain (type_b, id);
	      const DOMAIN_COMPARE compare = decide (dom_a, dom_b);
	      ASSERT_EQ (compare.method, DOMAIN_COMPARE_DIRECT);
	      ASSERT_NO_FATAL_FAILURE (check_strings (dom_a, dom_b, rng, sum)) << coll->coll.coll_name;
	      EXPECT_GT (sum.yes, 100);
	      EXPECT_GT (sum.no, 100);
	      EXPECT_GT (sum.unknown, 100);
	      EXPECT_EQ (sum.error, NO_ERROR);
	    }
	}
    }
  EXPECT_GT (colls, LANG_COLL_BUILTIN_MAX);
}

// strings of every length up to more than one is compared in place, which differ in one place, or in two of which the first
// weighs the same: a space and a NUL, or one letter in both cases
TEST (StringBatch, EqualityFindsADifferenceInEachPlace)
{
  for (int id :
       {
	       LANG_COLL_ISO_BINARY, LANG_COLL_ISO_EN_CI, LANG_COLL_UTF8_BINARY, LANG_COLL_UTF8_EN_CI
       })
    {
      TP_DOMAIN *const dom = string_domain (DB_TYPE_VARCHAR, id);
      const DOMAIN_COMPARE compare = decide (dom, dom);
      ROWSET_STR_CMP rule;
      rowset_str_cmp_settle (&compare, dom, dom, &rule);
      tally sum;
      for (uint32_t len = 0; len <= 40; len++)
	{
	  std::string base;
	  for (uint32_t i = 0; i < len; i++)
	    {
	      base += i % 5 == 4 ? ' ' : (char) ('a' + i % 20);
	    }
	  std::vector<std::string> others = { base, base + "x", base + " ", base.substr (0, len / 2) };
	  for (uint32_t at = 0; at < len; at++)
	    {
	      std::string other = base;
	      other[at] = 'z';
	      others.push_back (other);
	      other[at] = base[at] == ' ' ? '\0' : (char) (base[at] - 'a' + 'A');
	      others.push_back (other);
	      other[len - 1] = '#';
	      others.push_back (other);
	    }
	  const auto text = [dom] (const std::string &s, DB_VALUE *v)
	  {
	    DB_VALUE peek;
	    db_make_varchar (&peek, dom->precision, s.data (), (int) s.size (), TP_DOMAIN_CODESET (dom), TP_DOMAIN_COLLATION (dom));
	    ASSERT_EQ (pr_clone_value (&peek, v), NO_ERROR);
	  };
	  const uint32_t cnt = (uint32_t) others.size ();
	  const std::function<void (uint32_t, DB_VALUE *)> all = [&] (uint32_t r, DB_VALUE *v)
	  {
	    text (others[r], v);
	  };
	  const std::function<void (uint32_t, DB_VALUE *)> same = [&] (uint32_t, DB_VALUE *v)
	  {
	    text (base, v);
	  };
	  column strings_a (dom, cnt, 256, false, all), constant (dom, cnt, 256, true, same), column_b (dom, cnt, 256, false,
	      same);
	  const ROWSET_MASK &rows = strings_a.buffer->rs ()->mask;
	  ASSERT_NO_FATAL_FAILURE (check_compare (rule, strings_a.col (), constant.col (), rows, cnt, sum)) << id << " " << len;
	  ASSERT_NO_FATAL_FAILURE (check_compare (rule, constant.col (), strings_a.col (), rows, cnt, sum)) << id << " " << len;
	  ASSERT_NO_FATAL_FAILURE (check_compare (rule, strings_a.col (), column_b.col (), rows, cnt, sum)) << id << " " << len;
	  for (const std::string &other : others)
	    {
	      column one (dom, 1, 1, false, [&] (uint32_t, DB_VALUE *v)
	      {
		text (other, v);
	      });
	      ASSERT_NO_FATAL_FAILURE (check_compare (rule, one.col (), constant.col (), one.buffer->rs ()->mask, 1, sum));
	    }
	}
      EXPECT_GT (sum.yes, 1000);
      EXPECT_GT (sum.no, 1000);
    }
}

TEST (StringBatch, OneCollationIsSettledForTwo)
{
  std::mt19937 rng (1);
  tally sum;
  TP_DOMAIN *bin = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_BINARY);
  TP_DOMAIN *ci = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_EN_CI);
  // utf8_bin gives way to utf8_en_ci on either side: 'a' = 'A', and both hash by utf8_en_ci
  for (int swap = 0; swap < 2; swap++)
    {
      const DOMAIN_COMPARE compare = decide (swap ? ci : bin, swap ? bin : ci);
      ASSERT_EQ (compare.method, DOMAIN_COMPARE_DIRECT);
      ASSERT_EQ (compare.collation, LANG_COLL_UTF8_EN_CI);
      ASSERT_NO_FATAL_FAILURE (check_strings (swap ? ci : bin, swap ? bin : ci, rng, sum));
    }
  EXPECT_GT (sum.yes, 100);
}

TEST (StringBatch, CollationsThatDoNotMergeAreAnError)
{
  std::mt19937 rng (2);
  TP_DOMAIN *ci = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_EN_CI);
  for (TP_DOMAIN *other :
       {
	       string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_KO_CS), string_domain (DB_TYPE_CHAR, LANG_COLL_ISO_EN_CS)
       })
    {
      tally sum;
      const DOMAIN_COMPARE compare = decide (ci, other);
      ASSERT_EQ (compare.method, DOMAIN_COMPARE_COLLATIONS);
      ASSERT_NO_FATAL_FAILURE (check_strings (ci, other, rng, sum));
      EXPECT_EQ (sum.error, ER_QSTR_INCOMPATIBLE_COLLATIONS);
      // a NULL side answers before the collations are asked
      const auto none = [] (uint32_t, DB_VALUE *) {};
      tally nulls;
      ASSERT_NO_FATAL_FAILURE (check_pair (ci, other, none, strings (other, rng), compare, rng, nulls));
      EXPECT_EQ (nulls.error, NO_ERROR);
      EXPECT_GT (nulls.unknown, 100);
    }
}

TEST (StringBatch, ConversionsAnswerAndFailAsTheRowPath)
{
  std::mt19937 rng (3);
  TP_DOMAIN *str = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_EN_CI);
  const auto number = [&rng] (uint32_t, DB_VALUE *v)
  {
    if (rng () % 6 != 0)
      {
	db_make_int (v, (int) (rng () % 14));
      }
  };
  const auto real = [&rng] (uint32_t, DB_VALUE *v)
  {
    db_make_double (v, (double) (rng () % 6) / 2);
  };
  const auto day = [&rng] (uint32_t, DB_VALUE *v)
  {
    db_make_date (v, 12, 20 + (int) (rng () % 10), 2026);
  };
  // strings that convert, for the answers; strings () has others, for the error
  const auto digits = [&rng] (uint32_t, DB_VALUE *v)
  {
    static const char *const text[] = { "1", " 12", "1.5", "0", "13 " };
    const char *s = text[rng () % 5];
    db_make_varchar (v, 100, s, (int) strlen (s), INTL_CODESET_UTF8, LANG_COLL_UTF8_EN_CI);
  };
  const auto days = [&rng] (uint32_t, DB_VALUE *v)
  {
    static const char *const text[] = { "2026-12-27", "12/21/2026", "2026-12-20" };
    const char *s = text[rng () % 3];
    db_make_varchar (v, 100, s, (int) strlen (s), INTL_CODESET_UTF8, LANG_COLL_UTF8_EN_CI);
  };
  const struct
  {
    DB_TYPE type;
    std::function<void (uint32_t, DB_VALUE *)> other, good;
  } cases[] = { { DB_TYPE_INTEGER, number, digits }, { DB_TYPE_DOUBLE, real, digits }, { DB_TYPE_DATE, day, days } };

  for (const auto &c : cases)
    {
      TP_DOMAIN *dom = tp_domain_resolve_default (c.type);
      for (int swap = 0; swap < 2; swap++)
	{
	  const DOMAIN_COMPARE compare = decide (swap ? dom : str, swap ? str : dom);
	  ASSERT_EQ (compare.method, DOMAIN_COMPARE_CONVERT);
	  tally answers, errors;
	  const std::function<void (uint32_t, DB_VALUE *)> any = strings (str, rng);
	  ASSERT_NO_FATAL_FAILURE (check_pair (swap ? dom : str, swap ? str : dom, swap ? c.other : c.good,
					       swap ? c.good : c.other, compare, rng, answers));
	  EXPECT_EQ (answers.error, NO_ERROR);
	  EXPECT_GT (answers.yes, 100);
	  ASSERT_NO_FATAL_FAILURE (check_pair (swap ? dom : str, swap ? str : dom, swap ? c.other : any, swap ? any : c.other,
					       compare, rng, errors));
	  EXPECT_EQ (errors.error, ER_TP_CANT_COERCE) << pr_type_name (c.type);
	}
    }
}

TEST (StringBatch, AnEnumIsComparedByItsNameInItsCodeset)
{
  std::mt19937 rng (4);
  const auto color = [&rng] (uint32_t, DB_VALUE *v)
  {
    static const char *const names[] = { "red", "blue", "A" };
    const int i = (int) (rng () % 4);
    if (i < 3)
      {
	db_make_enumeration (v, (unsigned short) (i + 1), names[i], (int) strlen (names[i]), INTL_CODESET_UTF8,
			     LANG_COLL_UTF8_EN_CI);
      }
  };
  TP_DOMAIN *colors = tp_domain_new (DB_TYPE_ENUMERATION);
  colors->codeset = INTL_CODESET_UTF8;
  colors->collation_id = LANG_COLL_UTF8_EN_CI;
  for (int coll :
       {
	       (int) LANG_COLL_UTF8_BINARY, (int) LANG_COLL_ISO_BINARY
       })
    {
      TP_DOMAIN *str = string_domain (DB_TYPE_VARCHAR, coll);
      for (int swap = 0; swap < 2; swap++)
	{
	  tally sum;
	  const DOMAIN_COMPARE compare = decide (swap ? colors : str, swap ? str : colors);
	  ASSERT_EQ (compare.method, DOMAIN_COMPARE_CONVERT);
	  EXPECT_EQ (compare.codeset_side >= 0, coll == LANG_COLL_ISO_BINARY);
	  const std::function<void (uint32_t, DB_VALUE *)> text = strings (str, rng), name = color;
	  ASSERT_NO_FATAL_FAILURE (check_pair (swap ? colors : str, swap ? str : colors, swap ? name : text, swap ? text : name,
					       compare, rng, sum));
	  EXPECT_GT (sum.yes, 100);
	  EXPECT_EQ (sum.error, NO_ERROR);
	}
    }
  tp_domain_free (colors);
}

TEST (StringBatch, WhatIsLeftToTheValuesIsAskedOfThem)
{
  std::mt19937 rng (5);
  TP_DOMAIN *str = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_EN_CI);
  TP_DOMAIN *number = tp_domain_resolve_default (DB_TYPE_INTEGER), *oid = tp_domain_resolve_default (DB_TYPE_OID);
  const auto numbers = [&rng] (uint32_t, DB_VALUE *v)
  {
    db_make_int (v, (int) (rng () % 14));
  };
  const auto oids = [&rng] (uint32_t, DB_VALUE *v)
  {
    const OID o = { (int) (rng () % 9), 1, 0 };
    db_make_oid (v, &o);
  };

  // VALUES: a domain that leaves the collation to the data
  TP_DOMAIN *leaves = tp_domain_copy (str, false);
  leaves->collation_flag = TP_DOMAIN_COLL_LEAVE;
  const DOMAIN_COMPARE by_values = decide (leaves, str);
  ASSERT_EQ (by_values.method, DOMAIN_COMPARE_VALUES);
  tally sum;
  ASSERT_NO_FATAL_FAILURE (check_pair (str, str, strings (str, rng), strings (str, rng), by_values, rng, sum));
  EXPECT_GT (sum.yes, 100);
  tp_domain_free (leaves);

  // OBJECT: its values are OIDs in the server
  DOMAIN_COMPARE_KEY key[2];
  domain_compare_key_of (str, &key[0]);
  domain_compare_key_of (tp_domain_resolve_default (DB_TYPE_OBJECT), &key[1]);
  DOMAIN_COMPARE object;
  ASSERT_EQ (domain_resolve_comparison (&key[0], &key[1], &object), NO_ERROR);
  ASSERT_EQ (object.method, DOMAIN_COMPARE_OBJECT);
  tally objects;
  ASSERT_NO_FATAL_FAILURE (check_pair (str, oid, strings (str, rng), oids, object, rng, objects));
  EXPECT_EQ (objects.error, ER_TP_CANT_COERCE);

  // RANK: no coercion between two types
  domain_compare_key_of (number, &key[1]);
  DOMAIN_COMPARE rank;
  domain_resolve_comparison_uncoerced (&key[0], &key[1], &rank);
  ASSERT_EQ (rank.method, DOMAIN_COMPARE_RANK);
  tally ranks;
  ASSERT_NO_FATAL_FAILURE (check_pair (str, number, strings (str, rng), numbers, rank, rng, ranks, 0));
  EXPECT_EQ (ranks.error, ER_TP_CANT_COERCE);
}

// the bound of a LIKE that no string reaches: an order, not bytes
TEST (StringBatch, TheMaximumStringIsAboveEveryOther)
{
  std::mt19937 rng (6);
  for (DB_TYPE type :
       {
	       DB_TYPE_VARCHAR, DB_TYPE_CHAR
       })
    {
      TP_DOMAIN *dom = string_domain (type, LANG_COLL_UTF8_BINARY);
      const DOMAIN_COMPARE compare = decide (dom, dom);
      const auto maximum = [dom, type] (uint32_t, DB_VALUE *v)
      {
	ASSERT_EQ (db_value_domain_max (v, type, dom->precision, 0, INTL_CODESET_UTF8, LANG_COLL_UTF8_BINARY, nullptr),
		   NO_ERROR);
      };
      ROWSET_STR_CMP rule;
      rowset_str_cmp_settle (&compare, dom, dom, &rule);
      ASSERT_NE (rule.coll, nullptr);
      column some (dom, 200, 256, false, strings (dom, rng, false)), bound (dom, 200, 256, true, maximum);
      const ROWSET_MASK rows = some_rows (200, rng);
      tally sum;
      ASSERT_NO_FATAL_FAILURE (check_compare (rule, some.col (), bound.col (), rows, 200, sum));
      ASSERT_NO_FATAL_FAILURE (check_compare (rule, bound.col (), some.col (), rows, 200, sum));
      uint64_t is_true[ROWSET_MASK_WORDS], is_unknown[ROWSET_MASK_WORDS];
      ASSERT_EQ (rowset_str_compare (&rule, R_LT, some.col (), bound.col (), &rows, 200, is_true, is_unknown, &error_row),
		 NO_ERROR);
      EXPECT_EQ (std::memcmp (is_true, rows.active_bits, 4 * sizeof (uint64_t)), 0);
    }
}

// a VARCHAR bound to a CHAR (n) place stays one: the decided types are two CHARs, the values are not
TEST (StringBatch, ABindValueIsComparedByItsOwnType)
{
  std::mt19937 rng (7);
  TP_DOMAIN *fixed = string_domain (DB_TYPE_CHAR, LANG_COLL_UTF8_BINARY);
  TP_DOMAIN *bound = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_BINARY);
  const DOMAIN_COMPARE compare = decide (fixed, fixed);
  tally sum;
  ASSERT_NO_FATAL_FAILURE (check_pair (fixed, bound, strings (fixed, rng), strings (bound, rng), compare, rng, sum));
  ROWSET_STR_CMP rule;
  rowset_str_cmp_settle (&compare, fixed, bound, &rule);
  EXPECT_EQ (rule.ti, prm_get_bool_value (PRM_ID_IGNORE_TRAILING_SPACE));
  rowset_str_cmp_settle (&compare, fixed, fixed, &rule);
  EXPECT_TRUE (rule.ti);
}

// two codesets under one collation id: the comparison of the values answers UNKNOWN
TEST (StringBatch, TwoCodesetsAreNotComparedByTheirBytes)
{
  std::mt19937 rng (8);
  TP_DOMAIN *utf8 = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_BINARY);
  TP_DOMAIN *other = tp_domain_copy (utf8, false);
  other->codeset = INTL_CODESET_ISO88591;
  const DOMAIN_COMPARE compare = decide (utf8, other);
  ASSERT_EQ (compare.method, DOMAIN_COMPARE_DIRECT);
  ROWSET_STR_CMP rule;
  rowset_str_cmp_settle (&compare, utf8, other, &rule);
  EXPECT_EQ (rule.coll, nullptr);
  tally sum;
  ASSERT_NO_FATAL_FAILURE (check_pair (utf8, other, strings (utf8, rng), strings (other, rng), compare, rng, sum));
  EXPECT_GT (sum.unknown, 1000);

  ROWSET_STR_LIKE like;
  rowset_str_like_settle (utf8, other, &like);
  EXPECT_EQ (like.match, nullptr);
  tp_domain_free (other);
}

// columns as a scan and a join give them: deferred until asked for, encoded, of the child's rowset
TEST (StringBatch, DeferredEncodedAndSharedColumns)
{
  std::mt19937 rng (9);
  TP_DOMAIN *dom = tp_domain_resolve_default (DB_TYPE_VARCHAR);
  const std::string marker = std::string (INTERNAL_LOB_MARKER_PAYLOAD_PREFIX) + ":stream-of-row";
  const col_def number = { tp_domain_resolve_default (DB_TYPE_INTEGER), [] (int r, DB_VALUE *v)
  {
    db_make_int (v, r);
  }
			 };
  const col_def text = { dom, [&rng, dom] (int, DB_VALUE *v)
  {
    const std::string s = text_of (rng);
    DB_VALUE peek;
    db_make_varchar (&peek, dom->precision, s.data (), (int) s.size (), TP_DOMAIN_CODESET (dom), TP_DOMAIN_COLLATION (dom));
    ASSERT_EQ (pr_clone_value (&peek, v), NO_ERROR);
  }
		       };
  const col_def mixed = { dom, [&text, &marker] (int r, DB_VALUE *v)
  {
    if (r % 5 != 0)
      {
	text.make (r, v);
	return;
      }
    ASSERT_EQ (db_make_internal_lob_marker_value (v, DB_TYPE_VARCHAR, marker.c_str (), (int) marker.size (),
	       DB_VALUE_INTERNAL_LOB_MARKER_STREAM), NO_ERROR);
  }
			};
  const tuple_set ts ({ number, text, mixed }, 200);
  rowset_buffer child (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR, DB_TYPE_VARCHAR }, 256, 65536, 1, 3));
  ROWSET *rs = child.rs ();
  const ROWSET_INPUT in = { &ts.tl, ts.tuples.data (), 200, ts.lo (), ts.hi () };
  ASSERT_EQ (rowset_unpack (rs, &in, 0), NO_ERROR);
  ASSERT_FALSE (rowset_col_ready (rs, 1));
  for (uint32_t r = 0; r < 200; r += 7)
    {
      rowset_mask_exclude (rs, r);
    }
  ASSERT_EQ (rowset_materialize_col (rs, 2), NO_ERROR);

  // the parent has the child's columns, and a mask that got smaller
  rowset_buffer parent (out_of ({ DB_TYPE_VARCHAR, DB_TYPE_VARCHAR }, 256));
  parent.rs ()->cols[0] = rs->cols[1];
  parent.rs ()->cols[1] = rs->cols[2];
  rowset_reset (parent.rs ());
  rowset_take_rows (parent.rs (), rs);
  for (uint32_t r = 0; r < 200; r += 11)
    {
      rowset_mask_exclude (parent.rs (), r);
    }

  const DOMAIN_COMPARE compare = decide (dom, dom);
  ROWSET_STR_CMP rule;
  rowset_str_cmp_settle (&compare, dom, dom, &rule);
  tally sum;
  ROWSET_COL *a = parent.rs ()->cols[0], *b = parent.rs ()->cols[1];
  ASSERT_NO_FATAL_FAILURE (check_compare (rule, a, b, parent.rs ()->mask, 200, sum));
  ASSERT_NO_FATAL_FAILURE (check_compare (rule, b, b, parent.rs ()->mask, 200, sum));
  ASSERT_NO_FATAL_FAILURE (check_hash (rule, a, b, parent.rs ()->mask, 200));
  EXPECT_GT (sum.yes, 100);
}

TEST (StringBatch, LikeMatchesAsTheRowPath)
{
  std::mt19937 rng (10);
  const auto patterns = [&rng] (TP_DOMAIN *dom, bool deep)
  {
    return [&rng, dom, deep] (uint32_t, DB_VALUE *v)
    {
      if (rng () % 9 == 0)
	{
	  return;
	}
      static const char *const parts[] = { "%", "_", "a", "A", " ", "!", "\\", "b%", "!%", "\\_" };
      std::string s;
      for (int n = (int) (rng () % 5); n > 0; n--)
	{
	  s += parts[rng () % 10];
	}
      if (deep && rng () % 20 == 0)
	{
	  for (int i = 0; i < 150; i++)
	    {
	      s += "%_";
	    }
	}
      DB_VALUE peek;
      db_make_varchar (&peek, 1000, s.data (), (int) s.size (), TP_DOMAIN_CODESET (dom), TP_DOMAIN_COLLATION (dom));
      ASSERT_EQ (pr_clone_value (&peek, v), NO_ERROR);
    };
  };
  const auto escapes = [] (const char *text)
  {
    return [text] (uint32_t, DB_VALUE *v)
    {
      if (text != nullptr)
	{
	  db_make_varchar (v, 100, text, (int) strlen (text), INTL_CODESET_UTF8, LANG_COLL_UTF8_BINARY);
	}
    };
  };
  TP_DOMAIN *escape_dom = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_BINARY);
  const struct
  {
    int src, pattern;
    DB_TYPE type;
    int escape;			// 0 none, 1 NULL, 2 "!", 3 two characters
    bool deep;
    int error;
  } cases[] =
  {
    { LANG_COLL_UTF8_BINARY, LANG_COLL_UTF8_BINARY, DB_TYPE_VARCHAR, 0, false, NO_ERROR },
    { LANG_COLL_UTF8_BINARY, LANG_COLL_UTF8_BINARY, DB_TYPE_CHAR, 0, false, NO_ERROR },
    { LANG_COLL_UTF8_EN_CI, LANG_COLL_UTF8_BINARY, DB_TYPE_VARCHAR, 0, false, NO_ERROR },
    { LANG_COLL_UTF8_KO_CS, LANG_COLL_UTF8_KO_CS, DB_TYPE_VARCHAR, 0, false, NO_ERROR },
    { LANG_COLL_ISO_BINARY, LANG_COLL_ISO_BINARY, DB_TYPE_VARCHAR, 0, false, NO_ERROR },
    { LANG_COLL_UTF8_BINARY, LANG_COLL_UTF8_BINARY, DB_TYPE_VARCHAR, 1, false, NO_ERROR },
    { LANG_COLL_UTF8_BINARY, LANG_COLL_UTF8_BINARY, DB_TYPE_VARCHAR, 2, false, NO_ERROR },
    { LANG_COLL_UTF8_EN_CI, LANG_COLL_UTF8_EN_CI, DB_TYPE_VARCHAR, 2, false, NO_ERROR },
    { LANG_COLL_UTF8_BINARY, LANG_COLL_UTF8_BINARY, DB_TYPE_VARCHAR, 3, false, ER_QSTR_INVALID_ESCAPE_SEQUENCE },
    { LANG_COLL_UTF8_EN_CI, LANG_COLL_UTF8_EN_CI, DB_TYPE_VARCHAR, 0, true, ER_QSTR_INVALID_ESCAPE_SEQUENCE },
    { LANG_COLL_UTF8_EN_CI, LANG_COLL_UTF8_KO_CS, DB_TYPE_VARCHAR, 0, false, ER_QSTR_INCOMPATIBLE_COLLATIONS },
    { LANG_COLL_UTF8_EN_CI, LANG_COLL_ISO_EN_CS, DB_TYPE_VARCHAR, 0, false, ER_QSTR_INCOMPATIBLE_CODE_SETS }
  };

  for (const auto &c : cases)
    {
      SCOPED_TRACE (&c - cases);
      TP_DOMAIN *src_dom = string_domain (c.type, c.src), *pattern_dom = string_domain (DB_TYPE_VARCHAR, c.pattern);
      ROWSET_STR_LIKE like;
      rowset_str_like_settle (src_dom, pattern_dom, &like);
      long yes = 0;
      int last_error = NO_ERROR;
      for (int round = 0; round < 24; round++)
	{
	  const uint32_t cnt = round % 2 ? 200 : 64;
	  const std::function<void (uint32_t, DB_VALUE *)> any = strings (src_dom, rng);
	  // the matcher gives up on a pattern of 100 "%_" only when the string is as long
	  const auto long_ones = [&any, src_dom] (uint32_t r, DB_VALUE *v)
	  {
	    if (r % 3 != 0)
	      {
		any (r, v);
		return;
	      }
	    const std::string s (150, 'a');
	    DB_VALUE peek;
	    db_make_varchar (&peek, 1000, s.data (), (int) s.size (), TP_DOMAIN_CODESET (src_dom), TP_DOMAIN_COLLATION (src_dom));
	    ASSERT_EQ (pr_clone_value (&peek, v), NO_ERROR);
	  };
	  column src (src_dom, cnt, 256, round % 7 == 6, c.deep ? std::function<void (uint32_t, DB_VALUE *)> (long_ones) : any);
	  column pattern (pattern_dom, cnt, 256, round % 3 == 0, patterns (pattern_dom, c.deep));
	  column escape (escape_dom, cnt, 256, true, escapes (c.escape == 2 ? "!" : c.escape == 3 ? "!!" : nullptr));
	  ROWSET_COL *escape_col = c.escape != 0 ? escape.col () : nullptr;
	  const ROWSET_MASK rows = some_rows (cnt, rng);
	  uint64_t is_true[ROWSET_MASK_WORDS], is_unknown[ROWSET_MASK_WORDS];
	  er_clear ();
	  const int error = rowset_str_like (&like, src.col (), pattern.col (), escape_col, &rows, cnt, is_true, is_unknown,
					     &error_row);
	  const int set = er_errid ();
	  int expected_error = NO_ERROR;
	  for (uint32_t r = 0; r < cnt && expected_error == NO_ERROR; r++)
	    {
	      if (!bit (rows.active_bits, r))
		{
		  if (error == NO_ERROR)
		    {
		      ASSERT_FALSE (bit (is_true, r) || bit (is_unknown, r));
		    }
		  continue;
		}
	      DB_VALUE v[3];
	      ASSERT_EQ (rowset_get_dbval (src.buffer->rs (), 0, rowset_cell (src.col (), r), &v[0]), NO_ERROR);
	      ASSERT_EQ (rowset_get_dbval (pattern.buffer->rs (), 0, rowset_cell (pattern.col (), r), &v[1]), NO_ERROR);
	      ASSERT_EQ (rowset_get_dbval (escape.buffer->rs (), 0, 0, &v[2]), NO_ERROR);
	      int expected = V_UNKNOWN;
	      if (!DB_IS_NULL (&v[0]) && !DB_IS_NULL (&v[1]))
		{
		  expected_error = db_string_like (&v[0], &v[1], escape_col != nullptr ? &v[2] : nullptr, &expected);
		}
	      if (expected_error == NO_ERROR && error == NO_ERROR)
		{
		  ASSERT_EQ (bit (is_true, r) ? V_TRUE : bit (is_unknown, r) ? V_UNKNOWN : V_FALSE, expected) << r;
		  yes += expected == V_TRUE;
		}
	    }
	  ASSERT_EQ (error, expected_error);
	  if (error != NO_ERROR)
	    {
	      EXPECT_EQ (set, error);
	      last_error = error;
	    }
	}
      EXPECT_EQ (last_error, c.error);
      if (c.error == NO_ERROR)
	{
	  EXPECT_GT (yes, 100);
	}
    }
  er_clear ();
}

TEST (StringBatch, ABatchOfStringsAllocatesNothing)
{
  std::mt19937 rng (11);
  TP_DOMAIN *dom = string_domain (DB_TYPE_VARCHAR, LANG_COLL_UTF8_EN_CI);
  const DOMAIN_COMPARE compare = decide (dom, dom);
  ROWSET_STR_CMP rule;
  ROWSET_STR_LIKE like;
  rowset_str_cmp_settle (&compare, dom, dom, &rule);
  rowset_str_like_settle (dom, dom, &like);
  column a (dom, 1024, 1024, false, strings (dom, rng)), b (dom, 1024, 1024, false, strings (dom, rng));
  uint64_t is_true[ROWSET_MASK_WORDS], is_unknown[ROWSET_MASK_WORDS], hash[ROWSET_MAX_CAP];
  exec_test_reset_counts ();
  const uint64_t before = heap_alloc_count;
  for (REL_OP op : every_op)
    {
      ASSERT_EQ (rowset_str_compare (&rule, op, a.col (), b.col (), &a.buffer->rs ()->mask, 1024, is_true, is_unknown,
				     &error_row),
		 NO_ERROR);
    }
  ASSERT_EQ (rowset_str_hash (&rule, a.col (), &a.buffer->rs ()->mask, 1024, hash, &error_row), NO_ERROR);
  ASSERT_EQ (rowset_str_like (&like, a.col (), b.col (), nullptr, &a.buffer->rs ()->mask, 1024, is_true, is_unknown,
			      &error_row),
	     NO_ERROR);
  EXPECT_EQ (heap_alloc_count - before, 0u);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 0u);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ("execdb", true));
  return RUN_ALL_TESTS ();
}
