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
 * test_exec_rowset_key.cpp - the hash and the equality of key columns against the hash join of the row path (CBRD-28929)
 *
 * KeyPairs: for each pair of domains that a join accepts, each value of one with each value of the other: equal here exactly when
 * the row path finds them equal, and then with equal hashes.
 * KeyColumns: several columns, NULLs, rows outside of the mask, constant columns.
 * KeyHash: how the bits of the hash spread that choose a partition, a bucket and a tag.
 */

#include "gtest/gtest.h"

#include "exec_key_values.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"
#include "exec_tuple_set.hpp"

#include <cmath>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "internal_lob_marker.h"
#include "rowset_key.h"

using namespace exec_test;

namespace
{
  constexpr uint32_t CAP = ROWSET_MAX_CAP;

  // the key of a batch: made cells where the side has them
  class key_side
  {
    public:
      const ROWSET_COL *make (const ROWSET_KEY &key, int side, const ROWSET_COL *from, const ROWSET_MASK &rows, uint32_t cnt)
      {
	if (key.make[side] == nullptr)
	  {
	    return from;
	  }
	m_col.data = m_cells;
	m_col.null_bits = m_nulls;
	memset (m_cells, 0xDB, sizeof (m_cells));
	EXPECT_EQ (rowset_key_make (&key, side, from, &rows, cnt, &m_col), NO_ERROR);
	return &m_col;
      }

    private:
      alignas (ROWSET_KEY_ALIGN) char m_cells[CAP * ROWSET_KEY_CELL_MAX];
      uint64_t m_nulls[ROWSET_MASK_WORDS];
      ROWSET_COL m_col {};
  };

  // values of a domain in a rowset, unpacked from tuples as a list scan does; which[r] is the value of row r, -1 for NULL
  class value_batch
  {
    public:
      value_batch (TP_DOMAIN *domain, const std::vector<DB_VALUE> &values, const std::vector<int> &which,
		   bool constant = false)
	: m_set ({ col_def { domain, [&] (int r, DB_VALUE *v)
	{
	  EXPECT_EQ (pr_clone_value (&values[which[r]], v), NO_ERROR);
	} } }, constant ? 1 : (int) which.size (), [&] (int r, int)
      {
	return which[r] < 0;
      })
      {
	out_shape shape = out_of ({ TP_DOMAIN_TYPE (domain) }, (uint16_t) CAP, 1 << 16);
	m_buffer.reset (new rowset_buffer (shape));
	ROWSET_INPUT in {};
	in.layout = &m_set.tl;
	in.tuples = m_set.tuples.data ();
	in.tuple_cnt = (uint32_t) m_set.tuples.size ();
	in.stable_lo = m_set.lo ();
	in.stable_hi = m_set.hi ();
	EXPECT_EQ (rowset_unpack (rs (), &in, 0), NO_ERROR);
	if (constant)
	  {
	    rs ()->cols[0]->flags |= RCOL_FLAG_CONST;
	    rs ()->cnt = (uint16_t) which.size ();
	    rowset_mask_fill (rs ());
	  }
      }
      ROWSET *rs ()
      {
	return m_buffer->rs ();
      }
      const ROWSET_COL *col ()
      {
	return rs ()->cols[0];
      }

    private:
      tuple_set m_set;
      std::unique_ptr<rowset_buffer> m_buffer;
  };

  // the values as the common domain of the pair has them, where the row path converts; NULL for one that it does not take
  key_value_list converted (const key_value_list &from, const row_path_key &pair, int side)
  {
    key_value_list to;
    for (const DB_VALUE &value : from.get ())
      {
	DB_VALUE out;
	db_make_null (&out);
	if (tp_value_coerce (&value, &out, const_cast<TP_DOMAIN *> (pair.domain (side))) != DOMAIN_COMPATIBLE)
	  {
	    pr_clear_value (&out);
	    db_make_null (&out);
	  }
	to.add (&out);
      }
    er_clear ();
    return to;
  }

  uint64_t hash_of (const ROWSET_KEY &key, const ROWSET_COL *col, const ROWSET_MASK &rows, uint32_t cnt,
		    std::vector<uint64_t> &hash)
  {
    uint32_t row;
    hash.assign (cnt, 0);
    EXPECT_EQ (rowset_key_hash (&key, &col, 1, &rows, cnt, hash.data (), &row), NO_ERROR);
    return hash[0];
  }

  // which pairs of domains one of n shards takes
  struct pair_count
  {
    long pairs = 0, compared = 0, equal = 0, hash_only = 0, made64 = 0, made128 = 0, stored = 0;
  };

  void check_pair (TP_DOMAIN *p, TP_DOMAIN *b, const key_value_list &probe, const key_value_list &build,
		   pair_count &count)
  {
    const row_path_key pair (p, b);
    if (!pair.is_accepted ())
      {
	return;
      }
    const std::string name = domain_text (p) + " = " + domain_text (b);
    key_value_list probe_common, build_common;
    const key_value_list *values[2] = { &probe, &build };
    if (pair.converts (0))
      {
	probe_common = converted (probe, pair, 0);
	values[0] = &probe_common;
      }
    if (pair.converts (1))
      {
	build_common = converted (build, pair, 1);
	values[1] = &build_common;
      }
    TP_DOMAIN *const domains[2] = { const_cast<TP_DOMAIN *> (pair.domain (0)), const_cast<TP_DOMAIN *> (pair.domain (1)) };
    ROWSET_KEY key;
    ASSERT_TRUE (rowset_key_settle (pair.compare (), domains[0], domains[1], &key)) << name;
    count.pairs++;
    count.made64 += key.make[0] != nullptr && key.made_size == 8;
    count.made128 += key.made_size == 16;
    count.stored += key.made_type == DB_TYPE_NUMERIC;

    std::vector<int> build_rows;
    for (size_t i = 0; i < values[1]->get ().size (); i++)
      {
	build_rows.push_back (DB_IS_NULL (&values[1]->get ()[i]) ? -1 : (int) i);
      }
    ASSERT_LE (build_rows.size (), (size_t) CAP);
    const uint32_t cnt = (uint32_t) build_rows.size ();
    value_batch build_batch (domains[1], values[1]->get (), build_rows);
    std::unique_ptr<key_side> side_a (new key_side), side_b (new key_side);
    const ROWSET_COL *const build_key = side_b->make (key, 1, build_batch.col (), build_batch.rs ()->mask, cnt);
    std::vector<uint64_t> build_hash, probe_hash;
    hash_of (key, build_key, build_batch.rs ()->mask, cnt, build_hash);

    // the probe side: its value i in every row, as a constant column and, for each fifth, as an ordinary one
    for (size_t i = 0; i < values[0]->get ().size (); i++)
      {
	const DB_VALUE *const value = &values[0]->get ()[i];
	const std::vector<int> rows (cnt, DB_IS_NULL (value) ? -1 : (int) i);
	value_batch probe_batch (domains[0], values[0]->get (), rows, i % 5 != 0);
	const ROWSET_COL *const probe_key = side_a->make (key, 0, probe_batch.col (), probe_batch.rs ()->mask, cnt);
	ROWSET_MASK equal {};
	uint32_t row;
	hash_of (key, probe_key, probe_batch.rs ()->mask, cnt, probe_hash);
	ASSERT_EQ (rowset_key_equal (&key, &probe_key, &build_key, 1, &probe_batch.rs ()->mask, cnt, &equal, &row),
		   NO_ERROR) << name;
	for (uint32_t r = 0; r < cnt; r++)
	  {
	    const DB_VALUE *const other = &values[1]->get ()[r];
	    const bool is_null[2] = { (bool) DB_IS_NULL (value), (bool) DB_IS_NULL (other) };
	    const bool expected = is_null[0] || is_null[1] ? is_null[0] && is_null[1]
				  : pair.equal (&probe.get ()[i], &build.get ()[r]);
	    const bool is_equal = (equal.active_bits[r / 64] >> (r % 64)) & 1;
	    ASSERT_EQ (is_equal, expected) << name << ": " << value_text (value) << " and " << value_text (other);
	    if (expected)
	      {
		ASSERT_EQ (probe_hash[r], build_hash[r]) << name << ": " << value_text (value) << " and " << value_text (other);
	      }
	    count.compared++;
	    count.equal += expected;
	    count.hash_only += !expected && probe_hash[r] == build_hash[r];
	  }
      }
  }

  // shard i of 4: the domains whose number is i modulo 4 on the left side
  void check_pairs (size_t shard)
  {
    const std::vector<TP_DOMAIN *> domains = key_domains ();
    ASSERT_NO_FATAL_FAILURE (key_domain_table (domains));
    std::vector<key_value_list> build;
    for (TP_DOMAIN *domain : domains)
      {
	build.push_back (key_values (domain, 2, 20));
      }
    pair_count count;
    for (size_t p = shard; p < domains.size (); p += 4)
      {
	const key_value_list probe = key_values (domains[p], 1, 20);
	for (size_t b = 0; b < domains.size (); b++)
	  {
	    // an object only with itself; what only an expression has with everything
	    const bool is_object = TP_DOMAIN_TYPE (domains[p]) == DB_TYPE_OID || TP_DOMAIN_TYPE (domains[b]) == DB_TYPE_OID;
	    const bool has_columns = !key_domain_sql (domains[p]).empty () && !key_domain_sql (domains[b]).empty ();
	    if (is_object ? p == b : !has_columns || sql_compares (p, b))
	      {
		check_pair (domains[p], domains[b], probe, build[b], count);
		if (::testing::Test::HasFatalFailure ())
		  {
		    return;
		  }
	      }
	  }
      }
    printf ("%ld pairs (as int64 %ld, as int128 %ld, as a NUMERIC %ld), %ld compared, %ld equal, %ld unequal with one hash\n",
	    count.pairs,
	    count.made64, count.made128, count.stored, count.compared, count.equal, count.hash_only);
    EXPECT_GT (count.pairs, 300);
    EXPECT_GT (count.equal, 50000);
    EXPECT_GT (count.made64, 0);
    EXPECT_GT (count.made128, 0);
    EXPECT_GT (count.stored, 0);
  }
}

TEST (KeyPairs, Shard0)
{
  check_pairs (0);
}

TEST (KeyPairs, Shard1)
{
  check_pairs (1);
}

TEST (KeyPairs, Shard2)
{
  check_pairs (2);
}

TEST (KeyPairs, Shard3)
{
  check_pairs (3);
}

namespace
{
  TP_DOMAIN *numeric (int precision, int scale)
  {
    return tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, precision, scale, nullptr, 0);
  }

  ROWSET_KEY settled (TP_DOMAIN *a, TP_DOMAIN *b)
  {
    static std::vector<std::unique_ptr<row_path_key>> pairs;	// a key keeps the pointer of its comparison
    ROWSET_KEY key;
    pairs.emplace_back (new row_path_key (a, b));
    EXPECT_TRUE (rowset_key_settle (pairs.back ()->compare (), a, b, &key));
    return key;
  }
}

TEST (KeyColumns, TheFormOfAPair)
{
  TP_DOMAIN *const small = tp_domain_resolve_default (DB_TYPE_SHORT),
		   *const integer = tp_domain_resolve_default (DB_TYPE_INTEGER),
			  *const big = tp_domain_resolve_default (DB_TYPE_BIGINT), *const real = tp_domain_resolve_default (DB_TYPE_FLOAT),
				 *const dbl = tp_domain_resolve_default (DB_TYPE_DOUBLE), *const date = tp_domain_resolve_default (DB_TYPE_DATE);
  struct
  {
    TP_DOMAIN *a, *b;
    int made_type, made_size;	// 0: nothing is made
    bool sides[2];
  } const forms[] =
  {
    { integer, integer, 0, 0, { false, false } },
    { small, integer, DB_TYPE_BIGINT, 8, { true, true } },
    { integer, big, DB_TYPE_BIGINT, 8, { true, false } },
    { real, real, 0, 0, { false, false } },
    { dbl, real, DB_TYPE_DOUBLE, 8, { false, true } },
    { numeric (10, 2), numeric (15, 2), 0, 0, { false, false } },
    { numeric (10, 2), numeric (10, 3), 0, 0, { false, false } },	// the bytes tell across scales
    { integer, numeric (9, 8), DB_TYPE_BIGINT, 8, { true, true } },	// 10 + 8 digits
    { integer, numeric (10, 9), ROWSET_TYPE_KEY, 16, { true, true } },	// 19
    { big, numeric (1, 0), ROWSET_TYPE_KEY, 16, { true, true } },
    { numeric (38, 10), numeric (20, 10), 0, 0, { false, false } },
    { numeric (38, 10), numeric (20, 11), 0, 0, { false, false } },
    { big, numeric (38, 30), DB_TYPE_NUMERIC, 0, { true, false } },	// 19 + 30: the integer becomes a NUMERIC
    { numeric (40, 0), integer, DB_TYPE_NUMERIC, 0, { false, true } },	// without a precision
    { numeric (40, 0), numeric (40, 0), 0, 0, { false, false } },
  };
  for (const auto &form : forms)
    {
      const ROWSET_KEY key = settled (form.a, form.b);
      EXPECT_EQ (key.made_type, form.made_type) << domain_text (form.a) << " = " << domain_text (form.b);
      EXPECT_EQ (key.made_size, form.made_size) << domain_text (form.a) << " = " << domain_text (form.b);
      EXPECT_EQ (key.make[0] != nullptr, form.sides[0]) << domain_text (form.a) << " = " << domain_text (form.b);
      EXPECT_EQ (key.make[1] != nullptr, form.sides[1]) << domain_text (form.a) << " = " << domain_text (form.b);
    }

  ROWSET_KEY key;
  const DOMAIN_COMPARE compare {};
  EXPECT_FALSE (rowset_key_settle (&compare, date, tp_domain_resolve_default (DB_TYPE_DATETIME), &key));
  EXPECT_FALSE (rowset_key_settle (&compare, integer, dbl, &key));
  EXPECT_FALSE (rowset_key_settle (&compare, tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 8, 0, nullptr,
				   LANG_COLL_ISO_BINARY),
				   tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 8, 0, nullptr, LANG_COLL_UTF8_BINARY), &key));
  EXPECT_FALSE (rowset_key_settle (&compare, tp_domain_resolve_default (DB_TYPE_SET),
				   tp_domain_resolve_default (DB_TYPE_SET), &key));
  EXPECT_FALSE (rowset_key_settle (&compare, tp_domain_resolve_default (DB_TYPE_CLOB),
				   tp_domain_resolve_default (DB_TYPE_CLOB), &key));
}

namespace
{
  // three columns (i INT, n NUMERIC (10,2), s VARCHAR): the numbers of row r, -1 for NULL
  struct three_columns
  {
    std::vector<std::vector<int>> cells;
    std::unique_ptr<tuple_set> set;
    std::unique_ptr<rowset_buffer> buffer;

    explicit three_columns (const std::vector<std::vector<int>> &numbers) : cells (numbers)
    {
      const auto text = [this] (int c)
      {
	return [this, c] (int r, DB_VALUE *v)
	{
	  const std::string s = "k" + std::to_string (cells[r][c]);
	  DB_VALUE peek;
	  db_make_string (&peek, s.c_str ());
	  EXPECT_EQ (pr_clone_value (&peek, v), NO_ERROR);
	};
      };
      TP_DOMAIN *const num = numeric (10, 2);
      const std::vector<col_def> cols =
      {
	{
	  tp_domain_resolve_default (DB_TYPE_INTEGER), [this] (int r, DB_VALUE *v)
	  {
	    db_make_int (v, cells[r][0]);
	  }
	},
	{
	  num, [this, num] (int r, DB_VALUE *v)
	  {
	    DB_VALUE from;
	    db_make_int (&from, cells[r][1]);
	    EXPECT_EQ (tp_value_coerce (&from, v, num), DOMAIN_COMPATIBLE);
	  }
	},
	{ tp_domain_resolve_default (DB_TYPE_VARCHAR), text (2) },
      };
      set.reset (new tuple_set (cols, (int) cells.size (), [this] (int r, int c)
      {
	return cells[r][c] < 0;
      }));
      buffer.reset (new rowset_buffer (out_of (types_of (cols), (uint16_t) CAP, 1 << 16)));
      ROWSET_INPUT in {};
      in.layout = &set->tl;
      in.tuples = set->tuples.data ();
      in.tuple_cnt = (uint32_t) cells.size ();
      in.stable_lo = set->lo ();
      in.stable_hi = set->hi ();
      EXPECT_EQ (rowset_unpack (buffer->rs (), &in, 0), NO_ERROR);
    }
    ROWSET *rs ()
    {
      return buffer->rs ();
    }
    static std::vector<ROWSET_KEY> keys ()
    {
      std::vector<ROWSET_KEY> keys;
      for (TP_DOMAIN *domain :
	   {
		   tp_domain_resolve_default (DB_TYPE_INTEGER), numeric (10, 2), tp_domain_resolve_default (DB_TYPE_VARCHAR)
	   })
	{
	  keys.push_back (settled (domain, domain));
	}
      return keys;
    }
  };
}

TEST (KeyColumns, SeveralColumnsAndNulls)
{
  std::mt19937 random (28929);
  std::vector<std::vector<int>> cells[2];
  for (std::vector<std::vector<int>> &side : cells)
    {
      for (uint32_t r = 0; r < CAP; r++)
	{
	  // -1 is NULL; the first 192 rows have no NULL and the last ones many
	  const int least = r < 192 ? 0 : -1;
	  side.push_back ({ least + (int) (random () % 3), least + (int) (random () % 3), least + (int) (random () % 3) });
	}
    }
  three_columns a (cells[0]), b (cells[1]);
  const std::vector<ROWSET_KEY> keys = three_columns::keys ();

  for (uint32_t cnt :
       {
	       1u, 63u, 64u, 65u, 700u, CAP
       })
    {
      // two thirds of the rows; the others keep what they had
      ROWSET_MASK rows {}, equal {};
      for (uint32_t r = 0; r < cnt; r++)
	{
	  rows.active_bits[r / 64] |= (uint64_t) (r % 3 != 1) << (r % 64);
	  rows.active_cnt += r % 3 != 1;
	}
      for (uint32_t key_cnt = 1; key_cnt <= 3; key_cnt++)
	{
	  uint32_t row;
	  std::vector<uint64_t> hash_a (CAP), hash_b (CAP);
	  ASSERT_EQ (rowset_key_hash (keys.data (), a.rs ()->cols, key_cnt, &rows, cnt, hash_a.data (), &row), NO_ERROR);
	  ASSERT_EQ (rowset_key_hash (keys.data (), b.rs ()->cols, key_cnt, &rows, cnt, hash_b.data (), &row), NO_ERROR);
	  ASSERT_EQ (rowset_key_equal (keys.data (), a.rs ()->cols, b.rs ()->cols, key_cnt, &rows, cnt, &equal, &row), NO_ERROR);
	  uint32_t hits = 0;
	  for (uint32_t r = 0; r < cnt; r++)
	    {
	      const bool is_equal = (equal.active_bits[r / 64] >> (r % 64)) & 1;
	      const bool expected = std::equal (cells[0][r].begin (), cells[0][r].begin () + key_cnt, cells[1][r].begin ());
	      ASSERT_EQ (is_equal, r % 3 != 1 && expected) << "row " << r << " of " << cnt << ", " << key_cnt << " columns";
	      hits += is_equal;
	      if (r % 3 != 1)
		{
		  ASSERT_EQ (hash_a[r] == hash_b[r], expected) << "row " << r << " of " << cnt << ", " << key_cnt << " columns";
		}
	    }
	  EXPECT_EQ (equal.active_cnt, hits);
	}
    }
}

TEST (KeyColumns, NullIsNoOtherValueAndOrderCounts)
{
  // (0, 1), (1, 0), (NULL, 1), (0, NULL), (NULL, NULL), ('' would be NULL in another mode, so no empty string)
  const std::vector<std::vector<int>> cells = { { 0, 1, 0 }, { 1, 0, 0 }, { -1, 1, 0 }, { 0, -1, 0 }, { -1, -1, 0 }, { -1, -1, -1 }, { 0, 0, 0 } };
  three_columns a (cells);
  const std::vector<ROWSET_KEY> keys = three_columns::keys ();
  std::vector<uint64_t> hash (CAP);
  uint32_t row;
  ASSERT_EQ (rowset_key_hash (keys.data (), a.rs ()->cols, 3, &a.rs ()->mask, (uint32_t) cells.size (), hash.data (),
			      &row), NO_ERROR);
  for (size_t i = 0; i < cells.size (); i++)
    {
      for (size_t j = 0; j < i; j++)
	{
	  EXPECT_NE (hash[i], hash[j]) << i << " and " << j;
	}
    }
}

// a side that is brought into another form keeps its NULLs
TEST (KeyColumns, AMadeColumnKeepsItsNulls)
{
  TP_DOMAIN *const integer = tp_domain_resolve_default (DB_TYPE_INTEGER);
  for (TP_DOMAIN *other :
       {
	       tp_domain_resolve_default (DB_TYPE_BIGINT), numeric (10, 2), numeric (30, 2), numeric (40, 0)
       })
    {
      key_value_list a, b;
      for (int i = 0; i < 100; i++)
	{
	  DB_VALUE value, made;
	  db_make_int (&value, i);
	  db_make_null (&made);
	  ASSERT_EQ (tp_value_coerce (&value, &made, other), DOMAIN_COMPATIBLE);
	  a.add (&value);
	  b.add (&made);
	}
      std::vector<int> rows_a, rows_b;
      for (int r = 0; r < 100; r++)
	{
	  rows_a.push_back (r % 3 == 0 ? -1 : r);
	  rows_b.push_back (r % 5 == 0 ? -1 : r);
	}
      value_batch batch_a (integer, a.get (), rows_a), batch_b (other, b.get (), rows_b);
      const ROWSET_KEY key = settled (integer, other);
      ASSERT_NE (key.make[0], nullptr);
      std::unique_ptr<key_side> side_a (new key_side), side_b (new key_side);
      const ROWSET_COL *const key_a = side_a->make (key, 0, batch_a.col (), batch_a.rs ()->mask, 100);
      const ROWSET_COL *const key_b = side_b->make (key, 1, batch_b.col (), batch_b.rs ()->mask, 100);
      std::vector<uint64_t> hash_a, hash_b;
      hash_of (key, key_a, batch_a.rs ()->mask, 100, hash_a);
      hash_of (key, key_b, batch_b.rs ()->mask, 100, hash_b);
      ROWSET_MASK equal {};
      uint32_t row;
      ASSERT_EQ (rowset_key_equal (&key, &key_a, &key_b, 1, &batch_a.rs ()->mask, 100, &equal, &row), NO_ERROR);
      for (int r = 0; r < 100; r++)
	{
	  const bool expected = (r % 3 == 0) == (r % 5 == 0);
	  ASSERT_EQ ((equal.active_bits[r / 64] >> (r % 64)) & 1, expected) << domain_text (other) << ", row " << r;
	  ASSERT_EQ (hash_a[r] == hash_b[r], expected) << domain_text (other) << ", row " << r;
	}
    }
}

// values that differ have hashes that differ, whichever function makes them
TEST (KeyColumns, OtherStringsHaveOtherHashes)
{
  // U+0120 and U+0100 end in bytes that differ in the bit that makes a NUL of a space
  const std::vector<std::string> texts = { "", "a", "b", "a ", "a  ", "ab", "a b", "abcdefgh", "abcdefghi", "abcdefg i", "\u0120", "\u0100" };
  for (int collation :
       {
	       (int) LANG_COLL_UTF8_BINARY, (int) LANG_COLL_UTF8_EN_CI
       })
    {
      TP_DOMAIN *const domain = tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 100, 0, nullptr, collation);
      const row_path_key pair (domain, domain);
      key_value_list list;
      std::vector<int> rows;
      for (const std::string &text : texts)
	{
	  DB_VALUE peek, value;
	  db_make_varchar (&peek, 100, text.c_str (), (int) text.size (), INTL_CODESET_UTF8, collation);
	  ASSERT_EQ (pr_clone_value (&peek, &value), NO_ERROR);
	  rows.push_back ((int) rows.size ());
	  list.add (&value);
	}
      value_batch batch (domain, list.get (), rows);
      std::vector<uint64_t> hash;
      hash_of (settled (domain, domain), batch.col (), batch.rs ()->mask, (uint32_t) rows.size (), hash);
      for (size_t i = 0; i < texts.size (); i++)
	{
	  for (size_t j = 0; j < i; j++)
	    {
	      // the function of another collation leaves out the spaces at the end, always
	      const bool may_collide = collation != LANG_COLL_UTF8_BINARY && texts[i][0] == 'a' && texts[j][0] == 'a';
	      if (!may_collide && !pair.equal (&list.get ()[i], &list.get ()[j]))
		{
		  EXPECT_NE (hash[i], hash[j]) << "'" << texts[i] << "' and '" << texts[j] << "', collation " << collation;
		}
	    }
	}
    }
}

// the maximum string (LIKE_MATCH_UPPER_BOUND ()) has no bytes and is no empty string
TEST (KeyColumns, TheMaximumStringEqualsOnlyItself)
{
  for (int collation :
       {
	       (int) LANG_COLL_UTF8_BINARY, (int) LANG_COLL_UTF8_EN_CI
       })
    {
      TP_DOMAIN *const domain = tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 100, 0, nullptr, collation);
      key_value_list list;
      DB_VALUE most, peek;
      ASSERT_EQ (db_value_domain_max (&most, DB_TYPE_VARCHAR, 100, 0, INTL_CODESET_UTF8, collation, nullptr), NO_ERROR);
      list.add (&most);
      for (const char *text :
	   {
		   "", "a"
	   })
	{
	  DB_VALUE value;
	  db_make_varchar (&peek, 100, text, (int) strlen (text), INTL_CODESET_UTF8, collation);
	  ASSERT_EQ (pr_clone_value (&peek, &value), NO_ERROR);
	  list.add (&value);
	}
      // a tuple has it as an empty string, an expression gives it as it is
      value_batch a (domain, list.get (), { 0, 0, 0, 1, 2 }), b (domain, list.get (), { 0, 1, 2, 0, 0 });
      for (int r = 0; r < 3; r++)
	{
	  ((ROWSET_SLICE *) a.col ()->data)[r] = ROWSET_SLICE { "", 0, RCOL_SLICE_MAX };
	}
      for (int r :
	   {
		   0, 3, 4
	   })
	{
	  ((ROWSET_SLICE *) b.col ()->data)[r] = ROWSET_SLICE { "", 0, RCOL_SLICE_MAX };
	}
      const ROWSET_KEY key = settled (domain, domain);
      std::vector<uint64_t> hash_a, hash_b;
      hash_of (key, a.col (), a.rs ()->mask, 5, hash_a);
      hash_of (key, b.col (), b.rs ()->mask, 5, hash_b);
      EXPECT_EQ (hash_a[0], hash_b[0]);
      const ROWSET_COL *const key_a = a.col (), *const key_b = b.col ();
      ROWSET_MASK equal {};
      uint32_t row;
      ASSERT_EQ (rowset_key_equal (&key, &key_a, &key_b, 1, &a.rs ()->mask, 5, &equal, &row), NO_ERROR);
      EXPECT_EQ (equal.active_bits[0], 1u) << "collation " << collation;
    }
}

// a string that its column stores in a form of its own hashes as its characters do
TEST (KeyColumns, AnEncodedStringIsItsCharacters)
{
  for (int collation :
       {
	       (int) LANG_COLL_UTF8_BINARY, (int) LANG_COLL_UTF8_EN_CI
       })
    {
      TP_DOMAIN *const domain = tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 1000, 0, nullptr, collation);
      key_value_list a, b;
      for (key_value_list *list :
	   {
		   &a, &b
	   })
	{
	  for (int i = 0; i < 6; i++)
	    {
	      const std::string text = std::string (INTERNAL_LOB_MARKER_PAYLOAD_PREFIX) + (i % 2 == 0 ? ":stream-of-row " :
				       ":other  ");
	      DB_VALUE value;
	      if (i < 3)
		{
		  ASSERT_EQ (db_make_internal_lob_marker_value (&value, DB_TYPE_VARCHAR, text.c_str (), (int) text.size (),
			     DB_VALUE_INTERNAL_LOB_MARKER_STREAM), NO_ERROR);
		}
	      else
		{
		  DB_VALUE peek;
		  db_make_varchar (&peek, 1000, text.c_str (), (int) text.size (), INTL_CODESET_UTF8, collation);
		  ASSERT_EQ (pr_clone_value (&peek, &value), NO_ERROR);
		}
	      list->add (&value);
	    }
	}
      value_batch batch (domain, a.get (), { 0, 1, 2, 3, 4, 5 });
      EXPECT_EQ (rowset_slice (batch.col (), 0)->flags, (uint32_t) RCOL_SLICE_ENCODED);
      EXPECT_EQ (rowset_slice (batch.col (), 5)->flags, 0u);
      pair_count count;
      ASSERT_NO_FATAL_FAILURE (check_pair (domain, domain, a, b, count));
      EXPECT_EQ (count.compared, 36);
      EXPECT_EQ (count.equal, 18);	// three and three
    }
}

TEST (KeyColumns, ABitStringIsItsBytes)
{
  // sizes around the words of the hash
  std::vector<DB_VALUE> values;
  std::vector<int> which;
  static char bytes[40];
  for (int size = 0; size <= 40; size++)
    {
      for (int last = 0; last < 2 && size + last > 0; last++)
	{
	  static std::vector<std::string> kept (100);
	  std::string &s = kept[values.size ()];
	  s.assign ((size_t) MAX (size, 1), '\0');
	  s[s.size () - 1] = (char) last;
	  DB_VALUE v;
	  db_make_varbit (&v, 1000, s.data (), size * 8);
	  which.push_back ((int) values.size ());
	  values.push_back (v);
	}
    }
  (void) bytes;
  TP_DOMAIN *const domain = tp_domain_resolve (DB_TYPE_VARBIT, nullptr, 1000, 0, nullptr, 0);
  value_batch batch (domain, values, which);
  const ROWSET_KEY key = settled (domain, domain);
  std::vector<uint64_t> hash;
  hash_of (key, batch.col (), batch.rs ()->mask, (uint32_t) which.size (), hash);
  for (size_t i = 0; i < hash.size (); i++)
    {
      for (size_t j = 0; j < i; j++)
	{
	  EXPECT_NE (hash[i], hash[j]) << db_get_string_length (&values[i]) << " and " << db_get_string_length (
					       &values[j]) << " bits";
	}
    }
}

namespace
{
  // how far the counts of n buckets are from random, in standard deviations of the chi-square: within +-6 for a random function
  double spread (const std::vector<uint32_t> &counts, size_t keys)
  {
    const double mean = (double) keys / (double) counts.size (), freedom = (double) counts.size () - 1;
    double chi = 0;
    for (uint32_t count : counts)
      {
	chi += (count - mean) * (count - mean) / mean;
      }
    return (chi - freedom) / std::sqrt (2 * freedom);
  }

  void check_spread (const std::string &name, const std::vector<uint64_t> &hash)
  {
    struct
    {
      const char *name;
      int shift, bits;
    } const parts[] = { { "top 6 bits", 58, 6 }, { "top 14 bits", 50, 14 }, { "low 16 bits", 0, 16 }, { "tag", 32, 16 } };
    for (const auto &part : parts)
      {
	std::vector<uint32_t> counts ((size_t) 1 << part.bits);
	for (uint64_t h : hash)
	  {
	    counts[ (h >> part.shift) & (counts.size () - 1)]++;
	  }
	EXPECT_LT (std::fabs (spread (counts, hash.size ())), 6) << name << ", " << part.name;
      }
    // the buckets of one partition
    std::vector<uint32_t> counts (1024);
    size_t keys = 0;
    for (uint64_t h : hash)
      {
	if (h >> 58 == 5)
	  {
	    counts[h & 1023]++;
	    keys++;
	  }
      }
    EXPECT_LT (std::fabs (spread (counts, keys)), 6) << name << ", buckets of a partition";
  }
}

TEST (KeyHash, PatternsSpread)
{
  constexpr uint32_t KEYS = 1u << 20;
  TP_DOMAIN *const big = tp_domain_resolve_default (DB_TYPE_BIGINT),
		   *const dbl = tp_domain_resolve_default (DB_TYPE_DOUBLE);
  const std::vector<ROWSET_KEY> of_bigint (4, settled (big, big)), of_double (1, settled (dbl, dbl));
  rowset_buffer buffer (out_of ({ DB_TYPE_BIGINT, DB_TYPE_BIGINT, DB_TYPE_BIGINT, DB_TYPE_BIGINT, DB_TYPE_DOUBLE }, (
					uint16_t) CAP));
  ROWSET *const rs = buffer.rs ();
  rowset_reset (rs);
  rs->cnt = CAP;
  rowset_mask_fill (rs);
  const struct
  {
    const char *name;
    uint32_t columns;
    int64_t (*value) (uint32_t i, uint32_t column);
  } patterns[] =
  {
    {
      "i", 1, [] (uint32_t i, uint32_t)
      {
	return (int64_t) i;
      }
    },
    {
      "-i", 1, [] (uint32_t i, uint32_t)
      {
	return - (int64_t) i;
      }
    },
    {
      "i * 1000", 1, [] (uint32_t i, uint32_t)
      {
	return (int64_t) i * 1000;
      }
    },
    {
      "i << 12", 1, [] (uint32_t i, uint32_t)
      {
	return (int64_t) i << 12;
      }
    },
    {
      "i << 32", 1, [] (uint32_t i, uint32_t)
      {
	return (int64_t) i << 32;
      }
    },
    {
      "i << 44", 1, [] (uint32_t i, uint32_t)
      {
	return (int64_t) ((uint64_t) i << 44);
      }
    },
    {
      "big endian i", 1, [] (uint32_t i, uint32_t)
      {
	return (int64_t) __builtin_bswap64 (i);
      }
    },
    {
      "(i / 1024, i % 1024)", 2, [] (uint32_t i, uint32_t c)
      {
	return (int64_t) (c == 0 ? i / 1024 : i % 1024);
      }
    },
    {
      "(i, i)", 2, [] (uint32_t i, uint32_t)
      {
	return (int64_t) i;
      }
    },
    {
      "four of 32 values", 4, [] (uint32_t i, uint32_t c)
      {
	return (int64_t) (i >> (5 * c) & 31);
      }
    },
  };
  std::vector<uint64_t> hash (KEYS);
  uint32_t row;
  for (const auto &pattern : patterns)
    {
      for (uint32_t first = 0; first < KEYS; first += CAP)
	{
	  for (uint32_t c = 0; c < pattern.columns; c++)
	    {
	      for (uint32_t r = 0; r < CAP; r++)
		{
		  ((int64_t *) rs->cols[c]->data)[r] = pattern.value (first + r, c);
		}
	    }
	  ASSERT_EQ (rowset_key_hash (of_bigint.data (), rs->cols, pattern.columns, &rs->mask, CAP, &hash[first], &row),
		     NO_ERROR);
	}
      check_spread (pattern.name, hash);
    }
  for (double unit :
       {
	       1.0, 0.01
       })
    {
      for (uint32_t first = 0; first < KEYS; first += CAP)
	{
	  for (uint32_t r = 0; r < CAP; r++)
	    {
	      ((double *) rs->cols[4]->data)[r] = (first + r) * unit;
	    }
	  ASSERT_EQ (rowset_key_hash (of_double.data (), &rs->cols[4], 1, &rs->mask, CAP, &hash[first], &row), NO_ERROR);
	}
      check_spread (unit == 1.0 ? "DOUBLE i" : "DOUBLE i / 100", hash);
    }
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ("execdb"));
  return RUN_ALL_TESTS ();
}
