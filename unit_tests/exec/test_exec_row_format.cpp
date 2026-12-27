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
 * test_exec_row_format.cpp - rows as records of bytes, and back (CBRD-28929)
 */

#include "gtest/gtest.h"

#include "exec_key_values.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"
#include "exec_tuple_set.hpp"

#include <algorithm>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "db_json.hpp"
#include "row_format.h"

using namespace exec_test;

namespace
{
  constexpr uint32_t CAP = ROWSET_MAX_CAP;
  constexpr char UNTOUCHED = (char) 0xEE;

  // a batch of rows of the given domains; row r has value which (r, c) of the values of domain c, NULL for a negative one
  struct typed_batch
  {
    std::vector<TP_DOMAIN *> domains;
    std::vector<key_value_list> values;
    std::unique_ptr<tuple_set> set;
    std::unique_ptr<rowset_buffer> buffer, other;	// other: an empty one of the same shape

    typed_batch (const std::vector<TP_DOMAIN *> &doms, uint32_t cnt,
		 const std::function<int (int, int)> &which) : domains (doms)
    {
      std::vector<col_def> cols;
      for (size_t c = 0; c < domains.size (); c++)
	{
	  values.push_back (key_values (domains[c], (unsigned) c + 1, 20));
	  cols.push_back (col_def { domains[c], [this, c, which] (int r, DB_VALUE *v)
	  {
	    const std::vector<DB_VALUE> &from = values[c].get ();
	    EXPECT_EQ (pr_clone_value (&from[ (size_t) which (r, (int) c) % from.size ()], v), NO_ERROR);
	  } });
	}
      set.reset (new tuple_set (cols, (int) cnt, [&which] (int r, int c)
      {
	return which (r, c) < 0;
      }));
      buffer.reset (new rowset_buffer (out_of (types_of (cols), (uint16_t) CAP, 1 << 20)));
      other.reset (new rowset_buffer (out_of (types_of (cols), (uint16_t) CAP, 0)));
      ROWSET_INPUT in {};
      in.layout = &set->tl;
      in.tuples = set->tuples.data ();
      in.tuple_cnt = cnt;
      in.stable_lo = set->lo ();
      in.stable_hi = set->hi ();
      EXPECT_EQ (rowset_unpack (buffer->rs (), &in, 0), NO_ERROR);
    }
    ROWSET *rs ()
    {
      return buffer->rs ();
    }
    ROWSET *back ()
    {
      return other->rs ();
    }
  };

  // the records of some rows, each with a guard behind it
  struct record_set
  {
    std::vector<uint32_t> length;
    std::vector<uint64_t> bytes;
    std::vector<char *> records;

    int write (const ROW_FORMAT &format, const ROWSET_COL *const *cols, const std::vector<uint16_t> &rows,
	       const uint64_t *hash)
    {
      const uint32_t cnt = (uint32_t) rows.size ();
      length.assign (cnt, 0);
      const int error = row_format_sizes (&format, cols, rows.data (), cnt, length.data ());
      if (error != NO_ERROR)
	{
	  return error;
	}
      size_t total = 0;
      for (uint32_t n : length)
	{
	  EXPECT_EQ (n % ROW_RECORD_ALIGN, 0u);
	  total += n + ROW_RECORD_ALIGN;
	}
      bytes.assign (total / 8 + 1, 0);
      char *at = reinterpret_cast<char *> (bytes.data ());
      memset (at, UNTOUCHED, bytes.size () * 8);
      records.clear ();
      for (uint32_t n : length)
	{
	  records.push_back (at);
	  at += n + ROW_RECORD_ALIGN;
	}
      row_format_fill (&format, cols, rows.data (), cnt, length.data (), hash, records.data ());
      for (uint32_t i = 0; i < cnt; i++)
	{
	  EXPECT_EQ (row_record_length (records[i]), length[i]);
	  EXPECT_FALSE (row_record_is_matched (records[i]));
	  for (uint32_t g = 0; g < ROW_RECORD_ALIGN; g++)
	    {
	      EXPECT_EQ (records[i][length[i] + g], UNTOUCHED) << "behind record " << i;
	    }
	}
      return NO_ERROR;
    }
  };

  void expect_cell (const ROWSET_COL *got, uint32_t i, const ROWSET_COL *want, uint32_t row, const std::string &what)
  {
    ASSERT_EQ ((got->null_bits[i / 64] >> (i % 64)) & 1, rowset_is_null (want, row)) << what;
    if (rowset_is_null (want, row))
      {
	return;
      }
    if (want->fmt == RCOL_FMT_FIXED)
      {
	ASSERT_EQ (memcmp ((const char *) got->data + i * got->elem_size, rowset_fixed (want, row), want->elem_size),
		   0) << what;
	return;
      }
    const ROWSET_SLICE *const a = (const ROWSET_SLICE *) got->data + i, *const b = rowset_slice (want, row);
    ASSERT_EQ (a->len, b->len) << what;
    ASSERT_EQ (a->flags, b->flags) << what;
    ASSERT_EQ (memcmp (a->ptr, b->ptr, rowset_type_is_bits (want->type_id) ? (b->len + 7) / 8 : b->len), 0) << what;
    if (want->type_id == DB_TYPE_JSON)
      {
	ASSERT_EQ ((uintptr_t) a->ptr % 4, 0u) << what;
      }
  }
}

TEST (RowFormat, EveryTypeThereAndBack)
{
  const std::vector<TP_DOMAIN *> all = key_domains ();
  std::mt19937 random (28929);
  for (size_t col_cnt :
       {
	       (size_t) 1, (size_t) 4, (size_t) 16, (size_t) 70
       })
    {
      for (uint32_t cnt :
	   {
		   1u, 65u, CAP
	   })
	{
	  for (size_t first = 0; first < all.size (); first += col_cnt)
	    {
	      std::vector<TP_DOMAIN *> domains;
	      for (size_t c = 0; c < col_cnt; c++)
		{
		  domains.push_back (all[ (first + c) % all.size ()]);
		}
	      // every third column has no NULL
	      std::vector<int> which (cnt * col_cnt);
	      for (size_t k = 0; k < which.size (); k++)
		{
		  which[k] = k % col_cnt % 3 != 2 && random () % 4 == 0 ? -1 : (int) (random () % 100000);
		}
	      typed_batch batch (domains, cnt, [&] (int r, int c)
	      {
		return which[ (size_t) r * col_cnt + (size_t) c];
	      });
	      if (first == 0)
		{
		  batch.rs ()->cols[col_cnt / 2]->flags |= RCOL_FLAG_CONST;	// row 0 for all
		}
	      std::vector<uint16_t> rows;
	      for (uint32_t r = 0; r < cnt; r++)
		{
		  if (cnt == 1 || r % 3 != 1)
		    {
		      rows.push_back ((uint16_t) r);
		    }
		}
	      const bool has_hash = first % 2 == 0;
	      std::vector<uint64_t> hash (CAP);
	      for (uint64_t &h : hash)
		{
		  h = ((uint64_t) random () << 32) | random ();
		}
	      std::vector<ROW_FORMAT_COL> room (col_cnt);
	      ROW_FORMAT format;
	      ASSERT_TRUE (row_format_init (&format, room.data (), batch.rs ()->cols, (uint32_t) col_cnt, has_hash, 0));
	      record_set set;
	      ASSERT_EQ (set.write (format, batch.rs ()->cols, rows, has_hash ? hash.data () : nullptr), NO_ERROR);

	      // first the columns of a key, then the others without one of them
	      const uint32_t key_cnt = (uint32_t) (col_cnt + 1) / 2, skipped = (uint32_t) col_cnt - 1;
	      std::vector<ROWSET_COL *> to (batch.back ()->cols, batch.back ()->cols + col_cnt);
	      const char *const *const records = set.records.data ();
	      row_format_read (&format, records, (uint32_t) rows.size (), 0, key_cnt, to.data ());
	      if (skipped > key_cnt)
		{
		  to[skipped - 1] = nullptr;
		}
	      row_format_read (&format, records, (uint32_t) rows.size (), key_cnt, (uint32_t) col_cnt, to.data () + key_cnt);
	      for (uint32_t i = 0; i < rows.size (); i++)
		{
		  if (has_hash)
		    {
		      ASSERT_EQ (row_record_hash (records[i]), hash[rows[i]]);
		    }
		  for (uint32_t c = 0; c < col_cnt; c++)
		    {
		      if (to[c] != nullptr)
			{
			  ASSERT_NO_FATAL_FAILURE (expect_cell (to[c], i, batch.rs ()->cols[c], rows[i], domain_text (domains[c]) + ", row "
								+ std::to_string (rows[i]) + ", column " + std::to_string (c) + " of " + std::to_string (col_cnt)));
			}
		    }
		}
	    }
	}
    }
}

namespace
{
  // a rowset of one string, one JSON and one bit column whose slices the test sets
  struct slice_batch
  {
    rowset_buffer from, to;
    std::vector<ROW_FORMAT_COL> room;
    ROW_FORMAT format;

    explicit slice_batch (uint32_t cnt)
      : from (out_of ({ DB_TYPE_VARCHAR, DB_TYPE_JSON, DB_TYPE_VARBIT }, (uint16_t) CAP)),
    to (out_of ({ DB_TYPE_VARCHAR, DB_TYPE_JSON, DB_TYPE_VARBIT }, (uint16_t) CAP)), room (3)
    {
      rowset_reset (from.rs ());
      from.rs ()->cnt = (uint16_t) cnt;
      rowset_mask_fill (from.rs ());
      for (uint32_t c = 0; c < 3; c++)
	{
	  memset (from.rs ()->cols[c]->null_bits, 0xFF, sizeof (uint64_t) * ROWSET_MASK_WORDS);	// until put () gives a value
	}
      EXPECT_TRUE (row_format_init (&format, room.data (), from.rs ()->cols, 3, false, 8));
    }
    void put (uint32_t col, uint32_t row, const char *ptr, uint32_t len, uint32_t flags = 0)
    {
      ((ROWSET_SLICE *) from.rs ()->cols[col]->data)[row] = ROWSET_SLICE { ptr, len, flags };
      from.rs ()->cols[col]->null_bits[row / 64] &= ~ ((uint64_t) 1 << (row % 64));
    }
  };
}

TEST (RowFormat, LengthsOfSlices)
{
  const uint32_t lengths[] = { 0, 1, 2, 3, 7, 8, 9, 253, 254, 255, 256, 257, 65535, 65536, 1000003 };
  constexpr uint32_t CNT = sizeof (lengths) / sizeof (lengths[0]);
  std::string text (1000003, ' ');
  for (size_t i = 0; i < text.size (); i++)
    {
      text[i] = (char) (i * 7 + i / 251);
    }
  slice_batch batch (2 * CNT);
  std::vector<uint16_t> rows;
  for (uint32_t r = 0; r < 2 * CNT; r++)
    {
      // the second half: a string that its column stores in a form of its own; without a byte the maximum string
      batch.put (0, r, text.data () + r, MIN (lengths[r % CNT], (uint32_t) text.size () - r),
		 r < CNT ? 0 : lengths[r % CNT] > 0 ? RCOL_SLICE_ENCODED : RCOL_SLICE_MAX);
      batch.put (1, r, text.data () + 1, lengths[ (r + 5) % CNT]);
      batch.put (2, r, text.data () + 2, lengths[ (r + 9) % CNT]);	// bits
      rows.push_back ((uint16_t) r);
    }
  record_set set;
  ASSERT_EQ (set.write (batch.format, batch.from.rs ()->cols, rows, nullptr), NO_ERROR);
  row_format_read (&batch.format, set.records.data (), 2 * CNT, 0, 3, batch.to.rs ()->cols);
  for (uint32_t r = 0; r < 2 * CNT; r++)
    {
      for (uint32_t c = 0; c < 3; c++)
	{
	  ASSERT_NO_FATAL_FAILURE (expect_cell (batch.to.rs ()->cols[c], r, batch.from.rs ()->cols[c], r,
						"column " + std::to_string (c)
						+ ", row " + std::to_string (r)));
	}
    }
  // a short one costs one byte more than it has: 4 + 8 of the user + 1 of NULL bits, "" , JSON at 16, no bits
  batch.put (0, 0, "", 0);
  batch.put (1, 0, "", 0);
  batch.put (2, 0, "", 0);
  rows.resize (1);
  ASSERT_EQ (set.write (batch.format, batch.from.rs ()->cols, rows, nullptr), NO_ERROR);
  EXPECT_EQ (set.length[0], 20u);
}

TEST (RowFormat, ExtraBytesAndTheMark)
{
  slice_batch batch (1);
  batch.put (0, 0, "abc", 3);
  const std::vector<uint16_t> rows (1, 0);
  record_set set;
  ASSERT_EQ (set.write (batch.format, batch.from.rs ()->cols, rows, nullptr), NO_ERROR);
  char *const record = set.records[0];
  const std::string untouched (8, UNTOUCHED);
  EXPECT_EQ (std::string (record + batch.format.extra_offset, 8), untouched);
  row_record_set_matched (record);
  row_record_set_matched (record);
  EXPECT_TRUE (row_record_is_matched (record));
  EXPECT_EQ (row_record_length (record), set.length[0]);
  row_format_read (&batch.format, set.records.data (), 1, 0, 3, batch.to.rs ()->cols);
  EXPECT_EQ (((const ROWSET_SLICE *) batch.to.rs ()->cols[0]->data)->len, 3u);
  EXPECT_TRUE (rowset_is_null (batch.to.rs ()->cols[1], 0));
  EXPECT_TRUE (rowset_is_null (batch.to.rs ()->cols[2], 0));
}

TEST (RowFormat, NullCellsAreZeros)
{
  // what lies in the cell of a NULL does not go into a record
  rowset_buffer from (out_of ({ DB_TYPE_BIGINT, DB_TYPE_DATETIMETZ }, 64));
  ROWSET *const rs = from.rs ();
  rowset_reset (rs);
  rs->cnt = 2;
  rowset_mask_fill (rs);
  memset (rs->cols[0]->data, 0xAB, 16);
  memset (rs->cols[1]->data, 0xAB, 24);
  rs->cols[0]->null_bits[0] = 2;
  rs->cols[1]->null_bits[0] = 1;
  std::vector<ROW_FORMAT_COL> room (2);
  ROW_FORMAT format;
  ASSERT_TRUE (row_format_init (&format, room.data (), rs->cols, 2, false, 0));
  record_set set;
  ASSERT_EQ (set.write (format, rs->cols, { 0, 1 }, nullptr), NO_ERROR);
  const std::string zeros (12, '\0'), full (12, (char) 0xAB);
  EXPECT_EQ (std::string (set.records[0] + 4, 1), "\x02");
  EXPECT_EQ (std::string (set.records[0] + 5, 8), full.substr (0, 8));
  EXPECT_EQ (std::string (set.records[0] + 13, 12), zeros);
  EXPECT_EQ (std::string (set.records[1] + 4, 1), "\x01");
  EXPECT_EQ (std::string (set.records[1] + 5, 8), zeros.substr (0, 8));
  EXPECT_EQ (std::string (set.records[1] + 13, 12), full);
}

TEST (RowFormat, ABitStringTakesItsBytes)
{
  slice_batch batch (1);
  batch.put (2, 0, "\xab\xc0", 12);
  record_set set;
  ASSERT_EQ (set.write (batch.format, batch.from.rs ()->cols, { 0 }, nullptr), NO_ERROR);
  EXPECT_EQ (set.length[0], 16u);	// 4, 8 of the user, 1 of NULL bits, a length and 2 bytes
}

// the only NULL of a column is far behind the first 64 rows
TEST (RowFormat, OneNullInALaterRow)
{
  rowset_buffer from (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR }, (uint16_t) CAP)), to (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR }, (
	      uint16_t) CAP));
  ROWSET *const rs = from.rs ();
  std::vector<uint16_t> rows;
  rowset_reset (rs);
  rs->cnt = CAP;
  rowset_mask_fill (rs);
  for (uint32_t r = 0; r < CAP; r++)
    {
      ((int *) rs->cols[0]->data)[r] = (int) r;
      ((ROWSET_SLICE *) rs->cols[1]->data)[r] = ROWSET_SLICE { "abc", 3, 0 };
      rows.push_back ((uint16_t) r);
    }
  for (uint32_t c = 0; c < 2; c++)
    {
      memset (rs->cols[c]->null_bits, 0, sizeof (uint64_t) * ROWSET_MASK_WORDS);
      rs->cols[c]->null_bits[ (700 + c) / 64] = (uint64_t) 1 << ((700 + c) % 64);
    }
  std::vector<ROW_FORMAT_COL> room (2);
  ROW_FORMAT format;
  ASSERT_TRUE (row_format_init (&format, room.data (), rs->cols, 2, false, 0));
  record_set set;
  ASSERT_EQ (set.write (format, rs->cols, rows, nullptr), NO_ERROR);
  row_format_read (&format, set.records.data (), CAP, 0, 2, to.rs ()->cols);
  for (uint32_t r = 0; r < CAP; r++)
    {
      for (uint32_t c = 0; c < 2; c++)
	{
	  ASSERT_NO_FATAL_FAILURE (expect_cell (to.rs ()->cols[c], r, rs->cols[c], r,
						"column " + std::to_string (c) + ", row " + std::to_string (r)));
	}
    }
}

TEST (RowFormat, WhatIsRefused)
{
  std::vector<ROW_FORMAT_COL> room (2);
  ROW_FORMAT format;
  for (int type :
       {
	       DB_TYPE_SET, DB_TYPE_CLOB
       })
    {
      rowset_buffer buffer (out_of ({ DB_TYPE_INTEGER, type }, 1));
      EXPECT_FALSE (row_format_init (&format, room.data (), buffer.rs ()->cols, 2, false, 0));
    }

  // two strings of 1 GB: the bytes are not read
  slice_batch batch (1);
  batch.put (0, 0, "", 0x40000000);
  batch.put (1, 0, "", 0x40000000);
  record_set set;
  EXPECT_EQ (set.write (batch.format, batch.from.rs ()->cols, { 0 }, nullptr), ER_OUT_OF_VIRTUAL_MEMORY);
  EXPECT_EQ (er_errid (), ER_OUT_OF_VIRTUAL_MEMORY);
  er_clear ();
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ("execdb"));
  return RUN_ALL_TESTS ();
}
