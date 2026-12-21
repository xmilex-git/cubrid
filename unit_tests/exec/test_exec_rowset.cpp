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
 * test_exec_rowset.cpp - the rowset's layout, mask and arena (CBRD-28931)
 *
 * RowsetLayout: rowset_layout () measures what it lays out, keeps every array inside it, apart and aligned, and gives
 * each type its format. RowsetMask: fill, exclude and the active count agree for every count up to ROWSET_MAX_CAP.
 * RowsetArena: values are 8-aligned in a 64-aligned slab; 1,000 batches that fit the slab allocate nothing; a value
 * the slab cannot hold goes into a chunk the next reset frees, so the thread's allocations and frees balance.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_plan_builder.hpp"

#include <algorithm>
#include <cstring>
#include <utility>
#include <vector>

#include "dbtype.h"
#include "error_manager.h"
#include "rowset.h"

using namespace exec_test;

namespace
{
  // a rowset of shape laid out in a 64-aligned buffer of its own
  struct laid_out
  {
    std::vector<uint64_t> desc_words;
    std::vector<uint64_t> words;
    uint64_t bytes = 0;

    explicit laid_out (const out_shape &shape)
    {
      const size_t desc_bytes = sizeof (ROWSET_DESC) + shape.cols.size () * sizeof (ROWSET_COL_DESC);
      desc_words.assign ((desc_bytes + 7) / 8, 0);
      ROWSET_DESC *d = desc ();
      d->col_cnt = (uint16_t) shape.cols.size ();
      d->cap = shape.cap;
      d->du_start = shape.du_start;
      d->du_end = shape.du_end;
      d->arena_bytes = shape.arena_bytes;
      std::memcpy (d + 1, shape.cols.data (), shape.cols.size () * sizeof (ROWSET_COL_DESC));
      bytes = rowset_layout (d, nullptr);
      words.assign (bytes / 8 + 8, 0);
      rowset_layout (d, base ());
    }

    ROWSET_DESC *desc ()
    {
      return reinterpret_cast<ROWSET_DESC *> (desc_words.data ());
    }
    char *base ()
    {
      const uintptr_t p = reinterpret_cast<uintptr_t> (words.data ());
      return reinterpret_cast<char *> ((p + ROWSET_ARRAY_ALIGN - 1) & ~ (uintptr_t) (ROWSET_ARRAY_ALIGN - 1));
    }
    ROWSET *rs ()
    {
      return reinterpret_cast<ROWSET *> (base ());
    }
  };

  const int every_kind[] =
  {
    DB_TYPE_SHORT, DB_TYPE_INTEGER, DB_TYPE_BIGINT, DB_TYPE_FLOAT, DB_TYPE_DOUBLE, DB_TYPE_DATE, DB_TYPE_TIME,
    DB_TYPE_TIMESTAMP, DB_TYPE_TIMESTAMPLTZ, DB_TYPE_DATETIME, DB_TYPE_DATETIMELTZ, DB_TYPE_TIMESTAMPTZ,
    DB_TYPE_DATETIMETZ, DB_TYPE_MONETARY, DB_TYPE_OID, DB_TYPE_CHAR, DB_TYPE_VARCHAR, DB_TYPE_NUMERIC, DB_TYPE_BIT,
    DB_TYPE_ENUMERATION, DB_TYPE_JSON, DB_TYPE_SET, DB_TYPE_NULL
  };
}

TEST (RowsetLayout, TypesTakeTheFormatOfTheirValues)
{
  uint16_t size = 0;
  EXPECT_EQ (rowset_col_fmt_of_type (DB_TYPE_INTEGER, &size), RCOL_FMT_FIXED);
  EXPECT_EQ (size, sizeof (int));
  EXPECT_EQ (rowset_col_fmt_of_type (DB_TYPE_BIGINT, &size), RCOL_FMT_FIXED);
  EXPECT_EQ (size, sizeof (DB_BIGINT));
  EXPECT_EQ (rowset_col_fmt_of_type (DB_TYPE_DATETIMETZ, &size), RCOL_FMT_FIXED);
  EXPECT_EQ (size, sizeof (DB_DATETIMETZ));
  EXPECT_EQ (rowset_col_fmt_of_type (DB_TYPE_MONETARY, &size), RCOL_FMT_FIXED);
  EXPECT_EQ (size, sizeof (DB_MONETARY));
  EXPECT_EQ (rowset_col_fmt_of_type (DB_TYPE_OID, &size), RCOL_FMT_FIXED);
  EXPECT_EQ (size, sizeof (OID));
  EXPECT_EQ (rowset_col_fmt_of_type (DB_TYPE_CHAR, &size), RCOL_FMT_SLICE);
  EXPECT_EQ (rowset_col_fmt_of_type (DB_TYPE_VARCHAR, &size), RCOL_FMT_SLICE);
  EXPECT_EQ (size, sizeof (ROWSET_SLICE));
  for (int type :
       {
	       DB_TYPE_NUMERIC, DB_TYPE_BIT, DB_TYPE_VARBIT, DB_TYPE_ENUMERATION, DB_TYPE_JSON, DB_TYPE_BLOB,
	       DB_TYPE_SET, DB_TYPE_OBJECT, DB_TYPE_MIDXKEY, DB_TYPE_VARIABLE, DB_TYPE_NULL
       })
    {
      EXPECT_EQ (rowset_col_fmt_of_type (type, &size), RCOL_FMT_DBVAL) << type;
      EXPECT_EQ (size, sizeof (DB_VALUE));
    }
}

TEST (RowsetLayout, ArraysLieApartAndAligned)
{
  std::vector<int> types (std::begin (every_kind), std::end (every_kind));
  const uint16_t caps[] = { 1, 7, 64, 65, ROWSET_DEFAULT_CAP, ROWSET_MAX_CAP };

  for (uint16_t cap : caps)
    {
      for (int deferred = 0; deferred < 2; deferred++)
	{
	  laid_out l (out_of (types, cap, 4096, deferred ? 3 : 0, deferred ? 9 : 0));
	  ROWSET *rs = l.rs ();
	  char *lo = l.base (), *hi = l.base () + l.bytes;
	  std::vector<std::pair<char *, char *>> spans;

	  ASSERT_EQ (l.bytes % ROWSET_ARRAY_ALIGN, 0u);
	  EXPECT_EQ (rs->cap, cap);
	  EXPECT_EQ (rs->col_cnt, types.size ());
	  EXPECT_EQ (rs->cnt, 0u);
	  EXPECT_TRUE (rs->has_values);
	  spans.emplace_back ((char *) rs, (char *) (rs + 1));
	  spans.emplace_back ((char *) rs->cols, (char *) (rs->cols + rs->col_cnt));
	  if (deferred)
	    {
	      ASSERT_NE (rs->delay, nullptr);
	      EXPECT_EQ (rs->delay->du_start, 3u);
	      EXPECT_EQ (rs->delay->du_end, 9u);
	      EXPECT_EQ (rs->delay->expanded_up_to, 3u);
	      spans.emplace_back ((char *) rs->delay, (char *) (rs->delay + 1));
	      spans.emplace_back ((char *) rs->delay->tuples, (char *) (rs->delay->tuples + cap));
	      spans.emplace_back ((char *) rs->delay->next_off, (char *) (rs->delay->next_off + cap));
	    }
	  else
	    {
	      EXPECT_EQ (rs->delay, nullptr);
	    }
	  for (uint32_t i = 0; i < rs->col_cnt; i++)
	    {
	      const ROWSET_COL *col = &rs->cols[i];
	      uint16_t size;
	      EXPECT_EQ (col->fmt, rowset_col_fmt_of_type (types[i], &size));
	      EXPECT_EQ (col->elem_size, size);
	      EXPECT_EQ ((uintptr_t) col->data % ROWSET_ARRAY_ALIGN, 0u) << i;
	      EXPECT_EQ ((uintptr_t) col->null_bits % sizeof (uint64_t), 0u) << i;
	      spans.emplace_back ((char *) col->null_bits, (char *) (col->null_bits + (cap + 63) / 64));
	      spans.emplace_back ((char *) col->data, (char *) col->data + (size_t) cap * col->elem_size);
	      if (col->fmt == RCOL_FMT_DBVAL)
		{
		  for (uint32_t r = 0; r < cap; r++)
		    {
		      EXPECT_TRUE (DB_IS_NULL ((DB_VALUE *) col->data + r));
		    }
		}
	    }
	  EXPECT_EQ ((uintptr_t) rs->arena.base % ROWSET_ARRAY_ALIGN, 0u);
	  EXPECT_EQ (rs->arena.cap, 4096u);
	  spans.emplace_back (rs->arena.base, rs->arena.base + rs->arena.cap);

	  std::sort (spans.begin (), spans.end ());
	  for (size_t i = 0; i < spans.size (); i++)
	    {
	      EXPECT_GE (spans[i].first, lo);
	      EXPECT_LE (spans[i].second, hi);
	      if (i > 0)
		{
		  EXPECT_LE (spans[i - 1].second, spans[i].first) << "cap " << cap << " span " << i;
		}
	    }
	}
    }
}

TEST (RowsetLayout, OnlyFixedColumnsHaveNoValuesToReset)
{
  EXPECT_FALSE (laid_out (out_of ({ DB_TYPE_INTEGER, DB_TYPE_DOUBLE }, 256)).rs ()->has_values);
  EXPECT_TRUE (laid_out (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR }, 256)).rs ()->has_values);
  EXPECT_TRUE (laid_out (out_of ({ DB_TYPE_INTEGER, DB_TYPE_NUMERIC }, 256)).rs ()->has_values);
  EXPECT_TRUE (laid_out (out_of ({ DB_TYPE_INTEGER, DB_TYPE_DOUBLE }, 256, 0, 1, 2)).rs ()->has_values);
}

TEST (RowsetLayout, ResetEmptiesTheBatchAndItsDbvalCells)
{
  laid_out l (out_of ({ DB_TYPE_INTEGER, DB_TYPE_NUMERIC }, 4, 64));
  ROWSET *rs = l.rs ();
  DB_VALUE *cells = (DB_VALUE *) rs->cols[1].data;

  rs->cnt = 3;
  for (uint32_t r = 0; r < 3; r++)
    {
      db_make_int (&cells[r], (int) r + 1);
    }
  rowset_mask_fill (rs);
  ASSERT_NE (rowset_arena_alloc (&rs->arena, 40), nullptr);
  rowset_reset (rs);
  EXPECT_EQ (rs->cnt, 0u);
  EXPECT_EQ (rs->mask.active_cnt, 0u);
  EXPECT_EQ (rs->arena.pos, 0u);
  for (uint32_t r = 0; r < 4; r++)
    {
      EXPECT_TRUE (DB_IS_NULL (&cells[r])) << r;
    }
}

TEST (RowsetMask, FillExcludeAndCountAgree)
{
  laid_out l (out_of ({ DB_TYPE_INTEGER }, ROWSET_MAX_CAP));
  ROWSET *rs = l.rs ();
  const uint16_t counts[] = { 0, 1, 63, 64, 65, 127, 128, 255, 256, 1000, ROWSET_MAX_CAP };

  for (uint16_t cnt : counts)
    {
      rs->cnt = cnt;
      rowset_mask_fill (rs);
      EXPECT_EQ (rs->mask.active_cnt, cnt);
      EXPECT_TRUE (rowset_all_active (rs));
      uint32_t bits = 0;
      for (uint32_t w = 0; w < ROWSET_MASK_WORDS; w++)
	{
	  bits += __builtin_popcountll (rs->mask.active_bits[w]);
	}
      EXPECT_EQ (bits, cnt) << "no bit at or past cnt";
      for (uint32_t r = 0; r < cnt; r++)
	{
	  ASSERT_TRUE (rowset_row_active (rs, r)) << r;
	}

      // every third row leaves; a row that left already does not count twice
      uint32_t left = 0;
      for (uint32_t r = 0; r < cnt; r += 3, left++)
	{
	  rowset_mask_exclude (rs, r);
	  rowset_mask_exclude (rs, r);
	}
      EXPECT_EQ (rs->mask.active_cnt, cnt - left);
      EXPECT_EQ (rowset_all_active (rs), left == 0);
      for (uint32_t r = 0; r < cnt; r++)
	{
	  ASSERT_EQ (rowset_row_active (rs, r), r % 3 != 0) << r;
	}
    }
}

TEST (RowsetArena, ValuesAreAlignedInTheSlab)
{
  laid_out l (out_of ({ DB_TYPE_VARCHAR }, 256, 4096));
  ROWSET_ARENA *arena = &l.rs ()->arena;
  const size_t lens[] = { 1, 7, 8, 9, 63, 100, 1 };
  char *prev_end = arena->base;

  for (size_t len : lens)
    {
      char *p = static_cast<char *> (rowset_arena_alloc (arena, len));
      ASSERT_NE (p, nullptr);
      EXPECT_EQ ((uintptr_t) p % ROWSET_VALUE_ALIGN, 0u);
      EXPECT_GE (p, prev_end);
      EXPECT_LE (p + len, arena->base + arena->cap);
      std::memset (p, 0x5a, len);
      prev_end = p + len;
    }
  EXPECT_EQ (arena->overflow, nullptr);
}

TEST (RowsetArena, ThousandBatchesThatFitAllocateNothing)
{
  laid_out l (out_of ({ DB_TYPE_VARCHAR }, 256, 65536));
  ROWSET *rs = l.rs ();

  const uint64_t heap_before = heap_alloc_count;
  for (int batch = 0; batch < 1000; batch++)
    {
      rowset_reset (rs);
      for (int value = 0; value < 256; value++)
	{
	  void *p = rowset_arena_alloc (&rs->arena, 1 + (value * 37) % 200);
	  ASSERT_NE (p, nullptr);
	}
      rs->cnt = 256;
      rowset_mask_fill (rs);
    }
  rowset_reset (rs);
  EXPECT_EQ (heap_alloc_count - heap_before, 0u);
}

TEST (RowsetArena, OverflowChunksAreFreedByTheReset)
{
  laid_out l (out_of ({ DB_TYPE_VARCHAR }, 256, 4096));
  ROWSET *rs = l.rs ();

  const uint64_t allocs_before = heap_alloc_count, frees_before = heap_free_count;
  char *big = static_cast<char *> (rowset_arena_alloc (&rs->arena, 1024 * 1024));
  ASSERT_NE (big, nullptr);
  EXPECT_EQ ((uintptr_t) big % ROWSET_VALUE_ALIGN, 0u);
  EXPECT_TRUE (big < rs->arena.base || big >= rs->arena.base + rs->arena.cap);
  std::memset (big, 0x5a, 1024 * 1024);
  EXPECT_EQ (heap_alloc_count - allocs_before, 1u);

  // small values after it fill the slab first, then share chunks of at least the slab's size
  for (int value = 0; value < 200; value++)
    {
      char *p = static_cast<char *> (rowset_arena_alloc (&rs->arena, 100));
      ASSERT_NE (p, nullptr);
      std::memset (p, 0x5a, 100);
    }
  const uint64_t chunks = heap_alloc_count - allocs_before;
  EXPECT_GE (chunks, 2u);
  EXPECT_LE (chunks, 3u);

  rowset_reset (rs);
  EXPECT_EQ (rs->arena.overflow, nullptr);
  EXPECT_EQ (heap_free_count - frees_before, chunks);

  // an arena without a slab puts every value in a chunk
  laid_out none (out_of ({ DB_TYPE_VARCHAR }, 1));
  ASSERT_NE (rowset_arena_alloc (&none.rs ()->arena, 10), nullptr);
  EXPECT_NE (none.rs ()->arena.overflow, nullptr);
  rowset_reset (none.rs ());
  EXPECT_EQ (none.rs ()->arena.overflow, nullptr);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  if (er_init (nullptr, ER_NEVER_EXIT) != NO_ERROR)
    {
      return 1;
    }
  const int result = RUN_ALL_TESTS ();
  er_final (ER_ALL_FINAL);
  return result;
}
