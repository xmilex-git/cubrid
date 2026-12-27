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
 * test_exec_temp_store.cpp - records in partitions, in memory and in one temp file (CBRD-28929)
 *
 * Most tests make the records themselves, for a store knows only their length: record n of a partition has its number and bytes that
 * follow from it, so a record that is moved, cut or written over is seen.
 */

#include "gtest/gtest.h"

#include "exec_diff.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"
#include "exec_temp_records.hpp"

#include <algorithm>
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include "exec_mem_mgr.h"
#include "exec_test_hooks.h"
#include "file_manager.h"
#include "page_buffer.h"
#include "qexec_ctx.h"
#include "qexec_trace.h"
#include "query_manager.h"
#include "system_parameter.h"
#include "temp_store.h"
#include "thread_manager.hpp"
#include "tde.h"

using namespace exec_test;

namespace
{
  constexpr size_t MB = 1024 * 1024;

  // a store with an area whose share the test sets, and what must be as before when it is closed
  struct store_run
  {
    THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
    const int hold_base = pgbuf_get_hold_count (thread_get_thread_entry_info ());
    const int files_base = file_get_tran_num_temp_files (thread_get_thread_entry_info ());
    test_query query;
    workmem_area_t area = {};
    TEMP_STORE store = {};

    store_run (uint32_t parts, uint32_t slot_pages, size_t share, bool tde = false) : query (tde)
    {
      workmem_area_acquire (&area, true, false, 0, share, nullptr);
      set_share (share);
      EXPECT_EQ (temp_store_open (thread_p, &store, query.id (), query.heap_id (), &area, parts, slot_pages), NO_ERROR);
    }
    void set_share (size_t bytes)
    {
      area.fixed_grant = true;
      area.grant_bytes = bytes;
    }
    int files ()
    {
      return file_get_tran_num_temp_files (thread_p) - files_base;
    }
    void close ()
    {
      EXPECT_EQ (area.used_bytes, store.held_bytes);
      temp_store_close (thread_p, &store);
      EXPECT_EQ (store.parts, nullptr);
      EXPECT_EQ (area.used_bytes, 0u);
      EXPECT_EQ (files (), 0);
      EXPECT_EQ (query.temp_files (), 0);
      EXPECT_EQ (pgbuf_get_hold_count (thread_p), hold_base);
    }
    ~store_run ()
    {
      close ();
      workmem_area_release (&area);
    }
  };

  uint32_t length_of (uint32_t id)
  {
    return 12 + id * 2654435761u % 60 * 4;
  }

  // puts records with the next numbers of their partitions, cnt in all, as batches of up to 1,024
  void put (store_run &run, const std::vector<uint16_t> &parts, std::vector<uint32_t> &next,
	    uint32_t (*length) (uint32_t) = length_of)
  {
    std::vector<uint32_t> ids;
    std::vector<uint32_t> lengths;
    for (uint16_t p : parts)
      {
	ids.push_back (next[p]++);
	lengths.push_back (length (ids.back ()));
      }
    for (size_t first = 0; first < parts.size ();)
      {
	const uint32_t cnt = (uint32_t) std::min<size_t> (1024, parts.size () - first);
	char *records[1024];
	uint32_t done = 0;
	ASSERT_EQ (temp_store_reserve (run.thread_p, &run.store, &parts[first], &lengths[first], cnt, records, &done),
		   NO_ERROR);
	ASSERT_EQ (pgbuf_get_hold_count (run.thread_p), run.hold_base);
	ASSERT_GT (done, 0u);
	ASSERT_LE (done, cnt);
	for (uint32_t i = 0; i < done; i++)
	  {
	    fill_record (records[i], lengths[first + i], parts[first + i], ids[first + i]);
	  }
	first += done;
      }
  }

  // reads on until the end: numbers from first to cnt; ends after some when stop is not 0
  void expect_records (store_run &run, TEMP_READER *reader, uint32_t part, uint32_t first, uint32_t cnt, uint32_t max_cnt,
		       uint32_t (*length) (uint32_t) = length_of, uint32_t stop = 0)
  {
    std::vector<const char *> records (max_cnt);
    uint32_t id = first, got = 1;
    while (got > 0 && (stop == 0 || id < first + stop))
      {
	ASSERT_EQ (temp_reader_next (run.thread_p, reader, records.data (), max_cnt, &got), NO_ERROR);
	ASSERT_EQ (pgbuf_get_hold_count (run.thread_p), run.hold_base);
	for (uint32_t i = 0; i < got; i++, id++)
	  {
	    ASSERT_LT (id, cnt);
	    ASSERT_NO_FATAL_FAILURE (expect_record (records[i], length (id), part, id));
	  }
      }
    if (stop == 0)
      {
	ASSERT_EQ (id, cnt) << "partition " << part;
	ASSERT_EQ (temp_reader_next (run.thread_p, reader, records.data (), max_cnt, &got), NO_ERROR);
	ASSERT_EQ (got, 0u);	// the end stays the end
      }
  }

  void expect_part (store_run &run, uint32_t part, uint32_t cnt, bool is_last, uint32_t max_cnt = 100,
		    uint32_t (*length) (uint32_t) = length_of)
  {
    TEMP_READER reader;
    temp_reader_open (&run.store, part, is_last, &reader);
    expect_records (run, &reader, part, 0, cnt, max_cnt, length);
    temp_reader_close (&reader);
  }

  std::vector<uint16_t> random_parts (std::mt19937 &random, uint32_t cnt, uint32_t part_cnt)
  {
    std::vector<uint16_t> parts;
    for (uint32_t i = 0; i < cnt; i++)
      {
	parts.push_back ((uint16_t) (random () % part_cnt));
      }
    return parts;
  }

  uint64_t disk_bytes (const TEMP_STORE &store)
  {
    uint64_t bytes = 0;
    for (uint32_t p = 0; p < store.part_cnt; p++)
      {
	bytes += store.parts[p].disk_bytes;
      }
    return bytes;
  }
}

TEST (TempStore, PartitionsComeBackInOrder)
{
  std::mt19937 random (28929);
  for (uint32_t slot_pages :
       {
	       1u, 2u, 4u
       })
    {
      for (bool is_last :
	   {
		   false, true
	   })
	{
	  store_run run (16, slot_pages, 2 * MB);
	  std::vector<uint32_t> next (16, 0);
	  ASSERT_NO_FATAL_FAILURE (put (run, random_parts (random, 100000, 16), next));
	  EXPECT_GT (disk_bytes (run.store), 8 * MB);
	  EXPECT_EQ (run.files (), 1);
	  EXPECT_LE (run.area.used_bytes, 2 * MB);
	  for (uint32_t p = 0; p < 16; p++)
	    {
	      EXPECT_EQ (run.store.parts[p].record_cnt, next[p]);
	      ASSERT_NO_FATAL_FAILURE (expect_part (run, p, next[p], is_last, 1 + p * 70));
	      if (!is_last)
		{
		  ASSERT_NO_FATAL_FAILURE (expect_part (run, p, next[p], false));
		}
	    }
	  if (is_last)
	    {
	      EXPECT_EQ (run.store.page_cnt, 0u);	// every page came back
	      for (uint32_t p = 0; p < 16; p++)
		{
		  ASSERT_NO_FATAL_FAILURE (expect_part (run, p, 0, true));
		}
	    }
	}
    }
}

TEST (TempStore, NothingIsWrittenWhileItFits)
{
  std::mt19937 random (1);
  store_run run (8, 4, 32 * MB);
  std::vector<uint32_t> next (8, 0);
  ASSERT_NO_FATAL_FAILURE (put (run, random_parts (random, 100000, 8), next));
  EXPECT_EQ (disk_bytes (run.store), 0u);
  EXPECT_EQ (run.files (), 0);
  EXPECT_EQ (run.query.temp_files (), 0);

  // the records stay where they are while others are read: a hash table points at them
  TEMP_READER reader;
  const char *before[64], *after[64];
  uint32_t cnt;
  temp_reader_open (&run.store, 3, false, &reader);
  ASSERT_EQ (temp_reader_next (run.thread_p, &reader, before, 64, &cnt), NO_ERROR);
  ASSERT_EQ (cnt, 64u);
  for (uint32_t p = 0; p < 8; p++)
    {
      ASSERT_NO_FATAL_FAILURE (expect_part (run, p, next[p], false));
    }
  temp_reader_close (&reader);
  temp_reader_open (&run.store, 3, false, &reader);
  ASSERT_EQ (temp_reader_next (run.thread_p, &reader, after, 64, &cnt), NO_ERROR);
  EXPECT_TRUE (std::equal (before, before + 64, after));
}

TEST (TempStore, VictimsAndTheShare)
{
  constexpr uint32_t PARTS = 16;
  std::mt19937 random (2);
  store_run run (PARTS, 4, 3 * MB);
  std::vector<uint32_t> next (PARTS, 0);
  std::vector<uint16_t> few = random_parts (random, 8000, PARTS);
  ASSERT_NO_FATAL_FAILURE (put (run, few, next));
  EXPECT_EQ (disk_bytes (run.store), 0u);

  // what does not fit goes to disk from few partitions: those that are there already go first
  size_t most = 0;
  uint32_t on_disk = 0;
  for (int i = 0; i < 24 && on_disk == 0; i++)
    {
      ASSERT_NO_FATAL_FAILURE (put (run, random_parts (random, 1000, PARTS), next));
      most = std::max (most, run.area.used_bytes);
      for (uint32_t p = 0; p < PARTS; p++)
	{
	  on_disk += run.store.parts[p].cluster_cnt > 0;
	}
    }
  EXPECT_GE (on_disk, 1u);
  EXPECT_LE (on_disk, 4u);
  EXPECT_LE (most, 3 * MB);

  // the share falls to less than a slot of 4 pages for each partition: slots of a page, and no more than one for each
  run.set_share (64 * 1024);
  ASSERT_NO_FATAL_FAILURE (put (run, random_parts (random, 1, PARTS), next));
  EXPECT_EQ (run.store.slot_pages, 1u);
  for (int i = 0; i < 20; i++)
    {
      ASSERT_NO_FATAL_FAILURE (put (run, random_parts (random, 1000, PARTS), next));
      EXPECT_LE (run.area.used_bytes, temp_store_floor_bytes (PARTS) + 64 * 1024);
      for (uint32_t p = 0; p < PARTS; p++)
	{
	  EXPECT_LE (run.store.parts[p].slot_cnt, 1u);
	}
    }
  for (uint32_t p = 0; p < PARTS; p++)
    {
      ASSERT_NO_FATAL_FAILURE (expect_part (run, p, next[p], p % 2 == 0));
    }
}

namespace
{
  // around the content of a page and of a slot of 4 pages
  uint32_t edge_length (uint32_t id)
  {
    const uint32_t payload = (uint32_t) DB_PAGESIZE - 32;
    const uint32_t lengths[] = { 12, payload - 4, payload, payload + 4, 4 * payload - 4, 4 * payload, 4 * payload + 4, 10 * payload, 16,
				 2 * payload, 40 * payload + 8, 12
			       };
    return lengths[id % (sizeof (lengths) / sizeof (lengths[0]))];
  }
}

TEST (TempStore, VictimsInTheirOrder)
{
  store_run run (3, 1, 64 * MB);
  const TEMP_STORE_PART *const parts = run.store.parts;
  std::vector<uint32_t> next (3, 0);
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (1000, 0), next));
  ASSERT_EQ (temp_store_write_out (run.thread_p, &run.store, 0), NO_ERROR);
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (400, 0), next));
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (2000, 1), next));
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (600, 2), next));
  ASSERT_GT (parts[0].slot_cnt, 2u);
  ASSERT_GT (parts[1].slot_cnt, 2 * parts[2].slot_cnt);
  run.set_share (run.area.used_bytes);

  // first the full slots of the one that is on disk already, though it has the fewest
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (200, 2), next));
  EXPECT_EQ (parts[0].slot_cnt, 1u);
  EXPECT_EQ (parts[1].cluster_cnt, 0u);
  EXPECT_EQ (parts[2].cluster_cnt, 0u);
  // it has none any more: then those of the one that has the most
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (500, 2), next));
  EXPECT_EQ (parts[1].slot_cnt, 1u);
  EXPECT_EQ (parts[2].cluster_cnt, 0u);
  for (uint32_t p = 0; p < 3; p++)
    {
      ASSERT_NO_FATAL_FAILURE (expect_part (run, p, next[p], true));
    }
}

TEST (TempStore, RecordsAcrossPages)
{
  for (size_t share :
       {
	       (size_t) 1, 64 * MB
       })
    {
      for (bool is_last :
	   {
		   false, true
	   })
	{
	  store_run run (2, 4, share);
	  std::vector<uint32_t> next (2, 0);
	  for (int i = 0; i < 36; i++)
	    {
	      ASSERT_NO_FATAL_FAILURE (put (run, { 0, 0, 1 }, next, edge_length));
	    }
	  EXPECT_EQ (disk_bytes (run.store) > 0, share == 1);
	  ASSERT_NO_FATAL_FAILURE (expect_part (run, 0, 72, is_last, 5, edge_length));
	  ASSERT_NO_FATAL_FAILURE (expect_part (run, 1, 36, is_last, 1000, edge_length));
	}
    }
}

TEST (TempStore, TellAndSeek)
{
  std::mt19937 random (3);
  store_run run (3, 2, 64 * MB);
  std::vector<uint32_t> next (3, 0);
  ASSERT_NO_FATAL_FAILURE (put (run, random_parts (random, 30000, 3), next));
  // partition 1 is on disk in part, 0 and 2 are in memory
  ASSERT_EQ (temp_store_write_out (run.thread_p, &run.store, 1), NO_ERROR);
  EXPECT_EQ (run.store.parts[1].slot_cnt, 0u);
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (3000, 1), next));

  struct told
  {
    uint32_t part, id;
    TEMP_READER_POS pos;
  };
  std::vector<told> places;
  std::vector<const char *> records (300);
  for (int pass = 0; pass < 3; pass++)
    {
      for (uint32_t p = 0; p < 3; p++)
	{
	  TEMP_READER reader;
	  uint32_t id = 0, got = 1;
	  temp_reader_open (&run.store, p, false, &reader);
	  while (got > 0)
	    {
	      told place = { p, id, {} };
	      temp_reader_tell (&reader, &place.pos);
	      places.push_back (place);
	      ASSERT_EQ (temp_reader_next (run.thread_p, &reader, records.data (), 1 + random () % 300, &got), NO_ERROR);
	      id += got;
	    }
	  ASSERT_EQ (id, next[p]);
	  // to places told in memory and on disk, in any order, also those told before the slots went to disk
	  for (int i = 0; i < 60; i++)
	    {
	      const told &place = places[random () % places.size ()];
	      if (place.part == p)
		{
		  temp_reader_seek (&reader, &place.pos);
		  ASSERT_NO_FATAL_FAILURE (expect_records (run, &reader, p, place.id, next[p], 40, length_of, 100));
		}
	    }
	  temp_reader_close (&reader);
	}
      // some of the slots, then all go to disk
      if (pass == 0)
	{
	  run.set_share (run.area.used_bytes / 2);
	  ASSERT_NO_FATAL_FAILURE (put (run, { 0 }, next));
	  EXPECT_GT (run.store.parts[0].cluster_cnt + run.store.parts[2].cluster_cnt, 0u);
	}
      else
	{
	  ASSERT_EQ (temp_store_write_out (run.thread_p, &run.store, 0), NO_ERROR);
	  ASSERT_EQ (temp_store_write_out (run.thread_p, &run.store, 2), NO_ERROR);
	}
    }
}

// a place at the end of a cluster is before the first record of the next one; to go back costs the read of one cluster
TEST (TempStore, SeekToTheEndOfACluster)
{
  store_run run (1, 1, 64 * MB);
  std::vector<uint32_t> next (1, 0);
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (5000, 0), next));
  for (bool on_disk :
       {
	       false, true
       })
    {
      if (on_disk)
	{
	  ASSERT_EQ (temp_store_write_out (run.thread_p, &run.store, 0), NO_ERROR);
	}
      TEMP_READER reader;
      std::vector<TEMP_READER_POS> places;
      std::vector<uint32_t> ids;
      std::vector<const char *> records (5000);
      uint32_t id = 0, got = 1;
      uint64_t one = 0;		// what the read of one cluster costs; a debug build looks at the file too for each page
      temp_reader_open (&run.store, 0, false, &reader);
      exec_test_reset_counts ();
      while (got > 0)
	{
	  ASSERT_EQ (temp_reader_next (run.thread_p, &reader, records.data (), 5000, &got), NO_ERROR);	// a whole cluster
	  one = one != 0 ? one : exec_test_get_count (EXEC_TEST_COUNTER_PAGE_FIX);
	  id += got;
	  places.emplace_back ();
	  ids.push_back (id);
	  temp_reader_tell (&reader, &places.back ());
	}
      ASSERT_GT (places.size (), 20u);
      EXPECT_EQ (one > 0, on_disk);
      for (size_t i = places.size (); i-- > 0;)
	{
	  temp_reader_seek (&reader, &places[i]);
	  exec_test_reset_counts ();
	  ASSERT_EQ (temp_reader_next (run.thread_p, &reader, records.data (), 1, &got), NO_ERROR);
	  ASSERT_EQ (got, ids[i] < 5000 ? 1u : 0u) << i;
	  EXPECT_LE (exec_test_get_count (EXEC_TEST_COUNTER_PAGE_FIX), 2 * one) << i;
	  if (got == 1)
	    {
	      ASSERT_NO_FATAL_FAILURE (expect_record (records[0], length_of (ids[i]), 0, ids[i]));
	    }
	}
      temp_reader_close (&reader);
    }
}

// a slot goes to disk while a reader is in it
TEST (TempStore, AReaderGoesOnWhenItsSlotWentToDisk)
{
  store_run run (2, 1, 64 * MB);
  std::vector<uint32_t> next (2, 0);
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (5000, 0), next));
  TEMP_READER reader;
  temp_reader_open (&run.store, 0, false, &reader);
  ASSERT_NO_FATAL_FAILURE (expect_records (run, &reader, 0, 0, 5000, 1, length_of, 1500));
  TEMP_READER_POS pos;
  temp_reader_tell (&reader, &pos);
  ASSERT_EQ (temp_store_write_out (run.thread_p, &run.store, 0), NO_ERROR);
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (5000, 1), next));	// into the memory of these slots
  ASSERT_NO_FATAL_FAILURE (expect_records (run, &reader, 0, 1500, 5000, 10));
  temp_reader_seek (&reader, &pos);
  ASSERT_NO_FATAL_FAILURE (expect_records (run, &reader, 0, 1500, 5000, 10));
}

// a partition is cut again and again: the pages that were read take the new records
TEST (TempStore, PagesAreUsedAgain)
{
  constexpr uint32_t PARTS = 8;
  std::mt19937 random (4);
  store_run run (4 * PARTS, 1, 1 * MB);
  std::vector<uint32_t> next (4 * PARTS, 0);
  ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (100000, 0), next));
  const uint64_t copy = run.store.parts[0].bytes / (DB_PAGESIZE - 32) + 1;	// a part of it is still in memory
  EXPECT_GT (copy, 700u);

  uint32_t from = 0;
  for (uint32_t level = 1; level < 4; level++)
    {
      // all records of partition `from`, with the numbers they have, go to 8 others and from there into one
      std::vector<uint32_t> cnt (PARTS, 0);
      TEMP_READER reader;
      const char *records[500];
      uint32_t got = 1, total = 0;
      temp_reader_open (&run.store, from, true, &reader);
      while (got > 0)
	{
	  ASSERT_EQ (temp_reader_next (run.thread_p, &reader, records, 500, &got), NO_ERROR);
	  for (uint32_t i = 0; i < got; i++, total++)
	    {
	      const uint32_t id = record_id (records[i]);
	      ASSERT_NO_FATAL_FAILURE (expect_record (records[i], length_of (id), 0, id));
	      ASSERT_EQ (temp_store_put_record (run.thread_p, &run.store, level * PARTS + id % PARTS, records[i]), NO_ERROR);
	      cnt[id % PARTS]++;
	    }
	}
      temp_reader_close (&reader);
      ASSERT_EQ (total, 100000u);
      from = (level - 1) * PARTS + 1;
      for (uint32_t p = 0; p < PARTS; p++)
	{
	  temp_reader_open (&run.store, level * PARTS + p, true, &reader);
	  total = 0;
	  do
	    {
	      ASSERT_EQ (temp_reader_next (run.thread_p, &reader, records, 500, &got), NO_ERROR);
	      for (uint32_t i = 0; i < got; i++, total++)
		{
		  const uint32_t id = record_id (records[i]);
		  ASSERT_EQ (id, total * PARTS + p);	// the order in which they came
		  ASSERT_NO_FATAL_FAILURE (expect_record (records[i], length_of (id), 0, id));
		  ASSERT_EQ (temp_store_put_record (run.thread_p, &run.store, from, records[i]), NO_ERROR);
		}
	    }
	  while (got > 0);
	  temp_reader_close (&reader);
	  ASSERT_EQ (total, cnt[p]);
	}
    }
  // the last cluster of a partition is not full, and each has the place of one more
  EXPECT_LE (run.store.max_page_cnt, copy + 4 * PARTS);
}

// a sort: runs that are added one by one and read side by side
TEST (TempStore, Runs)
{
  constexpr uint32_t RUNS = 40;
  std::vector<TEMP_READER> readers (RUNS);
  store_run run (1, 4, 1 * MB);
  std::vector<uint32_t> next (RUNS, 0);
  for (uint32_t r = 0; r < RUNS; r++)
    {
      uint32_t part = 0;
      if (r > 0)
	{
	  ASSERT_EQ (temp_store_add_part (&run.store, &part), NO_ERROR);
	}
      ASSERT_EQ (part, r);
      ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (3000, (uint16_t) r), next));
      ASSERT_EQ (temp_store_write_out (run.thread_p, &run.store, r), NO_ERROR);
      EXPECT_LE (run.area.used_bytes, 1 * MB);
    }
  for (uint32_t r = 0; r < RUNS; r++)
    {
      temp_reader_open (&run.store, r, true, &readers[r]);
    }
  for (uint32_t first = 0; first < 3000; first += 100)
    {
      for (uint32_t r = 0; r < RUNS; r++)
	{
	  ASSERT_NO_FATAL_FAILURE (expect_records (run, &readers[r], r, first, 3000, 1, length_of, 100));
	}
    }
  // the readers stay open: the store closes them
}

// the number of a run may have more than 16 bits
TEST (TempStore, MoreRunsThan65536)
{
  constexpr uint32_t RUNS = 65536 + 8;
  store_run run (1, 4, 64 * MB);
  char record[64];
  uint32_t part;
  for (uint32_t r = 1; r < RUNS; r++)
    {
      ASSERT_EQ (temp_store_add_part (&run.store, &part), NO_ERROR);
      ASSERT_EQ (part, r);
    }
  const uint32_t used[] = { 3, 65536 + 3, RUNS - 1 };
  for (uint32_t r : used)
    {
      fill_record (record, sizeof (record), r, r);
      ASSERT_EQ (temp_store_put_record (run.thread_p, &run.store, r, record), NO_ERROR);
    }
  for (uint32_t r : used)
    {
      EXPECT_EQ (run.store.parts[r].record_cnt, 1u) << r;
      TEMP_READER reader;
      const char *records[2];
      uint32_t got;
      temp_reader_open (&run.store, r, true, &reader);
      ASSERT_EQ (temp_reader_next (run.thread_p, &reader, records, 2, &got), NO_ERROR);
      ASSERT_EQ (got, 1u) << r;
      ASSERT_NO_FATAL_FAILURE (expect_record (records[0], sizeof (record), r, r));
      temp_reader_close (&reader);
    }
}

// the share falls between two records that are put one at a time
TEST (TempStore, OneRecordAtATimeKeepsToTheShare)
{
  store_run run (4, 4, 64 * MB);
  char record[64];
  uint32_t id = 0;
  for (; id < 40000; id++)
    {
      fill_record (record, sizeof (record), id % 4, id);
      ASSERT_EQ (temp_store_put_record (run.thread_p, &run.store, id % 4, record), NO_ERROR);
    }
  EXPECT_EQ (run.store.write_cnt, 0u);
  run.set_share (512 * 1024);
  fill_record (record, sizeof (record), id % 4, id);
  ASSERT_EQ (temp_store_put_record (run.thread_p, &run.store, id % 4, record), NO_ERROR);
  EXPECT_LE (run.area.used_bytes, 512u * 1024);
  EXPECT_GT (run.store.write_cnt, 0u);
}

TEST (TempStore, PutBatchWritesTheRecordsOfRows)
{
  constexpr uint32_t PARTS = 8;
  store_run run (PARTS, 2, 256 * 1024);
  rowset_buffer from (out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR }, 1024)), to (out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR },
      1024));
  ROWSET *const rs = from.rs (), *const back = to.rs ();
  std::vector<ROW_FORMAT_COL> room (2);
  ROW_FORMAT format;
  ASSERT_TRUE (row_format_init (&format, room.data (), rs->cols, 2, true, 0));
  const std::string text (5000, 'q');
  std::vector<std::vector<int64_t>> expected (PARTS);
  for (int64_t first = 0; first < 50 * 1024; first += 1024)
    {
      uint16_t rows[1024], parts[1024];
      uint64_t hash[1024];
      uint32_t cnt = 0;
      rowset_reset (rs);
      rs->cnt = 1024;
      rowset_mask_fill (rs);
      for (uint32_t r = 0; r < 1024; r++)
	{
	  const int64_t id = first + r;
	  ((int64_t *) rs->cols[0]->data)[r] = id;
	  ((ROWSET_SLICE *) rs->cols[1]->data)[r] = ROWSET_SLICE { text.data (), (uint32_t) (id % 97 == 0 ? 5000 : id % 50), 0 };
	  rs->cols[0]->null_bits[r / 64] &= ~ ((uint64_t) 1 << (r % 64));
	  rs->cols[1]->null_bits[r / 64] &= ~ ((uint64_t) 1 << (r % 64));
	  hash[r] = (uint64_t) id * 0x9e3779b97f4a7c15ULL;
	  if (r % 5 != 3)
	    {
	      rows[cnt] = (uint16_t) r;
	      parts[cnt] = (uint16_t) (hash[r] >> 61);
	      expected[parts[cnt++]].push_back (id);
	    }
	}
      ASSERT_EQ (temp_store_put_batch (run.thread_p, &run.store, &format, rs->cols, rows, cnt, hash, parts), NO_ERROR);
      ASSERT_EQ (pgbuf_get_hold_count (run.thread_p), run.hold_base);
    }
  EXPECT_GT (disk_bytes (run.store), 1 * MB);
  for (uint32_t p = 0; p < PARTS; p++)
    {
      TEMP_READER reader;
      const char *records[1024];
      uint32_t got;
      size_t at = 0;
      temp_reader_open (&run.store, p, false, &reader);
      do
	{
	  ASSERT_EQ (temp_reader_next (run.thread_p, &reader, records, 1024, &got), NO_ERROR);
	  row_format_read (&format, records, got, 0, 2, back->cols);
	  for (uint32_t i = 0; i < got; i++, at++)
	    {
	      const int64_t id = ((const int64_t *) back->cols[0]->data)[i];
	      const ROWSET_SLICE *const slice = (const ROWSET_SLICE *) back->cols[1]->data + i;
	      ASSERT_LT (at, expected[p].size ());
	      ASSERT_EQ (id, expected[p][at]);
	      ASSERT_EQ (row_record_hash (records[i]), (uint64_t) id * 0x9e3779b97f4a7c15ULL);
	      ASSERT_EQ (std::string (slice->ptr, slice->len), text.substr (0, id % 97 == 0 ? 5000 : id % 50));
	    }
	}
      while (got > 0);
      EXPECT_EQ (at, expected[p].size ());
      temp_reader_close (&reader);
    }
}

TEST (TempStore, ThePlan)
{
  const size_t page = DB_PAGESIZE;
  ASSERT_EQ (IO_PAGESIZE, 16384) << "the plans are for this size";
  struct
  {
    size_t area;
    uint64_t input;
    uint32_t parts, slot_pages;
  } const plans[] =
  {
    { temp_store_floor_bytes (8), 0, 8, 1 },
    { 2 * MB, 0, 8, 4 },
    { 2 * MB, 100 * MB, 64, 1 },
    { 2 * MB, 30 * MB, 16, 4 },
    { 5 * MB, 1ULL << 40, 64, 2 },
    { 64 * MB, 1ULL << 40, 64, 4 },
    { 1024 * MB, 4096ULL * MB, 8, 4 },
  };
  for (const auto &plan : plans)
    {
      uint32_t parts, slot_pages;
      temp_store_plan (plan.area, plan.input, &parts, &slot_pages);
      EXPECT_EQ (parts, plan.parts) << plan.area << " for " << plan.input;
      EXPECT_EQ (slot_pages, plan.slot_pages) << plan.area << " for " << plan.input;
      EXPECT_TRUE (slot_pages == 1 || parts * slot_pages * page * 3 / 2 <= plan.area);
    }
  EXPECT_LE (temp_store_floor_bytes (8), 9 * page + 2048);
}

// the pages in the file count for the node that ran when the store was opened, not for the one that ends it
TEST (TempStore, ItsPagesCountForTheNodeThatOpenedIt)
{
  ROW_SOURCE plan[2] = {};
  ROW_SOURCE_STATE states[2] = {};
  QEXEC_NODE_STATS nodes[2] = {};
  QEXEC_TRACE trace = { 2, nodes };
  QUERY_EXEC_CTX ctx = {};
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  for (uint32_t i = 0; i < 2; i++)
    {
      plan[i].node_id = i;
      states[i].plan = &plan[i];
    }
  ctx.trace = &trace;
  for (uint32_t cnt :
       {
	       10u, 20000u
       })
    {
      uint64_t pages;
      nodes[1].temp_bytes = 0;
      thread_p->exec_ctx = &ctx;
      ctx.running = &states[1];
      {
	store_run run (2, 1, cnt == 10 ? 1 * MB : 1);
	std::vector<uint32_t> next (2, 0);
	ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (cnt, 0), next));
	ASSERT_NO_FATAL_FAILURE (expect_part (run, 0, cnt, true));
	pages = run.store.max_page_cnt;
	EXPECT_EQ (pages > 0, cnt > 10);
	ctx.running = &states[0];
      }
      thread_p->exec_ctx = nullptr;
      EXPECT_EQ (nodes[1].temp_bytes, pages * DB_PAGESIZE);
      EXPECT_EQ (nodes[0].temp_bytes, 0u);
    }
}

TEST (TempStoreTde, TheFileFollowsTheQuery)
{
  VFID plain = VFID_INITIALIZER;
  bool is_reused = false;
  // without TDE first: the cache of temp files keeps the algorithm of a file that it hands to the next query
  for (bool tde :
       {
	       false, true, false
       })
    {
      store_run run (2, 4, 512 * 1024, tde);
      std::vector<uint32_t> next (2, 0);
      ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (10000, 1), next));
      ASSERT_NE (run.store.file, nullptr);
      EXPECT_EQ (run.store.file->tde_encrypted, tde);
      const TDE_ALGORITHM expected = tde ? (TDE_ALGORITHM) prm_get_integer_value (PRM_ID_TDE_DEFAULT_ALGORITHM) :
				     TDE_ALGORITHM_NONE;
      TDE_ALGORITHM algo = TDE_ALGORITHM_NONE;
      ASSERT_EQ (file_get_tde_algorithm (run.thread_p, &run.store.file->temp_vfid, PGBUF_UNCONDITIONAL_LATCH, &algo),
		 NO_ERROR);
      if (tde)
	{
	  EXPECT_NE (algo, TDE_ALGORITHM_NONE);
	  EXPECT_EQ (algo, expected);
	  is_reused = VFID_EQ (&plain, &run.store.file->temp_vfid);
	}
      else if (VFID_ISNULL (&plain))
	{
	  plain = run.store.file->temp_vfid;
	}
      EXPECT_EQ (run.store.tde_algo, expected);

      // each page of the chain says it too, whatever it was before
      VPID vpid = run.store.parts[1].first_vpid;
      uint32_t pages = 0;
      while (!VPID_ISNULL (&vpid))
	{
	  PAGE_PTR page = pgbuf_fix (run.thread_p, &vpid, OLD_PAGE, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
	  ASSERT_NE (page, nullptr);
	  EXPECT_EQ (pgbuf_get_tde_algorithm (page), expected);
	  memcpy (&vpid, page, sizeof (vpid));	// the next page of the cluster
	  pgbuf_unfix (run.thread_p, page);
	  pages++;
	}
      EXPECT_EQ (pages, 4u);
      ASSERT_NO_FATAL_FAILURE (expect_part (run, 1, 10000, false));
    }
  EXPECT_TRUE (is_reused) << "the query with TDE did not get the file that the other query gave back";
}

namespace
{
  // the temp files a statement gave back, by whether they were encrypted
  int files_encrypted, files_plain;

  void see_retired_file (size_t vfid)
  {
    TDE_ALGORITHM algo = TDE_ALGORITHM_NONE;
    EXPECT_EQ (file_get_tde_algorithm (thread_get_thread_entry_info (), reinterpret_cast<const VFID *> (vfid),
				       PGBUF_UNCONDITIONAL_LATCH, &algo), NO_ERROR);
    (algo == TDE_ALGORITHM_NONE ? files_plain : files_encrypted)++;
  }

  void see_files_of (const char *arm, const std::string &sql)
  {
    ASSERT_EQ (run_sql (arm).error, NO_ERROR);
    files_encrypted = files_plain = 0;
    exec_test_set_call (EXEC_TEST_CALL_TEMP_FILE_RETIRE, see_retired_file);
    const sql_result result = run_sql (sql.c_str ());
    exec_test_set_call (EXEC_TEST_CALL_TEMP_FILE_RETIRE, nullptr);
    ASSERT_EQ (result.error, NO_ERROR) << sql;
    EXPECT_GT (result.rows.size (), 0u) << sql;
    printf ("  %d encrypted, %d plain: %s\n", files_encrypted, files_plain, sql.c_str ());
  }
}

TEST (TempStoreTde, StatementsOfBothExecutors)
{
  // no file goes to the cache, so none comes with the algorithm of an earlier statement
  const int cached_pages = prm_get_integer_value (PRM_ID_MAX_PAGES_IN_TEMP_FILE_CACHE);
  prm_set_integer_value (PRM_ID_MAX_PAGES_IN_TEMP_FILE_CACHE, 0);

  const std::string rows =
	  " AS SELECT ROWNUM a, MOD (ROWNUM * 7919, 20011) b, RPAD (CAST (ROWNUM AS VARCHAR), 100, 'x') s"
	  " FROM db_class x, db_class y, db_class z LIMIT 20000";
  ASSERT_EQ (run_sql (("CREATE TABLE plain_t (a INT, b INT, s VARCHAR (100))" + rows).c_str ()).error,
	     NO_ERROR) << er_msg ();
  ASSERT_EQ (run_sql (("CREATE TABLE tde_t (a INT, b INT, s VARCHAR (100)) ENCRYPT" + rows).c_str ()).error, NO_ERROR)
      << er_msg ();
  ASSERT_EQ (db_commit_transaction (), NO_ERROR);

  const int sort_buffers = prm_get_integer_value (PRM_ID_SR_NBUFFERS);
  const UINT64 hash_bytes = prm_get_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE);
  const UINT64 agg_bytes = prm_get_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE);
  prm_set_integer_value (PRM_ID_SR_NBUFFERS, 8);
  prm_set_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE, 128 * 1024);
  prm_set_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE, 128 * 1024);

  for (const char *arm :
       {
	       ARM_LEGACY_EXECUTOR, ARM_ROW_SOURCE_EXECUTOR
       })
    {
      for (const char *sql :
	   {
		   "SELECT a, s FROM %t ORDER BY b",	// a sort, then its result
		   "SELECT /*+ USE_HASH */ x.a, y.s FROM %t x, %t y WHERE x.b = y.b",	// a hash join with partitions
		   "SELECT s, COUNT (*) FROM %t GROUP BY s",	// a hash GROUP BY that spills
		   "SELECT a, ROW_NUMBER () OVER (PARTITION BY MOD (a, 7) ORDER BY s) FROM %t",
		   "SELECT s FROM %t UNION SELECT s FROM %t",
		   "WITH c AS (SELECT a, b, s FROM %t WHERE a > 5) SELECT a, s FROM c UNION ALL SELECT b, s FROM c"
	   })
	{
	  for (const char *table :
	       { "plain_t", "tde_t"
	       })
	    {
	      std::string text = sql;
	      for (size_t at; (at = text.find ("%t")) != std::string::npos;)
		{
		  text.replace (at, 2, table);
		}
	      see_files_of (arm, text);
	      const bool tde = std::string (table) == "tde_t";
	      EXPECT_GT (tde ? files_encrypted : files_plain, 0) << text;
	      EXPECT_EQ (tde ? files_plain : files_encrypted, 0) << text;
	    }
	}
    }

  prm_set_integer_value (PRM_ID_MAX_PAGES_IN_TEMP_FILE_CACHE, cached_pages);
  prm_set_integer_value (PRM_ID_SR_NBUFFERS, sort_buffers);
  prm_set_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE, hash_bytes);
  prm_set_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE, agg_bytes);
  EXPECT_EQ (run_sql (ARM_LEGACY_EXECUTOR).error, NO_ERROR);
}


TEST (TempStoreCleanup, AnErrorAtEachWriteAndRead)
{
  for (EXEC_TEST_FAIL_POINT point :
       {
	       EXEC_TEST_FAIL_SPILL_WRITE, EXEC_TEST_FAIL_SPILL_READ
       })
    {
      for (uint64_t passes = 0; passes < 40; passes += 1 + passes / 3)
	{
	  store_run run (4, 2, 300 * 1024);
	  std::mt19937 random (5);
	  int error = NO_ERROR;
	  exec_test_fail_after (point, passes);
	  for (int i = 0; i < 40000 && error == NO_ERROR; i++)
	    {
	      std::vector<char> record (length_of ((uint32_t) i));
	      fill_record (record.data (), (uint32_t) record.size (), 0, (uint32_t) i);
	      error = temp_store_put_record (run.thread_p, &run.store, random () % 4, record.data ());
	    }
	  TEMP_READER reader;
	  if (point == EXEC_TEST_FAIL_SPILL_READ)
	    {
	      ASSERT_EQ (error, NO_ERROR);
	      for (uint32_t p = 0; p < 4 && error == NO_ERROR; p++)
		{
		  const char *records[100];
		  uint32_t got = 1;
		  temp_reader_open (&run.store, p, passes % 2 == 0, &reader);
		  while (error == NO_ERROR && got > 0)
		    {
		      error = temp_reader_next (run.thread_p, &reader, records, 100, &got);
		    }
		  if (error == NO_ERROR)
		    {
		      temp_reader_close (&reader);
		    }
		}
	    }
	  exec_test_disarm (point);
	  EXPECT_EQ (error, ER_GENERIC_ERROR) << passes;
	  EXPECT_EQ (run.files (), passes == 0 && point == EXEC_TEST_FAIL_SPILL_WRITE ? 0 : 1);
	  er_clear ();
	}
    }
}

TEST (TempStoreCleanup, AnInterrupt)
{
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  for (bool in_read :
       {
	       false, true
       })
    {
      store_run run (2, 4, 1);
      std::vector<uint32_t> next (2, 0);
      ASSERT_NO_FATAL_FAILURE (put (run, std::vector<uint16_t> (20000, 0), next));
      std::vector<char> record (1000);
      fill_record (record.data (), 1000, 0, 0);
      logtb_set_tran_index_interrupt (thread_p, LOG_FIND_THREAD_TRAN_INDEX (thread_p), true);
      int error = NO_ERROR;
      TEMP_READER reader;	// the store closes it
      if (in_read)
	{
	  const char *records[100];
	  uint32_t got = 1;
	  temp_reader_open (&run.store, 0, false, &reader);
	  while (error == NO_ERROR && got > 0)
	    {
	      error = temp_reader_next (thread_p, &reader, records, 100, &got);
	    }
	}
      for (int i = 0; i < 10000 && !in_read && error == NO_ERROR; i++)
	{
	  error = temp_store_put_record (thread_p, &run.store, 1, record.data ());
	}
      logtb_set_tran_index_interrupt (thread_p, LOG_FIND_THREAD_TRAN_INDEX (thread_p), false);
      EXPECT_EQ (error, ER_INTERRUPTED);
      er_clear ();
    }
}

// an item of its own: the server takes the limit when it starts
TEST (TempStoreLimit, TheTempSpaceEnds)
{
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  const uint64_t most = (uint64_t) prm_get_integer_value (PRM_ID_BOSR_MAXTMP_PAGES);
  ASSERT_LT (most, 100000u) << "CUBRID_TEMP_FILE_MAX_SIZE_IN_PAGES";
  for (int time = 0; time < 2; time++)
    {
      store_run run (2, 4, 1);
      std::vector<char> record (15000);
      fill_record (record.data (), 15000, 0, 0);
      int error = NO_ERROR;
      while (error == NO_ERROR && run.store.page_cnt <= most)
	{
	  error = temp_store_put_record (thread_p, &run.store, 0, record.data ());
	}
      EXPECT_NE (error, NO_ERROR);
      EXPECT_EQ (error, er_errid ());
      EXPECT_GT (run.store.page_cnt, most / 2);	// also the second time: the first store gave its pages back
      printf ("  the limit of %lu pages gives error %d after %lu pages\n", (unsigned long) most, error,
	      (unsigned long) run.store.page_cnt);
      er_clear ();
    }
}

TEST (TempStoreCleanup, CloseTwiceOrNeverOpened)
{
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  TEMP_STORE never = {};
  temp_store_close (thread_p, &never);
  TEMP_READER no_reader = {};
  temp_reader_close (&no_reader);

  store_run run (3, 4, 1 * MB);
  std::vector<uint32_t> next (3, 0);
  ASSERT_NO_FATAL_FAILURE (put (run, { 2, 2, 1 }, next));
  TEMP_READER reader;
  temp_reader_open (&run.store, 2, true, &reader);
  ASSERT_NO_FATAL_FAILURE (expect_records (run, &reader, 2, 0, 2, 1, length_of, 1));
  run.close ();
  run.close ();
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
