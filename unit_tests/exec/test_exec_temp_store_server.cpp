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
 * test_exec_temp_store_server.cpp - pages of a temp store that are used again, while the threads of the page buffer flush (CBRD-28929)
 *
 * Each of four threads has a store of its own and copies its records from one partition to the next, with new content in each round.
 * The reader gives a page back when it has read it, and the writer takes it for the next round, while the page buffer, which is much
 * smaller than the stores, writes the pages of both rounds. Old content that comes back is seen, for the bytes of a record follow from
 * its round. The test proves something only when a page was given back while its flush was under way: it counts these.
 */

#include "gtest/gtest.h"

#include "exec_server_mode_env.hpp"
#include "exec_temp_records.hpp"

#include <atomic>
#include <chrono>
#include <vector>

#include "exec_test_hooks.h"
#include "file_manager.h"
#include "page_buffer.h"
#include "temp_store.h"

using namespace exec_test;

namespace
{
  constexpr uint32_t LENGTH = 1200;
  // the largest store, of 36 MB, keeps the page buffer of 16 MB writing; the others read a page about when it is its turn
  constexpr uint32_t RECORDS[] = { 2000, 4000, 8000, 30000 };

  void copy_rounds (THREAD_ENTRY *thread_p, uint32_t seed, uint32_t record_cnt, std::atomic<uint64_t> &in_flush,
		    uint32_t *rounds)
  {
    test_query query (false);
    TEMP_STORE store = {};
    uint32_t round = seed * 1000;
    ASSERT_EQ (temp_store_open (thread_p, &store, query.id (), query.heap_id (), nullptr, 2, 1), NO_ERROR);
    std::vector<char> record (LENGTH);
    for (uint32_t id = 0; id < record_cnt; id++)
      {
	fill_record (record.data (), LENGTH, round, id);
	ASSERT_EQ (temp_store_put_record (thread_p, &store, 0, record.data ()), NO_ERROR);
	if (id % 100 == 99)
	  {
	    ASSERT_EQ (temp_store_write_out (thread_p, &store, 0), NO_ERROR);
	  }
      }
    const uint64_t copy = store.max_page_cnt;
    const auto start = std::chrono::steady_clock::now ();
    exec_test_reset_counts ();
    // 3 seconds, and longer on a host where it did not happen often by then
    while (std::chrono::steady_clock::now () < start + std::chrono::seconds (in_flush.load () < 20 ? 15 : 3))
      {
	const uint32_t from = *rounds % 2;
	TEMP_READER reader;
	const char *records[64];
	uint32_t id = 0, got = 1;
	temp_reader_open (&store, from, true, &reader);
	while (got > 0)
	  {
	    ASSERT_EQ (temp_reader_next (thread_p, &reader, records, 64, &got), NO_ERROR);
	    for (uint32_t i = 0; i < got; i++, id++)
	      {
		ASSERT_NO_FATAL_FAILURE (expect_record (records[i], LENGTH, round, id)) << "round " << *rounds;
		fill_record (record.data (), LENGTH, round + 1, id);
		ASSERT_EQ (temp_store_put_record (thread_p, &store, 1 - from, record.data ()), NO_ERROR);
	      }
	    ASSERT_EQ (temp_store_write_out (thread_p, &store, 1 - from), NO_ERROR);
	  }
	ASSERT_EQ (id, record_cnt);
	temp_reader_close (&reader);
	round++;
	(*rounds)++;
	in_flush += exec_test_get_count (EXEC_TEST_COUNTER_DISCARD_IN_FLUSH);
	exec_test_reset_counts ();
      }
    EXPECT_LE (store.max_page_cnt, copy * 5 / 4);	// the pages were used again
    temp_store_close (thread_p, &store);
    EXPECT_EQ (query.temp_files (), 0);
  }
}

TEST (TempStoreServer, UsedAgainPagesHoldTheNewContent)
{
  constexpr int THREADS = 4;
  std::atomic<uint64_t> in_flush { 0 };
  uint32_t rounds[THREADS] = {};
  run_together (THREADS, [&] (THREAD_ENTRY *thread_p, int i)
  {
    copy_rounds (thread_p, (uint32_t) i + 1, RECORDS[i], in_flush, &rounds[i]);
  });
  printf ("  rounds %u %u %u %u, %lu pages given back while their flush was under way\n", rounds[0], rounds[1], rounds[2],
	  rounds[3],
	  (unsigned long) in_flush.load ());
  EXPECT_GT (in_flush.load (), 0u);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
