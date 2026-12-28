/*
 *
 * Copyright 2016 CUBRID Corporation
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *       http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 */

/*
 * test_exec_work_memory.cpp - the grant of a work area, which goes down and up again (CBRD-28932)
 *
 * WorkMemory.AGrantComesBack: a grant that other areas or a full target have made smaller is raised again when the
 * operator wants more and there is room.
 * WorkMemory.AnAreaThatEndsItsGrowthLeavesTheShares: an area that will not grow again has no part in what the others get.
 * WorkMemory.ATableCountsAndGivesBackItsBuffers: the bytes a hash GROUP BY's groups are said to take are those of its work
 * buffers; a shrink takes the newest buffers and the groups in them, and leaves the others as they are.
 * WorkMemory.ATableShrinksAgainAndAgain: two shrinks in a row, one that an eviction ends with an error, and one to
 * nothing with new groups after it, for groups whose key and first tuple are outside of the buffers.
 * WorkMemory.AGrantWithoutRoomCostsNoWrite: an ask within the reservation, and one that cannot be given, write no shared
 * word.
 * WorkMemory.AManualGrantStays: with work_memory_policy=manual neither happens.
 * WorkMemory.WorkersShareHalfOfTheTarget: what an area of a parallel worker may have follows the number of the workers as
 * they come and go; what they leave goes to the other areas.
 * WorkMemory.AShareOfAnEarlierMomentDoesNotStay: the areas change while a thread is between its look at them and the store of
 * the share; the share that the others get then is of the areas that are there.
 * WorkMemory.AShareOfWorkersThatMoveDoesNotStay: the same for the areas of workers whose part has become smaller.
 * WorkMemory.AShareThatIsLeftOldIsMadeByAnAsk: areas come and go in every round of the thread that makes the share; it leaves, and
 * the next ask gets the share of the areas that are there.
 * WorkMemory.AShareCountsAnAreaThatStarts: a share that another thread makes while an area starts is of that area too.
 * WorkMemory.AShareFollowsWhatTheAreasMayTake: one large area that goes gives its part to the other large one, however many
 * small ones there are.
 * WorkMemory.LanesAskAtOnce: lanes that share an area ask while areas and workers come and go; the reservation stays within
 * the grant, and nothing stays reserved at the end.
 */

#include "gtest/gtest.h"

#include "exec_server_mode_env.hpp"

#include <atomic>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include <pthread.h>

#include "dbtype.h"
#include "exec_test_hooks.h"
#include "language_support.h"
#include "memory_hash.h"
#include "query_aggregate.hpp"
#include "runtime_memory.h"
#include "work_memory.h"

using namespace exec_test;

namespace
{
  const size_t MB = 1024 * 1024;

  // use_system_malloc (the _mc items of a debug build) gives threads no heap that an account counts them by
  bool threads_are_counted ()
  {
#if defined (NDEBUG)
    return true;
#else
    return !prm_get_bool_value (PRM_ID_USE_SYSTEM_MALLOC);
#endif
  }

  // the parameters of one test
  class memory_params
  {
    public:
      memory_params (size_t target, size_t limit, int policy)
      {
	set (target, limit, policy);
      }
      ~memory_params ()
      {
	set (0, PRM_RUNTIME_MEMORY_LIMIT_AUTO, WORKMEM_POLICY_AUTO);
      }

    private:
      void set (size_t target, size_t limit, int policy)
      {
	SYSPRM_ASSIGN_VALUE assignments[3] = {};
	assignments[0].prm_id = PRM_ID_RUNTIME_MEMORY_TARGET;
	assignments[0].value.bi = target;
	assignments[0].next = &assignments[1];
	assignments[1].prm_id = PRM_ID_RUNTIME_MEMORY_LIMIT;
	assignments[1].value.bi = limit;
	assignments[1].next = &assignments[2];
	assignments[2].prm_id = PRM_ID_WORK_MEMORY_POLICY;
	assignments[2].value.i = policy;
	sysprm_change_parameter_values (assignments, false, true);
      }
  };

  // an area of the test: its memory is only told, not taken
  struct test_area
  {
    workmem_area_t area = {};

    size_t acquire (size_t max_bytes, bool reserve_all = false, rtmem_query_account_t *acc = nullptr)
    {
      return workmem_area_acquire (&area, true, reserve_all, 0, max_bytes, acc);
    }
    size_t ask (size_t bytes)
    {
      const size_t got = workmem_area_check_grant (&area, bytes);
      EXPECT_LE (area.reserved_bytes, area.grant_bytes);
      return got;
    }
    void release ()
    {
      workmem_area_release (&area);
    }
  };

  uint64_t writes_of (int asks, test_area &area, size_t bytes)
  {
    const uint64_t before = exec_test_get_count (EXEC_TEST_COUNTER_WORK_MEMORY_WRITE);
    for (int i = 0; i < asks; i++)
      {
	(void) area.ask (bytes);
      }
    return exec_test_get_count (EXEC_TEST_COUNTER_WORK_MEMORY_WRITE) - before;
  }

  // nothing of an earlier area is left in the counts: two areas have half of the target each, and one may have the whole
  // target but for what a small one may take
  void expect_all_given_back (size_t target)
  {
    test_area small, large, other;
    (void) large.acquire (target);
    (void) other.acquire (target);
    EXPECT_LE (large.ask (target), target / 2);
    EXPECT_GE (large.ask (target), target / 2 - 4 * MB);
    other.release ();
    large.release ();
    (void) small.acquire (1 * MB);
    (void) large.acquire (target);
    EXPECT_GE (large.ask (target), target - 8 * MB);
    large.release ();
    small.release ();
  }

  // the calling thread works for the statement of account as a parallel worker of leader
  class worker_of
  {
    public:
      worker_of (THREAD_ENTRY *thread_p, THREAD_ENTRY *leader, rtmem_query_account_t *account)
	: m_thread_p (thread_p)
	, m_prev (thread_p->m_px_orig_thread_entry)
	, m_guard (thread_p->private_heap_id, account)
      {
	thread_p->m_px_orig_thread_entry = leader;
      }
      ~worker_of ()
      {
	m_thread_p->m_px_orig_thread_entry = m_prev;
      }

    private:
      THREAD_ENTRY *m_thread_p;
      cubthread::entry *m_prev;
      rtmem_worker_guard m_guard;
  };

  class barrier
  {
    public:
      explicit barrier (int count)
      {
	pthread_barrier_init (&m_barrier, nullptr, count);
      }
      ~barrier ()
      {
	pthread_barrier_destroy (&m_barrier);
      }
      void wait ()
      {
	(void) pthread_barrier_wait (&m_barrier);
      }

    private:
      pthread_barrier_t m_barrier;
  };
}

TEST (WorkMemory, AGrantComesBack)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  run_together (1, [] (THREAD_ENTRY *, int)
  {
    test_area area;
    EXPECT_EQ (area.acquire (32 * MB), 32 * MB);
    EXPECT_GE (area.ask (4 * MB), 4 * MB);

    // 63 others that may take as much: a share is 1 MB
    std::vector<test_area> others (63);
    for (test_area &other : others)
      {
	(void) other.acquire (32 * MB);
      }
    EXPECT_LE (area.ask (4 * MB), 64 * MB / 52);
    for (test_area &other : others)
      {
	other.release ();
      }
    EXPECT_GE (area.ask (4 * MB), 4 * MB);
    EXPECT_EQ (area.area.grant_bytes, 32 * MB);
    EXPECT_GE (area.area.reserved_bytes, 4 * MB);
    EXPECT_LT (area.area.reserved_bytes, 32 * MB);

    // one that holds nearly all: the ask gets what is left, and all of it when that one has gone
    test_area hog;
    (void) hog.acquire (64 * MB, true);
    const size_t with_hog = area.ask (32 * MB);
    EXPECT_LT (with_hog, 32 * MB);
    hog.release ();
    EXPECT_EQ (area.ask (32 * MB), 32 * MB);
    EXPECT_EQ (area.area.reserved_bytes, 32 * MB);

    // an area that has ended its growth, and one whose memory is a buffer of fixed size, stay
    workmem_area_finish_growth (&area.area);
    const size_t kept = area.area.reserved_bytes;
    (void) workmem_area_check_grant (&area.area, 32 * MB);
    EXPECT_EQ (area.area.reserved_bytes, kept);
    area.release ();
    expect_all_given_back (64 * MB);
  });
}

TEST (WorkMemory, AnAreaThatEndsItsGrowthLeavesTheShares)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  run_together (1, [] (THREAD_ENTRY *, int)
  {
    std::vector<test_area> built (8);
    for (test_area &area : built)
      {
	(void) area.acquire (1 * MB);
      }
    for (test_area &area : built)
      {
	workmem_area_finish_growth (&area.area);
      }
    expect_all_given_back (64 * MB);
    for (test_area &area : built)
      {
	area.release ();
      }
    expect_all_given_back (64 * MB);
  });
}

namespace
{
  struct group
  {
    cubquery::aggregate_hash_key *key;
    cubquery::aggregate_hash_value *value;
    int number;
  };

  int evict_group (cubquery::aggregate_hash_key *key, cubquery::aggregate_hash_value *value, void *arg)
  {
    std::vector<group> &groups = *static_cast<std::vector<group> *> (arg);
    group &g = groups[db_get_int (key->values[0])];
    EXPECT_EQ (g.key, key);
    EXPECT_EQ (g.value, value);
    g.key = nullptr;
    return qdata_free_agg_hentry (key, value, thread_get_thread_entry_info ());
  }
}

TEST (WorkMemory, ATableCountsAndGivesBackItsBuffers)
{
  run_together (1, [] (THREAD_ENTRY *thread_p, int)
  {
    const int GROUPS = 20000;
    DB_VALUE number, *values[1] = { &number };
    cubquery::aggregate_hash_key key = {};
    std::vector<group> groups (GROUPS);
    struct agg_group_slab *slab = qdata_slab_create (thread_p, 1, 0, 32);
    ASSERT_NE (slab, nullptr);
    key.val_count = 1;
    key.values = values;
    size_t estimated = 0;
    auto add = [&] (int i)
    {
      db_make_int (&number, i);
      groups[i].number = i;
      ASSERT_EQ (qdata_slab_new_group (thread_p, slab, &key, nullptr, 24, &groups[i].key, &groups[i].value), NO_ERROR);
      memset (groups[i].value->first_tuple.tpl, i & 0x7f, 24);
    };
    for (int i = 0; i < GROUPS; i++)
      {
	add (i);
	estimated += qdata_get_agg_hkey_size (groups[i].key) + qdata_get_agg_hvalue_size (groups[i].value, false);
      }

    // what is told is what the buffers have, but for the unused end of each, the table's entries and the keys' 4 bytes
    const size_t chunk = qdata_slab_chunk_bytes (slab);
    const size_t all_bytes = qdata_get_agg_table_bytes (slab, GROUPS, estimated);
    const size_t in_buffers = all_bytes - GROUPS * (sizeof (HENTRY) + 4);
    EXPECT_LE (in_buffers, qdata_slab_bytes (slab));
    EXPECT_GE (in_buffers + chunk + qdata_slab_bytes (slab) / 100, qdata_slab_bytes (slab));
    EXPECT_GT (qdata_slab_bytes (slab), estimated);

    // every third group goes, then buffers until three are left
    for (int i = 0; i < GROUPS; i += 3)
      {
	ASSERT_EQ (evict_group (groups[i].key, groups[i].value, &groups), NO_ERROR);
      }
    ASSERT_GT (qdata_slab_bytes (slab), 8 * chunk);
    ASSERT_EQ (qdata_slab_shrink (slab, 3 * chunk + 1, evict_group, &groups), NO_ERROR);
    EXPECT_EQ (qdata_slab_bytes (slab), 3 * chunk);

    // the groups that came first are there as they were
    int kept = 0;
    size_t kept_estimated = 0;
    bool gone = false;
    for (const group &g : groups)
      {
	if (g.number % 3 != 0)
	  {
	    EXPECT_FALSE (gone && g.key != nullptr);
	    gone = gone || g.key == nullptr;
	  }
	if (g.key != nullptr)
	  {
	    kept++;
	    kept_estimated += qdata_get_agg_hkey_size (g.key) + g.value->curr_size;
	    EXPECT_EQ (db_get_int (g.key->values[0]), g.number);
	    EXPECT_EQ (g.value->first_tuple.tpl[23], (char) (g.number & 0x7f));
	  }
      }
    EXPECT_GT (kept, 0);
    EXPECT_LE (qdata_get_agg_table_bytes (slab, kept, 0), 3 * chunk + kept * sizeof (HENTRY));
    // as many bytes a group as before
    EXPECT_EQ (qdata_get_agg_table_bytes (slab, kept, kept_estimated) * GROUPS, all_bytes * kept);

    // the places of the groups that went are taken first
    for (int i = 0, n = kept / 3; i < GROUPS && n > 0; i += 3, n--)
      {
	add (i);
      }
    EXPECT_EQ (qdata_slab_bytes (slab), 3 * chunk);

    ASSERT_EQ (qdata_slab_shrink (slab, 0, evict_group, &groups), NO_ERROR);
    EXPECT_EQ (qdata_slab_bytes (slab), 0U);
    for (const group &g : groups)
      {
	EXPECT_EQ (g.key, nullptr);
      }
    qdata_slab_destroy (thread_p, slab);
  });
}

namespace
{
  // a table of groups with a long string as key and a first tuple, both outside of the blocks
  struct string_table
  {
    THREAD_ENTRY *thread_p;
    struct agg_group_slab *slab;
    std::vector<group> groups;
    int evicted = 0;
    int fail_at = -1;		// the eviction of this number gives an error, before it touches the group

    string_table (THREAD_ENTRY *a_thread_p, int n_groups)
      : thread_p (a_thread_p)
      , slab (qdata_slab_create (a_thread_p, 1, 0, 32))
      , groups (n_groups)
    {
    }
    ~string_table ()
    {
      qdata_slab_destroy (thread_p, slab);
    }

    static std::string text (int i)
    {
      std::string s = std::to_string (i) + " ";
      return s + std::string (300, 'a' + i % 26);
    }

    void add (int i)
    {
      DB_VALUE value, *values[1] = { &value };
      cubquery::aggregate_hash_key key = {};
      const std::string s = text (i);
      key.val_count = 1;
      key.values = values;
      db_make_varchar (&value, 400, s.c_str (), (int) s.size (), LANG_SYS_CODESET, LANG_SYS_COLLATION);
      groups[i].number = i;
      ASSERT_EQ (qdata_slab_new_group (thread_p, slab, &key, nullptr, 200, &groups[i].key, &groups[i].value), NO_ERROR);
      memset (groups[i].value->first_tuple.tpl, i & 0x7f, 200);
    }

    static int evict (cubquery::aggregate_hash_key *key, cubquery::aggregate_hash_value *value, void *arg)
    {
      string_table &table = *static_cast<string_table *> (arg);
      if (table.evicted == table.fail_at)
	{
	  return ER_FAILED;
	}
      table.evicted++;
      group &g = table.groups[atoi (db_get_string (key->values[0]))];
      EXPECT_EQ (g.key, key);
      g.key = nullptr;
      return qdata_free_agg_hentry (key, value, table.thread_p);
    }

    int shrink (size_t bytes)
    {
      return qdata_slab_shrink (slab, bytes, evict, this);
    }

    // the groups that are left, each with its own key and first tuple
    int check ()
    {
      int n = 0;
      for (const group &g : groups)
	{
	  if (g.key != nullptr)
	    {
	      n++;
	      EXPECT_EQ (text (g.number), db_get_string (g.key->values[0]));
	      EXPECT_EQ (g.value->first_tuple.tpl[0], (char) (g.number & 0x7f));
	      EXPECT_EQ (g.value->first_tuple.tpl[199], (char) (g.number & 0x7f));
	    }
	}
      return n;
    }
  };
}

TEST (WorkMemory, ATableShrinksAgainAndAgain)
{
  run_together (1, [] (THREAD_ENTRY *thread_p, int)
  {
    const int GROUPS = 12000;
    string_table table (thread_p, GROUPS);
    const size_t chunk = qdata_slab_chunk_bytes (table.slab);
    for (int i = 0; i < GROUPS; i++)
      {
	table.add (i);
      }
    const size_t n_chunks = qdata_slab_bytes (table.slab) / chunk;
    ASSERT_GE (n_chunks, 6U);

    // the values outside are counted: a key of 300 bytes and a first tuple of 200 a group
    size_t estimated = 0;
    for (const group &g : table.groups)
      {
	estimated += qdata_get_agg_hkey_size (g.key) + qdata_get_agg_hvalue_size (g.value, false);
      }
    EXPECT_GE (qdata_get_agg_table_bytes (table.slab, GROUPS, estimated), (n_chunks - 1) * chunk + GROUPS * 500U);

    // two in a row
    ASSERT_EQ (table.shrink ((n_chunks - 2) * chunk), NO_ERROR);
    const int after_one = table.check ();
    EXPECT_EQ (table.evicted, GROUPS - after_one);
    ASSERT_EQ (table.shrink ((n_chunks - 4) * chunk), NO_ERROR);
    const int after_two = table.check ();
    EXPECT_LT (after_two, after_one);
    EXPECT_EQ (qdata_slab_bytes (table.slab), (n_chunks - 4) * chunk);
    ASSERT_EQ (table.shrink ((n_chunks - 4) * chunk), NO_ERROR);
    EXPECT_EQ (table.check (), after_two);

    // an error in the middle leaves every group that was not evicted, and every buffer
    table.fail_at = table.evicted + 100;
    EXPECT_EQ (table.shrink (chunk), ER_FAILED);
    EXPECT_EQ (table.check (), after_two - 100);
    EXPECT_EQ (qdata_slab_bytes (table.slab), (n_chunks - 4) * chunk);
    table.fail_at = -1;

    // groups come and go as before it, first in the places of those 100
    for (int i = GROUPS - 1; i >= GROUPS - 100; i--)
      {
	table.add (i);
      }
    EXPECT_EQ (qdata_slab_bytes (table.slab), (n_chunks - 4) * chunk);
    EXPECT_EQ (table.check (), after_two);

    // to nothing, and new groups after it
    ASSERT_EQ (table.shrink (0), NO_ERROR);
    EXPECT_EQ (table.check (), 0);
    EXPECT_EQ (qdata_slab_bytes (table.slab), 0U);
    for (int i = 0; i < GROUPS; i++)
      {
	table.add (i);
      }
    EXPECT_EQ (table.check (), GROUPS);
    EXPECT_EQ (qdata_slab_bytes (table.slab), n_chunks * chunk);
    ASSERT_EQ (table.shrink (0), NO_ERROR);
    EXPECT_EQ (table.check (), 0);
  });
}

TEST (WorkMemory, AGrantWithoutRoomCostsNoWrite)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  run_together (1, [] (THREAD_ENTRY *, int)
  {
    test_area area, hog;
    (void) area.acquire (32 * MB);
    EXPECT_GE (area.ask (4 * MB), 4 * MB);
    EXPECT_EQ (writes_of (1000, area, 4 * MB), 0U);

    (void) hog.acquire (64 * MB, true);
    (void) hog.ask (64 * MB);
    const size_t got = area.ask (32 * MB);
    EXPECT_LT (got, 32 * MB);
    EXPECT_EQ (writes_of (1000, area, 32 * MB), 0U);
    EXPECT_EQ (area.area.grant_bytes, got);

    hog.release ();
    EXPECT_GT (writes_of (1, area, 32 * MB), 0U);
    EXPECT_EQ (area.area.grant_bytes, 32 * MB);
    area.release ();
  });
}

TEST (WorkMemory, AManualGrantStays)
{
  memory_params params (64 * MB, 64 * MB, WORKMEM_POLICY_MANUAL);
  run_together (1, [] (THREAD_ENTRY *thread_p, int)
  {
    // each gets its size, also when they have more than the limit together
    test_area hog, area;
    EXPECT_EQ (hog.acquire (48 * MB, true), 48 * MB);
    EXPECT_EQ (area.acquire (48 * MB), 48 * MB);
    EXPECT_EQ (area.ask (48 * MB), 48 * MB);
    EXPECT_EQ (area.ask (96 * MB), 48 * MB);
    {
      // they are counted: when the policy becomes auto, each has a share of the target
      memory_params automatic (64 * MB, 0, WORKMEM_POLICY_AUTO);
      EXPECT_LE (area.ask (48 * MB), 32 * MB);
      EXPECT_LE (hog.ask (48 * MB), 32 * MB);
    }
    hog.release ();
    area.release ();

    memory_params again (64 * MB, 64 * MB, WORKMEM_POLICY_MANUAL);
    // and a worker gets the configured size, whatever the number of workers
    rtmem_query_ctx_t *qctx = rtmem_qctx_create_with_account (thread_p->tran_index);
    ASSERT_NE (qctx, nullptr);
    {
      worker_of worker (thread_p, thread_get_manager ()->get_all_entries (), rtmem_qctx_get_account (qctx));
      EXPECT_EQ (area.acquire (32 * MB, false, rtmem_qctx_get_account (qctx)), 32 * MB);
      area.release ();
    }
    EXPECT_EQ (workmem_get_worker_max (16), SIZE_MAX);
    rtmem_qctx_destroy (qctx, false);
  });
}

TEST (WorkMemory, WorkersShareHalfOfTheTarget)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  const int WORKERS = 4;
  barrier step (WORKERS + 1);
  THREAD_ENTRY *leader = nullptr;
  rtmem_query_ctx_t *qctx = nullptr;
  rtmem_query_account_t *acc = nullptr;

  run_together (WORKERS + 1, [&] (THREAD_ENTRY *thread_p, int index)
  {
    test_area area;
    std::unique_ptr<worker_of> worker;
    std::unique_ptr<rtmem_worker_guard> leads;
    if (index == 0)
      {
	leader = thread_p;
	qctx = rtmem_qctx_create_with_account (thread_p->tran_index);
	EXPECT_NE (qctx, nullptr);
	acc = rtmem_qctx_get_account (qctx);
	leads.reset (new rtmem_worker_guard (thread_p->private_heap_id, acc));
	(void) area.acquire (64 * MB, false, acc);
      }
    step.wait ();

    // worker 1 to 4 start one after another, then 1 to 3 end
    for (int phase = 1; phase <= 2 * WORKERS - 1; phase++)
      {
	const int n = phase <= WORKERS ? phase : 2 * WORKERS - phase;
	if (index == phase)
	  {
	    worker.reset (new worker_of (thread_p, leader, acc));
	    (void) area.acquire (32 * MB, false, acc);
	    EXPECT_TRUE (area.area.of_worker);
	  }
	else if (index > 0 && index == phase - WORKERS)
	  {
	    area.release ();
	    worker.reset ();
	  }
	step.wait ();
	EXPECT_EQ (rtmem_account_get_worker_count (acc), threads_are_counted () ? n : 0);
	if (worker && threads_are_counted ())
	  {
	    // 64 MB / 2 / n; one worker alone has no such limit, but half of what the leader leaves
	    const size_t got = area.ask (32 * MB);
	    EXPECT_LE (got, 32 * MB / n) << n << " workers";
	    EXPECT_GE (got, 32 * MB / n - (n == 1 ? 1 * MB : 0)) << n << " workers";
	  }
	step.wait ();
	if (index == 0 && phase == WORKERS && threads_are_counted ())
	  {
	    // four areas may take 32 MB together, so the rest is for this one, not a fifth of the target
	    EXPECT_FALSE (area.area.of_worker);
	    EXPECT_GE (area.ask (32 * MB), 24 * MB);
	    // and it gives way again
	    (void) workmem_area_check_grant (&area.area, 0);
	    area.release ();
	    (void) area.acquire (1 * MB, false, acc);
	  }
	step.wait ();
      }
    area.release ();
    worker.reset ();
    step.wait ();
    if (index == 0)
      {
	leads.reset ();
	rtmem_qctx_destroy (qctx, false);
	expect_all_given_back (64 * MB);
      }
  });
}

namespace
{
  // the thread waits at a point, one time, until the other one has changed the areas
  barrier *Held = nullptr;

  void hold (size_t)
  {
    exec_test_set_call (EXEC_TEST_CALL_WORK_MEMORY_BOUND, nullptr);
    exec_test_set_call (EXEC_TEST_CALL_WORK_MEMORY_COUNTED, nullptr);
    Held->wait ();
    Held->wait ();
  }
}

TEST (WorkMemory, AShareOfAnEarlierMomentDoesNotStay)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  for (const bool comes :
       {
	       true, false
       })
    {
      barrier held (2), step (2);
      Held = &held;
      test_area kept, other, late;
      run_together (2, [&] (THREAD_ENTRY *, int index)
      {
	if (index == 0)
	  {
	    (void) kept.acquire (64 * MB);
	    if (!comes)
	      {
		(void) other.acquire (64 * MB);
	      }
	    step.wait ();
	    held.wait ();	// the other thread has looked at the areas
	    if (comes)
	      {
		(void) other.acquire (64 * MB);
	      }
	    else
	      {
		other.release ();
	      }
	    held.wait ();
	    step.wait ();
	    const size_t got = kept.ask (64 * MB);
	    EXPECT_LE (got, 64 * MB / (comes ? 3 : 2));
	    EXPECT_GE (got, 64 * MB / (comes ? 3 : 2) - 1 * MB);
	    kept.release ();
	    other.release ();
	    step.wait ();
	  }
	else
	  {
	    step.wait ();
	    exec_test_set_call (EXEC_TEST_CALL_WORK_MEMORY_BOUND, hold);
	    (void) late.acquire (64 * MB);
	    step.wait ();
	    step.wait ();
	    late.release ();
	    expect_all_given_back (64 * MB);
	  }
      });
    }
}

TEST (WorkMemory, AShareOfWorkersThatMoveDoesNotStay)
{
  if (!threads_are_counted ())
    {
      return;			// no number of workers, so no area gets another maximum
    }
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  const int WORKERS = 4;
  barrier held (2), step (WORKERS + 1);
  Held = &held;
  THREAD_ENTRY *leader = nullptr;
  rtmem_query_ctx_t *qctx = nullptr;
  rtmem_query_account_t *acc = nullptr;

  run_together (WORKERS + 1, [&] (THREAD_ENTRY *thread_p, int index)
  {
    test_area area;
    std::unique_ptr<rtmem_worker_guard> leads;
    std::unique_ptr<worker_of> worker;
    if (index == 0)
      {
	leader = thread_p;
	qctx = rtmem_qctx_create_with_account (thread_p->tran_index);
	acc = rtmem_qctx_get_account (qctx);
	leads.reset (new rtmem_worker_guard (thread_p->private_heap_id, acc));
	(void) area.acquire (64 * MB, false, acc);
      }
    step.wait ();
    // the part of the first three is above 8 MB when they start, and 8 MB when the fourth has come
    for (int i = 1; i <= WORKERS; i++)
      {
	if (index == i)
	  {
	    worker.reset (new worker_of (thread_p, leader, acc));
	    (void) area.acquire (32 * MB, false, acc);
	  }
	step.wait ();
      }
    if (index == 1)
      {
	(void) area.ask (32 * MB);
      }
    step.wait ();
    if (index == 2)
      {
	exec_test_set_call (EXEC_TEST_CALL_WORK_MEMORY_BOUND, hold);
	(void) area.ask (32 * MB);
      }
    else if (index == 3)
      {
	held.wait ();		// worker 2 has looked at the areas
	(void) area.ask (32 * MB);
	held.wait ();
      }
    step.wait ();
    if (index == 0)
      {
	EXPECT_GE (area.ask (32 * MB), 31 * MB);
      }
    step.wait ();
    area.release ();
    worker.reset ();
    step.wait ();
    if (index == 0)
      {
	leads.reset ();
	rtmem_qctx_destroy (qctx, false);
	expect_all_given_back (64 * MB);
      }
  });
}

namespace
{
  // at each look of the thread that makes the share, the other thread changes the areas one time
  std::atomic<int> Looks { 0 }, Changed { 0 };
  const int MANY_LOOKS = 100;

  void let_the_other_change (size_t)
  {
    if (Looks < MANY_LOOKS)
      {
	const int look = ++Looks;
	while (Changed < look)
	  {
	    std::this_thread::yield ();
	  }
      }
  }
}

TEST (WorkMemory, AShareThatIsLeftOldIsMadeByAnAsk)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  // the last change is a large area that comes, or one that goes
  for (const int before :
       {
	       0, 1
       })
    {
      Looks = 0;
      Changed = 0;
      std::atomic<bool> made { false };
      barrier step (2);
      run_together (2, [&] (THREAD_ENTRY *, int index)
      {
	test_area kept, other;
	bool is_there = before == 1;
	if (index == 0)
	  {
	    (void) kept.acquire (64 * MB);
	    if (is_there)
	      {
		(void) other.acquire (64 * MB);
	      }
	    step.wait ();
	    while (!made)
	      {
		if (Changed < Looks)
		  {
		    is_there ? other.release () : (void) other.acquire (64 * MB);
		    is_there = !is_there;
		    Changed++;
		  }
	      }
	    EXPECT_LT (Changed.load (), MANY_LOOKS);
	    const size_t areas = is_there ? 3 : 2, got = kept.ask (64 * MB);
	    EXPECT_LE (got, 64 * MB / areas);
	    EXPECT_GE (got, 64 * MB / areas - 1 * MB);
	    kept.release ();
	    other.release ();
	    step.wait ();
	  }
	else
	  {
	    step.wait ();
	    exec_test_set_call (EXEC_TEST_CALL_WORK_MEMORY_BOUND, let_the_other_change);
	    (void) kept.acquire (64 * MB);
	    exec_test_set_call (EXEC_TEST_CALL_WORK_MEMORY_BOUND, nullptr);
	    made = true;
	    step.wait ();
	    kept.release ();
	    expect_all_given_back (64 * MB);
	  }
      });
    }
}

TEST (WorkMemory, AShareCountsAnAreaThatStarts)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  barrier held (2), step (2);
  Held = &held;
  run_together (2, [&] (THREAD_ENTRY *, int index)
  {
    test_area area;
    if (index == 0)
      {
	test_area passing;
	(void) area.acquire (64 * MB);
	step.wait ();
	held.wait ();		// the small area of the other thread is counted
	(void) passing.acquire (64 * MB);
	passing.release ();
	held.wait ();
	step.wait ();
	// all but what the small one may take
	EXPECT_GE (area.ask (64 * MB), 60 * MB);
      }
    else
      {
	step.wait ();
	exec_test_set_call (EXEC_TEST_CALL_WORK_MEMORY_COUNTED, hold);
	(void) area.acquire (1 * MB);
	step.wait ();
      }
    step.wait ();
    area.release ();
    step.wait ();
    if (index == 0)
      {
	expect_all_given_back (64 * MB);
      }
  });
}

TEST (WorkMemory, AShareFollowsWhatTheAreasMayTake)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  run_together (1, [] (THREAD_ENTRY *, int)
  {
    std::vector<test_area> small (10);
    test_area large, other;
    for (test_area &area : small)
      {
	(void) area.acquire (1 * MB);
      }
    (void) large.acquire (64 * MB);
    (void) other.acquire (64 * MB);
    EXPECT_LE (large.ask (64 * MB), 27 * MB);
    // 64 MB but for what the ten may take
    other.release ();
    EXPECT_GE (large.ask (64 * MB), 50 * MB);
    large.release ();
    for (test_area &area : small)
      {
	area.release ();
      }
    expect_all_given_back (64 * MB);
  });
}

TEST (WorkMemory, LanesAskAtOnce)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  const int LANES = 6, THREADS = LANES + 2, ROUNDS = 300, ASKS = 200;
  barrier step (THREADS);
  THREAD_ENTRY *owner = nullptr;
  rtmem_query_ctx_t *qctx = nullptr;
  rtmem_query_account_t *acc = nullptr;
  test_area shared;
  int lowered = 0;

  run_together (THREADS, [&] (THREAD_ENTRY *thread_p, int index)
  {
    std::mt19937 random (index + 1);
    std::unique_ptr<worker_of> owns;
    if (index == 0)
      {
	owner = thread_p;
	qctx = rtmem_qctx_create_with_account (thread_p->tran_index);
	acc = rtmem_qctx_get_account (qctx);
      }
    step.wait ();
    if (index == 0)
      {
	// a worker's area, as of a join in a branch of a statement, shared by the lanes of that worker
	owns.reset (new worker_of (thread_p, thread_get_manager ()->get_all_entries (), acc));
	(void) shared.acquire (32 * MB, false, acc);
      }
    step.wait ();
    for (int round = 0; round < ROUNDS; round++)
      {
	step.wait ();
	if (index < LANES)
	  {
	    for (int i = 0; i < ASKS; i++)
	      {
		(void) workmem_area_check_grant (&shared.area, 1 + random () % (32 * MB));
	      }
	  }
	else if (index == LANES)
	  {
	    std::vector<test_area> others (1 + random () % 40);
	    for (test_area &other : others)
	      {
		(void) other.acquire (32 * MB, (random () & 1) != 0);
	      }
	    // the lanes may all be done before or after the others are there: one ask is surely beside them
	    lowered += workmem_area_check_grant (&shared.area, 1) < 32 * MB;
	    for (test_area &other : others)
	      {
		other.release ();
	      }
	  }
	else
	  {
	    for (int i = 0; i < 20; i++)
	      {
		worker_of worker (thread_p, owner, acc);
		(void) workmem_get_worker_max (rtmem_account_get_worker_count (acc));
	      }
	  }
	step.wait ();
	if (index == 0)
	  {
	    // every lane is out of the call
	    EXPECT_LE (shared.area.reserved_bytes, shared.area.grant_bytes);
	    EXPECT_LE (shared.area.grant_bytes, 32 * MB);
	  }
	step.wait ();
      }
    if (index == 0)
      {
	shared.release ();
	owns.reset ();
	rtmem_qctx_destroy (qctx, false);
	expect_all_given_back (64 * MB);
      }
  });
  // the rounds did move it
  EXPECT_GT (lowered, 0);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
