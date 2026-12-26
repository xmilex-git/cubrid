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
 * WorkMemory.AGrantWithoutRoomCostsNoWrite: an ask within the reservation, and one that cannot be given, write no shared
 * word.
 * WorkMemory.AManualGrantStays: with work_memory_policy=manual neither happens.
 * WorkMemory.WorkersShareHalfOfTheTarget: what an area of a parallel worker may have follows the number of the workers as
 * they come and go; what they leave goes to the other areas.
 * WorkMemory.LanesAskAtOnce: lanes that share an area ask while areas and workers come and go; the reservation stays within
 * the grant, and nothing stays reserved at the end.
 */

#include "gtest/gtest.h"

#include "exec_server_mode_env.hpp"

#include <atomic>
#include <random>
#include <vector>

#include <pthread.h>

#include "exec_test_hooks.h"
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

  // nothing of an earlier area is left in the counts: one area may have the whole target but for what another may take
  void expect_all_given_back (size_t target)
  {
    test_area small, large;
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
  // 48 MB to give: a quarter of the limit is for what cannot spill
  memory_params params (64 * MB, 64 * MB, WORKMEM_POLICY_MANUAL);
  run_together (1, [] (THREAD_ENTRY *thread_p, int)
  {
    test_area hog, area;
    EXPECT_EQ (hog.acquire (32 * MB, true), 32 * MB);
    const size_t got = area.acquire (32 * MB);
    EXPECT_LT (got, 32 * MB);
    hog.release ();
    EXPECT_EQ (area.ask (32 * MB), got);
    area.release ();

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

TEST (WorkMemory, LanesAskAtOnce)
{
  memory_params params (64 * MB, 0, WORKMEM_POLICY_AUTO);
  const int LANES = 6, THREADS = LANES + 2, ROUNDS = 300, ASKS = 200;
  barrier step (THREADS);
  THREAD_ENTRY *owner = nullptr;
  rtmem_query_ctx_t *qctx = nullptr;
  rtmem_query_account_t *acc = nullptr;
  test_area shared;
  std::atomic<int> ups { 0 }, downs { 0 };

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
	const size_t before = shared.area.grant_bytes;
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
	    ups += shared.area.grant_bytes > before;
	    downs += shared.area.grant_bytes < before;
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
  EXPECT_GT (ups.load () + downs.load (), 0);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecServerModeEnv ());
  return RUN_ALL_TESTS ();
}
