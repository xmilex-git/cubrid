/*
 * Copyright 2008 Search Solution Corporation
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
 * work_memory.c - Decoupled global work memory manager (AUTO/MANUAL policy,
 *                 lock-free pre-reservation, pull-based global_bound shrink)
 */

#include "config.h"

#include <assert.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#if !defined (WINDOWS)
#include <unistd.h>
#endif

#include "work_memory.h"
#include "cgroup.hpp"
#include "system_parameter.h"
#include "storage_common.h"
#include "bestspace_map.hpp"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "xasl_cache.h"
#if defined (SERVER_MODE)
#include "connection_defs.h"
#include "critical_section_tracker.hpp"
#include "log_impl.h"
#include "page_buffer.h"
#include "resource_tracker.hpp"
#include "thread_manager.hpp"	// for thread_sleep
#endif

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#define WORKMEM_MIN_AVAIL_RAM       ((size_t) 64U * 1024U * 1024U)	/* 64 MiB safe container floor */
#define WORKMEM_MIN_TARGET_BYTES    ((size_t) 32U * 1024U * 1024U)	/* 32 MiB minimum target */
#define WORKMEM_SET_USED_BATCH      ((int64_t) 4096)	/* flush delta to global/account atomics per 4 KiB */
#define WORKMEM_MIN_RESERVE_STEP	((size_t) 256U * 1024U)
#define WORKMEM_BESTSPACE_STEPS	64	/* a change of the bestspaces below 1/64 of the available memory moves no limit */
#define WORKMEM_BOUND_UNTUN_DRIFT   ((int64_t) 1U * 1024U * 1024U)	/* recompute bound on 1 MiB untunable drift */

#define WORKMEM_BOUND_ROUNDS		8	/* of one maker of the bound */
#define WORKMEM_BOUND_IS_OLD		((size_t) 1)	/* the lowest bit of the bound */

/* The classes of the areas' maxima that workmem_share_target () looks at: up to 1 MiB, 8 MiB, 64 MiB, 512 MiB, 4 GiB. The
 * areas that may take more are in one more word. A word has the count in its upper 20 bits, the sum in pages of 4 KiB below;
 * the word of the largest has no sum. */
#define WORKMEM_MAX_CLASSES		5
#define WORKMEM_CLASS_LIMIT(c)		((size_t) 1 << (20 + 3 * (c)))
#define WORKMEM_CLASS_COUNT_SHIFT	44
#define WORKMEM_CLASS_PAGE_SHIFT	12

/* Read-mostly configuration (packed into one 64B cache line) */
struct alignas (64) wm_config_line
{
  size_t target_bytes;
  int policy;
  bool initialized;
  int64_t bestspace_bytes;	/* what the limits have set aside for the bestspaces */
  int64_t bestspace_step;	/* the limits are computed again when these bytes have moved so far */
};

static wm_config_line g_wm_cfg = { 256ULL * 1024ULL * 1024ULL, WORKMEM_POLICY_AUTO, false, 0, 0 };

/* Lock-free workarea reservation counters (co-located on one 64B line since updated together) */
struct alignas (64) wm_grant_line
{
  int64_t granted_bytes;
  int64_t heap_backed_used_bytes;
  uint64_t by_max[WORKMEM_MAX_CLASSES + 1];	/* the areas that grow by their maximum: count and sum in one word */
};

static_assert (sizeof (wm_grant_line) == 64, "an acquire and a release write this line only");

static wm_grant_line g_wm_grant = { 0, 0, {0, 0, 0, 0, 0, 0} };

/* What the bound of the areas is made of. */
struct wm_look
{
  size_t target;
  int64_t untunable;		/* -1: not looked at */
  int64_t areas;		/* in all classes */
  uint64_t by_max[WORKMEM_MAX_CLASSES + 1];
  size_t share;			/* of one area; SIZE_MAX: not calculated */
};

/* Pull-checked global per-operator bound and what it was made of. Every ask reads the first line only. */
struct alignas (64) wm_bound_line
{
  size_t global_bound;		/* with WORKMEM_BOUND_IS_OLD when its maker left before it was done */
  int64_t last_untunable;
  uint64_t last_by_max[WORKMEM_MAX_CLASSES + 1];
  size_t last_target;
  uint64_t marks;		/* who makes the bound, and who came meanwhile */
};

static_assert (offsetof (wm_bound_line, last_target) == 64,
	       "the bound is not beside the word that every change may write");

/* one change of the parameters is applied at a time, so that the last one stays */
static pthread_mutex_t g_wm_config_mutex = PTHREAD_MUTEX_INITIALIZER;

static wm_bound_line g_wm_bound = { 256ULL * 1024ULL * 1024ULL, 0, {0, 0, 0, 0, 0, 0}, 0, 0 };

/* How often and how long threads slept for the memory they took near the limit. */
static uint64_t g_wm_sleeps = 0;
static uint64_t g_wm_slept_msecs = 0;

/*
 * workmem_detect_available_ram () - the memory for statements: what the shared memory leaves (the buffers, the bestspaces of
 *				     the tables, the plan cache)
 *   return: at least WORKMEM_MIN_AVAIL_RAM
 *   total(out): the RAM, or the limit of the container
 *   left(out): what is left indeed, 0 when the shared memory takes it all
 *   is_reduced(out): whether less is left than the floor, or the plan cache may take more than half of it
 */
static size_t
workmem_detect_available_ram (size_t * total, size_t * left, bool * is_reduced)
{
  uint64_t host_bytes = 4ULL * 1024ULL * 1024ULL * 1024ULL;
#if !defined (WINDOWS)
  long pages = sysconf (_SC_PHYS_PAGES);
  long page_sz = sysconf (_SC_PAGESIZE);
  if (pages > 0 && page_sz > 0)
    {
      host_bytes = (uint64_t) pages *(uint64_t) page_sz;
    }
  uint64_t eff_bytes = host_bytes;
  if (auto cg_limit = os::cgroup::memory::limit ())
    {
      if (*cg_limit < eff_bytes)
	{
	  eff_bytes = *cg_limit;
	}
    }
#else
  uint64_t eff_bytes = host_bytes;
#endif

  int data_buf_pages = prm_get_integer_value (PRM_ID_PAGE_BUFFER_SIZE);
  int log_buf_pages = prm_get_integer_value (PRM_ID_LOG_BUFFER_SIZE);
  uint64_t io_pg_sz = (IO_PAGESIZE > 0) ? (uint64_t) IO_PAGESIZE : 16384ULL;
  uint64_t log_pg_sz = (LOG_PAGESIZE > 0) ? (uint64_t) LOG_PAGESIZE : 16384ULL;
  uint64_t shared_bytes = ((data_buf_pages > 0) ? (uint64_t) data_buf_pages * io_pg_sz : 0ULL)
    + ((log_buf_pages > 0) ? (uint64_t) log_buf_pages * log_pg_sz : 0ULL);

  /* The bestspaces have no limit: what they hold now is set aside. */
  int64_t bestspace_bytes = MAX (cubstorage::bestspace_get_total_bytes (), 0);
  shared_bytes += (uint64_t) bestspace_bytes;
  __atomic_store_n (&g_wm_cfg.bestspace_bytes, bestspace_bytes, __ATOMIC_RELAXED);
  uint64_t avail = (eff_bytes > shared_bytes + WORKMEM_MIN_AVAIL_RAM)
    ? (eff_bytes - shared_bytes) : WORKMEM_MIN_AVAIL_RAM;

  /* The plan cache has a limit of its own and is not counted in the runtime memory, so its room is set aside here. At
   * most half: the maximum assumes entries far larger than most plans, and a large max_plan_cache_entries must not leave
   * the queries without memory. */
  uint64_t plan_cache_bytes = (uint64_t) xcache_get_max_memory_size ();
  *total = (size_t) eff_bytes;
  *left = (eff_bytes > shared_bytes + plan_cache_bytes) ? (size_t) (eff_bytes - shared_bytes - plan_cache_bytes) : 0U;
  *is_reduced = *left < WORKMEM_MIN_AVAIL_RAM || plan_cache_bytes > avail / 2U;
  plan_cache_bytes = MIN (plan_cache_bytes, avail / 2U);
  return (size_t) MAX (avail - plan_cache_bytes, WORKMEM_MIN_AVAIL_RAM);
}

static inline int64_t
workmem_get_non_workarea_untunable_bytes (void)
{
  int64_t u = rtmem_get_untunable_bytes ();
  int64_t hb = __atomic_load_n (&g_wm_grant.heap_backed_used_bytes, __ATOMIC_RELAXED);
  int64_t pure_u = u - ((hb > 0) ? hb : 0);
  return (pure_u > 0) ? pure_u : 0;
}

static inline int
workmem_get_max_class (size_t max_bytes)
{
  int c = 0;
  while (c < WORKMEM_MAX_CLASSES && max_bytes > WORKMEM_CLASS_LIMIT (c))
    {
      c++;
    }
  return c;
}

/* An area of this maximum enters (sign 1) or leaves (-1) its class. */
static void
workmem_count_by_max (size_t max_bytes, int sign)
{
  int c = workmem_get_max_class (max_bytes);
  uint64_t pages = (max_bytes + ((1U << WORKMEM_CLASS_PAGE_SHIFT) - 1U)) >> WORKMEM_CLASS_PAGE_SHIFT;
  uint64_t one = (1ULL << WORKMEM_CLASS_COUNT_SHIFT) + ((c < WORKMEM_MAX_CLASSES) ? pages : 0);
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_WORK_MEMORY_WRITE);
  __atomic_fetch_add (&g_wm_grant.by_max[c], (sign > 0) ? one : (uint64_t) 0 - one, __ATOMIC_SEQ_CST);
}

/* The areas of one class. None when two lanes move one area on and the second is ahead of the first. */
static inline int64_t
workmem_get_class_count (uint64_t word)
{
  int64_t count = (int64_t) (word >> WORKMEM_CLASS_COUNT_SHIFT);
  return (count < (1LL << 19)) ? count : 0;
}

static inline int64_t
workmem_get_class_pages (uint64_t word)
{
  return (workmem_get_class_count (word) > 0) ? (int64_t) (word & ((1ULL << WORKMEM_CLASS_COUNT_SHIFT) - 1ULL)) : 0;
}

/* The areas that grow, by the words of their classes. */
static int64_t
workmem_load_areas (uint64_t * by_max)
{
  int64_t active = 0;
  for (int c = 0; c <= WORKMEM_MAX_CLASSES; c++)
    {
      by_max[c] = __atomic_load_n (&g_wm_grant.by_max[c], __ATOMIC_SEQ_CST);
      active += workmem_get_class_count (by_max[c]);
    }
  return active;
}

/* All of a look but the untunable memory, whose sum is in many cache lines. */
static void
workmem_look_at_areas (wm_look * look)
{
  look->target = __atomic_load_n (&g_wm_cfg.target_bytes, __ATOMIC_SEQ_CST);
  look->areas = workmem_load_areas (look->by_max);
  look->untunable = -1;
  look->share = SIZE_MAX;
}

/*
 * workmem_get_worker_max () - what one of n_workers parallel workers of a statement may have, who share half of the target
 *   return: SIZE_MAX for no such limit: less than two workers, or WORKMEM_POLICY_MANUAL
 */
size_t
workmem_get_worker_max (int n_workers)
{
  if (n_workers < 2 || workmem_get_policy () == WORKMEM_POLICY_MANUAL
      || !__atomic_load_n (&g_wm_cfg.initialized, __ATOMIC_ACQUIRE))
    {
      return SIZE_MAX;
    }
  return __atomic_load_n (&g_wm_cfg.target_bytes, __ATOMIC_RELAXED) / 2U / (size_t) n_workers;
}

/* The most the area may have with the workers that its statement has now. They come and go, so every ask makes it anew. */
static inline size_t
workmem_area_get_max (const workmem_area_t * area)
{
  if (!area->of_worker)
    {
      return area->op_max_bytes;
    }
  size_t part = workmem_get_worker_max (rtmem_account_get_worker_count (area->account));
  return MAX (MIN (area->op_max_bytes, part), area->floor_bytes);
}

/*
 * workmem_share_target () - the most one area may hold of the target, by the areas and the untunable memory of a look
 *
 * Note: The areas whose own maximum is below an equal share take only that maximum, and what they leave goes to the others.
 *       The words of a look are read one by one; a share that is off for a moment is no harm, as every byte is reserved
 *       against the target.
 */
static size_t
workmem_share_target (const wm_look * look)
{
  size_t bytes = (look->untunable >= 0 && look->target > (size_t) look->untunable)
    ? look->target - (size_t) look->untunable : 0;
  size_t left = bytes;
  int64_t n = MAX (look->areas, 1);
  for (int c = 0; c < WORKMEM_MAX_CLASSES; c++)
    {
      int64_t count = workmem_get_class_count (look->by_max[c]);
      size_t sum = (size_t) workmem_get_class_pages (look->by_max[c]) << WORKMEM_CLASS_PAGE_SHIFT;
      if (count == 0)
	{
	  continue;
	}
      if (sum / (size_t) count > left / (size_t) n || sum > left)
	{
	  break;
	}
      if (count >= n)
	{
	  return bytes;		/* each has room for all it may take */
	}
      left -= sum;
      n -= count;
    }
  return left / (size_t) n;
}

/* Whether a quarter of the areas, or of what they may take, has come, gone or changed its class since the bound was made. */
static bool
workmem_have_areas_changed (const wm_look * look)
{
  int64_t areas = 0, pages = 0, moved_areas = 0, moved_pages = 0;
  for (int c = 0; c <= WORKMEM_MAX_CLASSES; c++)
    {
      uint64_t last = __atomic_load_n (&g_wm_bound.last_by_max[c], __ATOMIC_SEQ_CST);
      areas += workmem_get_class_count (last);
      pages += workmem_get_class_pages (last);
      moved_areas += llabs (workmem_get_class_count (look->by_max[c]) - workmem_get_class_count (last));
      moved_pages += llabs (workmem_get_class_pages (look->by_max[c]) - workmem_get_class_pages (last));
    }
  return (moved_areas > 0 && moved_areas * 4 >= areas) || (moved_pages > 0 && moved_pages * 4 >= pages)
    || look->target != __atomic_load_n (&g_wm_bound.last_target, __ATOMIC_SEQ_CST)
    || (__atomic_load_n (&g_wm_bound.global_bound, __ATOMIC_SEQ_CST) & WORKMEM_BOUND_IS_OLD) != 0;
}

/* The same for the untunable memory, which the look gets here. */
static bool
workmem_has_untunable_changed (wm_look * look)
{
  int64_t drift = MAX (MIN ((int64_t) (look->target / 16U), WORKMEM_BOUND_UNTUN_DRIFT), 65536);
  look->untunable = workmem_get_non_workarea_untunable_bytes ();
  return llabs (look->untunable - __atomic_load_n (&g_wm_bound.last_untunable, __ATOMIC_SEQ_CST)) >= drift;
}

/*
 * workmem_make_bound () - make global_bound by the owner of g_wm_bound.marks, whose mark is the only one
 *   look(out): the last look
 *
 * Note: The ownership cannot be given back when a mark has come: the owner looks again. Threads that come and go without a
 *       pause kept one owner for 1,144 rounds and 14 ms (64 threads), so after WORKMEM_BOUND_ROUNDS it leaves, and the bound says
 *       that it is old. The next thread that changes something, or an operator that asks, makes it.
 */
static void
workmem_make_bound (wm_look * look)
{
  uint64_t marks = 1;
  for (int round = 1; round <= WORKMEM_BOUND_ROUNDS; round++)
    {
      workmem_look_at_areas (look);
      bool is_outdated = workmem_has_untunable_changed (look) || round == 1 || workmem_have_areas_changed (look);
      look->share = workmem_share_target (look);
      EXEC_TEST_CALL (EXEC_TEST_CALL_WORK_MEMORY_BOUND, 0);
      if (is_outdated)
	{
	  for (int c = 0; c <= WORKMEM_MAX_CLASSES; c++)
	    {
	      __atomic_store_n (&g_wm_bound.last_by_max[c], look->by_max[c], __ATOMIC_RELAXED);
	    }
	  __atomic_store_n (&g_wm_bound.last_untunable, look->untunable, __ATOMIC_RELAXED);
	  __atomic_store_n (&g_wm_bound.last_target, look->target, __ATOMIC_RELAXED);
	  __atomic_store_n (&g_wm_bound.global_bound, look->share & ~WORKMEM_BOUND_IS_OLD, __ATOMIC_RELEASE);
	}
      if (__atomic_compare_exchange_n (&g_wm_bound.marks, &marks, 0, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
	{
	  return;
	}
    }
  __atomic_fetch_or (&g_wm_bound.global_bound, WORKMEM_BOUND_IS_OLD, __ATOMIC_SEQ_CST);
  __atomic_store_n (&g_wm_bound.marks, 0, __ATOMIC_SEQ_CST);
}

/*
 * workmem_maybe_recompute_bound () - make global_bound anew when areas or untunable memory have come or gone
 *   look(out): what is there after the change that the caller has made; the untunable memory and the share if they were needed
 *
 * Note: One thread at a time makes it, else one that comes late would put the bound of an earlier moment over a newer one, and
 *       it would stay until the next change. The first mark is the ownership. Who finds another owner leaves a mark and goes on.
 *       The marks are read before the last words: a bound that is made after that read is of a look that sees the change of the
 *       caller.
 */
static void
workmem_maybe_recompute_bound (wm_look * look, bool force)
{
  force = force || rtmem_is_under_pressure ();
  workmem_look_at_areas (look);
  if (!force && __atomic_load_n (&g_wm_bound.marks, __ATOMIC_SEQ_CST) == 0 && !workmem_have_areas_changed (look)
      && !workmem_has_untunable_changed (look))
    {
      return;
    }
  if (__atomic_fetch_add (&g_wm_bound.marks, 1, __ATOMIC_SEQ_CST) == 0)
    {
      workmem_make_bound (look);
    }
}

/* What the areas share now, for an operator that asks. It has changed nothing, so it leaves no mark for an owner. */
static inline size_t
workmem_get_bound (void)
{
  size_t bound = __atomic_load_n (&g_wm_bound.global_bound, __ATOMIC_RELAXED);
  if (__builtin_expect ((bound & WORKMEM_BOUND_IS_OLD) != 0, 0))
    {
      wm_look look;
      uint64_t none = 0;
      if (__atomic_compare_exchange_n (&g_wm_bound.marks, &none, 1, 0, __ATOMIC_SEQ_CST, __ATOMIC_SEQ_CST))
	{
	  workmem_make_bound (&look);
	}
      bound = __atomic_load_n (&g_wm_bound.global_bound, __ATOMIC_RELAXED) & ~WORKMEM_BOUND_IS_OLD;
    }
  return bound;
}

/* The maximum has changed: the area moves to the class of the new one. It leaves the class it stands in, by what it was
 * counted with; of lanes that ask at once, the one whose CAS succeeds moves it. */
static void
workmem_area_move_class (workmem_area_t * area, size_t max_bytes)
{
  size_t counted = __atomic_load_n (&area->counted_max_bytes, __ATOMIC_RELAXED);
  if (workmem_get_max_class (counted) != workmem_get_max_class (max_bytes)
      && __atomic_compare_exchange_n (&area->counted_max_bytes, &counted, max_bytes, 0, __ATOMIC_ACQ_REL,
				      __ATOMIC_RELAXED))
    {
      workmem_count_by_max (counted, -1);
      workmem_count_by_max (max_bytes, 1);
      wm_look look;
      workmem_maybe_recompute_bound (&look, false);
    }
}

static void
workmem_on_untunable_drift (void)
{
  if (__builtin_expect (!__atomic_load_n (&g_wm_cfg.initialized, __ATOMIC_ACQUIRE)
			|| workmem_get_policy () == WORKMEM_POLICY_MANUAL, 0))
    {
      return;
    }
  wm_look look;
  if (__builtin_expect (workmem_load_areas (look.by_max) == 0, 1))
    {
      return;
    }
  workmem_maybe_recompute_bound (&look, false);
}

static void
workmem_on_pressure (void)
{
  wm_look look;
  workmem_maybe_recompute_bound (&look, true);
}

static void
workmem_apply_config (void)
{
  size_t total, left;
  bool is_reduced;
  size_t avail = workmem_detect_available_ram (&total, &left, &is_reduced);
  __atomic_store_n (&g_wm_cfg.bestspace_step, (int64_t) (avail / WORKMEM_BESTSPACE_STEPS), __ATOMIC_RELAXED);
  UINT64 cfg_target = prm_get_bigint_value (PRM_ID_RUNTIME_MEMORY_TARGET);
  UINT64 cfg_limit = prm_get_bigint_value (PRM_ID_RUNTIME_MEMORY_LIMIT);
  int cfg_policy = prm_get_integer_value (PRM_ID_WORK_MEMORY_POLICY);
  bool limit_is_auto = prm_is_default_val_used (PRM_ID_RUNTIME_MEMORY_LIMIT)
    || (cfg_limit == PRM_RUNTIME_MEMORY_LIMIT_AUTO);

  size_t target = 0;
  if (cfg_target > 0ULL)
    {
      target = (size_t) cfg_target;
    }
  else
    {
      target = avail / 2U;
      if (!limit_is_auto && cfg_limit > 0ULL && target > (size_t) cfg_limit)
	{
	  target = (size_t) cfg_limit;
	}
      if (target < WORKMEM_MIN_TARGET_BYTES)
	{
	  target = WORKMEM_MIN_TARGET_BYTES;
	}
    }

  size_t limit = 0;
  if (limit_is_auto)
    {
      /* Unset/default = 80% of available RAM, floored at target; a fixed floor could exceed the memory there is. */
      limit = (avail / 5U) * 4U;
      if (limit < target)
	{
	  limit = target;
	}
    }
  else if (cfg_limit == 0ULL)
    {
      /* Explicit 0 disables Stage 2 hard-limit enforcement. */
      limit = 0;
    }
  else
    {
      limit = (size_t) cfg_limit;
    }

  if (((limit_is_auto && is_reduced) || (!limit_is_auto && limit > avail)) && er_is_initialized ())
    {
      er_stack_push ();
      er_set (ER_NOTIFICATION_SEVERITY, ARG_FILE_LINE, ER_RUNTIME_MEMORY_LIMIT_NOT_FIT, 3, limit, left, total);
      er_stack_pop ();
    }

  rtmem_set_limit_bytes (limit, workmem_on_pressure);
  rtmem_set_untunable_cb (workmem_on_untunable_drift);

  __atomic_store_n (&g_wm_cfg.target_bytes, target, __ATOMIC_SEQ_CST);
  __atomic_store_n (&g_wm_cfg.policy,
		    (cfg_policy == WORKMEM_POLICY_MANUAL) ? WORKMEM_POLICY_MANUAL : WORKMEM_POLICY_AUTO,
		    __ATOMIC_RELEASE);
  workmem_on_pressure ();
}

/* A parameter has changed. Until workmem_initialize () nothing is limited: the parameters are loaded before the buffers and
 * the plan cache have their sizes, and before the recovery. */
void
workmem_refresh_config (void)
{
  pthread_mutex_lock (&g_wm_config_mutex);
  if (__atomic_load_n (&g_wm_cfg.initialized, __ATOMIC_ACQUIRE))
    {
      workmem_apply_config ();
    }
  pthread_mutex_unlock (&g_wm_config_mutex);
}

/*
 * workmem_check_bestspaces () - compute the limits again when the bestspaces have grown or shrunk by a step
 *
 * Note: Once a second by the daemon. Who loads a table or adds pages to it only counts: it may hold a latch or a mutex.
 */
void
workmem_check_bestspaces (void)
{
  int64_t moved =
    cubstorage::bestspace_get_total_bytes () - __atomic_load_n (&g_wm_cfg.bestspace_bytes, __ATOMIC_RELAXED);
  if (llabs (moved) > __atomic_load_n (&g_wm_cfg.bestspace_step, __ATOMIC_RELAXED))
    {
      workmem_refresh_config ();
    }
}

void
workmem_initialize (void)
{
  pthread_mutex_lock (&g_wm_config_mutex);
  workmem_apply_config ();
  __atomic_store_n (&g_wm_cfg.initialized, true, __ATOMIC_RELEASE);
  pthread_mutex_unlock (&g_wm_config_mutex);
}

void
workmem_finalize (void)
{
  if (g_wm_sleeps > 0 && er_is_initialized ())
    {
      _er_log_debug (ARG_FILE_LINE, "runtime memory was near its limit: growth slowed %llu times, %llu ms in all\n",
		     (unsigned long long) g_wm_sleeps, (unsigned long long) g_wm_slept_msecs);
    }
  pthread_mutex_lock (&g_wm_config_mutex);
  __atomic_store_n (&g_wm_cfg.initialized, false, __ATOMIC_RELEASE);
  rtmem_set_pressure_mode (false);
  rtmem_set_untunable_cb (NULL);
  rtmem_set_limit_bytes (0, NULL);
  pthread_mutex_unlock (&g_wm_config_mutex);
}

workmem_policy_t
workmem_get_policy (void)
{
  return (workmem_policy_t) __atomic_load_n (&g_wm_cfg.policy, __ATOMIC_RELAXED);
}

/* The bytes the work areas may reserve in all. 0 with MANUAL: each area gets the size of its parameter, whatever the others
 * hold. What it uses counts toward the hard limit all the same: near it growth is slowed, over it a statement ends. */
static inline size_t
workmem_get_reservable_bytes (void)
{
  return (workmem_get_policy () == WORKMEM_POLICY_MANUAL) ? 0U
    : __atomic_load_n (&g_wm_cfg.target_bytes, __ATOMIC_RELAXED);
}

/* What no area has reserved yet of the target, when others hold untunable bytes. */
static inline size_t
workmem_get_left_bytes (int64_t untunable, size_t target)
{
  int64_t committed = untunable + __atomic_load_n (&g_wm_grant.granted_bytes, __ATOMIC_ACQUIRE);
  return (committed < 0) ? target : (target > (size_t) committed) ? target - (size_t) committed : 0;
}

/*
 * workmem_reserve () - lock-free pre-reservation against granted_bytes, so that concurrent areas cannot overshoot the target
 *   return: the bytes reserved: most_bytes, or what is left, but at least least_bytes
 *
 * Note: An area that ends its growth moves what it holds from the reservations to the untunable memory, in this order of
 *       workmem_area_finish_growth (): counted there first. Read the other way round, it is never missing in both.
 */
static size_t
workmem_reserve (size_t least_bytes, size_t most_bytes, size_t target)
{
  size_t taken;
  int64_t prev = __atomic_load_n (&g_wm_grant.granted_bytes, __ATOMIC_ACQUIRE);
  do
    {
      int64_t committed = workmem_get_non_workarea_untunable_bytes () + prev;
      size_t avail = (committed >= 0 && target > (size_t) committed) ? (target - (size_t) committed) : 0;
      taken = MIN (most_bytes, MAX (avail, least_bytes));
      EXEC_TEST_COUNT (EXEC_TEST_COUNTER_WORK_MEMORY_WRITE);
    }
  while (!__atomic_compare_exchange_n (&g_wm_grant.granted_bytes, &prev, prev + (int64_t) taken,
				       1, __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE));
  return taken;
}

static inline void
workmem_unreserve (size_t bytes)
{
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_WORK_MEMORY_WRITE);
  int64_t prev = __atomic_fetch_sub (&g_wm_grant.granted_bytes, (int64_t) bytes, __ATOMIC_ACQ_REL);
  assert (prev >= (int64_t) bytes);
  (void) prev;
}

size_t
workmem_area_acquire (workmem_area_t * area, bool backed_by_heap, bool reserve_all,
		      size_t floor_bytes, size_t op_max_bytes, rtmem_query_account_t * account)
{
  if (area == NULL)
    {
      return op_max_bytes;
    }
#if defined (SERVER_MODE)
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  WORKMEM_PAY_GROWTH_DEBT (thread_p);
#endif
  memset (area, 0, sizeof (workmem_area_t));
  if (op_max_bytes < floor_bytes)
    {
      floor_bytes = op_max_bytes;
    }

  area->backed_by_heap = backed_by_heap;
#if defined (SERVER_MODE)
  area->of_worker = thread_p != NULL && thread_is_px_worker (thread_p);
#endif
  area->floor_bytes = floor_bytes;
  area->op_max_bytes = op_max_bytes;
  rtmem_account_ref (account);
  area->account = account;
  area->registered = true;
  area->growing = true;

  size_t target = workmem_get_reservable_bytes ();
  if (!__atomic_load_n (&g_wm_cfg.initialized, __ATOMIC_ACQUIRE))
    {
      __atomic_store_n (&area->grant_bytes, op_max_bytes, __ATOMIC_RELEASE);
      return op_max_bytes;
    }

  area->counted_max_bytes = workmem_area_get_max (area);
  workmem_count_by_max (area->counted_max_bytes, 1);
  EXEC_TEST_CALL (EXEC_TEST_CALL_WORK_MEMORY_COUNTED, 0);
  if (target == 0)
    {
      /* counted, so that the area takes a share when the policy becomes AUTO while it grows */
      __atomic_store_n (&area->grant_bytes, op_max_bytes, __ATOMIC_RELEASE);
      area->counted = true;
      return op_max_bytes;
    }
  wm_look look;
  workmem_maybe_recompute_bound (&look, false);
  if (look.untunable < 0)
    {
      look.untunable = workmem_get_non_workarea_untunable_bytes ();
    }
  size_t b = (look.share != SIZE_MAX) ? look.share : workmem_share_target (&look);
  if (b < floor_bytes)
    {
      b = floor_bytes;
    }
  if (b > area->counted_max_bytes)
    {
      b = area->counted_max_bytes;
    }

  size_t grant = b;
  if (reserve_all)
    {
      grant = workmem_reserve (floor_bytes, b, target);
      area->reserved_bytes = grant;
    }
  else
    {
      int64_t granted = __atomic_load_n (&g_wm_grant.granted_bytes, __ATOMIC_ACQUIRE);	/* first, as in workmem_reserve () */
      int64_t committed = workmem_get_non_workarea_untunable_bytes () + granted;
      size_t avail = (committed >= 0 && target > (size_t) committed) ? (target - (size_t) committed) : 0;
      grant = MIN (b, MAX (avail, floor_bytes));
      area->reserved_bytes = workmem_reserve (floor_bytes, MIN (grant, WORKMEM_MIN_RESERVE_STEP), target);
    }

  __atomic_store_n (&area->grant_bytes, grant, __ATOMIC_RELEASE);
  area->counted = true;
  return grant;
}

/*
 * workmem_area_lower_grant () - give a shared work area less, if it has more; its reservation goes down with it
 *
 * Note: CAS, so that concurrent lanes sharing a workarea subtract a difference from granted_bytes once.
 */
static size_t
workmem_area_lower_grant (workmem_area_t * area, size_t new_grant)
{
  size_t cur = __atomic_load_n (&area->grant_bytes, __ATOMIC_RELAXED);
  if (cur > new_grant)
    {
      EXEC_TEST_COUNT (EXEC_TEST_COUNTER_WORK_MEMORY_WRITE);
    }
  while (cur > new_grant
	 && !__atomic_compare_exchange_n (&area->grant_bytes, &cur, new_grant, 1, __ATOMIC_ACQ_REL, __ATOMIC_RELAXED))
    {
      ;
    }
  size_t reserved = __atomic_load_n (&area->reserved_bytes, __ATOMIC_RELAXED);
  while (reserved > new_grant)
    {
      if (__atomic_compare_exchange_n (&area->reserved_bytes, &reserved, new_grant, 1, __ATOMIC_ACQ_REL,
				       __ATOMIC_RELAXED))
	{
	  workmem_unreserve (reserved - new_grant);
	  break;
	}
    }
  return MIN (cur, new_grant);
}

/*
 * workmem_area_raise_grant () - give a work area more again, up to most_bytes, when the target has room for it
 *   return: the grant now
 *
 * Note: An operator that spills comes here at every row, so without room for a step nothing shared is written. The sum of
 *       the untunable memory is in many cache lines: it is read only when its last value says that there may be room.
 *       The caller reserves what it wants of the grant.
 */
static size_t
workmem_area_raise_grant (workmem_area_t * area, size_t cur, size_t most_bytes, size_t target)
{
  size_t reserved = __atomic_load_n (&area->reserved_bytes, __ATOMIC_ACQUIRE);
  if (reserved >= most_bytes)
    {
      return cur;
    }
  size_t step = MIN (WORKMEM_MIN_RESERVE_STEP, most_bytes - reserved);
  size_t left = workmem_get_left_bytes (__atomic_load_n (&g_wm_bound.last_untunable, __ATOMIC_RELAXED), target);
  if (left < step)
    {
      return cur;
    }
  left = workmem_get_left_bytes (workmem_get_non_workarea_untunable_bytes (), target);
  if (left < step)
    {
      return cur;
    }
  most_bytes = MIN (most_bytes, reserved + left);
  EXEC_TEST_COUNT (EXEC_TEST_COUNTER_WORK_MEMORY_WRITE);
  while (cur < most_bytes
	 && !__atomic_compare_exchange_n (&area->grant_bytes, &cur, most_bytes, 1, __ATOMIC_ACQ_REL, __ATOMIC_RELAXED))
    {
      ;
    }
  return MAX (cur, most_bytes);
}

size_t
workmem_area_check_grant (workmem_area_t * area, size_t want_bytes)
{
  if (area == NULL || !area->registered)
    {
      return 0;
    }
  size_t cur = __atomic_load_n (&area->grant_bytes, __ATOMIC_RELAXED);
  size_t reservable = workmem_get_reservable_bytes ();
  if (!area->counted || area->fixed_grant || !area->growing || reservable == 0	/* MANUAL */
      || !__atomic_load_n (&g_wm_cfg.initialized, __ATOMIC_ACQUIRE))
    {
      return cur;
    }

  size_t most = workmem_area_get_max (area);
  if (area->of_worker)
    {
      workmem_area_move_class (area, most);
    }
  most = MIN (most, workmem_get_bound ());
  if (__builtin_expect (cur > most, 0))
    {
      cur = workmem_area_lower_grant (area, MAX (most, area->floor_bytes));
    }
  else if (__builtin_expect (want_bytes > cur && cur < most, 0))
    {
      cur = workmem_area_raise_grant (area, cur, most, reservable);
    }

  size_t reserved = __atomic_load_n (&area->reserved_bytes, __ATOMIC_RELAXED);
  while (__builtin_expect (reserved < cur && want_bytes > reserved, 0))
    {
      /* a quarter ahead, so that a growing area comes here a few times only */
      size_t ahead = MAX (want_bytes / 4U, WORKMEM_MIN_RESERVE_STEP);
      size_t goal = (want_bytes < cur && ahead < cur - want_bytes) ? want_bytes + ahead : cur;
      size_t taken = workmem_reserve (0, goal - reserved, reservable);
      if (!__atomic_compare_exchange_n (&area->reserved_bytes, &reserved, reserved + taken, 0, __ATOMIC_SEQ_CST,
					__ATOMIC_RELAXED))
	{
	  /* another lane was faster */
	  workmem_unreserve (taken);
	  continue;
	}
      if (reserved + taken < want_bytes && reserved + taken < goal)
	{
	  /* nothing is left: the operator spills. Read again: another lane may have been given more since. */
	  size_t left = MAX (__atomic_load_n (&area->reserved_bytes, __ATOMIC_ACQUIRE), area->floor_bytes);
	  while (cur > left
		 && !__atomic_compare_exchange_n (&area->grant_bytes, &cur, left, 1, __ATOMIC_SEQ_CST,
						  __ATOMIC_RELAXED))
	    {
	      ;
	    }
	  cur = MIN (cur, left);
	}
      /* One lane may lower the grant while another reserves: each looks at the other's value after it has written its own,
       * so that no reservation stays above the grant. */
      (void) workmem_area_lower_grant (area, __atomic_load_n (&area->grant_bytes, __ATOMIC_SEQ_CST));
      break;
    }
  return cur;
}

/*
 * workmem_area_finish_growth () - the operator will not grow again: what it holds is all it needs until it is released
 *
 * Note: Not with other lanes at work on the area. What it holds on a runtime heap is counted there from now on, as any
 *       memory that cannot spill; the rest stays reserved. It no longer has a share of the target.
 */
void
workmem_area_finish_growth (workmem_area_t * area)
{
  if (area == NULL || !area->registered || !area->growing)
    {
      return;
    }
  area->growing = false;
  size_t used = __atomic_load_n (&area->reported_used_bytes, __ATOMIC_ACQUIRE);
  if (area->backed_by_heap)
    {
      __atomic_fetch_sub (&g_wm_grant.heap_backed_used_bytes, (int64_t) used, __ATOMIC_RELEASE);
      used = 0;
    }
  if (!area->counted)
    {
      return;
    }
  size_t reserved = __atomic_load_n (&area->reserved_bytes, __ATOMIC_ACQUIRE);
  if (reserved > used)
    {
      __atomic_store_n (&area->reserved_bytes, used, __ATOMIC_RELEASE);
      workmem_unreserve (reserved - used);
    }
  workmem_count_by_max (area->counted_max_bytes, -1);
  wm_look look;
  workmem_maybe_recompute_bound (&look, false);
}

bool
workmem_area_set_used (workmem_area_t * area, size_t new_used_bytes)
{
  if (area == NULL || !area->registered)
    {
      return true;
    }
  area->used_bytes = new_used_bytes;
  size_t cur_grant = __atomic_load_n (&area->grant_bytes, __ATOMIC_RELAXED);
  size_t old_reported = __atomic_load_n (&area->reported_used_bytes, __ATOMIC_RELAXED);
  int64_t delta = (int64_t) new_used_bytes - (int64_t) old_reported;
  if (__builtin_expect (delta >= WORKMEM_SET_USED_BATCH || delta <= -WORKMEM_SET_USED_BATCH
			|| (new_used_bytes == 0 && old_reported != 0) || new_used_bytes > cur_grant, 0))
    {
      __atomic_store_n (&area->reported_used_bytes, new_used_bytes, __ATOMIC_RELAXED);
      if (area->trace_peak != NULL && new_used_bytes > *area->trace_peak)
	{
	  *area->trace_peak = new_used_bytes;
	}
      if (area->backed_by_heap)
	{
	  if (!area->growing)
	    {
	      return true;	/* counted by its heap only */
	    }
	  int64_t prev_hb = __atomic_fetch_add (&g_wm_grant.heap_backed_used_bytes, delta, __ATOMIC_RELAXED);
	  if (((uint64_t) prev_hb >> 17) != ((uint64_t) (prev_hb + delta) >> 17))
	    {
	      workmem_on_untunable_drift ();
	    }
	}
      else
	{
	  rtmem_account_add_tunable (area->account, delta);
	  rtmem_account_tunable_delta (delta);
	  if (delta > 0 || (delta < 0 && (rtmem_is_under_pressure ())))
	    {
	      rtmem_check_growth ((delta > 0) ? area->account : NULL, (delta > 0) ? (size_t) delta : 0, 0);
	    }
	}
      cur_grant = workmem_area_check_grant (area, new_used_bytes);
    }
  return (new_used_bytes <= cur_grant);
}

void
workmem_area_add_used_concurrent (workmem_area_t * area, int64_t delta_bytes)
{
  if (area == NULL || !area->registered || delta_bytes == 0)
    {
      return;
    }
  size_t old_rep = __atomic_load_n (&area->reported_used_bytes, __ATOMIC_RELAXED);
  int64_t actual_delta = 0;
  for (;;)
    {
      int64_t next = (int64_t) old_rep + delta_bytes;
      if (next < 0)
	{
	  next = 0;
	}
      size_t new_rep = (size_t) next;
      actual_delta = (int64_t) new_rep - (int64_t) old_rep;
      if (actual_delta == 0)
	{
	  return;
	}
      if (__atomic_compare_exchange_n (&area->reported_used_bytes, &old_rep, new_rep, 1,
				       __ATOMIC_ACQ_REL, __ATOMIC_RELAXED))
	{
	  break;
	}
    }
  if (area->backed_by_heap)
    {
      if (!area->growing)
	{
	  return;		/* counted by its heap only */
	}
      int64_t prev_hb = __atomic_fetch_add (&g_wm_grant.heap_backed_used_bytes, actual_delta, __ATOMIC_RELAXED);
      if (((uint64_t) prev_hb >> 17) != ((uint64_t) (prev_hb + actual_delta) >> 17))
	{
	  workmem_on_untunable_drift ();
	}
    }
  else
    {
      rtmem_account_add_tunable (area->account, actual_delta);
      rtmem_account_tunable_delta (actual_delta);
      if (actual_delta > 0 || (actual_delta < 0 && (rtmem_is_under_pressure ())))
	{
	  rtmem_check_growth ((actual_delta > 0) ? area->account : NULL,
			      (actual_delta > 0) ? (size_t) actual_delta : 0, 0);
	}
    }
}

bool
workmem_area_add_used (workmem_area_t * area, int64_t delta_bytes)
{
  if (area == NULL || !area->registered)
    {
      return true;
    }
  int64_t next = (int64_t) area->used_bytes + delta_bytes;
  if (next < 0)
    {
      next = 0;
    }
  return workmem_area_set_used (area, (size_t) next);
}

void
workmem_area_release (workmem_area_t * area)
{
  if (area == NULL || !area->registered)
    {
      return;
    }
  size_t rep = __atomic_load_n (&area->reported_used_bytes, __ATOMIC_ACQUIRE);
  if (rep > 0)
    {
      int64_t sub = -((int64_t) rep);
      if (area->backed_by_heap)
	{
	  if (area->growing)
	    {
	      __atomic_fetch_add (&g_wm_grant.heap_backed_used_bytes, sub, __ATOMIC_RELAXED);
	    }
	}
      else
	{
	  rtmem_account_add_tunable (area->account, sub);
	  rtmem_account_tunable_delta (sub);
	}
      __atomic_store_n (&area->reported_used_bytes, 0, __ATOMIC_RELEASE);
    }
  area->used_bytes = 0;

  if (area->counted)
    {
      if (area->growing)
	{
	  workmem_count_by_max (area->counted_max_bytes, -1);
	}
      workmem_unreserve (__atomic_load_n (&area->reserved_bytes, __ATOMIC_ACQUIRE));
      wm_look look;
      workmem_maybe_recompute_bound (&look, false);
    }

  rtmem_query_account_t *old_account = area->account;
  __atomic_store_n (&area->grant_bytes, 0, __ATOMIC_RELEASE);
  __atomic_store_n (&area->reserved_bytes, 0, __ATOMIC_RELEASE);
  area->account = NULL;
  area->counted = false;
  area->backed_by_heap = false;
  area->of_worker = false;
  area->fixed_grant = false;
  area->registered = false;
  rtmem_account_unref (old_account);
  if (rtmem_is_under_pressure ())
    {
      rtmem_check_pressure_hook ();
    }
}

void *
workmem_buf_alloc (workmem_area_t * area, size_t size)
{
  if (size == 0)
    {
      return NULL;
    }
  void *ptr = NULL;
#if !defined (NDEBUG)
  if (prm_get_bool_value (PRM_ID_USE_SYSTEM_MALLOC))
    {
      ptr = malloc (size);
    }
  else
#endif
    {
      ptr = rtmem_workbuf_alloc (size);
    }
  if (ptr == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, size);
      return NULL;
    }
  if (area != NULL && area->registered)
    {
      /* Fixed-size buffers cannot shrink after allocation, so lock grant_bytes against check_grant. */
      area->fixed_grant = true;
    }
  (void) workmem_area_add_used (area, (int64_t) size);
#if defined (SERVER_MODE) && !defined (NDEBUG)
  thread_get_thread_entry_info ()->get_alloc_tracker ().increment (cubbase::restrack_caller::get (), size,
								   "work buffer", ptr);
#endif
  if (area != NULL && area->registered && rtmem_must_refuse (area->account))
    {
      workmem_buf_free (area, ptr, size);
      rtmem_set_limit_error (ARG_FILE_LINE, size);
      return NULL;
    }
  return ptr;
}

void
workmem_buf_free (workmem_area_t * area, void *ptr, size_t size)
{
  if (ptr == NULL)
    {
      return;
    }
  (void) workmem_area_add_used (area, -((int64_t) size));
#if !defined (NDEBUG)
#if defined (SERVER_MODE)
  thread_get_thread_entry_info ()->get_alloc_tracker ().decrement (ptr);
#endif
  if (prm_get_bool_value (PRM_ID_USE_SYSTEM_MALLOC))
    {
      free (ptr);
    }
  else
#endif
    {
      rtmem_workbuf_free (ptr, size);
    }
}

#if defined (SERVER_MODE)
#define WORKMEM_MIN_SLEEP_MSECS		10

/*
 * workmem_pay_growth_debt () - sleep for the memory the thread took while the server was near its limit
 *
 * Called where a query holds no critical section and no mutex. If it holds a page another thread may wait for, the debt
 * stays for the next place: memory is taken with a page held nearly always, and else no thread would be slowed. Up to 100 ms are slept at once; of more only 100 ms, and of over a second a second: the rest
 * waits for the next place, unless the server is no longer near its limit. The sleep is cut into short pieces, so that an
 * interrupt or a kill ends it at once.
 */
void
workmem_pay_growth_debt (THREAD_ENTRY * thread_p)
{
  int units = thread_p->growth_debt_usecs / (WORKMEM_MIN_SLEEP_MSECS * 1000);
  if ((units == 0 && !thread_p->growth_waits_scan) || !pgbuf_has_only_own_new_pages (thread_p))
    {
      return;
    }
  assert (!thread_p->get_csect_tracker ().is_any_entered ());

  if (!thread_p->check_interrupt || !logtb_is_current_active (thread_p))
    {
      thread_p->growth_debt_usecs = 0;
      thread_p->growth_waits_scan = false;
      return;
    }
  units = (units <= 10) ? units : (units <= 100) ? 10 : 100;
  thread_p->growth_debt_usecs -= units * WORKMEM_MIN_SLEEP_MSECS * 1000;
  bool is_watched = thread_p->growth_waits_scan;
  thread_p->growth_waits_scan = false;
  if (is_watched)
    {
      units = 100;		/* a second: the next scan has come by then */
    }
  int slept = 0;
  while (slept < units && !logtb_is_stop_requested (thread_p))
    {
      if (!is_watched && !rtmem_is_growth_slowed ())
	{
	  thread_p->growth_debt_usecs = 0;
	  break;
	}
      thread_sleep (WORKMEM_MIN_SLEEP_MSECS);
      slept++;
    }
  if (slept > 0)
    {
      __atomic_fetch_add (&g_wm_sleeps, 1, __ATOMIC_RELAXED);
      __atomic_fetch_add (&g_wm_slept_msecs, (uint64_t) slept * WORKMEM_MIN_SLEEP_MSECS, __ATOMIC_RELAXED);
    }
}
#endif
