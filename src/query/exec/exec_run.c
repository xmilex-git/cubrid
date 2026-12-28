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
 * exec_run.c - the constants of an execution, and whether it has to stop (CBRD-28986)
 */

#include "exec_run.h"

#include <assert.h>
#include <string.h>
#include <time.h>
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "log_impl.h"
#include "memory_alloc.h"
#include "page_buffer.h"
#include "query_manager.h"
#include "runtime_memory.h"
#include "thread_entry.hpp"
#include "thread_manager.hpp"
#include "tz_support.h"
#include "util_func.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/*
 * qexec_get_local_datetime () - the local date and time of a second, for SYSDATE and the like
 *   return: NO_ERROR, or ER_code
 *   sec(in): seconds since the epoch
 *   datetime(out): its local date and time, with no milliseconds
 *
 * Note: Each query starts with this, whether it uses the time or not. localtime_r () parses the rule of the time zone
 *	 and takes a lock of the process each time, so a thread keeps the last second it converted.
 */
static int
qexec_get_local_datetime (time_t sec, DB_DATETIME * datetime)
{
  static thread_local time_t last_sec = -1;
  static thread_local DB_DATETIME last_datetime;

  if (sec != last_sec)
    {
      struct tm tm_val;
      int error;

      if (localtime_r (&sec, &tm_val) == NULL)
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_DATE_CONVERSION, 0);
	  return ER_DATE_CONVERSION;
	}
      error = db_datetime_encode (&last_datetime, tm_val.tm_mon + 1, tm_val.tm_mday, tm_val.tm_year + 1900,
				  tm_val.tm_hour, tm_val.tm_min, tm_val.tm_sec, 0);
      if (error != NO_ERROR)
	{
	  last_sec = -1;
	  return error;
	}
      last_sec = sec;
    }

  *datetime = last_datetime;
  return NO_ERROR;
}

/*
 * qexec_stmt_const_take () - take the constants of an execution at its start
 *   return: NO_ERROR, or ER_DATE_CONVERSION or the error of encoding the time
 *   thread_p(in):
 *   const_flags(in): XASL_PLAN_CONST_*, the optional constants the plan reads
 *   stmt_const(out):
 *
 * The time and the unseeded RAND () and DRAND () are taken for every execution, as the legacy executor takes them;
 * the session's time zone and the server's offset from UTC only when const_flags asks, since a statement that does
 * not read them would pay for nothing (asking the C library for the offset reads the zone file).
 */
int
qexec_stmt_const_take (THREAD_ENTRY * thread_p, uint32_t const_flags, STMT_CONST_SNAPSHOT * stmt_const)
{
  struct drand48_data *rand_buf_p;
  time_t sec;
  int millisec;
  int error;

  util_get_second_and_ms_since_epoch (&sec, &millisec);
  stmt_const->sys_epochtime = (DB_TIMESTAMP) sec;
  error = qexec_get_local_datetime (sec, &stmt_const->sys_datetime);
  if (error != NO_ERROR)
    {
      return error;
    }
  stmt_const->sys_datetime.time += millisec;

  rand_buf_p = qmgr_get_rand_buf (thread_p);
  lrand48_r (rand_buf_p, &stmt_const->lrand);
  drand48_r (rand_buf_p, &stmt_const->drand);

  assert ((const_flags & ~XASL_PLAN_CONST_ALL) == 0);
  stmt_const->taken = const_flags;
  if (const_flags & XASL_PLAN_CONST_SESSION_TZ)
    {
      tz_get_session_tz_region (&stmt_const->session_tz_region);
    }
  if (const_flags & XASL_PLAN_CONST_SYS_TZ_OFFSET)
    {
      stmt_const->sys_tz_offset_mins = tz_get_offset_in_mins ();
    }
  return NO_ERROR;
}

/* The part of the look that a statement that goes on pays, for each row when a parent asks for one row at a time: false
 * when no reason to stop is there. true when one may be there, also that of another statement or of work that may not be
 * interrupted. Any order of the loads does: a reason that comes now is found by the next look. */
static inline bool
qexec_may_have_to_stop (THREAD_ENTRY * thread_p, const EXEC_RUN * run)
{
  const rtmem_query_account_t *acc = run->account;
  const LOG_TDES *tdes = LOG_FIND_CURRENT_TDES (thread_p);
  INT64 now;

  return __atomic_load_n (&g_rtmem_pending_aborts, __ATOMIC_RELAXED) != 0
    || (acc != NULL && ((__atomic_load_n (&acc->flags, __ATOMIC_RELAXED) & RTMEM_ACC_FLAG_MUST_FAIL) != 0
			|| __atomic_load_n (&acc->no_memory, __ATOMIC_RELAXED) != 0))
    || (tdes != NULL && (tdes->interrupt || (tdes->query_timeout > 0 && logtb_is_query_deadline_passed (tdes, &now))));
}

/*
 * qexec_check_stop () - whether the statement has to end now: interrupted, over its query_timeout, refused memory, or
 *			 chosen to end for runtime_memory_limit
 *   return: NO_ERROR, or ER_INTERRUPTED with the error set; the end of the query names the limit if that was the reason
 *   thread_p(in):
 *   run(in): the execution, whose account the limit marks
 *
 * With the interrupt check of the thread off, only the memory still ends the statement, as in
 * qmgr_is_query_interrupted (). For a statement that goes on it is a few loads of what other threads share, and no write;
 * one that was chosen for the limit and has given memory back since takes the request back here, one time.
 */
int
qexec_check_stop (THREAD_ENTRY * thread_p, const EXEC_RUN * run)
{
  bool continue_checking;

  if (__builtin_expect (!qexec_may_have_to_stop (thread_p, run), 1))
    {
      return NO_ERROR;
    }
  if (rtmem_heap_is_aborted_fast (run->heap_id, true) || rtmem_heap_must_fail (run->heap_id)
      || (logtb_get_check_interrupt (thread_p) && logtb_is_interrupted (thread_p, false, &continue_checking)))
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_INTERRUPTED, 0);
      return ER_INTERRUPTED;
    }
  return NO_ERROR;
}
