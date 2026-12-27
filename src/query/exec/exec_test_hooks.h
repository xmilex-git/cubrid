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
 * exec_test_hooks.h - event counters the query executor unit tests (unit_tests/exec) read, and the places they fail
 *
 * Built only with CUBRID_UNIT_TEST_ENABLED: elsewhere EXEC_TEST_COUNT () is empty. A counter counts the events of
 * the calling thread since that thread's last exec_test_reset_counts (), so a test that runs the code under test on
 * its own thread (SA_MODE) reads an exact number whatever other threads do. A new counter is one enumerator here
 * and one EXEC_TEST_COUNT () where the event happens.
 */

#ifndef _EXEC_TEST_HOOKS_H_
#define _EXEC_TEST_HOOKS_H_

#if defined (CUBRID_UNIT_TEST_ENABLED)
#include <stddef.h>
#include <stdint.h>

typedef enum
{
  EXEC_TEST_COUNTER_PRIVATE_ALLOC,	/* db_private_alloc and db_private_realloc calls */
  EXEC_TEST_COUNTER_PAGE_FIX,	/* page fix requests, through every pgbuf_fix entry point */
  EXEC_TEST_COUNTER_LEGACY_BRIDGE,	/* legacy XASL trees RS_LEGACY_XASL_BRIDGE ran */
  EXEC_TEST_COUNTER_CTX_INIT,	/* contexts of a plan that were made */
  EXEC_TEST_COUNTER_ROWSET_DECODE,	/* values decoded into a rowset cell, NULLs included */
  EXEC_TEST_COUNTER_WORK_MEMORY_WRITE,	/* atomic writes of a work area's ask, a CAS that fails too */
  EXEC_TEST_COUNTER_HASH_GBY_SHRINK,	/* a hash GROUP BY's table gave work buffers back while it still took rows */
  EXEC_TEST_COUNTER_TRACE_CLOCK,	/* looks at the clock for the trace of a node */
  EXEC_TEST_COUNTER_NUMBERS_MADE,	/* columns of a batch, and constants, that became numbers (rowset_numeric.h) */
  EXEC_TEST_COUNTER_STEP_DBVAL,	/* cells that a step of a program read or wrote as a DB_VALUE */
  EXEC_TEST_COUNTER_DISCARD_IN_FLUSH,	/* a temp page is read for the last time while its flush is under way */
  EXEC_TEST_COUNTER_COUNT
} EXEC_TEST_COUNTER;

/* places where a test makes the code fail as an error there would: EXEC_TEST_FAIL () sets ER_GENERIC_ERROR and is
 * true at the hit exec_test_fail_after () armed, on the arming thread, once */
typedef enum
{
  EXEC_TEST_FAIL_SPILL_WRITE,	/* a cluster a TEMP_STORE is about to write */
  EXEC_TEST_FAIL_SPILL_READ,	/* a cluster a TEMP_STORE is about to read */
  EXEC_TEST_FAIL_HASH_GBY_EVICT,	/* a group a hash GROUP BY's table is about to let go */
  EXEC_TEST_FAIL_CTX_ALLOC,	/* the block of a context: no memory */
  EXEC_TEST_FAIL_COUNT
} EXEC_TEST_FAIL_POINT;

/* places where a test runs a function of its own, on the thread that set it */
typedef enum
{
  EXEC_TEST_CALL_HASH_GBY_ASK,	/* a hash GROUP BY's table is about to ask its work area; what its
				 * work buffers have */
  EXEC_TEST_CALL_HASH_GBY_GROUPS,	/* it asks because of the group that it just took, before that group's row is done */
  EXEC_TEST_CALL_TEMP_FILE_RETIRE,	/* a temp file is given back; the address of its VFID */
  EXEC_TEST_CALL_WORK_MEMORY_COUNTED,	/* a work area that starts is counted, and its thread has not looked at the others */
  EXEC_TEST_CALL_WORK_MEMORY_BOUND,	/* a thread has looked at the work areas and has not stored their bound */
  EXEC_TEST_CALL_COUNT
} EXEC_TEST_CALL_POINT;

extern void exec_test_count (EXEC_TEST_COUNTER counter);
extern uint64_t exec_test_get_count (EXEC_TEST_COUNTER counter);
extern void exec_test_reset_counts (void);
extern void exec_test_fail_after (EXEC_TEST_FAIL_POINT point, uint64_t passes);
extern void exec_test_disarm (EXEC_TEST_FAIL_POINT point);
extern bool exec_test_fail (EXEC_TEST_FAIL_POINT point);
extern void exec_test_set_call (EXEC_TEST_CALL_POINT point, void (*function) (size_t));
extern void exec_test_call (EXEC_TEST_CALL_POINT point, size_t value);

#define EXEC_TEST_COUNT(counter) exec_test_count (counter)
#define EXEC_TEST_FAIL(point) exec_test_fail (point)
#define EXEC_TEST_CALL(point, value) exec_test_call (point, value)
#else /* CUBRID_UNIT_TEST_ENABLED */
#define EXEC_TEST_COUNT(counter)
#define EXEC_TEST_FAIL(point) false
#define EXEC_TEST_CALL(point, value)
#endif /* CUBRID_UNIT_TEST_ENABLED */

#endif /* _EXEC_TEST_HOOKS_H_ */
