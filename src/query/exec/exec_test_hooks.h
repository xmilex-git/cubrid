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
 * exec_test_hooks.h - event counters the query executor unit tests (unit_tests/exec) read
 *
 * Built only with CUBRID_UNIT_TEST_ENABLED: elsewhere EXEC_TEST_COUNT () is empty. A counter counts the events of
 * the calling thread since that thread's last exec_test_reset_counts (), so a test that runs the code under test on
 * its own thread (SA_MODE) reads an exact number whatever other threads do. A new counter is one enumerator here
 * and one EXEC_TEST_COUNT () where the event happens.
 */

#ifndef _EXEC_TEST_HOOKS_H_
#define _EXEC_TEST_HOOKS_H_

#if defined (CUBRID_UNIT_TEST_ENABLED)
#include <stdint.h>

typedef enum
{
  EXEC_TEST_COUNTER_PRIVATE_ALLOC,	/* db_private_alloc and db_private_realloc calls */
  EXEC_TEST_COUNTER_PAGE_FIX,	/* page fix requests, through every pgbuf_fix entry point */
  EXEC_TEST_COUNTER_LEGACY_BRIDGE,	/* legacy XASL trees RS_LEGACY_XASL_BRIDGE ran */
  EXEC_TEST_COUNTER_ROWSET_DECODE,	/* values decoded into a rowset cell, NULLs included */
  EXEC_TEST_COUNTER_COUNT
} EXEC_TEST_COUNTER;

extern void exec_test_count (EXEC_TEST_COUNTER counter);
extern uint64_t exec_test_get_count (EXEC_TEST_COUNTER counter);
extern void exec_test_reset_counts (void);

#define EXEC_TEST_COUNT(counter) exec_test_count (counter)
#else /* CUBRID_UNIT_TEST_ENABLED */
#define EXEC_TEST_COUNT(counter)
#endif /* CUBRID_UNIT_TEST_ENABLED */

#endif /* _EXEC_TEST_HOOKS_H_ */
