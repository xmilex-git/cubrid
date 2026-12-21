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
 * exec_test_hooks.c - event counters the query executor unit tests (unit_tests/exec) read
 */

#include "exec_test_hooks.h"

#if defined (CUBRID_UNIT_TEST_ENABLED)
#include <string.h>

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* one array per thread: each thread writes only its own, so no atomics and no shared cache line */
static thread_local uint64_t exec_Test_counts[EXEC_TEST_COUNTER_COUNT];

void
exec_test_count (EXEC_TEST_COUNTER counter)
{
  exec_Test_counts[counter]++;
}

uint64_t
exec_test_get_count (EXEC_TEST_COUNTER counter)
{
  return exec_Test_counts[counter];
}

void
exec_test_reset_counts (void)
{
  memset (exec_Test_counts, 0, sizeof (exec_Test_counts));
}
#endif /* CUBRID_UNIT_TEST_ENABLED */
