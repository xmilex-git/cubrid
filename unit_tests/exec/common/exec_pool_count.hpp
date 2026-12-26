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
 * exec_pool_count.hpp - what the pool of the plans holds: the plans, their link tables, texts and clones of the plan
 *			 cache come from it, and all of it must be back at the end of a test
 */

#ifndef _EXEC_POOL_COUNT_HPP_
#define _EXEC_POOL_COUNT_HPP_

#include "runtime_memory.h"
#include "system_parameter.h"

namespace exec_test
{
  inline size_t pool_bytes_in_use ()
  {
    size_t free_bytes = 0;
    const size_t held = rtmem_get_pool_bytes (&free_bytes);
    return held - free_bytes;
  }

  // use_system_malloc (the _mc items of a debug build) takes what the pool gives from malloc
  inline bool pool_is_counted ()
  {
#if defined (NDEBUG)
    return true;
#else
    return !prm_get_bool_value (PRM_ID_USE_SYSTEM_MALLOC);
#endif
  }
}

#endif /* _EXEC_POOL_COUNT_HPP_ */
