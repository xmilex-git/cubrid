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
 * exec_query.hpp - a query of a test in a SERVER_MODE server, and the memory parameters of the server for one test
 */

#ifndef _EXEC_QUERY_HPP_
#define _EXEC_QUERY_HPP_

#include "gtest/gtest.h"

#include <cstddef>

#include "log_impl.h"
#include "query_manager.h"
#include "runtime_memory.h"
#include "system_parameter.h"
#include "thread_entry.hpp"
#include "xserver_interface.h"

namespace exec_test
{
  const size_t MB = 1024 * 1024;

  // use_system_malloc (the _mc items of a debug build) takes what the runtime heaps give from malloc and counts nothing
  inline bool heaps_are_counted ()
  {
#if defined (NDEBUG)
    return true;
#else
    return !prm_get_bool_value (PRM_ID_USE_SYSTEM_MALLOC);
#endif
  }

  // a memory parameter for one test, applied as a change of it by a session is
  class memory_param
  {
    public:
      memory_param (PARAM_ID id, size_t bytes)
	: m_id (id)
	, m_old (prm_get_bigint_value (id))
      {
	set (bytes);
      }
      ~memory_param ()
      {
	set (m_old);
      }

    private:
      void set (UINT64 bytes)
      {
	// as the server does it: a parameter that was not in the conf is no longer at its default (a limit of its own)
	SYSPRM_ASSIGN_VALUE assignment = {};
	assignment.prm_id = m_id;
	assignment.value.bi = bytes;
	sysprm_change_parameter_values (&assignment, false, true);
      }

      PARAM_ID m_id;
      UINT64 m_old;
  };

  // runs body with a query of the thread's transaction, whose context is attached as an execution attaches it; the
  // account of the query holds nothing after its end
  template <typename Body>
  void with_query (THREAD_ENTRY *thread_p, const Body &body)
  {
    QUERY_ID query_id;
    ASSERT_EQ (bridge_qmgr_add_test_query (thread_p, false, &query_id), NO_ERROR);
    rtmem_query_ctx_t *qctx = qmgr_get_query_ctx (thread_p, query_id);
    ASSERT_NE (qctx, nullptr);
    rtmem_query_account_t *acc = rtmem_qctx_get_account (qctx);
    rtmem_account_ref (acc);
    {
      rtmem_worker_guard guard (thread_p->private_heap_id, acc, qctx);
      body (query_id, qctx);
    }
    // the look of an operator leaves an interrupt set; the end of a statement clears it (qexec_execute_query ())
    (void) logtb_set_tran_index_interrupt (thread_p, LOG_FIND_THREAD_TRAN_INDEX (thread_p), false);
    EXPECT_EQ (xqmgr_end_query (thread_p, query_id), NO_ERROR);
    EXPECT_EQ (acc->untunable_bytes, 0);
    EXPECT_EQ (acc->tunable_bytes, 0);
    rtmem_account_unref (acc);
  }
}

#endif /* _EXEC_QUERY_HPP_ */
