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
 * exec_server_mode_env.hpp - an in-process SERVER_MODE server of one unit_tests/exec item, on a root of its own
 *			      (exec_root.hpp), and threads of it that run a test's code together
 *
 * The server boots as net_server_start () does, without the network layer (unit_tests/oos/test_oos_server_common.hpp).
 */

#ifndef _EXEC_SERVER_MODE_ENV_HPP_
#define _EXEC_SERVER_MODE_ENV_HPP_

#include "gtest/gtest.h"

#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <mutex>
#include <string>

#include "boot_sr.h"
#include "critical_section.h"
#include "error_manager.h"
#include "exec_root.hpp"
#include "log_impl.h"
#include "log_manager.h"
#include "message_catalog.h"
#include "system_parameter.h"
#include "thread_entry.hpp"
#include "thread_entry_task.hpp"
#include "thread_manager.hpp"
#include "tz_support.h"

namespace exec_test
{
  class ExecServerModeEnv : public ::testing::Environment
  {
    public:
      void SetUp () override
      {
	const char *db = "execdb";
	ASSERT_NO_FATAL_FAILURE (make_exec_root (db, m_root));
	// no stored procedure server: its socket's path would be longer than a socket path may be
	ASSERT_EQ (setenv ("CUBRID_STORED_PROCEDURE", "no", 1), 0);

	ASSERT_EQ (er_init ((m_root / "log" / "execdb.err").c_str (), ER_NEVER_EXIT), NO_ERROR);
	cubthread::initialize (m_thread_p);
	ASSERT_NE (m_thread_p, nullptr);
	ASSERT_EQ (msgcat_init (), NO_ERROR);
	ASSERT_EQ (tz_load (), NO_ERROR);
	(void) sysprm_load_and_init (db, NULL, SYSPRM_LOAD_ALL);
	ASSERT_EQ (sync_initialize_sync_stats (), NO_ERROR);
	ASSERT_EQ (csect_initialize_static_critical_sections (), NO_ERROR);
	CHECK_ARGS check_args = { true, true };
	ASSERT_EQ (boot_restart_server (m_thread_p, false, db, false, &check_args, NULL, true), NO_ERROR) << er_msg ();
	m_booted = true;
      }

      void TearDown () override
      {
	if (m_booted)
	  {
	    (void) xboot_shutdown_server (m_thread_p, ER_THREAD_FINAL);
	  }
	remove_exec_root (m_root);
      }

    private:
      fs::path m_root;
      THREAD_ENTRY *m_thread_p = nullptr;
      bool m_booted = false;
  };

  // runs body (thread entry, 0 .. count - 1) on count threads of the server at once, each in a transaction of its own
  inline void run_together (int count, const std::function<void (THREAD_ENTRY *, int)> &body)
  {
    std::mutex mutex;
    std::condition_variable cond;
    int ready = 0, done = 0;
    cubthread::worker_pool *pool =
	    thread_create_worker_pool (count, 1, "exec-test", thread_get_entry_manager ());
    ASSERT_NE (pool, nullptr);

    for (int i = 0; i < count; i++)
      {
	auto task = [ &, i] (cubthread::entry &thread_ref)
	{
	  TRAN_STATE state;
	  const int tran_index = logtb_assign_tran_index (&thread_ref, NULL_TRANID, TRAN_ACTIVE, NULL, &state,
				 TRAN_LOCK_INFINITE_WAIT, TRAN_READ_COMMITTED);
	  EXPECT_NE (tran_index, NULL_TRAN_INDEX);
	  {
	    std::unique_lock<std::mutex> lock (mutex);
	    ready++;
	    cond.notify_all ();
	    cond.wait (lock, [&] { return ready == count; });
	  }
	  body (&thread_ref, i);
	  logtb_release_tran_index (&thread_ref, tran_index);
	  std::unique_lock<std::mutex> lock (mutex);
	  done++;
	  cond.notify_all ();
	};
	cubthread::get_manager ()->push_task (pool, new cubthread::entry_callable_task (task));
      }
    {
      std::unique_lock<std::mutex> lock (mutex);
      cond.wait (lock, [&] { return done == count; });
    }
    cubthread::get_manager ()->destroy_worker_pool (pool);
  }
}

#endif /* _EXEC_SERVER_MODE_ENV_HPP_ */
