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

// A session thread gives its thread entry back when its session ends. The entry must carry
// nothing of the session: the next thread that claims it (a request worker started for a csql)
// would serve a connection with the dead session's private page list (an assert in a debug build,
// a crash otherwise). Rounds: many csql at once (every request worker runs once, then times out
// after thread_worker_timeout_seconds=4 and gives its entry back), eight driver sessions that open
// together and end (their entries go on top of the free entries), then one csql.

#include "fold_test_cci.hpp"

#include <atomic>
#include <thread>

using namespace fold_test;

namespace
{
  root &R ()
  {
    return server_environment::instance ();
  }

  std::string brokers (const root &r)
  {
    return r.broker_section ("ENTRY", 0, "MIN_NUM_APPL_SERVER=8\nMAX_NUM_APPL_SERVER=8\n");
  }

  void round ()
  {
    std::vector<pid_t> clients;
    for (int k = 0; k < 40; k++)
      {
	std::string out;
	clients.push_back (R ().spawn ({"csql", "-u", "dba", R ().db, "-c", "SELECT SLEEP(1)"}, out));
      }
    for (pid_t client : clients)
      {
	EXPECT_EQ (root::wait (client), 0);
      }
    usleep (6 * 1000 * 1000);	// past the workers' timeout

    std::vector<std::thread> sessions;
    std::atomic<int> opened {0};
    for (int k = 0; k < 8; k++)
      {
	sessions.emplace_back ([&opened]
	{
	  driver d;
	  if (d.connect (R ().db, R ().broker_port) && d.sql ("SELECT CURRENT_USER").value () == "DBA")
	    {
	      opened++;
	    }
	  usleep (1000 * 1000);
	});
      }
    for (auto &session : sessions)
      {
	session.join ();
      }
    EXPECT_EQ (opened.load (), 8);
    usleep (1000 * 1000);

    const auto after = R ().csql ({"-c", "SELECT 1"}, "");
    EXPECT_EQ (after.status, 0) << after.output;
    ASSERT_GT (R ().server_pid (), 0) << "the server is gone";
  }
}

TEST (FoldThreadEntry, EntryOfEndedSessionServesNextConnection)
{
  for (int r = 1; r <= 3; r++)
    {
      SCOPED_TRACE ("round " + std::to_string (r));
      ASSERT_NO_FATAL_FAILURE (round ());
    }
}

int
main (int argc, char **argv)
{
  return fold_test::run_all (argc, argv, new server_environment ("fentry", std::string (root::SESSION_PARAMETERS)
							       + "thread_worker_timeout_seconds=4\n", brokers));
}
