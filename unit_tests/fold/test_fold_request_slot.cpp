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

// A session inside the server holds one of the request pool's concurrency slots while it runs
// (max_request_concurrency=2 here), and gives it back while it sleeps. So statements beyond the slots are not held
// up by the sleeping ones. (A lock waiter and a session waiting for the PL server are not tested here: the pool
// also adds a slot for a request that has waited 50 ms, so a test of statements cannot tell a waiter that keeps
// its slot from one that lends it. The lending itself is in tla_paths, the slot spec's paths.)

#include "fold_test_env.hpp"

#include <sched.h>

using namespace fold_test;

namespace
{
  root &R ()
  {
    return server_environment::instance ();
  }

  // A csql statement in the background; its wall time and its output when it ends.
  struct statement
  {
    pid_t pid = -1;
    std::string file;

    explicit statement (const std::string &sql)
    {
      pid = R ().spawn ({"bash", "-c", "s=$(date +%s%N); csql -u dba -c \"$1\" \"$2\"; echo \"ELAPSED $(( ($(date +%s%N) - s) / 1000000 ))\"",
			 "bash", sql, R ().db}, file);
    }

    // Milliseconds the statement took; -1 when it reported an error.
    long finish ()
    {
      root::wait (pid);
      const std::string text = read_file (file);
      const size_t elapsed = text.rfind ("ELAPSED ");
      if (text.find ("ERROR") != std::string::npos || elapsed == std::string::npos)
	{
	  ADD_FAILURE () << text;
	  return -1;
	}
      return atol (text.c_str () + elapsed + 8);
    }
  };

  long statistic (const std::string &name)
  {
    for (const auto &line : lines (R ().run ({"cubrid", "statdump", R ().db}).output))
      {
	const size_t at = line.find ("Num_request_" + name + " ");
	if (at != std::string::npos)
	  {
	    return atol (line.c_str () + line.find ('=') + 1);
	  }
      }
    ADD_FAILURE () << "no statistic " << name;
    return -1;
  }

  long quick_statement ()
  {
    return statement ("select 1").finish ();
  }
}

class FoldRequestSlot : public ::testing::Test
{
  protected:
    static void SetUpTestSuite ()
    {
      ASSERT_EQ (R ().csql ({"-c", "create table t (id int primary key, v int); insert into t values (1,0),(2,0),(3,0)"}, "").status, 0);
    }
};

// Six statements that sleep on two slots: none waits for another to end, a new statement starts at
// once, and the pool is back at two slots afterwards.
TEST_F (FoldRequestSlot, SleepingStatementsHoldUpNobody)
{
  std::vector<statement> sleepers;
  for (int i = 0; i < 6; i++)
    {
      sleepers.emplace_back ("select sleep(v+4) from t where id=2");
    }
  sleep (2);
  EXPECT_LT (quick_statement (), 1500);
  const long total = statistic ("concurrency_total"), busy = statistic ("concurrency_busy");
  EXPECT_GE (total, 6);
  EXPECT_GE (busy, 6);
  for (auto &s : sleepers)
    {
      EXPECT_LT (s.finish (), 7000);	// 4 seconds of sleep each; one that waited for another's slot takes 8
    }
  sleep (3);
  EXPECT_EQ (statistic ("concurrency_total"), 2);
}

// max_request_concurrency may not be below the number of CPUs the server sees: the server (and what it starts)
// is started on two of this process's CPUs; the statements of the tests run on all of them.
class two_cpu_server : public server_environment
{
  public:
    using server_environment::server_environment;

    void SetUp () override
    {
      cpu_set_t all, two;
      ASSERT_EQ (sched_getaffinity (0, sizeof (all), &all), 0);
      CPU_ZERO (&two);
      for (int cpu = 0, taken = 0; cpu < CPU_SETSIZE && taken < 2; cpu++)
	{
	  if (CPU_ISSET (cpu, &all))
	    {
	      CPU_SET (cpu, &two);
	      taken++;
	    }
	}
      ASSERT_EQ (sched_setaffinity (0, sizeof (two), &two), 0);
      server_environment::SetUp ();
      ASSERT_EQ (sched_setaffinity (0, sizeof (all), &all), 0);
    }
};

int
main (int argc, char **argv)
{
  return fold_test::run_all (argc, argv, new two_cpu_server ("fslot", "max_request_concurrency=2\nstored_procedure=yes\n"));
}
