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

// A tool of another host without another host: a network namespace of its own, made without privilege (a user
// namespace with slirp4netns). This host is HOST_FROM_NAMESPACE there, and the files are this host's.

#ifndef _FOLD_TEST_REMOTE_HPP_
#define _FOLD_TEST_REMOTE_HPP_

#include "fold_test_env.hpp"

#include <fcntl.h>
#include <poll.h>
#include <sched.h>
#include <sys/syscall.h>
#include <sys/wait.h>

#if !defined (SYS_setns)
#define SYS_setns 308	// x86_64; the build's C library headers are older than the kernel
#endif

namespace fold_test
{
  namespace remote
  {
    const char *const HOST_FROM_NAMESPACE = "10.0.2.2";

    static pid_t namespace_holder = -1, namespace_network = -1;

    inline void end_namespace ()
    {
      for (pid_t pid : {namespace_network, namespace_holder})
        {
	if (pid > 0)
	  {
	    kill (pid, SIGKILL);
	    waitpid (pid, nullptr, 0);
	  }
        }
    }

    // The process that holds the namespace, made at the first use.
    inline pid_t the_namespace ()
    {
      if (namespace_holder > 0)
        {
	return namespace_holder;
        }
      fflush (nullptr);
      namespace_holder = fork ();
      if (namespace_holder == 0)
        {
	execlp ("unshare", "unshare", "-r", "-n", "sleep", "600", (char *) nullptr);
	_exit (127);
        }
      atexit (end_namespace);
      for (int i = 0; i < 200 && read_file ("/proc/" + std::to_string (namespace_holder) + "/comm") != "sleep\n"; i++)
        {
	usleep (20 * 1000);
        }
      int ready[2];
      if (pipe (ready) != 0)
        {
	ADD_FAILURE () << "pipe failed";
	return namespace_holder;
        }
      namespace_network = fork ();
      if (namespace_network == 0)
        {
	close (ready[0]);
	const std::string fd = "--ready-fd=" + std::to_string (ready[1]), holder = std::to_string (namespace_holder);
	if (freopen ("/dev/null", "w", stdout) == nullptr || freopen ("/dev/null", "w", stderr) == nullptr)
	  {
	    _exit (126);
	  }
	execlp ("slirp4netns", "slirp4netns", "--configure", "--mtu=65520", fd.c_str (), holder.c_str (), "tap0", (char *) nullptr);
	_exit (127);
        }
      close (ready[1]);
      char byte = 0;
      struct pollfd p = {ready[0], POLLIN, 0};
      EXPECT_TRUE (poll (&p, 1, 10000) > 0 && read (ready[0], &byte, 1) == 1) << "slirp4netns did not come up";
      close (ready[0]);
      return namespace_holder;
    }

    // The calling process (a child with one thread) moves into the namespace.
    inline bool enter_namespace ()
    {
      const std::string of = "/proc/" + std::to_string (the_namespace ()) + "/ns/";
      const int user = open ((of + "user").c_str (), O_RDONLY), net = open ((of + "net").c_str (), O_RDONLY);
      return user >= 0 && net >= 0 && syscall (SYS_setns, user, CLONE_NEWUSER) == 0 && syscall (SYS_setns, net, CLONE_NEWNET) == 0;
    }
  }
}

#endif // _FOLD_TEST_REMOTE_HPP_
