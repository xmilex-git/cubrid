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
 * exec_server_env.hpp - an in-process SA_MODE server of one unit_tests/exec item, on a root of its own (exec_root.hpp)
 */

#ifndef _EXEC_SERVER_ENV_HPP_
#define _EXEC_SERVER_ENV_HPP_

#include "gtest/gtest.h"

#include <string>

#include "db_client_type.hpp"
#include "dbi.h"
#include "error_manager.h"
#include "exec_root.hpp"

namespace exec_test
{
  class ExecSaEnv : public ::testing::Environment
  {
    public:
      explicit ExecSaEnv (std::string db_name = "execdb", bool all_locales = false)
	: m_db (std::move (db_name)), m_all_locales (all_locales)
      {
      }

      void SetUp () override
      {
	ASSERT_NO_FATAL_FAILURE (make_exec_root (m_db, m_root, m_all_locales));

	er_init ((m_root / "log" / (m_db + ".err")).c_str (), ER_NEVER_EXIT);
	// a client type no program has keeps db_restart from starting the PL server, which no item uses yet
	db_set_client_type (DB_CLIENT_TYPE_MAX);
	const int error = db_restart ("exec_unit_test", FALSE, m_db.c_str ());
	ASSERT_EQ (error, NO_ERROR) << er_msg ();
	m_booted = true;
      }

      void TearDown () override
      {
	if (m_booted)
	  {
	    (void) db_commit_transaction ();
	    EXPECT_EQ (db_shutdown (), NO_ERROR) << er_msg ();
	  }
	remove_exec_root (m_root);
      }

    private:
      std::string m_db;
      bool m_all_locales;
      fs::path m_root;
      bool m_booted = false;
  };
}

#endif /* _EXEC_SERVER_ENV_HPP_ */
