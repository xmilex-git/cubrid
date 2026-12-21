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
 * exec_server_env.hpp - a CUBRID root and an in-process SA_MODE server of one unit_tests/exec item
 *
 * The root, EXEC_TEST_RUN_DIR/<EXEC_TEST_ITEM>, has its own conf/, databases/, log/, tmp/ and var/; everything else
 * links into the install ($CUBRID of the ctest item). So the items run side by side, a test may change its conf, and
 * the install is never written. ExecSaEnv makes the root and its database from scratch and boots the database in this
 * process; it removes the root when every test passed and keeps it for reading otherwise.
 */

#ifndef _EXEC_SERVER_ENV_HPP_
#define _EXEC_SERVER_ENV_HPP_

#include "gtest/gtest.h"

#include <cstdlib>
#include <filesystem>
#include <string>

#include "db_client_type.hpp"
#include "dbi.h"
#include "error_manager.h"

namespace exec_test
{
  namespace fs = std::filesystem;

  class ExecSaEnv : public ::testing::Environment
  {
    public:
      explicit ExecSaEnv (std::string db_name = "execdb")
	: m_db (std::move (db_name))
      {
      }

      void SetUp () override
      {
	const char *install = getenv ("CUBRID");
	const char *item = getenv ("EXEC_TEST_ITEM");
	ASSERT_TRUE (install != nullptr && item != nullptr) << "run it through ctest: CUBRID or EXEC_TEST_ITEM is not set";
	ASSERT_TRUE (fs::exists (fs::path (install) / "bin" / "cubrid")) << "CUBRID is not an install: \"" << install << "\"";
	// the root is removed below: it must stay a direct child of the run directory
	ASSERT_TRUE (item[0] != '\0' && item[0] != '.' && std::string (item).find ('/') == std::string::npos) << item;
	m_root = fs::path (EXEC_TEST_RUN_DIR) / item;

	fs::remove_all (m_root);
	for (const char *own :
	     { "conf", "databases", "log", "tmp", "var"
	     })
	  {
	    fs::create_directories (m_root / own);
	  }
	for (const auto &entry : fs::directory_iterator (install))
	  {
	    if (!fs::exists (m_root / entry.path ().filename ()))
	      {
		fs::create_symlink (entry.path (), m_root / entry.path ().filename ());
	      }
	  }
	for (const auto &entry : fs::directory_iterator (fs::path (install) / "conf"))
	  {
	    if (entry.is_regular_file ())
	      {
		fs::copy_file (entry.path (), m_root / "conf" / entry.path ().filename ());
	      }
	  }

	// from here on every CUBRID path of this process and of its children is the root's
	const std::string cubrid = (fs::path (install) / "bin" / "cubrid").string ();
	ASSERT_EQ (setenv ("CUBRID", m_root.c_str (), 1), 0);
	ASSERT_EQ (setenv ("CUBRID_DATABASES", (m_root / "databases").c_str (), 1), 0);
	ASSERT_EQ (setenv ("CUBRID_TMP", (m_root / "tmp").c_str (), 1), 0);

	const fs::path db_dir = m_root / "databases" / m_db;
	const fs::path createdb_log = m_root / "log" / "createdb.log";
	fs::create_directories (db_dir);
	const std::string createdb = "'" + cubrid + "' createdb --db-volume-size=20M --log-volume-size=20M -F '"
				     + db_dir.string () + "' " + m_db + " en_US.utf8 > '" + createdb_log.string () + "' 2>&1";
	ASSERT_EQ (std::system (createdb.c_str ()), 0) << "createdb failed, see " << createdb_log;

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
	if (::testing::UnitTest::GetInstance ()->Passed ())
	  {
	    fs::remove_all (m_root);
	  }
      }

    private:
      std::string m_db;
      fs::path m_root;
      bool m_booted = false;
  };
}

#endif /* _EXEC_SERVER_ENV_HPP_ */
