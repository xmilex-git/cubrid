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
 * exec_root.hpp - the CUBRID root and the database of one unit_tests/exec item
 *
 * The root, EXEC_TEST_RUN_DIR/<EXEC_TEST_ITEM>, has its own conf/, databases/, log/, tmp/ and var/; everything else
 * links into the install ($CUBRID of the ctest item). So the items run side by side, a test may change its conf, and
 * the install is never written.
 */

#ifndef _EXEC_ROOT_HPP_
#define _EXEC_ROOT_HPP_

#include "gtest/gtest.h"

#include <cstdlib>
#include <filesystem>
#include <string>

namespace exec_test
{
  namespace fs = std::filesystem;

  // makes the root and its database from scratch, and points every CUBRID path of this process and its children at it
  inline void make_exec_root (const std::string &db, fs::path &root, bool all_locales = false)
  {
    const char *install = getenv ("CUBRID");
    const char *item = getenv ("EXEC_TEST_ITEM");
    ASSERT_TRUE (install != nullptr && item != nullptr) << "run it through ctest: CUBRID or EXEC_TEST_ITEM is not set";
    ASSERT_TRUE (fs::exists (fs::path (install) / "bin" / "cubrid")) << "CUBRID is not an install: \"" << install << "\"";
    // the root is removed below: it must stay a direct child of the run directory
    ASSERT_TRUE (item[0] != '\0' && item[0] != '.' && std::string (item).find ('/') == std::string::npos) << item;
    root = fs::path (EXEC_TEST_RUN_DIR) / item;

    fs::remove_all (root);
    for (const char *own :
	 { "conf", "databases", "log", "tmp", "var"
	 })
      {
	fs::create_directories (root / own);
      }
    for (const auto &entry : fs::directory_iterator (install))
      {
	if (!fs::exists (root / entry.path ().filename ()))
	  {
	    fs::create_symlink (entry.path (), root / entry.path ().filename ());
	  }
      }
    for (const auto &entry : fs::directory_iterator (fs::path (install) / "conf"))
      {
	if (entry.is_regular_file ())
	  {
	    fs::copy_file (entry.path (), root / "conf" / entry.path ().filename ());
	  }
      }
    if (all_locales)
      {
	// lib/libcubrid_all_locales.so, or the library a file of EXEC_TEST_LOCALES names (a line of cubrid_locales.txt)
	const char *other = getenv ("EXEC_TEST_LOCALES");
	fs::copy_file (other != nullptr ? fs::path (other) : root / "conf" / "cubrid_locales.all.txt",
		       root / "conf" / "cubrid_locales.txt", fs::copy_options::overwrite_existing);
      }

    const std::string cubrid = (fs::path (install) / "bin" / "cubrid").string ();
    ASSERT_EQ (setenv ("CUBRID", root.c_str (), 1), 0);
    ASSERT_EQ (setenv ("CUBRID_DATABASES", (root / "databases").c_str (), 1), 0);
    ASSERT_EQ (setenv ("CUBRID_TMP", (root / "tmp").c_str (), 1), 0);

    const fs::path db_dir = root / "databases" / db;
    const fs::path createdb_log = root / "log" / "createdb.log";
    fs::create_directories (db_dir);
    const std::string createdb = "'" + cubrid + "' createdb --db-volume-size=20M --log-volume-size=20M -F '"
				 + db_dir.string () + "' " + db + " en_US.utf8 > '" + createdb_log.string () + "' 2>&1";
    ASSERT_EQ (std::system (createdb.c_str ()), 0) << "createdb failed, see " << createdb_log;
  }

  // removes the root when every test passed; it stays for reading otherwise
  inline void remove_exec_root (const fs::path &root)
  {
    if (::testing::UnitTest::GetInstance ()->Passed ())
      {
	fs::remove_all (root);
      }
  }
}

#endif /* _EXEC_ROOT_HPP_ */
