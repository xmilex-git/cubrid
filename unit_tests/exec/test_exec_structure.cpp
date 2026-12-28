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
 * test_exec_structure.cpp - the structure of src/query/exec holds (CBRD-28986)
 *
 * It reads the sources and boots nothing:
 *   Structure.NoFileIncludesALayerAbove	the layers, in one direction
 *   Structure.DbValuesStayWhereTheyAre		the files that still name DB_VALUE or a kind of it; the list only gets shorter
 *   Structure.OnlyTheLoweringKnowsTheOptimizersPlan
 *   Structure.EachLoopIsOfAnOperatorWithABody	the two tables of the operators agree
 *   Structure.TheProofStillApplies		structure_proof.patch
 *
 * The patch shows what a new part takes: a function is a loop and a row in the file of its family; a step or a row source is a
 * file, a row in its table, a declaration and a line in the two lists of sources. It has a check of its own for each. After a
 * change that it does not fit any more: put it on the new structure, build, run its checks (*Proof*), and save it again.
 */

#include <gtest/gtest.h>

#include <algorithm>
#include <cstdlib>
#include <fstream>
#include <map>
#include <regex>
#include <set>
#include <sstream>
#include <string>
#include <vector>

#include <dirent.h>

#include "arith_op.hpp"
#include "rowset_fn.h"

namespace
{
  // from below to above; the first prefix that fits a file names its layer
  const std::vector<std::pair<int, std::vector<std::string>>> layers =
  {
    { 0, { "exec_test_hooks" } },
    { 9, { "xasl_plan_compile", "xasl_plan_lower" } },	// from what the optimizer and the generation of XASL made
    { 7, { "xasl_plan_link", "qexec_", "exec_mem_mgr", "temp_store" } },	// the context of an execution and what serves it
    { 3, { "row_source_types", "xasl_plan_", "xasl_blob_builder", "exec_run" } },	// the plan, and what is read of a run
    { 1, { "rowset_type", "rowset_unpack" } },
    { 2, { "row_format", "rowset_fn", "rowset_key", "rowset_numeric", "rowset_string" } },	// functions over a batch
    { 4, { "rowset_expr_plan", "rowset_expr_steps" } },
    { 5, { "rowset_expr_emit", "rowset_expr_compile" } },
    { 6, { "rowset_expr" } },
    { 1, { "rowset" } },
    { 8, { "rs_" } },
  };

  // the includes that go up, each with its reason
  const std::set<std::pair<std::string, std::string>> allowed =
  {
    { "xasl_plan_blob.c", "qexec_ctx.h" },		// the client lays a plan out by the sizes of the states
    { "xasl_plan_blob.c", "rowset_expr_plan.h" },	// a plan is checked and dumped with its programs
    { "xasl_plan_dump.c", "rowset_expr_plan.h" },
    { "xasl_blob_builder.c", "rowset_expr_plan.h" },
  };

  int layer_of (const std::string &file)
  {
    for (const auto &layer : layers)
      {
	for (const std::string &prefix : layer.second)
	  {
	    if (file.compare (0, prefix.size (), prefix) == 0)
	      {
		return layer.first;
	      }
	  }
      }
    return -1;
  }

  // the sources of src/query/exec without their comments
  std::map<std::string, std::string> sources ()
  {
    std::map<std::string, std::string> files;
    DIR *dir = opendir (EXEC_SOURCE_DIR);
    EXPECT_NE (dir, nullptr) << EXEC_SOURCE_DIR;
    for (dirent *entry = dir != nullptr ? readdir (dir) : nullptr; entry != nullptr; entry = readdir (dir))
      {
	const std::string name = entry->d_name;
	const size_t dot = name.rfind ('.');
	if (dot == std::string::npos || (name.substr (dot) != ".c" && name.substr (dot) != ".h"))
	  {
	    continue;
	  }
	std::ifstream in (std::string (EXEC_SOURCE_DIR "/") + name);
	std::stringstream text;
	text << in.rdbuf ();
	const std::string all = text.str ();
	std::string &code = files[name];
	for (size_t at = 0; at < all.size ();)
	  {
	    if (all.compare (at, 2, "/*") == 0)
	      {
		const size_t end = all.find ("*/", at + 2);
		at = end == std::string::npos ? all.size () : end + 2;
	      }
	    else if (all.compare (at, 2, "//") == 0)
	      {
		at = std::min (all.find ('\n', at), all.size ());
	      }
	    else
	      {
		code += all[at++];
	      }
	  }
      }
    if (dir != nullptr)
      {
	closedir (dir);
      }
    return files;
  }
}

TEST (Structure, NoFileIncludesALayerAbove)
{
  const std::map<std::string, std::string> files = sources ();
  const std::regex include ("#include \"([a-z_]+\\.h)\"");
  std::set<std::pair<std::string, std::string>> up;

  ASSERT_GT (files.size (), 40u);
  for (const auto &file : files)
    {
      EXPECT_GE (layer_of (file.first), 0) << file.first << " has no layer";
      for (std::sregex_iterator it (file.second.begin (), file.second.end (), include), end; it != end; ++it)
	{
	  const std::string other = (*it)[1];
	  if (files.count (other) != 0 && layer_of (other) > layer_of (file.first))
	    {
	      up.insert ({ file.first, other });
	    }
	}
    }
  for (const auto &one : up)
    {
      EXPECT_EQ (allowed.count (one), 1u) << one.first << " includes " << one.second << ", which is a layer above";
    }
  for (const auto &one : allowed)
    {
      EXPECT_EQ (up.count (one), 1u) << one.first << " does not include " << one.second <<
				     " any more: take it out of the list";
    }
}

TEST (Structure, DbValuesStayWhereTheyAre)
{
  // a new file names none; a file that has none any more leaves the list
  const std::set<std::string> left =
  {
    "exec_run.h", "rowset.c", "rowset.h", "rowset_expr.c", "rowset_expr.h", "rowset_expr_call.c",
    "rowset_expr_collection.c", "rowset_expr_compile.c", "rowset_expr_dbval.h", "rowset_expr_emit.c",
    "rowset_expr_emit.h", "rowset_expr_match.c", "rowset_expr_rows.c", "rowset_expr_session.c",
    "rowset_expr_value.c", "rowset_string.c", "rowset_type.h", "rowset_unpack.c",
  };
  const std::regex names ("\\b(DB_VALUE|DB_COLLECTION|SETOBJ|DB_ELO)\\b");

  for (const auto &file : sources ())
    {
      EXPECT_EQ (std::regex_search (file.second, names), left.count (file.first) == 1) << file.first;
    }
}

TEST (Structure, OnlyTheLoweringKnowsTheOptimizersPlan)
{
  const std::regex names ("\\b(QO_[A-Z_]+|PT_NODE|PARSER_CONTEXT)\\b");

  for (const auto &file : sources ())
    {
      EXPECT_EQ (std::regex_search (file.second, names), file.first.compare (0, 15, "xasl_plan_lower") == 0) << file.first;
    }
}

TEST (Structure, EachLoopIsOfAnOperatorWithABody)
{
  for (const ROWSET_FN_ENTRY *table :
       {
	       rowset_fn_Numbers, rowset_fn_Strings
       })
    {
      ASSERT_NE (table->fn, nullptr);
      for (const ROWSET_FN_ENTRY *entry = table; entry->fn != nullptr; entry++)
	{
	  EXPECT_EQ (arith_op_program ((OPERATOR_TYPE) entry->opcode), ARITH_PROGRAM_BODY) << "operator " << entry->opcode;
	}
    }
}

TEST (Structure, TheProofStillApplies)
{
  const std::string root = EXEC_SOURCE_DIR "/../../..";
  const std::string command = "patch -p1 -F0 --dry-run --force --silent -d " + root + " -i " + root
			      + "/unit_tests/exec/structure_proof.patch 1>&2";
  EXPECT_EQ (std::system (command.c_str ()), 0);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  return RUN_ALL_TESTS ();
}
