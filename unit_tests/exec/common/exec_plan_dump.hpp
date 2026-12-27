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
 * exec_plan_dump.hpp - the text of xasl_plan_dump () (CBRD-28964)
 *
 * Every plan that build_plan () and expr_rows make goes through expect_dump (): it prints without a mark of a damage.
 */

#ifndef _EXEC_PLAN_DUMP_HPP_
#define _EXEC_PLAN_DUMP_HPP_

#include "gtest/gtest.h"

#include <cstdio>
#include <string>

#include "xasl_plan_dump.h"

namespace exec_test
{
  inline std::string plan_dump_text (const XASL_PLAN_BLOB *plan, size_t byte_len)
  {
    std::string text;
    FILE *fp = std::tmpfile ();
    if (fp == nullptr)
      {
	ADD_FAILURE () << "no temporary file";
	return text;
      }
    xasl_plan_dump (fp, plan, byte_len);
    text.resize ((size_t) std::ftell (fp));
    std::rewind (fp);
    text.resize (std::fread (&text[0], 1, text.size (), fp));
    std::fclose (fp);
    return text;
  }

  inline void expect_dump (const XASL_PLAN_BLOB *plan)
  {
    const std::string text = plan_dump_text (plan, plan->total_bytes);
    for (const char *mark :
	 { "<out of the plan", "<unknown", "<the links", ": operation "	// a step without a name
	 })
      {
	EXPECT_EQ (text.find (mark), std::string::npos) << text;
      }
    EXPECT_EQ (text.find ("it should be"), std::string::npos) << text;
    EXPECT_NE (text.find ("nodes: " + std::to_string (plan->node_cnt) + "\n"), std::string::npos) << text;
    EXPECT_NE (text.find ("\n  " + std::to_string (plan->node_cnt) + ": "), std::string::npos) << text;
  }
}

#endif /* _EXEC_PLAN_DUMP_HPP_ */
