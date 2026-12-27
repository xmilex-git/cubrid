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
 * test_exec_plan_dump.cpp - the dump of a plan: what it shows, and that a cut or changed plan does it no harm (CBRD-28964)
 *
 * A damaged plan lies in front of a page that cannot be read, so a read past its end stops the test.
 */

#include "gtest/gtest.h"

#include "exec_expr_rows.hpp"
#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"
#include "exec_plan_dump.hpp"
#include "exec_row_path.hpp"
#include "exec_server_env.hpp"

#include <cstring>
#include <string>
#include <vector>

#include <sys/mman.h>
#include <unistd.h>

#include "object_domain.h"

using namespace exec_test;

namespace
{
  // len bytes, a multiple of 8, that end where the readable memory ends
  class fenced
  {
    public:
      explicit fenced (size_t len) : m_len (len)
      {
	const size_t page = (size_t) sysconf (_SC_PAGESIZE);
	m_map_len = (len + page - 1) / page * page + page;
	m_map = static_cast<char *> (mmap (nullptr, m_map_len, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0));
	EXPECT_NE (m_map, MAP_FAILED);
	EXPECT_EQ (mprotect (m_map + m_map_len - page, page, PROT_NONE), 0);
	m_bytes = m_map + m_map_len - page - len;
      }
      ~fenced ()
      {
	munmap (m_map, m_map_len);
      }
      fenced (const fenced &) = delete;
      fenced &operator= (const fenced &) = delete;

      char *bytes ()
      {
	return m_bytes;
      }
      const XASL_PLAN_BLOB *plan () const
      {
	return reinterpret_cast<const XASL_PLAN_BLOB *> (m_bytes);
      }
      size_t len () const
      {
	return m_len;
      }

    private:
      size_t m_len, m_map_len;
      char *m_map, *m_bytes;
  };

  // every length of the plan, and every word of it with values that point somewhere else
  void damage_and_dump (const XASL_PLAN_BLOB *plan)
  {
    const size_t len = plan->total_bytes;
    const size_t most = 64 * plan_dump_text (plan, len).size () + 64 * len;	// the links may name a node more than once
    size_t cuts_seen = 0;

    for (size_t cut = 0; cut <= len; cut += XASL_PLAN_ALIGN)
      {
	fenced copy (cut);
	std::memcpy (copy.bytes (), plan, cut);
	const std::string text = plan_dump_text (copy.plan (), cut);
	EXPECT_FALSE (text.empty ());
	cuts_seen += text.find ("out of the plan") != std::string::npos;
      }
    EXPECT_GT (cuts_seen, 0u);

    fenced copy (len);
    std::memcpy (copy.bytes (), plan, len);
    uint32_t *words = reinterpret_cast<uint32_t *> (copy.bytes ());
    for (size_t w = 0; w < len / sizeof (uint32_t); w++)
      {
	const uint32_t old = words[w];
	for (uint32_t value :
	     {
		     0u, 1u, 8u, 0x7fffffffu, 0xffffffffu, 0xfffffff8u, (uint32_t) len, (uint32_t) len - 8,
		     plan->root_off, old + 8, old - 8, old << 8, old ^ 0xff
	     })
	  {
	    words[w] = value;
	    EXPECT_LE (plan_dump_text (copy.plan (), len).size (), most) << "word " << w << " = " << value;
	  }
	words[w] = old;
      }
  }

  plan_blob rich_plan ()
  {
    const OID classes[] = { { 100, 3, 0 }, { 101, 4, 0 } };
    const int locks[] = { 2, 3 };
    const int pages[] = { 10, -1 };
    const uint32_t columns[] = { 1, 0 };
    XASL_PLAN_META_SRC meta = {};
    meta.stmt_flags = 1;
    meta.dbval_cnt = 2;
    meta.class_cnt = 2;
    meta.class_oids = classes;
    meta.class_locks = locks;
    meta.tcards = pages;
    meta.write_class_cnt = 1;
    meta.write_class_oids = classes;
    meta.out_col_cnt = 2;
    meta.out_domains = columns;
    TP_DOMAIN *varchar = tp_domain_resolve_default (DB_TYPE_VARCHAR);
    TP_DOMAIN *numeric = tp_domain_cache (tp_domain_construct (DB_TYPE_NUMERIC, nullptr, 12, 3, nullptr));
    mock_values_spec spec = {};
    plan_node leaf = node (RS_MOCK_VALUES, {}, spec_bytes (spec), out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR }, 4, 64, 1,
			   2));
    return build_plan (node (RS_MOCK_CAPTURE, { explained (leaf, 1200.4, "[t].[a]= ?:0 ", "[t].[b]<>'x'"), leaf }, {},
			     mock_out (4)), &meta, { varchar, numeric, &tp_Integer_domain });
  }
}

TEST (PlanDump, ShowsHeaderSegmentsDomainsMetaAndTree)
{
  plan_blob plan = rich_plan ();
  const std::string text = plan_dump_text (plan.head (), plan.bytes);
  const char *const parts[] =
  {
    "plan: magic 0x58504c42, version 2, ", "segments: 2\n  0: states, ", "  1: rowsets, ",
    "domains: 3\n  0: character varying, ", "  1: numeric, ", "  2: integer, ",
    "stmt_flags 0x1, const_flags 0x0, 2 bind values", "  classes: 0|100|3 0|101|4\n", "  their locks: 2 3\n",
    "  their pages: 10 -1\n", "  classes written: 0|100|3\n", "  domains of the result: 1 0\n",
    "nodes: 3\n  1: CAPTURE, at ", "\n  2:   MOCK VALUES, at ", "    estimate: 1200 rows\n",
    "    access: [t].[a]= ?:0 \n    filter: [t].[b]<>'x'\n", "\n  3:   MOCK VALUES, at ",
    " ( bigint, character varying deferred )\n",
  };
  for (const char *part : parts)
    {
      EXPECT_NE (text.find (part), std::string::npos) << part << "\nis not in\n" << text;
    }
}

TEST (PlanDump, ADamagedPlanDoesNoHarm)
{
  plan_blob plan = rich_plan ();
  damage_and_dump (plan.head ());
}

TEST (PlanDump, SaysWhatIsNoPlan)
{
  plan_blob plan = rich_plan ();
  EXPECT_NE (plan_dump_text (nullptr, 0).find ("no plan"), std::string::npos);
  EXPECT_NE (plan_dump_text (plan.head (), 8).find ("no plan"), std::string::npos);
  plan.head ()->checksum++;
  EXPECT_NE (plan_dump_text (plan.head (), plan.bytes).find ("it should be"), std::string::npos);
  plan.head ()->magic = 1;
  EXPECT_NE (plan_dump_text (plan.head (), plan.bytes).find ("(not a plan)"), std::string::npos);
}

TEST (PlanDump, ShowsTheProgramsOfANode)
{
  ASSERT_EQ (run_sql ("CREATE TABLE pd_t (a INT, b INT, s VARCHAR (10))").error, NO_ERROR) << er_msg ();
  {
    row_path path ("pd_t", "SELECT a + 1, s FROM pd_t WHERE a > 3 AND (b = 5 OR s < 'k') AND b <> a");
    expr_rows program (path, "pd_t", 8);
    ASSERT_TRUE (program.ok ());
    const std::string text = plan_dump_text (program.plan (), program.plan ()->total_bytes);
    for (const char *part :
	 { "    program 0: ", "      value 0: ", "      step 0: ", "FILTER_LAST", "ROWS_NOT_TRUE", " jump ",
	   "ADD", "literal "
	 })
      {
	EXPECT_NE (text.find (part), std::string::npos) << part << "\nis not in\n" << text;
      }
    EXPECT_EQ (text.find ("operation "), std::string::npos) << text;	// every step has its name
    damage_and_dump (program.plan ());
  }
  EXPECT_EQ (db_abort_transaction (), NO_ERROR);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  register_mocks ();
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
