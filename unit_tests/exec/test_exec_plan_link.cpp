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
 * test_exec_plan_link.cpp - xasl_plan_link (): a plan's domain table as the domains of this process (CBRD-28983)
 *
 * The domains come from the columns of a table that has every kind of domain a stream packs in its own way. What a
 * domain is linked to is compared with what the load of an XASL stream unpacks the same domain to.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_diff.hpp"
#include "exec_plan_builder.hpp"
#include "exec_pool_count.hpp"
#include "exec_server_env.hpp"

#include <cstdlib>
#include <string>
#include <vector>

#include <sys/resource.h>

#include "dbi.h"
#include "language_support.h"
#include "object_domain.h"
#include "object_representation.h"
#include "xasl_plan_link.h"

using namespace exec_test;

namespace
{
  // the domains of the columns of pl_t, in their order
  std::vector<TP_DOMAIN *> column_domains ()
  {
    std::vector<TP_DOMAIN *> domains;
    DB_OBJECT *cls = db_find_class ("pl_t");
    EXPECT_NE (cls, nullptr) << er_msg ();
    for (DB_ATTRIBUTE *att = db_get_attributes (cls); att != nullptr; att = db_attribute_next (att))
      {
	domains.push_back (db_attribute_domain (att));
      }
    return domains;
  }

  // what the load of an XASL stream makes of domain
  TP_DOMAIN *stream_domain (TP_DOMAIN *domain)
  {
    std::vector<uint64_t> words (or_packed_domain_size (domain, 0) / sizeof (uint64_t) + 1);
    TP_DOMAIN *loaded = nullptr;
    EXPECT_NE (OR_PACK_DOMAIN_OBJECT_TO_OID (reinterpret_cast<char *> (words.data ()), domain, 0, 0), nullptr);
    (void) or_unpack_domain (reinterpret_cast<char *> (words.data ()), &loaded, nullptr);
    return loaded;
  }

  XASL_PLAN_DOMAIN *place_of (plan_blob &plan, uint32_t index)
  {
    return reinterpret_cast<XASL_PLAN_DOMAIN *> (plan.data () + plan.head ()->domain_off) + index;
  }

  // the plan passes the validator, and the link step refuses it with error, whose message has text; nothing is left
  void expect_refused (plan_blob &plan, int error, const std::string &text)
  {
    SCOPED_TRACE (text);
    plan.reseal ();
    ASSERT_EQ (plan.validate (), NO_ERROR) << er_msg ();
    XASL_PLAN_LINKED *linked = nullptr;
    // the first er_set of an error code keeps its message format, so the refusal that is counted is the second one
    (void) xasl_plan_link (plan.head (), &linked);
    er_clear ();

    linked = reinterpret_cast<XASL_PLAN_LINKED *> (&plan);
    const uint64_t allocs = heap_alloc_count, frees = heap_free_count;
    const size_t pool_before = pool_bytes_in_use ();
    const int rc = xasl_plan_link (plan.head (), &linked);
    const uint64_t kept = (heap_alloc_count - allocs) - (heap_free_count - frees);
    EXPECT_EQ (rc, error);
    EXPECT_EQ (er_errid (), error);
    EXPECT_NE (std::string (er_msg ()).find (text), std::string::npos) << er_msg ();
    EXPECT_EQ (linked, nullptr);
    EXPECT_EQ (kept, 0u);
    EXPECT_EQ (pool_bytes_in_use (), pool_before);
  }

#if !defined (NDEBUG)
  // links plan in the child of a death test, which leaves no core
  void link_without_a_core (plan_blob &plan)
  {
    const struct rlimit no_core = { 0, 0 };
    (void) setrlimit (RLIMIT_CORE, &no_core);
    XASL_PLAN_LINKED *linked = nullptr;
    (void) xasl_plan_link (plan.head (), &linked);
  }
#endif

  class PlanLink : public ::testing::Test
  {
    protected:
      static void SetUpTestSuite ()
      {
	const char *const sqls[] =
	{
	  "CREATE TABLE pl_o (a INT) DONT_REUSE_OID",
	  "CREATE TABLE pl_t (si SMALLINT, i INT, bi BIGINT, f FLOAT, d DOUBLE, n NUMERIC (12, 3), nmax NUMERIC (38, 38),"
	  " c CHAR (4), s VARCHAR (10), smax VARCHAR, sbin VARCHAR (11) COLLATE utf8_bin, sci VARCHAR (10) COLLATE utf8_en_ci,"
	  " siso VARCHAR (10) CHARSET iso88591, slong VARCHAR (100000), b BIT (12), vb BIT VARYING (16), dt DATE, tm TIME,"
	  " ts TIMESTAMP, dtm DATETIME, tstz TIMESTAMP WITH TIME ZONE, dttz DATETIME WITH TIME ZONE,"
	  " dtltz DATETIME WITH LOCAL TIME ZONE, e ENUM ('x', 'yy', 'zzzzz'), eci ENUM ('x', 'y') COLLATE utf8_en_ci,"
	  " eiso ENUM ('x', 'y') CHARSET iso88591, st SET (INT), ms MULTISET (VARCHAR (10), NUMERIC (5, 2)),"
	  " sq SEQUENCE (INT, DATE, VARCHAR (3) COLLATE utf8_en_ci), so SET (pl_o), o pl_o, cl CLOB, bl BLOB, j JSON,"
	  " js JSON ('{\"type\": \"object\"}'))"
	};
	for (const char *sql : sqls)
	  {
	    ASSERT_EQ (run_sql (sql).error, NO_ERROR) << sql << ": " << er_msg ();
	  }
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
      }
  };
}

TEST_F (PlanLink, EveryDomainIsTheOneTheStreamLoads)
{
  const std::vector<TP_DOMAIN *> domains = column_domains ();
  ASSERT_EQ (domains.size (), 35u);
  plan_blob plan = build_plan (bridge_node (), nullptr, domains);
  ASSERT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  // no two columns have the same domain, which the plan would name once
  ASSERT_EQ (plan.head ()->domain_cnt, domains.size ());
  const std::vector<uint64_t> before = plan.words;

  XASL_PLAN_LINKED *linked = nullptr;
  ASSERT_EQ (xasl_plan_link (plan.head (), &linked), NO_ERROR) << er_msg ();
  for (uint32_t i = 0; i < domains.size (); i++)
    {
      SCOPED_TRACE (std::to_string (i) + " " + domain_text (domains[i]));
      TP_DOMAIN *source = TP_DOMAIN_TYPE (domains[i]) == DB_TYPE_OBJECT ? &tp_Oid_domain : domains[i];
      EXPECT_TRUE (linked->domains[i]->is_cached);
      EXPECT_EQ (linked->domains[i], stream_domain (domains[i]));
      EXPECT_EQ (TP_DOMAIN_TYPE (linked->domains[i]), TP_DOMAIN_TYPE (source));
      EXPECT_EQ (linked->domains[i]->precision, source->precision);
      EXPECT_EQ (linked->domains[i]->scale, source->scale);
      if (TP_DOMAIN_TYPE (source) != DB_TYPE_CLOB)	// unpack_domain () reads a CLOB's collation and drops it
	{
	  EXPECT_EQ (linked->domains[i]->collation_id, source->collation_id);
	}
    }

  // the plan is as it came, and linking it again finds the same domains
  EXPECT_EQ (plan.words, before);
  XASL_PLAN_LINKED *again = nullptr;
  ASSERT_EQ (xasl_plan_link (plan.head (), &again), NO_ERROR) << er_msg ();
  EXPECT_NE (again, linked);
  for (uint32_t i = 0; i < domains.size (); i++)
    {
      EXPECT_EQ (again->domains[i], linked->domains[i]) << i;
    }
  xasl_plan_unlink (again);
  xasl_plan_unlink (linked);
}

TEST_F (PlanLink, TheTableIsInThePlanPoolUntilItIsUnlinked)
{
  const size_t pool_before = pool_bytes_in_use ();
  plan_blob plan = build_plan (bridge_node (), nullptr, { &tp_Integer_domain, &tp_Double_domain, &tp_Bigint_domain });
  ASSERT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  XASL_PLAN_LINKED *linked = nullptr;
  ASSERT_EQ (xasl_plan_link (plan.head (), &linked), NO_ERROR);
  EXPECT_GE (linked->mem_bytes, sizeof (XASL_PLAN_LINKED) + 3 * sizeof (TP_DOMAIN *));
  if (pool_is_counted ())
    {
      EXPECT_EQ (pool_bytes_in_use () - pool_before, linked->mem_bytes);
    }
  EXPECT_EQ (linked->domains[0], &tp_Integer_domain);
  EXPECT_EQ (linked->domains[1], &tp_Double_domain);
  EXPECT_EQ (linked->domains[2], &tp_Bigint_domain);
  xasl_plan_unlink (linked);

  // a plan that names nothing
  plan = build_plan (bridge_node ());
  ASSERT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  ASSERT_EQ (xasl_plan_link (plan.head (), &linked), NO_ERROR);
  EXPECT_GE (linked->mem_bytes, sizeof (XASL_PLAN_LINKED));
  xasl_plan_unlink (linked);
  xasl_plan_unlink (nullptr);
  EXPECT_EQ (pool_bytes_in_use (), pool_before);
}

// what the server does with a plan it received: checks it, asks for the meta its cache entry is filled from, links it
TEST_F (PlanLink, AStatementsPlanIsAcceptedOnlyWithItsMeta)
{
  XASL_PLAN_META_SRC meta = {};
  plan_blob plan = build_plan (bridge_node (), &meta, { &tp_Integer_domain });
  XASL_PLAN_LINKED *linked = nullptr;
  ASSERT_EQ (xasl_plan_accept (plan.head (), plan.bytes, &linked), NO_ERROR) << er_msg ();
  ASSERT_NE (linked, nullptr);
  EXPECT_EQ (linked->domains[0], &tp_Integer_domain);
  xasl_plan_unlink (linked);

  EXPECT_EQ (xasl_plan_accept (plan.head (), plan.bytes - XASL_PLAN_ALIGN, &linked), ER_QPROC_CORRUPT_PLAN_BLOB);
  EXPECT_EQ (linked, nullptr);

  plan = build_plan (bridge_node (), nullptr, { &tp_Integer_domain });
  ASSERT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  linked = reinterpret_cast<XASL_PLAN_LINKED *> (&plan);
  EXPECT_EQ (xasl_plan_accept (plan.head (), plan.bytes, &linked), ER_QPROC_CORRUPT_PLAN_BLOB);
  EXPECT_NE (std::string (er_msg ()).find ("has no meta"), std::string::npos) << er_msg ();
  EXPECT_EQ (linked, nullptr);
}

TEST_F (PlanLink, ANumericWithoutAScaleFillsItsSize)
{
  TP_DOMAIN numeric = tp_Numeric_domain;
  numeric.built_in_index = 0;
  numeric.precision = 10;
  numeric.scale = DB_DEFAULT_SCALE;
  plan_blob plan = build_plan (bridge_node (), nullptr, { &numeric, &tp_Integer_domain });
  ASSERT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  EXPECT_EQ (or_packed_domain_size (&numeric, 0), 8);
  EXPECT_EQ (place_of (plan, 0)->size, 4u);
  XASL_PLAN_LINKED *linked = nullptr;
  ASSERT_EQ (xasl_plan_link (plan.head (), &linked), NO_ERROR) << er_msg ();
  EXPECT_EQ (linked->domains[0], stream_domain (&numeric));
  EXPECT_EQ (linked->domains[0]->precision, 10);
  EXPECT_EQ (linked->domains[0]->scale, 0);
  EXPECT_EQ (linked->domains[1], &tp_Integer_domain);
  xasl_plan_unlink (linked);
}

TEST_F (PlanLink, RefusesBytesThatAreNotOneDomain)
{
  TP_DOMAIN *varchar = db_attribute_domain (db_get_attribute (db_find_class ("pl_t"), "s"));
  const std::string text = "a domain's bytes are not one domain";

  // cut before the collation: a debug build stops at the read past the end
  plan_blob plan = build_plan (bridge_node (), nullptr, { varchar, &tp_Integer_domain });
  ASSERT_EQ (place_of (plan, 0)->size, 8u);
  place_of (plan, 0)->size = 4;
#if defined (NDEBUG)
  expect_refused (plan, ER_QPROC_CORRUPT_PLAN_BLOB, text);
#else
  plan.reseal ();
  ASSERT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  EXPECT_DEATH (link_without_a_core (plan), "buf->endptr");
#endif

  // of the right length, but a SET that names no element domain
  plan = build_plan (bridge_node (), nullptr, { varchar, &tp_Integer_domain });
  ASSERT_EQ (place_of (plan, 1)->size, 4u);
  OR_PUT_INT (plan.data () + place_of (plan, 1)->off, DB_TYPE_SET);
  expect_refused (plan, ER_QPROC_CORRUPT_PLAN_BLOB, text);

  // a word more than the domain, on the last one of the table
  plan = build_plan (bridge_node (), nullptr, { varchar, &tp_Integer_domain });
  ASSERT_EQ (place_of (plan, 1)->size, 4u);
  place_of (plan, 1)->size = 8;
  expect_refused (plan, ER_QPROC_CORRUPT_PLAN_BLOB, text);
}

TEST_F (PlanLink, RefusesADomainLeftToTheValues)
{
  plan_blob plan = build_plan (bridge_node (), nullptr, { &tp_Integer_domain, &tp_Variable_domain });
  expect_refused (plan, ER_QPROC_DOMAIN_UNRESOLVED, "node 1");

  // a collation left to the values, in the domain and in a collection's element
  TP_DOMAIN leave = *db_attribute_domain (db_get_attribute (db_find_class ("pl_t"), "s"));
  leave.collation_flag = TP_DOMAIN_COLL_LEAVE;
  leave.next = nullptr;
  plan = build_plan (bridge_node (), nullptr, { &leave });
  expect_refused (plan, ER_QPROC_DOMAIN_UNRESOLVED, "node 0");

  TP_DOMAIN set = *db_attribute_domain (db_get_attribute (db_find_class ("pl_t"), "st"));
  set.setdomain = &leave;
  plan = build_plan (bridge_node (), nullptr, { &tp_Integer_domain, &tp_Integer_domain, &set });
  expect_refused (plan, ER_QPROC_DOMAIN_UNRESOLVED, "node 1");
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
