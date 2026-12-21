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
 * test_exec_plan_blob.cpp - xasl_plan_validate () accepts the plans the executor can run and rejects every other
 *			     one with ER_QPROC_CORRUPT_PLAN_BLOB, allocating nothing either way (CBRD-28930)
 *
 * Each rejection case breaks one rule of a valid plan, reseals the checksum and checks the reason the validator
 * gives, so a case cannot pass by tripping over an earlier rule.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"

#include <string>

#include "error_manager.h"
#include "exec_test_hooks.h"
#include "qexec_ctx.h"
#include "xasl_plan_blob.h"

using namespace exec_test;

namespace
{
  plan_node values (uint32_t rows)
  {
    mock_values_spec spec = {};
    spec.rows = rows;
    return node (RS_MOCK_VALUES, {}, spec_bytes (spec));
  }

  plan_node capture (std::vector<plan_node> children)
  {
    return node (RS_MOCK_CAPTURE, std::move (children));
  }

  // node ids: 0 capture (1 values, 2 capture (3 values, 4 values), 5 capture (6 values))
  plan_blob nary_plan ()
  {
    return build_plan (capture ({ values (1), capture ({ values (2), values (3) }), capture ({ values (4) }) }));
  }

  // runs the validator and checks its result, its reason and that it allocated nothing
  ::testing::AssertionResult validates (const XASL_PLAN_BLOB *plan, size_t byte_len, const char *reason)
  {
    exec_test_reset_counts ();
    const uint64_t heap_before = heap_alloc_count;
    er_clear ();
    const int error = xasl_plan_validate (plan, byte_len);
    const uint64_t heap = heap_alloc_count - heap_before;
    const uint64_t private_allocs = exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC);

    if (heap != 0 || private_allocs != 0)
      {
	return ::testing::AssertionFailure () << heap << " heap and " << private_allocs << " private allocations";
      }
    if (reason == nullptr)
      {
	if (error != NO_ERROR)
	  {
	    return ::testing::AssertionFailure () << "rejected: " << er_msg ();
	  }
	return ::testing::AssertionSuccess ();
      }
    if (error != ER_QPROC_CORRUPT_PLAN_BLOB || er_errid () != ER_QPROC_CORRUPT_PLAN_BLOB)
      {
	return ::testing::AssertionFailure () << "returned " << error << ", er_errid " << er_errid ();
      }
    if (std::string (er_msg ()).find (reason) == std::string::npos)
      {
	return ::testing::AssertionFailure () << "reason \"" << er_msg () << "\", expected \"" << reason << "\"";
      }
    return ::testing::AssertionSuccess ();
  }

  ::testing::AssertionResult accepted (plan_blob &plan)
  {
    return validates (plan.head (), plan.bytes, nullptr);
  }

  // reseals the edited plan, so only the rule the edit broke can reject it
  ::testing::AssertionResult rejected (plan_blob &plan, const char *reason)
  {
    plan.reseal ();
    return validates (plan.head (), plan.bytes, reason);
  }
}

TEST (PlanBlob, AcceptsOneTwoAndNaryTrees)
{
  plan_blob one = build_plan (values (1));
  plan_blob two = build_plan (capture ({ values (1) }));
  plan_blob nary = nary_plan ();

  EXPECT_TRUE (accepted (one));
  EXPECT_TRUE (accepted (two));
  EXPECT_TRUE (accepted (nary));
  EXPECT_EQ (nary.head ()->node_cnt, 7u);
}

TEST (PlanBlob, AcceptsTheBridgePlan)
{
  size_t byte_len;
  const XASL_PLAN_BLOB *plan = qexec_legacy_bridge_plan (&byte_len);

  EXPECT_TRUE (validates (plan, byte_len, nullptr));
}

TEST (PlanBlob, RejectsABadHeader)
{
  plan_blob plan = nary_plan ();
  EXPECT_TRUE (validates (plan.head (), sizeof (XASL_PLAN_BLOB) - 1, "shorter than the header"));
  EXPECT_TRUE (validates (nullptr, plan.bytes, "misaligned"));

  // the same plan 4 bytes off its alignment
  std::vector<uint64_t> shifted (plan.words.size () + 1);
  char *at4 = reinterpret_cast<char *> (shifted.data ()) + 4;
  memcpy (at4, plan.data (), plan.bytes);
  EXPECT_TRUE (validates (reinterpret_cast<XASL_PLAN_BLOB *> (at4), plan.bytes, "misaligned"));

  plan = nary_plan ();
  plan.head ()->magic ^= 1;
  EXPECT_TRUE (rejected (plan, "bad magic"));

  plan = nary_plan ();
  plan.head ()->version = XASL_PLAN_BLOB_VERSION + 1;
  EXPECT_TRUE (rejected (plan, "unknown version"));

  plan = nary_plan ();
  EXPECT_TRUE (validates (plan.head (), plan.bytes - XASL_PLAN_ALIGN, "total_bytes differs"));
}

TEST (PlanBlob, RejectsAChecksumMismatch)
{
  plan_blob plan = nary_plan ();

  // the last byte of the segment table, after every field the other checks read
  plan.data ()[plan.bytes - 1] ^= 1;
  EXPECT_TRUE (validates (plan.head (), plan.bytes, "checksum mismatch"));
  plan.data ()[plan.bytes - 1] ^= 1;
  plan.node (6)->state_slot.byte_offset += 1;
  EXPECT_TRUE (validates (plan.head (), plan.bytes, "checksum mismatch"));
}

TEST (PlanBlob, RejectsOffsetsOutOfRange)
{
  plan_blob plan = nary_plan ();
  plan.head ()->root_off = plan.head ()->total_bytes;
  EXPECT_TRUE (rejected (plan, "no root"));

  plan = nary_plan ();
  plan.head ()->root_off = 4;
  EXPECT_TRUE (rejected (plan, "no root"));

  plan = nary_plan ();
  plan.node (2)->first_child_off = plan.head ()->total_bytes - sizeof (ROW_SOURCE) + XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "a first child out of range"));

  plan = nary_plan ();
  plan.node (1)->next_sibling_off += 4;
  EXPECT_TRUE (rejected (plan, "a sibling out of range"));

  plan = nary_plan ();
  plan.node (3)->spec_off = plan.head ()->total_bytes - XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "spec out of range"));

  plan = nary_plan ();
  plan.node (0)->spec_off = plan.node (1)->spec_off;
  EXPECT_TRUE (rejected (plan, "spec out of range"));

  plan = nary_plan ();
  plan.head ()->seg_desc_off = plan.head ()->total_bytes - XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "segment table out of range"));

  plan = nary_plan ();
  plan.head ()->seg_cnt = 0;
  EXPECT_TRUE (rejected (plan, "segment table out of range"));
}

TEST (PlanBlob, RejectsCycles)
{
  // a node that is its own child
  plan_blob plan = nary_plan ();
  plan.node (3)->first_child_off = plan.node_off[3];
  plan.node (3)->parent_off = plan.node_off[3];
  EXPECT_TRUE (rejected (plan, "under another parent"));

  plan = nary_plan ();
  plan.node (3)->first_child_off = plan.node_off[3];
  EXPECT_TRUE (rejected (plan, "under another parent"));

  // a leaf whose child is its grandparent, which points back to it
  plan = nary_plan ();
  plan.node (4)->first_child_off = plan.node_off[0];
  plan.node (0)->parent_off = plan.node_off[4];
  EXPECT_TRUE (rejected (plan, "the root has a parent"));

  plan = nary_plan ();
  plan.node (4)->first_child_off = plan.node_off[2];
  plan.node (2)->parent_off = plan.node_off[4];
  EXPECT_TRUE (rejected (plan, "a sibling out of range or under another parent"));

  // the last child's sibling is the first child again
  plan = nary_plan ();
  plan.node (4)->next_sibling_off = plan.node_off[3];
  EXPECT_TRUE (rejected (plan, "node_id is not the node's position in pre-order"));

  // a node shared by two parents
  plan = nary_plan ();
  plan.node (6)->next_sibling_off = plan.node_off[4];
  EXPECT_TRUE (rejected (plan, "under another parent"));
}

TEST (PlanBlob, RejectsTreeInconsistencies)
{
  plan_blob plan = nary_plan ();
  plan.node (0)->next_sibling_off = plan.node_off[1];
  EXPECT_TRUE (rejected (plan, "the root has a parent or a sibling"));

  plan = nary_plan ();
  plan.node (3)->node_id = 4;
  plan.node (4)->node_id = 3;
  EXPECT_TRUE (rejected (plan, "node_id is not the node's position in pre-order"));

  plan = nary_plan ();
  plan.head ()->node_cnt = 6;
  EXPECT_TRUE (rejected (plan, "node_id is not the node's position in pre-order"));

  plan = nary_plan ();
  plan.head ()->node_cnt = 8;
  EXPECT_TRUE (rejected (plan, "node_cnt differs from the nodes of the tree"));

  plan = nary_plan ();
  plan.head ()->node_cnt = 0;
  EXPECT_TRUE (rejected (plan, "no root"));
}

TEST (PlanBlob, RejectsBadStateSlots)
{
  const uint32_t values_state = (uint32_t) sizeof (mock_values_state);

  plan_blob plan = nary_plan ();
  plan.node (6)->state_slot.byte_offset = plan.seg (0)->byte_size - values_state + XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "state slot out of its segment"));

  plan = nary_plan ();
  plan.node (4)->state_slot.byte_offset = plan.node (3)->state_slot.byte_offset;
  EXPECT_TRUE (rejected (plan, "not after the previous node's"));

  plan = nary_plan ();
  plan.node (5)->state_slot.byte_offset += 4;
  EXPECT_TRUE (rejected (plan, "state slot out of its segment"));

  plan = nary_plan ();
  plan.node (2)->state_slot.seg_byte_idx = sizeof (void *);
  EXPECT_TRUE (rejected (plan, "state slot out of its segment"));

  plan = nary_plan ();
  plan.node (0)->state_slot.seg_byte_idx = 4;
  EXPECT_TRUE (rejected (plan, "state segment out of range"));

  plan = nary_plan ();
  plan.node (0)->state_slot.seg_byte_idx = sizeof (void *);
  EXPECT_TRUE (rejected (plan, "state segment out of range"));
}

TEST (PlanBlob, RejectsUnknownTypesAndSegments)
{
  plan_blob plan = nary_plan ();
  plan.node (4)->type = 0;
  EXPECT_TRUE (rejected (plan, "unknown row source type"));

  plan = nary_plan ();
  plan.node (4)->type = RS_TYPE_MAX;
  EXPECT_TRUE (rejected (plan, "unknown row source type"));

  plan = nary_plan ();
  plan.seg (0)->kind = EXEC_SEG_KIND_MAX;
  EXPECT_TRUE (rejected (plan, "unknown segment kind"));

  const uint32_t bad_aligns[] = { 0, 4, 24, 128 };
  for (uint32_t align : bad_aligns)
    {
      plan = nary_plan ();
      plan.seg (0)->align = align;
      EXPECT_TRUE (rejected (plan, "segment alignment")) << align;
    }
}

namespace
{
  // node ids: 0 capture with a deferred rowset of cap rows, 1 and 2 values with single-row rowsets
  plan_blob rowset_plan (uint16_t cap = ROWSET_DEFAULT_CAP)
  {
    plan_node root = capture ({ node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}), mock_out ()),
				node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}), mock_out ())
			      });
    root.out = out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR, DB_TYPE_NUMERIC }, cap, 4096, 1, 2);
    return build_plan (root);
  }
}

TEST (PlanBlob, AcceptsOutputRowsets)
{
  plan_blob plan = rowset_plan ();
  EXPECT_TRUE (accepted (plan));
  plan = rowset_plan (1);
  EXPECT_TRUE (accepted (plan));
  plan = rowset_plan (ROWSET_MAX_CAP);
  EXPECT_TRUE (accepted (plan));

  // a bigger cap needs the room the builder gave the bigger rowset
  plan = rowset_plan ();
  plan.out_desc (0)->cap = ROWSET_MAX_CAP;
  EXPECT_TRUE (rejected (plan, "rowset out of its segment or not after the previous node's"));

  // a node may return no rows; the others keep their pre-order
  plan = rowset_plan ();
  plan.node (1)->out_desc_off = XASL_PLAN_NULL_OFF;
  plan.reseal ();
  EXPECT_TRUE (validates (plan.head (), plan.bytes, nullptr));
}

TEST (PlanBlob, RejectsBrokenOutputRowsets)
{
  plan_blob plan = rowset_plan ();
  plan.node (0)->out_desc_off = 4;
  EXPECT_TRUE (rejected (plan, "rowset description out of range"));

  plan = rowset_plan ();
  plan.node (0)->out_desc_off = plan.head ()->total_bytes - XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "rowset description out of range"));

  plan = rowset_plan ();
  plan.out_desc (0)->col_cnt = 60000;
  EXPECT_TRUE (rejected (plan, "rowset columns out of range"));

  const auto shape = [] (void (*edit) (ROWSET_DESC *))
  {
    plan_blob p = rowset_plan ();
    edit (p.out_desc (0));
    return p;
  };
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->col_cnt = 0;
  });
  EXPECT_TRUE (rejected (plan, "rowset shape out of bounds"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->cap = 0;
  });
  EXPECT_TRUE (rejected (plan, "rowset shape out of bounds"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->cap = ROWSET_MAX_CAP + 1;
  });
  EXPECT_TRUE (rejected (plan, "rowset shape out of bounds"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->du_start = 2;
    d->du_end = 1;
  });
  EXPECT_TRUE (rejected (plan, "rowset shape out of bounds"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->du_end = 4;
  });
  EXPECT_TRUE (rejected (plan, "rowset shape out of bounds"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->arena_bytes = 4;
  });
  EXPECT_TRUE (rejected (plan, "rowset shape out of bounds"));

  plan = shape ([] (ROWSET_DESC * d)
  {
    ((ROWSET_COL_DESC *) (d + 1))[2].type_id = DB_TYPE_LAST + 1;
  });
  EXPECT_TRUE (rejected (plan, "unknown rowset column type or flag"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    ((ROWSET_COL_DESC *) (d + 1))[0].flags = 0x2;
  });
  EXPECT_TRUE (rejected (plan, "unknown rowset column type or flag"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    ((ROWSET_COL_DESC *) (d + 1))[1].reserved = 1;
  });
  EXPECT_TRUE (rejected (plan, "unknown rowset column type or flag"));

  plan = shape ([] (ROWSET_DESC * d)
  {
    d->seg_byte_idx = 4;
  });
  EXPECT_TRUE (rejected (plan, "rowset segment out of range"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->seg_byte_idx = 2 * sizeof (void *);
  });
  EXPECT_TRUE (rejected (plan, "rowset segment out of range"));
  plan = shape ([] (ROWSET_DESC * d)
  {
    d->seg_byte_idx = 0;
  });
  EXPECT_TRUE (rejected (plan, "a rowset is not in a rowset segment"));

  plan = rowset_plan ();
  plan.seg (1)->align = 8;
  EXPECT_TRUE (rejected (plan, "a rowset segment does not start at a cache line"));

  plan = shape ([] (ROWSET_DESC * d)
  {
    d->byte_offset += 8;
  });
  EXPECT_TRUE (rejected (plan, "rowset out of its segment or not after the previous node's"));
  plan = rowset_plan ();
  plan.out_desc (1)->byte_offset = plan.out_desc (0)->byte_offset;
  EXPECT_TRUE (rejected (plan, "rowset out of its segment or not after the previous node's"));
  plan = rowset_plan ();
  plan.seg (1)->byte_size -= 64;
  EXPECT_TRUE (rejected (plan, "rowset out of its segment or not after the previous node's"));
  plan = rowset_plan ();
  plan.out_desc (2)->byte_offset = plan.seg (1)->byte_size;
  EXPECT_TRUE (rejected (plan, "rowset out of its segment or not after the previous node's"));
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  if (er_init (nullptr, ER_NEVER_EXIT) != NO_ERROR)
    {
      return 1;
    }
  // the first error of a process loads the message catalog (a server does it at boot); the counts are the validator's
  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_CORRUPT_PLAN_BLOB, 1, "before the tests");
  er_clear ();
  register_mocks ();
  const int result = RUN_ALL_TESTS ();
  er_final (ER_ALL_FINAL);
  return result;
}
