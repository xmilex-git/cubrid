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
 * gives, so a case cannot pass by tripping over an earlier rule. PlanMeta reads back the plan's meta as it was
 * written and refuses a broken one (CBRD-28984). PlanBuilder checks the layout the engine's builder gives a plan and
 * that a failure while it writes gives no plan (CBRD-28962).
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_mock_rs.hpp"
#include "exec_plan_builder.hpp"

#include <cfloat>
#include <cmath>
#include <string>

#include "error_manager.h"
#include "exec_test_hooks.h"
#include "lock_table.h"
#include "qexec_ctx.h"
#include "xasl.h"
#include "language_support.h"
#include "xasl_plan_blob.h"
#include "xasl_stream.hpp"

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
    ((ROWSET_COL_DESC *) (d + 1))[0].flags = 0x4;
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

TEST (PlanBlob, RejectsBadSharedColumns)
{
  // node 0 shares column 1 of node 1, which is column 1 of node 2; node 3 is its second child
  const auto shares = [] (uint16_t child, uint16_t col)
  {
    return ROWSET_COL_DESC { DB_TYPE_BIGINT, RCOL_FLAG_SHARED, child, col, 0 };
  };
  const auto make = [&]
  {
    out_shape two = out_of ({ DB_TYPE_INTEGER, DB_TYPE_BIGINT }, 16);
    out_shape passed = two;
    passed.cols[1] = shares (0, 1);
    const std::vector<char> spec = spec_bytes (mock_values_spec {});
    return build_plan (node (RS_MOCK_CAPTURE, {
      node (RS_MOCK_CAPTURE, { node (RS_MOCK_VALUES, {}, spec, two) }, {}, passed),
      node (RS_MOCK_VALUES, {}, spec, two)
    }, {}, passed));
  };
  const auto col = [] (plan_blob &p, uint32_t node_id, uint32_t c)
  {
    return reinterpret_cast<ROWSET_COL_DESC *> (p.out_desc (node_id) + 1) + c;
  };

  plan_blob plan = make ();
  EXPECT_TRUE (rejected (plan, "a node that does not pass its children's rows on shares a column"));

  exec_test_set_rs_passes_rows (RS_MOCK_CAPTURE, true);
  plan = make ();
  EXPECT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  // the second child can be named too
  col (plan, 0, 1)->child = 1;
  plan.reseal ();
  EXPECT_EQ (plan.validate (), NO_ERROR) << er_msg ();
  // a leaf has no child to go on to, so no way down is without an end
  plan = make ();
  *col (plan, 2, 1) = shares (0, 1);
  exec_test_set_rs_passes_rows (RS_MOCK_VALUES, true);
  EXPECT_TRUE (rejected (plan, "a shared column of a child that returns no rows"));
  exec_test_set_rs_passes_rows (RS_MOCK_VALUES, false);

  plan = make ();
  col (plan, 0, 1)->child = 2;
  EXPECT_TRUE (rejected (plan, "a shared column of a child that returns no rows"));
  plan = make ();
  col (plan, 1, 1)->child = 0xffff;
  EXPECT_TRUE (rejected (plan, "a shared column of a child that returns no rows"));
  plan = make ();
  plan.node (3)->out_desc_off = XASL_PLAN_NULL_OFF;
  col (plan, 0, 1)->child = 1;
  EXPECT_TRUE (rejected (plan, "a shared column of a child that returns no rows"));
  plan = make ();
  col (plan, 0, 1)->child_col = 2;
  EXPECT_TRUE (rejected (plan, "a shared column differs from the child's"));
  // the bytes after the child's columns look like the column that is asked for
  {
    const std::vector<char> spec = spec_bytes (mock_values_spec {});
    out_shape one = out_of ({ DB_TYPE_BIGINT }, 16);
    one.cols[0] = shares (0, 2);
    plan = build_plan (node (RS_MOCK_CAPTURE, { node (RS_MOCK_VALUES, {}, spec,
			     out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER, DB_TYPE_BIGINT }, 16))
					      }, {}, one));
    EXPECT_EQ (plan.validate (), NO_ERROR) << er_msg ();
    plan.out_desc (1)->col_cnt = 2;
    EXPECT_TRUE (rejected (plan, "a shared column differs from the child's"));
  }
  plan = make ();
  col (plan, 0, 1)->child_col = 0;
  EXPECT_TRUE (rejected (plan, "a shared column differs from the child's")) << "an INTEGER as a BIGINT";
  plan = make ();
  plan.out_desc (0)->cap = 8;
  EXPECT_TRUE (rejected (plan, "a shared column differs from the child's")) << "another cap";
  plan = make ();
  col (plan, 0, 1)->flags = RCOL_FLAG_SHARED | RCOL_FLAG_CONST;
  EXPECT_TRUE (rejected (plan, "unknown rowset column type or flag"));
  plan = make ();
  col (plan, 0, 0)->child_col = 1;
  EXPECT_TRUE (rejected (plan, "a rowset column of its own names a child"));

  // the deferred region of a rowset has columns of its own only
  out_shape deferred = out_of ({ DB_TYPE_INTEGER, DB_TYPE_BIGINT }, 16, 0, 1, 2);
  deferred.cols[1] = shares (0, 1);
  plan = build_plan (node (RS_MOCK_CAPTURE, { node (RS_MOCK_VALUES, {}, spec_bytes (mock_values_spec {}),
			   out_of ({ DB_TYPE_INTEGER, DB_TYPE_BIGINT }, 16))
					    }, {}, deferred));
  EXPECT_TRUE (rejected (plan, "a shared column in a deferred region"));
  exec_test_set_rs_passes_rows (RS_MOCK_CAPTURE, false);
}

namespace
{
  // what the meta tests write: three classes, one written without IX, two read outside the class list
  struct meta_input
  {
    OID classes[3] = { { 10, 1, 0 }, { 11, 2, 0 }, { 12, 3, 1 } };
    int locks[3] = { IS_LOCK, IX_LOCK, S_LOCK };
    int tcards[3] = { 7, XASL_CLASS_NO_TCARD, XASL_SERIAL_OID_TCARD };
    OID writes[1] = { { 20, 1, 0 } };
    OID reads[2] = { { 30, 1, 0 }, { 31, 1, 0 } };
    XASL_PLAN_META_SRC src = {};

    meta_input ()
    {
      src.xasl_flag = MRO_CANDIDATE | SORT_LIMIT_CANDIDATE | BIND_WATCH_CANDIDATE;
      src.header_id = 3;
      src.stmt_flags = XASL_STMT_FOR_UPDATE | XASL_STMT_HAS_SP_CALL;
      src.dbval_cnt = 4;
      src.creator_oid = OID { 5, 6, 0 };
      src.const_flags = XASL_PLAN_CONST_ALL;
      src.class_cnt = 3;
      src.class_oids = classes;
      src.class_locks = locks;
      src.tcards = tcards;
      src.write_class_cnt = 1;
      src.write_class_oids = writes;
      src.read_class_cnt = 2;
      src.read_class_oids = reads;
    }
  };

  plan_blob meta_plan ()
  {
    meta_input in;
    return build_plan (capture ({ values (1), values (2) }), &in.src);
  }

  std::vector<OID> oids (std::initializer_list<OID> list)
  {
    return std::vector<OID> (list);
  }

  bool same_oids (const std::vector<OID> &a, const std::vector<OID> &b)
  {
    if (a.size () != b.size ())
      {
	return false;
      }
    for (size_t i = 0; i < a.size (); i++)
      {
	if (!OID_EQ (&a[i], &b[i]))
	  {
	    return false;
	  }
      }
    return true;
  }
}

TEST (PlanMeta, ReadsWhatItWrote)
{
  meta_input in;
  plan_blob plan = meta_plan ();
  ASSERT_TRUE (accepted (plan));

  const XASL_PLAN_META *meta = xasl_plan_meta (plan.head ());
  ASSERT_NE (meta, nullptr);
  EXPECT_EQ (plan.head ()->meta_off % XASL_PLAN_ALIGN, 0u);
  EXPECT_EQ (plan.bytes - plan.head ()->meta_off, xasl_plan_meta_size (&in.src));
  EXPECT_EQ (meta->xasl_flag, in.src.xasl_flag);
  EXPECT_EQ (meta->header_id, 3);
  EXPECT_EQ (meta->stmt_flags, in.src.stmt_flags);
  EXPECT_EQ (meta->dbval_cnt, 4);
  EXPECT_TRUE (OID_EQ (&meta->creator_oid, &in.src.creator_oid));
  EXPECT_EQ (meta->const_flags, (uint32_t) XASL_PLAN_CONST_ALL);
  ASSERT_EQ (meta->class_cnt, 3u);
  const OID *classes = xasl_plan_meta_oids (plan.head (), meta->class_oid_off);
  const int32_t *locks = xasl_plan_meta_ints (plan.head (), meta->class_lock_off);
  const int32_t *tcards = xasl_plan_meta_ints (plan.head (), meta->tcard_off);
  for (int i = 0; i < 3; i++)
    {
      EXPECT_TRUE (OID_EQ (&classes[i], &in.classes[i])) << i;
      EXPECT_EQ (locks[i], in.locks[i]) << i;
      EXPECT_EQ (tcards[i], in.tcards[i]) << i;
    }
  ASSERT_EQ (meta->write_class_cnt, 1u);
  EXPECT_TRUE (OID_EQ (xasl_plan_meta_oids (plan.head (), meta->write_class_oid_off), &in.writes[0]));
  ASSERT_EQ (meta->read_class_cnt, 2u);
  EXPECT_TRUE (OID_EQ (&xasl_plan_meta_oids (plan.head (), meta->read_class_oid_off)[1], &in.reads[1]));
}

// the statement information xasl_stream_get_stmt_info () makes: the class list then the read list, and the IX
// classes of the class list then the write list
TEST (PlanMeta, StmtInfoIsTheStreamOnes)
{
  meta_input in;
  plan_blob plan = meta_plan ();
  ASSERT_TRUE (accepted (plan));

  XASL_STMT_INFO info;
  info.write_class_oids.push_back (in.reads[0]);	// what was there before goes
  xasl_plan_meta_stmt_info (plan.head (), &info);
  EXPECT_EQ (info.stmt_flags, in.src.stmt_flags);
  EXPECT_TRUE (same_oids (info.class_oids, oids ({ in.classes[0], in.classes[1], in.classes[2], in.reads[0],
			  in.reads[1]
						 })));
  EXPECT_TRUE (same_oids (info.write_class_oids, oids ({ in.classes[1], in.writes[0] })));
}

TEST (PlanMeta, AcceptsNoClassesAndNoMeta)
{
  XASL_PLAN_META_SRC none = {};
  plan_blob plan = build_plan (values (1), &none);
  ASSERT_TRUE (accepted (plan));
  const XASL_PLAN_META *meta = xasl_plan_meta (plan.head ());
  ASSERT_NE (meta, nullptr);
  EXPECT_EQ (meta->class_oid_off, XASL_PLAN_NULL_OFF);
  EXPECT_EQ (meta->class_lock_off, XASL_PLAN_NULL_OFF);
  EXPECT_EQ (meta->tcard_off, XASL_PLAN_NULL_OFF);
  EXPECT_EQ (meta->write_class_oid_off, XASL_PLAN_NULL_OFF);
  EXPECT_EQ (meta->read_class_oid_off, XASL_PLAN_NULL_OFF);
  XASL_STMT_INFO info;
  xasl_plan_meta_stmt_info (plan.head (), &info);
  EXPECT_TRUE (info.class_oids.empty () && info.write_class_oids.empty ());

  plan_blob bare = nary_plan ();
  EXPECT_TRUE (accepted (bare));
  EXPECT_EQ (xasl_plan_meta (bare.head ()), nullptr);
}

// each case breaks one rule of meta_plan (), which nothing else refuses
TEST (PlanMeta, RejectsBrokenMeta)
{
  plan_blob plan = meta_plan ();
  plan.head ()->reserved = 1;
  EXPECT_TRUE (rejected (plan, "reserved header field is not 0"));

  plan = meta_plan ();
  plan.head ()->meta_off += 4;
  EXPECT_TRUE (rejected (plan, "meta out of range"));
  plan = meta_plan ();
  plan.head ()->meta_off = (uint32_t) plan.bytes - sizeof (XASL_PLAN_META) + XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "meta out of range"));

  plan = meta_plan ();
  plan.meta ()->dbval_cnt = -1;
  EXPECT_TRUE (rejected (plan, "meta value out of bounds"));
  plan = meta_plan ();
  plan.meta ()->const_flags = XASL_PLAN_CONST_ALL + 1;
  EXPECT_TRUE (rejected (plan, "meta value out of bounds"));
  plan = meta_plan ();
  plan.meta ()->reserved = 1;
  EXPECT_TRUE (rejected (plan, "meta value out of bounds"));

  // a count past the plan, an array ending past it, a misaligned array, a count with no array, an array with no count
  plan = meta_plan ();
  plan.meta ()->class_cnt = 0x40000000;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));
  plan = meta_plan ();
  plan.meta ()->class_oid_off = (uint32_t) plan.bytes - XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));
  plan = meta_plan ();
  plan.meta ()->tcard_off = (uint32_t) plan.bytes - XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));
  plan = meta_plan ();
  plan.meta ()->class_lock_off += 4;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));
  plan = meta_plan ();
  plan.meta ()->write_class_oid_off = XASL_PLAN_NULL_OFF;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));
  plan = meta_plan ();
  plan.meta ()->read_class_cnt = 0;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));
  plan = meta_plan ();
  plan.meta ()->read_class_oid_off = plan.head ()->total_bytes;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));

  plan = meta_plan ();
  int32_t *locks = (int32_t *) (plan.data () + plan.meta ()->class_lock_off);
  locks[2] = LOCK_COUNT;
  EXPECT_TRUE (rejected (plan, "unknown class lock"));
  plan = meta_plan ();
  locks = (int32_t *) (plan.data () + plan.meta ()->class_lock_off);
  locks[0] = -1;
  EXPECT_TRUE (rejected (plan, "unknown class lock"));

  plan = meta_plan ();
  int32_t *tcards = (int32_t *) (plan.data () + plan.meta ()->tcard_off);
  tcards[1] = XASL_SERIAL_OID_TCARD - 1;
  EXPECT_TRUE (rejected (plan, "negative tcard that is not a mark"));
}

namespace
{
  // two result columns over a table of two domains
  plan_blob domain_plan ()
  {
    XASL_PLAN_META_SRC src = {};
    const uint32_t out_domains[] = { 1, 0, 1 };
    src.out_col_cnt = 3;
    src.out_domains = out_domains;
    return build_plan (bridge_node (), &src, { &tp_Integer_domain, &tp_Double_domain });
  }

  XASL_PLAN_DOMAIN *domains_of (plan_blob &plan)
  {
    return reinterpret_cast<XASL_PLAN_DOMAIN *> (plan.data () + plan.head ()->domain_off);
  }

  // a bridge node over a stream of the plan
  plan_blob stream_plan (std::vector<char> stream)
  {
    XASL_BLOB_BUILDER builder;
    XASL_PLAN_BLOB *built = nullptr;
    plan_blob plan;

    xasl_blob_builder_init (&builder);
    RS_LEGACY_BRIDGE_SPEC spec;
    spec.stream_off = xasl_blob_builder_put (&builder, stream.data (), stream.size ());
    spec.stream_size = (uint32_t) stream.size ();
    plan.node_off.push_back (xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_LEGACY_XASL_BRIDGE, &spec, nullptr));
    EXPECT_EQ (xasl_blob_builder_finish (&builder, nullptr, &built), NO_ERROR);
    plan.bytes = built->total_bytes;
    plan.words.resize (plan.bytes / sizeof (uint64_t));
    memcpy (plan.data (), built, plan.bytes);
    db_private_free (nullptr, built);
    return plan;
  }

  RS_LEGACY_BRIDGE_SPEC *bridge_spec_of (plan_blob &plan)
  {
    return reinterpret_cast<RS_LEGACY_BRIDGE_SPEC *> (plan.data () + plan.node (0)->spec_off);
  }
}

TEST (PlanBlob, RejectsBadEstimatesAndTexts)
{
  const auto make = []
  {
    return build_plan (explained (values (1), 12.5, "[t].[a]=1", "[t].[b]=2"));
  };
  plan_blob plan = make ();
  EXPECT_TRUE (accepted (plan));
  for (float estimate :
       {
	       0.0f, 1.0f, 3e38f
       })
    {
      plan.node (0)->est_rows = estimate;
      plan.reseal ();
      EXPECT_TRUE (accepted (plan)) << estimate;
    }
  for (float estimate :
       {
	       -1.0f, 0.5f, NAN, INFINITY, -INFINITY
	       })
    {
      plan.node (0)->est_rows = estimate;
      EXPECT_TRUE (rejected (plan, "an estimate that is no number of rows")) << estimate;
    }

  const char *const reason = "the text of a condition does not end in the plan";
  for (uint32_t ROW_SOURCE::*off :
       {
	       &ROW_SOURCE::access_off, &ROW_SOURCE::filter_off
       })
    {
      plan = make ();
      plan.node (0)->*off = plan.head ()->total_bytes;
      EXPECT_TRUE (rejected (plan, reason));
      plan.node (0)->*off = 8;	// in the header
      EXPECT_TRUE (rejected (plan, reason));
      plan = make ();
      plan.node (0)->*off += 1;
      EXPECT_TRUE (rejected (plan, reason));
      // no NUL up to the end of the plan
      plan = make ();
      plan.node (0)->*off = plan.head ()->total_bytes - 8;
      std::memset (plan.data () + plan.head ()->total_bytes - 8, 'x', 8);
      EXPECT_TRUE (rejected (plan, reason));
    }
}

TEST (PlanBlob, RejectsBrokenDomains)
{
  plan_blob plan = domain_plan ();
  EXPECT_TRUE (accepted (plan));
  const uint32_t *out = reinterpret_cast<uint32_t *> (plan.data () + plan.meta ()->out_domain_off);
  EXPECT_EQ (plan.meta ()->out_col_cnt, 3u);
  EXPECT_EQ (out[0], 1u);
  EXPECT_EQ (out[1], 0u);
  EXPECT_EQ (out[2], 1u);

  plan.head ()->domain_off = plan.head ()->total_bytes - XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "domain table out of range"));

  plan = domain_plan ();
  plan.head ()->domain_cnt = 0;
  EXPECT_TRUE (rejected (plan, "domain table out of range"));

  plan = domain_plan ();
  domains_of (plan)[1].size = 0;
  EXPECT_TRUE (rejected (plan, "domain out of range"));

  plan = domain_plan ();
  domains_of (plan)[1].size = plan.head ()->total_bytes - domains_of (plan)[1].off + 1;
  EXPECT_TRUE (rejected (plan, "domain out of range"));

  plan = domain_plan ();
  plan.meta ()->out_domain_off = plan.head ()->total_bytes - XASL_PLAN_ALIGN;
  EXPECT_TRUE (rejected (plan, "meta array out of range"));

  // the last of the columns names the domain after the table's end
  plan = domain_plan ();
  reinterpret_cast<uint32_t *> (plan.data () + plan.meta ()->out_domain_off)[2] = 2;
  EXPECT_TRUE (rejected (plan, "a result column's domain is not in the domain table"));
}

TEST (PlanBlob, RejectsABridgeStreamOutOfRange)
{
  plan_blob plan = stream_plan (std::vector<char> (100, 's'));
  EXPECT_TRUE (accepted (plan));
  EXPECT_EQ (bridge_spec_of (plan)->stream_size, 100u);
  EXPECT_EQ (std::string (plan.data () + bridge_spec_of (plan)->stream_off, 100), std::string (100, 's'));

  bridge_spec_of (plan)->stream_size = plan.head ()->total_bytes - bridge_spec_of (plan)->stream_off + 1;
  EXPECT_TRUE (rejected (plan, "the bridge's stream out of range"));

  // an offset without bytes, and bytes without an offset
  plan = stream_plan (std::vector<char> (100, 's'));
  bridge_spec_of (plan)->stream_size = 0;
  EXPECT_TRUE (rejected (plan, "the bridge's stream out of range"));
  plan = stream_plan (std::vector<char> (100, 's'));
  bridge_spec_of (plan)->stream_off = XASL_PLAN_NULL_OFF;
  EXPECT_TRUE (rejected (plan, "the bridge's stream out of range"));
  // neither: the bridge has nothing to run
  bridge_spec_of (plan)->stream_size = 0;
  EXPECT_TRUE (rejected (plan, "the bridge's stream out of range"));
}

namespace
{
  // the text at off, "" for none
  std::string text_at (plan_blob &plan, uint32_t off)
  {
    return off == XASL_PLAN_NULL_OFF ? "" : plan.data () + off;
  }
}

TEST (PlanBuilder, KeepsTheEstimateAndTheTexts)
{
  plan_blob plan = build_plan (explained (capture ({ explained (values (1), 0.2, "", "f"), values (1) }), 1e300, "a",
					  ""));
  EXPECT_EQ (plan.node (0)->est_rows, FLT_MAX);
  EXPECT_EQ (text_at (plan, plan.node (0)->access_off), "a");
  EXPECT_EQ (plan.node (0)->filter_off, XASL_PLAN_NULL_OFF);
  EXPECT_EQ (plan.node (1)->est_rows, 1.0f);	// at least a row
  EXPECT_EQ (plan.node (1)->access_off, XASL_PLAN_NULL_OFF);
  EXPECT_EQ (text_at (plan, plan.node (1)->filter_off), "f");
  EXPECT_EQ (plan.node (2)->est_rows, 0.0f);	// none
  EXPECT_TRUE (accepted (plan));
}

TEST (PlanBuilder, CutsALongTextAtACharacter)
{
  const std::string fits (XASL_BLOB_MAX_TEXT_LEN, 'x');
  plan_blob plan = build_plan (explained (values (1), 0, fits, fits + "y"));
  EXPECT_EQ (text_at (plan, plan.node (0)->access_off), fits);
  EXPECT_EQ (text_at (plan, plan.node (0)->filter_off), std::string (XASL_BLOB_MAX_TEXT_LEN - 3, 'x') + "...");

  // three bytes a character, from each of the three offsets
  for (size_t before = 0; before < 3; before++)
    {
      std::string korean (before, 'x');
      while (korean.size () <= XASL_BLOB_MAX_TEXT_LEN)
	{
	  korean += "\xea\xb0\x80";
	}
      plan = build_plan (explained (values (1), 0, korean, ""));
      const std::string text = text_at (plan, plan.node (0)->access_off);
      const size_t kept = text.size () - 3;
      EXPECT_EQ (text.substr (kept), "...");
      EXPECT_EQ (text.substr (0, kept), korean.substr (0, kept));
      EXPECT_EQ ((kept - before) % 3, 0u);
      EXPECT_GT (text.size (), XASL_BLOB_MAX_TEXT_LEN - 3);
      EXPECT_LE (text.size (), XASL_BLOB_MAX_TEXT_LEN);
    }
}

TEST (PlanBuilder, TheTextsOfAPlanHaveALimitTogether)
{
  std::vector<plan_node> many;
  for (int i = 0; i < 40; i++)
    {
      many.push_back (explained (values (1), 0, std::string (3000, 'a'), std::string (3000, 'f')));
    }
  plan_blob plan = build_plan (capture (std::move (many)));
  size_t sum = 0;
  uint32_t with_text = 0;
  for (uint32_t i = 1; i <= 40; i++)
    {
      sum += text_at (plan, plan.node (i)->access_off).size () + text_at (plan, plan.node (i)->filter_off).size ();
      with_text += plan.node (i)->access_off != XASL_PLAN_NULL_OFF;
    }
  EXPECT_EQ (sum, XASL_BLOB_MAX_TEXTS_BYTES);	// the last one is cut to what is left
  EXPECT_EQ (with_text, 11u);
  EXPECT_LT (plan.bytes, XASL_BLOB_MAX_TEXTS_BYTES + 16384);
  EXPECT_TRUE (accepted (plan));
}

TEST (PlanBuilder, PlacesEveryStateAndRowsetWithoutOverlap)
{
  // 200 leaves of three shapes under captures of one to four, so the buffer grows many times
  const out_shape shapes[] =
  {
    mock_out (), out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR, DB_TYPE_NUMERIC }, ROWSET_DEFAULT_CAP, 4096, 1, 2),
    out_of ({ DB_TYPE_SHORT }, 3)
  };
  std::vector<plan_node> branches;
  uint32_t leaves = 0;
  for (uint32_t i = 0; leaves < 200; i++)
    {
      std::vector<plan_node> children;
      for (uint32_t j = 0; j <= i % 4; j++, leaves++)
	{
	  children.push_back (values (leaves));
	  children.back ().out = shapes[leaves % 3];
	}
      branches.push_back (capture (std::move (children)));
    }
  const uint32_t branch_cnt = (uint32_t) branches.size ();
  plan_blob plan = build_plan (capture (std::move (branches)));
  ASSERT_TRUE (accepted (plan));
  ASSERT_EQ (plan.head ()->node_cnt, 1 + branch_cnt + leaves);
  ASSERT_EQ (plan.head ()->seg_cnt, 2u);

  uint32_t state_end = 0, rowset_end = 0, seen_leaves = 0;
  for (const ROW_SOURCE *n = xasl_plan_node (plan.head (), plan.head ()->root_off); n != nullptr;
       n = xasl_plan_next_node (plan.head (), n))
    {
      uint32_t state_size, spec_size;
      ASSERT_TRUE (xasl_plan_rs_size (n->type, &state_size, &spec_size));
      EXPECT_EQ (n->state_slot.byte_offset, state_end) << n->node_id;	// packed: no gap but the alignment
      state_end += DB_ALIGN (state_size, XASL_PLAN_ALIGN);
      if (n->type == RS_MOCK_VALUES)
	{
	  const mock_values_spec *spec = reinterpret_cast<mock_values_spec *> (plan.data () + n->spec_off);
	  EXPECT_EQ (spec->rows, seen_leaves);
	  const ROWSET_DESC *desc = reinterpret_cast<ROWSET_DESC *> (plan.data () + n->out_desc_off);
	  EXPECT_EQ (desc->col_cnt, shapes[seen_leaves % 3].cols.size ());
	  EXPECT_EQ (desc->byte_offset, rowset_end) << n->node_id;
	  EXPECT_EQ (desc->byte_offset % ROWSET_ARRAY_ALIGN, 0u);
	  rowset_end += (uint32_t) rowset_layout (desc, nullptr);
	  seen_leaves++;
	}
    }
  EXPECT_EQ (seen_leaves, leaves);
  EXPECT_EQ (plan.seg (0)->byte_size, state_end);
  EXPECT_EQ (plan.seg (1)->byte_size, rowset_end);
}

TEST (PlanBuilder, WritesADomainOnce)
{
  XASL_BLOB_BUILDER builder;
  XASL_PLAN_BLOB *plan = nullptr;

  xasl_blob_builder_init (&builder);
  RS_LEGACY_BRIDGE_SPEC spec;
  spec.stream_off = xasl_blob_builder_put (&builder, "stream", 7);
  spec.stream_size = 7;
  xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_LEGACY_XASL_BRIDGE, &spec, nullptr);
  // more domains than the table starts with, each named twice
  std::vector<TP_DOMAIN> domains (40, tp_Integer_domain);
  for (int pass = 0; pass < 2; pass++)
    {
      for (uint32_t i = 0; i < domains.size (); i++)
	{
	  EXPECT_EQ (xasl_blob_builder_domain (&builder, &domains[i]), i);
	}
    }
  ASSERT_EQ (xasl_blob_builder_finish (&builder, nullptr, &plan), NO_ERROR);
  EXPECT_EQ (plan->domain_cnt, domains.size ());
  EXPECT_TRUE (validates (plan, plan->total_bytes, nullptr));
  db_private_free (nullptr, plan);
}

TEST (PlanBuilder, AFailureGivesNoPlan)
{
  XASL_BLOB_BUILDER builder;
  XASL_PLAN_BLOB *plan = nullptr;
  char byte = 0;

  // a plan is at most INT_MAX bytes: refused before a byte is read
  xasl_blob_builder_init (&builder);
  er_clear ();
  EXPECT_EQ (xasl_blob_builder_put (&builder, &byte, (size_t) INT_MAX), XASL_PLAN_NULL_OFF);
  EXPECT_EQ (er_errid (), ER_OUT_OF_VIRTUAL_MEMORY);
  // the calls after it do nothing
  EXPECT_EQ (xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_LEGACY_XASL_BRIDGE, bridge_node ().spec.data (),
				     nullptr), XASL_PLAN_NULL_OFF);
  EXPECT_EQ (xasl_blob_builder_put (&builder, &byte, 1), XASL_PLAN_NULL_OFF);
  EXPECT_EQ (xasl_blob_builder_domain (&builder, &tp_Integer_domain), 0u);
  EXPECT_EQ (xasl_blob_builder_finish (&builder, nullptr, &plan), ER_OUT_OF_VIRTUAL_MEMORY);
  EXPECT_EQ (plan, nullptr);
  EXPECT_EQ (builder.buf, nullptr);
  EXPECT_EQ (builder.domains, nullptr);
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
  (void) lang_set_charset (INTL_CODESET_UTF8);	// a text is cut at a character; nothing boots here that sets it
  register_mocks ();
  const int result = RUN_ALL_TESTS ();
  er_final (ER_ALL_FINAL);
  return result;
}
