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
 * exec_plan_builder.hpp - write a read-only plan (XASL_PLAN_BLOB) by hand
 *
 *   plan_blob p = build_plan (node (RS_MOCK_CAPTURE, { node (RS_MOCK_VALUES, {}, spec_bytes (spec)) }));
 *
 * build_plan () has the engine's builder (xasl_blob_builder.h) write the plan and copies it: node_id i is at
 * node_off[i], the segment 0 holds the states, the segment 1 the output rowsets (plan_node::out) when there is one,
 * and the meta, when the test gives one, ends the plan. Register a test's own types first (exec_test_set_rs_size ()).
 * A test that breaks a rule edits the bytes and calls reseal () so the checksum still matches and the validator
 * reaches the rule.
 */

#ifndef _EXEC_PLAN_BUILDER_HPP_
#define _EXEC_PLAN_BUILDER_HPP_

#include "gtest/gtest.h"

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

#include "error_manager.h"
#include "exec_plan_dump.hpp"
#include "memory_alloc.h"
#include "object_domain.h"
#include "qexec_ctx.h"
#include "rowset.h"
#include "xasl_blob_builder.h"
#include "xasl_plan_blob.h"

namespace exec_test
{
  // the output rowset of a node; no columns: the node returns no rows
  struct out_shape
  {
    std::vector<ROWSET_COL_DESC> cols;
    uint16_t cap = 1;
    uint16_t du_start = 0;
    uint16_t du_end = 0;
    uint32_t arena_bytes = 0;
  };

  inline out_shape out_of (std::vector<int> types, uint16_t cap, uint32_t arena_bytes = 0, uint16_t du_start = 0,
			   uint16_t du_end = 0)
  {
    out_shape out;
    for (int type : types)
      {
	out.cols.push_back (ROWSET_COL_DESC { (uint8_t) type, 0, 0, 0, 0 });
      }
    out.cap = cap;
    out.arena_bytes = arena_bytes;
    out.du_start = du_start;
    out.du_end = du_end;
    return out;
  }

  // the ROWSET_DESC of shape with its ROWSET_COL_DESCs; its place in a segment is left 0
  inline std::vector<uint64_t> rowset_desc_words (const out_shape &shape)
  {
    const size_t desc_bytes = sizeof (ROWSET_DESC) + shape.cols.size () * sizeof (ROWSET_COL_DESC);
    std::vector<uint64_t> words ((desc_bytes + 7) / 8, 0);
    ROWSET_DESC *d = reinterpret_cast<ROWSET_DESC *> (words.data ());
    d->col_cnt = (uint16_t) shape.cols.size ();
    d->cap = shape.cap;
    d->du_start = shape.du_start;
    d->du_end = shape.du_end;
    d->arena_bytes = shape.arena_bytes;
    std::memcpy (d + 1, shape.cols.data (), shape.cols.size () * sizeof (ROWSET_COL_DESC));
    return words;
  }

  // a rowset of shape laid out in a 64-aligned buffer of its own, outside any plan
  struct rowset_buffer
  {
    std::vector<uint64_t> desc_words;
    std::vector<uint64_t> words;
    uint64_t bytes = 0;
    HL_HEAPID heap_id = 0;	// its overflow chunks are from malloc

    explicit rowset_buffer (const out_shape &shape)
    {
      desc_words = rowset_desc_words (shape);
      bytes = rowset_layout (desc (), nullptr);
      words.assign (bytes / 8 + 8, 0);
      rowset_layout (desc (), base ());
      rs ()->arena.heap_id = &heap_id;
    }

    // gives back what the last batch holds; the buffer itself is a vector
    ~rowset_buffer ()
    {
      rowset_reset (rs ());
    }

    rowset_buffer (const rowset_buffer &) = delete;
    rowset_buffer &operator= (const rowset_buffer &) = delete;

    ROWSET_DESC *desc ()
    {
      return reinterpret_cast<ROWSET_DESC *> (desc_words.data ());
    }
    char *base ()
    {
      const uintptr_t p = reinterpret_cast<uintptr_t> (words.data ());
      return reinterpret_cast<char *> ((p + ROWSET_ARRAY_ALIGN - 1) & ~ (uintptr_t) (ROWSET_ARRAY_ALIGN - 1));
    }
    ROWSET *rs ()
    {
      return reinterpret_cast<ROWSET *> (base ());
    }
  };

  struct plan_node
  {
    uint32_t type;
    std::vector<plan_node> children;
    std::vector<char> spec;	// the type's spec_size bytes, or empty
    out_shape out;
    double est_rows = 0;	// what xasl_blob_builder_explain () gets
    std::string access = "";
    std::string filter = "";
  };

  inline plan_node explained (plan_node n, double est_rows, std::string access = "", std::string filter = "")
  {
    n.est_rows = est_rows;
    n.access = std::move (access);
    n.filter = std::move (filter);
    return n;
  }

  inline plan_node node (uint32_t type, std::vector<plan_node> children = {}, std::vector<char> spec = {},
			 out_shape out = {})
  {
    return plan_node { type, std::move (children), std::move (spec), std::move (out) };
  }

  template <typename T>
  std::vector<char> spec_bytes (const T &spec)
  {
    const char *bytes = reinterpret_cast<const char *> (&spec);
    return std::vector<char> (bytes, bytes + sizeof (T));
  }

  // a bridge node; build_plan () gives it a stream of a few bytes, which no test unpacks
  inline plan_node bridge_node ()
  {
    return node (RS_LEGACY_XASL_BRIDGE, {}, spec_bytes (RS_LEGACY_BRIDGE_SPEC { XASL_PLAN_NULL_OFF, 0 }));
  }

  struct plan_blob
  {
    std::vector<uint64_t> words;	// the plan, aligned to XASL_PLAN_ALIGN
    size_t bytes = 0;			// its length as built
    std::vector<uint32_t> node_off;	// node_off[i]: the offset of the node whose node_id is i

    XASL_PLAN_BLOB *head ()
    {
      return reinterpret_cast<XASL_PLAN_BLOB *> (words.data ());
    }
    XASL_PLAN_META *meta ()
    {
      return reinterpret_cast<XASL_PLAN_META *> (data () + head ()->meta_off);
    }
    char *data ()
    {
      return reinterpret_cast<char *> (words.data ());
    }
    ROW_SOURCE *node (uint32_t node_id)
    {
      return reinterpret_cast<ROW_SOURCE *> (data () + node_off[node_id]);
    }
    EXEC_SEG_DESC *seg (uint32_t i)
    {
      return reinterpret_cast<EXEC_SEG_DESC *> (data () + head ()->seg_desc_off) + i;
    }
    ROWSET_DESC *out_desc (uint32_t node_id)
    {
      return reinterpret_cast<ROWSET_DESC *> (data () + node (node_id)->out_desc_off);
    }
    void reseal ()
    {
      head ()->checksum = xasl_plan_checksum (head ());
    }
    int validate ()
    {
      return xasl_plan_validate (head (), bytes);
    }
  };

  inline void add_plan_node (XASL_BLOB_BUILDER &builder, const plan_node &src, uint32_t parent_off,
			     std::vector<uint32_t> &node_off)
  {
    std::vector<uint64_t> desc_words;
    ROWSET_DESC *desc = nullptr;
    if (!src.out.cols.empty ())
      {
	desc_words = rowset_desc_words (src.out);
	desc = reinterpret_cast<ROWSET_DESC *> (desc_words.data ());
      }
    RS_LEGACY_BRIDGE_SPEC bridge;
    const void *spec = src.spec.data ();
    if (src.type == RS_LEGACY_XASL_BRIDGE)
      {
	bridge.stream_off = xasl_blob_builder_put (&builder, "stream", 7);
	bridge.stream_size = 7;
	spec = &bridge;
      }
    const uint32_t off = xasl_blob_builder_node (&builder, parent_off, src.type, spec, desc);
    xasl_blob_builder_explain (&builder, off, src.est_rows, src.access.c_str (), src.filter.c_str ());
    node_off.push_back (off);
    for (const plan_node &child : src.children)
      {
	add_plan_node (builder, child, off, node_off);
      }
  }

  inline plan_blob build_plan (const plan_node &root, const XASL_PLAN_META_SRC *meta = nullptr,
			       const std::vector<TP_DOMAIN *> &domains = {})
  {
    plan_blob plan;
    XASL_BLOB_BUILDER builder;
    XASL_PLAN_BLOB *built = nullptr;

    xasl_blob_builder_init (&builder);
    add_plan_node (builder, root, XASL_PLAN_NULL_OFF, plan.node_off);
    for (TP_DOMAIN *domain : domains)
      {
	(void) xasl_blob_builder_domain (&builder, domain);
      }
    if (xasl_blob_builder_finish (&builder, meta, &built) != NO_ERROR)
      {
	ADD_FAILURE () << "the plan was not built: " << er_msg ();
	return plan;
      }
    plan.bytes = built->total_bytes;
    plan.words.resize (plan.bytes / sizeof (uint64_t));
    std::memcpy (plan.data (), built, plan.bytes);
    expect_dump (built);
    db_private_free (nullptr, built);
    return plan;
  }
}

#endif /* _EXEC_PLAN_BUILDER_HPP_ */
