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
 * build_plan () lays the plan out as the validator wants it: the header, the nodes in pre-order (node_id i at
 * node_off[i]), each node's spec, the ROWSET_DESC of each node that has an output (plan_node::out), one
 * EXEC_SEG_RS_STATE segment holding the states in pre-order, sized by the types' vtables (register a test's own types
 * first), one EXEC_SEG_ROWSET segment holding the output rowsets in pre-order when there is one, and the plan's
 * meta when the test gives one (xasl_plan_meta_write ()). A test that breaks a rule edits the bytes and calls
 * reseal () so the checksum still matches and the validator reaches the rule.
 */

#ifndef _EXEC_PLAN_BUILDER_HPP_
#define _EXEC_PLAN_BUILDER_HPP_

#include <cstdint>
#include <cstring>
#include <vector>

#include "qexec_ctx.h"
#include "rowset.h"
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
	out.cols.push_back (ROWSET_COL_DESC { (uint8_t) type, 0, 0 });
      }
    out.cap = cap;
    out.arena_bytes = arena_bytes;
    out.du_start = du_start;
    out.du_end = du_end;
    return out;
  }

  // a rowset of shape laid out in a 64-aligned buffer of its own, outside any plan
  struct rowset_buffer
  {
    std::vector<uint64_t> desc_words;
    std::vector<uint64_t> words;
    uint64_t bytes = 0;

    explicit rowset_buffer (const out_shape &shape)
    {
      const size_t desc_bytes = sizeof (ROWSET_DESC) + shape.cols.size () * sizeof (ROWSET_COL_DESC);
      desc_words.assign ((desc_bytes + 7) / 8, 0);
      ROWSET_DESC *d = desc ();
      d->col_cnt = (uint16_t) shape.cols.size ();
      d->cap = shape.cap;
      d->du_start = shape.du_start;
      d->du_end = shape.du_end;
      d->arena_bytes = shape.arena_bytes;
      std::memcpy (d + 1, shape.cols.data (), shape.cols.size () * sizeof (ROWSET_COL_DESC));
      bytes = rowset_layout (d, nullptr);
      words.assign (bytes / 8 + 8, 0);
      rowset_layout (d, base ());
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
  };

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

  inline uint32_t plan_align (size_t off)
  {
    return (uint32_t) ((off + XASL_PLAN_ALIGN - 1) / XASL_PLAN_ALIGN * XASL_PLAN_ALIGN);
  }

  inline plan_blob build_plan (const plan_node &root, const XASL_PLAN_META_SRC *meta = nullptr)
  {
    struct flat
    {
      const plan_node *src;
      int parent;
      int first_child = -1;
      int next_sibling = -1;
      uint32_t spec_off = XASL_PLAN_NULL_OFF;
      uint32_t state_off = 0;
      uint32_t out_desc_off = XASL_PLAN_NULL_OFF;
      uint32_t out_off = 0;
    };
    std::vector<flat> nodes;
    std::vector<std::pair<const plan_node *, int>> stack { { &root, -1 } };

    // pre-order: a node, then its children from the first; the stack holds the children in reverse
    while (!stack.empty ())
      {
	const plan_node *src = stack.back ().first;
	const int parent = stack.back ().second;
	stack.pop_back ();
	nodes.push_back (flat { src, parent });
	for (auto child = src->children.rbegin (); child != src->children.rend (); ++child)
	  {
	    stack.emplace_back (&*child, (int) nodes.size () - 1);
	  }
      }
    for (size_t i = 0; i < nodes.size (); i++)
      {
	if (nodes[i].parent < 0)
	  {
	    continue;
	  }
	flat &parent = nodes[nodes[i].parent];
	if (parent.first_child < 0)
	  {
	    parent.first_child = (int) i;
	  }
	else
	  {
	    int last = parent.first_child;
	    while (nodes[last].next_sibling >= 0)
	      {
		last = nodes[last].next_sibling;
	      }
	    nodes[last].next_sibling = (int) i;
	  }
      }

    plan_blob plan;
    uint32_t off = sizeof (XASL_PLAN_BLOB);
    for (size_t i = 0; i < nodes.size (); i++)
      {
	plan.node_off.push_back (off);
	off += sizeof (ROW_SOURCE);
      }
    uint32_t state_size = 0;
    for (flat &n : nodes)
      {
	if (!n.src->spec.empty ())
	  {
	    n.spec_off = off;
	    off = plan_align (off + n.src->spec.size ());
	  }
	const ROW_SOURCE_VTABLE *vtbl = qexec_rs_vtable (n.src->type);
	n.state_off = state_size;
	state_size = plan_align (state_size + (vtbl != nullptr ? vtbl->state_size : sizeof (ROW_SOURCE_STATE)));
      }
    // the output rowsets: each description, and its place in segment 1, sized by rowset_layout ()
    std::vector<std::vector<uint64_t>> descs (nodes.size ());
    uint64_t rowset_size = 0;
    for (size_t i = 0; i < nodes.size (); i++)
      {
	const out_shape &out = nodes[i].src->out;
	if (out.cols.empty ())
	  {
	    continue;
	  }
	const size_t desc_bytes = sizeof (ROWSET_DESC) + out.cols.size () * sizeof (ROWSET_COL_DESC);
	descs[i].assign ((desc_bytes + 7) / 8, 0);
	ROWSET_DESC *desc = reinterpret_cast<ROWSET_DESC *> (descs[i].data ());
	desc->seg_byte_idx = sizeof (void *);
	desc->byte_offset = (uint32_t) rowset_size;
	desc->col_cnt = (uint16_t) out.cols.size ();
	desc->cap = out.cap;
	desc->du_start = out.du_start;
	desc->du_end = out.du_end;
	desc->arena_bytes = out.arena_bytes;
	std::memcpy (desc + 1, out.cols.data (), out.cols.size () * sizeof (ROWSET_COL_DESC));
	nodes[i].out_desc_off = off;
	nodes[i].out_off = (uint32_t) rowset_size;
	off = plan_align (off + desc_bytes);
	rowset_size += rowset_layout (desc, nullptr);
      }
    const uint32_t seg_cnt = rowset_size > 0 ? 2 : 1;
    const uint32_t seg_desc_off = off;
    off = plan_align (off + seg_cnt * sizeof (EXEC_SEG_DESC));
    const uint32_t meta_off = off;
    plan.bytes = off + (meta != nullptr ? xasl_plan_meta_size (meta) : 0);
    plan.words.assign (plan.bytes / sizeof (uint64_t), 0);

    XASL_PLAN_BLOB *head = plan.head ();
    head->magic = XASL_PLAN_BLOB_MAGIC;
    head->version = XASL_PLAN_BLOB_VERSION;
    head->total_bytes = (uint32_t) plan.bytes;
    head->root_off = plan.node_off[0];
    head->node_cnt = (uint32_t) nodes.size ();
    head->seg_desc_off = seg_desc_off;
    head->seg_cnt = seg_cnt;
    head->meta_off = XASL_PLAN_NULL_OFF;
    if (meta != nullptr)
      {
	xasl_plan_meta_write (head, meta_off, meta);
      }
    *plan.seg (0) = EXEC_SEG_DESC { EXEC_SEG_RS_STATE, 64, state_size };
    if (seg_cnt == 2)
      {
	*plan.seg (1) = EXEC_SEG_DESC { EXEC_SEG_ROWSET, ROWSET_ARRAY_ALIGN, (uint32_t) rowset_size };
      }

    for (size_t i = 0; i < nodes.size (); i++)
      {
	const flat &n = nodes[i];
	ROW_SOURCE *rs = plan.node ((uint32_t) i);
	rs->type = n.src->type;
	rs->node_id = (uint32_t) i;
	rs->parent_off = n.parent < 0 ? XASL_PLAN_NULL_OFF : plan.node_off[n.parent];
	rs->first_child_off = n.first_child < 0 ? XASL_PLAN_NULL_OFF : plan.node_off[n.first_child];
	rs->next_sibling_off = n.next_sibling < 0 ? XASL_PLAN_NULL_OFF : plan.node_off[n.next_sibling];
	rs->spec_off = n.spec_off;
	rs->state_slot = SEG_SLOT_REF { 0, n.state_off };
	rs->out_desc_off = n.out_desc_off;
	if (!n.src->spec.empty ())
	  {
	    std::memcpy (plan.data () + n.spec_off, n.src->spec.data (), n.src->spec.size ());
	  }
	if (!descs[i].empty ())
	  {
	    std::memcpy (plan.data () + n.out_desc_off, descs[i].data (),
			 sizeof (ROWSET_DESC) + n.src->out.cols.size () * sizeof (ROWSET_COL_DESC));
	  }
      }
    plan.reseal ();
    return plan;
  }
}

#endif /* _EXEC_PLAN_BUILDER_HPP_ */
