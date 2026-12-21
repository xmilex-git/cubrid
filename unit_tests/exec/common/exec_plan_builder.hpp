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
 * node_off[i]), each node's spec, and one EXEC_SEG_RS_STATE segment holding the states in pre-order, sized by the
 * types' vtables (register a test's own types first). A test that breaks a rule edits the bytes and calls reseal ()
 * so the checksum still matches and the validator reaches the rule.
 */

#ifndef _EXEC_PLAN_BUILDER_HPP_
#define _EXEC_PLAN_BUILDER_HPP_

#include <cstdint>
#include <cstring>
#include <vector>

#include "qexec_ctx.h"
#include "xasl_plan_blob.h"

namespace exec_test
{
  struct plan_node
  {
    uint32_t type;
    std::vector<plan_node> children;
    std::vector<char> spec;	// the type's spec_size bytes, or empty
  };

  inline plan_node node (uint32_t type, std::vector<plan_node> children = {}, std::vector<char> spec = {})
  {
    return plan_node { type, std::move (children), std::move (spec) };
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

  inline plan_blob build_plan (const plan_node &root)
  {
    struct flat
    {
      const plan_node *src;
      int parent;
      int first_child = -1;
      int next_sibling = -1;
      uint32_t spec_off = XASL_PLAN_NULL_OFF;
      uint32_t state_off = 0;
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
    const uint32_t seg_desc_off = off;
    plan.bytes = plan_align (off + sizeof (EXEC_SEG_DESC));
    plan.words.assign (plan.bytes / sizeof (uint64_t), 0);

    XASL_PLAN_BLOB *head = plan.head ();
    head->magic = XASL_PLAN_BLOB_MAGIC;
    head->version = XASL_PLAN_BLOB_VERSION;
    head->total_bytes = (uint32_t) plan.bytes;
    head->root_off = plan.node_off[0];
    head->node_cnt = (uint32_t) nodes.size ();
    head->seg_desc_off = seg_desc_off;
    head->seg_cnt = 1;
    *plan.seg (0) = EXEC_SEG_DESC { EXEC_SEG_RS_STATE, 64, state_size };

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
	if (!n.src->spec.empty ())
	  {
	    std::memcpy (plan.data () + n.spec_off, n.src->spec.data (), n.src->spec.size ());
	  }
      }
    plan.reseal ();
    return plan;
  }
}

#endif /* _EXEC_PLAN_BUILDER_HPP_ */
