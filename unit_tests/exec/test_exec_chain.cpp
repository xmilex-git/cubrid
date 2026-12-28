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
 * test_exec_chain.cpp - operators in a chain, as the first native ones are to work (CBRD-28929)
 *
 *   join (filter (scan), table (index))
 *
 * The scan unpacks tuples whose columns b, s and j are deferred. The filter, a = 1 OR b = 2, shares all of the scan's
 * columns. The join shares them again, runs the inner side for each outer row and copies the inner row into columns of its
 * own. The index looks for the outer row's b, which it reads at cur_row of the filter's rowset, and gives its only row
 * with the end; the table gets the row by that. Every value that leaves the join is compared with what the test computes.
 *
 * Chain: the results at every cap, in a context used again; the shared columns are the owner's, also at another
 * position, and only its reset clears them; the values decoded; the calls and the copies for one inner row; an inner
 * side of many rows, shared, beside the outer row as constant columns. ChainDebug: a debug
 * build stops a filter that asks for a deferred column with the rows it has not decided yet, a node that keeps a page
 * fixed when it returns, and one that holds a page while it opens, asks or closes its child.
 */

#include "gtest/gtest.h"

#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"
#include "exec_tuple_set.hpp"

#include <sys/resource.h>

#include <algorithm>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "db_json.hpp"
#include "dbtype.h"
#include "exec_test_hooks.h"
#include "language_support.h"
#include "memory_alloc.h"
#include "page_buffer.h"
#include "qexec_ctx.h"
#include "rowset.h"
#include "thread_manager.hpp"

using namespace exec_test;

namespace
{
  enum chain_kind : uint32_t
  {
    SCAN, INDEX, TABLE, MANY, KEEPS_PAGE,	// they fill columns of their own
    VIEW, FILTER, FILTER_TOO_EARLY, JOIN, JOIN_MANY,	// they pass their children's rows on
    HOLDS_AT_OPEN, HOLDS_AT_NEXT, HOLDS_AT_CLOSE	// ... with a page fixed while the child is called
  };

  struct chain_spec
  {
    uint32_t kind;
    uint32_t reserved;
  };

  struct chain_state
  {
    ROW_SOURCE_STATE base;
    int at;			// SCAN: the next tuple; INDEX, MANY: the key of this pass, -1 for none
    int emitted;		// MANY: the rows of this pass
    RS_STATUS outer_status;	// JOIN_MANY: what the outer side returned with its batch
    uint32_t outer_row;		// JOIN_MANY: the outer row it is at
    bool inner_open;		// JOIN_MANY: the inner side has rows of that row left
    PAGE_PTR page;
  };

  constexpr int ROWS = 1000;
  constexpr int MANY_ROWS = 5;

  // the outer table
  int64_t a_of (int r)
  {
    return r % 10;
  }
  int64_t b_of (int r)
  {
    return r % 7;
  }
  std::string s_of (int r)
  {
    return "s" + std::to_string (r) + std::string (r % 40, 'x');
  }
  std::string j_of (int r)
  {
    return "{\"r\":" + std::to_string (r) + "}";
  }
  bool passes (int r)
  {
    return a_of (r) == 1 || b_of (r) == 2;
  }
  // the inner table has a row for each key below 6
  bool matches (int64_t key)
  {
    return key < 6;
  }
  int64_t v_of (int64_t key)
  {
    return key * 1000 + 7;
  }
  std::string w_of (int64_t key)
  {
    return "w" + std::to_string (key) + std::string (20, 'y');
  }

  const tuple_set *tuples;

  struct
  {
    uint64_t opens, nexts, closes;	// of the inner side
    uint64_t outer_rows;		// it was run for
    uint64_t copies;			// values the join copied
  } counted;

  uint32_t kind_of (const QUERY_EXEC_CTX *ctx, const ROW_SOURCE_STATE *state)
  {
    return static_cast<const chain_spec *> (qexec_rs_spec (ctx, state))->kind;
  }

  bool is_inner (uint32_t kind)
  {
    return kind == INDEX || kind == TABLE || kind == MANY;
  }

  // the outer row an inner node runs for: the rowset of the join's first child, at its cur_row
  int64_t outer_b (const ROW_SOURCE_STATE *state)
  {
    while (state->parent->first_child == state)
      {
	state = state->parent;
      }
    const ROWSET *outer = state->parent->first_child->out;
    EXPECT_TRUE (rowset_row_active (outer, outer->cur_row));
    EXPECT_TRUE (rowset_col_ready (outer, 1));
    return *static_cast<const int64_t *> (rowset_fixed (outer->cols[1], outer->cur_row));
  }

  void set_fixed (ROWSET *rs, uint32_t col, uint32_t row, int64_t value)
  {
    static_cast<int64_t *> (rs->cols[col]->data)[row] = value;
    rs->cols[col]->null_bits[row / 64] &= ~ ((uint64_t) 1 << (row % 64));
  }

  void set_string (ROWSET *rs, uint32_t col, uint32_t row, const char *bytes, size_t len)
  {
    char *copy = static_cast<char *> (rowset_arena_alloc (&rs->arena, len));
    ASSERT_NE (copy, nullptr);
    memcpy (copy, bytes, len);
    static_cast<ROWSET_SLICE *> (rs->cols[col]->data)[row] = ROWSET_SLICE { copy, (uint32_t) len, 0 };
    rs->cols[col]->null_bits[row / 64] &= ~ ((uint64_t) 1 << (row % 64));
  }

  PAGE_PTR fix_a_page (THREAD_ENTRY *thread_p)
  {
    const VPID vpid = { 0, 0 };
    PAGE_PTR page = pgbuf_fix (thread_p, &vpid, OLD_PAGE, PGBUF_LATCH_READ, PGBUF_UNCONDITIONAL_LATCH);
    EXPECT_NE (page, nullptr);
    return page;
  }

  int chain_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    chain_state *s = reinterpret_cast<chain_state *> (state);
    const uint32_t kind = kind_of (ctx, state);

    counted.opens += is_inner (kind);
    s->at = 0;
    s->emitted = 0;
    s->outer_status = RS_MORE;
    s->outer_row = UINT32_MAX;
    s->inner_open = false;
    switch (kind)
      {
      case INDEX:
      case MANY:
      {
	const int64_t key = outer_b (state);
	s->at = matches (key) ? (int) key : -1;
	return NO_ERROR;
      }
      case SCAN:
      case KEEPS_PAGE:
	return NO_ERROR;
      case HOLDS_AT_OPEN:
      {
	s->page = fix_a_page (thread_p);
	const int error = qexec_rs_open (thread_p, ctx, state->first_child);
	pgbuf_unfix (thread_p, s->page);	// it returns without a page: only the call was wrong
	return error;
      }
      default:
	return qexec_rs_open (thread_p, ctx, state->first_child);
      }
  }

  // a = 1 OR b = 2, b only for the rows a = 1 leaves open
  int filter_batch (ROWSET *out, bool too_early)
  {
    ROWSET_MASK undecided = out->mask;
    const ROWSET_MASK all = out->mask;
    int error = NO_ERROR;

    for (uint32_t r = 0; r < out->cnt; r++)
      {
	if (rowset_row_active (out, r) && *static_cast<const int64_t *> (rowset_fixed (out->cols[0], r)) == 1)
	  {
	    undecided.active_bits[r / 64] &= ~ ((uint64_t) 1 << (r % 64));
	    undecided.active_cnt--;
	  }
      }
    if (undecided.active_cnt == 0)
      {
	return NO_ERROR;
      }
    if (too_early)
      {
	out->mask = undecided;
      }
    error = rowset_materialize_col (out, 1);
    out->mask = all;
    for (uint32_t r = 0; r < out->cnt && error == NO_ERROR; r++)
      {
	if ((undecided.active_bits[r / 64] >> (r % 64) & 1) != 0
	    && *static_cast<const int64_t *> (rowset_fixed (out->cols[1], r)) != 2)
	  {
	    rowset_mask_exclude (out, r);
	  }
      }
    return error;
  }

  RS_STATUS filter_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    RS_STATUS status;

    do
      {
	rowset_reset (state->out);
	status = qexec_rs_next (thread_p, ctx, state->first_child, max_rows);
	if (status == RS_ERROR)
	  {
	    return RS_ERROR;
	  }
	rowset_take_rows (state->out, state->first_child->out);
	if (kind_of (ctx, state) != VIEW && filter_batch (state->out, kind_of (ctx, state) == FILTER_TOO_EARLY) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
      }
    while (status == RS_MORE && state->out->mask.active_cnt == 0);
    return status;
  }

  // the inner side gives at most one row: the outer batch goes on with the inner values beside it
  RS_STATUS join_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    ROW_SOURCE_STATE *outer = state->first_child, *inner = outer->next_sibling;
    ROWSET *out = state->out;
    RS_STATUS status;

    do
      {
	rowset_reset (out);
	status = qexec_rs_next (thread_p, ctx, outer, max_rows);
	if (status == RS_ERROR)
	  {
	    return RS_ERROR;
	  }
	rowset_take_rows (out, outer->out);
	// what the inner side reads, once for the batch
	if (rowset_materialize_col (outer->out, 1) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	for (uint32_t r = 0; r < out->cnt; r++)
	  {
	    if (!rowset_row_active (outer->out, r))
	      {
		continue;
	      }
	    counted.outer_rows++;
	    outer->out->cur_row = (uint16_t) r;
	    if (qexec_rs_open (thread_p, ctx, inner) != NO_ERROR || qexec_rs_next (thread_p, ctx, inner, 1) != RS_EOF)
	      {
		return RS_ERROR;
	      }
	    if (inner->out->mask.active_cnt == 0)
	      {
		rowset_mask_exclude (out, r);
		continue;
	      }
	    const ROWSET_SLICE *w = rowset_slice (inner->out->cols[1], 0);
	    set_fixed (out, 4, r, *static_cast<const int64_t *> (rowset_fixed (inner->out->cols[0], 0)));
	    set_string (out, 5, r, w->ptr, w->len);
	    counted.copies += 2;
	  }
      }
    while (status == RS_MORE && out->mask.active_cnt == 0);
    return status;
  }

  // the inner side gives many rows: its batch goes on with the outer row beside it
  RS_STATUS join_many_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    chain_state *s = reinterpret_cast<chain_state *> (state);
    ROW_SOURCE_STATE *outer = state->first_child, *inner = outer->next_sibling;
    ROWSET *out = state->out;

    for (;;)
      {
	rowset_reset (out);
	if (s->inner_open)
	  {
	    const RS_STATUS status = qexec_rs_next (thread_p, ctx, inner, max_rows);
	    if (status == RS_ERROR)
	      {
		return RS_ERROR;
	      }
	    s->inner_open = status == RS_MORE;
	    rowset_take_rows (out, inner->out);
	    if (out->mask.active_cnt > 0)
	      {
		set_fixed (out, 0, 0, *static_cast<const int64_t *> (rowset_fixed (outer->out->cols[0], s->outer_row)));
		return RS_MORE;
	      }
	    continue;
	  }
	do
	  {
	    s->outer_row++;
	  }
	while (s->outer_row < outer->out->cnt && !rowset_row_active (outer->out, s->outer_row));
	if (s->outer_row >= outer->out->cnt)
	  {
	    if (s->outer_status == RS_EOF)
	      {
		return RS_EOF;
	      }
	    s->outer_status = qexec_rs_next (thread_p, ctx, outer, outer->out->cap);
	    if (s->outer_status == RS_ERROR || rowset_materialize_col (outer->out, 1) != NO_ERROR)
	      {
		return RS_ERROR;
	      }
	    s->outer_row = UINT32_MAX;
	    continue;
	  }
	outer->out->cur_row = (uint16_t) s->outer_row;
	if (qexec_rs_open (thread_p, ctx, inner) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	s->inner_open = true;
      }
  }

  RS_STATUS chain_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    chain_state *s = reinterpret_cast<chain_state *> (state);
    const uint32_t kind = kind_of (ctx, state);
    ROWSET *out = state->out;

    counted.nexts += is_inner (kind);
    switch (kind)
      {
      case SCAN:
      {
	const uint32_t n = std::min<uint32_t> (max_rows, ROWS - s->at);
	const ROWSET_INPUT in { &tuples->tl, &tuples->tuples[s->at], n, tuples->lo (), tuples->hi () };
	if (rowset_unpack (out, &in, 0) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	s->at += (int) n;
	return s->at < ROWS ? RS_MORE : RS_EOF;
      }
      case INDEX:
	rowset_reset (out);
	if (s->at >= 0)
	  {
	    set_fixed (out, 0, 0, s->at);
	    out->cnt = 1;
	    rowset_mask_fill (out);
	  }
	return RS_EOF;
      case TABLE:
      {
	rowset_reset (out);
	const RS_STATUS status = qexec_rs_next (thread_p, ctx, state->first_child, max_rows);
	if (status != RS_ERROR && state->first_child->out->mask.active_cnt > 0)
	  {
	    const int64_t key = *static_cast<const int64_t *> (rowset_fixed (state->first_child->out->cols[0], 0));
	    const std::string w = w_of (key);
	    set_fixed (out, 0, 0, v_of (key));
	    set_string (out, 1, 0, w.data (), w.size ());
	    out->cnt = 1;
	    rowset_mask_fill (out);
	  }
	return status;
      }
      case MANY:
	rowset_reset (out);
	for (; s->at >= 0 && s->emitted < MANY_ROWS && out->cnt < max_rows; s->emitted++, out->cnt++)
	  {
	    const std::string w = w_of (s->at + s->emitted);
	    set_fixed (out, 0, out->cnt, v_of (s->at) + s->emitted);
	    set_string (out, 1, out->cnt, w.data (), w.size ());
	  }
	rowset_mask_fill (out);
	return s->at >= 0 && s->emitted < MANY_ROWS ? RS_MORE : RS_EOF;
      case KEEPS_PAGE:
	rowset_reset (out);
	s->page = fix_a_page (thread_p);
	return RS_EOF;
      case HOLDS_AT_NEXT:
      {
	s->page = fix_a_page (thread_p);
	const RS_STATUS status = filter_next (thread_p, ctx, state, max_rows);
	pgbuf_unfix (thread_p, s->page);
	return status;
      }
      case JOIN:
	return join_next (thread_p, ctx, state, max_rows);
      case JOIN_MANY:
	return join_many_next (thread_p, ctx, state, max_rows);
      default:
	return filter_next (thread_p, ctx, state, max_rows);
      }
  }

  int chain_close (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    if (kind_of (ctx, state) == HOLDS_AT_CLOSE)
      {
	(void) fix_a_page (thread_p);	// qexec_rs_close_type () closes the child after this
      }
    counted.closes += is_inner (kind_of (ctx, state));
    return NO_ERROR;
  }

  const ROW_SOURCE_VTABLE chain_vtable = { chain_open, chain_next, chain_close, qexec_rs_release_nothing, &qexec_No_trace };

  plan_node chain_node (chain_kind kind, std::vector<plan_node> children, out_shape out)
  {
    return node (kind < VIEW ? RS_MOCK_VALUES : RS_MOCK_CAPTURE, std::move (children),
		 spec_bytes (chain_spec { kind, 0 }), std::move (out));
  }

  ROWSET_COL_DESC shared (int type, uint16_t child, uint16_t child_col)
  {
    return ROWSET_COL_DESC { (uint8_t) type, RCOL_FLAG_SHARED, child, child_col, 0 };
  }

  plan_node scan (uint16_t cap)
  {
    return chain_node (SCAN, {}, out_of (types_of ({ { &tp_Bigint_domain, nullptr }, { &tp_Bigint_domain, nullptr },
      { tp_domain_resolve_default (DB_TYPE_VARCHAR), nullptr }, { tp_domain_resolve_default (DB_TYPE_JSON), nullptr } }),
    cap, 4096, 1, 4));
  }

  out_shape shares_the_scan (uint16_t cap)
  {
    out_shape out;
    out.cols = { shared (DB_TYPE_BIGINT, 0, 0), shared (DB_TYPE_BIGINT, 0, 1), shared (DB_TYPE_VARCHAR, 0, 2),
		 shared (DB_TYPE_JSON, 0, 3)
	       };
    out.cap = cap;
    return out;
  }

  plan_node filter (uint16_t cap, chain_kind kind = FILTER)
  {
    return chain_node (kind, { scan (cap) }, shares_the_scan (cap));
  }

  plan_node join (uint16_t cap)
  {
    out_shape out = shares_the_scan (cap);
    out.cols.push_back (ROWSET_COL_DESC { DB_TYPE_BIGINT, 0, 0, 0, 0 });
    out.cols.push_back (ROWSET_COL_DESC { DB_TYPE_VARCHAR, 0, 0, 0, 0 });
    out.arena_bytes = 4096;
    return chain_node (JOIN, { filter (cap),
			       chain_node (TABLE, { chain_node (INDEX, {}, out_of ({ DB_TYPE_BIGINT }, 1)) },
					   out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR }, 1, 64))
			     }, out);
  }

  std::string string_at (const ROWSET *rs, uint32_t col, uint32_t row)
  {
    const ROWSET_SLICE *slice = rowset_slice (rs->cols[col], row);
    return std::string (slice->ptr, slice->len);
  }

  // every column of the outer row r at row of rs
  void expect_outer (ROWSET *rs, uint32_t row, int r)
  {
    DB_VALUE json;
    EXPECT_EQ (*static_cast<const int64_t *> (rowset_fixed (rs->cols[0], row)), a_of (r)) << r;
    EXPECT_EQ (*static_cast<const int64_t *> (rowset_fixed (rs->cols[1], row)), b_of (r)) << r;
    EXPECT_EQ (string_at (rs, 2, row), s_of (r));
    ASSERT_EQ (rowset_get_dbval (rs, 3, row, &json), NO_ERROR);
    char *text = db_get_json_raw_body (&json);
    EXPECT_EQ (std::string (text), j_of (r));
    db_private_free (nullptr, text);
  }

  class Chain : public ::testing::Test
  {
    protected:
      void SetUp () override
      {
	const std::vector<col_def> cols =
	{
	  {
	    &tp_Bigint_domain, [] (int r, DB_VALUE *v)
	    {
	      db_make_bigint (v, a_of (r));
	    }
	  },
	  {
	    &tp_Bigint_domain, [] (int r, DB_VALUE *v)
	    {
	      db_make_bigint (v, b_of (r));
	    }
	  },
	  {
	    tp_domain_resolve_default (DB_TYPE_VARCHAR), [] (int r, DB_VALUE *v)
	    {
	      static std::string s;
	      s = s_of (r);
	      db_make_varchar (v, DB_MAX_VARCHAR_PRECISION, s.c_str (), (int) s.size (), LANG_SYS_CODESET,
			       LANG_SYS_COLLATION);
	    }
	  },
	  {
	    tp_domain_resolve_default (DB_TYPE_JSON), [] (int r, DB_VALUE *v)
	    {
	      const std::string s = j_of (r);
	      ASSERT_EQ (db_json_val_from_str (s.c_str (), (int) s.size (), v), NO_ERROR);
	    }
	  }
	};
	m_tuples = std::make_unique<tuple_set> (cols, ROWS, [] (int, int)
	{
	  return false;
	});
	tuples = m_tuples.get ();
	for (ROW_SOURCE_TYPE type :
	     {
		     RS_MOCK_VALUES, RS_MOCK_CAPTURE
	     })
	  {
	    exec_test_set_rs_vtable (type, &chain_vtable);
	    exec_test_set_rs_size (type, sizeof (chain_state), sizeof (chain_spec));
	  }
	exec_test_set_rs_passes_rows (RS_MOCK_CAPTURE, true);
	memset (&counted, 0, sizeof (counted));
	er_clear ();
      }

      void make (const plan_node &root)
      {
	m_plan = build_plan (root);
	ASSERT_EQ (m_plan.validate (), NO_ERROR) << er_msg ();
	ASSERT_EQ (qexec_ctx_init (thread_get_thread_entry_info (), 0, m_plan.head (), nullptr, &m_ctx), NO_ERROR);
      }

      void TearDown () override
      {
	if (m_ctx != nullptr)
	  {
	    qexec_ctx_destroy (thread_get_thread_entry_info (), m_ctx);
	  }
      }

      // reads the root to its end; row (rs, i) sees each active row
      void read_all (const std::function<void (ROWSET *, uint32_t)> &row)
      {
	THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
	ROW_SOURCE_STATE *root = m_ctx->root;
	RS_STATUS status;

	ASSERT_EQ (qexec_rs_open (thread_p, m_ctx, root), NO_ERROR);
	do
	  {
	    status = qexec_rs_next (thread_p, m_ctx, root, root->out->cap);
	    ASSERT_NE (status, RS_ERROR) << er_msg ();
	    for (uint32_t i = 0; i < root->out->cnt; i++)
	      {
		if (rowset_row_active (root->out, i))
		  {
		    row (root->out, i);
		  }
	      }
	  }
	while (status == RS_MORE);
      }

      std::unique_ptr<tuple_set> m_tuples;
      plan_blob m_plan;
      QUERY_EXEC_CTX *m_ctx = nullptr;
  };

  using ChainDebug = Chain;
}

TEST_F (Chain, AFilterReadsADeferredColumnForAllThatPass)
{
  const uint16_t caps[] = { 1, 7, 64, ROWSET_DEFAULT_CAP, ROWSET_MAX_CAP };

  for (uint16_t cap : caps)
    {
      make (filter (cap));
      int r = -1;
      read_all ([&] (ROWSET *rs, uint32_t row)
      {
	// b was decoded for a part of the condition; its reader above gets it for the rows a = 1 let through too
	for (uint32_t c = 0; c < 4; c++)
	  {
	    ASSERT_EQ (rowset_materialize_col (rs, c), NO_ERROR);
	  }
	do
	  {
	    r++;
	  }
	while (!passes (r));
	expect_outer (rs, row, r);
      });
      do
	{
	  r++;
	}
      while (r < ROWS && !passes (r));
      EXPECT_EQ (r, ROWS) << "cap " << cap;
      qexec_ctx_destroy (thread_get_thread_entry_info (), m_ctx);
      m_ctx = nullptr;
    }
}

TEST_F (Chain, AViewSharesColumnsAtOtherPositions)
{
  out_shape out;
  out.cols = { shared (DB_TYPE_JSON, 0, 3), shared (DB_TYPE_BIGINT, 0, 0) };
  out.cap = 64;
  make (chain_node (VIEW, { filter (64) }, out));

  uint64_t passed = 0;
  for (int r = 0; r < ROWS; r++)
    {
      passed += passes (r);
    }
  exec_test_reset_counts ();
  int r = -1;
  read_all ([&] (ROWSET *rs, uint32_t row)
  {
    DB_VALUE json;
    ASSERT_EQ (rowset_materialize_col (rs, 0), NO_ERROR);
    do
      {
	r++;
      }
    while (!passes (r));
    EXPECT_EQ (*static_cast<const int64_t *> (rowset_fixed (rs->cols[1], row)), a_of (r));
    ASSERT_EQ (rowset_get_dbval (rs, 0, row, &json), NO_ERROR);
    ASSERT_FALSE (DB_IS_NULL (&json)) << r;
    char *text = db_get_json_raw_body (&json);
    EXPECT_EQ (std::string (text), j_of (r));
    db_private_free (nullptr, text);
  });
  // a and b of every row, s and j of the rows that passed
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 2 * ROWS + 2 * passed);
}

TEST_F (Chain, AJoinSharesTheOuterBatch)
{
  const uint16_t caps[] = { 1, 7, 64, ROWSET_DEFAULT_CAP, ROWSET_MAX_CAP };
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();

  for (uint16_t cap : caps)
    {
      make (join (cap));
      ROWSET *out = m_ctx->root->out, *filter_out = m_ctx->root->first_child->out;
      ROWSET *scan_out = m_ctx->root->first_child->first_child->out;
      for (uint32_t c = 0; c < 4; c++)
	{
	  EXPECT_EQ (out->cols[c], scan_out->cols[c]) << "a shared column is the owner's";
	  EXPECT_EQ (filter_out->cols[c], scan_out->cols[c]);
	  EXPECT_EQ (out->cols[c]->owner, scan_out);
	}
      EXPECT_EQ (out->cols[4]->owner, out);

      for (int execution = 0; execution < 2; execution++)
	{
	  int r = -1;
	  qexec_ctx_reuse_reset (thread_p, 0, m_ctx);
	  read_all ([&] (ROWSET *rs, uint32_t row)
	  {
	    ASSERT_EQ (rowset_materialize_col (rs, 3), NO_ERROR);
	    do
	      {
		r++;
	      }
	    while (!passes (r) || !matches (b_of (r)));
	    expect_outer (rs, row, r);
	    EXPECT_EQ (*static_cast<const int64_t *> (rowset_fixed (rs->cols[4], row)), v_of (b_of (r)));
	    EXPECT_EQ (string_at (rs, 5, row), w_of (b_of (r)));
	  });
	  do
	    {
	      r++;
	    }
	  while (r < ROWS && (!passes (r) || !matches (b_of (r))));
	  EXPECT_EQ (r, ROWS) << "cap " << cap;
	  ASSERT_EQ (qexec_ctx_release (thread_p, m_ctx), NO_ERROR);
	}
      qexec_ctx_destroy (thread_p, m_ctx);
      m_ctx = nullptr;
    }
}

TEST_F (Chain, OnlyTheOwnerClearsItsColumns)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  make (join (16));
  ROWSET *out = m_ctx->root->out;

  ASSERT_EQ (qexec_rs_open (thread_p, m_ctx, m_ctx->root), NO_ERROR);
  ASSERT_EQ (qexec_rs_next (thread_p, m_ctx, m_ctx->root, 16), RS_MORE);
  ASSERT_EQ (rowset_materialize_col (out, 3), NO_ERROR);
  uint32_t row = 0;
  while (!rowset_row_active (out, row))
    {
      row++;
    }
  // the join has values of its own beside the scan's JSON; the documents are the scan's
  const ROWSET_SLICE document = *rowset_slice (out->cols[3], row);
  const std::string bytes (document.ptr, document.len);
  rowset_reset (out);
  EXPECT_EQ (out->cnt, 0u);
  EXPECT_GT (out->cols[3]->owner->cnt, 0u);
  EXPECT_EQ (bytes, std::string (document.ptr, document.len));
  rowset_reset (out->cols[3]->owner);
  EXPECT_EQ (out->cols[3]->owner->cnt, 0u);
}

TEST_F (Chain, OneInnerRowTakesTwoOpensAndTwoCalls)
{
  uint64_t outer_rows = 0, joined = 0;
  for (int r = 0; r < ROWS; r++)
    {
      outer_rows += passes (r);
      joined += passes (r) && matches (b_of (r));
    }

  make (join (ROWSET_DEFAULT_CAP));
  read_all ([] (ROWSET *, uint32_t) {});
  EXPECT_EQ (counted.outer_rows, outer_rows);
  EXPECT_EQ (counted.opens, 2 * outer_rows) << "the table and its index";
  EXPECT_EQ (counted.nexts, 2 * outer_rows);
  EXPECT_EQ (counted.closes, 0u) << "none between two outer rows";
  EXPECT_EQ (counted.copies, 2 * joined) << "the two inner values; no outer value";
  ASSERT_EQ (qexec_ctx_release (thread_get_thread_entry_info (), m_ctx), NO_ERROR);
  EXPECT_EQ (counted.closes, 2u);
}

TEST_F (Chain, AnInnerSideOfManyRowsIsSharedToo)
{
  out_shape out;
  out.cols = { ROWSET_COL_DESC { DB_TYPE_BIGINT, RCOL_FLAG_CONST, 0, 0, 0 }, shared (DB_TYPE_BIGINT, 1, 0),
	       shared (DB_TYPE_VARCHAR, 1, 1)
	     };
  out.cap = 2;
  make (chain_node (JOIN_MANY, { filter (64),
				 chain_node (MANY, {}, out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR }, 2, 64))
			       }, out));
  EXPECT_EQ (m_ctx->root->out->cols[1], m_ctx->root->first_child->next_sibling->out->cols[0]);

  int r = -1, inner = MANY_ROWS - 1;
  read_all ([&] (ROWSET *rs, uint32_t row)
  {
    if (++inner == MANY_ROWS)
      {
	inner = 0;
	do
	  {
	    r++;
	  }
	while (!passes (r) || !matches (b_of (r)));
      }
    EXPECT_EQ (*static_cast<const int64_t *> (rowset_fixed (rs->cols[0], row)), a_of (r));
    EXPECT_EQ (*static_cast<const int64_t *> (rowset_fixed (rs->cols[1], row)), v_of (b_of (r)) + inner);
    EXPECT_EQ (string_at (rs, 2, row), w_of (b_of (r) + inner));
  });
  EXPECT_EQ (inner, MANY_ROWS - 1);
  do
    {
      r++;
    }
  while (r < ROWS && (!passes (r) || !matches (b_of (r))));
  EXPECT_EQ (r, ROWS);
}

TEST_F (Chain, WhoStartsAnExecutionMayHoldAPage)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  int rows = 0;

  make (filter (64));
  PAGE_PTR page = fix_a_page (thread_p);
  qexec_ctx_enter (thread_p, m_ctx);
  read_all ([&] (ROWSET *, uint32_t)
  {
    rows++;
  });
  EXPECT_EQ (qexec_rs_close_pass (thread_p, m_ctx, m_ctx->root), NO_ERROR);
  qexec_ctx_leave (thread_p, m_ctx);
  pgbuf_unfix (thread_p, page);
  EXPECT_GT (rows, 0);
}

#if !defined (NDEBUG)
TEST_F (ChainDebug, AColumnDecodedForSomeOfTheRowsIsNotRead)
{
  make (filter (64, FILTER_TOO_EARLY));
  const auto read = [this]
  {
    const rlimit no_core = { 0, 0 };
    (void) setrlimit (RLIMIT_CORE, &no_core);
    read_all ([] (ROWSET *rs, uint32_t)
    {
      (void) rowset_materialize_col (rs, 1);
    });
  };
  EXPECT_DEATH (read (), "ru_is_expanded_for");
}

TEST_F (ChainDebug, ANodeThatKeepsAPageFixedIsStopped)
{
  make (chain_node (KEEPS_PAGE, {}, out_of ({ DB_TYPE_BIGINT }, 1)));
  const auto read = [this]
  {
    const rlimit no_core = { 0, 0 };
    (void) setrlimit (RLIMIT_CORE, &no_core);
    read_all ([] (ROWSET *, uint32_t) {});
  };
  EXPECT_DEATH (read (), "pgbuf_get_hold_count");
}

TEST_F (ChainDebug, ANodeThatHoldsAPageWhileItCallsItsChildIsStopped)
{
  for (const chain_kind kind :
       {
	       HOLDS_AT_OPEN, HOLDS_AT_NEXT, HOLDS_AT_CLOSE
       })
    {
      SCOPED_TRACE (kind);
      make (filter (64, kind));
      const auto run = [this]
      {
	const rlimit no_core = { 0, 0 };
	(void) setrlimit (RLIMIT_CORE, &no_core);
	read_all ([] (ROWSET *, uint32_t) {});
	(void) qexec_rs_close_pass (thread_get_thread_entry_info (), m_ctx, m_ctx->root);
      };
      EXPECT_DEATH (run (), "pgbuf_get_hold_count");
      qexec_ctx_destroy (thread_get_thread_entry_info (), m_ctx);
      m_ctx = nullptr;
    }
}
#else
TEST_F (ChainDebug, OnlyADebugBuildChecks)
{
}
#endif

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv);
  return RUN_ALL_TESTS ();
}
