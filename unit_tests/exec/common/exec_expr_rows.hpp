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
 * exec_expr_rows.hpp - an operator that evaluates a program of expressions (rowset_expr.h) over the rows of a test
 *
 * expr_rows makes a plan of one leaf, RS_MOCK_VALUES, from the trees of a row_path. The leaf puts the rows of the test into
 * its rowset, batch by batch, runs the program as rowset_expr.h tells an operator to, and run () collects what its parent
 * sees: the same row_outcome row_path::run () gives.
 *
 * The rowset has the columns of the table, the number of the row, then a column for each expression of the select list.
 */

#ifndef _EXEC_EXPR_ROWS_HPP_
#define _EXEC_EXPR_ROWS_HPP_

#include "gtest/gtest.h"

#include <algorithm>
#include <functional>
#include <string>
#include <vector>

#include "exec_plan_builder.hpp"
#include "exec_row_path.hpp"

#include "rowset_expr.h"
#include "rowset_expr_compile.h"
#include "xasl_plan_link.h"

namespace exec_test
{
  // the value into the cell of a row; a string and a value of the heap stay the caller's
  inline void put_cell (ROWSET_COL *col, uint32_t row, const DB_VALUE &value)
  {
    const uint64_t bit = (uint64_t) 1 << (row % 64);
    if (DB_IS_NULL (&value))
      {
	col->null_bits[row / 64] |= bit;
	return;
      }
    col->null_bits[row / 64] &= ~bit;
    switch (col->fmt)
      {
      case RCOL_FMT_FIXED:
	if (col->type_id == DB_TYPE_ENUMERATION)
	  {
	    ((unsigned short *) col->data)[row] = db_get_enum_short (&value);
	    break;
	  }
	std::memcpy ((char *) col->data + (size_t) row * col->elem_size, &value.data, col->elem_size);
	break;
      case RCOL_FMT_SLICE:
	if (!TP_IS_CHAR_TYPE (col->type_id))
	  {
	    const uint32_t size = rowset_packed_size (&value);
	    char *const bytes = (char *) rowset_arena_alloc (&col->owner->arena, size);
	    EXPECT_EQ (rowset_pack_dbval (&value, bytes, size, (ROWSET_SLICE *) col->data + row), NO_ERROR);
	    break;
	  }
	((ROWSET_SLICE *) col->data)[row] = ROWSET_SLICE { db_get_string (&value) != nullptr ? db_get_string (&value) : "",
							   (uint32_t) db_get_string_size (&value), 0
							 };
	break;
      default:
	((DB_VALUE *) col->data)[row] = value;
	((DB_VALUE *) col->data)[row].need_clear = false;
	break;
      }
  }

  // the rows the leaf reads and what it did; there is one leaf at a time
  struct expr_feed
  {
    const std::vector<value_row> *rows = nullptr;
    const std::vector<bool> *active = nullptr;	// rows that another condition dropped before; nullptr: none
    std::vector<TP_DOMAIN *> domains;
    size_t next = 0;
    uint32_t runs = 0;		// of the program
    std::function<void ()> after_batch;	// what another part of the statement does then
  };
  inline expr_feed feed;

  struct expr_rows_state
  {
    ROW_SOURCE_STATE base;
    ROWSET_EXPR_STATE *x;
  };

  inline int expr_rows_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    expr_rows_state *s = reinterpret_cast<expr_rows_state *> (state);
    s->x = ctx->exprs[*static_cast<const uint32_t *> (qexec_rs_spec (ctx, state))];
    feed.next = 0;
    return rowset_expr_open (thread_p, ctx, s->x);
  }

  inline RS_STATUS expr_rows_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    ROWSET_EXPR_STATE *x = reinterpret_cast<expr_rows_state *> (state)->x;
    ROWSET *out = state->out;
    const size_t columns = feed.domains.size ();
    RS_STATUS status;

    if (rowset_expr_has_error (x))
      {
	rowset_reset (out);
	return rowset_expr_raise (x);
      }
    max_rows = std::min<uint32_t> (rowset_expr_max_rows (x, max_rows), out->cap);
    do
      {
	rowset_reset (out);
	for (; out->cnt < max_rows && feed.next < feed.rows->size (); feed.next++, out->cnt++)
	  {
	    for (size_t c = 0; c < columns; c++)
	      {
		out->cols[c]->domain = feed.domains[c];
		put_cell (out->cols[c], out->cnt, (*feed.rows)[feed.next][c]);
	      }
	    ((int *) out->cols[columns]->data)[out->cnt] = (int) feed.next;
	    out->cols[columns]->null_bits[out->cnt / 64] &= ~ ((uint64_t) 1 << (out->cnt % 64));
	  }
	rowset_mask_fill (out);
	for (uint32_t r = 0; feed.active != nullptr && r < out->cnt; r++)
	  {
	    if (! (*feed.active)[feed.next - out->cnt + r])
	      {
		out->mask.active_bits[r / 64] &= ~ ((uint64_t) 1 << (r % 64));
		out->mask.active_cnt--;
	      }
	  }
	status = feed.next < feed.rows->size () ? RS_MORE : RS_EOF;
	feed.runs++;
	if (rowset_expr_run (thread_p, x) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	status = rowset_expr_status (x, status);
      }
    while (status == RS_MORE && out->mask.active_cnt == 0);
    return status;
  }

  inline int expr_rows_close_pass (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *)
  {
    return NO_ERROR;
  }

  static const ROW_SOURCE_VTABLE expr_rows_vtable =
  {
    expr_rows_open, expr_rows_next, expr_rows_close_pass, qexec_rs_release_nothing, &qexec_No_trace
  };

  class expr_rows
  {
    public:
      // with_list false: the condition alone
      expr_rows (row_path &path, const std::string &table, uint16_t cap, bool with_list = true, bool session_is_fixed = false,
		 staying stay = staying::passed)
	: m_path (path), m_with_list (with_list
				      && stay == staying::passed), m_session_is_fixed (session_is_fixed), m_stay (stay)
      {
	for (DB_ATTRIBUTE *attr = db_get_attributes (db_find_class (table.c_str ())); attr != nullptr;
	     attr = db_attribute_next (attr))
	  {
	    // the value of an object is its OID
	    TP_DOMAIN *const domain = db_attribute_domain (attr);
	    m_domains.push_back (TP_DOMAIN_TYPE (domain) == DB_TYPE_OBJECT ? &tp_Oid_domain : domain);
	  }
	exec_test_set_rs_vtable (RS_MOCK_VALUES, &expr_rows_vtable);
	exec_test_set_rs_size (RS_MOCK_VALUES, sizeof (expr_rows_state), sizeof (uint64_t));
	make (cap);
      }
      ~expr_rows ()
      {
	if (m_ctx != nullptr)
	  {
	    qexec_ctx_destroy (m_thread, m_ctx);
	  }
	xasl_plan_unlink (m_linked);
	if (m_plan != nullptr)
	  {
	    db_private_free (nullptr, m_plan);
	  }
      }
      expr_rows (const expr_rows &) = delete;
      expr_rows &operator= (const expr_rows &) = delete;

      bool native () const
      {
	return m_native;
      }
      bool ok () const
      {
	return m_ctx != nullptr;
      }
      XASL_PLAN_BLOB *plan ()
      {
	return m_plan;
      }
      QUERY_EXEC_CTX *ctx ()
      {
	return m_ctx;
      }
      const ROWSET_EXPR_PROG *prog () const
      {
	return rowset_expr_prog (m_plan, 0);
      }
      ROWSET_EXPR_STATE *state ()
      {
	return m_ctx->exprs[0];
      }

      // one pass; most (0: all) ends it before its end, as a LIMIT does
      row_outcome run (const std::vector<value_row> &rows, const std::vector<bool> *active = nullptr, size_t most = 0)
      {
	row_outcome out;
	ROW_SOURCE_STATE *root = m_ctx->root;
	RS_STATUS status = RS_ERROR;

	feed.rows = &rows;
	feed.active = active;
	feed.domains = m_domains;
	er_clear ();
	m_ctx->dbvals = m_path.descr ().dbval_ptr;
	m_ctx->dbval_cnt = m_path.descr ().dbval_cnt;
	if (qexec_rs_open (m_thread, m_ctx, root) == NO_ERROR)
	  {
	    do
	      {
		status = qexec_rs_next (m_thread, m_ctx, root, root->out->cap);
		// a batch that reaches the parent has no error with it
		EXPECT_TRUE (status == RS_ERROR || er_errid () == NO_ERROR) << er_msg ();
		for (uint32_t r = 0; status != RS_ERROR && r < root->out->cnt; r++)
		  {
		    if (rowset_row_active (root->out, r))
		      {
			take (out, root->out, r);
		      }
		  }
		if (feed.after_batch)
		  {
		    feed.after_batch ();
		  }
	      }
	    while (status == RS_MORE && (most == 0 || out.rows.size () < most));
	  }
	if (status == RS_ERROR)
	  {
	    out.error = er_errid ();
	    out.message = er_msg ();
	    er_clear ();
	  }
	EXPECT_EQ (qexec_rs_close_pass (m_thread, m_ctx, root), NO_ERROR);
	return out;
      }

      const XASL_PLAN_BLOB *plan () const
      {
	return m_plan;
      }

      // the execution ends; the context stays for the next one
      void release ()
      {
	EXPECT_EQ (qexec_ctx_release (m_thread, m_ctx), NO_ERROR);
	qexec_ctx_reuse_reset (m_thread, 0, m_ctx);
      }

    private:
      void take (row_outcome &out, ROWSET *rs, uint32_t row)
      {
	const size_t columns = m_domains.size ();
	std::vector<std::string> texts;
	out.rows.push_back ((size_t) ((const int *) rs->cols[columns]->data)[row]);
	for (size_t c = columns + 1; c < rs->col_cnt; c++)
	  {
	    DB_VALUE value;
	    EXPECT_EQ (rowset_get_dbval (rs, (uint32_t) c, row, &value), NO_ERROR);
	    texts.push_back (item_text (&value));
	    if (value.need_clear)
	      {
		pr_clear_value (&value);
	      }
	  }
	out.values.push_back (texts);
      }

      static bool find_column (void *arg, const REGU_VARIABLE *leaf, ROWSET_EXPR_COLUMN *column)
      {
	expr_rows *self = static_cast<expr_rows *> (arg);
	const std::ptrdiff_t at = leaf->value.dbvalptr - self->m_path.row_values ();
	if (leaf->type != TYPE_CONSTANT || at < 0 || at >= (std::ptrdiff_t) self->m_domains.size ())
	  {
	    return false;
	  }
	column->col = (uint32_t) at;
	return true;
      }

      void make (uint16_t cap)
      {
	std::vector<int> types;
	std::vector<REGU_VARIABLE *> values;
	std::vector<uint32_t> value_cols;
	for (const TP_DOMAIN *domain : m_domains)
	  {
	    types.push_back (TP_DOMAIN_TYPE (domain));
	  }
	types.push_back (DB_TYPE_INTEGER);
	for (REGU_VARIABLE *item : m_with_list ? m_path.select_list () : std::vector<REGU_VARIABLE *> ())
	  {
	    value_cols.push_back ((uint32_t) types.size ());
	    types.push_back (TP_DOMAIN_TYPE (item->domain));
	    values.push_back (item);
	  }
	if (m_stay == staying::all)
	  {
	    types.push_back (DB_TYPE_INTEGER);
	  }
	std::vector<uint64_t> desc = rowset_desc_words (out_of (types, cap));
	const ROWSET_DESC *rowset = reinterpret_cast<const ROWSET_DESC *> (desc.data ());
	const ROWSET_EXPR_SOURCE source = { m_path.where (), values.data (), value_cols.data (), (int) values.size (),
					    m_session_is_fixed, rowset, find_column, this,
					    m_stay == staying::passed ? REX_STAY_TRUE : m_stay == staying::failed ? REX_STAY_FALSE
					    : REX_STAY_ALL, (uint32_t) types.size () - 1
					  };
	XASL_BLOB_BUILDER builder;
	uint64_t spec = 0;
	uint32_t index = 0;

	xasl_blob_builder_init (&builder);
	EXPECT_EQ (rowset_expr_compile (&source, &builder, &m_native, &index), NO_ERROR) << er_msg ();
	if (!m_native)
	  {
	    xasl_blob_builder_clear (&builder);
	    return;
	  }
	std::memcpy (&spec, &index, sizeof (index));
	(void) xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_MOCK_VALUES, &spec, rowset);
	ASSERT_EQ (xasl_blob_builder_finish (&builder, nullptr, &m_plan), NO_ERROR) << er_msg ();
	ASSERT_EQ (xasl_plan_validate (m_plan, m_plan->total_bytes), NO_ERROR) << er_msg ();
	expect_dump (m_plan);
	ASSERT_EQ (xasl_plan_link (m_plan, &m_linked), NO_ERROR) << er_msg ();
	ASSERT_EQ (qexec_ctx_init (m_thread, 0, m_plan, m_linked, &m_ctx), NO_ERROR) << er_msg ();
      }

      THREAD_ENTRY *m_thread = thread_get_thread_entry_info ();
      row_path &m_path;
      bool m_with_list;
      bool m_session_is_fixed;
      staying m_stay;
      std::vector<TP_DOMAIN *> m_domains;
      bool m_native = false;
      XASL_PLAN_BLOB *m_plan = nullptr;
      XASL_PLAN_LINKED *m_linked = nullptr;
      QUERY_EXEC_CTX *m_ctx = nullptr;
  };
}

#endif /* _EXEC_EXPR_ROWS_HPP_ */
