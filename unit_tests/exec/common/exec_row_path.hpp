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
 * exec_row_path.hpp - what the row path makes of a statement's condition and select list for given rows
 *
 * row_path compiles "SELECT <list> FROM <table> [WHERE <condition>]" and unpacks the XASL stream as the server does.
 * It then evaluates the condition (eval_pred ()) and the select list (fetch_peek_dbval ()) over the rows of the test: row
 * by row, in a row the condition first and the list in its order, and the first error ends it. The columns are read from
 * the row and not from the table, so the table stays empty and the statement itself raises nothing.
 */

#ifndef _EXEC_ROW_PATH_HPP_
#define _EXEC_ROW_PATH_HPP_

#include "gtest/gtest.h"

#include <algorithm>
#include <string>
#include <vector>

#include "exec_diff.hpp"
#include "exec_plan_capture.hpp"

#include "fetch.h"
#include "query_evaluator.h"
#include "query_executor.h"
#include "regu_var.hpp"
#include "stream_to_xasl.h"
#include "system_parameter.h"
#include "thread_manager.hpp"
#include "xasl.h"
#include "xasl_predicate.hpp"
#include "xasl_unpack_info.hpp"

namespace exec_test
{
  using value_row = std::vector<DB_VALUE>;	// the values of the table's columns, in the order of its definition

  // the rows that a condition lets stay, as the qualification of a scan says it
  enum class staying { passed, failed, all };	// all: with what the condition gave, 1, 0 or NULL, instead of the select list

  // the rows that reached the parent, and the error that ended the statement after them
  struct row_outcome
  {
    std::vector<size_t> rows;
    std::vector<std::vector<std::string>> values;	// values[i]: the select list for rows[i]
    int error = NO_ERROR;
    size_t error_row = 0;
    std::string message;
  };

  inline bool operator== (const row_outcome &a, const row_outcome &b)
  {
    return a.rows == b.rows && a.values == b.values && a.error == b.error && a.message == b.message
	   && (a.error == NO_ERROR || a.error_row == b.error_row);
  }

  // a NULL has no type of its own in a rowset: its column has it. The sign of a NaN depends on which operand of an
  // addition the C compiler puts first
  inline std::string item_text (const DB_VALUE *value)
  {
    const std::string text = DB_IS_NULL (value) ? "NULL" : value_text (value);
    const std::string::size_type at = text.find ("-nan");
    return at == std::string::npos ? text : text.substr (0, at) + text.substr (at + 1);
  }

  class row_path
  {
    public:
      // no literal becomes a bind value: the statement is compiled with the plan cache off
      row_path (const std::string &table, const std::string &sql)
      {
	for (DB_ATTRIBUTE *attr = db_get_attributes (db_find_class (table.c_str ())); attr != nullptr;
	     attr = db_attribute_next (attr))
	  {
	    m_attr_ids.push_back (db_attribute_id (attr));
	  }
	const int entries = prm_get_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES);
	prm_set_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES, 0);
	capture (sql);
	prm_set_integer_value (PRM_ID_XASL_CACHE_MAX_ENTRIES, entries);
	if (!m_stream.empty ())
	  {
	    unpack ();
	  }
      }
      ~row_path ()
      {
	for (DB_VALUE &value : m_row)
	  {
	    db_make_null (&value);	// the caller's; the tree would free a collection
	  }
	if (m_xasl != nullptr)
	  {
	    (void) qexec_clear_xasl (m_thread, m_xasl, true, false);
	  }
	if (m_unpack != nullptr)
	  {
	    free_xasl_unpack_info (m_thread, m_unpack);
	  }
      }
      row_path (const row_path &) = delete;
      row_path &operator= (const row_path &) = delete;

      bool ok () const
      {
	return m_xasl != nullptr && m_bound;
      }

      // the compiler found that no row can pass: there is no plan
      bool folded () const
      {
	return m_folded;
      }

      // the condition, which reads the row in row_values (), for a test that evaluates it another way
      PRED_EXPR *where () const
      {
	return m_where;
      }
      std::vector<REGU_VARIABLE *> select_list () const
      {
	std::vector<REGU_VARIABLE *> items;
	for (regu_variable_list_node *item = m_xasl->outptr_list->valptrp; item != nullptr; item = item->next)
	  {
	    items.push_back (&item->value);
	  }
	return items;
      }
      DB_VALUE *row_values ()
      {
	return m_row.data ();
      }

      // what RAND () and DRAND () give in the execution
      void set_constants (long lrand, double drand)
      {
	m_vd.lrand = lrand;
	m_vd.drand = drand;
      }

      // the values of an EXECUTE; they stay the caller's
      void set_binds (std::vector<DB_VALUE> &binds)
      {
	m_vd.dbval_ptr = binds.data ();
	m_vd.dbval_cnt = (int) binds.size ();
      }
      const val_descr &descr () const
      {
	return m_vd;
      }

      // most (0: all): the rows a LIMIT takes. A seeded random call goes on where the run before it ended
      row_outcome run (const std::vector<value_row> &rows, size_t most = 0, staying stay = staying::passed)
      {
	row_outcome out;
	// an execution begins without them; the object of a pattern that did not compile would be taken for a good one (CBRD-29449)
	for (RLIKE_EVAL_TERM *term : m_rlikes)
	  {
	    delete term->compiled_regex;
	    term->compiled_regex = nullptr;
	  }
	for (function_node *func : m_funcs)
	  {
	    if (func->tmp_obj != nullptr)
	      {
		delete func->tmp_obj->compiled_regex;
		func->tmp_obj->compiled_regex = nullptr;
	      }
	  }
	for (size_t r = 0; r < rows.size () && (most == 0 || out.rows.size () < most); r++)
	  {
	    EXPECT_EQ (rows[r].size (), m_row.size ());
	    std::copy (rows[r].begin (), rows[r].end (), m_row.begin ());	// the values stay the caller's
	    er_clear ();
	    const DB_LOGICAL passed = m_where != nullptr ? eval_pred (m_thread, m_where, &m_vd, nullptr) : V_TRUE;
	    if (passed == V_ERROR)
	      {
		return failed (out, r);
	      }
	    if (stay == staying::all)
	      {
		out.rows.push_back (r);
		out.values.push_back ({ passed == V_UNKNOWN ? "NULL" : verdict_text (passed) });
		continue;
	      }
	    if (stay == staying::failed)
	      {
		if (passed == V_FALSE)
		  {
		    out.rows.push_back (r);
		    out.values.emplace_back ();
		  }
		continue;
	      }
	    if (passed != V_TRUE)
	      {
		continue;
	      }
	    std::vector<std::string> texts;
	    for (regu_variable_list_node *item = m_xasl->outptr_list->valptrp; item != nullptr; item = item->next)
	      {
		DB_VALUE *value = nullptr;
		if (fetch_peek_dbval (m_thread, &item->value, &m_vd, nullptr, nullptr, nullptr, &value) != NO_ERROR)
		  {
		    return failed (out, r);
		  }
		texts.push_back (item_text (value));
	      }
	    out.rows.push_back (r);
	    out.values.push_back (texts);
	  }
	return out;
      }

    private:
      static std::string verdict_text (DB_LOGICAL verdict)
      {
	DB_VALUE value;
	db_make_int (&value, verdict == V_TRUE ? 1 : 0);
	return item_text (&value);
      }

      static row_outcome &failed (row_outcome &out, size_t row)
      {
	out.error = er_errid ();
	out.error_row = row;
	out.message = er_msg ();
	er_clear ();
	return out;
      }

      void capture (const std::string &sql)
      {
	SCOPED_TRACE (sql);
	EXPECT_EQ (run_sql (ARM_ROW_SOURCE_EXECUTOR).error, NO_ERROR);
	{
	  plan_capture plans;
	  EXPECT_EQ (run_sql (sql.c_str ()).error, NO_ERROR) << er_msg ();
	  m_folded = plans.plans ().empty ();
	  if (!m_folded)
	    {
	      m_stream = plans.plans ().back ().stream ();
	    }
	}
	EXPECT_EQ (run_sql (ARM_LEGACY_EXECUTOR).error, NO_ERROR);
      }

      void unpack ()
      {
	XASL_UNPACK_INFO *const outer = m_thread->xasl_unpack_info_ptr;
	const int inhibit = pr_Inhibit_oid_promotion;
	pr_Inhibit_oid_promotion = 1;	// as on the server: an object is its OID
	const int error = stx_map_stream_to_xasl (m_thread, &m_xasl, false, m_stream.data (), (int) m_stream.size (),
			  &m_unpack);
	pr_Inhibit_oid_promotion = inhibit;
	m_thread->xasl_unpack_info_ptr = outer;
	EXPECT_EQ (error, NO_ERROR) << er_msg ();
	if (error != NO_ERROR || m_xasl->spec_list == nullptr || m_xasl->spec_list->next != nullptr)
	  {
	    ADD_FAILURE () << "not a scan of one table";
	    m_xasl = nullptr;
	    return;
	  }
	ACCESS_SPEC_TYPE *spec = m_xasl->spec_list;
	m_where = spec->where_pred;
	// the slots of the select list: where the scan puts each attribute
	take_slots (spec->s.cls_node.cls_regu_list_pred);
	take_slots (spec->s.cls_node.cls_regu_list_rest);
	m_row.resize (m_attr_ids.size ());	// the tree points at the values: they never move again
	if (m_where != nullptr)
	  {
	    bind (m_where);
	  }
	for (regu_variable_list_node *item = m_xasl->outptr_list->valptrp; item != nullptr; item = item->next)
	  {
	    bind (&item->value);
	  }
      }

      void take_slots (regu_variable_list_node *list)
      {
	for (; list != nullptr; list = list->next)
	  {
	    if (list->value.type == TYPE_ATTR_ID)
	      {
		m_slots.push_back ({ list->value.vfetch_to, list->value.value.attr_descr.id });
	      }
	  }
      }

      void to_row (REGU_VARIABLE *regu, int attr_id)
      {
	const auto at = std::find (m_attr_ids.begin (), m_attr_ids.end (), attr_id);
	ASSERT_NE (at, m_attr_ids.end ());
	regu->type = TYPE_CONSTANT;
	regu->value.dbvalptr = m_row.data () + (at - m_attr_ids.begin ());
	REGU_VARIABLE_CLEAR_FLAG (regu, REGU_VARIABLE_FAST_PEEK);
      }

      void bind (REGU_VARIABLE *regu)
      {
	if (regu == nullptr)
	  {
	    return;
	  }
	switch (regu->type)
	  {
	  case TYPE_ATTR_ID:
	    to_row (regu, regu->value.attr_descr.id);
	    break;
	  case TYPE_CONSTANT:
	    if (regu->value.dbvalptr >= m_row.data () && regu->value.dbvalptr < m_row.data () + m_row.size ())
	      {
		return;	// two expressions share the leaf
	      }
	    for (const auto &slot : m_slots)
	      {
		if (slot.first == regu->value.dbvalptr)
		  {
		    to_row (regu, slot.second);
		    return;
		  }
	      }
	    m_bound = false;
	    ADD_FAILURE () << "a value that is no column, of " << domain_text (regu->domain) << ", flags " << regu->flags;
	    break;
	  case TYPE_INARITH:
	  case TYPE_OUTARITH:
	    bind (regu->value.arithptr->leftptr);
	    bind (regu->value.arithptr->rightptr);
	    bind (regu->value.arithptr->thirdptr);
	    if (regu->value.arithptr->pred != nullptr)
	      {
		bind (regu->value.arithptr->pred);
	      }
	    break;
	  case TYPE_FUNC:
	    m_funcs.push_back (regu->value.funcp);
	    for (regu_variable_list_node *operand = regu->value.funcp->operand; operand != nullptr; operand = operand->next)
	      {
		bind (&operand->value);
	      }
	    break;
	  case TYPE_DBVAL:
	  case TYPE_POS_VALUE:
	    break;
	  default:
	    ADD_FAILURE () << "a node this test does not read: " << (int) regu->type;
	    break;
	  }
      }

      void bind (EVAL_TERM &term)
      {
	switch (term.et_type)
	  {
	  case T_COMP_EVAL_TERM:
	    bind (term.et.et_comp.lhs);
	    bind (term.et.et_comp.rhs);
	    break;
	  case T_ALSM_EVAL_TERM:
	    bind (term.et.et_alsm.elem);
	    bind (term.et.et_alsm.elemset);
	    break;
	  case T_LIKE_EVAL_TERM:
	    bind (term.et.et_like.src);
	    bind (term.et.et_like.pattern);
	    bind (term.et.et_like.esc_char);
	    break;
	  case T_RLIKE_EVAL_TERM:
	    m_rlikes.push_back (&term.et.et_rlike);
	    bind (term.et.et_rlike.src);
	    bind (term.et.et_rlike.pattern);
	    bind (term.et.et_rlike.case_sensitive);
	    break;
	  }
      }

      void bind (PRED_EXPR *pr)
      {
	switch (pr->type)
	  {
	  case T_PRED:
	    bind (pr->pe.m_pred.lhs);
	    bind (pr->pe.m_pred.rhs);
	    break;
	  case T_NOT_TERM:
	    bind (pr->pe.m_not_term);
	    break;
	  case T_EVAL_TERM:
	    bind (pr->pe.m_eval_term);
	    break;
	  default:
	    ADD_FAILURE () << "a condition this test does not read";
	    break;
	  }
      }

      THREAD_ENTRY *m_thread = thread_get_thread_entry_info ();
      std::vector<char> m_stream;
      XASL_NODE *m_xasl = nullptr;
      XASL_UNPACK_INFO *m_unpack = nullptr;
      PRED_EXPR *m_where = nullptr;
      bool m_folded = false;
      bool m_bound = true;		// every leaf is read from the row
      std::vector<RLIKE_EVAL_TERM *> m_rlikes;
      std::vector<function_node *> m_funcs;
      std::vector<int> m_attr_ids;	// in the order of the table's definition
      std::vector<std::pair<const DB_VALUE *, int>> m_slots;	// where the scan puts a column, and its attribute id
      value_row m_row;
      val_descr m_vd = val_descr ();
  };
}

#endif /* _EXEC_ROW_PATH_HPP_ */
