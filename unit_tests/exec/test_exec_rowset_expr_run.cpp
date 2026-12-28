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
 * test_exec_rowset_expr_run.cpp - what a program of expressions does and does not do (CBRD-28933)
 *
 * ExprRun: which steps run and how often, which deferred values are decoded, the order of side effects, the life of
 * values and errors over batches, passes and executions, outer values, the limit of the recursion, an interrupt. The
 * programs are written by rowset_expr_emit.h or come from a statement.
 * ExprDamage: xasl_plan_validate () refuses a program that breaks a rule of rowset_expr_plan.h, and what it accepts of
 * programs with a changed byte runs without harm.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_expr_rows.hpp"
#include "exec_row_path.hpp"
#include "exec_server_env.hpp"
#include "exec_tuple_set.hpp"

#include <algorithm>
#include <cstring>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "dbtype.h"
#include "error_code.h"
#include "exec_test_hooks.h"
#include "log_impl.h"
#include "query_evaluator.h"
#include "set_object.h"
#include "rowset_expr_emit.h"

using namespace exec_test;

namespace
{
  TP_DOMAIN *const INT_D = &tp_Integer_domain;
  TP_DOMAIN *const DOUBLE_D = &tp_Double_domain;

  // the steps of a state are counted: the link is replaced by a copy whose functions count and call the real ones
  struct step_counts
  {
    explicit step_counts (ROWSET_EXPR_STATE *state) : x (state), old (state->link), link (*state->link)
    {
      s_real = old;
      s_counts.assign (x->step_cnt, 0);
      fns.assign (x->step_cnt, count);
      row_fns.assign (x->step_cnt, count_row);
      link.fns = fns.data ();
      link.row_fns = row_fns.data ();
      x->link = &link;
    }
    ~step_counts ()
    {
      x->link = old;
    }

    int of (ROWSET_EXPR_OP op) const
    {
      int sum = 0;
      for (uint32_t i = 0; i < x->step_cnt; i++)
	{
	  sum += x->steps[i].op == op ? s_counts[i] : 0;
	}
      return sum;
    }
    static int count (ROWSET_EXPR_STATE *x, const ROWSET_EXPR_STEP *step, const ROWSET_MASK *rows)
    {
      s_counts[step - x->steps]++;
      return s_real->fns[step - x->steps] (x, step, rows);
    }
    static int count_row (ROWSET_EXPR_STATE *x, const ROWSET_EXPR_STEP *step)
    {
      s_counts[step - x->steps]++;
      return s_real->row_fns[step - x->steps] (x, step);
    }

    ROWSET_EXPR_STATE *x;
    const ROWSET_EXPR_LINK *old;
    ROWSET_EXPR_LINK link;
    std::vector<ROWSET_EXPR_FN> fns;
    std::vector<ROWSET_EXPR_ROW_FN> row_fns;
    static inline const ROWSET_EXPR_LINK *s_real;
    static inline std::vector<int> s_counts;
  };

  int steps_of (const XASL_PLAN_BLOB *plan, ROWSET_EXPR_OP op)
  {
    const ROWSET_EXPR_PROG *prog = rowset_expr_prog (plan, 0);
    int cnt = 0;
    for (uint32_t i = 0; i < prog->step_cnt; i++)
      {
	cnt += rowset_expr_steps (plan, prog)[i].op == op;
      }
    return cnt;
  }

  // a program the test writes, for a node with the rowset of shape; it can read the rowsets of outers, which are nodes 1, 2,
  // ... beside it
  class emitted
  {
    public:
      emitted (const out_shape &shape, const std::function<void (ROWSET_EXPR_EMIT *)> &body,
	       const std::vector<out_shape> &outers = {})
      {
	exec_test_set_rs_vtable (RS_MOCK_VALUES, &expr_rows_vtable);
	exec_test_set_rs_size (RS_MOCK_VALUES, sizeof (expr_rows_state), sizeof (uint64_t));
	exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &expr_rows_vtable);
	exec_test_set_rs_size (RS_MOCK_CAPTURE, sizeof (expr_rows_state), 0);

	std::vector<uint64_t> desc = rowset_desc_words (shape);
	const ROWSET_DESC *rowset = reinterpret_cast<const ROWSET_DESC *> (desc.data ());
	XASL_BLOB_BUILDER builder;
	uint32_t parent = XASL_PLAN_NULL_OFF, index = 0;
	uint64_t spec = 0;

	xasl_blob_builder_init (&builder);
	if (!outers.empty ())
	  {
	    parent = xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_MOCK_CAPTURE, nullptr, nullptr);
	    for (const out_shape &outer : outers)
	      {
		std::vector<uint64_t> words = rowset_desc_words (outer);
		(void) xasl_blob_builder_node (&builder, parent, RS_MOCK_VALUES, &spec,
					       reinterpret_cast<const ROWSET_DESC *> (words.data ()));
	      }
	  }
	ROWSET_EXPR_EMIT *e = rowset_expr_emit_new (rowset);
	body (e);
	m_failed = rowset_expr_emit_failed (e);
	if (!m_failed)
	  {
	    EXPECT_EQ (rowset_expr_emit_write (e, &builder, &index), NO_ERROR);
	  }
	rowset_expr_emit_clear (e);
	if (m_failed)
	  {
	    xasl_blob_builder_clear (&builder);
	    return;
	  }
	std::memcpy (&spec, &index, sizeof (index));
	(void) xasl_blob_builder_node (&builder, parent, RS_MOCK_VALUES, &spec, rowset);
	EXPECT_EQ (xasl_blob_builder_finish (&builder, nullptr, &plan), NO_ERROR) << er_msg ();
	m_valid = xasl_plan_validate (plan, plan->total_bytes) == NO_ERROR;
	m_message = m_valid ? "" : er_msg ();
	er_clear ();
	if (m_valid)
	  {
	    EXPECT_EQ (xasl_plan_link (plan, &m_linked), NO_ERROR) << er_msg ();
	    EXPECT_EQ (qexec_ctx_init (thread_p, 0, plan, m_linked, &ctx), NO_ERROR) << er_msg ();
	    x = ctx->exprs[0];
	  }
      }
      ~emitted ()
      {
	if (ctx != nullptr)
	  {
	    qexec_ctx_destroy (thread_p, ctx);
	  }
	xasl_plan_unlink (m_linked);
	if (plan != nullptr)
	  {
	    db_private_free (nullptr, plan);
	  }
      }
      emitted (const emitted &) = delete;
      emitted &operator= (const emitted &) = delete;

      bool ok () const
      {
	return x != nullptr;
      }
      const std::string &refused () const
      {
	return m_message;
      }
      int open ()
      {
	return rowset_expr_open (thread_p, ctx, x);
      }
      // a batch of cnt rows; fill (row) puts them into the rowset
      void batch (uint32_t cnt, const std::function<void (uint32_t)> &fill)
      {
	rowset_reset (x->rs);
	for (uint32_t r = 0; r < cnt; r++)
	  {
	    fill (r);
	  }
	x->rs->cnt = (uint16_t) cnt;
	rowset_mask_fill (x->rs);
      }
      int run ()
      {
	return rowset_expr_run (thread_p, x);
      }
      void put (uint32_t col, uint32_t row, TP_DOMAIN *domain, const DB_VALUE &value)
      {
	x->rs->cols[col]->domain = domain;
	put_cell (x->rs->cols[col], row, value);
      }
      void put_int (uint32_t col, uint32_t row, int value)
      {
	DB_VALUE v;
	db_make_int (&v, value);
	put (col, row, INT_D, v);
      }
      std::vector<uint32_t> active () const
      {
	std::vector<uint32_t> rows;
	for (uint32_t r = 0; r < x->rs->cnt; r++)
	  {
	    if (rowset_row_active (x->rs, r))
	      {
		rows.push_back (r);
	      }
	  }
	return rows;
      }
      std::string text (uint32_t col, uint32_t row) const
      {
	DB_VALUE value;
	EXPECT_EQ (rowset_get_dbval (x->rs, col, row, &value), NO_ERROR);
	const std::string s = item_text (&value);
	pr_clear_value (&value);
	return s;
      }
      void bind (std::vector<DB_VALUE> &values)
      {
	ctx->dbvals = values.data ();
	ctx->dbval_cnt = (uint32_t) values.size ();
      }
      void release ()
      {
	EXPECT_EQ (qexec_ctx_release (thread_p, ctx), NO_ERROR);
	qexec_ctx_reuse_reset (thread_p, 0, ctx);
      }

      THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
      XASL_PLAN_BLOB *plan = nullptr;
      QUERY_EXEC_CTX *ctx = nullptr;
      ROWSET_EXPR_STATE *x = nullptr;

    private:
      XASL_PLAN_LINKED *m_linked = nullptr;
      bool m_failed = false, m_valid = false;
      std::string m_message;
  };

  DB_VALUE int_value (int i)
  {
    DB_VALUE v;
    db_make_int (&v, i);
    return v;
  }
  DB_VALUE string_value (const char *s)
  {
    DB_VALUE v;
    db_make_varchar (&v, 20, s, (int) std::strlen (s), LANG_SYS_CODESET, LANG_SYS_COLLATION);
    return v;
  }
  TP_DOMAIN *varchar_20 ()
  {
    return tp_domain_resolve (DB_TYPE_VARCHAR, nullptr, 20, 0, nullptr, LANG_SYS_COLLATION);
  }

  // the comparison of two strings of a domain, as the compiler decides it
  int emit_string_eq (ROWSET_EXPR_EMIT *e, int a, int b)
  {
    const TP_DOMAIN *const pair[2] = { varchar_20 (), varchar_20 () };
    DOMAIN_COMPARE decided;
    ROWSET_EXPR_COMPARE compare;
    bool by_type;
    EXPECT_EQ (domain_decide_comparison (pair, &decided, &by_type), NO_ERROR);
    std::memset (&compare, 0, sizeof (compare));
    compare.rel_op = R_EQ;
    compare.method = decided.method;
    compare.coercion = decided.coercion;
    compare.source[0] = decided.source[0];
    compare.source[1] = decided.source[1];
    compare.converted_first = decided.converted_first;
    compare.rank = decided.rank;
    compare.codeset_side = decided.codeset_side;
    compare.collation = decided.collation;
    return rowset_expr_emit_compare_by (e, &compare, nullptr, a, b);
  }

  // what REX_TEST does here: aux 0 copies a and logs the call; 1 makes a string of bits in the arena; 2 fails at a = 0;
  // 3 interrupts the statement and fails; 4 has no memory; 5 is as 1 with other bytes
  std::vector<std::string> test_log;
  bool log_calls = true;
  int test_values_made;
  // a value with memory of its own
  DB_VALUE owned_sequence (int element)
  {
    DB_VALUE value, one;
    DB_COLLECTION *const elements = set_create_sequence (3);
    db_make_int (&one, element);
    for (int i = 0; i < 3; i++)
      {
	EXPECT_EQ (set_put_element (elements, i, &one), NO_ERROR);
      }
    db_make_sequence (&value, elements);
    value.need_clear = true;
    return value;
  }

  int test_step (ROWSET_EXPR_STATE *x, uint32_t aux, uint32_t row, const ROWSET_COL *a, ROWSET_COL *dst)
  {
    const uint32_t cell = rowset_cell (dst, row);
    const int value = a->fmt == RCOL_FMT_FIXED ? ((const int *) a->data)[rowset_cell (a, row)] : 0;
    if (log_calls)
      {
	test_log.push_back (std::to_string (aux) + ":" + std::to_string (value));
      }
    dst->null_bits[cell / 64] &= ~ ((uint64_t) 1 << (cell % 64));
    switch (aux)
      {
      case 1:
      case 5:
      {
	test_values_made++;
	if (dst->fmt == RCOL_FMT_DBVAL)
	  {
	    ((DB_VALUE *) dst->data)[cell] = owned_sequence ((int) aux);
	    return NO_ERROR;
	  }
	char *bytes = (char *) rowset_arena_alloc (&x->rs->arena, 100);
	std::memset (bytes, aux == 1 ? 'x' : 'y', 100);
	((ROWSET_SLICE *) dst->data)[cell] = ROWSET_SLICE { bytes, 800, 0 };
	return NO_ERROR;
      }
      case 2:
	if (value == 0)
	  {
	    er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_INVALID_PARAMETER, 0);
	    return ER_QPROC_INVALID_PARAMETER;
	  }
	break;
      case 3:
	logtb_set_tran_index_interrupt (x->thread_p, LOG_FIND_THREAD_TRAN_INDEX (x->thread_p), true);
	er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_QPROC_INVALID_PARAMETER, 0);
	return ER_QPROC_INVALID_PARAMETER;
      case 4:
	er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, (size_t) 1);
	return ER_OUT_OF_VIRTUAL_MEMORY;
      default:
	break;
      }
    if (dst->fmt == RCOL_FMT_FIXED && dst->elem_size == sizeof (int))
      {
	((int *) dst->data)[cell] = value;
      }
    else
      {
	std::memset ((char *) dst->data + (size_t) cell * dst->elem_size, 0, dst->elem_size);
      }
    return NO_ERROR;
  }

  value_row row (int a, int b, int n = 1)
  {
    return value_row { int_value (a), int_value (b), int_value (n) };
  }

  class ExprRunEnv : public ExecSaEnv
  {
    public:
      void SetUp () override
      {
	ExecSaEnv::SetUp ();
	ASSERT_EQ (run_sql ("CREATE TABLE run_t (a INT, b INT, n INT)").error, NO_ERROR) << er_msg ();
	ASSERT_EQ (db_commit_transaction (), NO_ERROR);
	rowset_expr_Test_fn = test_step;
      }
  };

  class ExprRun : public ::testing::Test
  {
    protected:
      void SetUp () override
      {
	test_log.clear ();
	test_values_made = 0;
	er_clear ();
      }
  };
}

TEST_F (ExprRun, ARightSideThatNoRowNeedsDoesNotRun)
{
  for (uint16_t cap :
       {
	       1, 64
       })
    {
      row_path path ("run_t", "SELECT (b <> 0 AND a / b > 1), CASE WHEN b = 0 THEN 0 ELSE a / b * 2 END FROM run_t");
      ASSERT_TRUE (path.ok ());
      expr_rows program (path, "run_t", cap);
      ASSERT_TRUE (program.ok ());
      {
	const std::vector<value_row> rows (100, row (4, 0));
	step_counts counts (program.state ());
	EXPECT_EQ (program.run (rows).rows.size (), 100U);
	EXPECT_EQ (counts.of (REX_DIV), 0) << cap;
	EXPECT_EQ (counts.of (REX_MUL), 0) << cap;
	EXPECT_GT (counts.of (REX_NE), 0) << cap;
      }
      {
	std::vector<value_row> rows (100, row (4, 0));
	rows[70] = row (4, 2);	// one row needs it: one batch
	step_counts counts (program.state ());
	EXPECT_EQ (program.run (rows).rows.size (), 100U);
	EXPECT_EQ (counts.of (REX_DIV), 2) << cap;
      }
    }
}

TEST_F (ExprRun, AnExpressionThatOccursTwiceRunsOnce)
{
  row_path path ("run_t", "SELECT a / b, a / b + n FROM run_t WHERE a / b > 1 AND a / b < 5");
  ASSERT_TRUE (path.ok ());
  expr_rows program (path, "run_t", 64);
  ASSERT_TRUE (program.ok ());
  EXPECT_EQ (steps_of (program.plan (), REX_DIV), 1);
  const std::vector<value_row> rows (200, row (4, 2));
  step_counts counts (program.state ());
  EXPECT_EQ (program.run (rows).rows.size (), 200U);
  EXPECT_EQ (counts.of (REX_DIV), 4);	// 200 rows are four batches
  // one behind a condition is not there for a row the condition drops
  row_path other ("run_t", "SELECT (n = 1 AND a / b > 1), a / b FROM run_t");
  expr_rows two (other, "run_t", 64);
  ASSERT_TRUE (two.ok ());
  EXPECT_EQ (steps_of (two.plan (), REX_DIV), 2);
}

TEST_F (ExprRun, ADroppedRowDecodesNothingMore)
{
  // a = 1 AND b = 2, both deferred: b is decoded for the rows where a = 1 or a is NULL
  TP_DOMAIN *const big = tp_domain_resolve_default (DB_TYPE_BIGINT);
  const std::vector<col_def> cols =
  {
    {
      big, [] (int r, DB_VALUE *v)
      {
	db_make_bigint (v, r % 4);
      }
    },
    {
      big, [] (int r, DB_VALUE *v)
      {
	db_make_bigint (v, r % 3);
      }
    }
  };
  constexpr int ROWS = 200;
  tuple_set tuples (cols, ROWS, [] (int r, int c)
  {
    return c == 0 && r % 10 == 9;
  });
  static const DB_BIGINT one_two[] = { 1, 2 };
  DB_VALUE one, two;
  db_make_bigint (&one, one_two[0]);
  db_make_bigint (&two, one_two[1]);
  emitted p (out_of ({ DB_TYPE_BIGINT, DB_TYPE_BIGINT }, 256, 0, 0, 2), [&] (ROWSET_EXPR_EMIT *e)
  {
    int unknown = REX_NOTHING;
    int bits = rowset_expr_emit_compare (e, REX_EQ, rowset_expr_emit_column (e, 0, true, big),
					 rowset_expr_emit_literal (e, &one, big));
    rowset_expr_emit_filter (e, bits, &unknown, false);
    bits = rowset_expr_emit_compare (e, REX_EQ, rowset_expr_emit_column (e, 1, true, big),
				     rowset_expr_emit_literal (e, &two, big));
    rowset_expr_emit_filter (e, bits, &unknown, true);
  });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  ASSERT_EQ (p.open (), NO_ERROR);
  const ROWSET_INPUT in { &tuples.tl, tuples.tuples.data (), ROWS, tuples.lo (), tuples.hi () };
  ASSERT_EQ (rowset_unpack (p.x->rs, &in, 0), NO_ERROR);
  uint64_t left = 0, passed = 0;
  for (int r = 0; r < ROWS; r++)
    {
      left += r % 10 == 9 || r % 4 == 1;
      passed += r % 10 != 9 && r % 4 == 1 && r % 3 == 2;
    }
  exec_test_reset_counts ();
  ASSERT_EQ (p.run (), NO_ERROR);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), ROWS + left);
  EXPECT_EQ (p.active ().size (), passed);
}

TEST_F (ExprRun, TheRightSideOfXorDecodesTheRowOfAnError)
{
  // (a + INT_MAX > 1) XOR (10 / b > 1), both deferred: at row 71 the left side fails first, then the right one, which stays.
  // Nested, the left side is an XOR of its own: the row does not leave the rowset with that one
  const std::vector<col_def> cols =
  {
    {
      INT_D, [] (int r, DB_VALUE *v)
      {
	db_make_int (v, r == 71 ? 1 : 0);
      }
    },
    {
      INT_D, [] (int r, DB_VALUE *v)
      {
	db_make_int (v, r >= 71 ? 0 : 1);
      }
    }
  };
  constexpr int ROWS = 200;
  tuple_set tuples (cols, ROWS);	// a NULL where row + column is a multiple of 7
  for (bool nested :
       {
	       false, true
       })
    {
      SCOPED_TRACE (nested);
      emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 256, 0, 0, 2), [&] (ROWSET_EXPR_EMIT *e)
      {
	DB_VALUE v[3];
	int lit[3], unknown = REX_NOTHING;
	const int numbers[] = { 10, 1, INT_MAX };
	for (int k = 0; k < 3; k++)
	  {
	    db_make_int (&v[k], numbers[k]);
	    lit[k] = rowset_expr_emit_literal (e, &v[k], INT_D);
	  }
	const int rows = rowset_expr_emit_bits (e), inner = nested ? rowset_expr_emit_bits (e) : REX_NOTHING;
	rowset_expr_emit_begin (e, REX_ROWS_ALL, rows);
	if (nested)
	  {
	    rowset_expr_emit_begin (e, REX_ROWS_ALL, inner);
	  }
	const int left = rowset_expr_emit_compare (e, REX_LT, lit[1], rowset_expr_emit_op (e, REX_ADD, INT_D,
			 rowset_expr_emit_column (e, 0, true, INT_D), lit[2]));
	rowset_expr_emit_end (e, REX_NOTHING);
	if (nested)
	  {
	    rowset_expr_emit_begin (e, REX_ROWS_AGAIN, inner);
	    const int other = rowset_expr_emit_compare (e, REX_LT, lit[1], lit[0]);
	    rowset_expr_emit_end (e, REX_NOTHING);
	    rowset_expr_emit_logic (e, REX_XOR, left, other);
	    rowset_expr_emit_end (e, REX_NOTHING);
	  }
	rowset_expr_emit_begin (e, REX_ROWS_AGAIN, rows);
	const int right = rowset_expr_emit_compare (e, REX_LT, lit[1], rowset_expr_emit_op (e, REX_DIV, INT_D, lit[0],
			  rowset_expr_emit_column (e, 1, true, INT_D)));
	rowset_expr_emit_end (e, REX_NOTHING);
	rowset_expr_emit_logic (e, REX_XOR, left, right);
	rowset_expr_emit_filter (e, left, &unknown, true);
      });
      ASSERT_TRUE (p.ok ()) << p.refused ();
      ASSERT_EQ (p.open (), NO_ERROR);
      const ROWSET_INPUT in { &tuples.tl, tuples.tuples.data (), ROWS, tuples.lo (), tuples.hi () };
      ASSERT_EQ (rowset_unpack (p.x->rs, &in, 0), NO_ERROR);
      std::memset (p.x->rs->cols[1]->data, 0x11, ROWS * sizeof (int));	// what a row that is not decoded has
      ASSERT_EQ (p.run (), NO_ERROR);
      EXPECT_EQ (p.x->error_cnt, 2U);	// both sides failed
      EXPECT_EQ (p.x->error_row, 71U);
      EXPECT_EQ (p.x->error, ER_QPROC_ZERO_DIVIDE);
      EXPECT_FALSE (rowset_row_active (p.x->rs, 71));
      EXPECT_EQ (rowset_expr_raise (p.x), RS_ERROR);
      er_clear ();
    }
}

TEST_F (ExprRun, AColumnDecodedInABlockIsDecodedAgainBehindIt)
{
  // (a = 1 OR b = 2) AND b = 2, b deferred: when a = 1 everywhere, only the second term decodes b
  TP_DOMAIN *const big = tp_domain_resolve_default (DB_TYPE_BIGINT);
  for (int ones = 0; ones < 2; ones++)
    {
      const std::vector<col_def> cols =
      {
	{
	  big, [ones] (int, DB_VALUE *v)
	  {
	    db_make_bigint (v, ones);
	  }
	},
	{
	  big, [] (int r, DB_VALUE *v)
	  {
	    db_make_bigint (v, r % 3);
	  }
	}
      };
      constexpr int ROWS = 90;
      tuple_set tuples (cols, ROWS, [] (int, int)
      {
	return false;
      });
      DB_VALUE one, two;
      db_make_bigint (&one, 1);
      db_make_bigint (&two, 2);
      emitted p (out_of ({ DB_TYPE_BIGINT, DB_TYPE_BIGINT }, 128, 0, 1, 2), [&] (ROWSET_EXPR_EMIT *e)
      {
	int unknown = REX_NOTHING;
	const int bits = rowset_expr_emit_compare (e, REX_EQ, rowset_expr_emit_column (e, 0, false, big),
			 rowset_expr_emit_literal (e, &one, big));
	rowset_expr_emit_begin (e, REX_ROWS_NOT_TRUE, bits);
	const int other = rowset_expr_emit_compare (e, REX_EQ, rowset_expr_emit_column (e, 1, true, big),
			  rowset_expr_emit_literal (e, &two, big));
	rowset_expr_emit_logic (e, REX_OR, bits, other);
	rowset_expr_emit_free_bits (e, other);
	rowset_expr_emit_end (e, REX_NOTHING);
	rowset_expr_emit_filter (e, bits, &unknown, false);
	rowset_expr_emit_free_bits (e, bits);
	rowset_expr_emit_filter (e, rowset_expr_emit_compare (e, REX_EQ, rowset_expr_emit_column (e, 1, true, big),
				 rowset_expr_emit_literal (e, &two, big)), &unknown, true);
      });
      ASSERT_TRUE (p.ok ()) << p.refused ();
      ASSERT_EQ (p.open (), NO_ERROR);
      const ROWSET_INPUT in { &tuples.tl, tuples.tuples.data (), ROWS, tuples.lo (), tuples.hi () };
      ASSERT_EQ (rowset_unpack (p.x->rs, &in, 0), NO_ERROR);
      ASSERT_EQ (p.run (), NO_ERROR);
      EXPECT_EQ (p.active ().size (), ROWS / 3U) << ones;
    }
}

TEST_F (ExprRun, AnOperandThatIsJumpedOverIsNull)
{
  // b = a + 1 for the rows where a is not NULL; b IS NULL
  emitted p (out_of ({ DB_TYPE_INTEGER }, 130), [] (ROWSET_EXPR_EMIT *e)
  {
    static const DB_VALUE one = int_value (1);
    int unknown = REX_NOTHING;
    const int a = rowset_expr_emit_column (e, 0, false, INT_D);
    rowset_expr_emit_begin (e, REX_ROWS_NOT_NULL, a);
    const int b = rowset_expr_emit_op (e, REX_ADD, INT_D, a, rowset_expr_emit_literal (e, &one, INT_D));
    rowset_expr_emit_end (e, b);
    rowset_expr_emit_filter (e, rowset_expr_emit_is_null (e, b), &unknown, true);
  });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  ASSERT_EQ (p.open (), NO_ERROR);
  for (uint32_t cnt :
       {
	       1, 130
       })
    {
      for (int null :
	   {
		   0, 1, 0, 1
	   })	// a batch leaves its values for the next one
	{
	  p.batch (cnt, [&] (uint32_t r)
	  {
	    DB_VALUE v = int_value (3);
	    if (null)
	      {
		db_make_null (&v);
	      }
	    p.put (0, r, INT_D, v);
	  });
	  ASSERT_EQ (p.run (), NO_ERROR);
	  EXPECT_EQ (p.active ().size (), null ? cnt : 0U);
	}
    }
}

TEST_F (ExprRun, SideEffectsGoRowByRow)
{
  // two steps for each row, and a third column of the row's number for expr_rows_next ()
  const auto body = [] (ROWSET_EXPR_EMIT *e)
  {
    const int a = rowset_expr_emit_column (e, 0, false, INT_D);
    int unknown = REX_NOTHING;
    static const DB_VALUE zero = int_value (0);
    const int first = rowset_expr_emit_test (e, INT_D, a, 0);
    rowset_expr_emit_filter (e, rowset_expr_emit_compare (e, REX_LT, rowset_expr_emit_literal (e, &zero, INT_D), first),
			     &unknown, true);
    (void) rowset_expr_emit_to_column (e, rowset_expr_emit_test (e, INT_D, a, 2, ROWSET_EXPR_ROW_ORDER), 2, INT_D);
  };
  emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 64), body);
  ASSERT_TRUE (p.ok ()) << p.refused ();
  EXPECT_EQ (rowset_expr_max_rows (p.x, 1024), 1U);
  const std::vector<value_row> rows = { { int_value (3) }, { int_value (-1) }, { int_value (5) }, { int_value (7) } };
  feed.rows = &rows;
  feed.active = nullptr;
  feed.domains = { INT_D };
  ROW_SOURCE_STATE *root = p.ctx->root;
  ASSERT_EQ (qexec_rs_open (p.thread_p, p.ctx, root), NO_ERROR);
  // a parent that wants two rows, as a LIMIT does: no step runs for the fourth row
  EXPECT_EQ (qexec_rs_next (p.thread_p, p.ctx, root, 64), RS_MORE);
  EXPECT_EQ (qexec_rs_next (p.thread_p, p.ctx, root, 64), RS_MORE);
  EXPECT_EQ (test_log, (std::vector<std::string> { "0:3", "2:3", "0:-1", "0:5", "2:5" }));
  EXPECT_EQ (qexec_rs_close_pass (p.thread_p, p.ctx, root), NO_ERROR);
}

TEST_F (ExprRun, ATemporaryValueIsGivenBackOnEachWayOut)
{
  // a value in the arena, or one that owns memory, then: a condition that keeps some rows, or none, or an error in it
  for (const DB_TYPE type :
       {
	       DB_TYPE_VARBIT, DB_TYPE_SEQUENCE
       })
    {
      SCOPED_TRACE (pr_type_name (type));
      TP_DOMAIN *const domain = tp_domain_resolve_default (type);
      emitted p (out_of ({ DB_TYPE_INTEGER, (uint8_t) type, (uint8_t) type }, 64), [&] (ROWSET_EXPR_EMIT *e)
      {
	static const DB_VALUE one = int_value (1);
	int unknown = REX_NOTHING;
	const int a = rowset_expr_emit_column (e, 0, false, INT_D);
	const int owned = rowset_expr_emit_test (e, domain, a, 1);
	const int copy = rowset_expr_emit_case (e, domain);
	(void) rowset_expr_emit_copy (e, copy, owned);
	// nobody reads the first value any more but the copy, which points into its column
	const int other = rowset_expr_emit_test (e, domain, a, 5);
	const int checked = rowset_expr_emit_test (e, INT_D, a, 2);
	const int literal = rowset_expr_emit_literal (e, &one, INT_D);
	rowset_expr_emit_filter (e, rowset_expr_emit_compare (e, REX_EQ, checked, literal), &unknown, true);
	(void) rowset_expr_emit_to_column (e, copy, 1, domain);
	(void) rowset_expr_emit_to_column (e, other, 2, domain);
      });
      ASSERT_TRUE (p.ok ()) << p.refused ();
      ASSERT_EQ (p.open (), NO_ERROR);
      const auto run = [&] (std::vector<int> values)
      {
	p.batch ((uint32_t) values.size (), [&] (uint32_t r)
	{
	  p.put_int (0, r, values[r]);
	});
	EXPECT_EQ (p.run (), NO_ERROR);
      };
      // the thread's heap is malloc when use_system_malloc is on, as in the _mc item: a value that is lost is counted there
      log_calls = false;
      run ({ 1, 0 });	// warms what the first calls allocate, the error's too
      EXPECT_EQ (rowset_expr_raise (p.x), RS_ERROR);
      er_clear ();
      rowset_reset (p.x->rs);
      const uint64_t before = heap_alloc_count - heap_free_count;
      for (const std::vector<int> &values : std::vector<std::vector<int>> { { 1, 2, 1 }, { 2, 2, 2, 2 }, { 1, 1, 0, 1 }, { 0, 1 }, { 1 }, { 2 }, { 0 } })
      {
	run (values);
	// what the parent reads is the rowset's own
	for (uint32_t r : p.active ())
	  {
	    std::string x, y;
	    if (type == DB_TYPE_SEQUENCE)
	      {
		DB_VALUE first = owned_sequence (1), second = owned_sequence (5);
		x = item_text (&first);
		y = item_text (&second);
		pr_clear_value (&first);
		pr_clear_value (&second);
	      }
	    else
	      {
		for (int i = 0; i < 100; i++)
		  {
		    x += "78";
		    y += "79";
		  }
		x = "bit varying X'" + x + "'";
		y = "bit varying X'" + y + "'";
	      }
	    EXPECT_EQ (p.text (1, r), x);
	    EXPECT_EQ (p.text (2, r), y);
	  }
	for (uint32_t c = 0; c < p.x->temps->col_cnt; c++)
	  {
	    const ROWSET_COL *col = p.x->temps->cols[c];
	    for (uint32_t r = 0; col->fmt == RCOL_FMT_DBVAL && r < values.size (); r++)
	      {
		EXPECT_FALSE (((const DB_VALUE *) col->data)[r].need_clear);
		EXPECT_TRUE (DB_IS_NULL ((const DB_VALUE *) col->data + r));
	      }
	  }
	if (rowset_expr_has_error (p.x))
	  {
	    EXPECT_EQ (rowset_expr_raise (p.x), RS_ERROR);
	    EXPECT_EQ (er_errid (), ER_QPROC_INVALID_PARAMETER);
	    er_clear ();
	  }
      }
      rowset_reset (p.x->rs);
      EXPECT_EQ (heap_alloc_count - heap_free_count, before);
      log_calls = true;
      EXPECT_GT (test_values_made, 10);
    }
}

TEST_F (ExprRun, AnExecutionLeavesNothingForTheNext)
{
  // c + (?1 / ?2) WHERE s = ?0
  emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR, DB_TYPE_INTEGER }, 64), [] (ROWSET_EXPR_EMIT *e)
  {
    int unknown = REX_NOTHING;
    rowset_expr_emit_filter (e, emit_string_eq (e, rowset_expr_emit_column (e, 1, false, varchar_20 ()),
			     rowset_expr_emit_bind (e, 0, varchar_20 ())), &unknown, true);
    const int quotient = rowset_expr_emit_op (e, REX_DIV, INT_D, rowset_expr_emit_bind (e, 1, INT_D),
			 rowset_expr_emit_bind (e, 2, INT_D));
    const int sum = rowset_expr_emit_op (e, REX_ADD, INT_D, rowset_expr_emit_column (e, 0, false, INT_D), quotient);
    (void) rowset_expr_emit_to_column (e, sum, 2, INT_D);
  });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  static const char *const strings[] = { "one", "two" };
  const auto fill = [&] (uint32_t r)
  {
    p.put_int (0, r, (int) r);
    p.put (1, r, varchar_20 (), string_value (strings[r % 2]));
  };

  for (int again = 0; again < 2; again++)
    {
      // the first execution ends with an error that nobody raised, and its bind values go away
      {
	auto text = std::make_unique<std::string> ("two");
	std::vector<DB_VALUE> binds = { string_value (text->c_str ()), int_value (6), int_value (0) };
	p.bind (binds);
	ASSERT_EQ (p.open (), NO_ERROR);
	p.batch (10, fill);
	ASSERT_EQ (p.run (), NO_ERROR);
	EXPECT_TRUE (rowset_expr_has_error (p.x));
	EXPECT_EQ (p.x->error_row, 1U);	// the first row the condition passed
	EXPECT_EQ (p.active ().size (), 0U);
	p.release ();
	for (char &c : *text)
	  {
	    c = '#';
	  }
      }
      EXPECT_FALSE (rowset_expr_has_error (p.x));
      EXPECT_EQ (p.x->message, nullptr);
      EXPECT_FALSE (p.x->opened);
      for (uint32_t c = 0; c < p.x->fixed->col_cnt; c++)
	{
	  EXPECT_TRUE (rowset_is_null (p.x->fixed->cols[c], 0));
	  if (p.x->fixed->cols[c]->fmt == RCOL_FMT_SLICE)
	    {
	      EXPECT_EQ (((const ROWSET_SLICE *) p.x->fixed->cols[c]->data)->ptr, nullptr);
	    }
	}
      // the second one has other values, and computes its quotient again, once for all batches and passes
      std::vector<DB_VALUE> binds = { string_value ("one"), int_value (6), int_value (2 + again) };
      p.bind (binds);
      for (int pass = 0; pass < 2; pass++)
	{
	  ASSERT_EQ (p.open (), NO_ERROR);
	  for (int b = 0; b < 3; b++)
	    {
	      p.batch (10, fill);
	      ASSERT_EQ (p.run (), NO_ERROR);
	      EXPECT_EQ (p.active (), (std::vector<uint32_t> { 0, 2, 4, 6, 8 }));
	      EXPECT_EQ (p.text (2, 4), "integer " + std::to_string (4 + 6 / (2 + again)));
	      // the first batch computed it: what it was computed from is not read again
	      for (uint32_t v = 0; v < p.x->prog->value_cnt; v++)
		{
		  if (p.x->values[v].kind == REX_BIND && p.x->values[v].ref == 1)
		    {
		      * (int *) p.x->vals[v]->data = 1000;
		    }
		}
	    }
	}
      p.release ();
    }
}

TEST_F (ExprRun, AKeptErrorComesAfterTheRowsBeforeItAndANewPassDropsIt)
{
  row_path path ("run_t", "SELECT a / b FROM run_t");
  ASSERT_TRUE (path.ok ());
  expr_rows program (path, "run_t", 64);
  ASSERT_TRUE (program.ok ());
  std::vector<value_row> rows (100, row (4, 2));
  rows[40] = row (1, 0);
  // a parent that has enough before it asks for the error never sees it
  row_outcome out = program.run (rows, nullptr, 40);
  EXPECT_EQ (out.error, NO_ERROR);
  EXPECT_EQ (out.rows.size (), 40U);
  EXPECT_TRUE (rowset_expr_has_error (program.state ()));
  // the next pass starts without it, and has its own
  rows[40] = row (4, 2);
  out = program.run (rows);
  EXPECT_EQ (out.error, NO_ERROR);
  EXPECT_EQ (out.rows.size (), 100U);
  rows[0] = row (1, 0);
  out = program.run (rows);
  EXPECT_EQ (out.error, ER_QPROC_ZERO_DIVIDE);
  EXPECT_EQ (out.rows.size (), 0U);
}

TEST_F (ExprRun, WhatEndsTheStatementIsNoErrorOfARow)
{
  for (int aux :
       {
	       3, 4
       })
    {
      emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 64), [&] (ROWSET_EXPR_EMIT *e)
      {
	(void) rowset_expr_emit_to_column (e, rowset_expr_emit_test (e, INT_D, rowset_expr_emit_column (e, 0, false, INT_D),
					   aux), 1,
					   INT_D);
      });
      ASSERT_TRUE (p.ok ()) << p.refused ();
      for (uint32_t cnt :
	   {
		   1, 5
	   })
	{
	  ASSERT_EQ (p.open (), NO_ERROR);
	  p.batch (cnt, [&] (uint32_t r)
	  {
	    p.put_int (0, r, 1);
	  });
	  const int error = p.run ();
	  EXPECT_EQ (error, aux == 3 ? ER_INTERRUPTED : ER_OUT_OF_VIRTUAL_MEMORY) << cnt;
	  EXPECT_EQ (er_errid (), error);
	  EXPECT_FALSE (rowset_expr_has_error (p.x));
	  logtb_set_tran_index_interrupt (p.thread_p, LOG_FIND_THREAD_TRAN_INDEX (p.thread_p), false);
	  er_clear ();
	}
    }
}

TEST_F (ExprRun, AnOuterValueIsThatOfTheOuterRow)
{
  // inner.a = outer.b AND inner.s = outer.s, and (outer.b + outer.b) once for each open
  TP_DOMAIN *const string_domain = varchar_20 ();
  emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR, DB_TYPE_INTEGER }, 65), [&] (ROWSET_EXPR_EMIT *e)
  {
    int unknown = REX_NOTHING;
    const int b = rowset_expr_emit_outer (e, 1, 1, INT_D);
    rowset_expr_emit_filter (e, rowset_expr_emit_compare (e, REX_EQ, rowset_expr_emit_column (e, 0, false, INT_D), b),
			     &unknown,
			     false);
    rowset_expr_emit_filter (e, emit_string_eq (e, rowset_expr_emit_column (e, 1, false, string_domain),
			     rowset_expr_emit_outer (e, 1, 2, string_domain)), &unknown, true);
    const int twice = rowset_expr_emit_op (e, REX_ADD, INT_D, b, b);
    (void) rowset_expr_emit_to_column (e, rowset_expr_emit_op (e, REX_ADD, INT_D, rowset_expr_emit_column (e, 0, false,
				       INT_D),
				       twice), 2, INT_D);
  }, { out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER, DB_TYPE_VARCHAR }, 8) });
  ASSERT_TRUE (p.ok ()) << p.refused ();

  static const char *const strings[] = { "x", "y", "x" };
  ROWSET *const outer = qexec_ctx_node_rowset (p.ctx, 1);
  for (uint32_t r = 0; r < 3; r++)
    {
      outer->cols[1]->domain = INT_D;
      outer->cols[2]->domain = string_domain;
      put_cell (outer->cols[1], r, int_value ((int) r * 10));
      put_cell (outer->cols[2], r, string_value (strings[r]));
    }
  outer->cnt = 3;
  rowset_mask_fill (outer);

  for (uint32_t cnt :
       {
	       1, 65
       })
    {
      for (int null_outer = 0; null_outer < 2; null_outer++)
	{
	  for (uint16_t cur = 0; cur < 3; cur++)
	    {
	      SCOPED_TRACE (std::to_string (cnt) + " rows, outer row " + std::to_string (cur) + (null_outer ? " NULL" : ""));
	      DB_VALUE value = int_value (cur * 10);
	      if (null_outer)
		{
		  db_make_null (&value);
		}
	      put_cell (outer->cols[1], cur, value);
	      outer->cur_row = cur;
	      step_counts counts (p.x);
	      const uint32_t pass = p.x->pass;
	      ASSERT_EQ (p.open (), NO_ERROR);
	      EXPECT_NE (p.x->pass, pass);
	      int computed = 0;
	      for (int batch = 0; batch < 2; batch++)
		{
		  // a row matches when r % 4 is the outer row; the string of the outer row is its string
		  p.batch (cnt, [&] (uint32_t r)
		  {
		    const uint32_t key = cnt == 1 ? cur : r % 4;
		    p.put_int (0, r, (int) key * 10);
		    p.put (1, r, string_domain, string_value (r % 8 < 4 ? strings[cur] : "z"));
		  });
		  ASSERT_EQ (p.run (), NO_ERROR);
		  std::vector<uint32_t> want;
		  for (uint32_t r = 0; r < cnt && !null_outer; r++)
		    {
		      if ((cnt == 1 ? cur : r % 4) == cur && r % 8 < 4)
			{
			  want.push_back (r);
			}
		    }
		  EXPECT_EQ (p.active (), want);
		  for (uint32_t r : want)
		    {
		      EXPECT_EQ (p.text (2, r), "integer " + std::to_string (cur * 30));
		    }
		  for (uint32_t v = 0; v < p.x->prog->value_cnt; v++)
		    {
		      computed += p.x->values[v].kind == REX_PASS && p.x->done[v] == p.x->pass;
		    }
		}
	      EXPECT_EQ (computed, null_outer ? 0 : 2);	// it is there after both batches ...
	      put_cell (outer->cols[1], cur, int_value (cur * 10));	// the other outer rows have their values
	    }
	}
    }
  p.release ();
  for (uint32_t v = 0; v < p.x->prog->value_cnt; v++)
    {
      if (p.x->values[v].kind == REX_OUTER)
	{
	  EXPECT_EQ (p.x->vals[v]->data, nullptr);
	}
    }
}

TEST_F (ExprRun, AnExpressionOfOuterValuesRunsOnceForAnOpen)
{
  // a + (outer.b / outer.c): computed by the first row of the pass, again after an open, and it can fail
  emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 65), [] (ROWSET_EXPR_EMIT *e)
  {
    const int quotient = rowset_expr_emit_op (e, REX_DIV, INT_D, rowset_expr_emit_outer (e, 1, 0, INT_D),
			 rowset_expr_emit_outer (e, 1, 1, INT_D));
    (void) rowset_expr_emit_to_column (e, rowset_expr_emit_op (e, REX_ADD, INT_D, rowset_expr_emit_column (e, 0, false,
				       INT_D),
				       quotient), 1, INT_D);
  }, { out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 8) });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  ROWSET *const outer = qexec_ctx_node_rowset (p.ctx, 1);
  const int divisors[] = { 2, 0, 5 };
  for (uint32_t r = 0; r < 3; r++)
    {
      outer->cols[0]->domain = outer->cols[1]->domain = INT_D;
      put_cell (outer->cols[0], r, int_value (10));
      put_cell (outer->cols[1], r, int_value (divisors[r]));
    }
  outer->cnt = 3;
  rowset_mask_fill (outer);
  const auto fill = [&] (uint32_t r)
  {
    p.put_int (0, r, (int) r);
  };
  for (uint32_t cnt :
       {
	       1, 65
       })
    {
      for (uint16_t cur = 0; cur < 3; cur++)
	{
	  outer->cur_row = cur;
	  ASSERT_EQ (p.open (), NO_ERROR);
	  p.batch (cnt, fill);
	  ASSERT_EQ (p.run (), NO_ERROR);
	  if (divisors[cur] == 0)
	    {
	      EXPECT_TRUE (rowset_expr_has_error (p.x));
	      EXPECT_EQ (p.x->error_row, 0U);
	      EXPECT_EQ (p.active ().size (), 0U);
	      EXPECT_EQ (rowset_expr_status (p.x, RS_MORE), RS_ERROR);
	      EXPECT_EQ (er_errid (), ER_QPROC_ZERO_DIVIDE);
	      er_clear ();
	      continue;
	    }
	  EXPECT_EQ (p.text (1, cnt - 1), "integer " + std::to_string ((int) cnt - 1 + 10 / divisors[cur]));
	  // the outer row changes without an open: the value of the pass stays, so it was not computed again
	  put_cell (outer->cols[1], cur, int_value (1));
	  p.batch (cnt, fill);
	  ASSERT_EQ (p.run (), NO_ERROR);
	  EXPECT_EQ (p.text (1, cnt - 1), "integer " + std::to_string ((int) cnt - 1 + 10 / divisors[cur]));
	  put_cell (outer->cols[1], cur, int_value (divisors[cur]));
	}
    }
}

TEST_F (ExprRun, TheSequenceOfASeedOutlivesTheNumberOfThePass)
{
  // the number of the pass goes round: a value of the pass is computed again, a generator keeps its place
  DB_VALUE one = int_value (1);
  emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 8), [&] (ROWSET_EXPR_EMIT *e)
  {
    const int seed = rowset_expr_emit_literal (e, &one, INT_D);
    (void) rowset_expr_emit_to_column (e, rowset_expr_emit_read (e, REX_RAND_SEQUENCE, INT_D, seed, REX_NOTHING,
				       REX_NOTHING, 0, false), 0, INT_D);
    (void) rowset_expr_emit_to_column (e, rowset_expr_emit_op (e, REX_ADD, INT_D, rowset_expr_emit_outer (e, 1, 0, INT_D),
				       seed), 1, INT_D);
  }, { out_of ({ DB_TYPE_INTEGER }, 8) });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  ROWSET *const outer = qexec_ctx_node_rowset (p.ctx, 1);
  outer->cols[0]->domain = INT_D;
  outer->cnt = 1;
  rowset_mask_fill (outer);
  struct drand48_data numbers;
  srand48_r (1, &numbers);
  for (int pass = 0; pass < 4; pass++)
    {
      long number = 0;
      lrand48_r (&numbers, &number);
      put_cell (outer->cols[0], 0, int_value (10 * pass));
      if (pass == 2)
	{
	  p.x->pass = UINT32_MAX;
	}
      ASSERT_EQ (p.open (), NO_ERROR);
      p.batch (1, [] (uint32_t) {});
      ASSERT_EQ (p.run (), NO_ERROR);
      EXPECT_EQ (p.text (0, 0), "integer " + std::to_string (number)) << pass;
      EXPECT_EQ (p.text (1, 0), "integer " + std::to_string (10 * pass + 1)) << pass;
    }
}

TEST_F (ExprRun, AnOperationOfConstantColumnsIsComputedOnceForABatch)
{
  // k is one value for all rows of a batch: a + 100 / k WHERE k * k > a
  out_shape shape = out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 65);
  shape.cols[1].flags = RCOL_FLAG_CONST;
  emitted p (shape, [] (ROWSET_EXPR_EMIT *e)
  {
    static const DB_VALUE hundred = int_value (100);
    int unknown = REX_NOTHING;
    const int a = rowset_expr_emit_column (e, 0, false, INT_D), k = rowset_expr_emit_column (e, 1, false, INT_D);
    const int square = rowset_expr_emit_op (e, REX_MUL, INT_D, k, k);
    rowset_expr_emit_filter (e, rowset_expr_emit_compare (e, REX_LT, a, square), &unknown, true);
    const int quotient = rowset_expr_emit_op (e, REX_DIV, INT_D, rowset_expr_emit_literal (e, &hundred, INT_D), k);
    (void) rowset_expr_emit_to_column (e, rowset_expr_emit_op (e, REX_ADD, INT_D, a, quotient), 2, INT_D);
    (void) rowset_expr_emit_to_column (e, square, 3, INT_D);
  });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  ASSERT_EQ (p.open (), NO_ERROR);
  for (uint32_t cnt :
       {
	       1, 65
       })
    {
      for (int k :
	   {
		   5, 0, 4, 100000
	   })	// another value for each batch; k * k is out of an INT for the last
	{
	  SCOPED_TRACE (std::to_string (cnt) + " rows, k = " + std::to_string (k));
	  p.batch (cnt, [&] (uint32_t r)
	  {
	    p.put_int (0, r, (int) r - 1);
	  });
	  p.put_int (1, 0, k);
	  if (cnt > 1)
	    {
	      rowset_mask_exclude (p.x->rs, 0);	// so the first row that asks is another one
	    }
	  ASSERT_EQ (p.run (), NO_ERROR);
	  if (k == 0 || k == 100000)
	    {
	      // k = 0: only the row a = -1 passes, which is there when it is alone
	      const bool fails = k != 0 || cnt == 1;
	      EXPECT_EQ (p.active ().size (), 0U);
	      ASSERT_EQ (rowset_expr_has_error (p.x), fails);
	      if (fails)
		{
		  EXPECT_EQ (p.x->error_row, cnt == 1 ? 0U : 1U);	// the first row that asks for it
		  EXPECT_EQ (rowset_expr_raise (p.x), RS_ERROR);
		  EXPECT_EQ (er_errid (), k == 0 ? ER_QPROC_ZERO_DIVIDE : ER_QPROC_OVERFLOW_MULTIPLICATION);
		  er_clear ();
		}
	      continue;
	    }
	  std::vector<uint32_t> want;
	  for (uint32_t r = cnt == 1 ? 0 : 1; r < cnt; r++)
	    {
	      if ((int) r - 1 < k * k)
		{
		  want.push_back (r);
		}
	    }
	  EXPECT_EQ (p.active (), want);
	  for (uint32_t r : want)
	    {
	      EXPECT_EQ (p.text (2, r), "integer " + std::to_string ((int) r - 1 + 100 / k));
	      EXPECT_EQ (p.text (3, r), "integer " + std::to_string (k * k));
	    }
	}
    }
}

TEST_F (ExprRun, ABatchAllocatesNothing)
{
  row_path path ("run_t",
		 "SELECT a / b, CASE WHEN n = 1 THEN a + 1 ELSE b * 2 END FROM run_t WHERE a > 0 AND (b = 1 OR a / b > 1)");
  ASSERT_TRUE (path.ok ());
  for (uint16_t cap :
       {
	       1, 1024
       })
    {
      expr_rows program (path, "run_t", cap);
      ASSERT_TRUE (program.ok ());
      ROWSET_EXPR_STATE *x = program.state ();
      ASSERT_EQ (rowset_expr_open (thread_get_thread_entry_info (), program.ctx (), x), NO_ERROR);
      const auto fill = [&] ()
      {
	rowset_reset (x->rs);
	for (uint32_t r = 0; r < cap; r++)
	  {
	    put_cell (x->rs->cols[0], r, int_value ((int) r + 4));
	    put_cell (x->rs->cols[1], r, int_value (1 + (int) r % 3));
	    put_cell (x->rs->cols[2], r, int_value ((int) r % 2));
	  }
	x->rs->cnt = cap;
	rowset_mask_fill (x->rs);
      };
      fill ();
      const uint64_t before = heap_alloc_count;
      exec_test_reset_counts ();
      EXPECT_EQ (rowset_expr_run (thread_get_thread_entry_info (), x), NO_ERROR);
      EXPECT_EQ (rowset_expr_open (thread_get_thread_entry_info (), program.ctx (), x), NO_ERROR);
      EXPECT_EQ (heap_alloc_count, before);
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 0U);
    }
}

TEST_F (ExprRun, XorEndsStraightBehindItsSides)
{
  // a step between them would run for the row of an error of the right side
  for (bool between :
       {
	       false, true
       })
    {
      emitted p (out_of ({ DB_TYPE_INTEGER }, 256), [&] (ROWSET_EXPR_EMIT *e)
      {
	DB_VALUE v;
	int unknown = REX_NOTHING;
	db_make_int (&v, 1);
	const int one = rowset_expr_emit_literal (e, &v, INT_D), a = rowset_expr_emit_column (e, 0, false, INT_D);
	const int rows = rowset_expr_emit_bits (e);
	rowset_expr_emit_begin (e, REX_ROWS_ALL, rows);
	const int left = rowset_expr_emit_compare (e, REX_LT, one, a);
	rowset_expr_emit_end (e, REX_NOTHING);
	rowset_expr_emit_begin (e, REX_ROWS_AGAIN, rows);
	const int right = rowset_expr_emit_compare (e, REX_EQ, one, a);
	rowset_expr_emit_end (e, REX_NOTHING);
	if (between)
	  {
	    (void) rowset_expr_emit_compare (e, REX_LE, one, a);
	  }
	rowset_expr_emit_logic (e, REX_XOR, left, right);
	rowset_expr_emit_filter (e, left, &unknown, true);
      });
      EXPECT_EQ (p.ok (), !between) << p.refused ();
      er_clear ();
    }
}

TEST_F (ExprRun, ACollectionKeepsAStringThatWasDecodedForIt)
{
  // a = ANY {a, b}, whose strings are read by their type into memory of their own: the element is a copy in the collection's arena
  const std::vector<col_def> cols (2,
  {
    tp_domain_resolve_default (DB_TYPE_VARCHAR), [] (int r, DB_VALUE *v)
    {
      const std::string text = std::string (INTERNAL_LOB_MARKER_PAYLOAD_PREFIX) + ":stream-of-row-" + std::to_string (r);
      ASSERT_EQ (db_make_internal_lob_marker_value (v, DB_TYPE_VARCHAR, text.c_str (), (int) text.size (),
		 DB_VALUE_INTERNAL_LOB_MARKER_STREAM), NO_ERROR);
    }
  });
  constexpr int ROWS = 200;
  tuple_set tuples (cols, ROWS, [] (int r, int c)
  {
    return c == 0 && r % 5 == 0;
  });
  emitted p (out_of ({ DB_TYPE_VARCHAR, DB_TYPE_VARCHAR }, 256), [&] (ROWSET_EXPR_EMIT *e)
  {
    TP_DOMAIN *const text = tp_domain_resolve_default (DB_TYPE_VARCHAR);
    int unknown = REX_NOTHING;
    const uint16_t operands[] = { (uint16_t) rowset_expr_emit_column (e, 0, false, text), (uint16_t) rowset_expr_emit_column (e, 1, false, text) };
    ROWSET_EXPR_COMPARE some;
    std::memset (&some, 0, sizeof (some));
    some.rel_op = R_EQ_SOME;
    const int elements = rowset_expr_emit_collection (e, tp_domain_resolve_default (DB_TYPE_MULTISET), operands, 2, false);
    rowset_expr_emit_filter (e, rowset_expr_emit_compare_by (e, &some, nullptr, operands[0], elements), &unknown, true);
  });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  ASSERT_EQ (p.open (), NO_ERROR);
  const ROWSET_INPUT in { &tuples.tl, tuples.tuples.data (), ROWS, tuples.lo (), tuples.hi () };
  ASSERT_EQ (rowset_unpack (p.x->rs, &in, 0), NO_ERROR);
  EXPECT_NE (rowset_slice (p.x->rs->cols[1], 1)->flags & RCOL_SLICE_ENCODED, 0U);
  ASSERT_EQ (p.run (), NO_ERROR);
  EXPECT_EQ (p.x->error, NO_ERROR);
  for (uint32_t r = 0; r < ROWS; r++)
    {
      EXPECT_EQ (rowset_row_active (p.x->rs, r), r % 5 != 0) << r;
    }
}

TEST_F (ExprRun, TheRecursionLimitIsThatOfTheRowPath)
{
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  const int limit = prm_get_integer_value (PRM_ID_MAX_RECURSION_SQL_DEPTH), depth = thread_p->xasl_recursion_depth;
  row_path path ("run_t", "SELECT a + (b + (a + n)), a FROM run_t WHERE (a = 1 OR (NOT (b = 2 OR a / b > 1)))");
  ASSERT_TRUE (path.ok ());
  expr_rows one (path, "run_t", 1), many (path, "run_t", 64);
  ASSERT_TRUE (one.ok () && many.ok ());
  const std::vector<value_row> rows = { row (1, 5), row (1, 7), row (3, 5), row (9, 2) };
  int errors = 0;
  for (int left = 0; left < 10; left++)
    {
      SCOPED_TRACE (left);
      thread_p->xasl_recursion_depth = limit - left;
      const row_outcome want = path.run (rows);
      thread_p->xasl_recursion_depth = limit - left;
      for (expr_rows *program :
	   {
		   &one, &many
	   })
	{
	  const row_outcome got = program->run (rows);
	  EXPECT_EQ (got.rows, want.rows);
	  EXPECT_EQ (got.error, want.error);
	  EXPECT_EQ (got.message, want.message);
	}
      errors += want.error == ER_MAX_RECURSION_SQL_DEPTH;
    }
  thread_p->xasl_recursion_depth = depth;
  EXPECT_GT (errors, 2);
  EXPECT_LT (errors, 10);
}

/* a plan with each kind of value and most steps, for the damage */
namespace
{
  std::unique_ptr<emitted> victim ()
  {
    return std::make_unique<emitted> (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR, DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 130),
				      [] (ROWSET_EXPR_EMIT *e)
    {
      static const DB_VALUE two = int_value (2), text = string_value ("two");
      int unknown = REX_NOTHING;
      const int a = rowset_expr_emit_column (e, 0, false, INT_D), literal = rowset_expr_emit_literal (e, &two, INT_D);
      const int outer = rowset_expr_emit_outer (e, 1, 0, INT_D), bound = rowset_expr_emit_bind (e, 0, INT_D);
      rowset_expr_emit_filter (e, rowset_expr_emit_compare (e, REX_LE, a, outer), &unknown, false);
      const int bits = emit_string_eq (e, rowset_expr_emit_column (e, 1, false, varchar_20 ()),
				       rowset_expr_emit_literal (e, &text, varchar_20 ()));
      rowset_expr_emit_begin (e, REX_ROWS_NOT_TRUE, bits);
      const int right = rowset_expr_emit_op (e, REX_DIV, INT_D, a, bound);
      const int other = rowset_expr_emit_compare (e, REX_LT, right, literal);
      rowset_expr_emit_logic (e, REX_OR, bits, other);
      rowset_expr_emit_free_bits (e, other);
      rowset_expr_emit_end (e, REX_NOTHING);
      rowset_expr_emit_filter (e, bits, &unknown, true);
      rowset_expr_emit_free_bits (e, bits);
      const int once = rowset_expr_emit_op (e, REX_MUL, INT_D, bound, literal);
      const int pass = rowset_expr_emit_op (e, REX_ADD, INT_D, outer, once);
      (void) rowset_expr_emit_to_column (e, rowset_expr_emit_op (e, REX_SUB, INT_D, a, pass), 2, INT_D);
      const int choice = rowset_expr_emit_case (e, INT_D), when = rowset_expr_emit_is_null (e, a);
      rowset_expr_emit_begin (e, REX_ROWS_TRUE, when);
      (void) rowset_expr_emit_copy (e, choice, literal);
      rowset_expr_emit_end (e, REX_NOTHING);
      rowset_expr_emit_begin (e, REX_ROWS_NOT_NULL, a);
      const int widened = rowset_expr_emit_op (e, REX_WIDEN, DOUBLE_D, a, REX_NOTHING);
      (void) widened;
      rowset_expr_emit_end (e, widened);
      (void) rowset_expr_emit_to_column (e, choice, 3, INT_D);
    }, std::vector<out_shape> { out_of ({ DB_TYPE_INTEGER }, 4) });
  }

  struct damage
  {
    const char *what;
    std::function<void (XASL_PLAN_BLOB *, ROWSET_EXPR_PROG *, ROWSET_EXPR_STEP *, ROWSET_EXPR_VALUE *)> change;
  };

  // the first step of an op, or the first value of a kind
  ROWSET_EXPR_STEP *step_of (ROWSET_EXPR_PROG *prog, ROWSET_EXPR_STEP *steps, ROWSET_EXPR_OP op)
  {
    ROWSET_EXPR_STEP *at = std::find_if (steps, steps + prog->step_cnt, [&] (const ROWSET_EXPR_STEP &s)
    {
      return s.op == op;
    });
    EXPECT_NE (at, steps + prog->step_cnt) << op;
    return at;
  }
  uint16_t value_of (ROWSET_EXPR_PROG *prog, ROWSET_EXPR_VALUE *values, ROWSET_EXPR_VALUE_KIND kind)
  {
    ROWSET_EXPR_VALUE *at = std::find_if (values, values + prog->value_cnt, [&] (const ROWSET_EXPR_VALUE &v)
    {
      return v.kind == kind;
    });
    EXPECT_NE (at, values + prog->value_cnt) << kind;
    return (uint16_t) (at - values);
  }

  int change_and_validate (XASL_PLAN_BLOB *plan, const std::function<void (XASL_PLAN_BLOB *)> &change)
  {
    change (plan);
    plan->checksum = xasl_plan_checksum (plan);
    const int error = xasl_plan_validate (plan, plan->total_bytes);
    er_clear ();
    return error;
  }

  using ExprDamage = ExprRun;
}

TEST_F (ExprDamage, ABrokenRuleIsRefused)
{
  std::unique_ptr<emitted> good = victim ();
  ASSERT_TRUE (good->ok ()) << good->refused ();
  using P = XASL_PLAN_BLOB *;
  using G = ROWSET_EXPR_PROG *;
  using S = ROWSET_EXPR_STEP *;
  using V = ROWSET_EXPR_VALUE *;
  const uint16_t FAR_AWAY = 0x7ff0;
  const damage damages[] =
  {
    {
      "expr_off past the end", [] (P p, G, S, V)
      {
	p->expr_off = p->total_bytes;
      }
    },
    {
      "more programs than there are", [] (P p, G, S, V)
      {
	p->expr_cnt = 1000000;
      }
    },
    {
      "a program of no node", [] (P, G g, S, V)
      {
	g->node_id = 77;
      }
    },
    {
      "a program of the node without rows", [] (P, G g, S, V)
      {
	g->node_id = 0;
      }
    },
    {
      "an unknown flag of a program", [] (P, G g, S, V)
      {
	g->flags = 0x8;
      }
    },
    {
      "more generators than steps", [] (P, G g, S, V)
      {
	g->rand_cnt = g->step_cnt + 1;
      }
    },
    {
      "no step", [] (P, G g, S, V)
      {
	g->step_cnt = 0;
      }
    },
    {
      "too many steps", [] (P, G g, S, V)
      {
	g->step_cnt = ROWSET_EXPR_MAX_STEPS + 1;
      }
    },
    {
      "steps past the end", [] (P p, G g, S, V)
      {
	g->step_off = p->total_bytes - 8;
      }
    },
    {
      "values past the end", [] (P p, G g, S, V)
      {
	g->value_off = p->total_bytes - 8;
      }
    },
    {
      "comparisons past the end", [] (P p, G g, S, V)
      {
	g->compare_off = p->total_bytes - 8;
      }
    },
    {
      "too many masks", [] (P, G g, S, V)
      {
	g->mask_cnt = ROWSET_EXPR_MAX_MASKS + 1;
      }
    },
    {
      "too many bits", [] (P, G g, S, V)
      {
	g->bits_cnt = ROWSET_EXPR_MAX_BITS + 1;
      }
    },
    {
      "fewer masks than are used", [] (P, G g, S, V)
      {
	g->mask_cnt = 1;
      }
    },
    {
      "fewer bits than are used", [] (P, G g, S, V)
      {
	g->bits_cnt = 1;
      }
    },
    {
      "a level above the highest", [] (P, G g, S s, V)
      {
	s->level = (uint8_t) (g->max_level + 1);
      }
    },
    {
      "level 0", [] (P, G, S s, V)
      {
	s->level = 0;
      }
    },
    {
      "a step of the start that can fail", [] (P, G g, S, V)
      {
	g->start_cnt = 1;
      }
    },
    {
      "the constants are the temporary columns", [] (P, G g, S, V)
      {
	g->fixed_off = g->temps_off;
      }
    },
    {
      "no rowset of the constants", [] (P, G g, S, V)
      {
	g->fixed_off = XASL_PLAN_NULL_OFF;
      }
    },
    {
      "an unknown op", [] (P, G, S s, V)
      {
	s->op = REX_OP_MAX;
      }
    },
    {
      "op 0", [] (P, G, S s, V)
      {
	s->op = 0;
      }
    },
    {
      "a flag the op does not have", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->flags = REX_FLAG_FIRST;
      }
    },
    {
      "a jump back", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_ROWS_NOT_TRUE)->jump = 1;
      }
    },
    {
      "a jump past the end", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_ROWS_NOT_TRUE)->jump = (uint16_t) (g->step_cnt + 1);
      }
    },
    {
      "a jump of a step that has none", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->jump = 5;
      }
    },
    {
      "a filter that jumps elsewhere", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_FILTER_PART)->jump--;
      }
    },
    {
      "the rows of another block", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->rows = 1;
      }
    },
    {
      "a block that writes the mask of the rowset", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_ROWS_NOT_TRUE)->dst = 0;
      }
    },
    {
      "a mask that is not there", [FAR_AWAY] (P, G g, S s, V)
      {
	step_of (g, s, REX_ROWS_NOT_TRUE)->dst = FAR_AWAY;
      }
    },
    {
      "a value that is not there", [FAR_AWAY] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->a = FAR_AWAY;
      }
    },
    {
      "bits that are not there", [FAR_AWAY] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->dst = FAR_AWAY;
      }
    },
    {
      "bits between two numbers", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->dst = 1;
      }
    },
    {
      "bits nobody computed", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_FILTER_PART)->a = step_of (g, s, REX_LE)->dst + 6 * 2;
      }
    },
    {
      "a value nobody computed", [] (P, G g, S s, V v)
      {
	step_of (g, s, REX_LE)->a = value_of (g, v, REX_TEMP);
      }
    },
    {
      "a value of a block that has ended", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_IS_NULL)->a = step_of (g, s, REX_DIV)->dst;
      }
    },
    {
      "a kernel of another type", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->type_id = DB_TYPE_DOUBLE;
      }
    },
    {
      "a type without kernels", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->type_id = DB_TYPE_VARCHAR;
      }
    },
    {
      "an operation into another type", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_DIV)->type_id = DB_TYPE_FLOAT;
      }
    },
    {
      "a widening to a smaller type", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_WIDEN)->type_id = DB_TYPE_DOUBLE;
      }
    },
    {
      "a literal is written", [] (P, G g, S s, V v)
      {
	step_of (g, s, REX_SUB)->dst = value_of (g, v, REX_LITERAL);
      }
    },
    {
      "a bind value is written", [] (P, G g, S s, V v)
      {
	step_of (g, s, REX_SUB)->dst = value_of (g, v, REX_BIND);
      }
    },
    {
      "an outer value is written", [] (P, G g, S s, V v)
      {
	step_of (g, s, REX_SUB)->dst = value_of (g, v, REX_OUTER);
      }
    },
    {
      "a value of the execution from a row", [] (P, G g, S s, V v)
      {
	step_of (g, s, REX_SUB)->dst = value_of (g, v, REX_ONCE);
      }
    },
    {
      "a value of the execution from an outer value", [] (P, G g, S s, V v)
      {
	step_of (g, s, REX_MUL)->a = value_of (g, v, REX_OUTER);
      }
    },
    {
      "a comparison that is not there", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_COMPARE)->aux = g->compare_cnt;
      }
    },
    {
      "aux of a step that has none", [] (P, G g, S s, V)
      {
	step_of (g, s, REX_LE)->aux = 1;
      }
    },
    {
      "an unknown kind of value", [] (P, G, S, V v)
      {
	v->kind = REX_VALUE_KIND_MAX;
      }
    },
    {
      "a column that is not there", [] (P, G, S, V v)
      {
	v->col = 100;
      }
    },
    {
      "a column of another type", [] (P, G, S, V v)
      {
	v->type_id = DB_TYPE_FLOAT;
      }
    },
    {
      "a domain that is not there", [] (P p, G, S, V v)
      {
	v->domain = p->domain_cnt;
      }
    },
    {
      "a column that is deferred now", [] (P, G, S, V v)
      {
	v->deferred = 1;
      }
    },
    {
      "a reserved field of a value", [] (P, G, S, V v)
      {
	v->reserved = 1;
      }
    },
    {
      "a literal past the end", [] (P p, G g, S, V v)
      {
	v[value_of (g, v, REX_LITERAL)].ref = p->total_bytes;
      }
    },
    {
      "an outer value of the node itself", [] (P, G g, S, V v)
      {
	v[value_of (g, v, REX_OUTER)].ref = g->node_id;
      }
    },
    {
      "an outer value of no node", [] (P, G g, S, V v)
      {
	v[value_of (g, v, REX_OUTER)].ref = 99;
      }
    },
    {
      "an outer value of a node without rows", [] (P, G g, S, V v)
      {
	v[value_of (g, v, REX_OUTER)].ref = 0;
      }
    },
    {
      "an outer column that is not there", [] (P, G g, S, V v)
      {
	v[value_of (g, v, REX_OUTER)].outer_col = 9;
      }
    },
    {
      "a literal of another size", [] (P p, G g, S, V v)
      {
	reinterpret_cast<ROWSET_EXPR_LITERAL *> (reinterpret_cast<char *> (p) + v[value_of (g, v, REX_LITERAL)].ref)->size = 2;
      }
    },
    {
      "an unknown comparison", [] (P p, G g, S, V)
      {
	reinterpret_cast<ROWSET_EXPR_COMPARE *> (reinterpret_cast<char *> (p) + g->compare_off)->rel_op = R_EXISTS;
      }
    },
    {
      "a comparison of other types", [] (P p, G g, S, V)
      {
	reinterpret_cast<ROWSET_EXPR_COMPARE *> (reinterpret_cast<char *> (p) + g->compare_off)->source[0] = DB_TYPE_INTEGER;
      }
    },
    {
      "an unknown collation", [] (P p, G g, S, V)
      {
	reinterpret_cast<ROWSET_EXPR_COMPARE *> (reinterpret_cast<char *> (p) + g->compare_off)->collation = 10000;
      }
    },
  };
  std::vector<uint64_t> words ((good->plan->total_bytes + 7) / 8);
  XASL_PLAN_BLOB *const copy = reinterpret_cast<XASL_PLAN_BLOB *> (words.data ());
  std::memcpy (copy, good->plan, good->plan->total_bytes);
  ASSERT_EQ (change_and_validate (copy, [] (XASL_PLAN_BLOB *) {}), NO_ERROR);
  for (const damage &d : damages)
    {
      std::memcpy (copy, good->plan, good->plan->total_bytes);
      EXPECT_EQ (change_and_validate (copy, [&] (XASL_PLAN_BLOB *p)
      {
	ROWSET_EXPR_PROG *g = const_cast<ROWSET_EXPR_PROG *> (rowset_expr_prog (p, 0));
	d.change (p, g, const_cast<ROWSET_EXPR_STEP *> (rowset_expr_steps (p, g)),
		  const_cast<ROWSET_EXPR_VALUE *> (rowset_expr_values (p, g)));
      }), ER_QPROC_CORRUPT_PLAN_BLOB) << d.what;
    }
}

// a cast rounds 1.5; an operand that its consumer wants exactly has an error there
TEST_F (ExprRun, AStrictOperandIsNoCast)
{
  for (const bool strict :
       {
	       false, true
       })
    {
      emitted p (out_of ({ DB_TYPE_DOUBLE, DB_TYPE_INTEGER }, 64), [strict] (ROWSET_EXPR_EMIT *e)
      {
	const int a = rowset_expr_emit_column (e, 0, false, DOUBLE_D);
	const int b = strict ? rowset_expr_emit_cast (e, REX_CALL_CONVERT, DOMAIN_CONVERT_OPERAND, INT_D, a)
		      : rowset_expr_emit_cast (e, REX_CALL_CAST, REX_CAST_PLAIN, INT_D, a);
	(void) rowset_expr_emit_to_column (e, b, 1, INT_D);
      });
      ASSERT_TRUE (p.ok ()) << p.refused ();
      ASSERT_EQ (p.open (), NO_ERROR);
      for (const double value :
	   {
		   2.0, 1.5
	   })
	{
	  p.batch (3, [&] (uint32_t r)
	  {
	    DB_VALUE v;
	    db_make_double (&v, value);
	    p.put (0, r, DOUBLE_D, v);
	  });
	  ASSERT_EQ (p.run (), NO_ERROR);
	  EXPECT_EQ (rowset_expr_has_error (p.x), strict && value == 1.5);
	  if (rowset_expr_has_error (p.x))
	    {
	      EXPECT_EQ (rowset_expr_raise (p.x), RS_ERROR);
	      er_clear ();
	    }
	  else
	    {
	      EXPECT_EQ (p.text (1, 2), "integer 2");
	    }
	}
    }
}

// The compiler of the statement refuses it too; a program does not put them together either
TEST_F (ExprRun, StringsOfTwoCollationsAreNotPutTogether)
{
  const auto domain = [] (int coll_id)
  {
    TP_DOMAIN *dom = tp_domain_construct (DB_TYPE_VARCHAR, nullptr, TP_FLOATING_PRECISION_VALUE, 0, nullptr);
    dom->codeset = (unsigned char) INTL_CODESET_UTF8;
    dom->collation_id = coll_id;
    return tp_domain_cache (dom);
  };
  TP_DOMAIN *const left = domain (LANG_COLL_UTF8_EN_CI);
  for (const bool same :
       {
	       true, false
       })
    {
      TP_DOMAIN *const right = same ? left : domain (LANG_COLL_UTF8_KO_CS);
      emitted p (out_of ({ DB_TYPE_VARCHAR, DB_TYPE_VARCHAR, DB_TYPE_VARCHAR }, 64), [&] (ROWSET_EXPR_EMIT *e)
      {
	ROWSET_EXPR_CALL call = {};
	call.kind = REX_CALL_OPERATOR;
	call.code = T_STRCAT;
	const uint16_t operands[4] = { (uint16_t) rowset_expr_emit_column (e, 0, false, left),
				       (uint16_t) rowset_expr_emit_column (e, 1, false, right), ROWSET_EXPR_NONE, ROWSET_EXPR_NONE
				     };
	const int value = rowset_expr_emit_call (e, &call, left, left, operands, 2, 0);
	(void) rowset_expr_emit_to_column (e, value, 2, left);
      });
      ASSERT_TRUE (p.ok ()) << p.refused ();
      ASSERT_EQ (p.open (), NO_ERROR);
      p.batch (3, [&] (uint32_t r)
      {
	DB_VALUE v;
	db_make_varchar (&v, TP_FLOATING_PRECISION_VALUE, "ab", 2, INTL_CODESET_UTF8, LANG_COLL_UTF8_EN_CI);
	p.put (0, r, left, v);
	db_make_varchar (&v, TP_FLOATING_PRECISION_VALUE, "cd", 2, INTL_CODESET_UTF8, right->collation_id);
	p.put (1, r, right, v);
      });
      ASSERT_EQ (p.run (), NO_ERROR);
      ASSERT_EQ (rowset_expr_has_error (p.x), !same);
      if (!same)
	{
	  EXPECT_EQ (rowset_expr_raise (p.x), RS_ERROR);
	  EXPECT_EQ (er_errid (), ER_QSTR_INCOMPATIBLE_COLLATIONS);
	  er_clear ();
	}
    }
}

TEST_F (ExprRun, AnEnumerationInAConstantCollectionKeepsItsIndex)
{
  DB_VALUE elements, element;
  db_make_enumeration (&element, 3, "c", 1, LANG_SYS_CODESET, LANG_SYS_COLLATION);
  DB_COLLECTION *const set = set_create_sequence (1);
  ASSERT_EQ (set_put_element (set, 0, &element), NO_ERROR);
  db_make_sequence (&elements, set);
  elements.need_clear = true;
  TP_DOMAIN *const domain = tp_domain_resolve_default (DB_TYPE_SEQUENCE);
  {
    emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_SEQUENCE }, 4), [&] (ROWSET_EXPR_EMIT *e)
    {
      (void) rowset_expr_emit_column (e, 0, false, INT_D);
      (void) rowset_expr_emit_to_column (e, rowset_expr_emit_literal (e, &elements, domain), 1, domain);
    });
    ASSERT_TRUE (p.ok ()) << p.refused ();
    ASSERT_EQ (p.open (), NO_ERROR);
    p.batch (1, [&] (uint32_t r)
    {
      p.put_int (0, r, 1);
    });
    ASSERT_EQ (p.run (), NO_ERROR);
    DB_VALUE got, read;
    ASSERT_EQ (rowset_get_dbval (p.x->rs, 1, 0, &got), NO_ERROR);
    ASSERT_EQ (set_get_element (db_get_set (&got), 0, &read), NO_ERROR);
    EXPECT_EQ (DB_VALUE_DOMAIN_TYPE (&read), DB_TYPE_ENUMERATION);
    EXPECT_EQ (db_get_enum_short (&read), 3);
    pr_clear_value (&read);
  }
  pr_clear_value (&elements);
}

// a value for each row that is made of two constants: no loop has a constant on both sides
TEST_F (ExprDamage, ASumOfTwoConstantsForEachRowIsRefused)
{
  emitted p (out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 64), [] (ROWSET_EXPR_EMIT *e)
  {
    static const DB_VALUE one = int_value (1);
    const int a = rowset_expr_emit_column (e, 0, false, INT_D);
    const int sum = rowset_expr_emit_op (e, REX_ADD, INT_D, a, rowset_expr_emit_literal (e, &one, INT_D));
    (void) rowset_expr_emit_to_column (e, sum, 1, INT_D);
  });
  ASSERT_TRUE (p.ok ()) << p.refused ();
  std::vector<uint64_t> words ((p.plan->total_bytes + 7) / 8);
  XASL_PLAN_BLOB *const copy = reinterpret_cast<XASL_PLAN_BLOB *> (words.data ());
  std::memcpy (copy, p.plan, p.plan->total_bytes);
  ASSERT_EQ (change_and_validate (copy, [] (XASL_PLAN_BLOB *) {}), NO_ERROR);
  bool found = false;
  EXPECT_EQ (change_and_validate (copy, [&] (XASL_PLAN_BLOB *plan)
  {
    const ROWSET_EXPR_PROG *prog = rowset_expr_prog (plan, 0);
    ROWSET_EXPR_STEP *steps = const_cast<ROWSET_EXPR_STEP *> (rowset_expr_steps (plan, prog));
    for (uint32_t i = 0; i < prog->step_cnt; i++)
      {
	if (steps[i].op == REX_ADD)
	  {
	    steps[i].a = steps[i].b;
	    found = true;
	  }
      }
  }), ER_QPROC_CORRUPT_PLAN_BLOB);
  EXPECT_TRUE (found);
  er_clear ();
}

TEST_F (ExprDamage, AnOuterValueOfANodeBelowIsRefused)
{
  // the root reads its child, which is not open yet when the root is
  XASL_BLOB_BUILDER builder;
  XASL_PLAN_BLOB *plan = nullptr;
  std::vector<uint64_t> desc = rowset_desc_words (out_of ({ DB_TYPE_INTEGER, DB_TYPE_INTEGER }, 4));
  const ROWSET_DESC *rowset = reinterpret_cast<const ROWSET_DESC *> (desc.data ());
  uint64_t spec = 0;
  uint32_t index;
  for (uint32_t of :
       {
	       1, 2
       })	// a child, and a grandchild
    {
      xasl_blob_builder_init (&builder);
      ROWSET_EXPR_EMIT *e = rowset_expr_emit_new (rowset);
      const int outer = rowset_expr_emit_outer (e, of, 0, INT_D);
      (void) rowset_expr_emit_to_column (e, rowset_expr_emit_op (e, REX_ADD, INT_D, rowset_expr_emit_column (e, 0, false,
					 INT_D), outer),
					 1, INT_D);
      ASSERT_FALSE (rowset_expr_emit_failed (e));
      ASSERT_EQ (rowset_expr_emit_write (e, &builder, &index), NO_ERROR);
      rowset_expr_emit_clear (e);
      const uint32_t root = xasl_blob_builder_node (&builder, XASL_PLAN_NULL_OFF, RS_MOCK_VALUES, &spec, rowset);
      const uint32_t child = xasl_blob_builder_node (&builder, root, RS_MOCK_VALUES, &spec, rowset);
      (void) xasl_blob_builder_node (&builder, child, RS_MOCK_VALUES, &spec, rowset);
      ASSERT_EQ (xasl_blob_builder_finish (&builder, nullptr, &plan), NO_ERROR);
      EXPECT_EQ (xasl_plan_validate (plan, plan->total_bytes), ER_QPROC_CORRUPT_PLAN_BLOB);
      er_clear ();
      db_private_free (nullptr, plan);
    }
}

TEST_F (ExprDamage, WhatIsAcceptedRunsWithoutHarm)
{
  std::unique_ptr<emitted> good = victim ();
  ASSERT_TRUE (good->ok ()) << good->refused ();
  const ROWSET_EXPR_PROG *const prog = rowset_expr_prog (good->plan, 0);
  std::vector<uint64_t> words ((good->plan->total_bytes + 7) / 8);
  XASL_PLAN_BLOB *const copy = reinterpret_cast<XASL_PLAN_BLOB *> (words.data ());
  const std::pair<uint32_t, uint32_t> places[] =
  {
    { prog->step_off, (uint32_t) (prog->step_cnt * sizeof (ROWSET_EXPR_STEP)) },
    { prog->value_off, (uint32_t) (prog->value_cnt * sizeof (ROWSET_EXPR_VALUE)) },
    { good->plan->expr_off, (uint32_t) sizeof (ROWSET_EXPR_PROG) },
  };
  THREAD_ENTRY *const thread_p = thread_get_thread_entry_info ();
  int accepted = 0, refused = 0, ran = 0;
  for (const auto &place : places)
    {
      for (uint32_t at = place.first; at < place.first + place.second; at++)
	{
	  for (int change :
	       {
		       1, 2, 3, 4, 8, 12, 16, 0x80, 0xff
	       })
	    {
	      std::memcpy (copy, good->plan, good->plan->total_bytes);
	      if (change_and_validate (copy, [&] (XASL_PLAN_BLOB *p)
	      {
		reinterpret_cast<unsigned char *> (p)[at] ^= (unsigned char) change;
		}) != NO_ERROR)
	      {
		refused++;
		continue;
	      }
	      accepted++;
	      XASL_PLAN_LINKED *linked = nullptr;
	      QUERY_EXEC_CTX *ctx = nullptr;
	      if (xasl_plan_link (copy, &linked) != NO_ERROR)
		{
		  er_clear ();
		  continue;	// a domain of another type
		}
	      ASSERT_EQ (qexec_ctx_init (thread_p, 0, copy, linked, &ctx), NO_ERROR);
	      std::vector<DB_VALUE> binds = { int_value (3) };
	      ctx->dbvals = binds.data ();
	      ctx->dbval_cnt = 1;
	      ROWSET *const outer = qexec_ctx_node_rowset (ctx, 1);
	      outer->cols[0]->domain = INT_D;
	      put_cell (outer->cols[0], 0, int_value (100));
	      outer->cnt = 1;
	      rowset_mask_fill (outer);
	      ROWSET_EXPR_STATE *const x = ctx->exprs[0];
	      for (uint32_t cnt :
		   {
			   1, 130
		   })
		{
		  if (rowset_expr_open (thread_p, ctx, x) != NO_ERROR)
		    {
		      break;	// a bind value that is not there
		    }
		  rowset_reset (x->rs);
		  for (uint32_t c = 0; c < x->rs->col_cnt; c++)
		    {
		      x->rs->cols[c]->domain = c == 1 ? varchar_20 () : INT_D;
		      for (uint32_t r = 0; r < cnt && x->rs->cols[c]->owner == x->rs; r++)
			{
			  put_cell (x->rs->cols[c], r, c == 1 ? string_value (r % 2 ? "two" : "x") : int_value ((int) r));
			}
		    }
		  x->rs->cnt = (uint16_t) std::min<uint32_t> (cnt, x->rs->cap);
		  rowset_mask_fill (x->rs);
		  ran += rowset_expr_run (thread_p, x) == NO_ERROR;
		  er_clear ();
		}
	      er_clear ();
	      qexec_ctx_destroy (thread_p, ctx);
	      xasl_plan_unlink (linked);
	    }
	}
    }
  std::printf ("%d changes refused, %d accepted, %d runs\n", refused, accepted, ran);
  EXPECT_GT (refused, accepted);
  EXPECT_GT (ran, 0);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExprRunEnv ());
  return RUN_ALL_TESTS ();
}
