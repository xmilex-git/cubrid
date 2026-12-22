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
 * exec_mock_rs.hpp - row sources a test drives: RS_MOCK_VALUES and RS_MOCK_CAPTURE
 *
 * RS_MOCK_VALUES is a leaf whose spec (mock_values_spec) says how many rows a pass returns, from which value, and
 * where it fails. RS_MOCK_CAPTURE returns the rows of its children, opening each child when the one before it ends.
 * Both fill the rowset their parent passes (out), whose column 0 is a BIGINT (mock_out): a call returns up to
 * max_rows rows, numbered on from the value of the row before.
 *
 * Each call logs one event of this thread into a fixed array, so the log itself allocates nothing:
 * o open, n next, f the fast next a node swaps in, c close_pass, s save_cursor, r restore_cursor, x release.
 * register_mocks () installs both types; build plans after it, since the builder sizes states by the types' sizes.
 */

#ifndef _EXEC_MOCK_RS_HPP_
#define _EXEC_MOCK_RS_HPP_

#include <cstdint>
#include <cstdlib>
#include <string>

#include "dbtype_def.h"
#include "error_manager.h"
#include "exec_mem_mgr.h"
#include "exec_plan_builder.hpp"
#include "qexec_ctx.h"
#include "rowset.h"

namespace exec_test
{
  struct mock_values_spec
  {
    uint32_t rows;		// rows a pass returns
    uint32_t first_value;	// the value of the first row; each next row adds 1
    uint32_t fail_open;		// open fails
    uint32_t fail_at_row;	// the row whose next fails, counted from 1; 0 for none
    uint32_t swap_after;	// next_fn becomes the fast one after this many rows; 0 for never
    uint32_t use_buffer;	// open allocates a work buffer if it has none; release frees it
    uint32_t budget_bytes;	// open acquires a sort budget of this many bytes if it has none; release gives it back
  };

  struct mock_values_state
  {
    ROW_SOURCE_STATE base;
    uint32_t emitted;
    char *buffer;
    OP_MEM_BUDGET budget;
  };

  struct mock_capture_state
  {
    ROW_SOURCE_STATE base;
    ROW_SOURCE_STATE *current;	// the child it pulls from
  };

  // the output rowset of a mock node: one BIGINT column
  inline out_shape mock_out (uint16_t cap = 1)
  {
    return out_of ({ DB_TYPE_BIGINT }, cap);
  }

  inline int64_t mock_row_value (const ROWSET *rs, uint32_t row)
  {
    return *static_cast<const int64_t *> (rowset_fixed (&rs->cols[0], row));
  }

  struct mock_event
  {
    char kind;
    uint32_t node_id;
  };

  static thread_local mock_event mock_log[1024];
  static thread_local uint32_t mock_log_count;	// events since mock_log_clear (), also those past the array
  static thread_local uint32_t mock_buffer_allocs;
  static thread_local uint32_t mock_buffer_frees;

  inline void mock_log_event (char kind, const ROW_SOURCE_STATE *state)
  {
    if (mock_log_count < sizeof (mock_log) / sizeof (mock_log[0]))
      {
	mock_log[mock_log_count] = mock_event { kind, state->plan->node_id };
      }
    mock_log_count++;
  }

  inline void mock_log_clear ()
  {
    mock_log_count = 0;
    mock_buffer_allocs = 0;
    mock_buffer_frees = 0;
  }

  // the logged events of the given kinds, as "<kind><node_id>" separated by spaces: "o0 o1 x1"
  inline std::string mock_trace (const char *kinds)
  {
    std::string trace;
    for (uint32_t i = 0; i < mock_log_count && i < sizeof (mock_log) / sizeof (mock_log[0]); i++)
      {
	if (std::string (kinds).find (mock_log[i].kind) != std::string::npos)
	  {
	    trace += (trace.empty () ? "" : " ") + std::string (1, mock_log[i].kind) + std::to_string (mock_log[i].node_id);
	  }
      }
    return trace;
  }

  inline int mock_fail ()
  {
    er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
    return ER_GENERIC_ERROR;
  }

  inline const mock_values_spec *mock_values_spec_of (QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    return static_cast<const mock_values_spec *> (qexec_rs_spec (ctx, state));
  }

  inline int mock_values_open (THREAD_ENTRY *, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    mock_values_state *s = reinterpret_cast<mock_values_state *> (state);
    const mock_values_spec *spec = mock_values_spec_of (ctx, state);

    mock_log_event ('o', state);
    if (spec->fail_open)
      {
	return mock_fail ();
      }
    if (spec->use_buffer && s->buffer == nullptr)
      {
	s->buffer = static_cast<char *> (std::malloc (4096));
	mock_buffer_allocs++;
      }
    if (spec->budget_bytes != 0 && s->budget.mgr == nullptr)
      {
	exec_mem_budget_acquire (&ctx->mem_mgr, &s->budget, OP_BUDGET_SORT, spec->budget_bytes / 2, spec->budget_bytes);
      }
    s->emitted = 0;
    return NO_ERROR;
  }

  inline RS_STATUS mock_values_step (QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, char kind, ROWSET *out,
				     uint32_t max_rows)
  {
    mock_values_state *s = reinterpret_cast<mock_values_state *> (state);
    const mock_values_spec *spec = mock_values_spec_of (ctx, state);
    ROWSET_COL *col = &out->cols[0];

    mock_log_event (kind, state);
    rowset_reset (out);
    while (out->cnt < max_rows && out->cnt < out->cap && s->emitted < spec->rows)
      {
	if (spec->fail_at_row == s->emitted + 1)
	  {
	    (void) mock_fail ();
	    return RS_ERROR;
	  }
	static_cast<int64_t *> (col->data)[out->cnt] = spec->first_value + s->emitted;
	col->null_bits[out->cnt / 64] &= ~ ((uint64_t) 1 << (out->cnt % 64));
	out->cnt++;
	s->emitted++;
      }
    rowset_mask_fill (out);
    return out->cnt > 0 ? RS_MORE : RS_EOF;
  }

  inline RS_STATUS mock_values_next_fast (THREAD_ENTRY *, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, ROWSET *out,
					  uint32_t max_rows)
  {
    return mock_values_step (ctx, state, 'f', out, max_rows);
  }

  inline RS_STATUS mock_values_next (THREAD_ENTRY *, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, ROWSET *out,
				     uint32_t max_rows)
  {
    const mock_values_state *s = reinterpret_cast<mock_values_state *> (state);
    const uint32_t swap_after = mock_values_spec_of (ctx, state)->swap_after;
    const uint32_t before = s->emitted;
    const RS_STATUS status = mock_values_step (ctx, state, 'n', out, max_rows);
    if (status == RS_MORE && swap_after != 0 && before < swap_after && s->emitted >= swap_after)
      {
	state->next_fn = mock_values_next_fast;
      }
    return status;
  }

  inline int mock_values_close_pass (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    mock_log_event ('c', state);
    return NO_ERROR;
  }

  inline int mock_values_save (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    mock_log_event ('s', state);
    return NO_ERROR;
  }

  inline int mock_values_restore (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    mock_log_event ('r', state);
    return NO_ERROR;
  }

  inline void mock_values_release (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    mock_values_state *s = reinterpret_cast<mock_values_state *> (state);

    mock_log_event ('x', state);
    if (s->buffer != nullptr)
      {
	std::free (s->buffer);
	s->buffer = nullptr;
	mock_buffer_frees++;
      }
    exec_mem_budget_release (&s->budget);
  }

  inline int mock_capture_open (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    mock_capture_state *s = reinterpret_cast<mock_capture_state *> (state);

    mock_log_event ('o', state);
    s->current = state->first_child;
    return s->current != nullptr ? qexec_rs_open (thread_p, ctx, s->current) : NO_ERROR;
  }

  inline RS_STATUS mock_capture_next (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
				      ROWSET *out, uint32_t max_rows)
  {
    mock_capture_state *s = reinterpret_cast<mock_capture_state *> (state);

    while (s->current != nullptr)
      {
	const RS_STATUS status = s->current->next_fn (thread_p, ctx, s->current, out, max_rows);
	if (status != RS_EOF)
	  {
	    return status;
	  }
	if (qexec_rs_close_pass (thread_p, ctx, s->current) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	s->current = s->current->next_sibling;
	if (s->current != nullptr && qexec_rs_open (thread_p, ctx, s->current) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
      }
    return RS_EOF;
  }

  inline int mock_capture_close_pass (THREAD_ENTRY *thread_p, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    mock_capture_state *s = reinterpret_cast<mock_capture_state *> (state);

    mock_log_event ('c', state);
    return s->current != nullptr ? qexec_rs_close_pass (thread_p, ctx, s->current) : NO_ERROR;
  }

  static const ROW_SOURCE_VTABLE mock_values_vtable =
  {
    mock_values_open, mock_values_next, mock_values_close_pass,
    mock_values_save, mock_values_restore, mock_values_release
  };

  // no save, restore or release: the release list and the saves skip it
  static const ROW_SOURCE_VTABLE mock_capture_vtable =
  {
    mock_capture_open, mock_capture_next, mock_capture_close_pass, nullptr, nullptr,
    nullptr
  };

  inline void register_mocks ()
  {
    exec_test_set_rs_vtable (RS_MOCK_VALUES, &mock_values_vtable);
    exec_test_set_rs_size (RS_MOCK_VALUES, sizeof (mock_values_state), sizeof (mock_values_spec));
    exec_test_set_rs_vtable (RS_MOCK_CAPTURE, &mock_capture_vtable);
    exec_test_set_rs_size (RS_MOCK_CAPTURE, sizeof (mock_capture_state), 0);
  }
}

#endif /* _EXEC_MOCK_RS_HPP_ */
