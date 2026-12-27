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
 * rowset_expr_emit.h - writes a program (rowset_expr_plan.h) step by step (CBRD-28933)
 *
 * It knows no tree of the compiler: who walks one calls it in the order in which the row path computes a row, for that is
 * the order of the errors. A call gives the number of what it made, or REX_NOTHING when the program cannot be made; then
 * nothing of it gets into the plan, and the caller leaves the statement to the legacy executor. What a value or a condition
 * is computed for is settled by the blocks:
 *
 *   bits = condition a
 *   rowset_expr_emit_begin (e, REX_ROWS_NOT_FALSE, bits, NONE)	the right side of AND: for the rows where a is not FALSE
 *   bits2 = condition b
 *   rowset_expr_emit_logic (e, REX_AND, bits, bits2)
 *   rowset_expr_emit_end (e)
 *
 *   rows = rowset_expr_emit_bits (e)				XOR: both sides run, whatever the other one gives
 *   rowset_expr_emit_begin (e, REX_ROWS_ALL, rows), bits = condition a, rowset_expr_emit_end (e)
 *   rowset_expr_emit_begin (e, REX_ROWS_AGAIN, rows), bits2 = condition b, rowset_expr_emit_end (e)
 *   rowset_expr_emit_logic (e, REX_XOR, bits, bits2)
 *
 *   rowset_expr_emit_begin (e, REX_ROWS_NOT_NULL, value)		the right operand of an operator that needs its left one
 *   value2 = operand b
 *   rowset_expr_emit_end (e, value2)
 *   rowset_expr_emit_call (e, .., { value, value2 }, 2)
 *
 * An operation that was made before for at least the same rows is not made again: its value is given. That is so when the
 * block it was made in is around the block of the moment. (A CASE is made again: its value has more than one step.) What
 * rowset_expr_emit_read () makes is made again too, for each place reads or changes something of its own; but for what is
 * read once for the execution.
 *
 * The memory is the private one of the caller, until rowset_expr_emit_clear ().
 */

#ifndef _ROWSET_EXPR_EMIT_H_
#define _ROWSET_EXPR_EMIT_H_

#include <stdint.h>

#include "rowset_expr_plan.h"
#include "xasl_blob_builder.h"

struct tp_domain;

#define REX_NOTHING (-1)

typedef struct rowset_expr_emit ROWSET_EXPR_EMIT;

extern ROWSET_EXPR_EMIT *rowset_expr_emit_new (const ROWSET_DESC * rowset);
extern void rowset_expr_emit_clear (ROWSET_EXPR_EMIT * e);
extern bool rowset_expr_emit_failed (const ROWSET_EXPR_EMIT * e);

/* the depth of the node whose steps follow, from 1 */
extern void rowset_expr_emit_level (ROWSET_EXPR_EMIT * e, int level);

extern int rowset_expr_emit_column (ROWSET_EXPR_EMIT * e, uint32_t col, bool deferred, struct tp_domain *domain);
extern int rowset_expr_emit_outer (ROWSET_EXPR_EMIT * e, uint32_t node_id, uint32_t col, struct tp_domain *domain);
extern int rowset_expr_emit_bind (ROWSET_EXPR_EMIT * e, uint32_t position, struct tp_domain *domain);
extern int rowset_expr_emit_literal (ROWSET_EXPR_EMIT * e, const DB_VALUE * value, struct tp_domain *domain);
extern int rowset_expr_emit_op (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, struct tp_domain *domain, int a, int b);
extern int rowset_expr_emit_read (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, struct tp_domain *domain, int a, int b,
				  int aux, uint8_t flags, bool once);
extern int rowset_expr_emit_case (ROWSET_EXPR_EMIT * e, struct tp_domain *domain);
extern int rowset_expr_emit_copy (ROWSET_EXPR_EMIT * e, int dst, int a);
extern int rowset_expr_emit_boolean (ROWSET_EXPR_EMIT * e, int bits, struct tp_domain *domain);
extern int rowset_expr_emit_collection (ROWSET_EXPR_EMIT * e, struct tp_domain *domain, const uint16_t * operands,
					int cnt, bool sorted);
extern int rowset_expr_emit_cast (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_CALL_KIND kind, int how, struct tp_domain *domain,
				  int a);
extern int rowset_expr_emit_call (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_CALL * call, struct tp_domain *call_domain,
				  struct tp_domain *domain, const uint16_t * operands, int cnt, uint8_t flags);
extern void rowset_expr_emit_name_error (ROWSET_EXPR_EMIT * e, int error);
extern int rowset_expr_emit_to_column (ROWSET_EXPR_EMIT * e, int value, uint32_t col, struct tp_domain *domain);

extern int rowset_expr_emit_compare (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int a, int b);
extern int rowset_expr_emit_compare_by (ROWSET_EXPR_EMIT * e, const ROWSET_EXPR_COMPARE * compare,
					struct tp_domain *target, int a, int b);
extern int rowset_expr_emit_like (ROWSET_EXPR_EMIT * e, int a, int b, int escape);
extern int rowset_expr_emit_test_of (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int a, int b, int aux, uint8_t flags);
extern int rowset_expr_emit_is_null (ROWSET_EXPR_EMIT * e, int a);
extern int rowset_expr_emit_bits (ROWSET_EXPR_EMIT * e);
extern void rowset_expr_emit_is (ROWSET_EXPR_EMIT * e, int bits, DB_LOGICAL what);
extern void rowset_expr_emit_logic (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int bits, int other);
extern void rowset_expr_emit_free_bits (ROWSET_EXPR_EMIT * e, int bits);

extern void rowset_expr_emit_begin (ROWSET_EXPR_EMIT * e, ROWSET_EXPR_OP op, int a, uint8_t flags = 0);
extern void rowset_expr_emit_end (ROWSET_EXPR_EMIT * e, int right_operand);
extern void rowset_expr_emit_filter (ROWSET_EXPR_EMIT * e, int bits, int *unknown_so_far, bool last);

extern int rowset_expr_emit_type (const ROWSET_EXPR_EMIT * e, int value);
extern int rowset_expr_emit_write (ROWSET_EXPR_EMIT * e, XASL_BLOB_BUILDER * builder, uint32_t * index);

#if defined (CUBRID_UNIT_TEST_ENABLED)
extern int rowset_expr_emit_test (ROWSET_EXPR_EMIT * e, struct tp_domain *domain, int a, int aux, uint32_t flags = 0);
#endif

#endif /* _ROWSET_EXPR_EMIT_H_ */
