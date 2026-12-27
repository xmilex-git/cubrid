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
 * rowset_expr_steps.h - the table of the steps of a program: one row says all of a step (CBRD-28986)
 *
 * It is a list, for the client library has the check and the dump of a program and no loops. Each reader expands the columns
 * it needs:
 *   rowset_expr_plan.h	the enumerator REX_<name>; its number is that of the row
 *   rowset_expr_plan.c	rowset_expr_step_facts (): the name, the shape, the flags, the facts, the effects and the check
 *   rowset_expr.c	the loops, chosen one time at the link
 *
 * The columns:
 *   name	without REX_; a dump prints it
 *   dst, a, b, aux	what the fields of the step name (REX_OPERAND)
 *   flags	the REX_FLAG_* it may have
 *   facts	REX_STEP_*
 *   effects	what it does beside computing (ROWSET_EXPR_*). An operator or a function says it itself (REX_CALL)
 *   check	whether the types of its values fit it: a function of rowset_expr_plan.c
 *   loops	what runs it: REX_LOOPS (batch, row) for a step that runs one way, else a function that chooses by the types.
 *		A step without a loop for one row names rowset_expr_row_by_batch
 *
 * To add a step: its row here, its loops in the file of its family, and what emits it (rowset_expr_emit.h). A check that no
 * other step has goes into rowset_expr_plan.c.
 */

#ifndef _ROWSET_EXPR_STEPS_H_
#define _ROWSET_EXPR_STEPS_H_

#define REX_STEP_ROWS        0x1	/* it makes the rows of a block, and jumps */
#define REX_STEP_FILTER      0x2	/* ... those of the rowset itself: it is in no block */
#define REX_STEP_BOTH_SIDES  0x4	/* ... of a side of XOR: the bits that its block computes stay known behind it */
#define REX_STEP_GIVES_B     0x8	/* ... whose value b is known behind the block, NULL for the rows it left out */
#define REX_STEP_IN_PLACE    0x10	/* it reads the bits dst too */
#define REX_STEP_NUMBERS     0x20	/* it reads or makes numbers (ROWSET_TYPE_NUMBERS), or looks at their NULLs alone */
#define REX_STEP_COMPUTES    0x40	/* its value comes from its operands alone: it can be computed once, or for a constant */
#define REX_STEP_OPERANDS    0x80	/* ... from those that its operands name */
#define REX_STEP_STATEMENT   0x100	/* its value is one of the statement or the session: it can be read once */
#define REX_STEP_CONSTANT    0x200	/* its dst can be constant for a batch or longer: it runs one time for that */
#define REX_STEP_TYPED       0x400	/* it has loops for each type, and names that of its operands */

/* *INDENT-OFF* */
#if defined (CUBRID_UNIT_TEST_ENABLED)
#define ROWSET_EXPR_TEST_STEPS(X) \
  X (TEST, VALUE, VALUE, NO, ANY, 0xFF, REX_STEP_CONSTANT, 0, rex_check_any, REX_LOOPS (rex_test, rowset_expr_row_by_batch))
#else
#define ROWSET_EXPR_TEST_STEPS(X)
#endif

/*   name, dst, a, b, aux, flags, facts, effects, check, loops */
#define ROWSET_EXPR_STEPS(X) \
  X (INVALID, NO, NO, NO, NO, 0, 0, 0, rex_check_any, REX_LOOPS (rowset_expr_no_step, rowset_expr_row_by_batch)) \
  /* the rows; each jumps when no row is left */ \
  X (FILTER_PART, BITS, BITS, NO, NO, REX_FLAG_FIRST, REX_STEP_ROWS | REX_STEP_FILTER, 0, rex_check_any, REX_LOOPS (rex_filter_part, rex_row_filter_part)) \
  X (FILTER_LAST, NO, BITS, BITS_OR_NONE, NO, 0, REX_STEP_ROWS | REX_STEP_FILTER, 0, rex_check_any, REX_LOOPS (rex_filter_last, rex_row_filter_last)) \
  X (ROWS_NOT_FALSE, MASK, BITS, NO, NO, 0, REX_STEP_ROWS, 0, rex_check_any, REX_LOOPS (rex_rows_not_false, rex_row_not_false)) \
  X (ROWS_NOT_TRUE, MASK, BITS, NO, NO, 0, REX_STEP_ROWS, 0, rex_check_any, REX_LOOPS (rex_rows_not_true, rex_row_not_true)) \
  X (ROWS_TRUE, MASK, BITS, NO, NO, 0, REX_STEP_ROWS, 0, rex_check_any, REX_LOOPS (rex_rows_true, rex_row_true)) \
  X (ROWS_ALL, MASK, BITS, NO, NO, 0, REX_STEP_ROWS | REX_STEP_BOTH_SIDES, 0, rex_check_any, REX_LOOPS (rex_rows_all, rex_row_all)) \
  X (ROWS_AGAIN, MASK, BITS, NO, NO, 0, REX_STEP_ROWS | REX_STEP_BOTH_SIDES, 0, rex_check_any, REX_LOOPS (rex_rows_again, rex_row_again)) \
  X (ROWS_NULL, MASK, VALUE, NO, NO, 0, REX_STEP_ROWS, 0, rex_check_any, REX_LOOPS (rex_rows_null, rex_row_null)) \
  X (ROWS_ELEMENTS, MASK, VALUE, VALUE_OR_NONE, NO, 0, REX_STEP_ROWS | REX_STEP_GIVES_B, 0, rex_check_set_a, REX_LOOPS (rex_rows_elements, rex_row_elements)) \
  X (ROWS_NOT_NULL, MASK, VALUE, VALUE_OR_NONE, NO, REX_FLAG_CONCAT, REX_STEP_ROWS | REX_STEP_GIVES_B | REX_STEP_NUMBERS, 0, rex_check_any, REX_LOOPS (rex_rows_not_null, rex_row_not_null)) \
  /* conditions: into the bits dst */ \
  X (AND, BITS, BITS, NO, NO, 0, REX_STEP_IN_PLACE, 0, rex_check_any, REX_LOOPS (rex_and, rex_row_and)) \
  X (OR, BITS, BITS, NO, NO, 0, REX_STEP_IN_PLACE, 0, rex_check_any, REX_LOOPS (rex_or, rex_row_or)) \
  X (NOT, BITS, BITS, NO, NO, 0, 0, 0, rex_check_any, REX_LOOPS (rex_not, rex_row_not)) \
  X (XOR, BITS, BITS, NO, NO, 0, REX_STEP_IN_PLACE, 0, rex_check_any, REX_LOOPS (rex_xor, rex_row_xor)) \
  X (IS, BITS, BITS, NO, CODE, 0, 0, 0, rex_check_is, REX_LOOPS (rex_is, rowset_expr_row_by_batch)) \
  X (IS_NULL, BITS, VALUE, NO, NO, 0, 0, 0, rex_check_any, REX_LOOPS (rex_is_null, rex_row_is_null)) \
  X (IS_NULL_OBJECT, BITS, VALUE, NO, NO, 0, 0, ROWSET_EXPR_NO_PAGE, rex_check_object, REX_LOOPS (rex_is_null_object, rex_is_null_object_row)) \
  X (EXISTS, BITS, VALUE, NO, NO, 0, 0, 0, rex_check_set_a, REX_LOOPS (rex_exists, rex_exists_row)) \
  X (SUBSET, BITS, VALUE, VALUE, CODE, 0, 0, 0, rex_check_subset, REX_LOOPS (rex_subset, rex_subset_row)) \
  X (SOME, BITS, VALUE, VALUE, COMPARISON, 0, 0, 0, rex_check_set_b, REX_LOOPS (rex_some, rex_some_row)) \
  X (LIKE, BITS, VALUE, VALUE, COMPARISON, 0, 0, 0, rex_check_like, REX_LOOPS (rex_like, rowset_expr_row_by_batch)) \
  X (RLIKE, BITS, VALUE, VALUE, REGEX, REX_FLAG_CASE, 0, 0, rex_check_any, REX_LOOPS (rex_rlike, rex_rlike_row)) \
  X (EQ, BITS, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS, 0, rex_check_compared, rex_loops_eq) \
  X (NE, BITS, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS, 0, rex_check_compared, rex_loops_ne) \
  X (LT, BITS, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS, 0, rex_check_compared, rex_loops_lt) \
  X (LE, BITS, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS, 0, rex_check_compared, rex_loops_le) \
  X (NULLSAFE_EQ, BITS, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS, 0, rex_check_compared, rex_loops_eq) \
  X (COMPARE, BITS, VALUE, VALUE, COMPARISON, 0, 0, 0, rex_check_decided, REX_LOOPS (rex_compare, rex_row_compare)) \
  X (NAME_ERROR, NO, NO, NO, CODE, 0, 0, 0, rex_check_name_error, REX_LOOPS (rex_name_error, rex_name_error_row)) \
  /* values: into the value dst */ \
  X (LOAD, NO, VALUE, NO, NO, 0, 0, 0, rex_check_load, REX_LOOPS (rex_load, rowset_expr_row_by_batch)) \
  X (SET_NULL, VALUE, NO, NO, NO, 0, 0, 0, rex_check_any, REX_LOOPS (rex_set_null, rowset_expr_row_by_batch)) \
  X (COPY, VALUE, VALUE, NO, NO, 0, REX_STEP_COMPUTES, 0, rex_check_copy, REX_LOOPS (rex_copy, rowset_expr_row_by_batch)) \
  X (WIDEN, VALUE, VALUE, NO, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS | REX_STEP_COMPUTES | REX_STEP_CONSTANT, 0, rex_check_widen, rex_loops_widen) \
  X (ADD, VALUE, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS | REX_STEP_COMPUTES | REX_STEP_CONSTANT, 0, rex_check_arith, rex_loops_add) \
  X (SUB, VALUE, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS | REX_STEP_COMPUTES | REX_STEP_CONSTANT, 0, rex_check_arith, rex_loops_sub) \
  X (MUL, VALUE, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS | REX_STEP_COMPUTES | REX_STEP_CONSTANT, 0, rex_check_arith, rex_loops_mul) \
  X (DIV, VALUE, VALUE, VALUE, NO, 0, REX_STEP_TYPED | REX_STEP_NUMBERS | REX_STEP_COMPUTES | REX_STEP_CONSTANT, 0, rex_check_arith, rex_loops_div) \
  X (BOOLEAN, VALUE, BITS, NO, NO, 0, 0, 0, rex_check_integer, REX_LOOPS (rex_boolean, rex_row_boolean)) \
  X (CAST, VALUE, VALUE, NO, CALLED, 0, REX_STEP_COMPUTES | REX_STEP_CONSTANT, 0, rex_check_cast, REX_LOOPS (rex_cast, rowset_expr_row_by_batch)) \
  X (COLLECTION, VALUE, OPERANDS, OPERANDS, NO, REX_FLAG_SORTED, REX_STEP_OPERANDS | REX_STEP_CONSTANT, 0, rex_check_set_dst, REX_LOOPS (rex_collection, rowset_expr_row_by_batch)) \
  X (CALL, VALUE, OPERANDS, OPERANDS, CALLED, REX_FLAG_CONCAT, REX_STEP_OPERANDS | REX_STEP_CONSTANT, 0, rex_check_called, REX_LOOPS (rex_call, rowset_expr_row_by_batch)) \
  /* values that are not made from the operands alone */ \
  X (NEXT_VALUE, VALUE, VALUE, VALUE, VALUE, 0, REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_NO_PAGE, rex_check_next_value, REX_LOOPS (rex_serial, rowset_expr_row_by_batch)) \
  X (CURRENT_VALUE, VALUE, VALUE, VALUE, NO, 0, REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_NO_PAGE, rex_check_serial, REX_LOOPS (rex_serial, rowset_expr_row_by_batch)) \
  X (SET_VARIABLE, VALUE, VALUE, VALUE, NO, 0, REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION, rex_check_set_variable, REX_LOOPS (rex_set_variable, rowset_expr_row_by_batch)) \
  X (GET_VARIABLE, VALUE, VALUE, NO, NO, 0, REX_STEP_STATEMENT | REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION, rex_check_get_variable, REX_LOOPS (rex_get_variable, rowset_expr_row_by_batch)) \
  X (ROW_COUNT, VALUE, NO, NO, NO, 0, REX_STEP_STATEMENT | REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION, rex_check_integer, REX_LOOPS (rex_session, rowset_expr_row_by_batch)) \
  X (LAST_INSERT_ID, VALUE, NO, NO, NO, 0, REX_STEP_STATEMENT | REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER | ROWSET_EXPR_SESSION, rex_check_numeric, REX_LOOPS (rex_session, rowset_expr_row_by_batch)) \
  X (RAND_ONCE, VALUE, NO, NO, NO, 0, REX_STEP_STATEMENT | REX_STEP_CONSTANT, 0, rex_check_rand_once, REX_LOOPS (rex_rand, rowset_expr_row_by_batch)) \
  X (RAND, VALUE, VALUE_OR_NONE, NO, NO, REX_FLAG_NULL_IS_RAND, REX_STEP_CONSTANT, 0, rex_check_rand, REX_LOOPS (rex_rand, rowset_expr_row_by_batch)) \
  X (RAND_SEQUENCE, VALUE, VALUE, NO, GENERATOR, REX_FLAG_NULL_IS_RAND, REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER, rex_check_rand, REX_LOOPS (rex_rand, rowset_expr_row_by_batch)) \
  X (SYS_GUID, VALUE, NO, NO, NO, 0, REX_STEP_CONSTANT, 0, rex_check_varchar, REX_LOOPS (rex_sys_guid, rowset_expr_row_by_batch)) \
  X (MAKE_FILE, VALUE, VALUE, NO, NO, 0, REX_STEP_CONSTANT, ROWSET_EXPR_ROW_ORDER, rex_check_file, REX_LOOPS (rex_make_file, rowset_expr_row_by_batch)) \
  ROWSET_EXPR_TEST_STEPS (X)
/* *INDENT-ON* */

#endif /* _ROWSET_EXPR_STEPS_H_ */
