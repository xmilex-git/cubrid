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
 * row_source_types.h - the table of the row sources: one row says all of a type (CBRD-28986)
 *
 * It is a list, for the client library lays plans out and dumps them and has no functions of a row source. Each reader
 * expands the columns it needs:
 *   xasl_plan_blob.h	the enumerator RS_<name>; its number is that of the row and lies in a plan
 *   xasl_plan_blob.c	the words, the sizes and whether it passes rows on
 *   qexec_ctx.c	the functions
 *
 * The columns:
 *   name	without RS_
 *   words, options	what a trace, a dump and the crash output call it, and what tells its variants apart
 *   passes_rows	the rows it returns are always those of its children's batches of the moment, so that its columns can be theirs
 *		(RCOL_FLAG_SHARED). False for a type that keeps rows (a sort, a hash table) or takes them from one of several
 *		branches: the batch the column lies in has changed when its rows are read
 *   state, spec	the bytes of its state, which starts with ROW_SOURCE_STATE, and of a node's spec in the plan, 0 for none. A
 *		type without a state cannot be in a plan
 *   vtable	its functions (ROW_SOURCE_VTABLE)
 *
 * To add a type: its row here, its file rs_<name>.c, and what emits it. A faster variant of a type is a type of its own, which
 * the compiler chooses.
 */

#ifndef _ROW_SOURCE_TYPES_H_
#define _ROW_SOURCE_TYPES_H_

/* *INDENT-OFF* */
#if defined (CUBRID_UNIT_TEST_ENABLED)
/* unit_tests/exec: a leaf that returns numbered rows, and a node that returns the rows of its children, one child after another.
 * A test gives their sizes and their functions (exec_test_set_rs_vtable ()) */
#define ROW_SOURCE_TEST_TYPES(X) \
  X (MOCK_VALUES, "MOCK", "VALUES", false, 0, 0, qexec_Rs_nothing) \
  X (MOCK_CAPTURE, "CAPTURE", "", false, 0, 0, qexec_Rs_nothing)
#else
#define ROW_SOURCE_TEST_TYPES(X)
#endif

/*   name, words, options, passes_rows, state, spec, vtable */
#define ROW_SOURCE_TYPES(X) \
  X (INVALID, "UNKNOWN", "", false, 0, 0, qexec_Rs_nothing) \
  /* runs a legacy XASL tree; removed with the legacy executor (CBRD-28951) */ \
  X (LEGACY_XASL_BRIDGE, "ROW EXECUTOR", "", false, sizeof (RS_LEGACY_BRIDGE_STATE), sizeof (RS_LEGACY_BRIDGE_SPEC), rs_Legacy_bridge_vtable) \
  ROW_SOURCE_TEST_TYPES (X)
/* *INDENT-ON* */

#endif /* _ROW_SOURCE_TYPES_H_ */
