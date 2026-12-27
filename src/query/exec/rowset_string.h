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
 * rowset_string.h - compare, hash and match the strings of rowset columns by one rule (CBRD-28989)
 *
 * Every operator settles the rule of its strings here once, before the rows, and gives it to each batch:
 *
 *   rowset_str_cmp_settle (compare, domain of a, domain of b, &rule)	how two columns compare and hash
 *   rowset_str_compare (&rule, op, a, b, rows, cnt, is_true, is_unknown, &row)	a term of a condition
 *   rowset_str_hash (&rule, a, rows, cnt, hash, &row)		a key of a hash table or of an IN list
 *   rowset_str_like_settle (domain of the string, domain of the pattern, &like)
 *   rowset_str_like (&like, string, pattern, escape, rows, cnt, is_true, is_unknown, &row)
 *
 * - The hash is the rule's, not the column's: strings the rule finds equal hash alike on both sides, whatever the
 *   collations of the columns are. It is what mht_valhash64 () gives for a value of the rule's collation.
 * - There is no sort key here: a sort takes lang_sort_key_put () where lang_sort_key_kind () has a key, and compares
 *   with the collation's fastcmp where it has none (expansions, contractions, EUC-KR).
 * - rows is the caller's mask, a part of the active rows: who evaluates OR or CASE for some of the rows keeps them in a
 *   mask of its own (rowset.h). The caller materializes a deferred column before.
 * - A result is two bitmaps, for UNKNOWN is not FALSE. The words of [0, cnt) are written; a row that is FALSE or not in
 *   rows has no bit in either. An error ends the batch at the first row that raises it, which the call gives; the results
 *   of the rows before it are written, for the caller can still need them.
 *
 * The domains are those of the values. A bind value can have another one than the compiler expected: a VARCHAR given
 * for a CHAR (n) stays a VARCHAR, so its trailing spaces count (with ignore_trailing_space off), though DOMAIN_COMPARE
 * names a CHAR. So a pair with a bind value is settled at the start of the execution, with the domain of the value, which
 * its constant column takes too; any other pair is settled when the plan is linked. Nothing changes a rule after that.
 *
 * What the loops do not take goes to the call the row path makes, eval_compare_values_resolved () or db_string_like (),
 * with its results and its errors:
 * - a pair whose comparison is not DIRECT (a conversion, collations that do not merge, a type left to the data), and
 *   one whose values are of two codesets; so a and b may be columns of any type;
 * - a slice with a flag, which is not its bytes: RCOL_SLICE_ENCODED and RCOL_SLICE_MAX;
 * - LIKE with an escape.
 */

#ifndef _ROWSET_STRING_H_
#define _ROWSET_STRING_H_

#include <stdint.h>

#include "intl_support.h"
#include "rowset.h"
#include "string_opfunc.h"
#include "xasl_rel_op.hpp"

struct DOMAIN_COMPARE;
struct lang_collation;

typedef struct rowset_str_cmp
{
  const DOMAIN_COMPARE *compare;	/* the comparison the compiler decided; it lives as long as the rule */
  const struct lang_collation *coll;	/* compares and hashes; NULL: every row makes the row call */
  bool ti;			/* trailing spaces are ignored */
  bool length_tells;		/* strings of two lengths are never equal */
} ROWSET_STR_CMP;

typedef struct rowset_str_like
{
  QSTR_LIKE_MATCH_FN match;	/* NULL: every row makes the row call */
  INTL_CODESET codeset;
  int coll_id;
} ROWSET_STR_LIKE;

extern void rowset_str_cmp_settle (const DOMAIN_COMPARE * compare, const struct tp_domain *domain_a,
				   const struct tp_domain *domain_b, ROWSET_STR_CMP * rule);
extern int rowset_str_compare (const ROWSET_STR_CMP * rule, REL_OP op, const ROWSET_COL * a, const ROWSET_COL * b,
			       const ROWSET_MASK * rows, uint32_t cnt, uint64_t * is_true, uint64_t * is_unknown,
			       uint32_t * error_row);
extern int rowset_str_compare_row (const ROWSET_STR_CMP * rule, REL_OP op, const ROWSET_COL * a, const ROWSET_COL * b,
				   uint64_t * is_true, uint64_t * is_unknown);
extern bool rowset_str_weighs_bytes (const ROWSET_STR_CMP * rule);
extern int rowset_str_plain (const ROWSET_COL * col, uint32_t row, ROWSET_SLICE * plain);
extern int rowset_str_hash (const ROWSET_STR_CMP * rule, const ROWSET_COL * col, const ROWSET_MASK * rows,
			    uint32_t cnt, uint64_t * hash, uint32_t * error_row);
extern void rowset_str_like_settle (const struct tp_domain *src, const struct tp_domain *pattern,
				    ROWSET_STR_LIKE * like);
extern int rowset_str_like (const ROWSET_STR_LIKE * like, const ROWSET_COL * src, const ROWSET_COL * pattern,
			    const ROWSET_COL * escape, const ROWSET_MASK * rows, uint32_t cnt, uint64_t * is_true,
			    uint64_t * is_unknown, uint32_t * error_row);

#endif /* _ROWSET_STRING_H_ */
