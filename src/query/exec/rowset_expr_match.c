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
 * rowset_expr_match.c - the regular expressions of a program (CBRD-28987)
 */

#include "rowset_expr_loops.h"
#include "rowset_expr_dbval.h"

#include <assert.h>
#include <string>

#include "dbtype.h"
#include "error_manager.h"
#include "string_opfunc.h"
#include "string_regex.hpp"
#include "system_parameter.h"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

/* CBRD-29449: the object of a pattern that did not compile stays behind, and the next call takes it for a good one */
void
rex_drop_bad_regex (cub_compiled_regex ** regex, bool suspected)
{
  if (*regex != NULL && (suspected || (*regex)->compiled == NULL
			 || ((*regex)->type == cubregex::LIB_CPPSTD && (*regex)->compiled->std_obj == NULL)))
    {
      delete *regex;

      *regex = NULL;
    }
}

/* *INDENT-OFF* */
/* a row whose pattern is that of the execution, after a row that compiled it: the end of db_string_rlike () */
REX_INLINE int
rex_rlike_again (const cub_compiled_regex * regex, const std::string & text, DB_LOGICAL * result)
{
  int matched = V_FALSE;
  int error = cubregex::search (matched, *regex, text);

  if (__builtin_expect (error != NO_ERROR, 0))
    {
      if (prm_get_bool_value (PRM_ID_RETURN_NULL_ON_FUNCTION_ERRORS))
	{
	  er_clear ();
	  matched = V_UNKNOWN;
	  error = NO_ERROR;
	}
      else if (error == ER_QSTR_BAD_SRC_CODESET)
	{
	  error = NO_ERROR;
	}
    }
  *result = (DB_LOGICAL) matched;
  return error;
}

/* the object is compiled for the first row, and again for one with another pattern (cubregex::compile ()) */
static __attribute__ ((noinline)) int
rex_rlike_first (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, DB_LOGICAL * result)
{
  const ROWSET_COL *const src = x->vals[step->a], *const pattern = x->vals[step->b];
  cub_compiled_regex **const regex = &x->regexes[step->aux];
  DB_VALUE values[3];
  int error, matched = V_UNKNOWN;

  db_make_null (&values[1]);
  db_make_int (&values[2], (step->flags & REX_FLAG_CASE) ? 1 : 0);
  error = rex_get_value (src, row, &values[0]);
  if (error == NO_ERROR)
    {
      error = rex_get_value (pattern, row, &values[1]);
    }
  if (error == NO_ERROR)
    {
      error = db_string_rlike (&values[0], &values[1], &values[2], regex, &matched);
      rex_drop_bad_regex (regex, matched != V_TRUE && matched != V_FALSE);
    }
  rex_give_back (&values[0]);
  rex_give_back (&values[1]);
  *result = (DB_LOGICAL) matched;
  return error;
}

/* text_of (slice) gives the string for the search */
template <typename F>
REX_INLINE int
rex_rlike_one (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, bool is_fixed, F text_of,
	       DB_LOGICAL * result)
{
  const ROWSET_COL *const src = x->vals[step->a];

  *result = V_UNKNOWN;
  if (rowset_is_null (src, row) || rowset_is_null (x->vals[step->b], row))
    {
      return NO_ERROR;
    }
  if (is_fixed && x->regexes[step->aux] != NULL && rowset_slice (src, row)->flags == 0)
    {
      return rex_rlike_again (x->regexes[step->aux], text_of (rowset_slice (src, row)), result);
    }
  return rex_rlike_first (x, step, row, result);
}

/* the pattern is one for the execution */
REX_INLINE bool
rex_is_fixed_pattern (const ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step)
{
  const uint8_t kind = x->values[step->b].kind;

  return kind == REX_LITERAL || kind == REX_BIND || kind == REX_ONCE;
}

static int
rex_rlike (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, const ROWSET_MASK * rows)
{
  const bool is_fixed = rex_is_fixed_pattern (x, step);
  std::string text;		/* the rows use its memory one after the other */
  const auto text_of = [&text] (const ROWSET_SLICE * src) -> const std::string & { return text.assign (src->ptr, src->len); };

  return rex_test_rows (x, step, rows, [&] (uint32_t row, DB_LOGICAL * result)
    {
      return rex_rlike_one (x, step, row, is_fixed, text_of, result);
    });
}

static int
rex_rlike_of_row (ROWSET_EXPR_STATE * x, const ROWSET_EXPR_STEP * step, uint32_t row, DB_LOGICAL * result)
{
  return rex_rlike_one (x, step, row, rex_is_fixed_pattern (x, step),
			[] (const ROWSET_SLICE * src) { return std::string (src->ptr, src->len); }, result);
}

ROWSET_EXPR_LOOPS
rex_rlike_loops (int, int)
{
  return { rex_rlike, rex_each_test_row<rex_rlike_of_row> };
}
/* *INDENT-ON* */
