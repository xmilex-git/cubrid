/*
 * Copyright 2008 Search Solution Corporation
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
 * arith_op.hpp - an operator of an expression without the tree it is in: what its body reads (fetch_arith_ops.h). An
 *   ARITH_TYPE is one with its operands; a program of a batch makes one of its own (rowset_expr.h)
 */

#ifndef _ARITH_OP_HPP_
#define _ARITH_OP_HPP_

#include "db_function.hpp"
#include "domain_rules.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "storage_common.h"
#include "string_opfunc.h"

struct drand48_data;

typedef struct arith_op_node ARITH_OP;
struct arith_op_node
{
  TP_DOMAIN *domain;		/* resultant domain */
  DB_VALUE *value;		/* value of the subtree */
  OPERATOR_TYPE opcode;		/* operator value */
  MISC_OPERAND misc_operand;	/* currently used for trim qualifier and datetime extract field specifier */
  /* CBRD-27583: the casts the operator's kernel makes of a value of operand i (left, right, third; a
   * PREDICATE's truth value and a SYS_CONNECT_BY_PATH's path at 0): conv_type[i] the value's type, conv[i] its
   * converter into the domain the kernel casts it into, found at unpack (fetch_arith_find_converters); NULL where the kernel
   * casts no value of operand i or the operand's domain is not fixed. Not serialized. */
  TP_VALUE_CONVERTER conv[3] = {};
  DB_TYPE conv_type[3] = {};
  /* CBRD-27583: the error the operator raises where a row computes it over operands that are not NULL -
   * XASL generation found it rejects their types (the node's domain is the NULL type) - or NO_ERROR */
  int fails = NO_ERROR;
  /* CBRD-27583: the decision the operator reads, which the compiler decided and the stream carries (a filter or
   * function index stream, stored in the catalog: the unpack's). The opcode picks the member (arith_decided_arith,
   * arith_decided_compares):
   * - T_ADD, T_SUB, T_MUL, T_DIV: arith, what the operator makes of its operands' values, over the domains XASL
   *   generation gave them (d2, domain_resolve_operand_coercion);
   * - FIELD, NULLIF, LEAST, GREATEST: compares, the comparisons the node makes - [0] the left operand (FIELD: the third
   *   against the left), [1] FIELD's third against the right. */
  union
  {
    DOMAIN_ARITH arith;
    const DOMAIN_COMPARE *compares;
  } decided = {};
  /* CBRD-27583: the converter of the operator's value into domain (qdata_coerce_result_to_domain) - an
   * addition's, subtraction's, multiplication's or division's of decided.arith's type, a concatenation's of the
   * domain's type - found at unpack; NULL converts nothing. Not serialized. */
  TP_VALUE_CONVERTER result_conv = NULL;

  /* NOTE: The following member is only used on server internally. */
  struct drand48_data *rand_seed;	/* seed to be used to generate pseudo-random sequence */
  QSTR_KEPT_BUFFER kept = {};	/* where a T_CONCAT, T_STRCAT or T_SUBSTRING puts its value; its size is set at unpack
				 * (stx_arith_kept_size), and what clears value frees it (qexec_clear_arith_list) */
};

/* who computes an operator or a function in a program of a batch */
typedef enum arith_program
{
  ARITH_PROGRAM_BODY,		/* the body that the row path calls: one step for all of them */
  ARITH_PROGRAM_STEP,		/* steps of its own, or none */
  ARITH_PROGRAM_NODE,		/* a node of the plan, not an expression */
  ARITH_PROGRAM_NOBODY		/* no statement has it */
} ARITH_PROGRAM;

extern const char *arith_op_rule (OPERATOR_TYPE opcode);
extern ARITH_PROGRAM arith_op_program (OPERATOR_TYPE opcode);
extern bool arith_op_concatenates (OPERATOR_TYPE opcode, DB_TYPE type);
extern ARITH_PROGRAM arith_function_program (FUNC_CODE code);

/* regu_opcode_may_wait () - an operator whose evaluation may wait for what the row does not hold: a serial's page, a
 * class lock and the catalog (the statistics functions).  A scan evaluates none of them with a heap or B-tree page
 * held: its block is compiled XASL_NO_FIXED_SCAN, its term is no key filter, the visits under a leaf latch and the
 * parallel scan workers refuse it.  SLEEP is not one: it waits for no page or lock, and a scan sleeps with the page
 * it holds.  Nor are INCR and DECR: the row's evaluation only copies the object's OID (fetch_op_incr ()), and the
 * lock and the update come after the scan (qexec_execute_selupd_list ()) */
inline bool
regu_opcode_may_wait (OPERATOR_TYPE opcode)
{
  switch (opcode)
    {
    case T_NEXT_VALUE:
    case T_CURRENT_VALUE:
    case T_CURRENT_VALUE_BY_OID:
    case T_INDEX_CARDINALITY:
    case T_ESTIMATED_TABLE_ROWS:
    case T_ESTIMATED_AVG_ROW_LENGTH:
    case T_ESTIMATED_DATA_LENGTH:
    case T_ESTIMATED_DATA_FREE:
    case T_CLASS_LAST_ANALYZED_BY_OID:
    case T_CLASS_STATS_STRATEGY_BY_OID:
    case T_SENSITIVITY_LABEL_GRADE_LEVEL:
      return true;
    default:
      return false;
    }
}

/* whether an arithmetic node over constant operands keeps its value for the rest of the execution by its operator
 * alone (fetch.c's fetch_arith_caches () adds the predicate): not an operator whose value changes without its operands
 * (a serial, a variable, a random number, a statistic, another tuple of the CONNECT BY list), and not the branch
 * operators CASE, DECODE, IF and PREDICATE, whose predicate the fetch does not analyze.  The expression compiler
 * computes a generic step once per execution by the same rule (expr_compile_generic ()), on the server and at XASL
 * generation */
inline bool
fetch_opcode_caches (OPERATOR_TYPE opcode)
{
  switch (opcode)
    {
    case T_INCR:
    case T_DECR:
    case T_CURRENT_VALUE:
    case T_CURRENT_VALUE_BY_OID:
    case T_NEXT_VALUE:
    case T_CASE:
    case T_DECODE:
    case T_IF:
    case T_PREDICATE:
    case T_ROW_COUNT:
    case T_LAST_INSERT_ID:
    case T_EVALUATE_VARIABLE:
    case T_DEFINE_VARIABLE:
    case T_RAND:
    case T_RANDOM:
    case T_DRAND:
    case T_DRANDOM:
    case T_SYS_GUID:
    case T_UUID:
    case T_EXEC_STATS:
    case T_TRACE_STATS:
    case T_SLEEP:
    case T_PRIOR:
    case T_QPRIOR:
    case T_CONNECT_BY_ROOT:
    case T_SYS_CONNECT_BY_PATH:
    case T_CLASS_LAST_ANALYZED_BY_OID:
    case T_CLASS_STATS_STRATEGY_BY_OID:
      return false;
    default:
      return true;
    }
}

/* CBRD-27583: whether a node's decision is its arith (T_ADD, T_SUB, T_MUL, T_DIV); else FIELD, NULLIF, LEAST and
 * GREATEST read compares */
inline bool
arith_decides_arith (const arith_op_node *arith)
{
  return arith->opcode == T_ADD || arith->opcode == T_SUB || arith->opcode == T_MUL || arith->opcode == T_DIV;
}

inline const DOMAIN_ARITH *
arith_decided_arith (const arith_op_node *arith)
{
  assert (arith_decides_arith (arith));
  return &arith->decided.arith;
}

inline const DOMAIN_COMPARE *
arith_decided_compares (const arith_op_node *arith)
{
  assert (arith->opcode == T_FIELD || arith->opcode == T_NULLIF || arith->opcode == T_LEAST
	  || arith->opcode == T_GREATEST);
  return arith->decided.compares;
}

/* CBRD-27583: the type of the value an operator coerces into its domain, which its result converter is found
 * for (result_conv): an addition's, subtraction's, multiplication's or division's decided.arith type (a collection
 * operator's: its domain's), a concatenation's (T_CONCAT, T_CONCAT_WS, T_STRCAT) its domain's; DB_TYPE_NULL for an
 * operator that coerces no such value */
inline DB_TYPE
arith_result_type (const arith_op_node *arith)
{
  if (arith_decides_arith (arith))
    {
      /* a collection operator's value is of its domain's type, the arith type the default without one */
      return arith->decided.arith.kind == DOMAIN_ARITH_COLLECTION && arith->domain != NULL
	     ? TP_DOMAIN_TYPE (arith->domain) : arith->decided.arith.type;
    }
  if (arith->opcode == T_CONCAT || arith->opcode == T_CONCAT_WS || arith->opcode == T_STRCAT)
    {
      return TP_DOMAIN_TYPE (arith->domain);
    }
  return DB_TYPE_NULL;
}

#endif /* _ARITH_OP_HPP_ */
