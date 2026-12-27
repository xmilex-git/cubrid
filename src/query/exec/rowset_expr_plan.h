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
 * rowset_expr_plan.h - the program of a condition and of expressions in a read-only plan (CBRD-28933)
 *
 * A program belongs to one node. It reads the columns of the node's output rowset, takes the rows a condition does not
 * pass out of the rowset's mask, and writes expressions into other columns of the same rowset for the rows that passed.
 * It is a flat list of steps that jumps only forward. A step names what it works on by numbers:
 * - a value: an entry of the program's value table, which is a column of the rowset, a constant of some kind or a
 *   temporary column;
 * - bits: the result of a condition, two bitmaps, TRUE and UNKNOWN, one after the other; a row that has neither is FALSE,
 *   or it was not asked. The number is that of the first word of TRUE;
 * - a mask: the rows a step works on. Mask 0 is that of the rowset.
 *
 * How the masks go down: a mask step makes the rows of an operand from the rows of its parent, and jumps behind the
 * operand when none is left. The steps between it and its jump are its block. What a block computes is not known behind
 * it, but for the operand a REX_ROWS_ELEMENTS or a REX_ROWS_NOT_NULL step names (b): when the block is jumped over it is NULL.
 *
 * An operator or a function without steps of its own is one REX_CALL, which calls for each wanted row the body that the row
 * path calls (arith_op.hpp). Its operands are values, computed before it. One that a NULL first operand makes needless is
 * computed in a block, and the call does not read it then (ROWSET_EXPR_CALL.lazy).
 *
 * XOR runs its right side also after an error of its left one, and the last error stays. So both sides are blocks:
 *   REX_ROWS_ALL	all rows of the moment, which the bits a keep
 *     the left side
 *   REX_ROWS_AGAIN	the rows of the bits a up to the one with the error, with it
 *     the right side
 *   REX_XOR
 * The bits of the two sides are known behind their blocks, the values are not: the row with the error has none.
 *
 * The client writes a program (rowset_expr_emit.h), xasl_plan_validate () checks it (rowset_expr_validate ()), and
 * rowset_expr.h runs it.
 */

#ifndef _ROWSET_EXPR_PLAN_H_
#define _ROWSET_EXPR_PLAN_H_

#include <stdint.h>

#include "rowset.h"
#include "rowset_expr_steps.h"
#include "xasl_plan_blob.h"

#define ROWSET_EXPR_MAX_STEPS    2048U
#define ROWSET_EXPR_MAX_VALUES   1024U
#define ROWSET_EXPR_MAX_MASKS    32U
#define ROWSET_EXPR_MAX_BITS     64U	/* pairs of bitmaps */
#define ROWSET_EXPR_NONE         0xFFFFU

/* the words of one bitmap for a rowset of cap rows; bits number n starts at word n of the bits, a multiple of twice this */
#define ROWSET_EXPR_WORDS(cap)   (((cap) + 63U) / 64U)

typedef enum rowset_expr_value_kind
{
  REX_COLUMN = 0,		/* a column of the node's rowset */
  REX_LITERAL,			/* a constant of the plan */
  REX_BIND,			/* a bind value */
  REX_ONCE,			/* computed from literals and bind values, one time for an execution */
  REX_OUTER,			/* a column of another node's rowset, at the cur_row it has when the node is opened */
  REX_PASS,			/* computed from outer values and constants, one time for an open */
  REX_TEMP,			/* a temporary column of a batch */
  REX_VALUE_KIND_MAX
} ROWSET_EXPR_VALUE_KIND;

typedef struct rowset_expr_value
{
  uint8_t kind;			/* ROWSET_EXPR_VALUE_KIND */
  uint8_t type_id;		/* DB_TYPE */
  uint8_t deferred;		/* REX_COLUMN: its owner may not have decoded it; a REX_LOAD comes before its first reader */
  uint8_t reserved;		/* 0 */
  uint16_t col;			/* its column in the rowset of its kind: the node's, literals, fixed, pass or temps */
  uint16_t outer_col;		/* REX_OUTER: the column in the other rowset; else 0 */
  uint32_t domain;		/* its index in the plan's domain table */
  uint32_t ref;			/* REX_LITERAL: where its bytes are (ROWSET_EXPR_LITERAL); REX_BIND: its position; REX_OUTER: the
				 * node_id of the other node; else 0 */
} ROWSET_EXPR_VALUE;

/* a literal; its size bytes follow. A type of a fixed size: the element; a string, NUMERIC and JSON: what a slice points at
 * (rowset.h); BIT: a uint32_t, the number of the bits, then the bytes; ENUM: a uint32_t, the index of the element, then its
 * text, which only an element of a collection needs, for its domain does not know it; a collection: its
 * ROWSET_EXPR_ELEMENTs in their order. Other types have no literal but NULL. A NUL that size does not count follows a
 * string */
typedef struct rowset_expr_literal
{
  uint32_t size;
  uint8_t is_null;
  uint8_t slice_flags;		/* RCOL_SLICE_MAX or 0 */
  uint16_t reserved;		/* 0 */
} ROWSET_EXPR_LITERAL;

/* an element of a collection: a literal of its own type */
typedef struct rowset_expr_element
{
  uint32_t type_id;		/* DB_TYPE */
  uint32_t domain;		/* its index in the plan's domain table */
  uint32_t ref;			/* where its ROWSET_EXPR_LITERAL is */
} ROWSET_EXPR_ELEMENT;

#define ROWSET_EXPR_MAX_NESTING  8U	/* collections in a collection */

/* what the fields dst, a, b and aux of a step name */
typedef enum rex_operand
{
  REX_NO = 0,			/* nothing: 0 */
  REX_BITS,
  REX_BITS_OR_NONE,
  REX_MASK,
  REX_VALUE,
  REX_VALUE_OR_NONE,
  REX_COMPARISON,
  REX_GENERATOR,
  REX_REGEX,
  REX_CODE,			/* a REL_OP, a DB_LOGICAL or an error */
  REX_OPERANDS,			/* a place in the operands, or how many */
  REX_CALLED,			/* a ROWSET_EXPR_CALL */
  REX_ANY			/* a number of a test */
} REX_OPERAND;

#define REX_FLAG_FIRST        0x1	/* REX_FILTER_PART: dst has nothing yet */
#define REX_FLAG_NULL_IS_RAND 0x2	/* REX_RAND, REX_RAND_SEQUENCE: with a NULL seed the value of REX_RAND_ONCE, else one of
					 * the thread's generator */
#define REX_FLAG_CASE         0x4	/* REX_RLIKE: upper and lower case differ */
#define REX_FLAG_SORTED       0x8	/* REX_COLLECTION: it is compared as a whole, which sorts a SET and a MULTISET */
#define REX_FLAG_CONCAT       0x10	/* REX_ROWS_NOT_NULL, REX_CALL: of a concatenation, whose right operand counts after a NULL
					 * too under oracle_style_empty_string */

/*
 * what each step does (rowset_expr_steps.h has its row). "..." goes on from the line above
 *
 * the rows; each jumps when no row is left:
 *   REX_FILTER_PART       mask 0 loses the rows that are FALSE in a; dst is UNKNOWN in a or, but for the first,
 *                         was so
 *   REX_FILTER_LAST       mask 0 keeps the rows that are TRUE in a and not UNKNOWN in b (or b is NONE)
 *   REX_ROWS_NOT_FALSE    mask dst: the rows for the right side of AND
 *   REX_ROWS_NOT_TRUE     ... of OR, and for ELSE
 *   REX_ROWS_TRUE         ... for THEN
 *   REX_ROWS_ALL          ... for the left side of XOR: all; the bits a keep them
 *   REX_ROWS_AGAIN        ... for its right side: those of the bits a, but for the ones behind the kept error
 *   REX_ROWS_NULL         ... for the operand of NVL that a row takes when the value a is NULL
 *   REX_ROWS_ELEMENTS     ... for the value b that is compared with the elements of the collection a, if it has
 *                         some
 *   REX_ROWS_NOT_NULL     ... for the right operand b of an operator whose left one is the value a
 *
 * conditions: into the bits dst:
 *   REX_AND               dst and a, into dst
 *   REX_OR
 *   REX_NOT               not a
 *   REX_XOR               dst and a, into dst; the end of the two blocks
 *   REX_IS                a is the DB_LOGICAL aux: never UNKNOWN
 *   REX_IS_NULL           of the value a
 *   REX_IS_NULL_OBJECT    ... an object, which is NULL too when it was deleted
 *   REX_EXISTS            the collection a has an element
 *   REX_SUBSET            the collection a is a part of b, or the reverse: the REL_OP aux, R_SUBSET to
 *                         R_SUPERSETEQ
 *   REX_SOME              the value a compared with the elements of the collection b, by the comparison aux: TRUE
 *                         for one of them
 *   REX_LIKE              the string a matches the pattern b, by the comparison aux
 *   REX_RLIKE             the string a matches the regular expression b, compiled as number aux of the state
 *   REX_EQ                a = b, two values of type_id
 *   REX_NE
 *   REX_LT
 *   REX_LE
 *   REX_NULLSAFE_EQ       two NULLs are equal, and no result is UNKNOWN
 *   REX_COMPARE           by the comparison aux, for values of any types
 *   REX_NAME_ERROR        what follows is the operand of a date or time function: an error in it becomes the error
 *                         -aux, up to the same step with aux 0. Both are in one block
 *
 * values: into the value dst:
 *   REX_LOAD              the owner of the column a decodes it
 *   REX_SET_NULL          every row is NULL
 *   REX_COPY              a, of the same type
 *   REX_WIDEN             a number of type_id as one of the wider type of dst
 *   REX_ADD               two numbers of type_id
 *   REX_SUB
 *   REX_MUL
 *   REX_DIV
 *   REX_BOOLEAN           the bits a as an INTEGER: 1, 0 or NULL
 *   REX_CAST              the value a in the domain of dst, by the call aux
 *   REX_COLLECTION        a collection of b values, which the operands from number a on name
 *   REX_CALL              the call aux of b values, named as those of a collection; ROWSET_EXPR_NONE for one that
 *                         the operator has and the statement does not give
 *
 * values that are not made from the operands alone; their effects are in the row:
 *   REX_NEXT_VALUE        the serial a (an OID), its cached_num b: aux values are drawn, the last one is given
 *   REX_CURRENT_VALUE     ... its value of the moment
 *   REX_SET_VARIABLE      the session variable of the name a gets the value b, which is given
 *   REX_GET_VARIABLE      the session variable of the name a, in the type of dst
 *   REX_ROW_COUNT         of the session's last statement
 *   REX_LAST_INSERT_ID
 *   REX_RAND_ONCE         RAND () and DRAND () without a seed: a constant of the execution
 *   REX_RAND              a number of the thread's generator; with a seed a, the first one of that seed
 *   REX_RAND_SEQUENCE     the next number of the generator aux, which the first seed a starts
 *   REX_SYS_GUID
 *   REX_MAKE_FILE         the bytes of a in a new file outside of the database: BFILE or CFILE
 */
typedef enum rowset_expr_op
{
#define X(name, dst, a, b, aux, flags, facts, effects, check, loops) REX_##name,
  ROWSET_EXPR_STEPS (X)
#undef X
  REX_OP_MAX
} ROWSET_EXPR_OP;

struct rex_step_types;

typedef struct rowset_expr_step
{
  uint16_t op;			/* ROWSET_EXPR_OP */
  uint8_t type_id;		/* DB_TYPE of the operands an op with kernels for each type reads; else 0 */
  uint8_t flags;		/* REX_FLAG_* */
  uint8_t rows;			/* the mask it works on */
  uint8_t level;		/* the depth of its node in the expression, from 1, for max_recursion_sql_depth */
  uint16_t dst;
  uint16_t a;
  uint16_t b;
  uint16_t aux;			/* REX_COMPARE, REX_SOME, REX_LIKE: its ROWSET_EXPR_COMPARE; REX_NEXT_VALUE: the value how many;
				 * REX_RAND_SEQUENCE: its generator; REX_CAST, REX_CALL: its ROWSET_EXPR_CALL; REX_IS, REX_SUBSET,
				 * REX_RLIKE, REX_NAME_ERROR: see there; else 0 */
  uint16_t jump;		/* a step of the rows: the step behind its block; else 0 */
} ROWSET_EXPR_STEP;

/* a comparison as the compiler decided it: the fields of DOMAIN_COMPARE that a stream carries (xts_pack_compare ()).
 * REX_LIKE and REX_SOME have only rel_op, and the first the escape: how they compare follows from the domains (the link) */
typedef struct rowset_expr_compare
{
  uint8_t rel_op;		/* REL_OP: R_LIKE for REX_LIKE, R_EQ_SOME to R_LE_SOME for REX_SOME */
  uint8_t method;		/* DOMAIN_COMPARE_METHOD */
  uint8_t coercion;
  uint8_t first;
  uint8_t source[2];
  uint8_t converted_first;
  uint8_t converts;		/* bit i: side i is converted into the domain target */
  int8_t rank;
  int8_t codeset_side;
  int16_t collation;
  uint16_t escape;		/* R_LIKE: the value of the escape, ROWSET_EXPR_NONE for none; else 0 */
  uint16_t reserved;		/* 0 */
  uint32_t target;		/* an index in the plan's domain table; 0 when converts is 0 */
} ROWSET_EXPR_COMPARE;

typedef enum rowset_expr_call_kind
{
  REX_CALL_OPERATOR = 0,	/* the OPERATOR_TYPE code */
  REX_CALL_FUNCTION,		/* the FUNC_CODE code */
  REX_CALL_CAST,		/* REX_CAST: a ROWSET_EXPR_CAST */
  REX_CALL_CONVERT,		/* REX_CAST: the conversion of an operand, code is its REGU_CONV_* */
  REX_CALL_KIND_MAX
} ROWSET_EXPR_CALL_KIND;

/* what a value that does not fit gives; the row path has the same four */
typedef enum rowset_expr_cast
{
  REX_CAST_FORCE = 0,		/* CAST (.. AS ..): tp_value_cast_force () */
  REX_CAST_PLAIN,		/* the one that NVL and its kind take, and an assignment: tp_value_cast () */
  REX_CAST_AUTO,		/* the branch of a CASE: tp_value_auto_cast () */
  REX_CAST_NULL,		/* as REX_CAST_PLAIN, NULL for an error */
  REX_CAST_MAX
} ROWSET_EXPR_CAST;

#define REX_UUID_RANDOM  (-4)	/* ROWSET_EXPR_CALL.misc of T_UUID: not a version that counts from value to value */

/* what a REX_CALL or a REX_CAST calls. The body looks at the types of its operands as far as it does on the row path */
typedef struct rowset_expr_call
{
  uint8_t kind;			/* ROWSET_EXPR_CALL_KIND */
  uint8_t lazy;			/* bit i: operand i is not computed, and not read, for a row whose operand 0 is NULL */
  uint16_t code;		/* see the kind */
  uint32_t flags;		/* REGU_VARIABLE_* that the body looks at */
  int32_t misc;			/* MISC_OPERAND; of a regular expression function its number among the compiled ones */
  int32_t fails;		/* the error that the operator is for all types it could have here, or NO_ERROR */
  uint32_t domain;		/* the one the operator computes in, an index in the plan's domain table */
} ROWSET_EXPR_CALL;

/* what a program does beside computing, for who runs it (rowset_expr.h): what its steps say, rowset_expr_step_flags (), no
 * more and no less */
#define ROWSET_EXPR_ROW_ORDER  0x1	/* rowset_expr_max_rows (): the node works on one row at a time */
#define ROWSET_EXPR_NO_PAGE    0x2	/* rowset_expr_run (): the thread holds no heap or index page */
#define ROWSET_EXPR_SESSION    0x4	/* it reads or changes the session */
#define ROWSET_EXPR_FLAGS_ALL  0x7

typedef struct rowset_expr_prog
{
  uint32_t node_id;		/* the node it belongs to */
  uint32_t flags;		/* ROWSET_EXPR_* */
  uint32_t step_off;		/* ROWSET_EXPR_STEP[step_cnt] */
  uint32_t value_off;		/* ROWSET_EXPR_VALUE[value_cnt] */
  uint32_t compare_off;		/* ROWSET_EXPR_COMPARE[compare_cnt], XASL_PLAN_NULL_OFF for none */
  uint32_t literals_off;	/* ROWSET_DESC of cap 1, all columns constant; XASL_PLAN_NULL_OFF for none */
  uint32_t fixed_off;		/* ... of the bind values and what is computed once */
  uint32_t pass_off;		/* ... of the outer values and what is computed for an open */
  uint32_t temps_off;		/* ROWSET_DESC of the temporary columns, with the cap of the node's rowset */
  uint16_t step_cnt;
  uint16_t start_cnt;		/* the first steps run at the start of an execution, before any row: they cannot fail */
  uint16_t value_cnt;
  uint16_t compare_cnt;
  uint16_t mask_cnt;		/* mask 0 included */
  uint16_t bits_cnt;		/* pairs of bitmaps */
  uint16_t max_level;
  uint16_t rand_cnt;		/* generators */
  uint32_t operand_off;		/* uint16_t[operand_cnt]: the values that the REX_COLLECTION and the REX_CALL steps name */
  uint16_t operand_cnt;
  uint16_t regex_cnt;		/* compiled regular expressions */
  uint32_t call_off;		/* ROWSET_EXPR_CALL[call_cnt] */
  uint16_t call_cnt;
  uint16_t reserved2;		/* 0, as reserved3; they keep a program a multiple of XASL_PLAN_ALIGN */
  uint32_t reserved3;
} ROWSET_EXPR_PROG;

static_assert (sizeof (ROWSET_EXPR_PROG) % XASL_PLAN_ALIGN == 0, "programs lie one after the other");

static inline const ROWSET_EXPR_PROG *
rowset_expr_prog (const XASL_PLAN_BLOB * plan, uint32_t index)
{
  return (const ROWSET_EXPR_PROG *) ((const char *) plan + plan->expr_off) + index;
}

static inline const ROWSET_EXPR_STEP *
rowset_expr_steps (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog)
{
  return (const ROWSET_EXPR_STEP *) ((const char *) plan + prog->step_off);
}

static inline const ROWSET_EXPR_VALUE *
rowset_expr_values (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog)
{
  return (const ROWSET_EXPR_VALUE *) ((const char *) plan + prog->value_off);
}

static inline const ROWSET_EXPR_COMPARE *
rowset_expr_compares (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog)
{
  return (const ROWSET_EXPR_COMPARE *) ((const char *) plan + prog->compare_off);
}

static inline const ROWSET_EXPR_CALL *
rowset_expr_calls (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog)
{
  return (const ROWSET_EXPR_CALL *) ((const char *) plan + prog->call_off);
}

static inline const uint16_t *
rowset_expr_operands (const XASL_PLAN_BLOB * plan, const ROWSET_EXPR_PROG * prog)
{
  return (const uint16_t *) ((const char *) plan + prog->operand_off);
}

static inline const ROWSET_EXPR_LITERAL *
rowset_expr_literal (const XASL_PLAN_BLOB * plan, uint32_t ref)
{
  return (const ROWSET_EXPR_LITERAL *) ((const char *) plan + ref);
}

static inline const ROWSET_DESC *
rowset_expr_desc (const XASL_PLAN_BLOB * plan, uint32_t desc_off)
{
  return desc_off == XASL_PLAN_NULL_OFF ? NULL : (const ROWSET_DESC *) ((const char *) plan + desc_off);
}

extern bool rowset_expr_type_has_kernels (int type_id);
extern bool rowset_expr_type_is_number (int type_id);
extern bool rowset_expr_widens (int from, int to);
extern bool rowset_expr_literal_type (int type_id);
extern bool rowset_expr_makes_file (int from, int to);
extern bool rowset_expr_type_is_fixed_once (int type_id);
extern bool rowset_expr_call_is_pure (const ROWSET_EXPR_CALL * call);
/* the row of a step, as the check of a plan, the emitter and the dump read it */
typedef struct rowset_expr_step_facts
{
  const char *name;
  uint8_t dst;			/* REX_OPERAND */
  uint8_t a;
  uint8_t b;
  uint8_t aux;
  uint8_t flags;		/* the REX_FLAG_* it may have */
  uint8_t effects;		/* ROWSET_EXPR_* */
  uint16_t facts;		/* REX_STEP_* */
    bool (*check) (const struct rex_step_types * types);	/* the types of its values fit it */
} ROWSET_EXPR_STEP_FACTS;

extern const ROWSET_EXPR_STEP_FACTS *rowset_expr_step_facts (uint32_t op);
extern uint32_t rowset_expr_step_flags (const ROWSET_EXPR_STEP * step, uint32_t dst_kind,
					const ROWSET_EXPR_CALL * call);
extern int rowset_expr_validate (const XASL_PLAN_BLOB * plan);

#endif /* _ROWSET_EXPR_PLAN_H_ */
