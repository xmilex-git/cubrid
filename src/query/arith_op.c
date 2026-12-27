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
 * arith_op.c - what is known of each operator and function without its operands: which of them it computes, and who
 *   computes it in a program of a batch (rowset_expr_plan.h)
 */

#include "arith_op.hpp"

// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

typedef struct arith_op_fact
{
  OPERATOR_TYPE opcode;
  const char *rule;
  ARITH_PROGRAM program;
} ARITH_OP_FACT;

/* *INDENT-OFF* */
/* each operator in the order of OPERATOR_TYPE: X (opcode, rule, program) */
#define ARITH_OP_FACTS(X) \
  X (T_ADD, "L?R", BODY) \
  X (T_SUB, "L?R", BODY) \
  X (T_MUL, "L?R", BODY) \
  X (T_DIV, "L?R", BODY) \
  X (T_UNPLUS, "R", NOBODY) \
  X (T_UNMINUS, "R", BODY) \
  X (T_PRIOR, "R", STEP) \
  X (T_CONNECT_BY_ROOT, "", NODE) \
  X (T_QPRIOR, "", NODE) \
  X (T_BIT_NOT, "R", BODY) \
  X (T_BIT_AND, "L?R", BODY) \
  X (T_BIT_OR, "L?R", BODY) \
  X (T_BIT_XOR, "L?R", BODY) \
  X (T_BIT_COUNT, "R", BODY) \
  X (T_BITSHIFT_LEFT, "L?R", BODY) \
  X (T_BITSHIFT_RIGHT, "L?R", BODY) \
  X (T_INTDIV, "L?R", BODY) \
  X (T_INTMOD, "L?R", BODY) \
  X (T_IF, "", STEP) \
  X (T_IFNULL, "", STEP) \
  X (T_ISNULL, "R", STEP) \
  X (T_ACOS, "R", BODY) \
  X (T_ASIN, "R", BODY) \
  X (T_ATAN, "R", BODY) \
  X (T_ATAN2, "L?R", BODY) \
  X (T_COS, "R", BODY) \
  X (T_SIN, "R", BODY) \
  X (T_TAN, "R", BODY) \
  X (T_COT, "R", BODY) \
  X (T_PI, "", BODY) \
  X (T_DEGREES, "R", BODY) \
  X (T_RADIANS, "R", BODY) \
  X (T_FORMAT, "TL?R", BODY) \
  X (T_CONCAT, "L?r", BODY) \
  X (T_CONCAT_WS, "LrT", BODY) \
  X (T_FIELD, "LrT", BODY) \
  X (T_LEFT, "LR", BODY) \
  X (T_RIGHT, "LR", BODY) \
  X (T_REPEAT, "LR", BODY) \
  X (T_SPACE, "R", BODY) \
  X (T_LOCATE, "LRt", BODY) \
  X (T_MID, "L?Rt", BODY) \
  X (T_STRCMP, "L?R", BODY) \
  X (T_REVERSE, "R", BODY) \
  X (T_DISK_SIZE, "R", BODY) \
  X (T_LN, "R", BODY) \
  X (T_LOG2, "R", BODY) \
  X (T_LOG10, "R", BODY) \
  X (T_ADDDATE, "L?R", BODY) \
  X (T_DATE_ADD, "L?Rt", BODY) \
  X (T_SUBDATE, "L?R", BODY) \
  X (T_DATE_SUB, "L?Rt", BODY) \
  X (T_DATE_FORMAT, "TL?R", BODY) \
  X (T_STR_TO_DATE, "TL?R", BODY) \
  X (T_MOD, "L?R", BODY) \
  X (T_POSITION, "L?R", BODY) \
  X (T_SUBSTRING, "L?Rt", BODY) \
  X (T_SUBSTRING_INDEX, "LrT", BODY) \
  X (T_OCTET_LENGTH, "R", BODY) \
  X (T_BIT_LENGTH, "R", BODY) \
  X (T_CHAR_LENGTH, "R", BODY) \
  X (T_MD5, "R", BODY) \
  X (T_LOWER, "R", BODY) \
  X (T_UPPER, "R", BODY) \
  X (T_LIKE_LOWER_BOUND, "Lr", BODY) \
  X (T_LIKE_UPPER_BOUND, "Lr", BODY) \
  X (T_TRIM, "Lr", BODY) \
  X (T_LTRIM, "Lr", BODY) \
  X (T_RTRIM, "Lr", BODY) \
  X (T_LPAD, "L?Rt", BODY) \
  X (T_RPAD, "L?Rt", BODY) \
  X (T_REPLACE, "L?Rt", BODY) \
  X (T_TRANSLATE, "L?Rt", BODY) \
  X (T_ADD_MONTHS, "L?R", BODY) \
  X (T_LAST_DAY, "R", BODY) \
  X (T_MONTHS_BETWEEN, "L?R", BODY) \
  X (T_SYS_DATE, "", BODY) \
  X (T_SYS_TIME, "", BODY) \
  X (T_SYS_TIMESTAMP, "", BODY) \
  X (T_UTC_TIME, "", BODY) \
  X (T_UTC_DATE, "", BODY) \
  X (T_TIME_FORMAT, "TL?R", BODY) \
  X (T_TIMESTAMP, "Lr", BODY) \
  X (T_UNIX_TIMESTAMP, "r", BODY) \
  X (T_FROM_UNIXTIME, "Lrt", BODY) \
  X (T_SYS_DATETIME, "", BODY) \
  X (T_YEAR, "R!d", BODY) \
  X (T_MONTH, "R!d", BODY) \
  X (T_DAY, "R!d", BODY) \
  X (T_HOUR, "R!t", BODY) \
  X (T_MINUTE, "R!t", BODY) \
  X (T_SECOND, "R!t", BODY) \
  X (T_QUARTER, "R!d", BODY) \
  X (T_WEEKDAY, "R!d", BODY) \
  X (T_DAYOFWEEK, "R!d", BODY) \
  X (T_DAYOFYEAR, "R!d", BODY) \
  X (T_TODAYS, "R!d", BODY) \
  X (T_FROMDAYS, "R!d", BODY) \
  X (T_TIMETOSEC, "R!t", BODY) \
  X (T_SECTOTIME, "R!t", BODY) \
  X (T_MAKEDATE, "LR!d", BODY) \
  X (T_MAKETIME, "LRT!t", BODY) \
  X (T_WEEK, "LR!d", BODY) \
  X (T_TO_CHAR, "L?Rt", BODY) \
  X (T_TO_DATE, "L?Rt", BODY) \
  X (T_TO_TIME, "L?Rt", BODY) \
  X (T_TO_TIMESTAMP, "L?Rt", BODY) \
  X (T_TO_DATETIME, "L?Rt", BODY) \
  X (T_TO_NUMBER, "L?Rt", BODY) \
  X (T_CURRENT_VALUE, "L?R", STEP) \
  X (T_NEXT_VALUE, "L?Rt", STEP) \
  X (T_CAST, "R", STEP) \
  X (T_CAST_NOFAIL, "R", STEP) \
  X (T_CAST_WRAP, "R", STEP) \
  X (T_CASE, "", STEP) \
  X (T_EXTRACT, "R", BODY) \
  X (T_LOCAL_TRANSACTION_ID, "", BODY) \
  X (T_FLOOR, "R", BODY) \
  X (T_CEIL, "R", BODY) \
  X (T_SIGN, "R", BODY) \
  X (T_POWER, "L?R", BODY) \
  X (T_ROUND, "L?R", BODY) \
  X (T_LOG, "L?R", BODY) \
  X (T_EXP, "R", BODY) \
  X (T_SQRT, "R", BODY) \
  X (T_TRUNC, "L?R", BODY) \
  X (T_ABS, "R", BODY) \
  X (T_CHR, "L?R", BODY) \
  X (T_INSTR, "L?Rt", BODY) \
  X (T_LEAST, "LR", BODY) \
  X (T_GREATEST, "LR", BODY) \
  X (T_STRCAT, "L?R", BODY) \
  X (T_NULLIF, "L?R", BODY) \
  X (T_COALESCE, "", STEP) \
  X (T_NVL, "", STEP) \
  X (T_NVL2, "", STEP) \
  X (T_DECODE, "", STEP) \
  X (T_RAND, "Rt", STEP) \
  X (T_DRAND, "Rt", STEP) \
  X (T_RANDOM, "Rt", STEP) \
  X (T_DRANDOM, "Rt", STEP) \
  X (T_INCR, "L?R", NODE) \
  X (T_DECR, "L?R", NODE) \
  X (T_SYS_CONNECT_BY_PATH, "LR", NODE) \
  X (T_DATE, "R", BODY) \
  X (T_TIME, "R", BODY) \
  X (T_DATEDIFF, "L?R", BODY) \
  X (T_TIMEDIFF, "L?R", BODY) \
  X (T_ROW_COUNT, "", STEP) \
  X (T_LAST_INSERT_ID, "", STEP) \
  X (T_DEFAULT, "r", STEP) \
  X (T_LIST_DBS, "", BODY) \
  X (T_BIT_TO_BFILE, "L", STEP) \
  X (T_BFILE_TO_BIT, "L?r", BODY) \
  X (T_CHAR_TO_CFILE, "L", STEP) \
  X (T_CFILE_TO_CHAR, "L?r", BODY) \
  X (T_LOBFILE_LENGTH, "L", BODY) \
  X (T_BIT_TO_BLOB, "L", BODY) \
  X (T_BLOB_TO_BIT, "L?r", BODY) \
  X (T_CHAR_TO_CLOB, "L", BODY) \
  X (T_CLOB_TO_CHAR, "L?r", BODY) \
  X (T_BFILE_TO_BLOB, "L", BODY) \
  X (T_BLOB_TO_BFILE, "L", STEP) \
  X (T_CFILE_TO_CLOB, "L", BODY) \
  X (T_CLOB_TO_CFILE, "L", STEP) \
  X (T_LOB_LENGTH, "L", BODY) \
  X (T_TYPEOF, "R", BODY) \
  X (T_INDEX_CARDINALITY, "LrT", BODY) \
  X (T_ESTIMATED_TABLE_ROWS, "R", BODY) \
  X (T_ESTIMATED_AVG_ROW_LENGTH, "R", BODY) \
  X (T_ESTIMATED_DATA_LENGTH, "R", BODY) \
  X (T_ESTIMATED_DATA_FREE, "R", BODY) \
  X (T_EVALUATE_VARIABLE, "R!d", STEP) \
  X (T_DEFINE_VARIABLE, "LR!d", STEP) \
  X (T_PREDICATE, "", STEP) \
  X (T_EXEC_STATS, "R", BODY) \
  X (T_ADDTIME, "LR!d", BODY) \
  X (T_BIN, "R", BODY) \
  X (T_FINDINSET, "L?R", BODY) \
  X (T_HEX, "R", BODY) \
  X (T_ASCII, "R", BODY) \
  X (T_CONV, "LRT", BODY) \
  X (T_INET_ATON, "R", BODY) \
  X (T_INET_NTOA, "R", BODY) \
  X (T_TO_ENUMERATION_VALUE, "R", BODY) \
  X (T_CHARSET, "R", BODY) \
  X (T_COLLATION, "R", BODY) \
  X (T_WIDTH_BUCKET, "^", BODY) \
  X (T_TRACE_STATS, "", BODY) \
  X (T_AES_ENCRYPT, "L?R", BODY) \
  X (T_AES_DECRYPT, "L?R", BODY) \
  X (T_SHA_ONE, "R", BODY) \
  X (T_SHA_TWO, "L?R", BODY) \
  X (T_INDEX_PREFIX, "L?Rt", BODY) \
  X (T_TO_BASE64, "R", BODY) \
  X (T_FROM_BASE64, "R", BODY) \
  X (T_SYS_GUID, "", STEP) \
  X (T_UUID, "R", BODY) \
  X (T_UUID_FORMAT, "R", BODY) \
  X (T_SLEEP, "R", BODY) \
  X (T_DBTIMEZONE, "", BODY) \
  X (T_SESSIONTIMEZONE, "", BODY) \
  X (T_TZ_OFFSET, "R", BODY) \
  X (T_NEW_TIME, "LRT!t", BODY) \
  X (T_FROM_TZ, "LR!d", BODY) \
  X (T_TO_DATETIME_TZ, "L?Rt", BODY) \
  X (T_TO_TIMESTAMP_TZ, "L?Rt", BODY) \
  X (T_UTC_TIMESTAMP, "", BODY) \
  X (T_CRC32, "R", BODY) \
  X (T_CURRENT_DATETIME, "", BODY) \
  X (T_CURRENT_TIMESTAMP, "", BODY) \
  X (T_CURRENT_DATE, "", BODY) \
  X (T_CURRENT_TIME, "", BODY) \
  X (T_CONV_TZ, "R", BODY) \
  X (T_COLLECTION_TO_STRING, "R", BODY) \
  X (T_CURRENT_VALUE_BY_OID, "L", BODY) \
  X (T_SENSITIVITY_LABEL_GRADE_LEVEL, "R", BODY) \
  X (T_CLASS_LAST_ANALYZED_BY_OID, "R", BODY) \
  X (T_CLASS_STATS_STRATEGY_BY_OID, "R", BODY)
/* *INDENT-ON* */

#define ARITH_OP_ROW(opcode, rule, program) {opcode, rule, ARITH_PROGRAM_##program},
static constexpr ARITH_OP_FACT arith_Op_facts[] = {
  ARITH_OP_FACTS (ARITH_OP_ROW)
};

/* a new operator needs a row: its rule, and a body, a step or the reason why it has none */
static constexpr bool
arith_op_facts_are_complete ()
{
  size_t i = 0;

  for (; i < sizeof (arith_Op_facts) / sizeof (arith_Op_facts[0]); i++)
    {
      if (arith_Op_facts[i].opcode != (OPERATOR_TYPE) i)
	{
	  return false;
	}
    }
  return i == (size_t) T_CLASS_STATS_STRATEGY_BY_OID + 1;
}

static_assert (T_ADD == 0 && arith_op_facts_are_complete (), "each operator has one row, in the order of the enum");

/*
 * arith_op_rule () - which operands of an operator are computed, in which order
 *   return: a string: L, R, T: the left, the right, the third one; l r t: if the node has it
 *	     ?	what follows is computed only when the left one is not NULL
 *	     !d, !t  an error of an operand that is a CAST is replaced by ER_DATE_CONVERSION, ER_TIME_CONVERSION
 *	     ^	T_WIDTH_BUCKET: the left one, the two bounds out of the PT_BETWEEN in the right one, the third one
 *	     "" nothing: the operator has no operand, or computes the ones that it needs itself
 *
 * Under oracle_style_empty_string a concatenation (arith_op_concatenates ()) computes its right operand after a NULL too.
 */
const char *
arith_op_rule (OPERATOR_TYPE opcode)
{
  return opcode >= T_ADD && opcode <= T_CLASS_STATS_STRATEGY_BY_OID ? arith_Op_facts[opcode].rule : NULL;
}

ARITH_PROGRAM
arith_op_program (OPERATOR_TYPE opcode)
{
  return opcode >= T_ADD && opcode <= T_CLASS_STATS_STRATEGY_BY_OID ? arith_Op_facts[opcode].program
    : ARITH_PROGRAM_NOBODY;
}

/* the operator gives its other operand for a NULL string under oracle_style_empty_string. type(in): of its value */
bool
arith_op_concatenates (OPERATOR_TYPE opcode, DB_TYPE type)
{
  return opcode == T_CONCAT || ((opcode == T_STRCAT || opcode == T_ADD) && QSTR_IS_ANY_CHAR_OR_BIT (type));
}

/* who computes a function in a program */
ARITH_PROGRAM
arith_function_program (FUNC_CODE code)
{
  static_assert (PT_LAST_FUNC_CODE - PT_MIN == 77, "a new function needs a body, a step or the reason why it has none");
  switch (code)
    {
    case F_SET:
    case F_MULTISET:
    case F_SEQUENCE:
    case F_ELT:
    case F_BENCHMARK:
      return ARITH_PROGRAM_STEP;
    case F_VID:
    case F_CLASS_OF:
    case F_INSERT_SUBSTRING:
      return ARITH_PROGRAM_BODY;
    case F_TABLE_SET:		/* a query: CBRD-29030 */
    case F_TABLE_MULTISET:
    case F_TABLE_SEQUENCE:
    case F_MIDXKEY:		/* the key of an index scan */
      return ARITH_PROGRAM_NODE;
    case F_GENERIC:		/* it can only fail, and the compiler of a statement refuses it */
      return ARITH_PROGRAM_NOBODY;
    default:
      return (code >= F_JSON_OBJECT && code <= F_JSON_VALID) || (code >= F_REGEXP_COUNT && code <= F_REGEXP_SUBSTR) ? ARITH_PROGRAM_BODY : ARITH_PROGRAM_NODE;	/* an aggregate or an analytic function */
    }
}
