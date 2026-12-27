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
 * rowset_key.h - the hash and the equality of key columns, for a batch (CBRD-28929)
 *
 * A join, an aggregate, a set operation and an IN list do not know the types of their keys. They settle each key column once,
 * before the rows, and ask here:
 *
 *   rowset_key_settle (compare, domain of side 0, domain of side 1, &key)	how the values of two columns meet
 *   rowset_key_make (&key, side, column, rows, cnt, &made)		the key of a side that is not the column itself
 *   rowset_key_hash (keys, columns, key_cnt, rows, cnt, hash, &row)	one hash of 64 bits for each row
 *   rowset_key_equal (keys, a, b, key_cnt, rows, cnt, equal, &row)	which rows have equal keys
 *
 * - Values that the comparison of the row path finds equal have equal hashes, and are equal here; no others are.
 * - Two types meet in one key form, which each side makes for the whole batch before the hash. So neither the hash nor the
 *   equality sees two types: integers as BIGINT; FLOAT, DOUBLE and MONETARY as DOUBLE; an integer with a NUMERIC, and two
 *   NUMERICs of different scales, as integers of the greater scale, in 64 or in 128 bits; where that is too narrow, and for a
 *   NUMERIC without a precision, as ROWSET_NUM_DECIMAL. A pair of two families (a DATE with a DATETIME, a string with a number)
 *   is refused: the statement converts both to the common type first (domain_decide_hash_join_key ()), as the row path does.
 * - A made column is an ordinary column of a fixed size: whoever keeps rows copies its cells as they are. Only the functions
 *   here read them.
 * - NULL is a value of its own that equals NULL, as in a GROUP BY. A join takes the rows with a NULL key out of its mask before.
 * - The hash is of one execution; it is never stored in the database and is not the one of mht_valhash64 (). Use of its bits: a
 *   partition takes the top ones, one that is cut again the next lower ones, a bucket the low ones, a tag 16 bits from bit 32. Then
 *   nothing is hashed two times.
 * - The bytes of a NUMERIC are compared as they are when both sides have one scale. So a decoder must give each value the size
 *   that a list file gives it (rowset.h), also from a heap that keeps a wider one (_db_serial).
 */

#ifndef _ROWSET_KEY_H_
#define _ROWSET_KEY_H_

#include <stdint.h>

#include "rowset.h"
#include "rowset_string.h"

#define ROWSET_KEY_ALIGN      16U	/* the data of a made column */
#define ROWSET_KEY_CELL_MAX   24U	/* its widest cell */
#define ROWSET_TYPE_KEY       0xFE	/* the type_id of a made column whose cells are of no DB_TYPE */

#define ROWSET_KEY_FIRST      0x1	/* the first column of a key: hash[] is not read */
#define ROWSET_KEY_LAST       0x2

typedef struct rowset_key ROWSET_KEY;

/* wanted: the rows that are asked for and are not NULL */
typedef int (*ROWSET_KEY_MAKE) (const ROWSET_KEY * key, const ROWSET_COL * from, const uint64_t * wanted, uint32_t cnt,
				void *cells);
/* hash(in/out): of the columns before this one. at: ROWSET_KEY_FIRST, ROWSET_KEY_LAST */
typedef int (*ROWSET_KEY_HASH) (const ROWSET_KEY * key, const ROWSET_COL * col, const ROWSET_MASK * rows, uint32_t cnt,
				int at, uint64_t * hash, uint32_t * error_row);
/* rows(in/out): those that are not equal leave it */
typedef int (*ROWSET_KEY_EQUAL) (const ROWSET_KEY * key, const ROWSET_COL * a, const ROWSET_COL * b, ROWSET_MASK * rows,
				 uint32_t cnt, uint32_t * error_row);

struct rowset_key
{
  ROWSET_KEY_MAKE make[2];	/* of a side; NULL: its column is the key */
  ROWSET_KEY_HASH hash;
  ROWSET_KEY_EQUAL equal;
  uint8_t made_type;		/* DB_TYPE or ROWSET_TYPE_KEY of a made column ... */
  uint8_t made_size;		/* ... and the bytes of its cell */
  int16_t scale;		/* of a NUMERIC as an integer */
  ROWSET_STR_CMP rule;		/* of strings and JSON */
};

extern bool rowset_key_settle (const DOMAIN_COMPARE * compare, const struct tp_domain *domain_a,
			       const struct tp_domain *domain_b, ROWSET_KEY * key);
extern int rowset_key_make (const ROWSET_KEY * key, int side, const ROWSET_COL * from, const ROWSET_MASK * rows,
			    uint32_t cnt, ROWSET_COL * to);
extern int rowset_key_hash (const ROWSET_KEY * keys, const ROWSET_COL * const *cols, uint32_t key_cnt,
			    const ROWSET_MASK * rows, uint32_t cnt, uint64_t * hash, uint32_t * error_row);
extern int rowset_key_equal (const ROWSET_KEY * keys, const ROWSET_COL * const *a, const ROWSET_COL * const *b,
			     uint32_t key_cnt, const ROWSET_MASK * rows, uint32_t cnt, ROWSET_MASK * equal,
			     uint32_t * error_row);

#endif /* _ROWSET_KEY_H_ */
