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
 * rowset_unpack_impl.i - the body of one unpack kernel (CBRD-28929)
 *
 * rowset_unpack.c includes this file once per variant, with these defined to 0 or 1, so each variant is compiled
 * with its tests folded away:
 *   RU_NAME         the function's name
 *   RU_SINGLE_ROW   the rowset's cap is 1: one tuple, no row loop
 *   RU_HAS_DELAYED  the rowset has a deferred region: columns [du_start, du_end) are only positioned
 *   RU_ZERO_COPY    the input names a stable range: a value of a tuple inside it is pointed at, not copied
 *   RU_KEY_ONLY     only columns [0, du_start) are decoded; nothing is kept for the others (with RU_HAS_DELAYED)
 * and undefines them at its end.
 */

static int
RU_NAME (ROWSET * rs, const ROWSET_INPUT * in)
{
  const QFILE_TUPLE_VALUE_TYPE_LIST *layout = in->layout;
  const uint32_t rows = RU_SINGLE_ROW ? 1 : in->tuple_cnt;
  const uint32_t eager_end = (RU_HAS_DELAYED || RU_KEY_ONLY) ? rs->delay->du_start : rs->col_cnt;
  QFILE_TUPLE_RECORD slot = QFILE_TUPLE_RECORD_INITIALIZER;
  const char *tpl;
  uint32_t r, c;
  int error;
  bool stable;

  for (r = 0; r < rows; r++)
    {
      /* counted before its values, so a reset after a failure clears the DBVAL cells this row filled */
      rs->cnt = (uint16_t) (r + 1);
      tpl = in->tuples[r];
      stable = RU_ZERO_COPY && tpl >= in->stable_lo && tpl + QFILE_GET_TUPLE_LENGTH (tpl) <= in->stable_hi;
      if (RU_HAS_DELAYED && !RU_KEY_ONLY && !stable)
	{
	  /* the deferred values are decoded after the input has moved on: the tuple goes into the arena first */
	  tpl = ru_stable_bytes (rs, tpl, QFILE_GET_TUPLE_LENGTH (tpl), false);
	  if (tpl == NULL)
	    {
	      return ER_OUT_OF_VIRTUAL_MEMORY;
	    }
	  stable = true;
	}
      qfile_slot_set_tuple_ptr_and_layout (&slot, (char *) tpl, 0, layout);

      for (c = 0; c < eager_end; c++)
	{
	  error = ru_unpack_col (rs, &slot, c, r, r == 0, stable);
	  if (error != NO_ERROR)
	    {
	      return error;
	    }
	}

      if (RU_HAS_DELAYED && !RU_KEY_ONLY)
	{
	  rs->delay->tuples[r] = tpl;
	  rs->delay->next_off[r] = ru_cursor (&slot, rs->delay->du_start);
	  for (c = rs->delay->du_end; c < rs->col_cnt; c++)
	    {
	      error = ru_unpack_col (rs, &slot, c, r, r == 0, stable);
	      if (error != NO_ERROR)
		{
		  return error;
		}
	    }
	}
    }

  if (RU_HAS_DELAYED)
    {
      /* a key-only batch keeps no tuples, so its deferred columns cannot be materialized */
      rs->delay->layout = RU_KEY_ONLY ? NULL : layout;
    }
  rowset_mask_fill (rs);
  return NO_ERROR;
}

#undef RU_NAME
#undef RU_SINGLE_ROW
#undef RU_HAS_DELAYED
#undef RU_ZERO_COPY
#undef RU_KEY_ONLY
