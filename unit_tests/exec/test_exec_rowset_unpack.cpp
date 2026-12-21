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
 * test_exec_rowset_unpack.cpp - list file tuples into a rowset (CBRD-28931)
 *
 * The tuples are written by the list file's own assembler (qfile_tuple_size/fill) and every cell a rowset delivers is
 * compared with what the list scan's reader (qfile_slot_read_column_value) reads from the same tuple: value, type,
 * NULL, and the bytes of a string. RowsetUnpack: a single-row rowset and batches of 256 and 1,024 rows deliver the
 * same values for every fixed-width type, plain and compressed strings, DBVAL types and NULLs, from stable and from
 * reused input; slices point into stable tuples and into the arena otherwise; a constant column is decoded once.
 * RowsetDeferred: deferred columns are decoded only when asked, only for active rows, monotonically. RowsetKernel:
 * every kernel variant matches the reader. RowsetUnpackArena: batches that fit the slab allocate nothing.
 */

#include "gtest/gtest.h"

#include "exec_alloc_count.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"

#include <algorithm>
#include <cstring>
#include <functional>
#include <string>
#include <vector>

#include "db_date.h"
#include "dbtype.h"
#include "error_manager.h"
#include "exec_test_hooks.h"
#include "internal_lob_marker.h"
#include "language_support.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "qfile_tuple_layout.h"
#include "rowset.h"

using namespace exec_test;

namespace
{
  // a column of the test lists: its domain and the value of row r (NULL when (r + column) % 7 == 0)
  struct col_def
  {
    TP_DOMAIN *dom;
    std::function<void (int, DB_VALUE *)> make;
  };

  std::string varied_string (int r)
  {
    return r % 13 == 5 ? std::string () : "v" + std::to_string (r) + std::string ((size_t) (r % 50), 'a' + r % 26);
  }

  // 600 characters that compress
  std::string long_string (int r)
  {
    std::string s;
    while (s.size () < 600)
      {
	s += "row" + std::to_string (r) + "-";
      }
    return s.substr (0, 600);
  }

  void make_datetime (int r, DB_DATETIME *dt)
  {
    ASSERT_EQ (db_datetime_encode (dt, 1 + r % 12, 1 + r % 28, 2000 + r % 30, r % 24, r % 60, (r * 7) % 60, r % 1000),
	       NO_ERROR);
  }

  void coerce (const DB_VALUE *src, TP_DOMAIN *dom, DB_VALUE *out)
  {
    ASSERT_EQ (tp_value_coerce (src, out, dom), DOMAIN_COMPATIBLE);
  }

  TP_DOMAIN *numeric (int precision, int scale)
  {
    return tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, precision, scale, nullptr, 0);
  }

  // every type the rowset has a format for, and a DIRECT and a COMPOSITE DBVAL type
  std::vector<col_def> all_columns ()
  {
    return
    {
      {
	tp_domain_resolve_default (DB_TYPE_INTEGER), [] (int r, DB_VALUE *v)
	{
	  db_make_int (v, r * 7 - 3000);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_BIGINT), [] (int r, DB_VALUE *v)
	{
	  db_make_bigint (v, r * 1000000007LL);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_SHORT), [] (int r, DB_VALUE *v)
	{
	  db_make_short (v, (short) (r - 500));
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_DOUBLE), [] (int r, DB_VALUE *v)
	{
	  db_make_double (v, r * 0.5 - 1.25);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_FLOAT), [] (int r, DB_VALUE *v)
	{
	  db_make_float (v, r * 0.25f);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_DATE), [] (int r, DB_VALUE *v)
	{
	  db_make_date (v, 1 + r % 12, 1 + r % 28, 2000 + r % 30);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_TIME), [] (int r, DB_VALUE *v)
	{
	  db_make_time (v, r % 24, r % 60, (r * 7) % 60);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_TIMESTAMP), [] (int r, DB_VALUE *v)
	{
	  db_make_timestamp (v, 1700000000 + r);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_DATETIME), [] (int r, DB_VALUE *v)
	{
	  DB_DATETIME dt;
	  make_datetime (r, &dt);
	  db_make_datetime (v, &dt);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_TIMESTAMPTZ), [] (int r, DB_VALUE *v)
	{
	  DB_TIMESTAMPTZ t { (DB_TIMESTAMP) (1700000000 + r), 0 };
	  db_make_timestamptz (v, &t);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_DATETIMETZ), [] (int r, DB_VALUE *v)
	{
	  DB_DATETIMETZ t;
	  make_datetime (r, &t.datetime);
	  t.tz_id = 0;
	  db_make_datetimetz (v, &t);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_TIMESTAMPLTZ), [] (int r, DB_VALUE *v)
	{
	  db_make_timestampltz (v, 1700000000 + r);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_DATETIMELTZ), [] (int r, DB_VALUE *v)
	{
	  DB_DATETIME dt;
	  make_datetime (r, &dt);
	  db_make_datetimeltz (v, &dt);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_MONETARY), [] (int r, DB_VALUE *v)
	{
	  db_make_monetary (v, DB_CURRENCY_DOLLAR, r * 1.5);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_OID), [] (int r, DB_VALUE *v)
	{
	  OID oid { r, (short) (r % 100), 0 };
	  db_make_oid (v, &oid);
	}
      },
      {
	tp_domain_resolve (DB_TYPE_CHAR, nullptr, 12, 0, nullptr, LANG_SYS_COLLATION), [] (int r, DB_VALUE *v)
	{
	  static thread_local std::string s;
	  s = "c" + std::to_string (r);
	  db_make_char (v, 12, s.c_str (), (int) s.size (), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_VARCHAR), [] (int r, DB_VALUE *v)
	{
	  static thread_local std::string s;
	  s = varied_string (r);
	  db_make_varchar (v, DB_MAX_VARCHAR_PRECISION, s.c_str (), (int) s.size (), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_VARCHAR), [] (int r, DB_VALUE *v)
	{
	  static thread_local std::string s;
	  s = long_string (r);
	  db_make_varchar (v, DB_MAX_VARCHAR_PRECISION, s.c_str (), (int) s.size (), LANG_SYS_CODESET, LANG_SYS_COLLATION);
	}
      },
      {
	numeric (10, 2), [] (int r, DB_VALUE *v)
	{
	  DB_VALUE d;
	  db_make_double (&d, r * 1.25 - 300);
	  coerce (&d, numeric (10, 2), v);
	}
      },
      {
	numeric (30, 5), [] (int r, DB_VALUE *v)
	{
	  DB_VALUE d;
	  db_make_bigint (&d, r * 123456789012LL);
	  coerce (&d, numeric (30, 5), v);
	}
      },
      {
	tp_domain_resolve_default (DB_TYPE_JSON), [] (int r, DB_VALUE *v)
	{
	  const std::string s = "{\"r\":" + std::to_string (r) + ",\"s\":\"" + varied_string (r) + "\"}";
	  ASSERT_EQ (db_json_val_from_str (s.c_str (), (int) s.size (), v), NO_ERROR);
	}
      },
    };
  }

  std::vector<int> types_of (const std::vector<col_def> &cols)
  {
    std::vector<int> types;
    for (const col_def &col : cols)
      {
	types.push_back (TP_DOMAIN_TYPE (col.dom));
      }
    return types;
  }

  // tuples of a list of cols written back to back, as on a list page
  struct tuple_set
  {
    QFILE_TUPLE_VALUE_TYPE_LIST tl {};
    std::vector<uint64_t> page;
    std::vector<const char *> tuples;

    tuple_set (const std::vector<col_def> &cols, int rows, std::function<bool (int, int)> is_null = nullptr)
    {
      const int n = (int) cols.size ();
      EXPECT_EQ (qfile_type_list_alloc (&tl, n, QFILE_TUPLE_HDR_SIZE_FORWARD), NO_ERROR);
      for (int c = 0; c < n; c++)
	{
	  tl.domp[c] = cols[c].dom;
	}
      qfile_set_layout (&tl);

      std::vector<std::vector<char>> bytes ((size_t) rows);
      for (int r = 0; r < rows; r++)
	{
	  std::vector<DB_VALUE> values ((size_t) n);
	  std::vector<QFILE_TUPLE_COL_SRC> src ((size_t) n);
	  for (int c = 0; c < n; c++)
	    {
	      db_make_null (&values[c]);
	      if (is_null != nullptr ? !is_null (r, c) : (r + c) % 7 != 0)
		{
		  cols[c].make (r, &values[c]);
		}
	      qfile_col_src_set_value (&src[c], &values[c]);
	    }
	  bool has_null = false;
	  const int size = qfile_tuple_size (&tl, src.data (), n, &has_null);
	  EXPECT_GT (size, 0);
	  bytes[r].assign ((size_t) size, 0);
	  EXPECT_EQ (qfile_tuple_fill (&tl, src.data (), n, bytes[r].data (), size, has_null), NO_ERROR);
	  for (DB_VALUE &v : values)
	    {
	      pr_clear_value (&v);
	    }
	}

      size_t total = 0;
      for (const std::vector<char> &b : bytes)
	{
	  total += (b.size () + 7) / 8 * 8;
	}
      page.assign (total / 8, 0);
      char *at = reinterpret_cast<char *> (page.data ());
      for (const std::vector<char> &b : bytes)
	{
	  std::memcpy (at, b.data (), b.size ());
	  tuples.push_back (at);
	  at += (b.size () + 7) / 8 * 8;
	}
    }

    ~tuple_set ()
    {
      free (tl.domp);
    }

    const char *lo () const
    {
      return reinterpret_cast<const char *> (page.data ());
    }
    const char *hi () const
    {
      return lo () + page.size () * 8;
    }
  };

  // a copy of tuples [first, first + n) the test overwrites once they are unpacked, as a reused input buffer
  struct reused_input
  {
    std::vector<uint64_t> buf;
    std::vector<const char *> tuples;

    reused_input (const tuple_set &ts, int first, int n)
    {
      size_t total = 0;
      for (int r = first; r < first + n; r++)
	{
	  total += (QFILE_GET_TUPLE_LENGTH (ts.tuples[r]) + 7) / 8 * 8;
	}
      buf.assign (total / 8, 0);
      char *at = reinterpret_cast<char *> (buf.data ());
      for (int r = first; r < first + n; r++)
	{
	  std::memcpy (at, ts.tuples[r], QFILE_GET_TUPLE_LENGTH (ts.tuples[r]));
	  tuples.push_back (at);
	  at += (QFILE_GET_TUPLE_LENGTH (ts.tuples[r]) + 7) / 8 * 8;
	}
    }

    void clobber ()
    {
      std::memset (buf.data (), 0xa5, buf.size () * 8);
    }
  };

  // unpacks rows [first, first + n) of ts into rs, from the page (stable) or from a reused copy
  int unpack (ROWSET *rs, const tuple_set &ts, int first, int n, bool stable, int flags = 0)
  {
    if (stable)
      {
	ROWSET_INPUT in { &ts.tl, &ts.tuples[first], (uint32_t) n, ts.lo (), ts.hi () };
	return rowset_unpack (rs, &in, flags);
      }
    reused_input copy (ts, first, n);
    ROWSET_INPUT in { &ts.tl, copy.tuples.data (), (uint32_t) n, nullptr, nullptr };
    const int error = rowset_unpack (rs, &in, flags);
    copy.clobber ();
    return error;
  }

  // the cell (row of rs, column c) holds what the list scan reads from tuple r
  ::testing::AssertionResult same_cell (const ROWSET *rs, uint32_t row, const tuple_set &ts, int r, int c)
  {
    QFILE_TUPLE_RECORD slot = QFILE_TUPLE_RECORD_INITIALIZER;
    DB_VALUE got, ref;
    bool ref_null = false;
    ::testing::AssertionResult result = ::testing::AssertionSuccess ();

    db_make_null (&ref);
    qfile_slot_set_tuple_ptr_and_layout (&slot, (char *) ts.tuples[r], 0, &ts.tl);
    if (qfile_slot_read_column_value (&slot, c, ts.tl.domp[c], &ref, true, &ref_null) != NO_ERROR)
      {
	return ::testing::AssertionFailure () << "the reader failed at row " << r << " column " << c;
      }
    if (rowset_get_dbval (rs, (uint32_t) c, row, &got) != NO_ERROR)
      {
	result = ::testing::AssertionFailure () << "rowset_get_dbval failed";
      }
    else if (ref_null != (bool) DB_IS_NULL (&got))
      {
	result = ::testing::AssertionFailure () << "NULL " << DB_IS_NULL (&got) << ", the reader " << ref_null;
      }
    else if (!ref_null && DB_VALUE_TYPE (&got) != DB_VALUE_TYPE (&ref))
      {
	result = ::testing::AssertionFailure () << "type " << DB_VALUE_TYPE (&got) << ", the reader " <<
		 DB_VALUE_TYPE (&ref);
      }
    else if (!ref_null && tp_value_compare (&got, &ref, 1, 1) != DB_EQ)
      {
	result = ::testing::AssertionFailure () << "a different value";
      }
    else if (!ref_null && TP_IS_CHAR_TYPE (DB_VALUE_TYPE (&ref))
	     && (db_get_string_size (&got) != db_get_string_size (&ref)
		 || std::memcmp (db_get_string (&got), db_get_string (&ref), db_get_string_size (&ref)) != 0))
      {
	result = ::testing::AssertionFailure () << "different bytes";
      }
    pr_clear_value (&ref);
    if (!result)
      {
	result << " at row " << r << " column " << c << " (rowset row " << row << ")";
      }
    return result;
  }

  bool inside (const void *p, const char *lo, const char *hi)
  {
    return static_cast<const char *> (p) >= lo && static_cast<const char *> (p) < hi;
  }

  class RowsetTest : public ::testing::Test
  {
    protected:
      void SetUp () override
      {
	er_clear ();
	exec_test_reset_counts ();
      }
  };

  using RowsetUnpack = RowsetTest;
  using RowsetDeferred = RowsetTest;
  using RowsetKernel = RowsetTest;
  using RowsetUnpackArena = RowsetTest;
}

TEST_F (RowsetUnpack, SingleRowAndBatchesCarryTheListScanValues)
{
  const std::vector<col_def> cols = all_columns ();
  const tuple_set ts (cols, 1000);
  const uint16_t caps[] = { 1, ROWSET_DEFAULT_CAP, ROWSET_MAX_CAP };

  for (uint16_t cap : caps)
    {
      for (int stable = 0; stable < 2; stable++)
	{
	  rowset_buffer b (out_of (types_of (cols), cap, 65536));
	  for (int first = 0; first < 1000; first += cap)
	    {
	      const int n = std::min<int> (cap, 1000 - first);
	      ASSERT_EQ (unpack (b.rs (), ts, first, n, stable), NO_ERROR) << er_msg ();
	      ASSERT_EQ (b.rs ()->cnt, n);
	      ASSERT_TRUE (rowset_all_active (b.rs ()));
	      for (int row = 0; row < n; row++)
		{
		  for (int c = 0; c < (int) cols.size (); c++)
		    {
		      ASSERT_TRUE (same_cell (b.rs (), row, ts, first + row, c)) << "cap " << cap << " stable " << stable;
		    }
		}
	    }
	}
    }
}

TEST_F (RowsetUnpack, SlicesPointIntoStableTuplesAndCopiesOtherwise)
{
  const std::vector<col_def> cols = all_columns ();
  const std::vector<col_def> strings = { cols[0], cols[16], cols[17] };
  const tuple_set ts (strings, 256, [] (int, int)
  {
    return false;
  });
  rowset_buffer b (out_of (types_of (strings), 256, 4096));
  ROWSET *rs = b.rs ();
  const char *slab_lo = rs->arena.base, *slab_hi = rs->arena.base + rs->arena.cap;

  // stable input: a plain string is pointed at in its tuple, a compressed one is decompressed into the arena
  ASSERT_EQ (unpack (rs, ts, 0, 256, true), NO_ERROR);
  for (uint32_t row = 0; row < 256; row++)
    {
      const ROWSET_SLICE *plain = rowset_slice (&rs->cols[1], row);
      const ROWSET_SLICE *packed = rowset_slice (&rs->cols[2], row);
      if (plain->len > 0)
	{
	  ASSERT_TRUE (inside (plain->ptr, ts.tuples[row], ts.tuples[row] + QFILE_GET_TUPLE_LENGTH (ts.tuples[row])));
	}
      ASSERT_EQ (packed->len, 600u);
      ASSERT_FALSE (inside (packed->ptr, ts.lo (), ts.hi ()));
      ASSERT_EQ ((uintptr_t) packed->ptr % ROWSET_VALUE_ALIGN, 0u);
      ASSERT_EQ (plain->flags | packed->flags, 0u);
    }
  EXPECT_NE (rs->arena.overflow, nullptr) << "256 decompressed values of 600 bytes overflow a 4 KB slab";

  // reused input: every string is copied, 8-aligned, and survives the input being overwritten
  ASSERT_EQ (unpack (rs, ts, 0, 256, false), NO_ERROR);
  for (uint32_t row = 0; row < 256; row++)
    {
      const ROWSET_SLICE *plain = rowset_slice (&rs->cols[1], row);
      if (plain->len > 0)
	{
	  ASSERT_FALSE (inside (plain->ptr, ts.lo (), ts.hi ()));
	  ASSERT_EQ ((uintptr_t) plain->ptr % ROWSET_VALUE_ALIGN, 0u);
	}
      for (int c = 0; c < 3; c++)
	{
	  ASSERT_TRUE (same_cell (rs, row, ts, (int) row, c));
	}
    }
  EXPECT_TRUE (inside (rowset_slice (&rs->cols[1], 1)->ptr, slab_lo, slab_hi)) << "the first copies go to the slab";

  // one tuple outside the stable range (an overflow tuple assembled elsewhere) is copied, the others are not
  reused_input outside (ts, 3, 1);
  std::vector<const char *> tuples (ts.tuples.begin (), ts.tuples.begin () + 8);
  tuples[3] = outside.tuples[0];
  ROWSET_INPUT in { &ts.tl, tuples.data (), 8, ts.lo (), ts.hi () };
  ASSERT_EQ (rowset_unpack (rs, &in, 0), NO_ERROR);
  outside.clobber ();
  for (uint32_t row = 0; row < 8; row++)
    {
      EXPECT_EQ (inside (rowset_slice (&rs->cols[1], row)->ptr, ts.lo (), ts.hi ()), row != 3) << row;
      EXPECT_TRUE (same_cell (rs, row, ts, (int) row, 1));
    }
}

TEST_F (RowsetUnpack, ConstantColumnIsDecodedOncePerBatch)
{
  const std::vector<col_def> cols = all_columns ();
  const col_def same = { cols[16].dom, [] (int, DB_VALUE *v)
  {
    db_make_varchar (v, DB_MAX_VARCHAR_PRECISION, "constant", 8, LANG_SYS_CODESET, LANG_SYS_COLLATION);
  }
		       };
  const std::vector<col_def> two = { cols[0], same };
  const tuple_set ts (two, 256, [] (int, int)
  {
    return false;
  });
  out_shape shape = out_of (types_of (two), 256, 4096);
  shape.cols[1].flags = RCOL_FLAG_CONST;
  rowset_buffer b (shape);

  ASSERT_EQ (unpack (b.rs (), ts, 0, 256, true), NO_ERROR);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 256u + 1u);
  for (uint32_t row = 0; row < 256; row++)
    {
      ASSERT_TRUE (same_cell (b.rs (), row, ts, (int) row, 1));
    }
}

TEST_F (RowsetUnpack, LobStreamVarcharStaysEncoded)
{
  const std::string text = std::string (INTERNAL_LOB_MARKER_PAYLOAD_PREFIX) + ":stream-of-row";
  const col_def marked = { tp_domain_resolve_default (DB_TYPE_VARCHAR), [&text] (int, DB_VALUE *v)
  {
    ASSERT_EQ (db_make_internal_lob_marker_value (v, DB_TYPE_VARCHAR, text.c_str (), (int) text.size (),
	       DB_VALUE_INTERNAL_LOB_MARKER_STREAM), NO_ERROR);
  }
			 };
  const tuple_set ts ({ marked }, 2, [] (int, int)
  {
    return false;
  });
  rowset_buffer b (out_of ({ DB_TYPE_VARCHAR }, 4, 4096));

  for (int stable = 0; stable < 2; stable++)
    {
      ASSERT_EQ (unpack (b.rs (), ts, 0, 2, stable), NO_ERROR);
      for (uint32_t row = 0; row < 2; row++)
	{
	  EXPECT_EQ (rowset_slice (&b.rs ()->cols[0], row)->flags, (uint32_t) RCOL_SLICE_ENCODED);
	  DB_VALUE got;
	  DB_TYPE type;
	  const char *data = nullptr;
	  int size = 0;
	  ASSERT_EQ (rowset_get_dbval (b.rs (), 0, row, &got), NO_ERROR);
	  ASSERT_TRUE (db_get_internal_lob_marker_text (&got, DB_VALUE_INTERNAL_LOB_MARKER_STREAM, &type, &data, &size));
	  EXPECT_EQ (std::string (data, (size_t) size), text);
	  pr_clear_value (&got);
	}
    }
}

TEST_F (RowsetUnpack, LayoutThatDiffersIsRefused)
{
  const std::vector<col_def> cols = all_columns ();
  const tuple_set ts ({ cols[0], cols[16] }, 4);
  rowset_buffer swapped (out_of ({ DB_TYPE_VARCHAR, DB_TYPE_INTEGER }, 4));
  rowset_buffer wider (out_of ({ DB_TYPE_BIGINT, DB_TYPE_VARCHAR }, 4));
  rowset_buffer shorter (out_of ({ DB_TYPE_INTEGER }, 4));

  EXPECT_EQ (unpack (swapped.rs (), ts, 0, 4, true), ER_QPROC_CORRUPT_PLAN_BLOB);
  EXPECT_EQ (swapped.rs ()->cnt, 0u);
  // the same kind of column, another type: a BIGINT element would read 8 bytes of a 4-byte INTEGER
  EXPECT_EQ (unpack (wider.rs (), ts, 0, 4, true), ER_QPROC_CORRUPT_PLAN_BLOB);
  EXPECT_EQ (unpack (shorter.rs (), ts, 0, 4, true), ER_QPROC_CORRUPT_PLAN_BLOB);
}

namespace
{
  // 0 INTEGER and 1 VARCHAR eager, 2 VARCHAR, 3 NUMERIC and 4 BIGINT deferred, 5 DOUBLE eager after them
  std::vector<col_def> deferred_columns ()
  {
    const std::vector<col_def> cols = all_columns ();
    return { cols[0], cols[16], cols[17], cols[18], cols[1], cols[3] };
  }
}

TEST_F (RowsetDeferred, ExcludedRowsAreNeverDecoded)
{
  const std::vector<col_def> cols = deferred_columns ();
  const tuple_set ts (cols, 256);

  for (int stable = 0; stable < 2; stable++)
    {
      rowset_buffer b (out_of (types_of (cols), 256, 65536, 2, 5));
      ROWSET *rs = b.rs ();

      exec_test_reset_counts ();
      ASSERT_EQ (unpack (rs, ts, 0, 256, stable), NO_ERROR);
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 256u * 3);
      for (uint32_t c = 0; c < 6; c++)
	{
	  EXPECT_EQ (rowset_col_ready (rs, c), c < 2 || c == 5) << c;
	}

      // a filter keeps the even rows
      for (uint32_t row = 1; row < 256; row += 2)
	{
	  rowset_mask_exclude (rs, row);
	}
      ASSERT_EQ (rs->mask.active_cnt, 128u);

      exec_test_reset_counts ();
      ASSERT_EQ (rowset_materialize_col (rs, 3), NO_ERROR);
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 128u * 2) << "columns 2 and 3, active rows";
      EXPECT_EQ (rs->delay->expanded_up_to, 4u);
      EXPECT_TRUE (rowset_col_ready (rs, 2) && rowset_col_ready (rs, 3));
      EXPECT_FALSE (rowset_col_ready (rs, 4));

      ASSERT_EQ (rowset_materialize_col (rs, 2), NO_ERROR);
      ASSERT_EQ (rowset_materialize_col (rs, 5), NO_ERROR);
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 128u * 2) << "nothing more to decode";
      ASSERT_EQ (rowset_materialize_col (rs, 4), NO_ERROR);
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 128u * 3);
      EXPECT_EQ (rs->delay->expanded_up_to, 5u);

      for (uint32_t row = 0; row < 256; row += 2)
	{
	  for (int c = 0; c < 6; c++)
	    {
	      ASSERT_TRUE (same_cell (rs, row, ts, (int) row, c)) << "stable " << stable;
	    }
	}
      // an excluded row's DBVAL cell was never filled
      EXPECT_TRUE (DB_IS_NULL (rowset_dbval (&rs->cols[3], 1)));
    }
}

TEST_F (RowsetDeferred, DenseAndSparseExpansionAgree)
{
  const std::vector<col_def> cols = deferred_columns ();
  const tuple_set ts (cols, 300);
  rowset_buffer dense (out_of (types_of (cols), 300, 65536, 2, 5));
  rowset_buffer sparse (out_of (types_of (cols), 300, 65536, 2, 5));

  ASSERT_EQ (unpack (dense.rs (), ts, 0, 300, true), NO_ERROR);
  ASSERT_EQ (unpack (sparse.rs (), ts, 0, 300, false), NO_ERROR);
  for (uint32_t row = 0; row < 300; row++)
    {
      if (row % 5 == 0 || row == 299)
	{
	  rowset_mask_exclude (sparse.rs (), row);
	}
    }
  exec_test_reset_counts ();
  ASSERT_EQ (rowset_materialize_col (dense.rs (), 4), NO_ERROR);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 300u * 3);
  exec_test_reset_counts ();
  ASSERT_EQ (rowset_materialize_col (sparse.rs (), 2), NO_ERROR);
  ASSERT_EQ (rowset_materialize_col (sparse.rs (), 4), NO_ERROR);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), (uint64_t) sparse.rs ()->mask.active_cnt * 3);

  for (uint32_t row = 0; row < 300; row++)
    {
      for (int c = 0; c < 6; c++)
	{
	  ASSERT_TRUE (same_cell (dense.rs (), row, ts, (int) row, c));
	  if (rowset_row_active (sparse.rs (), row))
	    {
	      ASSERT_TRUE (same_cell (sparse.rs (), row, ts, (int) row, c));
	    }
	}
    }
}

TEST_F (RowsetDeferred, KeyOnlyDecodesOnlyTheKeys)
{
  const std::vector<col_def> cols = deferred_columns ();
  const tuple_set ts (cols, 100);
  rowset_buffer b (out_of (types_of (cols), 128, 65536, 2, 5));

  ASSERT_EQ (unpack (b.rs (), ts, 0, 100, true, ROWSET_UNPACK_KEY_ONLY), NO_ERROR);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 100u * 2);
  EXPECT_EQ (b.rs ()->delay->layout, nullptr);
  for (uint32_t row = 0; row < 100; row++)
    {
      ASSERT_TRUE (same_cell (b.rs (), row, ts, (int) row, 0));
      ASSERT_TRUE (same_cell (b.rs (), row, ts, (int) row, 1));
    }
}

TEST_F (RowsetDeferred, ConstantDeferredColumnComesFromTheFirstActiveRow)
{
  const std::vector<col_def> base = deferred_columns ();
  const col_def same = { base[4].dom, [] (int, DB_VALUE *v)
  {
    db_make_bigint (v, 42);
  }
		       };
  std::vector<col_def> cols = base;
  cols[4] = same;
  const tuple_set ts (cols, 64, [] (int r, int c)
  {
    return c != 4 && (r + c) % 7 == 0;
  });
  out_shape shape = out_of (types_of (cols), 64, 65536, 2, 5);
  shape.cols[4].flags = RCOL_FLAG_CONST;
  rowset_buffer b (shape);

  ASSERT_EQ (unpack (b.rs (), ts, 0, 64, true), NO_ERROR);
  rowset_mask_exclude (b.rs (), 0);
  rowset_mask_exclude (b.rs (), 1);
  exec_test_reset_counts ();
  ASSERT_EQ (rowset_materialize_col (b.rs (), 4), NO_ERROR);
  EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_ROWSET_DECODE), 62u * 2 + 1);
  for (uint32_t row = 2; row < 64; row++)
    {
      ASSERT_TRUE (same_cell (b.rs (), row, ts, (int) row, 4));
    }
}

TEST_F (RowsetKernel, EveryVariantMatchesTheListScan)
{
  const std::vector<col_def> cols = deferred_columns ();
  const tuple_set ts (cols, 300);
  int variants = 0;

  for (uint16_t cap :
       {
	       (uint16_t) 1, (uint16_t) ROWSET_DEFAULT_CAP
       })
    {
      for (int deferred = 0; deferred < 2; deferred++)
	{
	  for (int stable = 0; stable < 2; stable++)
	    {
	      for (int key_only = 0; key_only <= deferred; key_only++, variants++)
		{
		  rowset_buffer b (out_of (types_of (cols), cap, 65536, deferred ? 2 : 0, deferred ? 5 : 0));
		  ROWSET *rs = b.rs ();
		  for (int first = 0; first < 300; first += cap)
		    {
		      const int n = std::min<int> (cap, 300 - first);
		      ASSERT_EQ (unpack (rs, ts, first, n, stable, key_only ? ROWSET_UNPACK_KEY_ONLY : 0), NO_ERROR);
		      if (deferred && !key_only)
			{
			  for (int row = 0; row < n; row++)
			    {
			      if ((first + row) % 3 == 0)
				{
				  rowset_mask_exclude (rs, (uint32_t) row);
				}
			    }
			  ASSERT_EQ (rowset_materialize_col (rs, 4), NO_ERROR);
			}
		      for (int row = 0; row < n; row++)
			{
			  for (int c = 0; c < 6; c++)
			    {
			      const bool readable = key_only ? c < 2 : rowset_row_active (rs, (uint32_t) row);
			      if (readable)
				{
				  ASSERT_TRUE (same_cell (rs, (uint32_t) row, ts, first + row, c))
				      << "cap " << cap << " deferred " << deferred << " stable " << stable << " key only "
				      << key_only;
				}
			    }
			}
		    }
		}
	    }
	}
    }
  EXPECT_EQ (variants, 12);
}

TEST_F (RowsetUnpackArena, BatchesThatFitAllocateNothing)
{
  const std::vector<col_def> cols = all_columns ();
  const std::vector<col_def> three = { cols[0], cols[16], cols[18] };
  const tuple_set ts (three, 256);
  rowset_buffer b (out_of (types_of (three), 256, 65536));

  for (int stable = 0; stable < 2; stable++)
    {
      // the reused input is copied before the count starts
      reused_input copy (ts, 0, 256);
      ROWSET_INPUT in { &ts.tl, stable ? ts.tuples.data () : copy.tuples.data (), 256, stable ? ts.lo () : nullptr,
			stable ? ts.hi () : nullptr
		      };
      // the first batch may load what the types read once a process
      ASSERT_EQ (rowset_unpack (b.rs (), &in, 0), NO_ERROR);
      exec_test_reset_counts ();
      const uint64_t heap_before = heap_alloc_count;
      for (int batch = 0; batch < 100; batch++)
	{
	  ASSERT_EQ (rowset_unpack (b.rs (), &in, 0), NO_ERROR);
	}
      EXPECT_EQ (heap_alloc_count - heap_before, 0u) << "stable " << stable;
      EXPECT_EQ (exec_test_get_count (EXEC_TEST_COUNTER_PRIVATE_ALLOC), 0u) << "stable " << stable;
      EXPECT_EQ (b.rs ()->arena.overflow, nullptr);
    }
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
