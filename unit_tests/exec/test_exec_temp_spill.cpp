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
 * test_exec_temp_spill.cpp - the partitions a blocking operator spills to (CBRD-28932)
 *
 * The rows have eight columns of fixed, variable, compressed and NULL values, made by the list file's own assembler.
 * TempSpill: 100,000 rows go to 16 partitions, as active rows of rowsets and as raw tuples, and come back in batches
 * of every size with the same values in the same order; 100 seeks to places told during the reads read on from the
 * right row; no call returns with a page fixed; the partitions reach their temp files and the work area counts the
 * spill's memory; rows longer than a page come back whole; a rowset with deferred columns points into the spill's
 * read buffer. TempSpillTde: the partitions' temp files are encrypted when the query reads a TDE class, also a file
 * another query gave back, and so is every temp file a statement of either executor writes for such a class.
 * TempSpillCleanup: after a write error, a read error, or an end before the last row, destroying the spill leaves the
 * transaction and the query no temp file.
 */

#include "gtest/gtest.h"

#include "exec_diff.hpp"
#include "exec_plan_builder.hpp"
#include "exec_server_env.hpp"

#include <algorithm>
#include <cstdio>
#include <random>
#include <string>
#include <vector>

#include "db_date.h"
#include "dbtype.h"
#include "language_support.h"
#include "exec_mem_mgr.h"
#include "exec_test_hooks.h"
#include "file_manager.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "page_buffer.h"
#include "qexec_trace.h"
#include "qfile_tuple_layout.h"
#include "query_manager.h"
#include "rowset.h"
#include "system_parameter.h"
#include "temp_spill.h"
#include "thread_manager.hpp"
#include "tde.h"
#include "xserver_interface.h"

using namespace exec_test;

namespace
{
  constexpr int col_cnt = 8;
  constexpr uint32_t part_cnt = 16;

  std::string short_string (int r)
  {
    return r % 13 == 5 ? std::string () : "s" + std::to_string (r) + std::string ((size_t) (r % 40), 'a' + r % 26);
  }

  // 600 characters that compress, on every 37th row
  std::string long_or_short (int r)
  {
    if (r % 37 != 0)
      {
	return "t" + std::to_string (r);
      }
    std::string s;
    while (s.size () < 600)
      {
	s += "row" + std::to_string (r) + "-";
      }
    return s.substr (0, 600);
  }

  TP_DOMAIN *col_domain (int c)
  {
    switch (c)
      {
      case 0:
	return tp_domain_resolve_default (DB_TYPE_INTEGER);
      case 1:
	return tp_domain_resolve_default (DB_TYPE_BIGINT);
      case 2:
	return tp_domain_resolve_default (DB_TYPE_DOUBLE);
      case 3:
      case 4:
	return tp_domain_resolve_default (DB_TYPE_VARCHAR);
      case 5:
	return tp_domain_resolve (DB_TYPE_NUMERIC, nullptr, 20, 4, nullptr, 0);
      case 6:
	return tp_domain_resolve_default (DB_TYPE_DATETIME);
      default:
	return tp_domain_resolve (DB_TYPE_CHAR, nullptr, 12, 0, nullptr, 0);
      }
  }

  // the value of column c in row r: column 0 is the row's id and never NULL, the others are NULL on every 7th row
  void make_value (int r, int c, DB_VALUE *v)
  {
    DB_VALUE src;
    std::string s;
    DB_DATETIME dt;

    db_make_null (v);
    if (c > 0 && (r + c) % 7 == 0)
      {
	return;
      }
    switch (c)
      {
      case 0:
	db_make_int (v, r);
	break;
      case 1:
	db_make_bigint (v, (DB_BIGINT) r * 1000000007LL - 5);
	break;
      case 2:
	db_make_double (v, r * 0.25 - 100.5);
	break;
      case 3:
	s = short_string (r);
	db_make_string (&src, s.c_str ());
	ASSERT_EQ (tp_value_coerce (&src, v, col_domain (c)), DOMAIN_COMPATIBLE);
	break;
      case 4:
	s = long_or_short (r);
	db_make_string (&src, s.c_str ());
	ASSERT_EQ (tp_value_coerce (&src, v, col_domain (c)), DOMAIN_COMPATIBLE);
	break;
      case 5:
	db_make_double (&src, r * 1.0625 - 3000.5);
	ASSERT_EQ (tp_value_coerce (&src, v, col_domain (c)), DOMAIN_COMPATIBLE);
	break;
      case 6:
	ASSERT_EQ (db_datetime_encode (&dt, 1 + r % 12, 1 + r % 28, 2000 + r % 30, r % 24, r % 60, (r * 7) % 60,
				       r % 1000), NO_ERROR);
	db_make_datetime (v, &dt);
	break;
      default:
	s = "c" + std::to_string (r % 100000);
	db_make_string (&src, s.c_str ());
	ASSERT_EQ (tp_value_coerce (&src, v, col_domain (c)), DOMAIN_COMPATIBLE);
	break;
      }
  }

  int part_of (int r)
  {
    return (int) (((uint32_t) r * 2654435761U) >> 7) % (int) part_cnt;
  }

  // rows [0, rows) in the list file format, each 8-aligned in one buffer
  struct row_set
  {
    QFILE_TUPLE_VALUE_TYPE_LIST tl {};
    std::vector<uint64_t> buf;
    std::vector<const char *> tuples;

    explicit row_set (int rows)
    {
      EXPECT_EQ (qfile_type_list_alloc (&tl, col_cnt, QFILE_TUPLE_HDR_SIZE_FORWARD), NO_ERROR);
      for (int c = 0; c < col_cnt; c++)
	{
	  tl.domp[c] = col_domain (c);
	}
      qfile_set_layout (&tl);

      std::vector<std::vector<char>> bytes ((size_t) rows);
      for (int r = 0; r < rows; r++)
	{
	  DB_VALUE values[col_cnt];
	  QFILE_TUPLE_COL_SRC src[col_cnt];
	  for (int c = 0; c < col_cnt; c++)
	    {
	      make_value (r, c, &values[c]);
	      qfile_col_src_set_value (&src[c], &values[c]);
	    }
	  bool has_null = false;
	  const int size = qfile_tuple_size (&tl, src, col_cnt, &has_null);
	  EXPECT_GT (size, 0);
	  bytes[r].assign ((size_t) size, 0);
	  EXPECT_EQ (qfile_tuple_fill (&tl, src, col_cnt, bytes[r].data (), size, has_null), NO_ERROR);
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
      buf.assign (total / 8, 0);
      char *at = reinterpret_cast<char *> (buf.data ());
      for (const std::vector<char> &b : bytes)
	{
	  std::memcpy (at, b.data (), b.size ());
	  tuples.push_back (at);
	  at += (b.size () + 7) / 8 * 8;
	}
    }

    ~row_set ()
    {
      free (tl.domp);
    }

    const char *lo () const
    {
      return reinterpret_cast<const char *> (buf.data ());
    }
    const char *hi () const
    {
      return lo () + buf.size () * 8;
    }
  };

  out_shape row_shape (uint16_t cap)
  {
    std::vector<int> types;
    for (int c = 0; c < col_cnt; c++)
      {
	types.push_back (TP_DOMAIN_TYPE (col_domain (c)));
      }
    return out_of (types, cap, 4096);
  }

  // rows [first, first + n) of set unpacked into rs, all active
  void unpack_rows (const row_set &set, int first, int n, ROWSET *rs)
  {
    ROWSET_INPUT in;
    in.layout = &set.tl;
    in.tuples = set.tuples.data () + first;
    in.tuple_cnt = (uint32_t) n;
    in.stable_lo = set.lo ();
    in.stable_hi = set.hi ();
    ASSERT_EQ (rowset_unpack (rs, &in, 0), NO_ERROR);
  }

  // the cells of row in rs hold the values of row id
  void expect_row (const ROWSET *rs, uint32_t row, int id)
  {
    for (int c = 0; c < col_cnt; c++)
      {
	DB_VALUE got, want;
	ASSERT_EQ (rowset_get_dbval (rs, (uint32_t) c, row, &got), NO_ERROR);
	make_value (id, c, &want);
	ASSERT_EQ (DB_IS_NULL (&got), DB_IS_NULL (&want)) << "row " << id << " column " << c;
	if (!DB_IS_NULL (&want))
	  {
	    EXPECT_EQ (tp_value_compare (&got, &want, 1, 1), DB_EQ) << "row " << id << " column " << c;
	  }
	pr_clear_value (&want);
      }
  }

  int row_id (const ROWSET *rs, uint32_t row)
  {
    return *static_cast<const int *> (rowset_fixed (rs->cols[0], row));
  }

  // a query entry of this transaction for the spill's temp files, ended with the test
  class test_query
  {
    public:
      explicit test_query (bool includes_tde_class)
      {
	EXPECT_EQ (bridge_qmgr_add_test_query (thread_get_thread_entry_info (), includes_tde_class, &m_id), NO_ERROR);
      }
      ~test_query ()
      {
	EXPECT_EQ (xqmgr_end_query (thread_get_thread_entry_info (), m_id), NO_ERROR);
      }
      QUERY_ID id () const
      {
	return m_id;
      }
      // the heap of an execution of the query
      HL_HEAPID heap_id () const
      {
	return rtmem_qctx_to_heap_id (qmgr_get_query_ctx (thread_get_thread_entry_info (), m_id));
      }
      int temp_files () const
      {
	return bridge_qmgr_query_temp_file_count (thread_get_thread_entry_info (), m_id);
      }

    private:
      QUERY_ID m_id = 0;
  };

  // writes rows [0, rows) of set: each batch of 256 rows goes to every partition as a rowset whose active rows are
  // that partition's, or, on every fifth batch, as the partition's raw tuples; ids[p] gets the ids in order
  void write_rows (THREAD_ENTRY *thread_p, TEMP_SPILL *spill, const row_set &set, int rows,
		   std::vector<std::vector<int>> &ids, uint32_t parts, int hold_base)
  {
    rowset_buffer batch (row_shape (256));
    ids.assign (parts, {});
    for (int first = 0, b = 0; first < rows; first += 256, b++)
      {
	const int n = std::min (256, rows - first);
	unpack_rows (set, first, n, batch.rs ());
	for (uint32_t p = 0; p < parts; p++)
	  {
	    std::vector<QFILE_TUPLE> raw;
	    rowset_mask_fill (batch.rs ());
	    for (int i = 0; i < n; i++)
	      {
		if ((uint32_t) part_of (first + i) % parts != p)
		  {
		    rowset_mask_exclude (batch.rs (), (uint32_t) i);
		    continue;
		  }
		ids[p].push_back (first + i);
		raw.push_back ((QFILE_TUPLE) set.tuples[first + i]);
	      }
	    if (b % 5 == 4)
	      {
		ASSERT_EQ (temp_spill_write_raw_tuples (thread_p, spill, p, raw.data (), (uint32_t) raw.size ()), NO_ERROR);
	      }
	    else
	      {
		ASSERT_EQ (temp_spill_write_rowset (thread_p, spill, p, batch.rs ()), NO_ERROR);
	      }
	    ASSERT_EQ (pgbuf_get_hold_count (thread_p), hold_base);
	  }
      }
  }

  void open_spill (THREAD_ENTRY *thread_p, TEMP_SPILL *spill, const test_query &q, row_set &set, uint32_t parts,
		   workmem_area_t *area)
  {
    ASSERT_EQ (temp_spill_open (thread_p, spill, q.id (), q.heap_id (), &set.tl, parts, area), NO_ERROR);
  }
}

TEST (TempSpill, PartitionsComeBackInOrderAndSeekRereads)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  const int rows = 100000;
  const int hold_base = pgbuf_get_hold_count (thread_p);
  const int files_base = file_get_tran_num_temp_files (thread_p);
  row_set set (rows);
  test_query q (false);
  workmem_area_t area = {};
  TEMP_SPILL spill;
  std::vector<std::vector<int>> ids;

  workmem_area_acquire (&area, true, false, 0, exec_mem_budget_default_bytes (OP_BUDGET_HASH_JOIN), nullptr);
  open_spill (thread_p, &spill, q, set, part_cnt, &area);
  write_rows (thread_p, &spill, set, rows, ids, part_cnt, hold_base);
  if (HasFatalFailure ())
    {
      temp_spill_destroy (thread_p, &spill);
      return;
    }

  size_t total = 0;
  for (uint32_t p = 0; p < part_cnt; p++)
    {
      EXPECT_EQ (temp_spill_part_rows (&spill, p), ids[p].size ());
      EXPECT_GT (ids[p].size (), 5000U);
      total += ids[p].size ();
    }
  EXPECT_EQ (total, (size_t) rows);
  // past the in-memory pages: every partition went to a temp file
  EXPECT_EQ (file_get_tran_num_temp_files (thread_p), files_base + (int) part_cnt);
  EXPECT_EQ (q.temp_files (), (int) part_cnt);

  // every partition in batches of 1 to 300 rows; the place before each batch is kept
  std::mt19937 rng (28932);
  rowset_buffer rd (row_shape (512));
  struct told
  {
    TEMP_SPILL_POS pos;
    uint64_t ordinal;
  };
  std::vector<told> places;
  for (uint32_t p = 0; p < part_cnt; p++)
    {
      size_t k = 0;
      for (;;)
	{
	  told t;
	  temp_spill_tell (&spill, p, &t.pos);
	  t.ordinal = k;
	  EXPECT_EQ (t.pos.row_ordinal, k);
	  places.push_back (t);
	  const uint32_t max_rows = 1 + (uint32_t) (rng () % 300);
	  ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, p, rd.rs (), max_rows), NO_ERROR);
	  ASSERT_EQ (pgbuf_get_hold_count (thread_p), hold_base);
	  if (rd.rs ()->cnt == 0)
	    {
	      break;
	    }
	  ASSERT_LE (rd.rs ()->cnt, max_rows);
	  ASSERT_EQ (rd.rs ()->cnt, std::min<size_t> (max_rows, ids[p].size () - k));
	  for (uint32_t r = 0; r < rd.rs ()->cnt; r++, k++)
	    {
	      ASSERT_EQ (row_id (rd.rs (), r), ids[p][k]) << "partition " << p;
	      expect_row (rd.rs (), r, ids[p][k]);
	    }
	}
      EXPECT_EQ (k, ids[p].size ());
      // the end stays the end
      ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, p, rd.rs (), 10), NO_ERROR);
      EXPECT_EQ (rd.rs ()->cnt, 0U);
    }

  // 100 seeks to places told above, in any order and across partitions, each read on for 1 to 50 rows
  for (int i = 0; i < 100; i++)
    {
      const told &t = places[rng () % places.size ()];
      const uint32_t p = t.pos.part_id;
      const uint32_t want = 1 + (uint32_t) (rng () % 50);
      ASSERT_EQ (temp_spill_seek (thread_p, &spill, &t.pos), NO_ERROR);
      ASSERT_EQ (pgbuf_get_hold_count (thread_p), hold_base);
      TEMP_SPILL_POS now;
      temp_spill_tell (&spill, p, &now);
      EXPECT_EQ (now.row_ordinal, t.ordinal);
      ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, p, rd.rs (), want), NO_ERROR);
      ASSERT_EQ (rd.rs ()->cnt, std::min<size_t> (want, ids[p].size () - t.ordinal)) << "seek " << i;
      for (uint32_t r = 0; r < rd.rs ()->cnt; r++)
	{
	  ASSERT_EQ (row_id (rd.rs (), r), ids[p][t.ordinal + r]) << "seek " << i << " partition " << p;
	  expect_row (rd.rs (), r, ids[p][t.ordinal + r]);
	}
    }

  // the spill's buffers and the partitions' memory pages are reported to the area
  EXPECT_EQ (area.used_bytes, spill.held_bytes);
  const uint64_t memory_pages = (uint64_t) part_cnt * prm_get_integer_value (PRM_ID_TEMP_MEM_BUFFER_PAGES);
  EXPECT_GE (area.used_bytes, memory_pages * DB_PAGESIZE);

  temp_spill_destroy (thread_p, &spill);
  EXPECT_EQ (area.used_bytes, 0U);
  EXPECT_EQ (file_get_tran_num_temp_files (thread_p), files_base);
  EXPECT_EQ (q.temp_files (), 0);
  EXPECT_EQ (pgbuf_get_hold_count (thread_p), hold_base);
  temp_spill_destroy (thread_p, &spill);
  workmem_area_release (&area);
}

// a rowset with deferred columns keeps pointing into the spill's read buffer: the batch's tuples are not copied again
TEST (TempSpill, DeferredColumnsReadFromTheReadBuffer)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  row_set set (600);
  test_query q (false);
  TEMP_SPILL spill;
  out_shape shape = row_shape (256);

  shape.du_start = 3;
  shape.du_end = col_cnt;
  rowset_buffer rd (shape);
  open_spill (thread_p, &spill, q, set, 1, nullptr);
  const QFILE_TUPLE *tuples = (const QFILE_TUPLE *) set.tuples.data ();
  ASSERT_EQ (temp_spill_write_raw_tuples (thread_p, &spill, 0, tuples, 600), NO_ERROR);

  int id = 0;
  for (;;)
    {
      ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, 0, rd.rs (), 256), NO_ERROR);
      if (rd.rs ()->cnt == 0)
	{
	  break;
	}
      ASSERT_NE (rd.rs ()->delay, nullptr);
      for (uint32_t r = 0; r < rd.rs ()->cnt; r++)
	{
	  const char *tuple = rd.rs ()->delay->tuples[r];
	  ASSERT_TRUE (tuple >= spill.read_buf && tuple < spill.read_buf + spill.read_buf_cap) << "row " << id + r;
	}
      ASSERT_EQ (rowset_materialize_col (rd.rs (), col_cnt - 1), NO_ERROR);
      for (uint32_t r = 0; r < rd.rs ()->cnt; r++, id++)
	{
	  ASSERT_EQ (row_id (rd.rs (), r), id);
	  expect_row (rd.rs (), r, id);
	}
    }
  EXPECT_EQ (id, 600);
  temp_spill_destroy (thread_p, &spill);
}

// rows longer than a page go through the list file's overflow pages and come back whole
TEST (TempSpill, RowsLongerThanAPage)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  const int hold_base = pgbuf_get_hold_count (thread_p);
  QFILE_TUPLE_VALUE_TYPE_LIST tl {};
  std::vector<std::string> texts;
  std::vector<std::vector<char>> tuples;
  std::vector<QFILE_TUPLE> raw;
  std::mt19937 rng (7);
  test_query q (false);
  TEMP_SPILL spill;
  rowset_buffer rd (out_of ({ DB_TYPE_INTEGER, DB_TYPE_VARCHAR }, 4, 64));

  ASSERT_EQ (qfile_type_list_alloc (&tl, 2, QFILE_TUPLE_HDR_SIZE_FORWARD), NO_ERROR);
  tl.domp[0] = tp_domain_resolve_default (DB_TYPE_INTEGER);
  tl.domp[1] = tp_domain_resolve_default (DB_TYPE_VARCHAR);
  qfile_set_layout (&tl);
  // 3 to 5 pages of characters that do not compress, between rows of a few bytes
  for (int r = 0; r < 9; r++)
    {
      std::string text ((size_t) (r % 3 == 1 ? (3 + r % 3) * DB_PAGESIZE + r : 5 + r), ' ');
      for (char &ch : text)
	{
	  ch = (char) ('a' + rng () % 26);
	}
      texts.push_back (text);
      DB_VALUE v[2];
      QFILE_TUPLE_COL_SRC src[2];
      bool has_null = false;
      db_make_int (&v[0], r);
      db_make_varchar (&v[1], DB_MAX_VARCHAR_PRECISION, texts[r].c_str (), (int) texts[r].size (), LANG_SYS_CODESET,
		       LANG_SYS_COLLATION);
      qfile_col_src_set_value (&src[0], &v[0]);
      qfile_col_src_set_value (&src[1], &v[1]);
      const int size = qfile_tuple_size (&tl, src, 2, &has_null);
      ASSERT_GT (size, 0);
      tuples.emplace_back ((size_t) size);
      ASSERT_EQ (qfile_tuple_fill (&tl, src, 2, tuples.back ().data (), size, has_null), NO_ERROR);
    }
  for (std::vector<char> &t : tuples)
    {
      raw.push_back (t.data ());
    }

  ASSERT_EQ (temp_spill_open (thread_p, &spill, q.id (), q.heap_id (), &tl, 1, nullptr), NO_ERROR);
  ASSERT_EQ (temp_spill_write_raw_tuples (thread_p, &spill, 0, raw.data (), 9), NO_ERROR);
  int id = 0;
  for (;;)
    {
      ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, 0, rd.rs (), 4), NO_ERROR);
      ASSERT_EQ (pgbuf_get_hold_count (thread_p), hold_base);
      if (rd.rs ()->cnt == 0)
	{
	  break;
	}
      for (uint32_t r = 0; r < rd.rs ()->cnt; r++, id++)
	{
	  const ROWSET_SLICE *slice = rowset_slice (rd.rs ()->cols[1], r);
	  ASSERT_EQ (row_id (rd.rs (), r), id);
	  ASSERT_EQ (std::string (slice->ptr, slice->len), texts[id]) << "row " << id;
	}
    }
  EXPECT_EQ (id, 9);
  temp_spill_destroy (thread_p, &spill);
  EXPECT_EQ (q.temp_files (), 0);
  free (tl.domp);
}

// the pages that a spill wrote to files count for the node that ran when it was opened, not for the one that ends it
TEST (TempSpill, ItsFilesCountForTheNodeThatOpenedIt)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  ROW_SOURCE plan[2] = {};
  ROW_SOURCE_STATE states[2] = {};
  QEXEC_NODE_STATS nodes[2] = {};
  QEXEC_TRACE trace = { 2, nodes };
  QUERY_EXEC_CTX ctx = {};

  for (uint32_t i = 0; i < 2; i++)
    {
      plan[i].node_id = i;
      states[i].plan = &plan[i];
    }
  ctx.trace = &trace;
  thread_p->exec_ctx = &ctx;
  for (int rows :
       {
	       10, 20000
       })
    {
      row_set set (rows);
      test_query q (false);
      TEMP_SPILL spill;
      uint64_t file_bytes = 0;

      ctx.running = &states[1];
      open_spill (thread_p, &spill, q, set, 2, nullptr);	// nothing is written to the second one
      ASSERT_EQ (temp_spill_write_raw_tuples (thread_p, &spill, 0, (const QFILE_TUPLE *) set.tuples.data (), rows),
		 NO_ERROR);
      const QFILE_LIST_ID *list = bridge_temp_spill_part_list (&spill, 0);
      if (list->page_cnt > list->tfile_vfid->membuf_npages)
	{
	  file_bytes = (uint64_t) (list->page_cnt - list->tfile_vfid->membuf_npages) * DB_PAGESIZE;
	}
      EXPECT_EQ (file_bytes > 0, rows > 10);
      nodes[1].temp_bytes = 0;
      ctx.running = &states[0];
      temp_spill_destroy (thread_p, &spill);
      EXPECT_EQ (nodes[1].temp_bytes, file_bytes);
      EXPECT_EQ (nodes[0].temp_bytes, 0u);
    }
  thread_p->exec_ctx = nullptr;
}

// a partition nobody wrote reads as empty, before and after a seek to its start
TEST (TempSpill, EmptyPartition)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  row_set set (10);
  test_query q (false);
  TEMP_SPILL spill;
  TEMP_SPILL_POS start;
  rowset_buffer rd (row_shape (16));

  open_spill (thread_p, &spill, q, set, 2, nullptr);
  ASSERT_EQ (temp_spill_write_raw_tuples (thread_p, &spill, 0, (const QFILE_TUPLE *) set.tuples.data (), 10), NO_ERROR);
  temp_spill_tell (&spill, 1, &start);
  ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, 1, rd.rs (), 16), NO_ERROR);
  EXPECT_EQ (rd.rs ()->cnt, 0U);
  ASSERT_EQ (temp_spill_seek (thread_p, &spill, &start), NO_ERROR);
  ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, 1, rd.rs (), 16), NO_ERROR);
  EXPECT_EQ (rd.rs ()->cnt, 0U);
  EXPECT_EQ (temp_spill_part_rows (&spill, 1), 0U);

  // the written one: all ten rows, then from its start again
  temp_spill_tell (&spill, 0, &start);
  ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, 0, rd.rs (), 16), NO_ERROR);
  ASSERT_EQ (rd.rs ()->cnt, 10U);
  ASSERT_EQ (temp_spill_seek (thread_p, &spill, &start), NO_ERROR);
  ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, 0, rd.rs (), 3), NO_ERROR);
  ASSERT_EQ (rd.rs ()->cnt, 3U);
  for (uint32_t r = 0; r < 3; r++)
    {
      EXPECT_EQ (row_id (rd.rs (), r), (int) r);
    }
  temp_spill_destroy (thread_p, &spill);
  EXPECT_EQ (q.temp_files (), 0);
}

TEST (TempSpillTde, TempFilesFollowTheQuery)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  const int hold_base = pgbuf_get_hold_count (thread_p);
  row_set set (4000);
  std::vector<VFID> plain_files, tde_files;
  int reused = 0, reused_encrypted = 0;

  // without TDE first: the temp file cache keeps a file's algorithm when it hands the file to the next query, so
  // the TDE query below gets the files the first one gave back and must encrypt them
  for (bool tde :
       {
	       false, true, false
       })
    {
      test_query q (tde);
      TEMP_SPILL spill;
      std::vector<std::vector<int>> ids;
      rowset_buffer rd (row_shape (512));

      // 2 partitions of about 2,000 rows: both pass their memory pages
      open_spill (thread_p, &spill, q, set, 2, nullptr);
      write_rows (thread_p, &spill, set, 4000, ids, 2, hold_base);
      for (uint32_t p = 0; p < 2; p++)
	{
	  QFILE_LIST_ID *list = bridge_temp_spill_part_list (&spill, p);
	  TDE_ALGORITHM algo = TDE_ALGORITHM_NONE;
	  ASSERT_NE (list, nullptr);
	  EXPECT_EQ (list->tfile_vfid->tde_encrypted, tde) << "partition " << p;
	  ASSERT_FALSE (VFID_ISNULL (&list->tfile_vfid->temp_vfid));
	  ASSERT_EQ (file_get_tde_algorithm (thread_p, &list->tfile_vfid->temp_vfid, PGBUF_UNCONDITIONAL_LATCH, &algo),
		     NO_ERROR);
	  const auto is_file = [&] (const VFID &vfid)
	  {
	    return VFID_EQ (&vfid, &list->tfile_vfid->temp_vfid);
	  };
	  if (tde)
	    {
	      EXPECT_EQ (algo, (TDE_ALGORITHM) prm_get_integer_value (PRM_ID_TDE_DEFAULT_ALGORITHM)) << "partition " << p;
	      EXPECT_NE (algo, TDE_ALGORITHM_NONE);
	      reused += std::any_of (plain_files.begin (), plain_files.end (), is_file);
	      tde_files.push_back (list->tfile_vfid->temp_vfid);
	    }
	  else if (std::any_of (tde_files.begin (), tde_files.end (), is_file))
	    {
	      // the rows of a query without TDE are encrypted for nothing in a file such a query gave back
	      reused_encrypted += algo != TDE_ALGORITHM_NONE;
	    }
	  else
	    {
	      EXPECT_EQ (algo, TDE_ALGORITHM_NONE) << "partition " << p;
	      plain_files.push_back (list->tfile_vfid->temp_vfid);
	    }

	  size_t k = 0;
	  do
	    {
	      ASSERT_EQ (temp_spill_read_rowset (thread_p, &spill, p, rd.rs (), 512), NO_ERROR);
	      for (uint32_t r = 0; r < rd.rs ()->cnt; r++, k++)
		{
		  ASSERT_EQ (row_id (rd.rs (), r), ids[p][k]);
		}
	    }
	  while (rd.rs ()->cnt > 0);
	  EXPECT_EQ (k, ids[p].size ());
	}
      temp_spill_destroy (thread_p, &spill);
      EXPECT_EQ (q.temp_files (), 0);
    }
  EXPECT_GT (reused, 0) << "the TDE query got none of the files the other query gave back";
  printf ("  files of the cache: %d plain ones encrypted for the TDE query, %d encrypted ones kept for the one after it\n",
	  reused, reused_encrypted);
}

namespace
{
  // the temp files a statement gave back, by whether they were encrypted
  int files_encrypted, files_plain;

  void see_retired_file (size_t vfid)
  {
    TDE_ALGORITHM algo = TDE_ALGORITHM_NONE;
    EXPECT_EQ (file_get_tde_algorithm (thread_get_thread_entry_info (), reinterpret_cast<const VFID *> (vfid),
				       PGBUF_UNCONDITIONAL_LATCH, &algo), NO_ERROR);
    (algo == TDE_ALGORITHM_NONE ? files_plain : files_encrypted)++;
  }

  void see_files_of (const char *arm, const std::string &sql)
  {
    ASSERT_EQ (run_sql (arm).error, NO_ERROR);
    files_encrypted = files_plain = 0;
    exec_test_set_call (EXEC_TEST_CALL_TEMP_FILE_RETIRE, see_retired_file);
    const sql_result result = run_sql (sql.c_str ());
    exec_test_set_call (EXEC_TEST_CALL_TEMP_FILE_RETIRE, nullptr);
    ASSERT_EQ (result.error, NO_ERROR) << sql;
    EXPECT_GT (result.rows.size (), 0u) << sql;
    printf ("  %d encrypted, %d plain: %s\n", files_encrypted, files_plain, sql.c_str ());
  }
}

TEST (TempSpillTde, StatementsOfBothExecutors)
{
  // no file goes to the cache, so none comes with the algorithm of an earlier statement
  const int cached_pages = prm_get_integer_value (PRM_ID_MAX_PAGES_IN_TEMP_FILE_CACHE);
  prm_set_integer_value (PRM_ID_MAX_PAGES_IN_TEMP_FILE_CACHE, 0);

  const std::string rows =
	  " AS SELECT ROWNUM a, MOD (ROWNUM * 7919, 20011) b, RPAD (CAST (ROWNUM AS VARCHAR), 100, 'x') s"
	  " FROM db_class x, db_class y, db_class z LIMIT 20000";
  ASSERT_EQ (run_sql (("CREATE TABLE plain_t (a INT, b INT, s VARCHAR (100))" + rows).c_str ()).error,
	     NO_ERROR) << er_msg ();
  ASSERT_EQ (run_sql (("CREATE TABLE tde_t (a INT, b INT, s VARCHAR (100)) ENCRYPT" + rows).c_str ()).error, NO_ERROR)
      << er_msg ();
  ASSERT_EQ (db_commit_transaction (), NO_ERROR);

  const int sort_buffers = prm_get_integer_value (PRM_ID_SR_NBUFFERS);
  const UINT64 hash_bytes = prm_get_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE);
  const UINT64 agg_bytes = prm_get_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE);
  prm_set_integer_value (PRM_ID_SR_NBUFFERS, 8);
  prm_set_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE, 128 * 1024);
  prm_set_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE, 128 * 1024);

  for (const char *arm :
       {
	       ARM_LEGACY_EXECUTOR, ARM_ROW_SOURCE_EXECUTOR
       })
    {
      for (const char *sql :
	   {
		   "SELECT a, s FROM %t ORDER BY b",	// a sort, then its result
		   "SELECT /*+ USE_HASH */ x.a, y.s FROM %t x, %t y WHERE x.b = y.b",	// a hash join with partitions
		   "SELECT s, COUNT (*) FROM %t GROUP BY s",	// a hash GROUP BY that spills
		   "SELECT a, ROW_NUMBER () OVER (PARTITION BY MOD (a, 7) ORDER BY s) FROM %t",
		   "SELECT s FROM %t UNION SELECT s FROM %t",
		   "WITH c AS (SELECT a, b, s FROM %t WHERE a > 5) SELECT a, s FROM c UNION ALL SELECT b, s FROM c"
	   })
	{
	  for (const char *table :
	       { "plain_t", "tde_t"
	       })
	    {
	      std::string text = sql;
	      for (size_t at; (at = text.find ("%t")) != std::string::npos;)
		{
		  text.replace (at, 2, table);
		}
	      see_files_of (arm, text);
	      const bool tde = std::string (table) == "tde_t";
	      EXPECT_GT (tde ? files_encrypted : files_plain, 0) << text;
	      EXPECT_EQ (tde ? files_plain : files_encrypted, 0) << text;
	    }
	}
    }

  prm_set_integer_value (PRM_ID_MAX_PAGES_IN_TEMP_FILE_CACHE, cached_pages);
  prm_set_integer_value (PRM_ID_SR_NBUFFERS, sort_buffers);
  prm_set_bigint_value (PRM_ID_MAX_HASH_LIST_SCAN_SIZE, hash_bytes);
  prm_set_bigint_value (PRM_ID_MAX_AGG_HASH_SIZE, agg_bytes);
  EXPECT_EQ (run_sql (ARM_LEGACY_EXECUTOR).error, NO_ERROR);
}

namespace
{
  // a spill of 4 partitions with rows of set in them up to an error or the end; the temp files the run reached
  struct cleanup_run
  {
    THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
    int hold_base = pgbuf_get_hold_count (thread_get_thread_entry_info ());
    int files_base = file_get_tran_num_temp_files (thread_get_thread_entry_info ());
    int files_reached = 0;
  };
}

TEST (TempSpillCleanup, WriteError)
{
  cleanup_run run;
  row_set set (20000);
  test_query q (false);
  TEMP_SPILL spill;
  workmem_area_t area = {};
  rowset_buffer batch (row_shape (256));
  int error = NO_ERROR;

  workmem_area_acquire (&area, true, false, 0, 1, nullptr);
  open_spill (run.thread_p, &spill, q, set, 4, &area);
  // the 15,001st row fails, past the memory pages of every partition
  exec_test_fail_after (EXEC_TEST_FAIL_SPILL_WRITE, 15000);
  for (int first = 0; first < 20000 && error == NO_ERROR; first += 256)
    {
      unpack_rows (set, first, std::min (256, 20000 - first), batch.rs ());
      error = temp_spill_write_rowset (run.thread_p, &spill, (uint32_t) (first / 256) % 4, batch.rs ());
      run.files_reached = std::max (run.files_reached, file_get_tran_num_temp_files (run.thread_p) - run.files_base);
    }
  exec_test_disarm (EXEC_TEST_FAIL_SPILL_WRITE);
  EXPECT_EQ (error, ER_GENERIC_ERROR);
  EXPECT_EQ (pgbuf_get_hold_count (run.thread_p), run.hold_base);
  EXPECT_EQ (run.files_reached, 4);
  EXPECT_GT (area.used_bytes, 0U);

  temp_spill_destroy (run.thread_p, &spill);
  EXPECT_EQ (file_get_tran_num_temp_files (run.thread_p), run.files_base);
  EXPECT_EQ (q.temp_files (), 0);
  EXPECT_EQ (area.used_bytes, 0U);
  workmem_area_release (&area);
}

TEST (TempSpillCleanup, RawWriteError)
{
  cleanup_run run;
  row_set set (12000);
  test_query q (false);
  TEMP_SPILL spill;
  int error;

  open_spill (run.thread_p, &spill, q, set, 4, nullptr);
  ASSERT_EQ (temp_spill_write_raw_tuples (run.thread_p, &spill, 0, (const QFILE_TUPLE *) set.tuples.data (), 6000),
	     NO_ERROR);
  exec_test_fail_after (EXEC_TEST_FAIL_SPILL_WRITE, 3000);
  error = temp_spill_write_raw_tuples (run.thread_p, &spill, 1, (const QFILE_TUPLE *) set.tuples.data () + 6000, 6000);
  exec_test_disarm (EXEC_TEST_FAIL_SPILL_WRITE);
  EXPECT_EQ (error, ER_GENERIC_ERROR);
  EXPECT_EQ (temp_spill_part_rows (&spill, 1), 3000U);
  EXPECT_EQ (pgbuf_get_hold_count (run.thread_p), run.hold_base);
  EXPECT_EQ (file_get_tran_num_temp_files (run.thread_p), run.files_base + 2);

  temp_spill_destroy (run.thread_p, &spill);
  EXPECT_EQ (file_get_tran_num_temp_files (run.thread_p), run.files_base);
  EXPECT_EQ (q.temp_files (), 0);
}

TEST (TempSpillCleanup, ReadErrorAndEarlyEnd)
{
  cleanup_run run;
  row_set set (16000);
  test_query q (false);
  std::vector<std::vector<int>> ids;
  rowset_buffer rd (row_shape (256));

  for (bool fail :
       {
	       true, false
       })
    {
      TEMP_SPILL spill;
      int error = NO_ERROR;
      size_t k = 0;

      open_spill (run.thread_p, &spill, q, set, 4, nullptr);
      write_rows (run.thread_p, &spill, set, 16000, ids, 4, run.hold_base);
      EXPECT_EQ (file_get_tran_num_temp_files (run.thread_p), run.files_base + 4);
      if (fail)
	{
	  // the 2,001st row read fails, in partition 0
	  exec_test_fail_after (EXEC_TEST_FAIL_SPILL_READ, 2000);
	}
      for (uint32_t p = 0; p < 2 && error == NO_ERROR; p++)
	{
	  for (k = 0; error == NO_ERROR && k < (fail ? ids[p].size () : 1000);)
	    {
	      error = temp_spill_read_rowset (run.thread_p, &spill, p, rd.rs (), 256);
	      EXPECT_EQ (pgbuf_get_hold_count (run.thread_p), run.hold_base);
	      if (error == NO_ERROR && rd.rs ()->cnt == 0)
		{
		  break;
		}
	      k += rd.rs ()->cnt;
	    }
	}
      exec_test_disarm (EXEC_TEST_FAIL_SPILL_READ);
      EXPECT_EQ (error, fail ? ER_GENERIC_ERROR : NO_ERROR);

      // a read that stopped there (an error, or a LIMIT above the operator) and the spill goes
      temp_spill_destroy (run.thread_p, &spill);
      EXPECT_EQ (file_get_tran_num_temp_files (run.thread_p), run.files_base);
      EXPECT_EQ (q.temp_files (), 0);
      EXPECT_EQ (pgbuf_get_hold_count (run.thread_p), run.hold_base);
    }
}

// a spill that was never opened, or is destroyed twice, is left as it is
TEST (TempSpillCleanup, DestroyTwiceOrNeverOpened)
{
  THREAD_ENTRY *thread_p = thread_get_thread_entry_info ();
  TEMP_SPILL never = {};
  row_set set (10);
  test_query q (false);
  TEMP_SPILL spill;

  temp_spill_destroy (thread_p, &never);
  open_spill (thread_p, &spill, q, set, 3, nullptr);
  ASSERT_EQ (temp_spill_write_raw_tuples (thread_p, &spill, 2, (const QFILE_TUPLE *) set.tuples.data (), 10), NO_ERROR);
  temp_spill_destroy (thread_p, &spill);
  temp_spill_destroy (thread_p, &spill);
  EXPECT_EQ (spill.parts, nullptr);
  EXPECT_EQ (q.temp_files (), 0);
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  ::testing::AddGlobalTestEnvironment (new ExecSaEnv ());
  return RUN_ALL_TESTS ();
}
