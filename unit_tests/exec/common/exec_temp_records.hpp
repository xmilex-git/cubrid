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
 * exec_temp_records.hpp - records for a TEMP_STORE whose bytes follow from their partition and their number, and a query for its file
 */

#ifndef _EXEC_TEMP_RECORDS_HPP_
#define _EXEC_TEMP_RECORDS_HPP_

#include "gtest/gtest.h"

#include <cstring>

#include "error_manager.h"
#include "query_manager.h"
#include "row_format.h"
#include "rowset.h"
#include "runtime_memory.h"
#include "temp_store.h"
#include "thread_manager.hpp"
#include "xserver_interface.h"

namespace exec_test
{
  inline uint32_t record_word (uint32_t part, uint32_t id, uint32_t at)
  {
    return (id * 2654435761u) ^ (part * 40503u) ^ (at * 97u);
  }

  // length: 12 or more, a multiple of 4
  inline void fill_record (char *record, uint32_t length, uint32_t part, uint32_t id)
  {
    memcpy (record, &length, 4);
    memcpy (record + 4, &id, 4);
    for (uint32_t at = 8; at < length; at += 4)
      {
	const uint32_t word = record_word (part, id, at);
	memcpy (record + at, &word, 4);
      }
  }

  inline uint32_t record_id (const char *record)
  {
    uint32_t id;
    memcpy (&id, record + 4, 4);
    return id;
  }

  inline void expect_record (const char *record, uint32_t length, uint32_t part, uint32_t id)
  {
    ASSERT_EQ ((uintptr_t) record % ROW_RECORD_ALIGN, 0u);
    ASSERT_EQ (row_record_length (record), length) << "record " << id << " of partition " << part;
    ASSERT_EQ (record_id (record), id) << "partition " << part;
    for (uint32_t at = 8; at < length; at += 4)
      {
	uint32_t word;
	memcpy (&word, record + at, 4);
	ASSERT_EQ (word, record_word (part, id, at)) << "byte " << at << " of record " << id << " of partition " << part;
      }
  }

  // a query entry of this transaction for the temp file of a store, ended with the test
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


  // the rows of one column that an operator of a test writes out and reads again, in the state of the operator: zeros before open ()
  struct spilled_rows
  {
    TEMP_STORE store;
    TEMP_READER reader;
    ROW_FORMAT format;
    ROW_FORMAT_COL col;
    bool is_reading;

    // like: a rowset whose first column is as that of the rows
    int open (THREAD_ENTRY *thread_p, QUERY_ID query_id, HL_HEAPID heap_id, workmem_area_t *area, const ROWSET *like)
    {
      EXPECT_TRUE (row_format_init (&format, &col, like->cols, 1, false, 0));
      return temp_store_open (thread_p, &store, query_id, heap_id, area, 1, 4);
    }
    // the active rows of rs
    int put (THREAD_ENTRY *thread_p, const ROWSET *rs)
    {
      const uint16_t parts[ROWSET_MAX_CAP] = {};
      uint16_t rows[ROWSET_MAX_CAP];
      const uint32_t cnt = row_list_of_mask (rs->mask.active_bits, rs->cnt, rows);
      return cnt == 0 ? NO_ERROR : temp_store_put_batch (thread_p, &store, &format, rs->cols, rows, cnt, nullptr, parts);
    }
    // the next rows, 0 at the end; out is reset. Each is read one time
    int get (THREAD_ENTRY *thread_p, ROWSET *out, uint32_t max_rows)
    {
      const char *records[ROWSET_MAX_CAP];
      uint32_t cnt;
      if (!is_reading)
	{
	  temp_reader_open (&store, 0, true, &reader);
	  is_reading = true;
	}
      const int error = temp_reader_next (thread_p, &reader, records, max_rows, &cnt);
      if (error == NO_ERROR && cnt > 0)
	{
	  row_format_read (&format, records, cnt, 0, 1, out->cols);
	  out->cnt = (uint16_t) cnt;
	  rowset_mask_fill (out);
	}
      return error;
    }
    void close (THREAD_ENTRY *thread_p)
    {
      temp_store_close (thread_p, &store);
      is_reading = false;
    }
  };
}

#endif /* _EXEC_TEMP_RECORDS_HPP_ */
