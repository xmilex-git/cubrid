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
 * exec_tuple_set.hpp - tuples in the list file format for a rowset to unpack, written by the list file's own assembler
 */

#ifndef _EXEC_TUPLE_SET_HPP_
#define _EXEC_TUPLE_SET_HPP_

#include "gtest/gtest.h"

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <vector>

#include "dbtype.h"
#include "error_manager.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "qfile_tuple_layout.h"

namespace exec_test
{
  // a column of the test lists: its domain and the value of row r (NULL when (r + column) % 7 == 0)
  struct col_def
  {
    TP_DOMAIN *dom;
    std::function<void (int, DB_VALUE *)> make;
  };

  inline std::vector<int> types_of (const std::vector<col_def> &cols)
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
}

#endif /* _EXEC_TUPLE_SET_HPP_ */
