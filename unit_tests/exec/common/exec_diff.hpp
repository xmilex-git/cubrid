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
 * exec_diff.hpp - run one SQL statement on two execution paths and compare what they returned
 *
 * An arm is the SQL statement that puts the session on one path before the statement under test runs; an empty arm
 * leaves the session as it is. The comparison takes the error code, the row count, each column's domain (type,
 * precision, scale, collation) and every value: its type, the collation of a string and a text that reads back to
 * the same value. A value's own precision is not compared: a fixed-size value (db_make_int) never sets it.
 */

#ifndef _EXEC_DIFF_HPP_
#define _EXEC_DIFF_HPP_

#include <algorithm>
#include <string>
#include <vector>

#include "db.h"
#include "dbi.h"
#include "dbtype.h"
#include "db_value_printer.hpp"
#include "error_manager.h"
#include "object_domain.h"
#include "object_primitive.h"
#include "string_buffer.hpp"

namespace exec_test
{
  // the arms of the two executors: the legacy one, and the row source executor (CBRD-28929), which runs a
  // statement without row sources of its own under RS_LEGACY_XASL_BRIDGE
  constexpr const char *ARM_LEGACY_EXECUTOR = "SET SYSTEM PARAMETERS 'row_source_executor=no'";
  constexpr const char *ARM_ROW_SOURCE_EXECUTOR = "SET SYSTEM PARAMETERS 'row_source_executor=yes'";

  struct sql_result
  {
    int error = NO_ERROR;
    int count = 0;		// rows of a query, or rows a DML statement changed
    std::vector<std::string> columns;
    std::vector<std::vector<std::string>> rows;
  };

  inline std::string type_text (DB_TYPE type)
  {
    const char *name = pr_type_name (type);
    return name != nullptr ? name : "type " + std::to_string ((int) type);
  }

  inline std::string domain_text (const DB_DOMAIN *domain)
  {
    if (domain == nullptr)
      {
	return "no domain";
      }
    return type_text (db_domain_type (domain)) + "(" + std::to_string (db_domain_precision (domain)) + ","
	   + std::to_string (db_domain_scale (domain)) + "," + std::to_string (db_domain_collation_id (domain)) + ")";
  }

  inline std::string value_text (const DB_VALUE *value)
  {
    const DB_TYPE type = db_value_domain_type (value);
    std::string text = type_text (type);
    if (TP_IS_CHAR_TYPE (type))
      {
	text += "(" + std::to_string (db_get_string_collation (value)) + ")";
      }
    text += " ";
    if (DB_IS_NULL (value))
      {
	return text + "NULL";
      }
    string_buffer sb;
    db_value_printer (sb, false, true).describe_value (value);
    return text + sb.get_buffer ();
  }

  // runs one statement as csql does, as a new statement of the session's transaction
  inline sql_result run_sql (const char *sql)
  {
    sql_result result;
    DB_SESSION *session = db_open_buffer (sql);
    if (session == nullptr)
      {
	result.error = er_errid () != NO_ERROR ? er_errid () : ER_FAILED;
	return result;
      }

    const int stmt = db_compile_statement (session);
    DB_QUERY_RESULT *query = nullptr;
    const int rc = stmt > 0 ? db_execute_statement (session, stmt, &query) : (stmt < 0 ? stmt : ER_FAILED);
    if (rc < 0)
      {
	result.error = rc;
      }
    else
      {
	result.count = rc;
      }

    if (query != nullptr)
      {
	for (DB_QUERY_TYPE *column = db_get_query_type_ptr (query); column != nullptr;
	     column = db_query_format_next (column))
	  {
	    result.columns.push_back (domain_text (db_query_format_domain (column)));
	  }
	const int columns = db_query_column_count (query);
	int pos;
	for (pos = db_query_first_tuple (query); pos == DB_CURSOR_SUCCESS; pos = db_query_next_tuple (query))
	  {
	    std::vector<std::string> row;
	    for (int i = 0; i < columns; i++)
	      {
		DB_VALUE value;
		db_make_null (&value);
		const int error = db_query_get_tuple_value (query, i, &value);
		row.push_back (error == NO_ERROR ? value_text (&value) : "fetch error " + std::to_string (error));
		db_value_clear (&value);
	      }
	    result.rows.push_back (std::move (row));
	  }
	if (pos < 0 && result.error == NO_ERROR)
	  {
	    result.error = pos;
	  }
	db_query_end (query);
      }
    db_close_session (session);
    return result;
  }

  inline std::string row_text (const std::vector<std::string> &row)
  {
    std::string text = "[";
    for (size_t i = 0; i < row.size (); i++)
      {
	text += (i == 0 ? "" : ", ") + row[i];
      }
    return text + "]";
  }

  // "" when a and b are the same, else their first difference; unordered: the rows may come in any order
  inline std::string diff (sql_result a, sql_result b, bool ordered)
  {
    if (a.error != b.error)
      {
	return "error " + std::to_string (a.error) + " / " + std::to_string (b.error);
      }
    if (a.count != b.count)
      {
	return "count " + std::to_string (a.count) + " / " + std::to_string (b.count);
      }
    if (a.columns != b.columns)
      {
	return "columns " + row_text (a.columns) + " / " + row_text (b.columns);
      }
    if (!ordered)
      {
	std::sort (a.rows.begin (), a.rows.end ());
	std::sort (b.rows.begin (), b.rows.end ());
      }
    for (size_t i = 0; i < a.rows.size () && i < b.rows.size (); i++)
      {
	if (a.rows[i] != b.rows[i])
	  {
	    return "row " + std::to_string (i) + ": " + row_text (a.rows[i]) + " / " + row_text (b.rows[i]);
	  }
      }
    if (a.rows.size () != b.rows.size ())
      {
	return "rows " + std::to_string (a.rows.size ()) + " / " + std::to_string (b.rows.size ());
      }
    return "";
  }

  // runs sql after arm_a, then after arm_b, and returns diff () of the two results
  inline std::string diff_run (const char *sql, const char *arm_a, const char *arm_b, bool ordered)
  {
    sql_result results[2];
    const char *arms[2] = { arm_a, arm_b };
    for (int i = 0; i < 2; i++)
      {
	if (arms[i][0] != '\0')
	  {
	    const sql_result arm = run_sql (arms[i]);
	    if (arm.error != NO_ERROR)
	      {
		return std::string ("arm \"") + arms[i] + "\" failed: error " + std::to_string (arm.error);
	      }
	  }
	results[i] = run_sql (sql);
      }
    return diff (results[0], results[1], ordered);
  }
}

#endif /* _EXEC_DIFF_HPP_ */
