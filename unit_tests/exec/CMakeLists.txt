#
#  Copyright 2016 CUBRID Corporation
#
#   Licensed under the Apache License, Version 2.0 (the "License");
#   you may not use this file except in compliance with the License.
#   You may obtain a copy of the License at
#
#       http://www.apache.org/licenses/LICENSE-2.0
#
#   Unless required by applicable law or agreed to in writing, software
#   distributed under the License is distributed on an "AS IS" BASIS,
#   WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#   See the License for the specific language governing permissions and
#   limitations under the License.
#
#

project(test_exec_project)

# Tests of the query executor (CBRD-28929). Each ctest item runs on a CUBRID root of its own,
# EXEC_TEST_RUN_DIR/<item> (common/exec_server_env.hpp), so items run side by side and the install is never written.
set(EXEC_TEST_RUN_DIR "${CMAKE_CURRENT_BINARY_DIR}/roots" CACHE PATH "directory of the CUBRID roots of unit_tests/exec")

if(NOT TARGET GTest::gtest)
  include(FetchContent)
  FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/archive/52eb8108c5bdec04579160ae17225d66034bd723.zip
  )
  FetchContent_MakeAvailable(googletest)
endif()

# every item has a TIMEOUT from 1 to 60 s, LABELS "exec;<test binary>" (tools/unit-select samples by the second)
# and an <item>_mc twin: exec_item registers both, so an item registered without it stops the configure
function(exec_check_tests)
  get_property(exec_tests DIRECTORY PROPERTY TESTS)
  foreach(exec_test IN LISTS exec_tests)
    get_test_property(${exec_test} TIMEOUT exec_timeout)
    if(NOT exec_timeout MATCHES "^[0-9]+$" OR exec_timeout LESS_EQUAL 0 OR exec_timeout GREATER 60)
      message(FATAL_ERROR
        "Test ${exec_test} in ${CMAKE_CURRENT_SOURCE_DIR} must have a positive TIMEOUT no greater than 60")
    endif()
    get_test_property(${exec_test} LABELS exec_labels)
    list(LENGTH exec_labels exec_label_count)
    if(exec_label_count LESS 2)
      message(FATAL_ERROR "Test ${exec_test} in ${CMAKE_CURRENT_SOURCE_DIR} must have LABELS \"exec;<test binary>\"")
    endif()
    if(NOT exec_test MATCHES "_mc$" AND NOT "${exec_test}_mc" IN_LIST exec_tests)
      message(FATAL_ERROR "Test ${exec_test} in ${CMAKE_CURRENT_SOURCE_DIR} has no ${exec_test}_mc: register it with exec_item")
    endif()
  endforeach()
endfunction()
cmake_language(DEFER CALL exec_check_tests)

# exec_binary(<name>): a test binary that boots its database in-process in SA_MODE (ExecSaEnv)
function(exec_binary name)
  add_executable(${name} ${name}.cpp)
  target_link_libraries(${name} PRIVATE ${EP_LIBS} cubridsa GTest::gtest stdc++fs)
  target_compile_definitions(${name} PRIVATE ${COMMON_DEFS} SA_MODE EXEC_TEST_RUN_DIR="${EXEC_TEST_RUN_DIR}")
  target_include_directories(${name} PRIVATE ${TEST_INCLUDES} ${CMAKE_CURRENT_SOURCE_DIR}/common)
endfunction()

# exec_server_binary(<name>): a test binary that boots its database in-process in SERVER_MODE (ExecServerModeEnv)
function(exec_server_binary name)
  add_executable(${name} ${name}.cpp)
  target_link_libraries(${name} PRIVATE ${EP_LIBS} cubrid GTest::gtest stdc++fs)
  target_compile_definitions(${name} PRIVATE ${COMMON_DEFS} SERVER_MODE EXEC_TEST_RUN_DIR="${EXEC_TEST_RUN_DIR}")
  target_include_directories(${name} PRIVATE ${TEST_INCLUDES} ${CMAKE_CURRENT_SOURCE_DIR}/common)
endfunction()

# exec_item(<item> <binary> <timeout> <gtest filter>): one ctest item and <item>_mc, the same tests under glibc's
# MALLOC_CHECK_=3 MALLOC_PERTURB_=165 with use_system_malloc=yes (read from CUBRID_USE_SYSTEM_MALLOC)
function(exec_item item binary timeout filter)
  foreach(variant "" "_mc")
    set(exec_env "CUBRID=$ENV{CUBRID};EXEC_TEST_ITEM=${item}${variant};CUBRID_CALL_STACK_DUMP_ON_ERROR=no")
    if(variant STREQUAL "_mc")
      string(APPEND exec_env ";MALLOC_CHECK_=3;MALLOC_PERTURB_=165;CUBRID_USE_SYSTEM_MALLOC=yes")
    endif()
    add_test(NAME ${item}${variant} COMMAND ${binary} "--gtest_filter=${filter}")
    set_tests_properties(${item}${variant} PROPERTIES TIMEOUT ${timeout} LABELS "exec;${binary}" ENVIRONMENT "${exec_env}")
  endforeach()
endfunction()

# the harness checks itself
exec_binary(test_exec_harness)
exec_item(test_exec_harness_diff test_exec_harness 60 "ExecDiff.*")
exec_item(test_exec_harness_hooks test_exec_harness 60 "ExecTestHooks.*")

# the read-only plan and the life cycle of row sources (CBRD-28930); these boot no database
exec_binary(test_exec_plan_blob)
exec_item(test_exec_plan_blob_validate test_exec_plan_blob 30 "PlanBlob.*")
exec_item(test_exec_plan_blob_builder test_exec_plan_blob 30 "PlanBuilder.*")
exec_binary(test_exec_lifecycle)
exec_item(test_exec_lifecycle test_exec_lifecycle 30 "Lifecycle.*")
exec_item(test_exec_lifecycle_shared_plan test_exec_lifecycle 30 "SharedPlan.*")

# the rowset: its layout, mask and arena (CBRD-28931); boots no database
exec_binary(test_exec_rowset)
exec_item(test_exec_rowset_layout test_exec_rowset 30 "RowsetLayout.*:RowsetMask.*")
exec_item(test_exec_rowset_arena test_exec_rowset 30 "RowsetArena.*")

# list file tuples into a rowset, compared with the list scan's reader (CBRD-28931); boots a database for the types
exec_binary(test_exec_rowset_unpack)
exec_item(test_exec_rowset_unpack test_exec_rowset_unpack 60 "RowsetUnpack.*:RowsetUnpackArena.*")
exec_item(test_exec_rowset_deferred test_exec_rowset_unpack 60 "RowsetDeferred.*:RowsetKernel.*")

# what a collation compares equal hashes alike, for every collation (CBRD-28989); boots a database with all locales
exec_binary(test_exec_collation)
exec_item(test_exec_collation_rule test_exec_collation 60 "CollationRule.*")
exec_item(test_exec_collation_like test_exec_collation 60 "CollationLike.*")

# the batch functions for strings against the row path, with trailing spaces counted and ignored (CBRD-28989)
exec_binary(test_exec_rowset_string)
exec_item(test_exec_rowset_string test_exec_rowset_string 60 "StringBatch.*")
exec_item(test_exec_rowset_string_ti test_exec_rowset_string 60 "StringBatch.*")
foreach(variant "" "_mc")
  set_property(TEST test_exec_rowset_string_ti${variant} APPEND PROPERTY ENVIRONMENT "CUBRID_IGNORE_TRAILING_SPACE=yes")
endforeach()

# NUMERIC arithmetic over a batch against the functions of the row path (CBRD-28986); boots a database for the domains
# the structure of src/query/exec, read from its sources
exec_binary(test_exec_structure)
target_compile_definitions(test_exec_structure PRIVATE EXEC_SOURCE_DIR="${CMAKE_SOURCE_DIR}/src/query/exec")
exec_item(test_exec_structure test_exec_structure 30 "Structure.*")

exec_binary(test_exec_rowset_numeric)
exec_item(test_exec_rowset_numeric test_exec_rowset_numeric 60 "NumericBatch.*")

# the hash and the equality of key columns against the hash join of the row path, for every pair of types (CBRD-28929)
exec_binary(test_exec_rowset_key)
exec_item(test_exec_rowset_key_pairs_0 test_exec_rowset_key 60 "KeyPairs.Shard0:KeyPairs.Shard1")
exec_item(test_exec_rowset_key_pairs_1 test_exec_rowset_key 60 "KeyPairs.Shard2:KeyPairs.Shard3")
exec_item(test_exec_rowset_key_columns test_exec_rowset_key 60 "KeyColumns.*:KeyHash.*")

# rows as records of bytes, and back (CBRD-28929); boots a database for the types
exec_binary(test_exec_row_format)
exec_item(test_exec_row_format test_exec_row_format 60 "RowFormat.*")

# operators in a chain: shared columns, the outer row of an inner side, the calls and copies for a row; boots a database
# for the types and the page buffer
exec_binary(test_exec_chain)
exec_item(test_exec_chain test_exec_chain 60 "Chain.*")
exec_item(test_exec_chain_debug test_exec_chain 60 "ChainDebug.*")

# a plan as text, valid, cut and changed (CBRD-28964); boots a database for the types
exec_binary(test_exec_plan_dump)
exec_item(test_exec_plan_dump test_exec_plan_dump 60 "PlanDump.*")

# the legacy executor under RS_LEGACY_XASL_BRIDGE returns what it returns alone (CBRD-28930)
exec_binary(test_exec_legacy_bridge)
exec_item(test_exec_legacy_bridge test_exec_legacy_bridge 60 "LegacyBridge.*")

# the work areas and the memory of an execution (CBRD-28932); boots a database for the parameters
exec_binary(test_exec_mem_budget)
exec_item(test_exec_mem_budget test_exec_mem_budget 60 "MemArea*:MemBudget*")

# the work memory of a statement against the server's: a share that drops, parallel workers, a refused block
# (CBRD-28932); a SERVER_MODE server of its own
exec_server_binary(test_exec_mem_server)
exec_item(test_exec_mem_server_spill test_exec_mem_server 60 "MemServer.*Spill*")
exec_item(test_exec_mem_server_comes_back test_exec_mem_server 60 "MemServer.*ComesBack*")
exec_item(test_exec_mem_server_end test_exec_mem_server 60 "MemServer.*Zero*")
exec_item(test_exec_mem_server_workers test_exec_mem_server 60 "MemServer.*Workers*")
exec_item(test_exec_mem_server_refused test_exec_mem_server 60 "MemServer.*Refused*")
exec_item(test_exec_mem_server_kept test_exec_mem_server 60 "MemServer.*Kept*")
exec_binary(test_exec_hash_gby)
exec_item(test_exec_hash_gby_results test_exec_hash_gby 60 "HashGby.Results*")
exec_item(test_exec_hash_gby_error test_exec_hash_gby 60 "HashGby.AnError*")
exec_server_binary(test_exec_work_memory)
exec_item(test_exec_work_memory_grant test_exec_work_memory 60 "WorkMemory.*Grant*")
exec_item(test_exec_work_memory_workers test_exec_work_memory 60 "WorkMemory.*Share*")
exec_item(test_exec_work_memory_table test_exec_work_memory 60 "WorkMemory.*Table*")
exec_item(test_exec_work_memory_lanes test_exec_work_memory 60 "WorkMemory.*Lanes*")

# the rows of a blocking operator in memory and in one temp file (CBRD-28932); boots a database for the file
exec_binary(test_exec_temp_store)
exec_item(test_exec_temp_store test_exec_temp_store 60 "TempStore.*")
exec_item(test_exec_temp_store_tde test_exec_temp_store 60 "TempStoreTde.TheFile*")
exec_item(test_exec_temp_store_statements test_exec_temp_store 60 "TempStoreTde.Statements*")
exec_item(test_exec_temp_store_cleanup test_exec_temp_store 60 "TempStoreCleanup.*")
exec_item(test_exec_temp_store_limit test_exec_temp_store 60 "TempStoreLimit.*")
foreach(variant "" "_mc")
  set_property(TEST test_exec_temp_store_limit${variant} APPEND PROPERTY ENVIRONMENT "CUBRID_TEMP_FILE_MAX_SIZE_IN_PAGES=6400")
endforeach()

# pages of a store that are used again while the page buffer flushes them; a server with the least page buffer
exec_server_binary(test_exec_temp_store_server)
exec_item(test_exec_temp_store_server test_exec_temp_store_server 60 "TempStoreServer.*")
foreach(variant "" "_mc")
  set_property(TEST test_exec_temp_store_server${variant} APPEND PROPERTY ENVIRONMENT "CUBRID_DATA_BUFFER_SIZE=16M")
endforeach()

# the meta of a plan answers what the server reads from an XASL stream (CBRD-28984); boots a database for the statements
exec_item(test_exec_plan_blob_meta test_exec_plan_blob 30 "PlanMeta.*")
exec_binary(test_exec_plan_meta)
exec_item(test_exec_plan_meta_legacy test_exec_plan_meta 60 "PlanMetaLegacy.*")

# the constants of an execution, taken once at its start, under both executors (CBRD-28984); boots a database
exec_binary(test_exec_stmt_const)
exec_item(test_exec_stmt_const test_exec_stmt_const 60 "StmtConst.*")

# every statement compiled to a plan, both ways a client sends one (CBRD-28962); boots a database for the statements
exec_binary(test_exec_plan_compile)
exec_item(test_exec_plan_compile test_exec_plan_compile 60 "PlanCompile.Every*:PlanCompile.NoPlan*")
exec_item(test_exec_plan_compile_results test_exec_plan_compile 60 "PlanCompile.BothExecutors*")

# the table of what a plan names in the server process (CBRD-28983); boots a database for the types
exec_binary(test_exec_plan_link)
exec_item(test_exec_plan_link test_exec_plan_link 60 "PlanLink.*")

# the plan a client sends, received, cached and run (CBRD-28963); boots a database for the statements
exec_binary(test_exec_plan_wire)
exec_item(test_exec_plan_wire test_exec_plan_wire 60 "PlanWire.ADamaged*:PlanWire.Bytes*:PlanWire.The*")
exec_item(test_exec_plan_wire_recompile test_exec_plan_wire 60 "PlanWire.BothArms*:PlanWire.ATable*")

# 16 threads register, use, invalidate and evict plans in the plan cache (CBRD-28963); a SERVER_MODE server of its own
exec_server_binary(test_exec_plan_cache_server)
exec_item(test_exec_plan_cache_register test_exec_plan_cache_server 60 "PlanCache.SixteenThreads*")
exec_item(test_exec_plan_cache_lifetime test_exec_plan_cache_server 60 "PlanCache.EveryPlan*")
# the server runs a plan that the compiler of test_exec_plan_wire wrote: ctest runs the writer first
exec_item(test_exec_plan_wire_write test_exec_plan_wire 60 "PlanWire.Writes*")
exec_item(test_exec_plan_cache_clone test_exec_plan_cache_server 60 "PlanCacheClone.*")
foreach(variant "" "_mc")
  set_tests_properties(test_exec_plan_wire_write${variant} PROPERTIES FIXTURES_SETUP exec_plan_file${variant})
  set_tests_properties(test_exec_plan_cache_clone${variant} PROPERTIES FIXTURES_REQUIRED exec_plan_file${variant})
  foreach(item test_exec_plan_wire_write test_exec_plan_cache_clone)
    set_property(TEST ${item}${variant} APPEND PROPERTY ENVIRONMENT "EXEC_PLAN_FILE=${CMAKE_CURRENT_BINARY_DIR}/plan_file${variant}")
  endforeach()
endforeach()

# an interrupt, query_timeout and runtime_memory_limit end an execution, and its release leaves nothing (CBRD-28985)
exec_server_binary(test_exec_stop)
exec_item(test_exec_stop_reasons test_exec_stop 60 "Stop.EveryReason*")
exec_item(test_exec_stop_error test_exec_stop 60 "Stop.TheLook*:Stop.A*")

# what the trace of an execution counts for each node (CBRD-28964); boots a database for the page buffer
exec_binary(test_exec_trace)
exec_item(test_exec_trace_counts test_exec_trace 60 "Trace.*:TraceMemory.*")
exec_item(test_exec_trace_off test_exec_trace 60 "TraceOff.*")
exec_item(test_exec_trace_output test_exec_trace 60 "TraceOutput.*")
# ... and SHOW TRACE of it, on a SERVER_MODE server with a session
exec_server_binary(test_exec_trace_session)
exec_item(test_exec_trace_session test_exec_trace_session 60 "TraceSession.*")

# the node that a thread runs, for the crash output and a core (CBRD-28964); a SERVER_MODE server of its own
exec_server_binary(test_exec_running)
exec_item(test_exec_running test_exec_running 60 "RunningNode.*")

# a statement raises the same statistics on both executors (CBRD-28985); boots a database for the statements
exec_binary(test_exec_counters)
exec_item(test_exec_counters test_exec_counters 60 "Counters.*")

# which rows reach the parent and which error ends a statement: the rules of the row path (CBRD-28933); boots a database
# for the statements
exec_binary(test_exec_expr_rules)
exec_item(test_exec_expr_rules test_exec_expr_rules 60 "ExprRules.*")

# the engine of batch expressions against the row path over random rows, for each type and for random trees (CBRD-28933)
exec_binary(test_exec_rowset_expr)
exec_item(test_exec_rowset_expr_types test_exec_rowset_expr 60 "ExprTypes.*")
exec_item(test_exec_rowset_expr_trees test_exec_rowset_expr 60 "ExprTrees.*")
# every condition of the row path, in every place and mode (CBRD-28987)
exec_binary(test_exec_rowset_conditions)
exec_item(test_exec_rowset_conditions_each test_exec_rowset_conditions 60 "ConditionsEach.*")
exec_item(test_exec_rowset_conditions_random test_exec_rowset_conditions 60 "ConditionsRandom.*")
exec_item(test_exec_rowset_conditions_rules test_exec_rowset_conditions 60 "ConditionsRules.*")
exec_item(test_exec_rowset_conditions_damage test_exec_rowset_conditions 60 "ConditionsDamage.*")

# every operator, function and cast of the row path (CBRD-28986)
exec_binary(test_exec_rowset_functions)
exec_item(test_exec_rowset_functions_numbers test_exec_rowset_functions 60 "Functions.Numbers")
exec_item(test_exec_rowset_functions_choices test_exec_rowset_functions 60 "Functions.Choices:Functions.Elt*")
exec_item(test_exec_rowset_functions_casts test_exec_rowset_functions 60 "Functions.Casts")
exec_item(test_exec_rowset_functions_strings test_exec_rowset_functions 60 "Functions.Strings*:Functions.Locate*")
exec_item(test_exec_rowset_functions_dates test_exec_rowset_functions 60 "Functions.Dates:Functions.EveryDay*")
exec_item(test_exec_rowset_functions_date_borders test_exec_rowset_functions 60 "Functions.DatesAtTheBorders")
exec_item(test_exec_rowset_functions_date_borders_null test_exec_rowset_functions 60
  "Functions.DatesAtTheBordersWithNullForAnError")
exec_item(test_exec_rowset_functions_intervals test_exec_rowset_functions 60 "Functions.IntervalsAtTheBorders")
exec_item(test_exec_rowset_functions_intervals_null test_exec_rowset_functions 60
  "Functions.IntervalsAtTheBordersWithNullForAnError")
exec_item(test_exec_rowset_functions_date_rare test_exec_rowset_functions 60 "Functions.RareDates*:Functions.TimesOfTheExecution")
exec_item(test_exec_rowset_functions_date_rule test_exec_rowset_functions 60 "Functions.TheRuleOfAZone*")
exec_item(test_exec_rowset_functions_date_casts test_exec_rowset_functions 60 "Functions.CastsOfDates*")
exec_item(test_exec_rowset_functions_formats test_exec_rowset_functions 60 "Functions.Formats*")
exec_item(test_exec_rowset_functions_date_zone test_exec_rowset_functions 60 "Functions.DatesInAZone*")
exec_item(test_exec_rowset_functions_others test_exec_rowset_functions 60 "Functions.Others")
exec_item(test_exec_rowset_functions_null_for_an_error test_exec_rowset_functions 60 "Functions.NullForAnError")
exec_item(test_exec_rowset_functions_raw test_exec_rowset_functions 60 "Functions.NumbersOfABatch*:Functions.TheLoops*")

# ... what it does not compute, what it keeps and gives back, outer values, damaged programs
exec_binary(test_exec_rowset_expr_run)
exec_item(test_exec_rowset_expr_run test_exec_rowset_expr_run 60 "ExprRun.*")
exec_item(test_exec_rowset_expr_damage test_exec_rowset_expr_run 60 "ExprDamage.*")

# expressions that do more than compute: serials, session variables, random numbers, files (CBRD-28988); boots a database
exec_binary(test_exec_rowset_expr_effects)
exec_item(test_exec_rowset_expr_serial test_exec_rowset_expr_effects 60 "ExprEffects.*Serial*")
exec_item(test_exec_rowset_expr_session test_exec_rowset_expr_effects 60 "ExprEffects.*Session*")
exec_item(test_exec_rowset_expr_random test_exec_rowset_expr_effects 60 "ExprEffects.*Random*:ExprEffects.*File*")
exec_item(test_exec_rowset_expr_flags test_exec_rowset_expr_effects 60 "ExprFlags.*")

# range scans of a B-tree for the executor, foreign keys and checkdb against the heap (CBRD-28990); boots a database
exec_binary(test_exec_btree_scan)
exec_item(test_exec_btree_scan_ranges test_exec_btree_scan 60 "BtreeScan.Ranges*:BtreeScan.Collations*")
exec_item(test_exec_btree_scan_filters test_exec_btree_scan 60 "BtreeScan.KeyFilters:BtreeScan.A*")
exec_item(test_exec_btree_scan_kinds test_exec_btree_scan 60 "BtreeScan.Covering*:BtreeScan.KeyLimits*:BtreeScan.Skip*:BtreeScan.Groups*")
exec_item(test_exec_btree_scan_fk test_exec_btree_scan 60 "BtreeScanFk.*")
exec_item(test_exec_btree_scan_checkdb test_exec_btree_scan 60 "BtreeScanCheckdb.*")
exec_item(test_exec_btree_scan_args test_exec_btree_scan 60 "BtreeScanArgs.*")
