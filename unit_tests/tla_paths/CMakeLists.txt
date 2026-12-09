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

# Engine code driven along the paths TLC finds in a TLA+ spec (cubrid-unit-test skill, "TLA+ spec to unit test").
# One binary per spec directory; one ctest entry per path file (a cfg of the spec), so a change selects only the
# paths through the code it touched.

project(test_tla_paths)

if(NOT TARGET GTest::gtest)
  include(FetchContent)
  FetchContent_Declare(
    googletest
    URL https://github.com/google/googletest/archive/52eb8108c5bdec04579160ae17225d66034bd723.zip
  )
  FetchContent_MakeAvailable(googletest)
endif()

function(tla_paths_check_test_timeouts)
  get_property(tla_tests DIRECTORY PROPERTY TESTS)
  foreach(tla_test IN LISTS tla_tests)
    get_test_property(${tla_test} TIMEOUT tla_timeout)
    if(NOT tla_timeout MATCHES "^[0-9]+$" OR tla_timeout LESS_EQUAL 0 OR tla_timeout GREATER 60)
      message(FATAL_ERROR "Test ${tla_test} in ${CMAKE_CURRENT_SOURCE_DIR} must have a TIMEOUT from 1 to 60")
    endif()
  endforeach()
endfunction()
cmake_language(DEFER CALL tla_paths_check_test_timeouts)

# tla_path_items(<binary> <spec dir>): one ctest item per path file of the spec directory, tla_<cfg>, and
# tla_<cfg>_mc, the same path under glibc's MALLOC_CHECK_=3 MALLOC_PERTURB_=165 (the memory check variant).
function(tla_path_items binary spec_dir)
  file(GLOB path_files RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/${spec_dir} ${CMAKE_CURRENT_SOURCE_DIR}/${spec_dir}/*.path)
  foreach(path_file ${path_files})
    string(REGEX REPLACE "[.]path$" "" cfg ${path_file})
    foreach(variant "" "_mc")
      add_test(NAME tla_${cfg}${variant} COMMAND ${binary} ${CMAKE_CURRENT_SOURCE_DIR}/${spec_dir}/${path_file})
      set_tests_properties(tla_${cfg}${variant} PROPERTIES TIMEOUT 30 LABELS "tla;${spec_dir}")
      if(variant STREQUAL "_mc")
        set_tests_properties(tla_${cfg}${variant} PROPERTIES ENVIRONMENT "MALLOC_CHECK_=3;MALLOC_PERTURB_=165")
      endif()
    endforeach()
  endforeach()
endfunction()

# CBRD-27430-slot (docs/tla/CBRD-27430-slot in the tooling repository): one core's concurrency slot pool, driven
# in-process with no database (SERVER_MODE thread entries, the slot daemon's steps called by the test).
add_executable(test_slot_lend_paths test_slot_lend_paths.cpp)
target_link_libraries(test_slot_lend_paths PRIVATE ${EP_LIBS} cubrid GTest::gtest)
target_compile_definitions(test_slot_lend_paths PRIVATE ${COMMON_DEFS} SERVER_MODE)
target_include_directories(test_slot_lend_paths PRIVATE ${TEST_INCLUDES})

tla_path_items(test_slot_lend_paths CBRD-27430-slot)
