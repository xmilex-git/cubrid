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

include(FetchContent)
FetchContent_Declare(
  googletest
  URL https://github.com/google/googletest/archive/52eb8108c5bdec04579160ae17225d66034bd723.zip
)
FetchContent_MakeAvailable(googletest)

# CBRD-27430-slot (docs/tla/CBRD-27430-slot in the tooling repository): one core's concurrency slot pool, driven
# in-process with no database (SERVER_MODE thread entries, the slot daemon's steps called by the test).
add_executable(test_slot_lend_paths test_slot_lend_paths.cpp)
target_link_libraries(test_slot_lend_paths PRIVATE ${EP_LIBS} cubrid GTest::gtest)
target_compile_definitions(test_slot_lend_paths PRIVATE ${COMMON_DEFS} SERVER_MODE)
target_include_directories(test_slot_lend_paths PRIVATE ${TEST_INCLUDES})

file(GLOB slot_lend_paths RELATIVE ${CMAKE_CURRENT_SOURCE_DIR}/CBRD-27430-slot
  ${CMAKE_CURRENT_SOURCE_DIR}/CBRD-27430-slot/*.path)
foreach(path_file ${slot_lend_paths})
  string(REGEX REPLACE "[.]path$" "" cfg ${path_file})
  add_test(NAME tla_${cfg} COMMAND test_slot_lend_paths
    ${CMAKE_CURRENT_SOURCE_DIR}/CBRD-27430-slot/${path_file})
  set_tests_properties(tla_${cfg} PROPERTIES TIMEOUT 30 LABELS "tla;CBRD-27430-slot")
endforeach()
