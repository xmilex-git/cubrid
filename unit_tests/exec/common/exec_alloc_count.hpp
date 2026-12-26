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
 * exec_alloc_count.hpp - count every heap allocation of the calling thread
 *
 * Replaces malloc, calloc, realloc, the aligned allocators and free of the whole test binary with functions that
 * count the call and hand it to glibc's own (__libc_*), so the MALLOC_CHECK_ hooks work as before. Together with
 * EXEC_TEST_COUNTER_PRIVATE_ALLOC (db_private_alloc, which takes from its own heap in SA_MODE) this shows that code
 * allocates nothing at all. Include it in exactly one file of a test binary.
 */

#ifndef _EXEC_ALLOC_COUNT_HPP_
#define _EXEC_ALLOC_COUNT_HPP_

#include <cerrno>
#include <cstddef>
#include <cstdint>

extern "C"
{
  void *__libc_malloc (size_t size);
  void *__libc_calloc (size_t count, size_t size);
  void *__libc_realloc (void *ptr, size_t size);
  void *__libc_memalign (size_t align, size_t size);
  void __libc_free (void *ptr);
}

namespace exec_test
{
  // heap allocations of this thread since it started
  static thread_local uint64_t heap_alloc_count;
  // frees of a block (not of NULL) by this thread since it started
  static thread_local uint64_t heap_free_count;
}

extern "C"
{
  void *malloc (size_t size) noexcept
  {
    exec_test::heap_alloc_count++;
    return __libc_malloc (size);
  }

  void *calloc (size_t count, size_t size) noexcept
  {
    exec_test::heap_alloc_count++;
    return __libc_calloc (count, size);
  }

  void *realloc (void *ptr, size_t size) noexcept
  {
    exec_test::heap_alloc_count++;
    if (ptr != nullptr)
      {
	exec_test::heap_free_count++;	// the old block's: allocations less frees is what is left
      }
    return __libc_realloc (ptr, size);
  }

  void *memalign (size_t align, size_t size) noexcept
  {
    exec_test::heap_alloc_count++;
    return __libc_memalign (align, size);
  }

  void *aligned_alloc (size_t align, size_t size) noexcept
  {
    exec_test::heap_alloc_count++;
    return __libc_memalign (align, size);
  }

  int posix_memalign (void **ptr, size_t align, size_t size) noexcept
  {
    exec_test::heap_alloc_count++;
    *ptr = __libc_memalign (align, size);
    return *ptr != nullptr ? 0 : ENOMEM;
  }

  void free (void *ptr) noexcept
  {
    if (ptr != nullptr)
      {
	exec_test::heap_free_count++;
      }
    __libc_free (ptr);
  }
}

#endif /* _EXEC_ALLOC_COUNT_HPP_ */
