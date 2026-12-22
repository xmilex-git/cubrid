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
 * exec_plan_capture.hpp - the plans the client compiled while a plan_capture lives (xasl_plan_compile ())
 */

#ifndef _EXEC_PLAN_CAPTURE_HPP_
#define _EXEC_PLAN_CAPTURE_HPP_

#include <cstdint>
#include <cstring>
#include <vector>

#include "xasl_plan_blob.h"
#include "xasl_plan_compile.h"

namespace exec_test
{
  struct captured_plan
  {
    std::vector<uint64_t> words;

    const XASL_PLAN_BLOB *head () const
    {
      return reinterpret_cast<const XASL_PLAN_BLOB *> (words.data ());
    }
    const char *at (uint32_t off) const
    {
      return reinterpret_cast<const char *> (words.data ()) + off;
    }
    const ROW_SOURCE *root () const
    {
      return xasl_plan_node (head (), head ()->root_off);
    }
    // the XASL stream under the plan's bridge node
    std::vector<char> stream () const
    {
      const RS_LEGACY_BRIDGE_SPEC *spec = reinterpret_cast<const RS_LEGACY_BRIDGE_SPEC *> (at (root ()->spec_off));
      return std::vector<char> (at (spec->stream_off), at (spec->stream_off) + spec->stream_size);
    }
  };

  class plan_capture
  {
    public:
      plan_capture ()
      {
	taken ().clear ();
	exec_test_Plan_compiled = take;
      }
      ~plan_capture ()
      {
	exec_test_Plan_compiled = nullptr;
      }
      plan_capture (const plan_capture &) = delete;
      plan_capture &operator= (const plan_capture &) = delete;

      const std::vector<captured_plan> &plans () const
      {
	return taken ();
      }

    private:
      static std::vector<captured_plan> &taken ()
      {
	static std::vector<captured_plan> plans;
	return plans;
      }
      static void take (const XASL_PLAN_BLOB *plan)
      {
	captured_plan copy;
	copy.words.resize (plan->total_bytes / sizeof (uint64_t));
	std::memcpy (copy.words.data (), plan, plan->total_bytes);
	taken ().push_back (std::move (copy));
      }
  };
}

#endif /* _EXEC_PLAN_CAPTURE_HPP_ */
