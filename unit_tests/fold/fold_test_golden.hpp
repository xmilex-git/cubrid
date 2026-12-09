/*
 * Copyright 2008 Search Solution Corporation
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
 * fold_test_golden.hpp - what a command tool prints, compared with a kept copy
 *
 * A case is one run of a tool; its standard output, standard error, exit status and the file it
 * wrote are compared with golden/<suite>/<case>.<out|err|rc|file> after the parts that differ from
 * run to run (numbers, addresses, times, the paths of this run, the host name) are replaced.
 * FOLD_TEST_GOLDEN_WRITE=1 writes the files instead of comparing (after a change of the tools'
 * output that is meant; read the diff of golden/ before committing it).
 */

#ifndef _FOLD_TEST_GOLDEN_HPP_
#define _FOLD_TEST_GOLDEN_HPP_

#include "fold_test_env.hpp"

#include <algorithm>

namespace fold_test
{
  namespace golden
  {
    inline void replace_all (std::string &text, const std::string &from, const std::string &to)
    {
      if (from.empty ())
	{
	  return;
	}
      for (size_t at = text.find (from); at != std::string::npos; at = text.find (from, at + to.size ()))
	{
	  text.replace (at, from.size (), to);
	}
    }

    // `text` with everything that differs between two runs replaced; blank lines dropped.
    inline std::string normalize (const root &r, std::string text, bool sorted = false)
    {
      char host[256] = "";
      gethostname (host, sizeof (host) - 1);
      replace_all (text, (r.dir / "tmp").string (), "OUT");
      replace_all (text, r.dir.string (), "ROOT");
      replace_all (text, r.install.string (), "INST");
      replace_all (text, host, "HOST");
      static const std::regex address ("0x[0-9a-fA-F]+");
      static const std::regex timestamp ("^\t(Mon|Tue|Wed|Thu|Fri|Sat|Sun) .*");
      static const std::regex number ("[0-9]+(\\.[0-9]+)?");
      static const std::regex blanks ("[ \t]+");
      static const std::regex dashes ("-{3,}");
      static const std::regex equals ("={3,}");
      std::vector<std::string> kept;
      for (auto line : lines (text))
	{
	  line = std::regex_replace (line, address, "ADDR");
	  line = std::regex_replace (line, timestamp, "\tTIMESTAMP");
	  line = std::regex_replace (line, number, "N");
	  line = std::regex_replace (line, blanks, " ");
	  line = std::regex_replace (line, dashes, "---");
	  line = std::regex_replace (line, equals, "===");
	  if (line.find_first_not_of (' ') != std::string::npos)
	    {
	      kept.push_back (line);
	    }
	}
      if (sorted)
	{
	  std::sort (kept.begin (), kept.end ());
	}
      std::string out;
      for (const auto &line : kept)
	{
	  out += line + "\n";
	}
      return out;
    }

    inline void compare (const std::string &suite, const std::string &name, const std::string &normalized)
    {
      const fs::path file = fs::path (env_or ("FOLD_TEST_SOURCE_DIR", "")) / "golden" / suite / name;
      if (env_or ("FOLD_TEST_GOLDEN_WRITE", "0") == "1")
	{
	  fs::create_directories (file.parent_path ());
	  if (normalized.empty ())
	    {
	      fs::remove (file);
	    }
	  else
	    {
	      std::ofstream (file) << normalized;
	    }
	  return;
	}
      EXPECT_EQ (normalized, fs::exists (file) ? read_file (file) : std::string ()) << file;
    }

    // Runs the tool and compares what it printed and its exit status. `sorted`: the tool prints in an order
    // that differs from run to run (a hash table), so its lines are compared as a set.
    inline root::split_result tool (const root &r, const std::string &suite, const std::string &name,
				    const std::vector<std::string> &args, const std::string &input = "",
				    bool sorted = false, int seconds = 60)
    {
      const auto ran = r.run_split (args, input, seconds);
      compare (suite, name + ".out", normalize (r, ran.out, sorted));
      compare (suite, name + ".err", normalize (r, ran.err, sorted));
      compare (suite, name + ".rc", std::to_string (ran.status) + "\n");
      return ran;
    }

    // The file a tool wrote with -o.
    inline void written_file (const root &r, const std::string &suite, const std::string &name, const fs::path &file,
			      bool sorted = false)
    {
      compare (suite, name + ".file", normalize (r, read_file (file), sorted));
    }
  }
}

#endif // _FOLD_TEST_GOLDEN_HPP_
