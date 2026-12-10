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

// What the server does with db@host connections by where they come from and whether they carry the
// password: the command tools and csql from another host and from this host's own address, without
// and with a DBA password; a tool's Ctrl-C from another host. The two hosts are two network
// namespaces (fold_test_remote.hpp, two_hosts): the test root's server and its own tools run in one,
// the other host's tools in the other, so the server sees a peer address that is not its host's. Each run's output and exit status are compared with golden/remote_admission/.

#include "fold_test_golden.hpp"
#include "fold_test_remote.hpp"
#include "fold_test_wire.hpp"

using namespace fold_test;

namespace
{
  const char *SUITE = "remote_admission";

  root &R ()
  {
    return server_environment::instance ();
  }

  // The test root as a program of the other host uses it: the same files, the other namespace.
  root &other_host ()
  {
    static root far = R ();
    far.wrap = remote::far_prefix ();
    return far;
  }

  std::string far_db ()
  {
    return R ().db + "@" + remote::NEAR_ADDRESS;
  }

  std::string lan_db ()
  {
    return R ().db + "@" + remote::NEAR_ADDRESS;	// from the server's host: its own address
  }

  std::vector<std::string> plus (std::vector<std::string> head, const std::vector<std::string> &tail)
  {
    head.insert (head.end (), tail.begin (), tail.end ());
    return head;
  }

  void far (const std::string &name, const std::vector<std::string> &args)
  {
    golden::tool (other_host (), SUITE, name, args, "", false, 40);
  }

  void here (const std::string &name, const std::vector<std::string> &args)
  {
    golden::tool (R (), SUITE, name, args, "", false, 40);
  }

  void sql (const std::string &statements, const std::string &password = "")
  {
    std::vector<std::string> options = {"-c", statements};
    if (!password.empty ())
      {
	options.insert (options.begin (), {"-p", password});
      }
    const auto r = R ().csql (options, "");
    ASSERT_EQ (r.status, 0) << r.output;
  }

  // The cases with the DBA password as it is now; `password` is what a caller who knows it passes.
  void phase (const std::string &t, const std::string &password)
  {
    const std::vector<std::string> pw = password.empty () ? std::vector<std::string> {} : std::vector<std::string> {"-p", password};
    const std::vector<std::string> kpw = password.empty () ? std::vector<std::string> {}
					 : std::vector<std::string> {"--dba-password=" + password};
    const std::string db = far_db (), lan = lan_db ();
    const std::string object_file = (R ().dir / "tmp" / "l.obj").string ();
    std::ofstream (object_file) << "%class r682l (a)\n1\n2\n";
    const std::vector<std::string> csql = {"csql", "-u", "dba"};
    far (t + "-far-csql", plus (plus (csql, pw), {"-c", "SELECT a FROM r682t", db}));
    far (t + "-far-csql-nopw", plus (csql, {"-c", "SELECT a FROM r682t", db}));
    far (t + "-far-csql-badpw", plus (csql, {"-p", "wrong", "-c", "SELECT a FROM r682t", db}));
    far (t + "-far-csql-sysadm", plus (plus (csql, pw), {"--sysadm", "-c", "SELECT a FROM r682t", db}));
    far (t + "-far-csql-ro", plus (plus (csql, pw), {"--read-only", "-c", "INSERT INTO r682t VALUES (1)", db}));
    far (t + "-far-lockdb", {"cubrid", "lockdb", db});
    far (t + "-far-tranlist", {"cubrid", "tranlist", "-s", db});
    far (t + "-far-killtran", plus (plus ({"cubrid", "killtran"}, kpw), {"--kill-transaction-index=9999", "--force", db}));
    far (t + "-far-killtran-badpw", {"cubrid", "killtran", "--dba-password=wrong", "--kill-transaction-index=9999", "--force", db});
    far (t + "-far-statdump", {"cubrid", "statdump", db});
    far (t + "-far-plandump", {"cubrid", "plandump", db});
    far (t + "-far-paramdump", {"cubrid", "paramdump", db});
    far (t + "-far-acldb", {"cubrid", "acldb", db});
    far (t + "-far-spacedb", {"cubrid", "spacedb", db});
    far (t + "-far-changemode", {"cubrid", "changemode", db});
    far (t + "-far-rkcheck", {"cubrid", "rkcheck", db});
    far (t + "-far-checkdb", {"cubrid", "checkdb", "-C", db});
    far (t + "-far-vacuumdb", {"cubrid", "vacuumdb", "-C", "--dump", db});
    far (t + "-far-tranlist-f", {"cubrid", "tranlist", "-f", db});
    far (t + "-far-compactdb", plus (plus ({"cubrid", "compactdb", "-C"}, kpw), {db}));
    far (t + "-far-loaddb", plus (plus ({"cubrid", "loaddb", "-C", "-u", "dba"}, pw), {"-d", object_file, db}));
    far (t + "-far-loaddb-check", plus (plus (csql, pw), {"-c", "SELECT COUNT(*) FROM r682l", db}));
    far (t + "-far-unloaddb", plus (plus ({"cubrid", "unloaddb", "-C", "-u", "dba"}, pw), {"--output-prefix=ul" + t, db}));
    std::vector<std::string> unloaded;
    for (const auto &entry : fs::directory_iterator (R ().dir / "tmp" / "cwd"))
      {
	const std::string name = entry.path ().filename ().string ();
	if (name.rfind ("ul" + t, 0) == 0)
	  {
	    unloaded.push_back (name);
	  }
      }
    std::sort (unloaded.begin (), unloaded.end ());
    std::string names;
    for (const auto &n : unloaded)
      {
	names += n + " ";
      }
    golden::compare (SUITE, t + "-far-unloaddb.files", names + "\n");
    here (t + "-lan-lockdb", {"cubrid", "lockdb", lan});
    here (t + "-lan-csql-nopw", plus (csql, {"-c", "SELECT a FROM r682t", lan}));
    here (t + "-lan-csql-sysadm-nopw", plus (csql, {"--sysadm", "-c", "SELECT a FROM r682t", lan}));
    here (t + "-lan-statdump", {"cubrid", "statdump", lan});
  }

  // The command from the namespace, SIGINT after `seconds`: how it ended, and that it ended soon.
  void far_interrupted (const std::string &name, int seconds, const std::vector<std::string> &args)
  {
    std::string file;
    const auto from = std::chrono::steady_clock::now ();
    const pid_t tool = other_host ().spawn (args, file, "", 50, R ().dir / "tmp" / "cwd", {}, true);
    ASSERT_GT (tool, 0);
    sleep ((unsigned) seconds);
    kill (tool, SIGINT);
    const int status = root::wait (tool);
    EXPECT_LT (std::chrono::duration<double> (std::chrono::steady_clock::now () - from).count (), 15.0) << name;
    golden::compare (SUITE, name + ".out", golden::normalize (R (), read_file (file)));
    golden::compare (SUITE, name + ".err", golden::normalize (R (), read_file (file + ".err")));
    golden::compare (SUITE, name + ".rc", std::to_string (status) + "\n");
  }
}

class FoldRemoteAdmission : public ::testing::Test
{
  protected:
    static void SetUpTestSuite ()
    {
      fs::create_directories (R ().dir / "tmp" / "cwd");
      sql ("CREATE TABLE r682t (a INT); INSERT INTO r682t VALUES (682); CREATE TABLE r682l (a INT)");
    }
};

TEST_F (FoldRemoteAdmission, WithoutDbaPassword)
{
  phase ("nopw", "");
  here ("alive-after", {"csql", "-u", "dba", "-c", "SELECT a FROM r682t", R ().db});
}

TEST_F (FoldRemoteAdmission, WithDbaPassword)
{
  sql ("ALTER USER dba PASSWORD 'r682pw'");
  phase ("pw", "r682pw");
  here ("alive-at-end", {"csql", "-u", "dba", "-p", "r682pw", "-c", "SELECT a FROM r682t", R ().db});
  sql ("ALTER USER dba PASSWORD ''", "r682pw");
}

// A tool's Ctrl-C from another host ends it soon.
TEST_F (FoldRemoteAdmission, InterruptFromAnotherHost)
{
  far_interrupted ("int-far-csql", 3, {"csql", "-u", "dba", "-c", "SELECT SLEEP(30)", far_db ()});
  far_interrupted ("int-far-statdump", 3, {"cubrid", "statdump", "-i", "1", far_db ()});
  here ("alive-after-interrupt", {"cubrid", "tranlist", "-s", R ().db});
}

// loaddb and unloaddb of a user outside the DBA group, by the local socket.
TEST_F (FoldRemoteAdmission, LoadAndUnloadOfPublicUser)
{
  std::ofstream (R ().dir / "tmp" / "l.obj") << "%class r682l (a)\n1\n2\n";
  here ("loc-unloaddb-public", {"cubrid", "unloaddb", "-C", "-u", "public", "--output-prefix=ulpub", R ().db});
  golden::directory (R (), SUITE, "loc-unloaddb-public", R ().dir / "tmp" / "cwd");
  here ("loc-loaddb-public", {"cubrid", "loaddb", "-C", "-u", "public", "-d", (R ().dir / "tmp" / "l.obj").string (), R ().db});
}

namespace
{
  struct raw_request
  {
    std::string mode;	// silent, hello, badcancel, nosidcancel, connect, utility
    int client_type = 7;
    std::string user = "dba";
    std::string password;
    int mark = 0;	// 2: "DBA on the word of my OS user"
    std::string utility = "lockdb";
  };

  std::string be32 (int v)
  {
    return wire::be32 ((uint32_t) v);
  }

  std::string packet (const std::string &bytes)
  {
    return be32 ((int) bytes.size ()) + bytes;
  }

  std::string net_header (int type, int function, int request_id, int size)
  {
    const uint16_t f = htons ((uint16_t) function), zero = 0;
    return be32 (type) + be32 (0) + be32 (0) + be32 (-1) + be32 (request_id) + be32 (0) + std::string ((const char *) &f, 2)
	   + std::string ((const char *) &zero, 2) + be32 (size);
  }

  std::string field (const std::string &text, size_t size)
  {
    std::string bytes (size, '\0');
    memcpy (&bytes[0], text.data (), text.size ());
    return bytes;
  }

  // The text in a reply: its printable runs of four characters or more, joined.
  std::string printable (const std::string &bytes)
  {
    std::string all, run;
    for (size_t i = 0; i <= bytes.size (); i++)
      {
	if (i < bytes.size () && bytes[i] >= ' ' && bytes[i] < 127)
	  {
	    run += bytes[i];
	    continue;
	  }
	if (run.size () >= 4)
	  {
	    all += (all.empty () ? "" : " | ") + run;
	  }
	run.clear ();
      }
    return all.substr (0, 200);
  }

  // Reads up to `size` bytes; what came before the end of the stream or the 20 seconds.
  std::string take (int fd, size_t size, bool &timed_out)
  {
    std::string bytes;
    while (bytes.size () < size)
      {
	char buffer[4096];
	const ssize_t n = recv (fd, buffer, std::min (sizeof (buffer), size - bytes.size ()), 0);
	if (n < 0)
	  {
	    timed_out = true;
	    break;
	  }
	if (n == 0)
	  {
	    break;
	  }
	bytes.append (buffer, (size_t) n);
      }
    return bytes;
  }

  // A hand-made client of the path a tool of another host takes: cub_master's magic and the request for the
  // server, then one first frame. One line: what came back and how soon (fast < 2 s, limit 3..9 s, slow).
  std::string converse (const raw_request &r)
  {
    const std::string db = R ().db;
    const int fd = socket (AF_INET, SOCK_STREAM, 0);
    struct sockaddr_in address = {};
    address.sin_family = AF_INET;
    address.sin_port = htons ((uint16_t) R ().port);
    address.sin_addr.s_addr = inet_addr (remote::NEAR_ADDRESS);
    struct timeval limit = {20, 0};
    setsockopt (fd, SOL_SOCKET, SO_RCVTIMEO, &limit, sizeof (limit));
    if (connect (fd, (struct sockaddr *) &address, sizeof (address)) != 0)
      {
	return std::string ("connect: ") + strerror (errno);
      }
    const auto say = [fd] (const std::string &bytes)
    {
      return send (fd, bytes.data (), bytes.size (), MSG_NOSIGNAL) == (ssize_t) bytes.size ();
    };
    const std::string asked = db + std::string (1, '\0') + be32 (r.client_type);
    say (packet (std::string ("\x00\x00\x00\x01\x20\x08\x11\x22", 8) + std::string (24, '\0'))
	 + packet (net_header (1, 6, 1, (int) asked.size ())) + packet (net_header (2, 0, 1, (int) asked.size ())) + packet (asked));
    if (r.mode == "hello")
      {
	say (wire::local_frame (1, wire::le32 (3) + field ("probe", 32)));
      }
    else if (r.mode == "nosidcancel")
      {
	say (wire::local_frame (wire::OP_CANCEL, wire::le32 (1) + wire::le32 (0) + std::string (4, '\0')));
      }
    else if (r.mode == "badcancel")
      {
	say (wire::local_frame (wire::OP_CANCEL, wire::le32 (1) + wire::le32 (1) + std::string ("\0\0\x01\0", 4)));
      }
    else if (r.mode == "connect" || r.mode == "utility")
      {
	std::string header (10, '\0');
	memcpy (&header[0], "CUBRK", 5);
	header[5] = 1;
	header[6] = (char) (0x40 | 13);
	header[7] = (char) (0x80 | 0x40);
	header[8] = (char) r.mark;
	say (wire::local_frame (wire::OP_DIRECT_CONNECT, std::string (1, (char) r.client_type) + std::string (3, '\0') + header
				+ field (db, 32) + field (r.user, 32) + field (r.password, 32)
				+ field (r.client_type == 7 ? "thin_util:probe" : "thin_csql", 512) + std::string (20, '\0')));
      }
    const auto from = std::chrono::steady_clock::now ();
    bool timed_out = false;
    std::string first = take (fd, 4, timed_out), frame;
    bool framed = false;
    if (first.size () == 4 && wire::get_le32 (first, 0) == wire::PROTO_MAGIC)
      {
	frame = take (fd, 8, timed_out);
	framed = true;
	if (frame.size () == 8 && wire::get_le32 (frame, 0) == wire::OP_DIRECT_ACCEPT && wire::get_le32 (frame, 4) == 0)
	  {
	    first = take (fd, 4, timed_out);	// the server took the connection: its session answers next
	    framed = first.size () == 4 && wire::get_le32 (first, 0) == wire::PROTO_MAGIC;
	    frame = framed ? take (fd, 8, timed_out) : std::string ();
	  }
      }
    const double seconds = std::chrono::duration<double> (std::chrono::steady_clock::now () - from).count ();
    const std::string when = seconds < 2 ? "fast" : (seconds >= 3 && seconds <= 9) ? "limit" : "slow";
    if (timed_out && first.size () < 4)
      {
	return "NOTHING for 20 s";
      }
    if (first.size () < 4)
      {
	return "EOF " + when;
      }
    if (framed)
      {
	const uint32_t length = frame.size () == 8 ? wire::get_le32 (frame, 4) : 0;
	const std::string value = length == 4 ? take (fd, 4, timed_out) : std::string ();
	return "FRAME op " + std::to_string (frame.size () == 8 ? wire::get_le32 (frame, 0) : 0) + " value "
	       + (value.size () == 4 ? std::to_string ((int32_t) wire::get_le32 (value, 0)) : "None") + " " + when;
      }
    const int length = (int) wire::get_be32 (first, 0);
    const std::string rest = take (fd, 12, timed_out);	// cas_info, then an error frame's indicator and code
    if (length == 32 && rest.size () >= 4 && (int) wire::get_be32 (rest, 0) == 2)
      {
	return "MASTER_REJECT " + when;
      }
    if (r.mode == "utility" && length == 36)
      {
	// the session is up: a utility request, and what its reply says
	take (fd, 28, timed_out);
	const auto arg_int = [] (int v) { return be32 (4) + be32 (v); };
	const auto arg_str = [] (const std::string &text) { return be32 ((int) text.size () + 1) + text + std::string (1, '\0'); };
	std::string request = std::string (1, (char) wire::CAS_FC_CSQL_REQUEST) + arg_int (7) + arg_str (r.utility);
	for (int i = 0; i < 8; i++)
	  {
	    request += arg_int (0);
	  }
	request += arg_str ("") + arg_str ("") + arg_str ("");
	say (be32 ((int) request.size ()) + std::string (4, '\0') + request);
	const std::string size = take (fd, 4, timed_out);
	const std::string reply = size.size () == 4 ? take (fd, 4 + wire::get_be32 (size, 0), timed_out) : std::string ();
	return std::string ("UTILITY ") + (reply.find ("another host") != std::string::npos ? "refused: not from another host"
					   : reply.find ("Lock Table") != std::string::npos ? "ran"
					   : reply.find ("DBA") != std::string::npos ? "refused: DBA only"
					   : "other: " + std::to_string (reply.size ()) + " bytes " + printable (reply));
      }
    const int code = rest.size () == 12 && length != 36 ? (int) wire::get_be32 (rest, 8) : 0;
    return "REPLY " + (length == 36 ? std::string ("session") : "error " + std::to_string (code)) + " " + when;
  }

  // The conversation from a child process inside the far namespace (another host) or the near one (the server's
  // own address).
  std::string raw (bool from_another_host, const raw_request &request)
  {
    int said[2];
    if (pipe (said) != 0)
      {
	return "pipe failed";
      }
    fflush (nullptr);
    const pid_t child = fork ();
    if (child == 0)
      {
	close (said[0]);
	alarm (40);
	const std::string text = remote::enter_namespace_of (from_another_host ? remote::far_holder : remote::near_holder)
				 ? converse (request) : std::string ("cannot enter the namespace: ") + strerror (errno);
	(void) !write (said[1], text.data (), text.size ());
	_exit (0);
      }
    close (said[1]);
    std::string text;
    char buffer[1024];
    for (ssize_t n; (n = read (said[0], buffer, sizeof (buffer))) > 0;)
      {
	text.append (buffer, (size_t) n);
      }
    close (said[0]);
    waitpid (child, nullptr, 0);
    return text;
  }

  raw_request request (const std::string &mode, int client_type = 7, const std::string &user = "dba", const std::string &password = "",
		       int mark = 0, const std::string &utility = "lockdb")
  {
    raw_request r;
    r.mode = mode;
    r.client_type = client_type;
    r.user = user;
    r.password = password;
    r.mark = mark;
    r.utility = utility;
    return r;
  }

  void expect_raw (const std::string &name, bool from_another_host, const raw_request &r)
  {
    golden::compare (SUITE, name + ".raw", raw (from_another_host, r) + "\n");
  }
}

// The first frame of a connection cub_master hands over, from another host: nothing, a broker's op, a cancel that
// names no session; a connection of the log copier's client type; a utility request on a session of a user outside
// the DBA group and of DBA; a request whose files the server would open.
TEST_F (FoldRemoteAdmission, FirstFrameFromAnotherHost)
{
  expect_raw ("raw-far-silent", true, request ("silent"));
  expect_raw ("raw-far-hello", true, request ("hello"));
  expect_raw ("raw-far-badcancel", true, request ("badcancel"));
  expect_raw ("raw-far-nosidcancel", true, request ("nosidcancel"));
  expect_raw ("raw-far-copier", true, request ("connect", 9));
  expect_raw ("raw-lan-copier", false, request ("connect", 9));
  expect_raw ("raw-far-util-public", true, request ("utility", 7, "public"));
  expect_raw ("raw-far-util-dba", true, request ("utility", 7, "dba"));
  expect_raw ("raw-far-util-unloaddb", true, request ("utility", 7, "dba", "", 0, "unloaddb"));
  expect_raw ("raw-far-util-loaddb", true, request ("utility", 7, "dba", "", 0, "loaddb"));
  here ("alive-after-raw", {"csql", "-u", "dba", "-c", "SELECT a FROM r682t", R ().db});
}

// The mark "DBA on the word of my OS user" with a DBA password set is taken from the server's own address only.
TEST_F (FoldRemoteAdmission, WordOfOsUserIsTakenFromOwnAddressOnly)
{
  sql ("ALTER USER dba PASSWORD 'r682pw'");
  expect_raw ("raw-pw-far-trust", true, request ("connect", 7, "dba", "", 2));
  expect_raw ("raw-pw-lan-trust", false, request ("connect", 7, "dba", "", 2));
  expect_raw ("raw-pw-far-password", true, request ("connect", 7, "dba", "r682pw", 0));
  expect_raw ("raw-pw-far-user", true, request ("connect", 7, "public", "", 0));
  sql ("ALTER USER dba PASSWORD ''", "r682pw");
}

int
main (int argc, char **argv)
{
  if (!remote::two_hosts ())
    {
      fprintf (stderr, "the two network namespaces could not be made\n");
      return 1;
    }
  server_environment::instance ().wrap = remote::near_prefix ();
  return fold_test::run_all (argc, argv, new server_environment ("fradm"));
}
