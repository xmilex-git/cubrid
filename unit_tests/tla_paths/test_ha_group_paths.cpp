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
 * test_ha_group_paths.cpp - the server's side of the HA thread groups, driven along the paths of the U3 specs
 *
 * The specs (tooling repository docs/tla/CBRD-27430-U3) and their refinement maps (MAP.md) describe what the server
 * does for the log receivers and log appliers it runs as thread groups. A path file is a TLC counterexample of one
 * cfg; the module its cfg names picks the driver:
 *   CopyLogFd: a receiver's copy log is opened and closed on a thread of its own (the receiver's mount, format and
 *      dismount, with the thread's volumes kept out of the volume cache), and the server looks its own active log up
 *      by volume number (fileio_get_volume_descriptor, and the walk of the system volume list);
 *   ApplyOwner: the appliers of two peers take and clear the owner record of the database
 *      (fileio_lock_la_dbname, fileio_unlock_la_dbname), each on an actor parked at the step sites of the record's
 *      section.
 * The server is booted in-process on a database of the test's own. After every step the code's state is compared
 * with the model's; a witness path, or a recorded run's path, must be followed state by state, and a mutant path or a
 * reject path must be left by the code before its end (the same test fails on a build with the defect planted).
 */

#include "model_path.hpp"

#include "boot_sr.h"
#include "environment_variable.h"
#include "critical_section.h"
#include "error_manager.h"
#include "file_io.h"
#include "log_storage.hpp"
#include "log_volids.hpp"
#include "message_catalog.h"
#include "system_parameter.h"
#include "thread_entry.hpp"
#include "thread_manager.hpp"
#include "tz_support.h"

#include "gtest/gtest.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstring>
#include <fstream>
#include <memory>
#include <set>
#include <sstream>
#include <vector>

// file_io.c, under CUBRID_UNIT_TEST_ENABLED
extern bool bridge_fileio_la_dbname_mutex_held (void);
extern int bridge_fileio_system_volume_descriptors (VOLID vol_id, int *vdes, int max);

namespace
{
  std::string g_path_file;
  THREAD_ENTRY *g_boot_thread = nullptr;

  const char *database ()
  {
    const char *name = getenv ("HA_PATHS_DB");
    return name != nullptr ? name : "hapathsdb";
  }

  std::string scratch_dir ()
  {
    const char *databases = getenv ("CUBRID_DATABASES");
    return std::string (databases != nullptr ? databases : ".") + "/" + database () + "_paths";
  }

  // the boot of cub_server (net_server_start) without its network layer, as unit_tests/oos boots its server
  void boot ()
  {
    ASSERT_EQ (er_init (NULL, ER_NEVER_EXIT), NO_ERROR);
    cubthread::initialize (g_boot_thread);
    ASSERT_NE (g_boot_thread, nullptr);
    ASSERT_EQ (msgcat_init (), NO_ERROR);
    ASSERT_EQ (tz_load (), NO_ERROR);
    (void) sysprm_load_and_init (database (), NULL, SYSPRM_LOAD_ALL);
    ASSERT_EQ (sync_initialize_sync_stats (), NO_ERROR);
    ASSERT_EQ (csect_initialize_static_critical_sections (), NO_ERROR);
    CHECK_ARGS check_args = { true, true };
    ASSERT_EQ (boot_restart_server (g_boot_thread, false, database (), false, &check_args, NULL, true), NO_ERROR);
    // an error of a driven thread dumps its call stack through addr2line, which takes seconds on a loaded host
    prm_set_bool_value (PRM_ID_CALL_STACK_DUMP_ON_ERROR, false);
    prm_set_integer_list_value (PRM_ID_CALL_STACK_DUMP_ACTIVATION, NULL);
  }

  // an actor that runs engine code: its thread has a thread entry of the server, as a worker's has
  std::unique_ptr<model_path::actor> server_actor (const std::string &name)
  {
    std::unique_ptr<model_path::actor> a (new model_path::actor (name));
    a->post ([] {
      THREAD_ENTRY *e = cubthread::get_manager ()->claim_entry ();
      e->register_id ();
      e->type = TT_SERVER;
      e->tran_index = NULL_TRAN_INDEX;
      e->m_status = cubthread::entry::status::TS_RUN;
      e->shutdown = false;
      e->get_error_context ().register_thread_local ();
    });
    return a;
  }

  // the module of a cfg: "ApplyOwnerTrace.witness-trace-basic-n1" -> "ApplyOwner"
  std::string module_of (const std::string &cfg)
  {
    std::string m = cfg.substr (0, cfg.find ('.'));
    if (m.size () > 5 && m.compare (m.size () - 5, 5, "Trace") == 0)
      {
	m.resize (m.size () - 5);
      }
    return m;
  }

  bool is_reject (const model_path::path &p)
  {
    return p.expect.compare (0, 6, "reject") == 0;
  }

  // what every driver does: take the path's steps one by one and compare the states
  class driver
  {
    public:
      explicit driver (const model_path::path &p) : m_path (p) {}
      virtual ~driver () = default;

      // returns the index of the first step the code did not follow, or steps.size ()
      std::size_t follow (std::string &why)
      {
	// a reject path keeps the states of the run it dropped an event from: only whether the code can take the
	// remaining steps counts
	const bool states = !is_reject (m_path);
	const bool trace = getenv ("MODEL_PATH_TRACE") != NULL;
	std::size_t i;
	if (!ready (why))
	  {
	    return 0;
	  }
	for (i = 1; i < m_path.steps.size (); i++)
	  {
	    if (trace)
	      {
		std::cerr << "step " << m_path.steps[i].n << " " << m_path.steps[i].action << " " << m_path.steps[i].who ()
			  << std::endl;
	      }
	    if (!take (i, why) || (states && !compare (m_path.steps[i].state, why)))
	      {
		return i;
	      }
	  }
	return i;
      }

      virtual bool invariants_hold (std::string &why)
      {
	return true;
      }

    protected:
      virtual bool ready (std::string &why)
      {
	return true;
      }
      virtual bool take (std::size_t i, std::string &why) = 0;
      virtual std::map<std::string, std::string> code_state () = 0;

      bool compare (const std::map<std::string, std::string> &model, std::string &why)
      {
	for (const auto &kv : code_state ())
	  {
	    auto it = model.find (kv.first);
	    if (it != model.end () && it->second != kv.second)
	      {
		why = " " + kv.first + " is " + kv.second + " in the code, " + it->second + " in the model";
		return false;
	      }
	  }
	return true;
      }

      // the names of a set-valued constant: {"p1", "p2"} -> p1, p2
      std::vector<std::string> names (const std::string &constant) const
      {
	std::vector<std::string> out;
	std::string v = m_path.constant (constant);
	for (const std::string &item : model_path::split (v.substr (1, v.size () - 2), ','))
	  {
	    std::string s = item;
	    s.erase (0, s.find_first_not_of (" \""));
	    s.erase (s.find_last_not_of (" \"") + 1);
	    out.push_back (s);
	  }
	return out;
      }

      static std::string joined (const std::set<std::string> &s)
      {
	std::string out;
	for (const std::string &e : s)
	  {
	    out += (out.empty () ? "" : ",") + e;
	  }
	return out;
      }

      const model_path::path &m_path;
  };

  // CopyLogFd: the copy logs of receivers against the server's lookup of its own active log
  class copy_log_fd_driver : public driver
  {
    public:
      explicit copy_log_fd_driver (const model_path::path &p) : driver (p)
      {
	(void) mkdir (scratch_dir ().c_str (), 0755);
	m_own = fileio_get_volume_descriptor (LOG_DBLOG_ACTIVE_VOLID);
      }

      ~copy_log_fd_driver ()
      {
	for (auto &kv : m_vdes)
	  {
	    if (kv.second != NULL_VOLDES)
	      {
		const int vdes = kv.second;
		m_actors[kv.first]->post ([vdes] { fileio_dismount (NULL, vdes); });
	      }
	  }
	m_actors.clear ();
	for (const auto &kv : m_vdes)
	  {
	    (void) unlink (label (kv.first).c_str ());
	  }
      }

    protected:
      bool ready (std::string &why) override
      {
	if (m_own == NULL_VOLDES)
	  {
	    why = " the server has no active log in its volume cache";
	    return false;
	  }
	return true;
      }

      std::string label (const std::string &peer) const
      {
	return scratch_dir () + "/" + peer + "_lgat";
      }

      bool take (std::size_t i, std::string &why) override
      {
	const model_path::step &s = m_path.steps[i];
	// the peer whose receiver opened or closed: the one that entered or left `open` (a trace's step that changes
	// nothing names it in its keys)
	std::string peer = s.who ();
	const std::vector<std::string> before = model_path::split (m_path.steps[i - 1].state.at ("open"), ','),
				       after = model_path::split (s.state.at ("open"), ',');
	for (const std::string &e : before.size () < after.size () ? after : before)
	  {
	    const std::vector<std::string> &other = before.size () < after.size () ? before : after;
	    if (std::find (other.begin (), other.end (), e) == other.end ())
	      {
		peer = e;
	      }
	  }
	if (s.action == "ReceiverOpen")
	  {
	    if (m_vdes.count (peer) != 0 && m_vdes[peer] != NULL_VOLDES)
	      {
		return true;	// a number opened again that the trace did not close: the model's no-op
	      }
	    if (m_actors.count (peer) == 0)
	      {
		m_actors[peer] = server_actor ("recv." + peer);
		m_actors[peer]->post ([] { fileio_set_thread_keeps_own_volumes (true); });
	      }
	    const std::string name = label (peer);
	    int *vdes = &m_vdes[peer];
	    // logwr_initialize: a copy log that is there is mounted, one that is not is formatted
	    m_actors[peer]->post ([name, vdes] {
	      *vdes = fileio_is_volume_exist (name.c_str ())
		      ? fileio_mount (NULL, database (), name.c_str (), LOG_DBLOG_ACTIVE_VOLID, true, false)
		      : fileio_format (NULL, database (), name.c_str (), LOG_DBLOG_ACTIVE_VOLID, 2, false, true, false,
				       LOG_PAGESIZE, 0, false);
	    });
	    if (m_vdes[peer] == NULL_VOLDES)
	      {
		why = " the receiver " + peer + " could not open its copy log";
		return false;
	      }
	    return true;
	  }
	if (s.action == "ReceiverClose")
	  {
	    if (m_vdes.count (peer) == 0 || m_vdes[peer] == NULL_VOLDES)
	      {
		return true;
	      }
	    const int vdes = m_vdes[peer];
	    m_actors[peer]->post ([vdes] { fileio_dismount (NULL, vdes); });
	    m_vdes[peer] = NULL_VOLDES;
	    return true;
	  }
	if (s.action == "ServerLookup")
	  {
	    // the lookup by number, and the walk of the list that fileio_synchronize_all and the label lookups do
	    int found[16];
	    const int n = bridge_fileio_system_volume_descriptors (LOG_DBLOG_ACTIVE_VOLID, found, 16);
	    m_wrong = m_wrong || fileio_get_volume_descriptor (LOG_DBLOG_ACTIVE_VOLID) != m_own;
	    for (int k = 0; k < n && k < 16; k++)
	      {
		m_wrong = m_wrong || found[k] != m_own;
	      }
	    return true;
	  }
	why = " no driver step for action " + s.action;
	return false;
      }

      std::map<std::string, std::string> code_state () override
      {
	std::set<std::string> open, cached = { "own" };
	for (const auto &kv : m_vdes)
	  {
	    if (kv.second != NULL_VOLDES)
	      {
		open.insert (kv.first);
		if (fileio_get_volume_label_by_fd (kv.second, PEEK) != NULL)
		  {
		    cached.insert (kv.first);
		  }
	      }
	  }
	return { { "open", joined (open) }, { "cached", joined (cached) }, { "wrong", m_wrong ? "TRUE" : "FALSE" } };
      }

    public:
      bool invariants_hold (std::string &why) override
      {
	if (m_wrong)
	  {
	    why = "the server's lookup of its active log met a copy log (OwnLogOnly)";
	    return false;
	  }
	return true;
      }

    private:
      int m_own = NULL_VOLDES;
      bool m_wrong = false;
      std::map<std::string, std::unique_ptr<model_path::actor>> m_actors;
      std::map<std::string, int> m_vdes;
  };

  // ApplyOwner: the owner record of the database and the appliers of the peers
  class apply_owner_driver : public driver
  {
    public:
      explicit apply_owner_driver (const model_path::path &p) : driver (p)
      {
	char dir[PATH_MAX];
	envvar_vardir_file (dir, sizeof (dir), "APPLYLOGDB");
	(void) mkdir (dir, 0777);
	m_record = std::string (dir) + "/" + m_db;
	(void) unlink (m_record.c_str ());
      }

      ~apply_owner_driver ()
      {
	model_path::scheduler::instance ().uninstall ();
	for (auto &kv : m_actors)
	  {
	    int *vdes = &m_vdes[kv.first];
	    char *db = m_db;
	    kv.second->post ([vdes, db] {
	      if (*vdes != NULL_VOLDES)
		{
		  (void) fileio_unlock_la_dbname (vdes, db, false);
		}
	    });
	  }
	m_actors.clear ();
	(void) unlink (m_record.c_str ());
      }

    protected:
      static constexpr const char *ENTERED = "laowner.lock.entered";
      static constexpr const char *CHECKED = "laowner.lock.checked";
      static constexpr const char *UNLOCK_ENTERED = "laowner.unlock.entered";
      static constexpr const char *CLEARED = "laowner.unlock.cleared";

      // a peer's copy-log path: what its record names
      std::string log_path (const std::string &peer) const
      {
	return scratch_dir () + "/" + peer;
      }

      model_path::actor &applier (const std::string &peer)
      {
	if (m_actors.count (peer) == 0)
	  {
	    m_actors[peer] = server_actor ("app." + peer);
	    m_vdes[peer] = NULL_VOLDES;
	  }
	return *m_actors[peer];
      }

      bool at (const std::string &peer, const char *site, const char *what, std::string &why)
      {
	if (m_site[peer] != site)
	  {
	    why = " the applier of " + peer + " is at " + (m_site[peer].empty () ? "no site" : m_site[peer]) + ", not at "
		  + site + " to " + what;
	    return false;
	  }
	return true;
      }

      void advance (const std::string &peer)
      {
	m_site[peer] = model_path::scheduler::instance ().advance ("app." + peer);
      }

      bool take (std::size_t i, std::string &why) override
      {
	const model_path::step &s = m_path.steps[i];
	// the applier whose pc the step changed; a recorded unlock names no peer ("owner"): it is the one that holds
	std::string peer = !s.keys.empty () ? s.keys[0] : s.actor;
	if (peer == "owner" || peer == "-")
	  {
	    for (const auto &kv : m_vdes)
	      {
		peer = kv.second != NULL_VOLDES ? kv.first : peer;
	      }
	  }
	if (s.keys.empty () && (s.action == "UnlockEnter" || s.action == "UnlockRelease"))
	  {
	    // a recorded unlock that keeps the record: the applier lets the database go at its end (la_shutdown),
	    // which the model takes as the AppEnd that follows
	    if (s.action == "UnlockEnter")
	      {
		int *vdes = &m_vdes[peer];
		char *db = m_db;
		m_site[peer] = applier (peer).post ([vdes, db] { (void) fileio_unlock_la_dbname (vdes, db, false); });
		m_ending.insert (peer);
		return at (peer, UNLOCK_ENTERED, "let the database go at its end", why);
	      }
	    if (!at (peer, UNLOCK_ENTERED, "release the database at its end", why))
	      {
		return false;
	      }
	    advance (peer);
	    return at (peer, model_path::scheduler::IDLE, "have let the database go", why);
	  }
	if (s.action == "Start" || s.action == "AppStart")
	  {
	    (void) applier (peer);
	    m_on.insert (peer);
	    m_site[peer] = model_path::scheduler::IDLE;
	    return true;
	  }
	if (s.action == "LockEnter")
	  {
	    int *vdes = &m_vdes[peer];
	    char *db = m_db;
	    const std::string path = log_path (peer);
	    m_site[peer] = applier (peer).post ([vdes, db, path] {
	      (void) fileio_lock_la_dbname (vdes, db, (char *) path.c_str ());
	    });
	    return at (peer, ENTERED, "have entered the record's section", why);
	  }
	if (s.action == "LockCheck")
	  {
	    if (!at (peer, ENTERED, "read the record", why))
	      {
		return false;
	      }
	    advance (peer);	// refused: the call returned, the applier sleeps and tries again
	    return m_site[peer] == CHECKED || m_site[peer] == model_path::scheduler::IDLE;
	  }
	if (s.action == "LockWrite")
	  {
	    if (!at (peer, CHECKED, "write the record", why))
	      {
		return false;
	      }
	    advance (peer);
	    return at (peer, model_path::scheduler::IDLE, "have written the record", why);
	  }
	if (s.action == "UnlockEnter")
	  {
	    int *vdes = &m_vdes[peer];
	    char *db = m_db;
	    m_site[peer] = applier (peer).post ([vdes, db] { (void) fileio_unlock_la_dbname (vdes, db, true); });
	    return at (peer, UNLOCK_ENTERED, "have entered the record's section to clear it", why);
	  }
	if (s.action == "UnlockClear")
	  {
	    if (!at (peer, UNLOCK_ENTERED, "clear the record", why))
	      {
		return false;
	      }
	    advance (peer);
	    return at (peer, CLEARED, "have cleared the record", why);
	  }
	if (s.action == "UnlockRelease")
	  {
	    if (!at (peer, CLEARED, "release the database", why))
	      {
		return false;
	      }
	    advance (peer);
	    return at (peer, model_path::scheduler::IDLE, "have released the database", why);
	  }
	if (s.action == "GroupEnd" || s.action == "AppEnd")
	  {
	    // the applier's end (la_shutdown): a holder lets the database go and leaves the record
	    if (m_vdes[peer] != NULL_VOLDES)
	      {
		int *vdes = &m_vdes[peer];
		char *db = m_db;
		m_site[peer] = applier (peer).post ([vdes, db] { (void) fileio_unlock_la_dbname (vdes, db, false); });
		if (!at (peer, UNLOCK_ENTERED, "let the database go at its end", why))
		  {
		    return false;
		  }
		advance (peer);
		if (!at (peer, model_path::scheduler::IDLE, "have ended", why))
		  {
		    return false;
		  }
	      }
	    m_on.erase (peer);
	    m_ending.erase (peer);
	    return true;
	  }
	if (s.action == "EnvRecord" || s.action == "EnvClear")
	  {
	    // the record another node's applier left in the file, and its removal by the run's script
	    std::ofstream out (m_record, std::ios::trunc);
	    if (s.action == "EnvRecord")
	      {
		out << "1 " << m_db << " " << log_path (s.state.count ("rec") ? s.state.at ("rec") : "") ;
	      }
	    return true;
	  }
	if (s.action == "Hidden" || s.action == "ServerCrash")
	  {
	    // the server dies: its appliers are gone, the record is what the file holds
	    for (auto &kv : m_vdes)
	      {
		if (kv.second != NULL_VOLDES && m_site[kv.first] == model_path::scheduler::IDLE)
		  {
		    fileio_close (kv.second);
		    kv.second = NULL_VOLDES;
		  }
		else if (kv.second != NULL_VOLDES || m_site[kv.first] != model_path::scheduler::IDLE)
		  {
		    why = " the applier of " + kv.first + " is inside the record's section when the server dies";
		    return false;
		  }
	      }
	    m_on.clear ();
	    return true;
	  }
	why = " no driver step for action " + s.action;
	return false;
      }

      // the record in the file: the peer whose copy-log path it names, or none
      std::string record () const
      {
	std::ifstream in (m_record);
	int pid;
	std::string db, path;
	if (!(in >> pid >> db >> path))
	  {
	    return "none";
	  }
	const std::string prefix = scratch_dir () + "/";
	return path.compare (0, prefix.size (), prefix) == 0 ? path.substr (prefix.size ()) : "other";
      }

      std::map<std::string, std::string> code_state () override
      {
	std::map<std::string, std::string> code;
	std::string mtx = "free";
	code["rec"] = record ();
	for (const auto &kv : m_site)
	  {
	    const std::string &site = kv.second, &peer = kv.first;
	    std::string pc = m_ending.count (peer) ? "hold" : site == ENTERED ? "check" : site == CHECKED ? "write" : site == UNLOCK_ENTERED ? "clear"
			     : site == CLEARED ? "release" : m_vdes[peer] != NULL_VOLDES || m_ending.count (peer) ? "hold"
			     : m_on.count (peer) ? "idle" : "off";
	    code["pc." + peer] = pc;
	    if (pc == "check" || pc == "write" || pc == "clear" || pc == "release")
	      {
		mtx = bridge_fileio_la_dbname_mutex_held () ? peer : "free";
	      }
	  }
	code["mtx"] = mtx;
	return code;
      }

    public:
      bool invariants_hold (std::string &why) override
      {
	int holders = 0;
	for (const auto &kv : m_vdes)
	  {
	    holders += kv.second != NULL_VOLDES ? 1 : 0;
	  }
	if (holders > 1)
	  {
	    why = "two appliers hold the database (OneHolder)";
	    return false;
	  }
	return true;
      }

    private:
      char m_db[DB_MAX_IDENTIFIER_LENGTH] = "hapaths_owner";
      std::string m_record;
      std::map<std::string, std::unique_ptr<model_path::actor>> m_actors;
      std::map<std::string, int> m_vdes;
      std::map<std::string, std::string> m_site;
      std::set<std::string> m_on;
      std::set<std::string> m_ending;	// let the database go at its end, before the AppEnd of the run
  };

  std::unique_ptr<driver> make_driver (const model_path::path &p)
  {
    const std::string m = module_of (p.cfg);
    if (m == "CopyLogFd")
      {
	return std::unique_ptr<driver> (new copy_log_fd_driver (p));
      }
    if (m == "ApplyOwner")
      {
	return std::unique_ptr<driver> (new apply_owner_driver (p));
      }
    return nullptr;
  }
}

TEST (HaGroupPath, Follow)
{
  model_path::path p = model_path::load (g_path_file);
  ASSERT_FALSE (p.steps.empty ()) << g_path_file;
  ASSERT_NO_FATAL_FAILURE (boot ());
  model_path::scheduler::instance ().install ({ "laowner." });

  std::string why;
  std::size_t followed = 0;
  bool holds = true;
  {
    std::unique_ptr<driver> d = make_driver (p);
    ASSERT_NE (d, nullptr) << "no driver for " << p.cfg;
    followed = d->follow (why);
    std::string inv;
    holds = d->invariants_hold (inv);
    if (!holds)
      {
	why += " | invariant: " + inv;
      }
  }
  model_path::scheduler::instance ().uninstall ();
  (void) xboot_shutdown_server (g_boot_thread, ER_THREAD_FINAL);

  if (p.is_mutant () || is_reject (p))
    {
      // the defect's path must be left before its last state, with the invariants kept where the code left it
      EXPECT_LT (followed, p.steps.size ()) << p.cfg << ": the code followed the mutant path to the end";
      EXPECT_TRUE (holds) << p.cfg << " at step " << followed << ":" << why;
      if (followed < p.steps.size ())
	{
	  std::cout << p.cfg << ": the code left the path at step " << p.steps[followed].n << " ("
		    << p.steps[followed].action << "):" << why << std::endl;
	}
    }
  else
    {
      EXPECT_EQ (followed, p.steps.size ()) << p.cfg << ": diverged at step "
					    << (followed < p.steps.size () ? p.steps[followed].n : 0) << " ("
					    << (followed < p.steps.size () ? p.steps[followed].action : "") << "):" << why;
      EXPECT_TRUE (holds) << p.cfg << ":" << why;
    }
}

int
main (int argc, char **argv)
{
  ::testing::InitGoogleTest (&argc, argv);
  if (argc != 2)
    {
      std::cerr << "usage: test_ha_group_paths <path file>" << std::endl;
      return 2;
    }
  g_path_file = argv[1];
  return RUN_ALL_TESTS ();
}
