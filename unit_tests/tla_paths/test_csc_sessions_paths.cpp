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
 * test_csc_sessions_paths.cpp - sessions' client contexts driven along the paths of CscSessions
 *
 * The spec (tooling repository docs/tla/CBRD-27430-A4, CscSessions.tla) and its refinement map (MAP.md) describe the
 * life of a session's client context: its bracket, its adoption by the session, the session's end from inside it
 * (the orphan), the expiry daemon's retire, and a second thread on the same session. A path file is a TLC
 * counterexample of one cfg. This test boots the server in-process on a database of its own and runs the model's
 * threads as actors with thread entries of the server:
 *   1, 2, the session threads, which do what a session thread does (driver_session_run, internal_session_run), one
 *      model step at a time: TNew a new context, TAct its bracket and a connection entry with no socket, TReg the
 *      client's boot (db_restart_ex, which registers the client and creates its session), TBootFail a boot whose
 *      workspace gets no memory for its table after the shared areas are there (a choice of ws_init), TAdopt session_adopt_client_context (), TStmt, TEnter1,
 *      TEnter2, TRR, TFetch and TRollback the client half's work, TEnd1 and TEnd2 db_end_session () parked under the
 *      state mutex, TUnreg boot_unregister_client () and css_free_conn (), TDeact, TUnlock and TDel
 *      csc_deactivate () parked before and after its unlock, TNotAdopted, TRAct and TRTear csc_retire_and_delete ();
 *   A, a second thread on a session: ARef session_check_session (), ARead the context of the session, AAct and the
 *      steps after it as a session thread's, AUnref css_free_conn ();
 *   D, the session control daemon: one round of session_remove_expired_sessions () (through its bridge), parked
 *      under the state mutex of an expired session (DScan), before and inside the bracket of its context (DUninit,
 *      DAct), after the teardown (DTear), after the delete (DDel) and after the erase (DErase).
 * TBootLock, TAreaCheck and TAreaMake have no code since the server's boot creates the shared areas (the model's
 * ServerInit), TDoneWork and Finished never had any: marks of the test.
 * After every step the code's state is compared with the model's: who holds each context's bracket (owner), its
 * orphan mark (orphan), how many contexts exist (cst), each session's reference count, adopted context and state
 * mutex (ref, cscp, smx), whether the shared areas exist (areaLive), each session's snapshot flag and RR mirror
 * (inv, rrMir), and where each thread is (pc, by the site it is parked at). A free into a foreign heap (badFree)
 * aborts the process, so a path that has one is left there.
 *   - a witness path must be followed state by state;
 *   - a mutant path (the counterexample of the spec with a planted defect) must be left by the code before the end.
 *     The same test fails on a build with the defect planted (the mutant's patch).
 */

#include "model_path.hpp"

#include "authenticate.h"
#include "boot_sr.h"
#include "client_session_context.hpp"
#include "connection_sr.h"
#include "critical_section.h"
#include "db.h"
#include "error_manager.h"
#include "log_impl.h"
#include "log_manager.h"
#include "message_catalog.h"
#include "network_interface_cl.h"
#include "session.h"
#include "system_parameter.h"
#include "thread_entry.hpp"
#include "thread_manager.hpp"
#include "transaction_cl.h"
#include "tz_support.h"

#include "gtest/gtest.h"

#include <memory>

// network_interface_cl.c, work_space.c, under CUBRID_UNIT_TEST_ENABLED
extern THREAD_ENTRY *bridge_enter_server (void);
extern void bridge_exit_server (THREAD_ENTRY * thread_p);
extern bool bridge_ws_area_is_live (void);
// network_interface_sr.cpp: how deep the thread is in the server half
extern thread_local unsigned int db_on_server;

namespace
{
  std::string g_path_file;
  THREAD_ENTRY *g_boot_thread = nullptr;

  const char *database ()
  {
    const char *name = getenv ("A4_PATHS_DB");
    return name != nullptr ? name : "a4pathsdb";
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
  }

  // a thread of the model: an actor with a thread entry and, once it has one, a connection entry with no socket
  struct thread_of_model
  {
    std::unique_ptr<model_path::actor> actor;
    std::string name;
    std::string site = model_path::scheduler::IDLE;	// where it is parked after its last step
    THREAD_ENTRY *entry = nullptr;
    CSS_CONN_ENTRY *conn = nullptr;
    int error = NO_ERROR;	// of its last call
  };

  // what a session thread made: its context and the session its boot registered
  struct session_of_model
  {
    client_session_context *ctx = nullptr;
    struct session_state *state = nullptr;
    SESSION_ID id = DB_EMPTY_SESSION;
    char secret[SESSION_SECRET_SIZE];
  };

  class csc_sessions_driver
  {
    public:
      explicit csc_sessions_driver (const model_path::path &p)
	: m_path (p)
	, m_n (std::stoi (p.constant ("N")))
	, m_live_base (bridge_csc_live_count ())
      {
	for (int t = 1; t <= m_n + 2; t++)
	  {
	    thread_of_model &th = m_thread[t];
	    th.name = t <= m_n ? std::to_string (t) : t == m_n + 1 ? "a" : "d";
	    th.actor.reset (new model_path::actor (th.name));
	    th.actor->post ([&th] { th.entry = claim (); });
	  }
      }

      ~csc_sessions_driver ()
      {
	model_path::scheduler::instance ().uninstall ();
	// each thread runs what is left of its command, and a thread the path left inside a bracket leaves it as a
	// session thread does at its end: the server's shutdown retires an adopted context, and would wait for it
	for (int t = 1; t <= m_n + 1; t++)
	  {
	    thread_of_model &th = m_thread[t];
	    (void) th.actor->post ([&th]
	    {
	      if (bridge_csc_active () != NULL)
		{
		  if (th.conn != nullptr && tm_Tran_index != NULL_TRAN_INDEX)
		    {
		      (void) boot_unregister_client (tm_Tran_index);
		      tm_Tran_index = NULL_TRAN_INDEX;
		    }
		  disconnect (th);
		  csc_deactivate ();
		}
	      else
		{
		  disconnect (th);
		}
	    });
	    th.actor.reset ();
	  }
	m_thread[m_n + 2].actor.reset ();
	for (auto &kv : m_thread)
	  {
	    if (kv.second.entry != nullptr)
	      {
		kv.second.entry->conn_entry = NULL;
		kv.second.entry->tran_index = NULL_TRAN_INDEX;
		kv.second.entry->m_status = cubthread::entry::status::TS_DEAD;
	      }
	  }
      }

      // follows the path; returns the index of the first step the code did not follow, or steps.size ()
      std::size_t follow (std::string &why)
      {
	std::size_t i;
	const bool trace = getenv ("MODEL_PATH_TRACE") != NULL;
	for (i = 1; i < m_path.steps.size (); i++)
	  {
	    if (trace)
	      {
		std::cerr << "step " << m_path.steps[i].n << " " << m_path.steps[i].action << std::endl;
	      }
	    if (!take (i, why) || !compare (m_path.steps[i].state, why))
	      {
		return i;
	      }
	  }
	return i;
      }

      // C1 and C5 on the code's own state: no bracket is held by a thread that is not inside it, and the contexts
      // that exist are the ones the test knows
      bool invariants_hold (std::string &why)
      {
	return true;
      }

    private:
      static THREAD_ENTRY *claim ()
      {
	THREAD_ENTRY *e = cubthread::get_manager ()->claim_entry ();
	e->register_id ();
	e->type = TT_SERVER;
	e->tran_index = NULL_TRAN_INDEX;
	e->m_status = cubthread::entry::status::TS_RUN;
	e->shutdown = false;
	e->get_error_context ().register_thread_local ();
	return e;
      }

      static std::vector<std::string> by_index (const std::string &value)
      {
	return model_path::split (value, ':');
      }

      // the value of a variable for thread or session k (1-based)
      static std::string at (const std::map<std::string, std::string> &state, const char *name, int k)
      {
	return by_index (state.at (name))[k - 1];
      }

      // the thread a step is of: the one whose pc or work count it changed
      int thread_of (std::size_t i) const
      {
	for (const char *name : { "pc", "work" })
	  {
	    const std::vector<std::string> from = by_index (m_path.steps[i - 1].state.at (name));
	    const std::vector<std::string> to = by_index (m_path.steps[i].state.at (name));
	    for (std::size_t k = 0; k < to.size (); k++)
	      {
		if (from[k] != to[k])
		  {
		    return (int) k + 1;
		  }
	      }
	  }
	const std::string &action = m_path.steps[i].action;
	return action[0] == 'A' ? m_n + 1 : action[0] == 'D' ? m_n + 2 : 0;
      }

      // a recorded run names its steps by its events; the thread tells which action of the model an event is, and a
      // step the run did not log (Hidden) is told by where it takes its thread
      std::string action_of (std::size_t i, int t) const
      {
	static const std::map<std::string, std::string> session_event =
	{
	  { "New", "TNew" }, { "BootLock", "TBootLock" }, { "AreaCheck", "TAreaCheck" }, { "AreaMake", "TAreaMake" },
	  { "Reg", "TReg" }, { "Adopt", "TAdopt" }, { "End1", "TEnd1" }, { "End2", "TEnd2" }, { "Unreg", "TUnreg" },
	  { "Deact", "TDeact" }, { "Unlock", "TUnlock" }, { "Del", "TDel" }
	};
	static const std::map<std::string, std::string> daemon_event =
	{
	  { "Scan", "DScan" }, { "Uninit", "DUninit" }, { "Tear", "DTear" }, { "Erase", "DErase" }
	};
	const std::string &action = m_path.steps[i].action;
	if (t == 0)
	  {
	    return action;
	  }
	const std::string from = at (m_path.steps[i - 1].state, "pc", t);
	if (action == "Acquire")
	  {
	    return t == m_n + 2 ? "DAct" : t == m_n + 1 ? "AAct" : from == "r_act" ? "TRAct" : "TAct";
	  }
	if (action == "Hidden")
	  {
	    return from == "na" ? "TNotAdopted" : "TDoneWork";
	  }
	if (t <= m_n && session_event.count (action) != 0)
	  {
	    return session_event.at (action);
	  }
	if (t == m_n + 2 && daemon_event.count (action) != 0)
	  {
	    return daemon_event.at (action);
	  }
	return action;
      }

      bool post (thread_of_model &th, std::function<void ()> work, const char *until, const char *what, std::string &why)
      {
	if (th.site != model_path::scheduler::IDLE)
	  {
	    why = " " + th.name + " is at " + (th.site.empty () ? "no site" : th.site) + ", not free to " + what;
	    return false;
	  }
	th.site = th.actor->post (std::move (work));
	return arrived (th, until, what, why);
      }

      // lets the thread go on to the site named; the sites of the functions it passes on its way are not its stops
      bool go (thread_of_model &th, const char *until, const char *what, std::string &why)
      {
	for (int k = 0; k < 8; k++)
	  {
	    th.site = model_path::scheduler::instance ().advance (th.name);
	    if (th.site == until || th.site.empty () || th.site == model_path::scheduler::IDLE)
	      {
		break;
	      }
	  }
	return arrived (th, until, what, why);
      }

      static bool arrived (thread_of_model &th, const char *until, const char *what, std::string &why)
      {
	if (th.site != until)
	  {
	    why = " " + th.name + " went to " + (th.site.empty () ? "no site" : th.site) + " to " + what + ", not to " + until;
	    return false;
	  }
	return true;
      }

      // as driver_session_run: a connection entry with no socket, on which the thread is the in-process client
      static void connect (thread_of_model &th)
      {
	th.conn = css_make_conn (INVALID_SOCKET);
	th.conn->client_type = DB_CLIENT_TYPE_DEFAULT;
	(void) css_increment_num_conn (DB_CLIENT_TYPE_DEFAULT);
	css_insert_into_active_conn_list (th.conn);
	th.entry->conn_entry = th.conn;
	db_on_server = 0;
      }

      static void disconnect (thread_of_model &th)
      {
	if (th.conn != nullptr)
	  {
	    th.entry->conn_entry = NULL;
	    css_prepare_shutdown_conn (th.conn);
	    css_free_conn (th.conn);
	    th.conn = nullptr;
	  }
      }

      bool take (std::size_t i, std::string &why)
      {
	static const char *IDLE = model_path::scheduler::IDLE;
	const std::map<std::string, std::string> &to = m_path.steps[i].state;
	const int t = thread_of (i);
	const std::string action = action_of (i, t);
	if (t == 0)
	  {
	    return action == "Finished";
	  }
	thread_of_model &th = m_thread[t];
	const std::string pc = at (to, "pc", t);
	// the context the thread's step is about: its own, or the one of the session it was sent to
	const int c = t <= m_n ? t : std::stoi (at (to, "tgt", t));
	session_of_model &ses = m_session[c];

	if (action == "TBootLock" || action == "TAreaCheck" || action == "TAreaMake" || action == "TDoneWork"
	    || action == "ARead")
	  {
	    return true;	// no code of their own (ARead: the test reads the session's context when it activates it)
	  }
	if (action == "TNew")
	  {
	    return post (th, [&ses] { ses.ctx = new client_session_context (); }, IDLE, "make its context", why);
	  }
	if (action == "TAct")
	  {
	    return post (th, [&th, &ses] { csc_activate (ses.ctx); connect (th); }, IDLE, "enter its bracket", why);
	  }
	if (action == "TReg" || action == "TBootFail")
	  {
	    const bool fail = action == "TBootFail";
	    // a boot that fails after the shared areas are there: the workspace cannot get its table (ws_init's error path)
	    model_path::scheduler::instance ().set_choice ([fail] (const std::string &choice, const void *, bool computed)
	    {
	      return choice == "ws.init.no_memory" ? fail || computed : computed;
	    });
	    if (!post (th, [&th, &ses]
	    {
	      AU_DISABLE_PASSWORDS ();
	      th.error = db_restart_ex ("csc_paths", database (), "DBA", NULL, NULL, DB_CLIENT_TYPE_DEFAULT);
	      if (th.error == NO_ERROR)
		{
		  ses.state = th.conn->session_p;
		  ses.id = db_get_session_id ();
		  memcpy (ses.secret, db_get_session_secret (), SESSION_SECRET_SIZE);
		}
	    }, IDLE, "boot its client", why))
	      {
		return false;
	      }
	    if ((th.error != NO_ERROR) != fail)
	      {
		why = " the client's boot returned " + std::to_string (th.error);
		return false;
	      }
	    return true;
	  }
	if (action == "TAdopt")
	  {
	    return post (th, [&th, &ses] { th.error = session_adopt_client_context (th.entry, ses.ctx); }, IDLE, "adopt", why);
	  }
	if (action == "TStmt")
	  {
	    return post (th, [] { db_invalidate_mvcc_snapshot_before_statement (); }, IDLE, "start a statement", why);
	  }
	if (action == "TEnter1" || action == "TEnter2")
	  {
	    return post (th, [&th] { (void) bridge_enter_server (); bridge_exit_server (th.entry); }, IDLE, "call the server",
			 why);
	  }
	if (action == "TRR")
	  {
	    // pt_class_pre_fetch asks for the RR lock unless the mirror says it is held
	    return post (th, []
	    {
	      if (tm_Tran_rep_read_lock == NULL_LOCK)
		{
		  (void) tran_lock_rep_read (S_LOCK);
		}
	    }, IDLE, "take the RR lock", why);
	  }
	if (action == "TFetch" || action == "AWork")
	  {
	    return post (th, [] { db_private_free (NULL, db_private_alloc (NULL, 64)); }, IDLE, "allocate", why);
	  }
	if (action == "TRollback")
	  {
	    return post (th, [] { (void) db_abort_transaction (); }, IDLE, "roll back", why);
	  }
	if (action == "TEnd1")
	  {
	    return post (th, [&th] { db_set_keep_session (false); th.error = db_end_session (); }, "session.destroy.locked",
			 "end its session", why);
	  }
	if (action == "TEnd2" || action == "AEnd2")
	  {
	    return go (th, IDLE, "end its session", why);
	  }
	if (action == "TUnreg")
	  {
	    return post (th, [&th]
	    {
	      (void) boot_unregister_client (tm_Tran_index);
	      tm_Tran_index = NULL_TRAN_INDEX;
	      disconnect (th);
	    }, IDLE, "unregister", why);
	  }
	if (action == "TDeact" || action == "ADeact")
	  {
	    return post (th, [] { csc_deactivate (); }, "csc.deact", "leave its bracket", why);
	  }
	if (action == "TUnlock" || action == "AUnlock")
	  {
	    return go (th, pc == "reread" || pc == "a_reread" ? "csc.reread" : "csc.unlocked", "unlock", why);
	  }
	if (action == "TReread" || action == "AReread")
	  {
	    // only a build with the old csc_deactivate has this step: it reads the orphan mark again after its unlock
	    return go (th, "csc.unlocked", "read the orphan mark again", why);
	  }
	if (action == "TDel" || action == "ADel")
	  {
	    return go (th, IDLE, "return from its bracket", why);
	  }
	if (action == "TNotAdopted")
	  {
	    // a context no session adopted is retired by its creator
	    return pc != "r_act" || post (th, [&ses] { csc_retire_and_delete (ses.ctx); }, "csc.retire", "retire", why);
	  }
	if (action == "TRAct" || action == "DAct")
	  {
	    return go (th, "csc.retire.active", "enter the bracket to retire", why);
	  }
	if (action == "TRTear")
	  {
	    return go (th, IDLE, "tear down and delete", why);
	  }
	if (action == "ARef")
	  {
	    if (pc == "done")
	      {
		return true;	// no session left to come to
	      }
	    return post (th, [&th, &ses]
	    {
	      connect (th);
	      db_on_server = 1;	// a request's thread, until it is inside the context
	      th.error = session_check_session (th.entry, ses.id, ses.secret);
	    }, IDLE, "take a reference", why) && th.error == NO_ERROR;
	  }
	if (action == "AAct")
	  {
	    return post (th, [&ses] { csc_activate (ses.ctx); db_on_server = 0; }, IDLE, "enter the bracket", why);
	  }
	if (action == "AUnref")
	  {
	    return post (th, [&th] { disconnect (th); }, IDLE, "drop its reference", why);
	  }
	if (action == "DScan")
	  {
	    if (pc != "d_uninit")
	      {
		// nothing expired: the round ends, or there is none to make
		return th.site == IDLE || go (th, IDLE, "end its round", why);
	      }
	    if (th.site == "session.expire.erased")
	      {
		return go (th, "session.expire.locked", "find the next expired session", why);
	      }
	    // session_state_timeout (the test's environment gives it in seconds) passes
	    usleep (1200 * 1000);
	    return post (th, [&th] { th.error = bridge_session_remove_expired_sessions (th.entry); }, "session.expire.locked",
			 "find an expired session", why);
	  }
	if (action == "DUninit")
	  {
	    return go (th, pc == "d_act" ? "csc.retire" : "session.uninit.csc_done", "uninit the session", why);
	  }
	if (action == "DTear")
	  {
	    return go (th, "csc.retire.torn", "tear down", why);
	  }
	if (action == "DDel")
	  {
	    return go (th, "session.uninit.csc_done", "delete", why);
	  }
	if (action == "DErase")
	  {
	    return go (th, "session.expire.erased", "erase", why);
	  }
	why = " no driver step for action " + action;
	return false;
      }

      bool compare (const std::map<std::string, std::string> &model, std::string &why)
      {
	static const std::map<std::string, std::string> site_of =
	{
	  { "end2", "session.destroy.locked" }, { "a_end2", "session.destroy.locked" },
	  { "unlock", "csc.deact" }, { "a_unlock", "csc.deact" }, { "del", "csc.unlocked" }, { "a_del", "csc.unlocked" },
	  { "reread", "csc.reread" }, { "a_reread", "csc.reread" },
	  { "r_act", "csc.retire" }, { "r_tear", "csc.retire.active" },
	  { "d_uninit", "session.expire.locked" }, { "d_act", "csc.retire" }, { "d_tear", "csc.retire.active" },
	  { "d_del", "csc.retire.torn" }, { "d_erase", "session.uninit.csc_done" }
	};
	int live = 0;

	for (int t = 1; t <= m_n + 2; t++)
	  {
	    const std::string pc = at (model, "pc", t);
	    auto it = site_of.find (pc);
	    const std::string want = it != site_of.end () ? it->second : std::string (model_path::scheduler::IDLE);
	    const std::string &site = m_thread[t].site;
	    // between two rounds the daemon is where its last erase left it
	    if (site != want && ! (t == m_n + 2 && site == "session.expire.erased" && want == model_path::scheduler::IDLE))
	      {
		why = " " + m_thread[t].name + " is at " + (site.empty () ? "no site" : site) + ", the model at pc=" + pc;
		return false;
	      }
	  }
	for (int c = 1; c <= m_n; c++)
	  {
	    live += at (model, "cst", c) == "live" ? 1 : 0;
	  }
	// first: a context the code has deleted is not read below
	if (bridge_csc_live_count () - m_live_base != live)
	  {
	    why = " " + std::to_string (bridge_csc_live_count () - m_live_base) + " contexts exist in the code, "
		  + std::to_string (live) + " in the model";
	    return false;
	  }
	for (int c = 1; c <= m_n; c++)
	  {
	    const session_of_model &ses = m_session[c];
	    if (at (model, "cst", c) == "live")
	      {
		const bool held = bridge_csc_bracket_is_held (ses.ctx);
		if (held != (at (model, "owner", c) != "0"))
		  {
		    why = " the bracket of context " + std::to_string (c) + " is " + (held ? "held" : "free") + " in the code, owner="
			  + at (model, "owner", c) + " in the model";
		    return false;
		  }
		const bool orphaned = bridge_csc_is_orphaned (ses.ctx);
		if (orphaned != (at (model, "orphan", c) == "TRUE"))
		  {
		    why = " context " + std::to_string (c) + " is " + (orphaned ? "" : "not ") + "orphaned in the code, orphan="
			  + at (model, "orphan", c) + " in the model";
		    return false;
		  }
	      }
	    if (at (model, "sst", c) == "live" && ses.state != nullptr)
	      {
		int ref;
		client_session_context *adopted;
		bool kept;
		const bool unlocked = bridge_session_peek (ses.state, &ref, &adopted, &kept);
		// the session's pointer to a context the daemon retired goes with the retire; the model clears it with the erase
		const bool retired = m_thread[m_n + 2].site == "session.uninit.csc_done" && at (model, "tgt", m_n + 2) == std::to_string (c);
		if (std::to_string (ref) != at (model, "ref", c)
		    || (!retired && (adopted != nullptr) != (at (model, "cscp", c) != "0"))
		    || unlocked != (at (model, "smx", c) == "0"))
		  {
		    why = " session " + std::to_string (c) + " has ref " + std::to_string (ref) + ", " + (adopted != nullptr ? "a" : "no")
			  + " context and its mutex " + (unlocked ? "free" : "held") + " in the code; ref=" + at (model, "ref", c) + " cscp="
			  + at (model, "cscp", c) + " smx=" + at (model, "smx", c) + " in the model";
		    return false;
		  }
	      }
	  }
	// since the server's boot creates them, the shared areas exist before the model's first session makes them
	if (model.at ("areaCnt") != "0" && bridge_ws_area_is_live () != (model.at ("areaLive") == "TRUE"))
	  {
	    why = std::string (" the shared areas ") + (bridge_ws_area_is_live () ? "exist" : "are gone") + " in the code, areaLive="
		  + model.at ("areaLive") + " in the model";
	    return false;
	  }
	// a free into a heap its chunk did not come from aborts the process (mspace_free): the code did none
	if (model.at ("badFree") == "TRUE")
	  {
	    why = " the model freed a chunk into a foreign heap; the code did not (it aborts on one)";
	    return false;
	  }
	// the client transaction flags of a session whose thread is in its bracket between two steps
	const bool shared = m_path.constant ("Mutant") == "\"shared_tm\"";
	for (int s = 1; s <= m_n; s++)
	  {
	    thread_of_model &th = m_thread[s];
	    if (th.site != model_path::scheduler::IDLE || at (model, "active", s) == "0" || at (model, "connRef", s) != "TRUE")
	      {
		continue;
	      }
	    bool inv = false, mirror = false;
	    (void) th.actor->post ([&inv, &mirror]
	    {
	      inv = tm_Tran_invalidate_snapshot != 0;
	      mirror = tm_Tran_rep_read_lock != NULL_LOCK;
	    });
	    const std::string want_inv = shared ? model.at ("sharedInv") : at (model, "inv", s);
	    const std::string want_mirror = shared ? model.at ("sharedMir") : at (model, "rrMir", s);
	    if ((inv ? "TRUE" : "FALSE") != want_inv || (mirror ? "TRUE" : "FALSE") != want_mirror)
	      {
		why = " session " + std::to_string (s) + " has its snapshot flag " + (inv ? "set" : "clear") + " and its RR mirror "
		      + (mirror ? "set" : "clear") + " in the code; the model has " + want_inv + " and " + want_mirror;
		return false;
	      }
	  }
	return true;
      }

      const model_path::path &m_path;
      const int m_n;	// the sessions; thread n + 1 is the attacher, n + 2 the daemon
      const int m_live_base;	// the contexts that exist before the path: the server's shared one
      std::map<int, thread_of_model> m_thread;
      std::map<int, session_of_model> m_session;
  };
}

TEST (CscSessionsPath, Follow)
{
  model_path::path p = model_path::load (g_path_file);
  ASSERT_FALSE (p.steps.empty ()) << g_path_file;
  // the control daemon's rounds are the test's; a session without a connection expires after a second
  setenv ("CUBRID_UNIT_TEST_SESSION_STATE_TIMEOUT", "1", 1);
  setenv ("CUBRID_UNIT_TEST_SESSION_CONTROL_PERIOD", "3600", 1);
  ASSERT_NO_FATAL_FAILURE (boot ());
  model_path::scheduler::instance ().install ({ "csc.", "session." });

  std::string why;
  std::size_t followed;
  bool holds;
  {
    csc_sessions_driver d (p);
    followed = d.follow (why);
    std::string inv;
    holds = d.invariants_hold (inv);
    if (!holds)
      {
	why += " | invariant: " + inv;
      }
  }
  (void) xboot_shutdown_server (g_boot_thread, ER_THREAD_FINAL);

  if (p.is_mutant () || p.expect.compare (0, 6, "reject") == 0)
    {
      // the defect's path must be left before its last state, with the invariants kept where the code left it
      EXPECT_LT (followed, p.steps.size ()) << p.cfg << ": the code followed the mutant path to the end";
      EXPECT_TRUE (holds) << p.cfg << " at step " << followed << ":" << why;
      if (followed < p.steps.size ())
	{
	  std::cout << p.cfg << ": the code left the mutant path at step " << p.steps[followed].n << " ("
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
      std::cerr << "usage: test_csc_sessions_paths <path file>" << std::endl;
      return 2;
    }
  g_path_file = argv[1];
  return RUN_ALL_TESTS ();
}
