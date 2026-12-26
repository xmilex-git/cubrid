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

#include "log_append.hpp"

#include "boot_sr.h"
#include "file_manager.h"
#include "log_compress.h"
#include "log_impl.h"
#include "log_manager.h"
#include "log_record.hpp"
#include "page_buffer.h"
#include "perf_monitor.h"
#include "thread_entry.hpp"
#include "thread_manager.hpp"
#include "vacuum.h"

#include <chrono>
#include <thread>
// XXX: SHOULD BE THE LAST INCLUDE HEADER
#include "memory_wrapper.hpp"

#if !defined(SERVER_MODE)
static LOG_ZIP *log_zip_undo = NULL;
static LOG_ZIP *log_zip_redo = NULL;
static LOG_ZIP *log_unzip_undo = NULL;
static char *log_data_ptr = NULL;
static int log_data_length = 0;
#endif
bool log_Zip_support = false;
int log_Zip_min_size_to_compress = 255;

static int prior_lsa_get_data_header_length (LOG_RECTYPE rec_type);
static void prior_update_header_mvcc_info (const LOG_LSA &record_lsa, MVCCID mvccid, bool is_explicit_mvccid);
static char *log_append_get_data_ptr (THREAD_ENTRY *thread_p);
static bool log_append_realloc_data_ptr (THREAD_ENTRY *thread_p, int length);

log_data_addr::log_data_addr (const VFID *vfid_arg, PAGE_PTR pgptr_arg, PGLENGTH offset_arg)
  : vfid (vfid_arg)
  , pgptr (pgptr_arg)
  , offset (offset_arg)
{
}

log_append_info::log_append_info ()
  : vdes (NULL_VOLDES)
  , nxio_lsa (NULL_LSA)
  , copied_lsa (NULL_LSA)
  , prev_lsa (NULL_LSA)
  , log_pgptr (NULL)
{

}

log_append_info::log_append_info (const log_append_info &other)
  : vdes (other.vdes)
  , nxio_lsa {other.nxio_lsa.load ()}
  , copied_lsa {other.copied_lsa.load ()}
  , prev_lsa (other.prev_lsa)
  , log_pgptr (other.log_pgptr)
{

}

LOG_LSA
log_append_info::get_nxio_lsa () const
{
  return nxio_lsa.load ();
}

void
log_append_info::set_nxio_lsa (const LOG_LSA &next_io_lsa)
{
  nxio_lsa.store (next_io_lsa);
}

LOG_LSA
log_append_info::get_copied_lsa () const
{
  return copied_lsa.load ();
}

void
log_append_info::set_copied_lsa (const LOG_LSA &copied)
{
  copied_lsa.store (copied);
}

void
log_append_info::advance_copied_lsa (const LOG_LSA &copied)
{
  LOG_LSA old_lsa = copied_lsa.load ();

  while (old_lsa < copied && !copied_lsa.compare_exchange_weak (old_lsa, copied))
    {
      ;
    }
}

/* see log_prior_lsa_info::counter */
static constexpr std::uint64_t LOG_COUNTER_CLOSED = (std::uint64_t) 1 << 63;
static constexpr std::uint64_t LOG_COUNTER_NONE = ~ (std::uint64_t) 0;

log_prior_lsa_info::log_prior_lsa_info ()
  : counter (0)
  , gate_end (LOG_COUNTER_NONE)
  , gate_mutex ()
  , gate_owner (NULL)
  , system_tran_mutex ()
  , commit_order_mutex ()
  , long_mutex ()
  , long_lsa (NULL_LSA)
  , readable_lsa (NULL_LSA)
  , walk_mutex ()
  , walked_lsa (NULL_LSA)
  , walked_back_lsa (NULL_LSA)
  , oldest_bound (MVCCID_NULL)
  , next_oldest_bound (MVCCID_NULL)
  , next_bound_lsa (NULL_LSA)
  , end_free_pageid (0)
  , slot_waiter_count (0)
{
}

void
LOG_RESET_APPEND_LSA (const LOG_LSA *lsa)
{
  log_Gl.hdr.append_lsa.store (*lsa);
  log_append_reset_prior_lsa (*lsa);
  log_Gl.prior_info.walked_lsa = *lsa;
  log_Gl.append.set_copied_lsa (*lsa);
}

void
LOG_RESET_PREV_LSA (const LOG_LSA *lsa)
{
  log_Gl.append.prev_lsa.store (*lsa);
  log_Gl.prior_info.walked_back_lsa = *lsa;
}

char *
LOG_APPEND_PTR ()
{
  return log_Gl.append.log_pgptr->area + log_Gl.hdr.append_lsa.load ().offset;
}

bool
log_prior_has_worker_log_records (THREAD_ENTRY *thread_p)
{
  bool has_worker_record = false;

  LOG_CS_ENTER (thread_p);

  const LOG_LSA end_lsa = log_append_wait_copied (thread_p, log_append_get_prior_lsa ());

  for (LOG_LSA lsa = log_Gl.append.get_nxio_lsa (); lsa < end_lsa && !has_worker_record;)
    {
      LOG_RECORD_HEADER header;
      LOG_LSA header_lsa = lsa;

      if (!logpb_copy_from_log_if_buffered ((char *) &header, sizeof (header), &header_lsa))
	{
	  assert (false);
	  break;
	}
      has_worker_record = header.trid != LOG_SYSTEM_TRANID;
      lsa = header.forw_lsa;
    }

  LOG_CS_EXIT (thread_p);

  return has_worker_record;
}

void
log_append_init_zip ()
{
  if (!prm_get_bool_value (PRM_ID_LOG_COMPRESS))
    {
      log_Zip_support = false;
      return;
    }

#if defined(SERVER_MODE)
  log_Zip_support = true;
#else
  log_zip_undo = log_zip_alloc (IO_PAGESIZE);
  log_zip_redo = log_zip_alloc (IO_PAGESIZE);
  log_data_length = IO_PAGESIZE * 2;
  log_data_ptr = (char *) malloc (log_data_length);
  if (log_data_ptr == NULL)
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, (size_t) log_data_length);
    }

  if (log_zip_undo == NULL || log_zip_redo == NULL || log_data_ptr == NULL)
    {
      log_Zip_support = false;
      if (log_zip_undo)
	{
	  log_zip_free (log_zip_undo);
	  log_zip_undo = NULL;
	}
      if (log_zip_redo)
	{
	  log_zip_free (log_zip_redo);
	  log_zip_redo = NULL;
	}
      if (log_data_ptr)
	{
	  free_and_init (log_data_ptr);
	  log_data_length = 0;
	}
    }
  else
    {
      log_Zip_support = true;
    }
#endif
}

void
log_append_final_zip ()
{
#if !defined (SERVER_MODE)
  if (log_zip_undo)
    {
      log_zip_free (log_zip_undo);
      log_zip_undo = NULL;
    }
  if (log_zip_redo)
    {
      log_zip_free (log_zip_redo);
      log_zip_redo = NULL;
    }
  if (log_unzip_undo)
    {
      log_zip_free (log_unzip_undo);
      log_unzip_undo = NULL;
    }
  if (log_data_ptr)
    {
      free_and_init (log_data_ptr);
      log_data_length = 0;
    }
#endif
}

/*
 * prior_lsa_get_data_header_length - size of the data header of a record type; 0 when it has none
 */
static int
prior_lsa_get_data_header_length (LOG_RECTYPE rec_type)
{
  switch (rec_type)
    {
    case LOG_MVCC_UNDO_DATA:
      return sizeof (LOG_REC_MVCC_UNDO);
    case LOG_UNDO_DATA:
      return sizeof (LOG_REC_UNDO);
    case LOG_MVCC_REDO_DATA:
      return sizeof (LOG_REC_MVCC_REDO);
    case LOG_REDO_DATA:
    case LOG_POSTPONE:
      return sizeof (LOG_REC_REDO);
    case LOG_MVCC_UNDOREDO_DATA:
    case LOG_MVCC_DIFF_UNDOREDO_DATA:
      return sizeof (LOG_REC_MVCC_UNDOREDO);
    case LOG_UNDOREDO_DATA:
    case LOG_DIFF_UNDOREDO_DATA:
      return sizeof (LOG_REC_UNDOREDO);
    case LOG_DBEXTERN_REDO_DATA:
      return sizeof (LOG_REC_DBOUT_REDO);
    case LOG_2PC_PREPARE:
      return sizeof (LOG_REC_2PC_PREPCOMMIT);
    case LOG_2PC_START:
      return sizeof (LOG_REC_2PC_START);
    case LOG_END_CHKPT:
      return sizeof (LOG_REC_CHKPT);
    case LOG_RUN_POSTPONE:
      return sizeof (LOG_REC_RUN_POSTPONE);
    case LOG_COMPENSATE:
      return sizeof (LOG_REC_COMPENSATE);
    case LOG_DUMMY_HA_SERVER_STATE:
      return sizeof (LOG_REC_HA_SERVER_STATE);
    case LOG_DUMMY_WSET_LABEL:
      return sizeof (LOG_REC_WSET_LABEL);
    case LOG_SAVEPOINT:
      return sizeof (LOG_REC_SAVEPT);
    case LOG_COMMIT_WITH_POSTPONE:
      return sizeof (LOG_REC_START_POSTPONE);
    case LOG_COMMIT_WITH_POSTPONE_OBSOLETE:
      return sizeof (LOG_REC_START_POSTPONE_OBSOLETE);
    case LOG_SYSOP_START_POSTPONE:
      return sizeof (LOG_REC_SYSOP_START_POSTPONE);
    case LOG_COMMIT:
    case LOG_ABORT:
      return sizeof (LOG_REC_DONETIME);
    case LOG_SYSOP_END:
      return sizeof (LOG_REC_SYSOP_END);
    case LOG_REPLICATION_DATA:
    case LOG_REPLICATION_STATEMENT:
      return sizeof (LOG_REC_REPLICATION);
    case LOG_SUPPLEMENTAL_INFO:
      return sizeof (LOG_REC_SUPPLEMENT);
    default:
      return 0;
    }
}

/* the parts of a node that every record type has */
static void
prior_lsa_prepare_node (LOG_PRIOR_NODE *node, LOG_RECTYPE rec_type)
{
  node->log_header.type = rec_type;
  node->tde_encrypted = false;
  node->data_header_length = prior_lsa_get_data_header_length (rec_type);
  assert (node->data_header_length <= (int) sizeof (node->data_header));
  /* its padding goes to the log */
  memset (node->data_header, 0, node->data_header_length);
  node->ulength = 0;
  node->rlength = 0;
  node->num_ucrumbs = 0;
  node->num_rcrumbs = 0;
  node->ucrumbs = NULL;
  node->rcrumbs = NULL;
}

static void
prior_lsa_set_undo (LOG_PRIOR_NODE *node, int length, const void *data)
{
  node->ucrumb.length = length;
  node->ucrumb.data = data;
  node->ulength = length;
  node->num_ucrumbs = (length > 0) ? 1 : 0;
  node->ucrumbs = &node->ucrumb;
}

static void
prior_lsa_set_redo (LOG_PRIOR_NODE *node, int length, const void *data)
{
  node->rcrumb.length = length;
  node->rcrumb.data = data;
  node->rlength = length;
  node->num_rcrumbs = (length > 0) ? 1 : 0;
  node->rcrumbs = &node->rcrumb;
}

/*
 * prior_lsa_prepare_data - make a record of any type but those of prior_lsa_prepare_crumbs ()
 *
 *   node(out): refers to udata and rdata, which stay as they are until the record is appended
 *   rec_type(in):
 *   rcvindex(in): of a postpone or an external redo
 *   addr(in): of a postpone
 *   ulength(in):
 *   udata(in):
 *   rlength(in):
 *   rdata(in):
 */
void
prior_lsa_prepare_data (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *node, LOG_RECTYPE rec_type, LOG_RCVINDEX rcvindex,
			LOG_DATA_ADDR *addr, int ulength, const char *udata, int rlength, const char *rdata)
{
  assert_release (!LOG_IS_UNDO_RECORD_TYPE (rec_type) && !LOG_IS_REDO_RECORD_TYPE (rec_type)
		  && !LOG_IS_UNDOREDO_RECORD_TYPE (rec_type));
  assert (rec_type != LOG_POSTPONE || (ulength == 0 && udata == NULL));
  assert (rlength == 0 || rec_type == LOG_POSTPONE || rec_type == LOG_DBEXTERN_REDO_DATA || rec_type == LOG_2PC_PREPARE
	  || rec_type == LOG_END_CHKPT);

  prior_lsa_prepare_node (node, rec_type);
  prior_lsa_set_undo (node, udata != NULL ? ulength : 0, udata);
  prior_lsa_set_redo (node, rdata != NULL ? rlength : 0, rdata);

  if (rec_type == LOG_POSTPONE)
    {
      LOG_REC_REDO *redo = (LOG_REC_REDO *) node->data_header;
      VPID vpid = VPID_INITIALIZER;

      if (addr->pgptr != NULL)
	{
	  vpid = *pgbuf_get_vpid_ptr (addr->pgptr);
	}
      redo->data.rcvindex = rcvindex;
      redo->data.pageid = vpid.pageid;
      redo->data.volid = vpid.volid;
      redo->data.offset = addr->offset;
      redo->length = rlength;
    }
  else if (rec_type == LOG_DBEXTERN_REDO_DATA)
    {
      LOG_REC_DBOUT_REDO *dbout_redo = (LOG_REC_DBOUT_REDO *) node->data_header;

      dbout_redo->rcvindex = rcvindex;
      dbout_redo->length = rlength;
    }
}

/*
 * prior_lsa_prepare_crumbs () - Make an undo, redo or undoredo log record, MVCC or not.
 *
 * return	    : error code
 * thread_p (in)    : Thread entry.
 * node (out)	    : Refers to the crumbs, or to the compressed data in the buffers of the thread: the thread makes no other
 *		      record before it has appended this one.
 * rec_type (in)    : Record type; a diff type is chosen here.
 * rcvindex (in)    : Index of recovery function.
 * addr (in)	    : Logged data address.
 * num_ucrumbs (in) : Number of undo data crumbs.
 * ucrumbs (in)	    : Undo data crumbs.
 * num_rcrumbs (in) : Number of redo data crumbs.
 * rcrumbs (in)	    : Redo data crumbs.
 * explicit_mvccid (in) : MVCCID of an MVCC record, or MVCCID_NULL to take the current transaction's.
 */
int
prior_lsa_prepare_crumbs (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *node, LOG_RECTYPE rec_type, LOG_RCVINDEX rcvindex,
			  LOG_DATA_ADDR *addr, const int num_ucrumbs, const LOG_CRUMB *ucrumbs, const int num_rcrumbs,
			  const LOG_CRUMB *rcrumbs, MVCCID explicit_mvccid)
{
  LOG_REC_REDO *redo_p = NULL;
  LOG_REC_UNDO *undo_p = NULL;
  LOG_REC_UNDOREDO *undoredo_p = NULL;
  LOG_REC_MVCC_REDO *mvcc_redo_p = NULL;
  LOG_REC_MVCC_UNDO *mvcc_undo_p = NULL;
  LOG_REC_MVCC_UNDOREDO *mvcc_undoredo_p = NULL;
  LOG_DATA *log_data_p = NULL;
  LOG_VACUUM_INFO *vacuum_info_p = NULL;
  VPID *vpid = NULL;
  int i;
  int ulength, rlength, *data_header_ulength_p = NULL, *data_header_rlength_p = NULL;
  int total_length;
  MVCCID *mvccid_p = NULL;
  LOG_TDES *tdes = NULL;
  char *data_ptr = NULL, *tmp_ptr = NULL;
  char *undo_data = NULL, *redo_data = NULL;
  LOG_ZIP *zip_undo = NULL, *zip_redo = NULL;
  bool is_mvcc_op = LOG_IS_MVCC_OP_RECORD_TYPE (rec_type);
  bool has_undo = false;
  bool has_redo = false;
  bool is_undo_zip = false, is_redo_zip = false, is_diff = false;
  bool can_zip = false;

  assert (rec_type != LOG_DIFF_UNDOREDO_DATA && rec_type != LOG_MVCC_DIFF_UNDOREDO_DATA);
  assert (num_ucrumbs == 0 || ucrumbs != NULL);
  assert (num_rcrumbs == 0 || rcrumbs != NULL);

  zip_undo = log_append_get_zip_undo (thread_p);
  zip_redo = log_append_get_zip_redo (thread_p);

  ulength = 0;
  for (i = 0; i < num_ucrumbs; i++)
    {
      ulength += ucrumbs[i].length;
    }
  assert (0 <= ulength);

  rlength = 0;
  for (i = 0; i < num_rcrumbs; i++)
    {
      rlength += rcrumbs[i].length;
    }
  assert (0 <= rlength);

  /* Check if we have undo or redo and if we can zip */
  if (LOG_IS_UNDOREDO_RECORD_TYPE (rec_type))
    {
      has_undo = true;
      has_redo = true;
      can_zip = log_Zip_support && (zip_undo != NULL || ulength == 0) && (zip_redo != NULL || rlength == 0);
    }
  else if (LOG_IS_REDO_RECORD_TYPE (rec_type))
    {
      has_redo = true;
      can_zip = log_Zip_support && zip_redo;
    }
  else
    {
      /* UNDO type */
      assert (LOG_IS_UNDO_RECORD_TYPE (rec_type));
      has_undo = true;
      can_zip = log_Zip_support && zip_undo;
    }

  if (can_zip == true && (ulength >= log_Zip_min_size_to_compress || rlength >= log_Zip_min_size_to_compress))
    {
      /* Try to zip undo and/or redo data */
      total_length = 0;
      if (ulength > 0)
	{
	  total_length += ulength;
	}
      if (rlength > 0)
	{
	  total_length += rlength;
	}

      if (log_append_realloc_data_ptr (thread_p, total_length))
	{
	  data_ptr = log_append_get_data_ptr (thread_p);
	}

      if (data_ptr != NULL)
	{
	  tmp_ptr = data_ptr;

	  if (ulength >= log_Zip_min_size_to_compress)
	    {
	      assert (has_undo == true);

	      undo_data = data_ptr;

	      for (i = 0; i < num_ucrumbs; i++)
		{
		  memcpy (tmp_ptr, (char *) ucrumbs[i].data, ucrumbs[i].length);
		  tmp_ptr += ucrumbs[i].length;
		}

	      assert (CAST_BUFLEN (tmp_ptr - undo_data) == ulength);
	    }

	  if (rlength >= log_Zip_min_size_to_compress)
	    {
	      assert (has_redo == true);

	      redo_data = tmp_ptr;

	      for (i = 0; i < num_rcrumbs; i++)
		{
		  (void) memcpy (tmp_ptr, (char *) rcrumbs[i].data, rcrumbs[i].length);
		  tmp_ptr += rcrumbs[i].length;
		}

	      assert (CAST_BUFLEN (tmp_ptr - redo_data) == rlength);
	    }

	  assert (CAST_BUFLEN (tmp_ptr - data_ptr) == total_length
		  || ulength < log_Zip_min_size_to_compress || rlength < log_Zip_min_size_to_compress);

	  if (ulength >= log_Zip_min_size_to_compress && rlength >= log_Zip_min_size_to_compress)
	    {
	      const bool is_diffed = log_diff (rcvindex, ulength, undo_data, rlength, redo_data);

	      is_undo_zip = log_zip (zip_undo, ulength, undo_data);
	      is_redo_zip = log_zip (zip_redo, rlength, redo_data);

	      if (is_redo_zip && is_diffed)
		{
		  is_diff = true;
		}
	    }
	  else
	    {
	      if (ulength >= log_Zip_min_size_to_compress)
		{
		  is_undo_zip = log_zip (zip_undo, ulength, undo_data);
		}
	      if (rlength >= log_Zip_min_size_to_compress)
		{
		  is_redo_zip = log_zip (zip_redo, rlength, redo_data);
		}
	    }
	}
    }

  if (is_diff)
    {
      /* Set diff UNDOREDO type */
      assert (has_redo && has_undo);
      if (is_mvcc_op)
	{
	  rec_type = LOG_MVCC_DIFF_UNDOREDO_DATA;
	}
      else
	{
	  rec_type = LOG_DIFF_UNDOREDO_DATA;
	}
    }

  prior_lsa_prepare_node (node, rec_type);

  /* Fill the data header fields */
  switch (rec_type)
    {
    case LOG_MVCC_UNDO_DATA:
      /* Use undo data from MVCC undo structure */
      mvcc_undo_p = (LOG_REC_MVCC_UNDO *) node->data_header;

      /* Must also fill vacuum info */
      vacuum_info_p = &mvcc_undo_p->vacuum_info;

      /* Must also fill MVCCID field */
      mvccid_p = &mvcc_undo_p->mvccid;

      [[fallthrough]];
    case LOG_UNDO_DATA:
      undo_p = (rec_type == LOG_UNDO_DATA ? (LOG_REC_UNDO *) node->data_header : &mvcc_undo_p->undo);

      data_header_ulength_p = &undo_p->length;
      log_data_p = &undo_p->data;
      break;

    case LOG_MVCC_REDO_DATA:
      /* Use redo data from MVCC redo structure */
      mvcc_redo_p = (LOG_REC_MVCC_REDO *) node->data_header;

      /* Must also fill MVCCID field */
      mvccid_p = &mvcc_redo_p->mvccid;

      [[fallthrough]];
    case LOG_REDO_DATA:
      redo_p = (rec_type == LOG_REDO_DATA ? (LOG_REC_REDO *) node->data_header : &mvcc_redo_p->redo);

      data_header_rlength_p = &redo_p->length;
      log_data_p = &redo_p->data;
      break;

    case LOG_MVCC_UNDOREDO_DATA:
    case LOG_MVCC_DIFF_UNDOREDO_DATA:
      /* Use undoredo data from MVCC undoredo structure */
      mvcc_undoredo_p = (LOG_REC_MVCC_UNDOREDO *) node->data_header;

      /* Must also fill vacuum info */
      vacuum_info_p = &mvcc_undoredo_p->vacuum_info;

      /* Must also fill MVCCID field */
      mvccid_p = &mvcc_undoredo_p->mvccid;

      [[fallthrough]];
    case LOG_UNDOREDO_DATA:
    case LOG_DIFF_UNDOREDO_DATA:
      undoredo_p = ((rec_type == LOG_UNDOREDO_DATA || rec_type == LOG_DIFF_UNDOREDO_DATA)
		    ? (LOG_REC_UNDOREDO *) node->data_header : &mvcc_undoredo_p->undoredo);

      data_header_ulength_p = &undoredo_p->ulength;
      data_header_rlength_p = &undoredo_p->rlength;
      log_data_p = &undoredo_p->data;
      break;

    default:
      assert (0);
      break;
    }

  /* Fill log data fields */
  assert (log_data_p != NULL);

  log_data_p->rcvindex = rcvindex;
  log_data_p->offset = addr->offset;

  if (addr->pgptr != NULL)
    {
      vpid = pgbuf_get_vpid_ptr (addr->pgptr);
      log_data_p->pageid = vpid->pageid;
      log_data_p->volid = vpid->volid;
    }
  else
    {
      log_data_p->pageid = NULL_PAGEID;
      log_data_p->volid = NULL_VOLID;
    }

  if (mvccid_p != NULL)
    {
      /* Fill mvccid field */

      /* Must be an MVCC operation */
      assert (LOG_IS_MVCC_OP_RECORD_TYPE (rec_type));
      assert (LOG_IS_MVCC_OPERATION (rcvindex));

      tdes = LOG_FIND_CURRENT_TDES (thread_p);
      if (MVCCID_IS_VALID (explicit_mvccid))
	{
	  /* The record is appended after its transaction completed its MVCC info, e.g. by a commit postpone. */
	  assert (rcvindex == RVOOS_NOTIFY_VACUUM);
	  *mvccid_p = explicit_mvccid;
	}
      else if (tdes == NULL || !MVCCID_IS_VALID (tdes->mvccinfo.id))
	{
	  assert_release (false);
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
	  return ER_GENERIC_ERROR;
	}
      else
	{
	  if (!tdes->mvccinfo.sub_ids.empty ())
	    {
	      *mvccid_p = tdes->mvccinfo.sub_ids.back ();
	    }
	  else
	    {
	      *mvccid_p = tdes->mvccinfo.id;
	    }
	}
    }

  if (vacuum_info_p != NULL)
    {
      /* Fill vacuum info field */

      /* Must be an UNDO or UNDOREDO MVCC operation */
      assert (rec_type == LOG_MVCC_UNDO_DATA || rec_type == LOG_MVCC_UNDOREDO_DATA
	      || rec_type == LOG_MVCC_DIFF_UNDOREDO_DATA);
      assert (LOG_IS_MVCC_OPERATION (rcvindex));

      if (addr->vfid != NULL)
	{
	  VFID_COPY (&vacuum_info_p->vfid, addr->vfid);
	}
      else
	{
	  if (rcvindex == RVES_NOTIFY_VACUUM)
	    {
	      VFID_SET_NULL (&vacuum_info_p->vfid);
	    }
	  else
	    {
	      /* We require VFID for vacuum */
	      assert_release (false);
	      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_GENERIC_ERROR, 0);
	      return ER_GENERIC_ERROR;
	    }
	}

      /* Initialize previous MVCC op log lsa - will be completed later */
      LSA_SET_NULL (&vacuum_info_p->prev_mvcc_op_log_lsa);
    }

  if (is_undo_zip)
    {
      *data_header_ulength_p = MAKE_ZIP_LEN (zip_undo->data_length);
      prior_lsa_set_undo (node, zip_undo->data_length, zip_undo->log_data);
    }
  else if (has_undo)
    {
      *data_header_ulength_p = ulength;
      node->ulength = ulength;
      node->num_ucrumbs = num_ucrumbs;
      node->ucrumbs = ucrumbs;
    }

  if (is_redo_zip)
    {
      *data_header_rlength_p = MAKE_ZIP_LEN (zip_redo->data_length);
      prior_lsa_set_redo (node, zip_redo->data_length, zip_redo->log_data);
    }
  else if (has_redo)
    {
      *data_header_rlength_p = rlength;
      node->rlength = rlength;
      node->num_rcrumbs = num_rcrumbs;
      node->rcrumbs = rcrumbs;
    }

  return NO_ERROR;
}

/* is_explicit_mvccid: the record names an MVCCID given by its appender (RVOOS_NOTIFY_VACUUM, appended by a commit
 * postpone), which may already be complete, and older than every snapshot, when the block starts. */
static void
prior_update_header_mvcc_info (const LOG_LSA &record_lsa, MVCCID mvccid, bool is_explicit_mvccid)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;

  assert (MVCCID_IS_VALID (mvccid));
  if (is_explicit_mvccid && !LOG_ISRESTARTED ())
    {
      /* Restart recovery reruns a committed UPDATE's drop postpone, which appends a notification. Recovery does not
       * keep the block's MVCCIDs (the global oldest visible MVCCID is not known yet, and only mvcc_op_log_lsa was
       * redone); vacuum_recover_lost_block_data rebuilds the blocks from the log at vacuum boot, starting here. */
      log_Gl.hdr.mvcc_op_log_lsa = record_lsa;
      log_Gl.hdr.does_block_need_vacuum = true;
      return;
    }
  if (!log_Gl.hdr.does_block_need_vacuum)
    {
      // first mvcc record for this block
      if (prior.next_bound_lsa <= record_lsa)
	{
	  prior.oldest_bound = prior.next_oldest_bound;
	}
      log_Gl.hdr.oldest_visible_mvccid = (MVCCID_IS_VALID (prior.oldest_bound) ? prior.oldest_bound
					  : log_Gl.mvcc_table.get_global_oldest_visible ());
      log_Gl.hdr.newest_block_mvccid = mvccid;
    }
  else
    {
      // sanity checks
      assert (MVCCID_IS_VALID (log_Gl.hdr.oldest_visible_mvccid));
      assert (MVCCID_IS_VALID (log_Gl.hdr.newest_block_mvccid));
      assert (is_explicit_mvccid || log_Gl.hdr.oldest_visible_mvccid <= mvccid);
      assert (!log_Gl.hdr.mvcc_op_log_lsa.is_null ());
      assert (vacuum_get_log_blockid (log_Gl.hdr.mvcc_op_log_lsa.pageid) == vacuum_get_log_blockid (record_lsa.pageid));

      if (log_Gl.hdr.newest_block_mvccid < mvccid)
	{
	  log_Gl.hdr.newest_block_mvccid = mvccid;
	}
    }
  /* An explicit MVCCID (RVOOS_NOTIFY_VACUUM) belongs to a transaction that already left the MVCC table, so it may
   * precede the block's oldest visible MVCCID, and a block of notifications only can have its newest MVCCID below
   * its oldest. The oldest is not lowered: vacuum needs the blocks' oldest visible MVCCIDs non-decreasing, and the
   * notification does not need it (see vacuum_process_log_block). */
  log_Gl.hdr.mvcc_op_log_lsa = record_lsa;
  log_Gl.hdr.does_block_need_vacuum = true;
}

/*
 * log_append_link_flushed - link a whole record to the records before it, and keep the information of its vacuum block
 *
 *   header(in/out):
 *   data_header(in/out):
 *   lsa(in): where the record starts: walked_lsa
 *
 * NOTE: With walk_mutex, one record after the other in the order of the log. The threads that append know neither the
 *	 record before theirs nor the MVCC record before it: back_lsa and prev_mvcc_op_log_lsa are NULL until here.
 */
static void
log_append_link_flushed (THREAD_ENTRY *thread_p, LOG_RECORD_HEADER *header, char *data_header, const LOG_LSA &lsa)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  LOG_VACUUM_INFO *vacuum_info = NULL;
  MVCCID mvccid = MVCCID_NULL;
  bool is_explicit_mvccid = false;

  assert (prior.walked_lsa == lsa && header->back_lsa.is_null () && lsa < header->forw_lsa);

  header->back_lsa = prior.walked_back_lsa;
  prior.walked_back_lsa = lsa;
  prior.walked_lsa = header->forw_lsa;

  if (LOG_ISRESTARTED () && log_Gl.hdr.does_block_need_vacuum)
    {
      assert (!LSA_ISNULL (&log_Gl.hdr.mvcc_op_log_lsa));
      if (vacuum_get_log_blockid (log_Gl.hdr.mvcc_op_log_lsa.pageid) != vacuum_get_log_blockid (lsa.pageid))
	{
	  assert (vacuum_get_log_blockid (log_Gl.hdr.mvcc_op_log_lsa.pageid) <= (vacuum_get_log_blockid (lsa.pageid) - 1));

	  vacuum_produce_log_block_data (thread_p);
	}
    }

  /* Is this a valid MVCC operations: 1. node must be undoredo/undo type and must have undo data. 2. record index must
   * the index of MVCC operations. */
  switch (header->type)
    {
    case LOG_MVCC_UNDO_DATA:
    {
      LOG_REC_MVCC_UNDO *mvcc_undo = (LOG_REC_MVCC_UNDO *) data_header;

      vacuum_info = &mvcc_undo->vacuum_info;
      mvccid = mvcc_undo->mvccid;
      is_explicit_mvccid = mvcc_undo->undo.data.rcvindex == RVOOS_NOTIFY_VACUUM;
      break;
    }
    case LOG_MVCC_UNDOREDO_DATA:
    case LOG_MVCC_DIFF_UNDOREDO_DATA:
    {
      LOG_REC_MVCC_UNDOREDO *mvcc_undoredo = (LOG_REC_MVCC_UNDOREDO *) data_header;

      vacuum_info = &mvcc_undoredo->vacuum_info;
      mvccid = mvcc_undoredo->mvccid;
      break;
    }
    case LOG_SYSOP_END:
      if (((LOG_REC_SYSOP_END *) data_header)->type == LOG_SYSOP_END_LOGICAL_MVCC_UNDO)
	{
	  LOG_REC_MVCC_UNDO *mvcc_undo = & ((LOG_REC_SYSOP_END *) data_header)->mvcc_undo;

	  vacuum_info = &mvcc_undo->vacuum_info;
	  mvccid = mvcc_undo->mvccid;
	  is_explicit_mvccid = mvcc_undo->undo.data.rcvindex == RVOOS_NOTIFY_VACUUM;
	}
      break;
    default:
      break;
    }
  if (vacuum_info == NULL)
    {
      return;
    }

  /* Link the log record to previous MVCC delete/update log record */
  /* Will be used by vacuum */
  vacuum_info->prev_mvcc_op_log_lsa = log_Gl.hdr.mvcc_op_log_lsa;
  vacuum_er_log (VACUUM_ER_LOG_LOGGING, "log mvcc op at (%lld, %d) and create link with log_lsa(%lld, %d)",
		 LSA_AS_ARGS (&lsa), LSA_AS_ARGS (&log_Gl.hdr.mvcc_op_log_lsa));
  prior_update_header_mvcc_info (lsa, mvccid, is_explicit_mvccid);
}

/*
 * The line of one thread: each record of it that is not whole starts there or later. Before the fetch_add that gives a place the
 * thread sets it to a lower bound, the end of its last place, and after that to the place; it clears it when every byte is
 * written. So whoever loads the counter and then the lines finds each record below that address that is not whole yet. The
 * lower bound is the start of a record too, so the log can end there.
 */
struct alignas (64) log_append_slot
{
	std::atomic<LOG_LSA> lsa;	/* NULL_LSA when all its records are whole */
	LOG_LSA last_end_lsa;		/* only its thread uses it */
};
static log_append_slot *log_Append_slots = NULL;
static size_t log_Append_slot_count = 0;

/* A thread takes the next line when it appends for the first time, so the used lines are the first ones and a scan reads
 * no line of a thread that never logs. Written by its thread only. */
static int *log_Append_slot_of_thread = NULL;
static std::atomic<int> log_Append_used_count (0);

/* half of the pages that the append can fill before a flush: a longer record or group goes piece by piece */
static LOG_PAGEID log_Append_half_pages = 0;

void
log_append_set_capacity (int npages)
{
  log_Append_half_pages = npages / 2;
}

static log_append_slot &
log_append_get_slot (THREAD_ENTRY *thread_p)
{
  assert (thread_p != NULL && thread_p->index >= 0 && (size_t) thread_p->index < log_Append_slot_count);

  int &slot = log_Append_slot_of_thread[thread_p->index];

  if (slot < 0)
    {
      /* before this thread takes a place: who sees its records sees the line too */
      slot = log_Append_used_count.fetch_add (1);
      assert ((size_t) slot < log_Append_slot_count);
    }
  return log_Append_slots[slot];
}

void
log_append_initialize ()
{
  log_append_finalize ();

  log_Append_slot_count = cubthread::get_max_thread_count () + 1;
  log_Append_slots = new log_append_slot[log_Append_slot_count];
  log_Append_slot_of_thread = new int[log_Append_slot_count];
  for (size_t i = 0; i < log_Append_slot_count; i++)
    {
      log_Append_slots[i].lsa.store (NULL_LSA, std::memory_order_relaxed);
      log_Append_slots[i].last_end_lsa = LOG_LSA (0, 0);
      log_Append_slot_of_thread[i] = -1;
    }
}

void
log_append_finalize ()
{
  delete [] log_Append_slots;
  log_Append_slots = NULL;
  delete [] log_Append_slot_of_thread;
  log_Append_slot_of_thread = NULL;
  log_Append_used_count = 0;
  log_Append_slot_count = 0;
}

static inline void
log_lsa_align (LOG_LSA_UNPACKED &lsa)
{
  int offset = DB_ALIGN ((int) lsa.offset, DOUBLE_ALIGNMENT);

  if (offset >= (int) LOGAREA_SIZE)
    {
      lsa.pageid++;
      offset = 0;
    }
  lsa.offset = (std::int16_t) offset;
}

static inline void
log_lsa_skip_page_end (LOG_LSA_UNPACKED &lsa, int length)
{
  if ((int) lsa.offset + length >= (int) LOGAREA_SIZE)
    {
      lsa.pageid++;
      lsa.offset = 0;
    }
}

static inline void
log_lsa_add_align (LOG_LSA_UNPACKED &lsa, int length)
{
  int end = (int) lsa.offset + length;

  if (end >= (int) LOGAREA_SIZE)
    {
      lsa.pageid += end / (int) LOGAREA_SIZE;
      end %= (int) LOGAREA_SIZE;
    }
  lsa.offset = (std::int16_t) end;
  log_lsa_align (lsa);
}

static LOG_LSA
log_counter_to_lsa (std::uint64_t counter)
{
  return LOG_LSA ((std::int64_t) (counter / (std::uint64_t) LOGAREA_SIZE),
		  (std::int16_t) (counter % (std::uint64_t) LOGAREA_SIZE));
}

static std::uint64_t
log_lsa_to_counter (const LOG_LSA &lsa)
{
  return lsa.is_null () ? 0 : (std::uint64_t) lsa.pageid * (std::uint64_t) LOGAREA_SIZE + (std::uint64_t) lsa.offset;
}

/* where a record starts whose place starts at counter */
static LOG_LSA
log_counter_to_start (std::uint64_t counter)
{
  LOG_LSA_UNPACKED lsa = log_counter_to_lsa (counter);

  log_lsa_skip_page_end (lsa, sizeof (LOG_RECORD_HEADER));
  return (LOG_LSA) lsa;
}

/* the counter without the bit of the gate */
static std::uint64_t
log_append_get_counter ()
{
  const LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  int count = 0;

  for (;;)
    {
      std::uint64_t counter = prior.counter.load (std::memory_order_acquire);

      if ((counter & LOG_COUNTER_CLOSED) == 0)
	{
	  return counter;
	}
      counter = prior.gate_end.load (std::memory_order_acquire);
      if (counter != LOG_COUNTER_NONE)
	{
	  return counter;
	}
      /* the owner is between two stores of close or open */
      log_append_pause (count);
    }
}

LOG_LSA
log_append_get_prior_lsa ()
{
  return log_counter_to_start (log_append_get_counter ());
}

void
log_append_reset_prior_lsa (const LOG_LSA &lsa)
{
  assert (log_Gl.prior_info.gate_owner.load () == NULL);
  for (size_t i = 0; i < log_Append_slot_count; i++)
    {
      /* the end of the log can go back at a restart */
      assert (log_Append_slots[i].lsa.load ().is_null ());
      log_Append_slots[i].last_end_lsa = LOG_LSA (0, 0);
    }
  log_Gl.prior_info.counter.store (log_lsa_to_counter (lsa));
}

/* the bytes of a record without the gaps at the end of a page */
static std::uint64_t
log_append_get_size (const LOG_PRIOR_NODE *node)
{
  return (DB_ALIGN (sizeof (LOG_RECORD_HEADER), DOUBLE_ALIGNMENT) + DB_ALIGN (node->data_header_length, DOUBLE_ALIGNMENT)
	  + DB_ALIGN (node->ulength, DOUBLE_ALIGNMENT) + DB_ALIGN (node->rlength, DOUBLE_ALIGNMENT));
}

/* where the last byte of a record ends when it starts at start */
static LOG_LSA
log_append_get_end (const LOG_PRIOR_NODE *node, const LOG_LSA &start)
{
  LOG_LSA_UNPACKED lsa = start;

  assert ((int) lsa.offset + (int) sizeof (LOG_RECORD_HEADER) < (int) LOGAREA_SIZE);
  log_lsa_add_align (lsa, sizeof (LOG_RECORD_HEADER));
  log_lsa_skip_page_end (lsa, node->data_header_length);
  log_lsa_add_align (lsa, node->data_header_length);
  log_lsa_add_align (lsa, node->ulength);
  log_lsa_add_align (lsa, node->rlength);
  return (LOG_LSA) lsa;
}

/* the last page that has a byte below end */
static inline LOG_PAGEID
log_append_last_page (const LOG_LSA &end)
{
  return end.offset > 0 ? end.pageid : end.pageid - 1;
}

/*
 * log_append_wait_flush - wait until a flush, or the thread that has the gate, may have made cond () true
 *
 * NOTE: A thread that has LOG_CS, and every thread while there is no flush daemon, flushes by itself: the flush needs LOG_CS
 *	 and nothing else that an appender can hold.
 */
template <typename Cond>
static void
log_append_wait_flush (THREAD_ENTRY *thread_p, Cond cond)
{
  perfmon_inc_stat (thread_p, PSTAT_PRIOR_LSA_LIST_MAXED);

#if defined (SERVER_MODE)
  if (!LOG_CS_OWN_WRITE_MODE (thread_p) && BO_IS_SERVER_RESTARTED () && log_is_log_flush_daemon_available ())
    {
      const LOG_LSA last_lsa = log_append_get_prior_lsa ();

      /* the checkpoint asks for the transaction table with LOG_CS held */
      assert (csect_check_own (thread_p, CSECT_TRAN_TABLE) == 0);

      std::unique_lock<std::mutex> ulock (log_Gl.prior_info.flushed_mutex);
      if (!cond ())
	{
	  log_wakeup_log_flush_daemon_for_full_prior_list (thread_p, &last_lsa);
	  log_Gl.prior_info.flushed_cond.wait_for (ulock, std::chrono::milliseconds (10));
	}
      return;
    }
#endif /* SERVER_MODE */

  LOG_CS_ENTER (thread_p);
  logpb_flush_pages_direct (thread_p);
  LOG_CS_EXIT (thread_p);
}

void
log_append_set_free_pages (LOG_PAGEID end_free_pageid)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;

  prior.end_free_pageid.store (end_free_pageid, std::memory_order_release);
  {
    std::lock_guard<std::mutex> guard (prior.flushed_mutex);
  }
  prior.flushed_cond.notify_all ();
}

void
log_append_wait_free_page (THREAD_ENTRY *thread_p, LOG_PAGEID pageid)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  const auto is_free = [&prior, pageid] { return pageid < prior.end_free_pageid.load (std::memory_order_acquire); };

  if (is_free ())
    {
      return;
    }
  prior.slot_waiter_count.fetch_add (1);
  do
    {
      log_append_wait_flush (thread_p, is_free);
    }
  while (!is_free ());
  prior.slot_waiter_count.fetch_sub (1);
}

/* until the counter is open. The caller has no place, and its line is empty */
static void
log_append_wait_gate (THREAD_ENTRY *thread_p)
{
  const auto is_open = [] { return (log_Gl.prior_info.counter.load (std::memory_order_acquire) & LOG_COUNTER_CLOSED) == 0; };

  while (!is_open ())
    {
      log_append_wait_flush (thread_p, is_open);
    }
}

void
log_append_close_gate (THREAD_ENTRY *thread_p)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;

  /* the owner may wait for a flush, which a thread with LOG_CS has to do itself */
  while (!prior.gate_mutex.try_lock ())
    {
      log_append_wait_flush (thread_p, [&prior] { return prior.gate_owner.load () == NULL; });
    }
  assert (prior.gate_owner.load () == NULL);
  prior.gate_owner.store (thread_p);
  prior.gate_end.store (prior.counter.exchange (LOG_COUNTER_CLOSED));
}

void
log_append_open_gate ()
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  const std::uint64_t end = prior.gate_end.load ();

  prior.readable_lsa.store (NULL_LSA);
  prior.gate_end.store (LOG_COUNTER_NONE);
  prior.gate_owner.store (NULL);
  /* what the others added is gone with this store */
  prior.counter.store (end);
  prior.gate_mutex.unlock ();
  {
    std::lock_guard<std::mutex> guard (prior.flushed_mutex);
  }
  prior.flushed_cond.notify_all ();
}

/* the lowest address that is not copied yet, end when there is none below it */
static LOG_LSA
log_append_get_lowest (LOG_LSA end)
{
  const int count = log_Append_used_count.load (std::memory_order_acquire);

  for (int i = 0; i < count; i++)
    {
      const LOG_LSA lsa = log_Append_slots[i].lsa.load (std::memory_order_acquire);

      if (!lsa.is_null () && lsa < end)
	{
	  end = lsa;
	}
    }
  return end;
}

void
log_append_pause (int &count)
{
  if (++count < 1000)
    {
#if defined (__x86_64__) || defined (__i386__)
      __builtin_ia32_pause ();
#endif
    }
  else
    {
      std::this_thread::yield ();
    }
}

LOG_LSA
log_append_wait_copied (THREAD_ENTRY *thread_p, const LOG_LSA &lsa)
{
  LOG_LSA copied_lsa = log_Gl.append.get_copied_lsa ();
  int count = 0;

  if (lsa < copied_lsa || log_Append_slots == NULL || log_Gl.append.log_pgptr == NULL)
    {
      return copied_lsa;
    }

  /* the counter first: see log_append_slot */
  const LOG_LSA end_lsa = log_append_get_prior_lsa ();
  const LOG_LSA readable_lsa = log_Gl.prior_info.readable_lsa.load ();
  const LOG_LSA limit = (!readable_lsa.is_null () && readable_lsa < end_lsa) ? readable_lsa : end_lsa;

  for (;;)
    {
      const LOG_LSA lowest = log_append_get_lowest (limit);

      if (lowest == limit || lsa < lowest)
	{
	  log_Gl.append.advance_copied_lsa (lowest);
	  return log_Gl.append.get_copied_lsa ();
	}
      log_append_pause (count);
      if (count % 1000 == 0 && LOG_CS_OWN_WRITE_MODE (thread_p))
	{
	  /* the copy can wait for the slot of its page, and nobody else can flush */
	  logpb_flush_pages_direct (thread_p);
	}
    }
}

/*
 * log_append_wait_all_copied - until every record that has a place is whole and its transaction has its address
 *
 * NOTE: The caller has the gate, so there is no new one. With LOG_CS it flushes, because a copy may wait for that.
 */
void
log_append_wait_all_copied (THREAD_ENTRY *thread_p)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  int count = 0;

  assert (prior.gate_owner.load () == thread_p);

  const LOG_LSA end_lsa = log_append_get_prior_lsa ();

  while (log_append_get_lowest (end_lsa) != end_lsa)
    {
      log_append_pause (count);
      if (count % 1000 == 0 && LOG_CS_OWN_WRITE_MODE (thread_p))
	{
	  logpb_flush_pages_direct (thread_p);
	}
    }
}

void
log_append_get_flush_target (LOG_LSA &end_lsa, LOG_LSA &long_lsa)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  int count = 0;

  for (bool is_last = false;; is_last = true)
    {
      {
	std::lock_guard<std::mutex> guard (prior.long_mutex);

	long_lsa = prior.long_lsa;
	end_lsa = log_append_get_prior_lsa ();
	if (is_last)
	  {
	    end_lsa = log_append_get_lowest (end_lsa);
	  }
      }
      if (is_last)
	{
	  break;
	}
      /* The copies below end_lsa end soon, and who waits for this flush waits for them. Not without an end: a copy can be
       * long, its thread can have lost its CPU, or be this one after a fatal error. And not at all when a copy waits for a
       * slot, which only the end of this flush gives. */
      while (log_append_get_lowest (end_lsa) != end_lsa && count < 3000)
	{
	  log_append_pause (count);
	  if (prior.slot_waiter_count.load (std::memory_order_relaxed) > 0)
	    {
	      count = 3000;
	    }
	}
      if (count < 3000)
	{
	  break;
	}
    }

  if (end_lsa < log_Gl.append.get_nxio_lsa ())
    {
      /* a thread has only the lower bound in its line */
      end_lsa = log_Gl.append.get_nxio_lsa ();
    }
  if (!long_lsa.is_null ())
    {
      if (end_lsa <= long_lsa)
	{
	  /* the long record itself is not in this flush */
	  long_lsa = NULL_LSA;
	}
      else if (log_Gl.append.get_nxio_lsa () < long_lsa)
	{
	  /* first what is before it: the end of the log on disk stays at its start until it is whole */
	  end_lsa = long_lsa;
	  long_lsa = NULL_LSA;
	}
    }
}

/*
 * log_append_walk - link the records up to end_lsa, which is the start of a record; all of them are whole in the buffer
 *
 * return: the last record before end_lsa
 *
 *   end_lsa(in): NULL_LSA: no record is new
 *   oldest_visible(in): the global oldest visible MVCCID, read before prior_lsa
 *   prior_lsa(in):
 *
 * NOTE: With LOG_CS, before the pages are written.
 *	 A vacuum block needs a lower bound of the MVCCIDs in it and in every later block, and it may not fall from block to
 *	 block. A record that gets its place after oldest_visible was read has no lower MVCCID, since its transaction was
 *	 active or not born then. So oldest_visible is a bound for the records from prior_lsa on.
 */
LOG_LSA
log_append_walk (THREAD_ENTRY *thread_p, const LOG_LSA &end_lsa, MVCCID oldest_visible, const LOG_LSA &prior_lsa)
{
  /* a few records of usual length ahead: another CPU has just written them */
  constexpr int PREFETCH_DISTANCE = 1024;
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  LOG_PAGEID pageid = NULL_PAGEID;
  char *area = NULL;

  std::lock_guard<std::mutex> guard (prior.walk_mutex);

  if (prior.next_bound_lsa <= prior.walked_lsa)
    {
      prior.oldest_bound = prior.next_oldest_bound;
      prior.next_oldest_bound = oldest_visible;
      prior.next_bound_lsa = prior_lsa;
    }

  while (prior.walked_lsa < end_lsa)
    {
      const LOG_LSA lsa = prior.walked_lsa;

      if (pageid != lsa.pageid)
	{
	  pageid = lsa.pageid;
	  area = logpb_get_append_area (pageid);
	}

      LOG_RECORD_HEADER *header = (LOG_RECORD_HEADER *) (area + lsa.offset);
      LOG_LSA_UNPACKED data_lsa = lsa;

      __builtin_prefetch ((char *) header + PREFETCH_DISTANCE, 1);
      __builtin_prefetch ((char *) header + PREFETCH_DISTANCE + 64, 1);

      log_lsa_add_align (data_lsa, sizeof (LOG_RECORD_HEADER));
      log_lsa_skip_page_end (data_lsa, prior_lsa_get_data_header_length (header->type));
      log_append_link_flushed (thread_p, header, (data_lsa.pageid == pageid ? area
			       : logpb_get_append_area (data_lsa.pageid)) + data_lsa.offset, lsa);
    }
  assert (end_lsa.is_null () || prior.walked_lsa == end_lsa || !prior.long_lsa.is_null ());
  return prior.walked_back_lsa;
}

/*
 * log_append_set_places - give the records their addresses, one after the other from start
 *
 * return: where the last byte ends
 *
 * NOTE: forw_lsa of the last record is what follows directly. The caller moves it when the place has more bytes.
 */
static std::uint64_t
log_append_set_places (LOG_PRIOR_NODE *const *nodes, int count, std::uint64_t start)
{
  for (int i = 0; i < count; i++)
    {
      nodes[i]->start_lsa = log_counter_to_start (start);
      start = log_lsa_to_counter (log_append_get_end (nodes[i], nodes[i]->start_lsa));
      nodes[i]->log_header.forw_lsa = log_counter_to_start (start);
    }
  return start;
}

/*
 * log_append_link - link a record to the last one of its transaction, and keep its address there where it is needed
 *
 *   node(in/out): with its address
 *   tdes(in/out):
 *
 * NOTE: Without a lock: one thread appends for a transaction at a time, and only the checkpoint reads these fields from
 *	 outside. The line of the thread is set, or it has the gate, so the checkpoint waits: log_append_wait_all_copied ().
 *	 The main system transaction belongs to several threads: with system_tran_mutex from before the place.
 */
static void
log_append_link (LOG_PRIOR_NODE *node, LOG_TDES *tdes)
{
  const LOG_LSA start_lsa = node->start_lsa;

  node->log_header.trid = tdes->trid;

  /*
   * Link the record with the previous transaction record for quick undos.
   * Link the record backward for backward traversal of the log.
   */
  if (tdes->is_system_worker_transaction () && !tdes->is_under_sysop ())
    {
      // lose the link to previous record
      LSA_SET_NULL (&node->log_header.prev_tranlsa);
      LSA_SET_NULL (&tdes->head_lsa);
      LSA_SET_NULL (&tdes->tail_lsa);
    }
  else
    {
      assert (tdes->tail_lsa.is_null () || tdes->tail_lsa < start_lsa);
      LSA_COPY (&node->log_header.prev_tranlsa, &tdes->tail_lsa);

      LSA_COPY (&tdes->tail_lsa, &start_lsa);

      /*
       * Is this the first log record of transaction ?
       */
      if (LSA_ISNULL (&tdes->head_lsa))
	{
	  LSA_COPY (&tdes->head_lsa, &tdes->tail_lsa);
	}

      LSA_COPY (&tdes->undo_nxlsa, &start_lsa);
    }

  /* the flush sets it: log_append_walk () */
  LSA_SET_NULL (&node->log_header.back_lsa);

  if (node->log_header.type == LOG_SYSOP_START_POSTPONE)
    {
      /* we need the system operation start postpone LSA for recovery.
       * at the same time, tdes->rcv.atomic_sysop_start_lsa must be reset if it was inside this system op. */
      LOG_REC_SYSOP_START_POSTPONE *sysop_start_postpone = NULL;

      assert (LSA_ISNULL (&tdes->rcv.sysop_start_postpone_lsa));
      tdes->rcv.sysop_start_postpone_lsa = start_lsa;

      sysop_start_postpone = (LOG_REC_SYSOP_START_POSTPONE *) node->data_header;
      if (LSA_LT (&sysop_start_postpone->sysop_end.lastparent_lsa, &tdes->rcv.atomic_sysop_start_lsa))
	{
	  /* atomic system operation finished. */
	  LSA_SET_NULL (&tdes->rcv.atomic_sysop_start_lsa);
	}

      /* for correct checkpoint, this state change must be done before the line of the thread is cleared */
      tdes->state = TRAN_UNACTIVE_TOPOPE_COMMITTED_WITH_POSTPONE;
    }
  else if (node->log_header.type == LOG_SYSOP_END
	   && ((LOG_REC_SYSOP_END *) node->data_header)->type != LOG_SYSOP_END_LOGICAL_MVCC_UNDO)
    {
      /* reset tdes->rcv.sysop_start_postpone_lsa and tdes->rcv.atomic_sysop_start_lsa, if this system op is not nested.
       * we'll use lastparent_lsa to check if system op is nested or not. */
      LOG_REC_SYSOP_END *sysop_end = NULL;

      sysop_end = (LOG_REC_SYSOP_END *) node->data_header;
      if (!LSA_ISNULL (&tdes->rcv.atomic_sysop_start_lsa)
	  && LSA_LT (&sysop_end->lastparent_lsa, &tdes->rcv.atomic_sysop_start_lsa))
	{
	  /* atomic system operation finished. */
	  LSA_SET_NULL (&tdes->rcv.atomic_sysop_start_lsa);
	}
      if (!LSA_ISNULL (&tdes->rcv.sysop_start_postpone_lsa)
	  && LSA_LT (&sysop_end->lastparent_lsa, &tdes->rcv.sysop_start_postpone_lsa))
	{
	  /* atomic system operation finished. */
	  LSA_SET_NULL (&tdes->rcv.sysop_start_postpone_lsa);
	}
    }
  else if (node->log_header.type == LOG_COMMIT_WITH_POSTPONE
	   || node->log_header.type == LOG_COMMIT_WITH_POSTPONE_OBSOLETE)
    {
      /* we need the commit with postpone LSA for recovery */
      tdes->rcv.tran_start_postpone_lsa = start_lsa;
    }
  else if (node->log_header.type == LOG_SYSOP_ATOMIC_START)
    {
      /* same as with system op start postpone, we need to save these log records lsa */
      assert (LSA_ISNULL (&tdes->rcv.atomic_sysop_start_lsa));
      tdes->rcv.atomic_sysop_start_lsa = start_lsa;
    }
  else if (node->log_header.type == LOG_COMMIT || node->log_header.type == LOG_ABORT)
    {
      /* mark the commit/abort in the transaction,  */
      assert (tdes->commit_abort_lsa.is_null ());
      LSA_COPY (&tdes->commit_abort_lsa, &start_lsa);
    }
}

/*
 * log_append_long_record - append a record that takes more than half of the log page buffer, page by page
 *
 * NOTE: The caller has closed the gate, so the thread may wait between two pages. The end of the log on disk stays at the
 *	 start of the record until it is whole, and the pages behind the first one go to disk before that, which frees their
 *	 slots. The first page is kept aside by the flush.
 */
static void
log_append_long_record (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *node, LOG_TDES *tdes)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  log_append_slot &slot = log_append_get_slot (thread_p);
  LOG_LSA end_lsa;

  assert (prior.gate_owner.load () == thread_p);

  const std::uint64_t end = log_append_set_places (&node, 1, prior.gate_end.load ());

  end_lsa = node->log_header.forw_lsa;
  {
    std::lock_guard<std::mutex> guard (prior.long_mutex);

    prior.long_lsa = node->start_lsa;
    prior.readable_lsa.store (node->start_lsa);
  }
  {
    std::unique_lock<std::mutex> system_lock (prior.system_tran_mutex, std::defer_lock);

    if (tdes->is_system_main_transaction ())
      {
	system_lock.lock ();
      }
    log_append_link (node, tdes);
  }

  /* The first pages of the record leave the buffer before it is whole, so the walk of the flush can not link it. Nobody else
   * appends now: when everything before it is on disk, the walk is here. */
  const auto is_next = [&prior, node] { return log_Gl.append.get_nxio_lsa () >= node->start_lsa; };
  while (!is_next ())
    {
      log_append_wait_flush (thread_p, is_next);
    }
  {
    std::lock_guard<std::mutex> guard (prior.walk_mutex);
    log_append_link_flushed (thread_p, &node->log_header, node->data_header, node->start_lsa);
  }

  const auto open_page = [&] (LOG_PAGEID pageid)
  {
    /* the page before is whole */
    slot.lsa.store (NULL_LSA, std::memory_order_release);
    log_append_wait_free_page (thread_p, pageid);

    std::lock_guard<std::mutex> guard (prior.long_mutex);
    const LOG_LSA from = log_append_get_prior_lsa ();
    const LOG_LSA next_page (pageid + 1, 0);

    logpb_open_append_pages (thread_p, from, end_lsa < next_page ? end_lsa : next_page, node->tde_encrypted);
    slot.lsa.store (from, std::memory_order_relaxed);
    prior.gate_end.store (end_lsa < next_page ? end : log_lsa_to_counter (next_page));
  };

  /* by reference: a copy of so many captures would ask for memory */
  const std::function<void (LOG_PAGEID)> begin_page = std::cref (open_page);

  begin_page (node->start_lsa.pageid);
  logpb_write_record (node, &begin_page);
  slot.lsa.store (NULL_LSA, std::memory_order_release);

  {
    std::lock_guard<std::mutex> guard (prior.long_mutex);
    prior.long_lsa = NULL_LSA;
  }

  /* its first page is not in the buffer any more: nobody reads the record before it is on disk */
  const auto is_flushed = [&end_lsa] { return log_Gl.append.get_nxio_lsa () >= end_lsa; };
  while (!is_flushed ())
    {
      log_append_wait_flush (thread_p, is_flushed);
    }
  prior.readable_lsa.store (NULL_LSA);
}

/* an empty record needs this much, wherever its place starts: a gap at the end of a page and its header, each up to 32 bytes */
static constexpr std::uint64_t LOG_MIN_PLACE = 64;
static_assert (sizeof (LOG_RECORD_HEADER) == 32, "see LOG_MIN_PLACE");

/* A place, and what is in it: an empty record, or the records of the caller and then maybe an empty one. */
struct log_append_place
{
  std::uint64_t start;
  std::uint64_t end;
};

/*
 * log_append_take_place - take the place for records that come together
 *
 * return: false: the gate is closed, and the records have no place. empty can be there also then
 *
 *   slot(in/out): the line of the thread: empty at the call
 *   nodes(in/out), count(in):
 *   size(in): the sum of log_append_get_size ()
 *   empty(in/out): not NULL: a place that was taken before and has to become an empty record. start == end: there is none
 *   place(out): the place of the records
 *   nodes_end(out): where the last byte of the records ends
 */
static bool
log_append_take_place (log_append_slot &slot, LOG_PRIOR_NODE *const *nodes, int count, std::uint64_t size,
		       log_append_place &empty, log_append_place &place, std::uint64_t &nodes_end)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;

  /* before the fetch_add, which publishes it: who sees the new counter sees that a record may not be whole */
  slot.lsa.store (slot.last_end_lsa, std::memory_order_relaxed);

  size = MAX (size, LOG_MIN_PLACE);
  place.start = prior.counter.fetch_add (size, std::memory_order_acq_rel);
  if ((place.start & LOG_COUNTER_CLOSED) != 0)
    {
      slot.lsa.store (NULL_LSA, std::memory_order_release);
      return false;
    }
  place.end = place.start + size;
  slot.last_end_lsa = log_counter_to_start (place.end);
  slot.lsa.store (log_counter_to_start (place.start), std::memory_order_release);

  nodes_end = log_append_set_places (nodes, count, place.start);
  if (nodes_end <= place.end)
    {
      return true;
    }

  /* The end of a page would cut a header, so there is a gap and the place is too small. A second one of the same size could have the
   * same fault for ever: when the size is that of a page, it starts at the same offset. So this one has room for a gap at each
   * page that it can touch, and for an empty record in what is left. */
  empty = place;
  size += (size / (std::uint64_t) LOGAREA_SIZE + 2) * (sizeof (LOG_RECORD_HEADER) + LOG_DATA_HEADER_MAX_SIZE) +
	  LOG_MIN_PLACE;
  place.start = prior.counter.fetch_add (size, std::memory_order_acq_rel);
  if ((place.start & LOG_COUNTER_CLOSED) != 0)
    {
      return false;
    }
  place.end = place.start + size;
  slot.last_end_lsa = log_counter_to_start (place.end);
  nodes_end = log_append_set_places (nodes, count, place.start);
  assert (nodes_end + LOG_MIN_PLACE <= place.end);
  return true;
}

/* fill a place, or the rest of one, with an empty record */
static void
log_append_write_empty (THREAD_ENTRY *thread_p, std::uint64_t start, std::uint64_t end)
{
  const LOG_LSA start_lsa = log_counter_to_start (start);
  const LOG_LSA forw_lsa = log_counter_to_start (end);

  logpb_open_append_pages (thread_p, start_lsa, forw_lsa, false);
  logpb_write_empty_record (start_lsa, forw_lsa);
}

/*
 * prior_lsa_next_record_group - append records of one transaction with nothing of others between them
 */
void
prior_lsa_next_record_group (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *const *nodes, int count, log_tdes *tdes,
			     const std::function<void ()> *before, const std::function<void ()> *after)
{
  LOG_PRIOR_LSA_INFO &prior = log_Gl.prior_info;
  std::uint64_t size = 0;

  assert (count > 0);
  if (thread_p == NULL)
    {
      thread_p = thread_get_thread_entry_info ();
    }

  log_append_slot &slot = log_append_get_slot (thread_p);
  assert (slot.lsa.load ().is_null ());

  const bool has_gate = prior.gate_owner.load (std::memory_order_relaxed) == thread_p;
  std::unique_lock<std::mutex> order_lock (prior.commit_order_mutex, std::defer_lock);
  if (before != NULL)
    {
      if (!has_gate)
	{
	  order_lock.lock ();
	}
      (*before) ();
    }

  for (int i = 0; i < count; i++)
    {
      size += log_append_get_size (nodes[i]);
    }
  if ((LOG_PAGEID) (size / (std::uint64_t) LOGAREA_SIZE) + 1 >= log_Append_half_pages)
    {
      /* too much to have in the buffer at one time */
      if (!has_gate)
	{
	  log_append_close_gate (thread_p);
	}
      if (count == 1)
	{
	  log_append_long_record (thread_p, nodes[0], tdes);
	}
      else
	{
	  for (int i = 0; i < count; i++)
	    {
	      prior_lsa_next_record_group (thread_p, &nodes[i], 1, tdes, NULL, NULL);
	    }
	}
      if (after != NULL)
	{
	  (*after) ();
	}
      if (!has_gate)
	{
	  log_append_open_gate ();
	}
      tdes->num_log_records_written += (count == 1) ? 1 : 0;
      return;
    }

  /* The records of the main system transaction are linked in the order of their places. Its lock is not held during a wait: the
   * thread that has to flush can want it. */
  std::unique_lock<std::mutex> system_lock (prior.system_tran_mutex, std::defer_lock);
  const bool is_system_main = tdes->is_system_main_transaction ();
  log_append_place empty = { 0, 0 };
  log_append_place place;
  std::uint64_t nodes_end;

  if (is_system_main)
    {
      system_lock.lock ();
    }
  if (has_gate)
    {
      place.start = prior.gate_end.load (std::memory_order_relaxed);
      place.end = nodes_end = log_append_set_places (nodes, count, place.start);
      slot.lsa.store (nodes[0]->start_lsa, std::memory_order_relaxed);
      slot.last_end_lsa = log_counter_to_start (place.end);
      prior.gate_end.store (place.end, std::memory_order_release);
    }
  else
    {
      while (!log_append_take_place (slot, nodes, count, size, empty, place, nodes_end))
	{
	  if (is_system_main)
	    {
	      system_lock.unlock ();
	    }
	  if (empty.start != empty.end)
	    {
	      /* the owner of the gate can wait for this place */
	      log_append_write_empty (thread_p, empty.start, empty.end);
	      slot.lsa.store (NULL_LSA, std::memory_order_release);
	      empty.end = empty.start;
	    }
	  log_append_wait_gate (thread_p);
	  if (is_system_main)
	    {
	      system_lock.lock ();
	    }
	}
    }

  /* what is left is the end of the last record, or an empty one when a second place was taken */
  const bool has_rest = empty.start != empty.end;
  if (!has_rest)
    {
      nodes[count - 1]->log_header.forw_lsa = log_counter_to_start (place.end);
    }
  for (int i = 0; i < count; i++)
    {
      log_append_link (nodes[i], tdes);
    }
  if (is_system_main)
    {
      system_lock.unlock ();
    }
  if (after != NULL)
    {
      (*after) ();
      if (order_lock.owns_lock ())
	{
	  order_lock.unlock ();
	}
    }

  /* From here on the thread waits for slots. Each record that is whole leaves the line at once: the flush has to write it before
   * it can free the slots for the next one. */
  if (has_rest)
    {
      log_append_write_empty (thread_p, empty.start, empty.end);
      slot.lsa.store (nodes[0]->start_lsa, std::memory_order_release);
    }
  for (int i = 0; i < count; i++)
    {
      logpb_open_append_pages (thread_p, nodes[i]->start_lsa, nodes[i]->log_header.forw_lsa, nodes[i]->tde_encrypted);
      logpb_write_record (nodes[i], NULL);
      if (i + 1 < count || has_rest)
	{
	  slot.lsa.store (nodes[i]->log_header.forw_lsa, std::memory_order_release);
	}
    }
  if (has_rest)
    {
      log_append_write_empty (thread_p, nodes_end, place.end);
    }
  slot.lsa.store (NULL_LSA, std::memory_order_release);

  tdes->num_log_records_written += count;
  perfmon_add_stat (thread_p, PSTAT_LOG_NUM_APPENDRECS, count);

#if defined (SERVER_MODE)
  const LOG_PAGEID last_pageid = log_append_last_page (log_counter_to_lsa (place.end));

  if (last_pageid != nodes[0]->start_lsa.pageid
      && last_pageid + log_Append_half_pages >= prior.end_free_pageid.load (std::memory_order_relaxed)
      && BO_IS_SERVER_RESTARTED ())
    {
      /* half of the buffer waits for the disk: begin before somebody has to wait */
      log_wakeup_log_flush_daemon_for_full_prior_list (thread_p, &nodes[0]->start_lsa);
    }
#endif /* SERVER_MODE */
}

LOG_LSA
prior_lsa_next_record (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *node, log_tdes *tdes)
{
  prior_lsa_next_record_group (thread_p, &node, 1, tdes, NULL, NULL);
  return node->start_lsa;
}

int
prior_set_tde_encrypted (log_prior_node *node, LOG_RCVINDEX recvindex)
{
  if (!tde_is_loaded())
    {
      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_TDE_CIPHER_IS_NOT_LOADED, 0);
      return ER_TDE_CIPHER_IS_NOT_LOADED;
    }

  tde_er_log ("prior_set_tde_encrypted(): rcvindex = %s\n",
	      recvindex == RV_NOT_DEFINED ? "RV_NOT_DEFINED" : rv_rcvindex_string (recvindex));

  node->tde_encrypted = true;

  return NO_ERROR;
}

bool
prior_is_tde_encrypted (const log_prior_node *node)
{
  return node->tde_encrypted;
}

LOG_ZIP *
log_append_get_zip_undo (THREAD_ENTRY *thread_p)
{
#if defined (SERVER_MODE)
  if (thread_p == NULL)
    {
      thread_p = thread_get_thread_entry_info ();
    }

  if (thread_p == NULL)
    {
      return NULL;
    }
  else
    {
      if (thread_p->log_zip_undo == NULL)
	{
	  thread_p->log_zip_undo = log_zip_alloc (IO_PAGESIZE);
	}
      return (LOG_ZIP *) thread_p->log_zip_undo;
    }
#else
  return log_zip_undo;
#endif
}

LOG_ZIP *
log_append_get_unzip_undo (THREAD_ENTRY *thread_p)
{
#if defined (SERVER_MODE)
  if (thread_p == NULL)
    {
      thread_p = thread_get_thread_entry_info ();
    }

  if (thread_p == NULL)
    {
      return NULL;
    }
  else
    {
      if (thread_p->log_unzip_undo == NULL)
	{
	  thread_p->log_unzip_undo = log_zip_alloc (IO_PAGESIZE);
	}
      return (LOG_ZIP *) thread_p->log_unzip_undo;
    }
#else
  if (log_unzip_undo == NULL)
    {
      log_unzip_undo = log_zip_alloc (IO_PAGESIZE);
    }
  return log_unzip_undo;
#endif
}

LOG_ZIP *
log_append_get_zip_redo (THREAD_ENTRY *thread_p)
{
#if defined (SERVER_MODE)
  if (thread_p == NULL)
    {
      thread_p = thread_get_thread_entry_info ();
    }

  if (thread_p == NULL)
    {
      return NULL;
    }
  else
    {
      if (thread_p->log_zip_redo == NULL)
	{
	  thread_p->log_zip_redo = log_zip_alloc (IO_PAGESIZE);
	}
      return (LOG_ZIP *) thread_p->log_zip_redo;
    }
#else
  return log_zip_redo;
#endif
}

/*
 * log_append_realloc_data_ptr -
 *
 * return:
 *
 *   data_length(in):
 *   length(in):
 *
 * NOTE:
 */
static bool
log_append_realloc_data_ptr (THREAD_ENTRY *thread_p, int length)
{
  char *data_ptr;
  int alloc_len;
#if defined (SERVER_MODE)
  if (thread_p == NULL)
    {
      thread_p = thread_get_thread_entry_info ();
    }

  if (thread_p == NULL)
    {
      return false;
    }

  if (thread_p->log_data_length < length)
    {
      alloc_len = ((int) CEIL_PTVDIV (length, IO_PAGESIZE)) * IO_PAGESIZE;

      data_ptr = (char *) realloc (thread_p->log_data_ptr, alloc_len);
      if (data_ptr == NULL)
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, (size_t) alloc_len);
	  if (thread_p->log_data_ptr)
	    {
	      free_and_init (thread_p->log_data_ptr);
	    }
	  thread_p->log_data_length = 0;
	  return false;
	}
      else
	{
	  thread_p->log_data_ptr = data_ptr;
	  thread_p->log_data_length = alloc_len;
	}
    }
  return true;
#else
  if (log_data_length < length)
    {
      alloc_len = ((int) CEIL_PTVDIV (length, IO_PAGESIZE)) * IO_PAGESIZE;

      data_ptr = (char *) realloc (log_data_ptr, alloc_len);
      if (data_ptr == NULL)
	{
	  er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1, (size_t) alloc_len);
	  if (log_data_ptr)
	    {
	      free_and_init (log_data_ptr);
	    }
	  log_data_length = 0;
	  return false;
	}
      else
	{
	  log_data_ptr = data_ptr;
	  log_data_length = alloc_len;
	}
    }

  return true;
#endif
}

/*
 * log_append_get_data_ptr  -
 *
 * return:
 *
 */
static char *
log_append_get_data_ptr (THREAD_ENTRY *thread_p)
{
#if defined (SERVER_MODE)
  if (thread_p == NULL)
    {
      thread_p = thread_get_thread_entry_info ();
    }

  if (thread_p == NULL)
    {
      return NULL;
    }
  else
    {
      if (thread_p->log_data_ptr == NULL)
	{
	  thread_p->log_data_length = IO_PAGESIZE * 2;
	  thread_p->log_data_ptr = (char *) malloc (thread_p->log_data_length);

	  if (thread_p->log_data_ptr == NULL)
	    {
	      thread_p->log_data_length = 0;
	      er_set (ER_ERROR_SEVERITY, ARG_FILE_LINE, ER_OUT_OF_VIRTUAL_MEMORY, 1,
		      (size_t) thread_p->log_data_length);
	    }
	}
      return thread_p->log_data_ptr;
    }
#else
  return log_data_ptr;
#endif
}
