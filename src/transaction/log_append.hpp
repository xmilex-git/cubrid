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

//
// log_append - creating & appending log records
//

#ifndef _LOG_APPEND_HPP_
#define _LOG_APPEND_HPP_

#if !defined (SERVER_MODE) && !defined (SA_MODE)
#error Wrong module
#endif

#include "log_lsa.hpp"
#include "log_record.hpp"
#include "log_storage.hpp"
#include "memory_alloc.h"
#include "object_representation_constants.h"
#include "recovery.h"
#include "storage_common.h"
#include "log_compress.h"

#include <atomic>
#include <condition_variable>
#include <functional>
#include <mutex>

// forward declarations
struct log_tdes;

typedef struct log_crumb LOG_CRUMB;
struct log_crumb
{
  int length;
  const void *data;
};

typedef struct log_data_addr LOG_DATA_ADDR;
struct log_data_addr
{
  using offset_type = PGLENGTH;

  const VFID *vfid;		/* File where the page belong or NULL when the page is not associated with a file */
  PAGE_PTR pgptr;
  offset_type offset;		/* Offset or slot */

  log_data_addr () = default;
  log_data_addr (const VFID *vfid, PAGE_PTR pgptr, PGLENGTH offset);
};
#define LOG_DATA_ADDR_INITIALIZER { NULL, NULL, 0 } // todo: remove me

typedef struct log_append_info LOG_APPEND_INFO;
struct log_append_info
{
  int vdes;			/* Volume descriptor of active log */
  LOG_LSA_ATOMIC nxio_lsa;	/* Lowest log sequence number which has not been written to disk (for WAL). */

  /* Every record below it is whole in the log page buffer or on disk; one at exactly this address may still be copied.
   * Moves forward only, except in LOG_RESET_APPEND_LSA (). See log_append_wait_copied (). */
  std::atomic<LOG_LSA> copied_lsa;

  /* todo - not really belonging here. should be part of page buffer. */
  LOG_LSA_ATOMIC prev_lsa;		/* Address of last append log record */
  LOG_PAGE *log_pgptr;		/* The page where the append started after the last start or reset; NULL when it did not */

  log_append_info ();
  log_append_info (const log_append_info &other);

  LOG_LSA get_nxio_lsa () const;
  void set_nxio_lsa (const LOG_LSA &next_io_lsa);
  LOG_LSA get_copied_lsa () const;
  void set_copied_lsa (const LOG_LSA &copied);
  void advance_copied_lsa (const LOG_LSA &copied);
};

/* room for the data header of every record type */
constexpr size_t LOG_DATA_HEADER_MAX_SIZE = 256;

/* A log record that is ready to be appended. It lives with its appender, mostly on the stack, and refers to the undo and
 * redo data where they are: they are copied one time, into the log page buffer. */
typedef struct log_prior_node LOG_PRIOR_NODE;
struct log_prior_node
{
  LOG_RECORD_HEADER log_header;
  LOG_LSA start_lsa;

  bool tde_encrypted;   /* whether the log page which'll contain this node has to be encrypted */

  /* data info */
  int data_header_length;
  int ulength;
  int rlength;
  int num_ucrumbs;
  int num_rcrumbs;
  const LOG_CRUMB *ucrumbs;
  const LOG_CRUMB *rcrumbs;
  LOG_CRUMB ucrumb;		/* undo and redo of one piece */
  LOG_CRUMB rcrumb;

  alignas (MAX_ALIGNMENT) char data_header[LOG_DATA_HEADER_MAX_SIZE];

  log_prior_node () {}
  log_prior_node (const log_prior_node &) = delete;	/* ucrumbs may point into the node */
  log_prior_node &operator= (const log_prior_node &) = delete;
};

/*
 * Append of a log record. The thread that makes a record writes it into the log page buffer itself:
 *   place	one fetch_add on the counter of the bytes of the log. The place is taken before the thread knows its address, so
 *		it is possible that the end of a page would cut the headers of the record. Then the place becomes an empty record
 *		(LOG_DUMMY_GENERIC), and the thread takes a second one that is large enough for each layout.
 *   slots	the slots of the pages that begin in the record, when a flush has freed them. The place can not be given back, so
 *		the thread waits as long as it takes.
 *   copy	without a lock, beside other threads: every byte from the start of the record to the start of the next one.
 *   complete	one store into the line of the thread in log_Append_slots.
 * A thread between place and complete waits only for a flush of the records before its own, and for the threads before it. So
 * the first record that is not whole always gets its slots, and then the next one. The flush may not need anything that such a
 * thread can hold (logpb_flush_all_append_pages ()).
 */
typedef struct log_prior_lsa_info LOG_PRIOR_LSA_INFO;
struct log_prior_lsa_info
{
  /* Number of bytes in the areas of the log pages up to the last place: page id * LOGAREA_SIZE + offset. While the gate is closed
   * its highest bit is set, what is added to it counts for nothing, and gate_end has the number. */
  alignas (64) std::atomic<std::uint64_t> counter;
  alignas (64) std::atomic<std::uint64_t> gate_end;

  /* From close to open no other thread gets a place. By its owner, from close to open. */
  std::mutex gate_mutex;
  std::atomic<const THREAD_ENTRY *> gate_owner;

  std::mutex
  system_tran_mutex;	/* the place and the links of a record of the main system transaction, which many threads use */

  /* The commits of an HA master and what else moves the commit order: the label, the place of the commit and the new base line
   * are one step. Before the gate; the flush never takes it. */
  std::mutex commit_order_mutex;

  std::mutex long_mutex;	/* long_lsa and the place of the pieces */
  LOG_LSA long_lsa;		/* start of a record that is appended piece by piece, until it is whole */

  LOG_LSA_ATOMIC readable_lsa;	/* not NULL: nothing from here on may be read yet, such a record is not on disk */

  /* The walk of the flush, log_append_walk (): it links the records in the order of the log before they are written. The fields
   * of log_Gl.hdr for the vacuum block belong to it. Under walk_mutex, which is the last one that a thread takes. */
  std::mutex walk_mutex;
  LOG_LSA walked_lsa;		/* the records before it are linked */
  LOG_LSA walked_back_lsa;	/* the last of them */
  MVCCID oldest_bound;		/* no later record has a lower MVCCID, except those with an explicit one */
  MVCCID next_oldest_bound;	/* the same for the records from next_bound_lsa on */
  LOG_LSA next_bound_lsa;

  /* written by the flush only */
  alignas (64) std::atomic<LOG_PAGEID> end_free_pageid;	/* the slots of the pages below it are free */
  alignas (64) std::atomic<int> slot_waiter_count;	/* threads that have a place and wait for a flush */
  std::mutex flushed_mutex;
  std::condition_variable flushed_cond;

  log_prior_lsa_info ();
};

//
// log record partial updates logging
//
using log_rv_record_flag_type = log_data_addr::offset_type;
const log_rv_record_flag_type LOG_RV_RECORD_INSERT = (log_rv_record_flag_type) 0x8000;
const log_rv_record_flag_type LOG_RV_RECORD_DELETE = 0x4000;
const log_rv_record_flag_type LOG_RV_RECORD_UPDATE_ALL = (log_rv_record_flag_type) 0xC000;
const log_rv_record_flag_type LOG_RV_RECORD_UPDATE_PARTIAL = 0x0000;
const log_rv_record_flag_type LOG_RV_RECORD_MODIFY_MASK = (log_rv_record_flag_type) 0xC000;

inline bool LOG_RV_RECORD_IS_INSERT (log_rv_record_flag_type flags);
inline bool LOG_RV_RECORD_IS_DELETE (log_rv_record_flag_type flags);
inline bool LOG_RV_RECORD_IS_UPDATE_ALL (log_rv_record_flag_type flags);
inline bool LOG_RV_RECORD_IS_UPDATE_PARTIAL (log_rv_record_flag_type flags);
inline void LOG_RV_RECORD_SET_MODIFY_MODE (log_data_addr *addr, log_rv_record_flag_type mode);
constexpr size_t LOG_RV_RECORD_UPDPARTIAL_ALIGNED_SIZE (size_t new_data_size);

void LOG_RESET_APPEND_LSA (const LOG_LSA *lsa);
void LOG_RESET_PREV_LSA (const LOG_LSA *lsa);
char *LOG_APPEND_PTR ();

bool log_prior_has_worker_log_records (THREAD_ENTRY *thread_p);
void prior_lsa_prepare_data (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *node, LOG_RECTYPE rec_type, LOG_RCVINDEX rcvindex,
			     LOG_DATA_ADDR *addr, int ulength, const char *udata, int rlength, const char *rdata);
/* explicit_mvccid: when valid, an MVCC record carries it instead of the current transaction's MVCCID.
 * Only a record appended after its transaction's MVCC info is complete needs it (RVOOS_NOTIFY_VACUUM). */
int prior_lsa_prepare_crumbs (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *node, LOG_RECTYPE rec_type, LOG_RCVINDEX rcvindex,
			      LOG_DATA_ADDR *addr, const int num_ucrumbs, const LOG_CRUMB *ucrumbs, const int num_rcrumbs,
			      const LOG_CRUMB *rcrumbs, MVCCID explicit_mvccid = MVCCID_NULL);
LOG_LSA prior_lsa_next_record (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *node, log_tdes *tdes);

/* Appends records of one transaction with nothing of others between them. before () runs before they have a place, after () when
 * their addresses are set (node->start_lsa); no other call with such functions comes between them. A caller that has closed the
 * gate has commit_order_mutex already. */
void prior_lsa_next_record_group (THREAD_ENTRY *thread_p, LOG_PRIOR_NODE *const *nodes, int count, log_tdes *tdes,
				  const std::function<void ()> *before = NULL, const std::function<void ()> *after = NULL);

/* From close to open no other thread appends. The owner may not wait for anything another appender can hold. */
void log_append_close_gate (THREAD_ENTRY *thread_p);
void log_append_open_gate ();
/* where the next record starts, if the end of a page does not cut its headers */
LOG_LSA log_append_get_prior_lsa ();
/* only while nobody appends */
void log_append_reset_prior_lsa (const LOG_LSA &lsa);
void log_append_wait_all_copied (THREAD_ENTRY *thread_p);

/* Until every record below lsa, or below the end of the log now, is copied. A copy can wait for a flush, so the caller may not
 * have LOG_CS in read mode. */
LOG_LSA log_append_wait_copied (THREAD_ENTRY *thread_p, const LOG_LSA &lsa);
/* What a flush can write now: the end of the last record that is whole, or, inside a long record, the end of its last whole
 * piece and the start of that record. */
void log_append_get_flush_target (LOG_LSA &end_lsa, LOG_LSA &long_lsa);
LOG_LSA log_append_walk (THREAD_ENTRY *thread_p, const LOG_LSA &end_lsa, MVCCID oldest_visible,
			 const LOG_LSA &prior_lsa);
void log_append_set_capacity (int npages);
void log_append_set_free_pages (LOG_PAGEID end_free_pageid);
/* until the slot of the page is free. The caller has a place in the page: it can not give up, whatever the flush does */
void log_append_wait_free_page (THREAD_ENTRY *thread_p, LOG_PAGEID pageid);
void log_append_pause (int &count);
void log_append_initialize ();
void log_append_finalize ();

int prior_set_tde_encrypted (log_prior_node *node, LOG_RCVINDEX recvindex);
bool prior_is_tde_encrypted (const log_prior_node *node);
void log_append_init_zip ();
void log_append_final_zip ();
extern LOG_ZIP *log_append_get_zip_undo (THREAD_ENTRY *thread_p);
extern LOG_ZIP *log_append_get_zip_redo (THREAD_ENTRY *thread_p);
/* Reader side, for decompressing an undo image back out. Its own buffer rather than the two above, which
 * the same thread may still be holding a compressed record in while it appends. */
extern LOG_ZIP *log_append_get_unzip_undo (THREAD_ENTRY *thread_p);

// todo - move to header of log page buffer
size_t logpb_get_memsize ();

extern bool log_Zip_support;
extern int log_Zip_min_size_to_compress;

//////////////////////////////////////////////////////////////////////////
//
// Inline/templates
//
//////////////////////////////////////////////////////////////////////////

bool
LOG_RV_RECORD_IS_INSERT (log_rv_record_flag_type flags)
{
  return (flags & LOG_RV_RECORD_MODIFY_MASK) == LOG_RV_RECORD_INSERT;
}

bool
LOG_RV_RECORD_IS_DELETE (log_rv_record_flag_type flags)
{
  return (flags & LOG_RV_RECORD_MODIFY_MASK) == LOG_RV_RECORD_DELETE;
}

bool
LOG_RV_RECORD_IS_UPDATE_ALL (log_rv_record_flag_type flags)
{
  return (flags & LOG_RV_RECORD_MODIFY_MASK) == LOG_RV_RECORD_UPDATE_ALL;
}

bool
LOG_RV_RECORD_IS_UPDATE_PARTIAL (log_rv_record_flag_type flags)
{
  return (flags & LOG_RV_RECORD_MODIFY_MASK) == LOG_RV_RECORD_UPDATE_PARTIAL;
}

void
LOG_RV_RECORD_SET_MODIFY_MODE (log_data_addr *addr, log_rv_record_flag_type mode)
{
  addr->offset = (addr->offset & (~LOG_RV_RECORD_MODIFY_MASK)) | (mode);
}

constexpr size_t
LOG_RV_RECORD_UPDPARTIAL_ALIGNED_SIZE (size_t new_data_size)
{
  return DB_ALIGN (new_data_size + OR_SHORT_SIZE + 2 * OR_BYTE_SIZE, INT_ALIGNMENT);
}

#endif // !_LOG_APPEND_HPP_
