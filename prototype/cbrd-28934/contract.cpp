// contract.cpp - push against pull between two operators, over heap pages of the engine (CBRD-28934, first step). A prototype, not for a merge.
// One source, two programs: SA_MODE (writes the filter programs to files, runs the row executor beside the forms) and SERVER_MODE.
// The database "cdb" and CUBRID come from the environment (run.sh). -DHOLD=1: a build that takes the time of each page latch.
//
// ONE body makes a batch, next_batch (). Only who calls whom differs:
//   pull: next_fn loads the walk from the state, calls next_batch (), stores the walk, returns the batch
//   push: run () keeps the walk in locals, calls next_batch () in a loop and calls the parent for each batch
#pragma GCC diagnostic ignored "-Wsubobject-linkage"
#include "gtest/gtest.h"

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <vector>
#include <linux/perf_event.h>
#include <sys/mman.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>
#include <x86intrin.h>

#if defined (SA_MODE)
#include "exec_expr_rows.hpp"
#include "exec_server_env.hpp"
#else
#include "exec_plan_builder.hpp"
#include "exec_server_mode_env.hpp"
#endif
#include "btree.h"
#include "heap_file.h"
#include "log_impl.h"
#include "mvcc.h"
#include "object_representation.h"
#include "object_representation_sr.h"
#include "page_buffer.h"
#include "qexec_ctx.h"
#include "rowset.h"
#include "rowset_expr.h"
#include "rowset_expr_steps.h"
#include "rowset_numeric.h"
#include "slotted_page.h"
#include "xasl_plan_link.h"
#include "xserver_interface.h"

using namespace exec_test;

#define FORCED inline __attribute__ ((always_inline))
#if !defined (PARTS)
#define PARTS 0
#endif
#define NEVER(cond) do { if (__builtin_expect (!!(cond), 0)) { std::fprintf (stderr, "stop: %s, line %d\n", #cond, __LINE__); std::abort (); } } while (0)

namespace
{
  // ---------------------------------------------------------------- the parts of a scan (a build with PARTS=1)
  enum part { FIX, WALK, FIRST, LATE = 8, PARENT, PART_MAX };	// FIRST + 2 k: decode for term k; FIRST + 2 k + 1: its conditions
  struct
  {
    uint64_t at[3], sum[PART_MAX][3];
    perf_event_mmap_page *page[2];
  } Clock;
  FORCED uint64_t counter (const perf_event_mmap_page *pc)
  {
    const uint32_t i = pc->index;
    return i == 0 ? 0 : (uint64_t) pc->offset + (__rdpmc ((int) i - 1) & ((1ULL << 48) -
	   1));	// one thread that stays on its CPU
  }
  FORCED void mark (int which)
  {
#if PARTS
    const uint64_t now[3] = { __rdtsc (), counter (Clock.page[0]), counter (Clock.page[1]) };
    for (int i = 0; i < 3; i++)
      {
	Clock.sum[which][i] += now[i] - Clock.at[i];
	Clock.at[i] = now[i];
      }
#endif
  }

  // ---------------------------------------------------------------- page latches
  struct
  {
    uint64_t cnt, sum, longest, from;
  } hold;
#if HOLD
  uint32_t Held[8 << 20];	// cycles of the TSC
#endif
  FORCED void hold_begin ()
  {
    if (HOLD)
      {
	hold.from = __rdtsc ();
      }
  }
  FORCED void keep_time (uint64_t t)
  {
#if HOLD
    if (hold.cnt < sizeof (Held) / sizeof (Held[0]))
      {
	Held[hold.cnt] = (uint32_t) std::min<uint64_t> (t, UINT32_MAX);
      }
#endif
    hold.cnt++;
    hold.sum += t;
    hold.longest = std::max (hold.longest, t);
  }
  FORCED void hold_end ()
  {
    if (HOLD)
      {
	const uint64_t t = __rdtsc () - hold.from;
	keep_time (t);
      }
  }

  // ---------------------------------------------------------------- the tables
  struct heap_chain_image
  {
    OID class_oid;
    VPID prev, next;
    MVCCID max_mvccid;
    INT32 flags;
  };	// struct heap_chain of heap_file.c

  struct table
  {
    std::string name;
    OID class_oid;
    HFID hfid;
    BTID pk;
    std::vector<int> type, location, position;	// by column
    std::vector<TP_DOMAIN *> domain;
    uint32_t vot, fixed_len;
    bool two;			// an offset has two bytes, else one
    int want;			// the first word of a record that this program reads: representation, size of the offsets
    std::vector<OID> oids;	// by id, for the keys behind the first one of an index range
  };

  // ---------------------------------------------------------------- the nodes
  typedef RS_STATUS (*RUN_FN) (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *, uint32_t);
  typedef RS_STATUS (*ROWS_FN) (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *);

  struct node
  {
    ROW_SOURCE_STATE base;
    RUN_FN run;			// push: all batches of the pass go to the parent
    ROWS_FN rows;		// push: the parent's function for a batch of this node
    node *to;			// ... and the parent
  };

  struct row_ptrs
  {
    const char *rec[ROWSET_MAX_CAP];
    const char *fix[ROWSET_MAX_CAP];	// the fixed part
  };

  struct walk
  {
    PAGE_PTR page;		// what is read: the page or its copy; NULL: it was let go
    PGSLOTID slot;
    bool done;			// the page has no more rows
    bool last;			// ... and no page follows
    int mask;
    VPID vpid, next;
  };

  struct scan_state
  {
    node n;
    walk w;
    const table *t;
    ROWSET_EXPR_STATE *x;	// the filter, when the scan evaluates it
    ROWSET *work;		// what the filter reads; the output but for a scan that fills over pages
    std::vector<int> early, late;	// columns: of the filter, and the others that the parent reads
    std::vector<int> above;	// all that the parent reads: what a copy of the values takes
    row_ptrs *in, *kept;
    bool late_pending;		// late is not decoded: the parent asks for it
    PGBUF_WATCHER watcher;
    PGBUF_COPY_BUFFER_HANDLE copy;
    bool ahead;			// ask the memory for the whole page when it is opened, as the page copy does
    bool lazy;			// a column of the filter is decoded for the rows that the conditions before it left
    bool next;			// ... which asks for the records further on
    bool one_pass;		// the first column of the filter is decoded in the walk over the records
    struct term
    {
      std::vector<int> cols;
      uint32_t from, to;
    };	// what steps [from, to) read first, INTEGER in the walk
    std::vector<term> terms;
  };

  struct filter_state
  {
    node n;
    ROWSET_EXPR_STATE *x;
  };
  struct query_sums
  {
    QUERY_EXEC_CTX *ctx;	// of the program
    ROWSET_EXPR_STATE *x;
    ROWSET *rs;			// the child's columns and the results
    std::vector<int> cols;	// what is summed, in rs
    __int128 total[4][64];	// by scale
  };
  struct sum_state
  {
    node n;
    scan_state *below;
    int wide;
    int col;
    int64_t total;
    __int128 num;
    int64_t len;
    DB_DATETIME most;
    uint64_t rows;
    query_sums *q;
  };
  struct limit_state
  {
    node n;
    int64_t limit, left;
  };
  struct index_state
  {
    node n;
    const table *t;
    ROWSET *outer;
    int key_col;
    int64_t key;
    int k, at;
    OID first;
  };
  struct fetch_state
  {
    node n;
    const table *t;
    std::vector<int> cols;
    row_ptrs *in;
    PGBUF_WATCHER watcher;
  };
  struct join_state
  {
    node n;
    int k;
    bool inner_open;
    RS_STATUS outer_status;
    uint32_t outer_row;
    int inner_col, own_col;
  };

  template <typename T> FORCED T *as (ROW_SOURCE_STATE *state)
  {
    return reinterpret_cast<T *> (state);
  }
  FORCED ROW_SOURCE_STATE *base (node *n)
  {
    return &n->base;
  }

  // ---------------------------------------------------------------- the two directions of a call
  // TODAY: the look at each edge, as qexec_rs_next () has it. Else the leaf looks one time for a batch
  template <bool TODAY> FORCED RS_STATUS pull (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *child,
      uint32_t max_rows)
  {
    if (TODAY)
      {
	return qexec_rs_next (th, ctx, child, max_rows);
      }
    ROW_SOURCE_STATE *const caller = ctx->running;
    ctx->running = child;
    NEVER (ctx->trace != NULL);
    const RS_STATUS status = child->next_fn (th, ctx, child, max_rows);
    ctx->running = caller;
    return status;
  }
  // a batch goes up: RS_MORE: go on; RS_EOF: the parent has enough
  FORCED RS_STATUS push (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, node *from)
  {
    ROW_SOURCE_STATE *const caller = ctx->running;
    ctx->running = &from->to->base;
    NEVER (ctx->trace != NULL);
    const RS_STATUS status = from->rows (th, ctx, &from->to->base);
    ctx->running = caller;
    return status;
  }
  FORCED RS_STATUS run_child (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *child, uint32_t max_rows)
  {
    ROW_SOURCE_STATE *const caller = ctx->running;
    ctx->running = child;
    NEVER (ctx->trace != NULL);
    const RS_STATUS status = as<node> (child)->run (th, ctx, child, max_rows);
    ctx->running = caller;
    return status;
  }

  // ---------------------------------------------------------------- the decoder: heap records to cells
  FORCED uint64_t range_bits (uint32_t w, uint32_t from, uint32_t to)	// rows [from, to) in word w
  {
    const uint64_t below = to >= (w + 1) * 64U ? ~ (uint64_t) 0 : to <= w * 64U ? 0 : ((uint64_t) 1 << (to % 64U)) - 1;
    const uint64_t under = from <= w * 64U ? 0 : from >= (w + 1) * 64U ? ~ (uint64_t) 0 : ((uint64_t) 1 <<
			   (from % 64U)) - 1;
    return below & ~under;
  }

  template <bool COPY> FORCED const char *keep (ROWSET *rs, const char *bytes, uint32_t len)
  {
    if (!COPY)
      {
	return bytes;
      }
    char *to = (char *) rowset_arena_alloc (&rs->arena, len);
    NEVER (to == nullptr);
    memcpy (to, bytes, len);
    return to;
  }

  template <int TYPE, bool COPY>
  void decode_col (const table *t, ROWSET *rs, ROWSET_COL *col, int c, const row_ptrs *in, const uint64_t *rows,
		   uint32_t cnt)
  {
    const uint32_t at = t->location[c], position = t->position[c], fixed_len = t->fixed_len;
    const int tab = (int) t->vot;
    const bool two = t->two;
    const auto cell = [=] (uint32_t r) __attribute__ ((always_inline))
    {
      const char *fix = in->fix[r];
      if (TYPE == DB_TYPE_INTEGER || TYPE == DB_TYPE_DATETIME)
	{
	  if (__builtin_expect (OR_GET_INT (in->rec[r]) < 0, 0) && !OR_GET_BOUND_BIT (fix + fixed_len, position))
	    {
	      col->null_bits[r / 64U] |= (uint64_t) 1 << (r % 64U);
	    }
	  else if (TYPE == DB_TYPE_INTEGER)
	    {
	      ((int *) col->data)[r] = OR_GET_INT (fix + at);
	    }
	  else
	    {
	      OR_GET_DATETIME (fix + at, (DB_DATETIME *) col->data + r);
	    }
	  return;
	}
      // a variable column: the table of offsets lies before the fixed part; its last element has a flag
      const unsigned char *offsets = (const unsigned char *) fix - tab;
      const int here = OR_GET_VAR_OFFSET (two ? OR_GET_SHORT (offsets + 2 * at) : offsets[at]);
      const char *body = (const char *) offsets + here;
      if (here == OR_GET_VAR_OFFSET (two ? OR_GET_SHORT (offsets + 2 * at + 2) : offsets[at + 1]))
	{
	  col->null_bits[r / 64U] |= (uint64_t) 1 << (r % 64U);
	  return;
	}
      const uint32_t head = TYPE == DB_TYPE_VARCHAR ? 1 : 0;	// the length of a string is no part of it, that of a NUMERIC is
      const uint32_t len = (unsigned char) body[0] & (head ? 0xFF : 0x7F);
      NEVER (len == 0xFF);
      ((ROWSET_SLICE *) col->data)[r] = ROWSET_SLICE { keep<COPY> (rs, body + head, len), len, 0 };
    };
    if (cnt == 1)	// a row alone needs no walk
      {
	col->null_bits[0] = 0;
	cell (0);
	return;
      }
    for (uint32_t w = 0; w < (cnt + 63U) / 64U; w++)
      {
	col->null_bits[w] &= ~rows[w];
      }
    rowset_each_row (rows, cnt, cell);
  }

  template <bool COPY>
  void decode (const table *t, ROWSET *rs, const std::vector<int> &cols, const row_ptrs *in, const uint64_t *rows,
	       uint32_t cnt)
  {
    for (const int c : cols)
      {
	ROWSET_COL *col = rs->cols[c];
	switch (t->type[c])
	  {
	  case DB_TYPE_INTEGER:
	  case DB_TYPE_DATE:
	    decode_col<DB_TYPE_INTEGER, COPY> (t, rs, col, c, in, rows, cnt);
	    break;
	  case DB_TYPE_DATETIME:
	    decode_col<DB_TYPE_DATETIME, COPY> (t, rs, col, c, in, rows, cnt);
	    break;
	  case DB_TYPE_NUMERIC:
	    decode_col<DB_TYPE_NUMERIC, COPY> (t, rs, col, c, in, rows, cnt);
	    break;
	  default:
	    decode_col<DB_TYPE_VARCHAR, COPY> (t, rs, col, c, in, rows, cnt);
	    break;
	  }
      }
  }

  // ---------------------------------------------------------------- the page loop
  enum policy { PAGE_COPY, VALUE_COPY, VALUE_FILL, KEEP };

  // the visibility of heap_page_collect_visible () for the records whose first word says it; others stop this program
  FORCED int word_mask (const MVCC_SNAPSHOT *snapshot, PAGE_PTR page, const heap_chain_image **chain_out)
  {
    RECDES rec;
    NEVER (spage_get_record (NULL, page, HEAP_HEADER_AND_CHAIN_SLOTID, &rec, PEEK) != S_SUCCESS);
    const heap_chain_image *chain = rec.length == sizeof (heap_chain_image) ? (const heap_chain_image *) rec.data : NULL;
    const int delid = OR_MVCC_FLAG_VALID_DELID << OR_RECORD_FLAG_SHIFT_BITS;
    const int insid = OR_MVCC_FLAG_VALID_INSID << OR_RECORD_FLAG_SHIFT_BITS;
    *chain_out = chain;
    return OR_MVCC_REPID_MASK | OR_OFFSET_SIZE_FLAG | delid
	   | (snapshot != NULL && ! (chain != NULL
				     && MVCC_ID_PRECEDES (chain->max_mvccid, snapshot->lowest_active_mvccid)) ? insid : 0);
  }

  FORCED void fix_page (THREAD_ENTRY *th, const VPID *vpid, PGBUF_WATCHER *watcher)
  {
    NEVER (pgbuf_ordered_fix (th, vpid, OLD_PAGE, PGBUF_LATCH_READ, watcher) != NO_ERROR);
    hold_begin ();
  }
  FORCED void let_go (THREAD_ENTRY *th, PGBUF_WATCHER *watcher)
  {
    pgbuf_ordered_unfix (th, watcher);
    hold_end ();
  }

  const MVCC_SNAPSHOT *Snapshot;

  template <policy P> FORCED void open_page (THREAD_ENTRY *th, scan_state *s, walk &w)
  {
    const heap_chain_image *chain;
    w.vpid = w.next;
    fix_page (th, &w.vpid, &s->watcher);
    w.page = s->watcher.pgptr;
    w.mask = word_mask (Snapshot, w.page, &chain);
    if (chain != NULL)
      {
	w.next = chain->next;
      }
    else
      {
	NEVER (heap_vpid_next (th, &s->t->hfid, w.page, &w.next) != NO_ERROR);
      }
    w.last = VPID_ISNULL (&w.next);
    w.slot = 0;
    w.done = chain != NULL && (chain->flags & 1) != 0;	// a page of the best space map
    if (P == PAGE_COPY)
      {
	pgbuf_copy_page_for_scan (w.page, s->copy);
	w.page = pgbuf_copy_buffer_get_page_ptr (s->copy);
	let_go (th, &s->watcher);
      }
    else if (s->ahead)
      {
	for (int at = 0; at < DB_PAGESIZE; at += 64)
	  {
	    __builtin_prefetch (w.page + at, 0, 3);
	  }
      }
  }

  FORCED uint32_t collect_inline (const table *t, walk &w, uint32_t max, row_ptrs *in, uint32_t from)
  {
    RECDES rec;
    uint32_t n = from;
    const int mask = w.mask, want = t->want;
    const uint32_t vot = t->vot;
    PAGE_PTR page = w.page;
    PGSLOTID slot = w.slot;
    while (n < max)
      {
	if (spage_next_record (page, &slot, &rec, PEEK) != S_SUCCESS)
	  {
	    w.done = true;
	    break;
	  }
	if (__builtin_expect (rec.type != REC_HOME, 0))
	  {
	    NEVER (rec.type == REC_RELOCATION || rec.type == REC_BIGONE);
	    continue;
	  }
	const int word = OR_GET_INT (rec.data);
	NEVER ((word & mask) != want);
	in->rec[n] = rec.data;
	in->fix[n] = rec.data + mvcc_header_size_lookup[ (word >> OR_RECORD_FLAG_SHIFT_BITS) & OR_RECORD_MVCC_FLAG_MASK] + vot;
	n++;
      }
    w.slot = slot;
    return n - from;
  }

  // one copy: inlined, the compiler gave each form other registers (12 instructions for a row between A2 and A2f at 1 %)
  __attribute__ ((noinline)) uint32_t collect_call (const table *t, walk &w, uint32_t max, row_ptrs *in, uint32_t from)
  {
    return collect_inline (t, w, max, in, from);
  }

  // the walk that decodes an INTEGER or DATE column too, while the record is at hand
  // NEXT: asks for the first two lines of the record 8 slots further
  template <bool NEXT> __attribute__ ((noinline)) uint32_t collect_first (const table *t, walk &w, uint32_t max,
      row_ptrs *in, ROWSET_COL *col, int c)
  {
    RECDES rec;
    uint32_t n = 0;
    const int mask = w.mask, want = t->want;
    const uint32_t vot = t->vot, at = t->location[c], position = t->position[c], fixed_len = t->fixed_len;
    PAGE_PTR page = w.page;
    PGSLOTID slot = w.slot;
    int *const data = (int *) col->data;
    const SPAGE_SLOT *const slots = (const SPAGE_SLOT *) (page + DB_PAGESIZE) - 1;
    const int last = ((const SPAGE_HEADER *) page)->num_slots - 1;
    for (uint32_t i = 0; i < ROWSET_MASK_WORDS && i * 64U < max; i++)
      {
	col->null_bits[i] = 0;
      }
    while (n < max)
      {
	if (spage_next_record (page, &slot, &rec, PEEK) != S_SUCCESS)
	  {
	    w.done = true;
	    break;
	  }
	if (__builtin_expect (rec.type != REC_HOME, 0))
	  {
	    NEVER (rec.type == REC_RELOCATION || rec.type == REC_BIGONE);
	    continue;
	  }
	if (NEXT && slot + 8 <= last)
	  {
	    const char *const far = page + (slots - (slot + 8))->offset_to_record;
	    __builtin_prefetch (far, 0, 3);
	    __builtin_prefetch (far + 64, 0, 3);
	  }
	const int word = OR_GET_INT (rec.data);
	NEVER ((word & mask) != want);
	const char *const fix = rec.data + mvcc_header_size_lookup[ (word >> OR_RECORD_FLAG_SHIFT_BITS) &
								    OR_RECORD_MVCC_FLAG_MASK] + vot;
	in->rec[n] = rec.data;
	in->fix[n] = fix;
	if (__builtin_expect (word < 0, 0) && !OR_GET_BOUND_BIT (fix + fixed_len, position))
	  {
	    col->null_bits[n / 64U] |= (uint64_t) 1 << (n % 64U);
	  }
	else
	  {
	    data[n] = OR_GET_INT (fix + at);
	  }
	n++;
      }
    w.slot = slot;
    return n;
  }

  // the columns of the filter and the filter
  FORCED void run_filter (THREAD_ENTRY *th, ROWSET_EXPR_STATE *x);
  FORCED void filter_rows (THREAD_ENTRY *th, scan_state *s, ROWSET *rs, uint32_t n)
  {
    if (!PARTS && !s->lazy && !s->one_pass)
      {
	decode<false> (s->t, rs, s->early, s->in, rs->mask.active_bits, n);
	if (n > 0)
	  {
	    run_filter (th, s->x);
	  }
	return;
      }
    if (n == 0)
      {
	return;
      }
    ROWSET_EXPR_STATE *const x = s->x;
    const uint32_t from = x->start_cnt, to = x->step_cnt;
    int k = FIRST;
    if (!s->lazy) for (const scan_state::term &term : s->terms)
	{
	  if (k > FIRST || !s->one_pass)
	    {
	      decode<false> (s->t, rs, term.cols, s->in, rs->mask.active_bits, n);
	    }
	  mark (k);
	  k += 2;
	}
    k = FIRST;
    for (const scan_state::term &term : s->terms)
      {
	if (s->lazy && (k > FIRST || !s->one_pass))
	  {
	    decode<false> (s->t, rs, term.cols, s->in, rs->mask.active_bits, n);
	    mark (k);
	  }
	x->start_cnt = term.from;
	x->step_cnt = term.to;
	run_filter (th, x);
	mark (k + 1);
	k += 2;
	if (rs->mask.active_cnt == 0)
	  {
	    break;
	  }
      }
    x->start_cnt = from;
    x->step_cnt = to;
  }

  FORCED void run_filter (THREAD_ENTRY *th, ROWSET_EXPR_STATE *x)
  {
    NEVER (rowset_expr_run (th, x) != NO_ERROR || rowset_expr_has_error (x));
  }

  // the next batch, the same for both directions
  template <policy P, bool FILTER, bool LOOK, bool INLINE_LOOP = false>
  FORCED RS_STATUS next_batch (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, scan_state *s, walk &w, uint32_t max_rows)
  {
    ROWSET *const out = s->n.base.out, *const work = s->work;
    const table *const t = s->t;
    uint32_t have = 0;		// VALUE_FILL: the rows of the batch

    mark (PARENT);
    rowset_reset (out);
    s->late_pending = false;
    for (;;)
      {
	if (w.done)
	  {
	    if (P == KEEP && s->watcher.pgptr != NULL)
	      {
		let_go (th, &s->watcher);
	      }
	    if (w.last)
	      {
		return RS_EOF;
	      }
	    // a page has fewer rows than ROWSET_MAX_CAP, so one look for a page is enough (qexec_ctx.h, "Stop")
	    if (LOOK && qexec_check_stop (th, ctx) != NO_ERROR)
	      {
		return RS_ERROR;
	      }
	    open_page<P> (th, s, w);
	    mark (FIX);
	  }
	else if (w.page == NULL)
	  {
	    fix_page (th, &w.vpid, &s->watcher);
	    w.page = s->watcher.pgptr;
	  }
	const uint32_t from = P == VALUE_FILL && !FILTER ? have : 0;
	const uint32_t n = w.done ? 0 : FILTER
			   && __builtin_expect (s->one_pass, 0) ? (s->next ? collect_first<true> : collect_first<false>) (t, w,
			       P == VALUE_FILL ? max_rows - have : max_rows, s->in, (P == VALUE_FILL ? work : out)->cols[s->terms[0].cols[0]],
			       s->terms[0].cols[0])
			   : INLINE_LOOP ? collect_inline (t, w, max_rows, s->in, from)
			   : collect_call (t, w, P == VALUE_FILL && FILTER ? max_rows - have : max_rows, s->in, from);
	const bool eof = w.done && w.last;
	mark (WALK);

	if (P != VALUE_FILL)
	  {
	    out->cnt = (uint16_t) n;
	    rowset_mask_fill (out);
	    if (FILTER)
	      {
		filter_rows (th, s, out, n);
	      }
	    else
	      {
		decode<P == VALUE_COPY> (t, out, s->early, s->in, out->mask.active_bits, n);
	      }
	    if (FILTER || P == VALUE_COPY)
	      {
		if (out->mask.active_cnt > 0)
		  {
		    decode<P == VALUE_COPY> (t, out, P == VALUE_COPY && FILTER ? s->above : s->late, s->in, out->mask.active_bits, n);
		  }
		mark (LATE);
	      }
	    else
	      {
		s->late_pending = true;
	      }
	    if (P == VALUE_COPY)
	      {
		let_go (th, &s->watcher);
		w.page = NULL;
	      }
	    if (out->mask.active_cnt == 0 && !eof)
	      {
		rowset_reset (out);
		continue;
	      }
	    return eof ? RS_EOF : RS_MORE;
	  }

	uint64_t rows[ROWSET_MASK_WORDS];
	uint32_t more = n;
	const row_ptrs *source = s->in;
	if (FILTER)
	  {
	    rowset_reset (work);
	    work->cnt = (uint16_t) n;
	    rowset_mask_fill (work);
	    filter_rows (th, s, work, n);
	    row_ptrs *const kept = s->kept, *const in = s->in;
	    uint32_t at = have;
	    rowset_each_row (work->mask.active_bits, n, [&] (uint32_t r)
	    {
	      kept->rec[at] = in->rec[r];
	      kept->fix[at] = in->fix[r];
	      at++;
	    });
	    more = at - have;
	    source = kept;
	  }
	if (more > 0)
	  {
	    for (uint32_t i = 0; i < (have + more + 63U) / 64U; i++)
	      {
		rows[i] = range_bits (i, have, have + more);
	      }
	    if (!FILTER)
	      {
		decode<true> (t, out, s->early, source, rows, have + more);
	      }
	    decode<true> (t, out, FILTER ? s->above : s->late, source, rows, have + more);
	    have += more;
	  }
	let_go (th, &s->watcher);
	w.page = NULL;
	mark (LATE);
	// a filter that lets few rows through: the last free places would each cost a fix and a run of the filter for a few rows,
	// so a batch ends when it is half full
	if ((FILTER ? have == 0 || have < max_rows / 2 : have < max_rows) && !eof)
	  {
	    continue;
	  }
	out->cnt = (uint16_t) have;
	rowset_mask_fill (out);
	return eof ? RS_EOF : RS_MORE;
      }
  }

  template <policy P, bool FILTER, bool LOOK>
  RS_STATUS scan_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    scan_state *s = as<scan_state> (state);
    walk w = s->w;
    const RS_STATUS status = next_batch<P, FILTER, LOOK> (th, ctx, s, w, max_rows);
    s->w = w;
    return status;
  }

  template <policy P, bool FILTER, bool INLINE_LOOP>
  RS_STATUS scan_run (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    scan_state *s = as<scan_state> (state);
    walk w = s->w;
    RS_STATUS status, said = RS_MORE;
    do
      {
	status = next_batch<P, FILTER, true, INLINE_LOOP> (th, ctx, s, w, max_rows);
	if (status != RS_ERROR && state->out->mask.active_cnt > 0)
	  {
	    said = push (th, ctx, &s->n);
	  }
      }
    while (status == RS_MORE && said == RS_MORE);
    if (P == KEEP && s->watcher.pgptr != NULL)
      {
	let_go (th, &s->watcher);
      }
    return said == RS_MORE ? status : said;
  }

  int scan_open (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    scan_state *s = as<scan_state> (state);
    s->w.page = NULL;
    s->w.done = true;
    s->w.last = false;
    s->w.next.volid = s->t->hfid.vfid.volid;
    s->w.next.pageid = s->t->hfid.hpgid;
    return s->x != NULL ? rowset_expr_open (th, ctx, s->x) : NO_ERROR;
  }
  int scan_close (THREAD_ENTRY *th, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    scan_state *s = as<scan_state> (state);
    if (s->watcher.pgptr != NULL)
      {
	let_go (th, &s->watcher);
      }
    return NO_ERROR;
  }

  // ---------------------------------------------------------------- the filter as a node of its own
  int filter_open (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    NEVER (rowset_expr_open (th, ctx, as<filter_state> (state)->x) != NO_ERROR);
    return qexec_rs_open (th, ctx, state->first_child);
  }
  template <bool TODAY> RS_STATUS filter_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
      uint32_t max_rows)
  {
    RS_STATUS status;
    do
      {
	rowset_reset (state->out);
	status = pull<TODAY> (th, ctx, state->first_child, max_rows);
	if (status == RS_ERROR)
	  {
	    return RS_ERROR;
	  }
	rowset_take_rows (state->out, state->first_child->out);
	run_filter (th, as<filter_state> (state)->x);
      }
    while (status == RS_MORE && state->out->mask.active_cnt == 0);
    return status;
  }
  RS_STATUS filter_run (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    return run_child (th, ctx, state->first_child, max_rows);
  }
  RS_STATUS filter_rows (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    rowset_reset (state->out);
    rowset_take_rows (state->out, state->first_child->out);
    run_filter (th, as<filter_state> (state)->x);
    return state->out->mask.active_cnt == 0 ? RS_MORE : push (th, ctx, as<node> (state));
  }

  // ---------------------------------------------------------------- SUM, and the client that reads the rows (sink)
  __attribute__ ((noinline)) void add_numbers (__int128 *total, const ROWSET_COL *col, const uint64_t *rows, uint32_t cnt)
  {
    const ROWSET_SLICE *n = (const ROWSET_SLICE *) col->data;
    rowset_each_row (rows, cnt, [=] (uint32_t r)
    {
      if (rowset_is_null (col, r))
	{
	  return;
	}
      const unsigned char *bytes = (const unsigned char *) n[r].ptr;
      const __int128 one = (__int128) rowset_num_stored_coefficient (bytes);
      total[rowset_num_stored_scale (bytes)] += rowset_num_stored_is_negative (bytes) ? -one : one;
    });
  }
  void add_query (THREAD_ENTRY *th, query_sums *q, const ROWSET *in)
  {
    rowset_reset (q->rs);
    rowset_take_rows (q->rs, in);
    NEVER (rowset_expr_run (th, q->x) != NO_ERROR || rowset_expr_has_error (q->x));
    for (size_t i = 0; i < q->cols.size (); i++)
      {
	add_numbers (q->total[i], q->rs->cols[q->cols[i]], in->mask.active_bits, in->cnt);
      }
  }
  // one copy for all forms: inlined, the compiler gave each caller other code (58 instructions apart for one row)
  __attribute__ ((noinline)) void add_batch (THREAD_ENTRY *th, sum_state *a, ROWSET *in)
  {
    const uint32_t cnt = in->cnt;
    const uint64_t *rows = in->mask.active_bits;

    if (in->mask.active_cnt == 0)
      {
	return;
      }
    if (a->below != NULL && a->below->late_pending)
      {
	decode<false> (a->below->t, a->below->n.base.out, a->below->late, a->below->in, rows, cnt);
      }
    a->rows += in->mask.active_cnt;
    if (a->q != NULL)
      {
	add_query (th, a->q, in);
	return;
      }
    if (!a->wide)
      {
	const ROWSET_COL *col = in->cols[a->col];
	int64_t total = 0;
	if (cnt == 1)
	  {
	    if (!rowset_is_null (col, 0))
	      {
		a->total += * (const int *) rowset_fixed (col, 0);
	      }
	    return;
	  }
	rowset_each_row<true> (rows, cnt, [&] (uint32_t r)
	{
	  if (!rowset_is_null (col, r))
	    {
	      total += * (const int *) rowset_fixed (col, r);
	    }
	});
	a->total += total;
	return;
      }
    const ROWSET_SLICE *n = (const ROWSET_SLICE *) in->cols[2]->data, *v = (const ROWSET_SLICE *) in->cols[3]->data;
    const DB_DATETIME *d = (const DB_DATETIME *) in->cols[4]->data;
    __int128 num = 0;
    int64_t len = 0;
    DB_DATETIME most = a->most;
    if (a->wide & 1)
      rowset_each_row (rows, cnt, [&] (uint32_t r)
      {
	const unsigned char *bytes = (const unsigned char *) n[r].ptr;
	const __int128 one = (__int128) rowset_num_stored_coefficient (bytes);
	num += rowset_num_stored_is_negative (bytes) ? -one : one;
      });
    if (a->wide & 2)
      rowset_each_row (rows, cnt, [&] (uint32_t r)
      {
	len += v[r].len + (unsigned char) v[r].ptr[0];
      });
    if (a->wide & 4)
      rowset_each_row (rows, cnt, [&] (uint32_t r)
      {
	if (d[r].date > most.date || (d[r].date == most.date && d[r].time > most.time))
	  {
	    most = d[r];
	  }
      });
    a->num += num;
    a->len += len;
    a->most = most;
  }
  int sum_open (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    query_sums *q = as<sum_state> (state)->q;
    if (q != NULL)
      {
	NEVER (rowset_expr_open (th, q->ctx, q->x) != NO_ERROR);
      }
    return qexec_rs_open (th, ctx, state->first_child);
  }
  template <bool TODAY> RS_STATUS sum_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
      uint32_t max_rows)
  {
    RS_STATUS status;
    do
      {
	status = pull<TODAY> (th, ctx, state->first_child, max_rows);
	if (status == RS_ERROR)
	  {
	    return RS_ERROR;
	  }
	add_batch (th, as<sum_state> (state), state->first_child->out);
      }
    while (status == RS_MORE);
    return RS_EOF;
  }
  RS_STATUS sum_run (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    return run_child (th, ctx, state->first_child, max_rows);
  }
  RS_STATUS sum_rows (THREAD_ENTRY *th, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    add_batch (th, as<sum_state> (state), state->first_child->out);
    return RS_MORE;
  }

  // ---------------------------------------------------------------- LIMIT
  int limit_open (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    as<limit_state> (state)->left = as<limit_state> (state)->limit;
    return qexec_rs_open (th, ctx, state->first_child);
  }
  FORCED bool limit_take (limit_state *l, ROWSET *out, const ROWSET *from)	// whether that is enough
  {
    rowset_take_rows (out, from);
    NEVER (out->mask.active_cnt > l->left);	// nobody was asked for more
    l->left -= out->mask.active_cnt;
    return l->left == 0;
  }
  template <bool TODAY> RS_STATUS limit_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
      uint32_t max_rows)
  {
    limit_state *l = as<limit_state> (state);
    rowset_reset (state->out);
    const RS_STATUS status = pull<TODAY> (th, ctx, state->first_child, (uint32_t) std::min<int64_t> (max_rows, l->left));
    if (status == RS_ERROR)
      {
	return RS_ERROR;
      }
    return limit_take (l, state->out, state->first_child->out) ? RS_EOF : status;
  }
  RS_STATUS limit_run (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    return run_child (th, ctx, state->first_child, (uint32_t) std::min<int64_t> (max_rows, as<limit_state> (state)->left));
  }
  RS_STATUS limit_rows (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    rowset_reset (state->out);
    const bool enough = limit_take (as<limit_state> (state), state->out, state->first_child->out);
    const RS_STATUS said = push (th, ctx, as<node> (state));
    return enough ? RS_EOF : said;
  }

  // ---------------------------------------------------------------- a unique key or a range that starts with it, then the rows by OID
  int index_open (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *state)
  {
    index_state *i = as<index_state> (state);
    i->at = 0;
    if (i->outer != NULL)
      {
	i->key = ((const int *) i->outer->cols[i->key_col]->data)[i->outer->cur_row];
      }
    return NO_ERROR;
  }
  template <bool LOOK> FORCED RS_STATUS index_batch (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, index_state *i,
      uint32_t max_rows)
  {
    ROWSET *out = i->n.base.out;
    OID *oids = (OID *) out->cols[0]->data;
    if (LOOK && qexec_check_stop (th, ctx) != NO_ERROR)
      {
	return RS_ERROR;
      }
    rowset_reset (out);
    if (i->at == 0)
      {
	DB_VALUE key;
	db_make_int (&key, (int) i->key);
	const BTREE_SEARCH found = xbtree_find_unique (th, (BTID *) &i->t->pk, S_SELECT, &key, (OID *) &i->t->class_oid,
				   &i->first, false);
	if (found == BTREE_KEY_NOTFOUND)
	  {
	    return RS_EOF;
	  }
	NEVER (found != BTREE_KEY_FOUND);
      }
    const uint32_t n = std::min<uint32_t> (max_rows, i->k - i->at);
    for (uint32_t r = 0; r < n; r++)
      {
	oids[r] = i->at + r == 0 ? i->first : i->t->oids[i->key + i->at + r];
      }
    i->at += n;
    out->cnt = (uint16_t) n;
    rowset_mask_fill (out);
    return i->at == i->k ? RS_EOF : RS_MORE;
  }
  template <bool LOOK> RS_STATUS index_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
      uint32_t max_rows)
  {
    return index_batch<LOOK> (th, ctx, as<index_state> (state), max_rows);
  }
  RS_STATUS index_run (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    RS_STATUS status, said = RS_MORE;
    do
      {
	status = index_batch<true> (th, ctx, as<index_state> (state), max_rows);
	if (status != RS_ERROR && state->out->mask.active_cnt > 0)
	  {
	    said = push (th, ctx, as<node> (state));
	  }
      }
    while (status == RS_MORE && said == RS_MORE);
    return said == RS_MORE ? status : said;
  }

  int fetch_open (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    return qexec_rs_open (th, ctx, state->first_child);
  }
  FORCED void fetch_batch (THREAD_ENTRY *th, fetch_state *f,
			   const ROWSET *from)	// the values leave the page with the latch
  {
    ROWSET *out = f->n.base.out;
    const OID *oids = (const OID *) from->cols[0]->data;
    const uint32_t cnt = from->cnt;
    const table *t = f->t;

    rowset_reset (out);
    for (uint32_t r = 0; r < cnt;)
      {
	const VPID vpid = { oids[r].pageid, oids[r].volid };
	const heap_chain_image *chain;
	uint64_t rows[ROWSET_MASK_WORDS];
	uint32_t end = r;
	fix_page (th, &vpid, &f->watcher);
	const int mask = word_mask (Snapshot, f->watcher.pgptr, &chain);
	for (; end < cnt && oids[end].pageid == vpid.pageid && oids[end].volid == vpid.volid; end++)
	  {
	    RECDES rec;
	    NEVER (spage_get_record (th, f->watcher.pgptr, oids[end].slotid, &rec, PEEK) != S_SUCCESS || rec.type != REC_HOME);
	    const int word = OR_GET_INT (rec.data);
	    NEVER ((word & mask) != t->want);
	    f->in->rec[end] = rec.data;
	    f->in->fix[end] = rec.data + mvcc_header_size_lookup[ (word >> OR_RECORD_FLAG_SHIFT_BITS) & OR_RECORD_MVCC_FLAG_MASK] +
			      t->vot;
	  }
	for (uint32_t i = 0; i < (end + 63U) / 64U; i++)
	  {
	    rows[i] = range_bits (i, r, end);
	  }
	decode<true> (t, out, f->cols, f->in, rows, end);
	let_go (th, &f->watcher);
	r = end;
      }
    out->cnt = (uint16_t) cnt;
    rowset_mask_fill (out);
  }
  template <bool TODAY> RS_STATUS fetch_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
      uint32_t max_rows)
  {
    const RS_STATUS status = pull<TODAY> (th, ctx, state->first_child, max_rows);
    if (status == RS_ERROR)
      {
	return RS_ERROR;
      }
    fetch_batch (th, as<fetch_state> (state), state->first_child->out);
    return status;
  }
  RS_STATUS fetch_run (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    return run_child (th, ctx, state->first_child, max_rows);
  }
  RS_STATUS fetch_rows (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    fetch_batch (th, as<fetch_state> (state), state->first_child->out);
    return push (th, ctx, as<node> (state));
  }

  // ---------------------------------------------------------------- the nested loop
  // k = 1: the outer batch goes on with the inner values beside it; else each inner batch with the outer row as a constant
  int join_open (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    join_state *j = as<join_state> (state);
    j->inner_open = false;
    j->outer_status = RS_MORE;
    j->outer_row = UINT32_MAX;
    return qexec_rs_open (th, ctx, state->first_child);
  }
  FORCED void join_copy (join_state *j, ROWSET *out, const ROWSET *inner, uint32_t r)
  {
    ((int *) out->cols[j->own_col]->data)[r] = * (const int *) rowset_fixed (inner->cols[j->inner_col], 0);
    out->cols[j->own_col]->null_bits[r / 64U] &= ~ ((uint64_t) 1 << (r % 64U));
  }
  FORCED void join_outer_const (ROWSET *out, const ROWSET *outer, uint32_t r)
  {
    * (int *) out->cols[0]->data = ((const int *) outer->cols[0]->data)[r];
    out->cols[0]->null_bits[0] = 0;
  }
  template <bool TODAY> RS_STATUS join_one_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
      uint32_t max_rows)
  {
    ROW_SOURCE_STATE *outer = state->first_child, *inner = outer->next_sibling;
    ROWSET *out = state->out;
    RS_STATUS status;
    do
      {
	rowset_reset (out);
	status = pull<TODAY> (th, ctx, outer, max_rows);
	if (status == RS_ERROR)
	  {
	    return RS_ERROR;
	  }
	rowset_take_rows (out, outer->out);
	uint32_t row;
	const int error = rowset_each_row (outer->out->mask.active_bits, outer->out->cnt, &row, [&] (uint32_t r) -> int
	{
	  outer->out->cur_row = (uint16_t) r;
	  if (qexec_rs_open (th, ctx, inner) != NO_ERROR || pull<TODAY> (th, ctx, inner, 1) != RS_EOF)
	    {
	      return ER_FAILED;
	    }
	  if (inner->out->mask.active_cnt == 0)
	    {
	      rowset_mask_exclude (out, r);
	      return NO_ERROR;
	    }
	  join_copy (as<join_state> (state), out, inner->out, r);
	  return NO_ERROR;
	});
	if (error != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
      }
    while (status == RS_MORE && out->mask.active_cnt == 0);
    return status;
  }
  template <bool TODAY> RS_STATUS join_many_next (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state,
      uint32_t max_rows)
  {
    join_state *j = as<join_state> (state);
    ROW_SOURCE_STATE *outer = state->first_child, *inner = outer->next_sibling;
    ROWSET *out = state->out;
    for (;;)
      {
	if (j->inner_open)
	  {
	    rowset_reset (out);
	    const RS_STATUS status = pull<TODAY> (th, ctx, inner, max_rows);
	    if (status == RS_ERROR)
	      {
		return RS_ERROR;
	      }
	    j->inner_open = status == RS_MORE;
	    if (inner->out->mask.active_cnt > 0)
	      {
		rowset_take_rows (out, inner->out);
		join_outer_const (out, outer->out, j->outer_row);
		return RS_MORE;
	      }
	    continue;
	  }
	do
	  {
	    j->outer_row++;
	  }
	while (j->outer_row < outer->out->cnt && !rowset_row_active (outer->out, j->outer_row));
	if (j->outer_row >= outer->out->cnt)
	  {
	    if (j->outer_status == RS_EOF)
	      {
		rowset_reset (out);
		return RS_EOF;
	      }
	    j->outer_status = pull<TODAY> (th, ctx, outer, max_rows);
	    if (j->outer_status == RS_ERROR)
	      {
		return RS_ERROR;
	      }
	    j->outer_row = UINT32_MAX;
	    continue;
	  }
	outer->out->cur_row = (uint16_t) j->outer_row;
	if (qexec_rs_open (th, ctx, inner) != NO_ERROR)
	  {
	    return RS_ERROR;
	  }
	j->inner_open = true;
      }
  }
  RS_STATUS join_run (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state, uint32_t max_rows)
  {
    as<join_state> (state)->outer_row = max_rows;	// what the inner side is asked for
    return run_child (th, ctx, state->first_child, max_rows);
  }
  RS_STATUS join_outer_rows (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    join_state *j = as<join_state> (state);
    ROW_SOURCE_STATE *outer = state->first_child, *inner = outer->next_sibling;
    const bool one = j->k == 1;
    const uint32_t max_rows = one ? 1 : j->outer_row;
    uint32_t row;
    if (one)
      {
	rowset_reset (state->out);
	rowset_take_rows (state->out, outer->out);
      }
    const int said = rowset_each_row (outer->out->mask.active_bits, outer->out->cnt, &row, [&] (uint32_t r) -> int
    {
      outer->out->cur_row = (uint16_t) r;
      if (qexec_rs_open (th, ctx, inner) != NO_ERROR)
	{
	  return RS_ERROR;
	}
      if (one)
	{
	  inner->out->mask.active_cnt = 0;
	}
      const RS_STATUS status = run_child (th, ctx, inner, max_rows);
      if (status != RS_EOF)
	{
	  return status == RS_MORE ? 0 : (int) status;
	}
      return 0;
    });
    if (said != 0)
      {
	return RS_ERROR;
      }
    return one ? push (th, ctx, &j->n) : RS_MORE;
  }
  RS_STATUS join_inner_rows (THREAD_ENTRY *th, QUERY_EXEC_CTX *ctx, ROW_SOURCE_STATE *state)
  {
    join_state *j = as<join_state> (state);
    ROW_SOURCE_STATE *outer = state->first_child, *inner = outer->next_sibling;
    if (j->k == 1)
      {
	join_copy (j, state->out, inner->out, outer->out->cur_row);
	return RS_MORE;
      }
    rowset_reset (state->out);
    rowset_take_rows (state->out, inner->out);
    join_outer_const (state->out, outer->out, outer->out->cur_row);
    return push (th, ctx, &j->n);
  }

  int nothing (THREAD_ENTRY *, QUERY_EXEC_CTX *, ROW_SOURCE_STATE *)
  {
    return NO_ERROR;
  }

#define VT(name, open, next, close) const ROW_SOURCE_VTABLE name = { open, next, close, qexec_rs_release_nothing, &qexec_No_trace }
  VT (scan_vt, scan_open, nullptr, scan_close);
  VT (filter_vt, filter_open, nullptr, nothing);
  VT (sum_vt, sum_open, nullptr, nothing);
  VT (limit_vt, limit_open, nullptr, nothing);
  VT (index_vt, index_open, nullptr, nothing);
  VT (fetch_vt, fetch_open, nullptr, nothing);
  VT (join_vt, join_open, nullptr, nothing);

  // ---------------------------------------------------------------- counters
  int Counter = -1;
  long long instructions ()
  {
    long long v = 0;
    NEVER (read (Counter, &v, 8) != 8);
    return v;
  }
  void open_counter ()
  {
    perf_event_attr at = {};
    at.size = sizeof (at);
    at.type = PERF_TYPE_HARDWARE;
    at.config = PERF_COUNT_HW_INSTRUCTIONS;
    at.exclude_kernel = 1;
    at.exclude_hv = 1;
    Counter = (int) syscall (__NR_perf_event_open, &at, 0, -1, -1, 0);
    NEVER (Counter < 0);
#if PARTS
    const uint64_t raw[] = { 0x20D1 /* loads that missed the L3 */, 0x60006A3 /* cycles that waited for one */ };
    for (int i = 0; i < 2; i++)
      {
	at.type = PERF_TYPE_RAW;
	at.config = raw[i];
	const int fd = (int) syscall (__NR_perf_event_open, &at, 0, -1, -1, 0);
	NEVER (fd < 0);
	Clock.page[i] = (perf_event_mmap_page *) mmap (NULL, 4096, PROT_READ, MAP_SHARED, fd, 0);
	NEVER (Clock.page[i] == MAP_FAILED
	       || (((const uint64_t *) Clock.page[i])[5] & 4) == 0 /* cap_user_rdpmc, which the old header does not have */);
      }
#endif
  }
  double cpu_ns ()
  {
    timespec ts;
    clock_gettime (CLOCK_THREAD_CPUTIME_ID, &ts);
    return ts.tv_sec * 1e9 + ts.tv_nsec;
  }

  // ---------------------------------------------------------------- one chain
  // the forms. today: qexec_rs_next () with its look at each edge
  struct form
  {
    const char *name;
    policy p;
    bool is_push, today, inline_loop, ahead, lazy, one_pass, next;
  };
  const form Forms[] =
  {
    { "A1 today", PAGE_COPY, false, true }, { "A2 today", VALUE_COPY, false, true }, { "A2f today", VALUE_FILL, false, true },
    { "A1", PAGE_COPY, false, false }, { "A2", VALUE_COPY, false, false }, { "A2f", VALUE_FILL, false, false },
    { "B today", KEEP, false, true }, { "B", KEEP, false, false }, { "C", KEEP, true, false },
    { "C1", PAGE_COPY, true, false }, { "C2", VALUE_COPY, true, false }, { "C2f", VALUE_FILL, true, false },
    { "C+", KEEP, true, false, true }, { "B ahead", KEEP, false, false, false, true },
    // 14 on: the parts of the corrected loop, one by one and together
    { "B lazy", KEEP, false, false, false, false, true }, { "B one", KEEP, false, false, false, false, false, true },
    { "B lazy ahead", KEEP, false, false, false, true, true }, { "B all", KEEP, false, false, false, true, true, true },
    { "A1 lazy", PAGE_COPY, false, false, false, false, true }, { "A1 all", PAGE_COPY, false, false, false, false, true, true },
    { "A2 all", VALUE_COPY, false, false, false, true, true, true }, { "A2f all", VALUE_FILL, false, false, false, true, true, true },
    // 22 on: without the prefetch of the page
    { "B one lazy", KEEP, false, false, false, false, true, true }, { "B next lazy", KEEP, false, false, false, false, true, true, true },
    { "A2 one lazy", VALUE_COPY, false, false, false, false, true, true }, { "A2f one lazy", VALUE_FILL, false, false, false, false, true, true },
    { "C one lazy", KEEP, true, false, false, false, true, true }
  };

  template <policy P, bool FILTER> void bind_scan (node *n, const form &f)
  {
    n->base.next_fn = f.today ? scan_next<P, FILTER, false> : scan_next<P, FILTER, true>;
    n->run = f.inline_loop ? scan_run<KEEP, FILTER, true> : scan_run<P, FILTER, false>;
  }
  template <bool FILTER> void bind_scan_policy (node *n, const form &f)
  {
    switch (f.p)
      {
      case PAGE_COPY:
	bind_scan<PAGE_COPY, FILTER> (n, f);
	break;
      case VALUE_COPY:
	bind_scan<VALUE_COPY, FILTER> (n, f);
	break;
      case VALUE_FILL:
	bind_scan<VALUE_FILL, FILTER> (n, f);
	break;
      default:
	bind_scan<KEEP, FILTER> (n, f);
	break;
      }
  }

  std::map<std::string, table> Tables;
  std::string Work_dir;

  // a filter program of a file, and the context that runs it
  struct program
  {
    std::vector<uint64_t> words;
    XASL_PLAN_LINKED *linked = nullptr;
    QUERY_EXEC_CTX *ctx = nullptr;
    program (THREAD_ENTRY *th, const std::string &name)
    {
      std::ifstream in (Work_dir + "/" + name, std::ios::binary | std::ios::ate);
      NEVER (!in);
      const size_t bytes = (size_t) in.tellg ();
      words.assign (bytes / 8 + 1, 0);
      in.seekg (0);
      in.read ((char *) words.data (), bytes);
      const XASL_PLAN_BLOB *plan = (const XASL_PLAN_BLOB *) words.data ();
      NEVER (xasl_plan_validate (plan, bytes) != NO_ERROR || xasl_plan_link (plan, &linked) != NO_ERROR);
      NEVER (qexec_ctx_init (th, 0, plan, linked, &ctx) != NO_ERROR);
    }
  };

  struct chain
  {
    THREAD_ENTRY *th;
    QUERY_EXEC_CTX *ctx;
    std::unique_ptr<program> prog, sums_prog;
    query_sums query = {};
    std::vector<std::unique_ptr<rowset_buffer>> buffers;
    std::vector<std::vector<uint64_t>> arenas;
    std::vector<std::unique_ptr<row_ptrs>> ptrs;
    scan_state scan = {};
    filter_state filter = {};
    sum_state sum = {}, sink = {};
    limit_state limit = {};
    index_state index = {};
    fetch_state fetch = {};
    join_state join = {};
    PGBUF_COPY_BUFFER_HANDLE copy = nullptr;

    ~chain ()
    {
      if (copy != nullptr)
	{
	  pgbuf_copy_buffer_free (copy);
	}
    }

    ROWSET *own (std::vector<int> types, uint16_t cap)
    {
      buffers.emplace_back (new rowset_buffer (out_of (types, cap)));
      give_arena (buffers.back ()->rs ());
      return buffers.back ()->rs ();
    }
    void give_arena (ROWSET *rs)	// no batch allocates
    {
      arenas.emplace_back ((256 * 1024) / 8);
      rs->arena.base = (char *) (((uintptr_t) arenas.back ().data () + 63) & ~ (uintptr_t) 63);
      rs->arena.cap = 255 * 1024;
    }
    ROWSET *shared (ROWSET *from, uint32_t extra = 0)	// the columns of from; extra ones are of type INTEGER and its own
    {
      std::vector<int> types (from->col_cnt + extra, DB_TYPE_INTEGER);
      buffers.emplace_back (new rowset_buffer (out_of (types, from->cap)));
      ROWSET *rs = buffers.back ()->rs ();
      for (uint32_t c = 0; c < from->col_cnt; c++)
	{
	  rs->cols[c] = from->cols[c];
	}
      rs->has_values = 0;
      return rs;
    }
    row_ptrs *pointers ()
    {
      ptrs.emplace_back (new row_ptrs);
      return ptrs.back ().get ();
    }
    void link (node *parent, node *child, ROWS_FN rows, const ROW_SOURCE_VTABLE *vt)
    {
      child->base.parent = base (parent);
      child->base.vtbl = vt;
      child->rows = rows;
      child->to = parent;
      if (parent->base.first_child == nullptr)
	{
	  parent->base.first_child = base (child);
	}
      else
	{
	  parent->base.first_child->next_sibling = base (child);
	}
    }
    void pick (node *n, bool today, RS_NEXT_FN with_look, RS_NEXT_FN one_look, RUN_FN run)
    {
      n->base.next_fn = today ? with_look : one_look;
      n->run = run;
    }

    // filter_in: the scan evaluates it; else a node of its own does. Without prog_name there is none
    void make_scan (const table &t, const std::string &prog_name, bool filter_in, bool filter_node, uint16_t cap,
		    const form &f,
		    std::vector<int> early, std::vector<int> late)
    {
      std::vector<int> types = t.type;
      scan.t = &t;
      scan.early = early;
      scan.late = late;
      if (scan.above.empty ())
	{
	  scan.above = late;
	}
      scan.in = pointers ();
      scan.kept = pointers ();
      if (copy == nullptr)
	{
	  copy = pgbuf_copy_buffer_alloc ();
	}
      scan.copy = copy;
      scan.ahead = f.ahead;
      scan.lazy = f.lazy;
      scan.one_pass = f.one_pass;
      scan.next = f.next;
      PGBUF_INIT_WATCHER (&scan.watcher, PGBUF_ORDERED_HEAP_NORMAL, &t.hfid);
      prog.reset (new program (th, prog_name + "." + std::to_string (cap)));
      ctx = prog->ctx;
      ROWSET_EXPR_STATE *x = ctx->exprs[0];
      scan.work = x->rs;
      give_arena (scan.work);
      set_domains (t, scan.work);
      scan.n.base.out = scan.work;
      if (filter_in)
	{
	  scan.x = x;
	  make_terms (x);
	  if (f.p == VALUE_FILL)
	    {
	      scan.n.base.out = own (types, cap);
	    }
	  set_domains (t, scan.n.base.out);
	  bind_scan_policy<true> (&scan.n, f);
	}
      else
	{
	  bind_scan_policy<false> (&scan.n, f);
	}
      if (filter_node)
	{
	  filter.x = x;
	  filter.n.base.out = shared (scan.n.base.out);
	  x->rs = filter.n.base.out;
	  x->masks[0] = &x->rs->mask;
	  link (&filter.n, &scan.n, filter_rows, &scan_vt);
	  pick (&filter.n, f.today, filter_next<true>, filter_next<false>, filter_run);
	}
    }
    // a term begins at the step that is the first to read a column
    void make_terms (const ROWSET_EXPR_STATE *x)
    {
      static const struct
      {
	const char *name;
	uint8_t a, b;
      } ops[] =
      {
#define X(name, dst, a, b, aux, flags, facts, effects, check, loops) { #name, REX_##a, REX_##b },
	ROWSET_EXPR_STEPS (X)
#undef X
      };
      std::vector<bool> seen (64, false);
      static const bool dump = std::getenv ("CONTRACT_DUMP") != nullptr;
      scan.terms.clear ();
      for (uint32_t i = x->start_cnt; i < x->step_cnt; i++)
	{
	  const ROWSET_EXPR_STEP &step = x->steps[i];
	  std::vector<int> cols;
	  for (int side = 0; side < 2; side++)
	    {
	      const uint8_t kind = side ? ops[step.op].b : ops[step.op].a;
	      const uint16_t v = side ? step.b : step.a;
	      if ((kind != REX_VALUE && kind != REX_VALUE_OR_NONE) || v == ROWSET_EXPR_NONE || x->values[v].kind != REX_COLUMN
		  || seen[x->values[v].col])
		{
		  continue;
		}
	      seen[x->values[v].col] = true;
	      cols.push_back (x->values[v].col);
	    }
	  if (!cols.empty ())
	    {
	      if (!scan.terms.empty ())
		{
		  scan.terms.back ().to = i;
		}
	      scan.terms.push_back ({ cols, scan.terms.empty () ? x->start_cnt : i, x->step_cnt });
	    }
	  if (dump)
	    {
	      std::printf ("step %u %s dst %d a %d b %d rows %d jump %d %s%d\n", i, ops[step.op].name, step.dst, step.a, step.b,
			   step.rows, step.jump, cols.empty () ? "" : "reads column ", cols.empty () ? 0 : cols[0]);
	    }
	}
      size_t cnt = 0;
      for (const auto &term : scan.terms)
	{
	  cnt += term.cols.size ();
	}
      NEVER (cnt != scan.early.size () || scan.terms.size () > 3);
      NEVER (scan.one_pass && (scan.terms[0].cols.size () != 1 || (scan.t->type[scan.terms[0].cols[0]] != DB_TYPE_INTEGER
			       && scan.t->type[scan.terms[0].cols[0]] != DB_TYPE_DATE)));
    }
    void set_domains (const table &t, ROWSET *rs)
    {
      for (size_t c = 0; c < t.domain.size (); c++)
	{
	  rs->cols[c]->domain = t.domain[c];
	}
    }
    // the sums of columns of the child (cols) and of the results 0 .. results - 1 of the program
    void make_query (const table &t, const std::string &prog_name, const form &f, std::vector<int> cols, int results)
    {
      sums_prog.reset (new program (th, prog_name + ".1024"));
      query.ctx = sums_prog->ctx;
      query.x = query.ctx->exprs[0];
      query.rs = query.x->rs;
      give_arena (query.rs);
      const int columns = (int) t.type.size ();
      for (uint32_t v = 0; v < query.x->prog->value_cnt; v++)	// its columns are the child's
	{
	  if (query.x->values[v].kind == REX_COLUMN && query.x->values[v].col < columns)
	    {
	      query.x->vals[v] = scan.n.base.out->cols[query.x->values[v].col];
	    }
	}
      for (int c = 0; c < columns; c++)
	{
	  query.rs->cols[c] = scan.n.base.out->cols[c];
	}
      query.cols = cols;
      for (int i = 0; i < results; i++)
	{
	  query.cols.push_back (columns + 1 + i);
	}
      make_sum (sum, &scan.n, &scan_vt, f, 0, 2, &scan);
      sum.q = &query;
    }
    void make_sum (sum_state &s, node *child, const ROW_SOURCE_VTABLE *vt, const form &f, int wide, int col,
		   scan_state *below)
    {
      s.wide = wide;
      s.col = col;
      s.below = below;
      s.n.base.vtbl = &sum_vt;
      link (&s.n, child, sum_rows, vt);
      pick (&s.n, f.today, sum_next<true>, sum_next<false>, sum_run);
    }
    void make_lookup (const table &t, uint16_t cap, const form &f, int k, std::vector<int> cols)
    {
      index.t = &t;
      index.k = k;
      index.n.base.out = own ({ DB_TYPE_OID }, cap);
      pick (&index.n, f.today, index_next<false>, index_next<true>, index_run);
      fetch.t = &t;
      fetch.cols = cols;
      fetch.in = pointers ();
      fetch.n.base.out = own (t.type, cap);
      PGBUF_INIT_WATCHER (&fetch.watcher, PGBUF_ORDERED_HEAP_NORMAL, &t.hfid);
      pick (&fetch.n, f.today, fetch_next<true>, fetch_next<false>, fetch_run);
      link (&fetch.n, &index.n, fetch_rows, &index_vt);
    }

    // open to close
    void execute (sum_state &root, uint32_t max_rows, bool is_push)
    {
      NEVER (qexec_rs_open (th, ctx, &root.n.base) != NO_ERROR);
      const RS_STATUS status = is_push ? run_child (th, ctx, &root.n.base, max_rows) : root.n.base.next_fn (th, ctx,
			       &root.n.base, max_rows);
      NEVER (status == RS_ERROR);
      NEVER (qexec_rs_close_pass (th, ctx, &root.n.base) != NO_ERROR);
      NEVER (pgbuf_get_hold_count (th) != 0);
    }
  };

  std::string without_zeros (std::string text)	// "numeric 12.500" is 12.5
  {
    text = text.substr (text.find_last_of (' ') + 1);
    if (text.find ('.') != std::string::npos)
      {
	while (text.back () == '0')
	  {
	    text.pop_back ();
	  }
	if (text.back () == '.')
	  {
	    text.pop_back ();
	  }
      }
    return text;
  }
  std::string number_text (const __int128 *total)	// not negative
  {
    __int128 all = 0;
    std::string digits;
    for (int scale = 0; scale < 12; scale++)
      {
	__int128 one = total[scale];
	for (int i = scale; i < 11; i++)
	  {
	    one *= 10;
	  }
	all += one;
      }
    for (int i = 0; i < 12 || all > 0; i++, all /= 10)
      {
	digits.insert (digits.begin (), (char) ('0' + (int) (all % 10)));
	if (i == 10)
	  {
	    digits.insert (digits.begin (), '.');
	  }
      }
    return without_zeros (digits);
  }
  std::string result_of (const sum_state &s)
  {
    char text[160];
    if (s.q != NULL)
      {
	std::string all;
	for (size_t i = 0; i < s.q->cols.size (); i++)
	  {
	    all += number_text (s.q->total[i]) + "/";
	  }
	return all + std::to_string (s.rows);
      }
    std::snprintf (text, sizeof (text), "%llu/%lld/%lld/%lld/%u.%u", (unsigned long long) s.rows, (long long) s.total,
		   (long long) s.num,
		   (long long) s.len, s.most.date, s.most.time);
    return text;
  }

  // ---------------------------------------------------------------- the cases
  struct bench
  {
    std::string name;
    int cap;
    std::vector<int> forms;	// of Forms
    double per;			// what the numbers are divided by
    std::string unit;
    std::function<void (chain &, const form &)> make;
    std::function<void (chain &, const form &)> run;	// one repetition
    std::string sql;		// the row executor, SA only
    int sql_repeat;
  };

  const std::vector<int> All_scan = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13 }, Copies = { 3, 4, 5, 7, 8, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 },
			 Waits = { 0, 1, 2, 3, 4, 5, 9, 10, 11 }, Lookup = { 1, 4, 10 };

  const std::vector<int> In_scan = { 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26 };

  std::vector<bench> make_benches ()
  {
    std::vector<bench> all;
    const table &narrow = Tables["tn"], &wide = Tables["tw"], &outer = Tables["o"];
    const double rows = 1000000;
    for (int w = 0; w < 2; w++) for (int pct :
				       {
					       100, 1
				       }) for (int in :
					     {
						     1, 0
					     }) for (int cap :
						   {
							   1, 64, 256, 1024
						   })
	    {
	      if (pct == 1 && (cap == 64 || cap == 256))
		{
		  continue;
		}
	      const table &t = w ? wide : narrow;
	      const std::string prog = t.name + "." + std::to_string (pct);
	      const std::string what = w ? "SUM (n), SUM (LENGTH (v)), MAX (d)" : "SUM (a)";
	      all.push_back (bench { std::string (w ? "wide " : "narrow ") + std::to_string (pct) + "% " + (in ? "scan[filter]>sum" : "scan>filter>sum"), cap,
				     in ? In_scan : All_scan, rows, "row read",
				     [=, &t] (chain &c, const form &f)
	      {
		c.make_scan (t, prog, in, !in, (uint16_t) cap, f, { 1 }, w ? std::vector<int> { 2, 3, 4 } : std::vector<int> { 2 });
		c.make_sum (c.sum, in ? &c.scan.n : &c.filter.n, in ? &scan_vt : &filter_vt, f, w ? 7 : 0, 2, &c.scan);
	      },
	      [=] (chain &c, const form &f)
	      {
		c.execute (c.sum, cap, f.is_push);
	      },
	      cap == 1024 && in ? "SELECT " + what + " FROM " + t.name + " WHERE p < " + std::to_string (pct) : "", 1 });
	    }
    for (int c = 2; c < 5; c++)
      {
	const char *const names[] = { "n NUMERIC", "v VARCHAR", "d DATETIME" };
	all.push_back (bench { std::string ("wide 100% only ") + names[c - 2], 1024, Copies, rows, "row read", [=, &wide] (chain &h, const form &f)
	{
	  h.make_scan (wide, "tw.100", true, false, 1024, f, { 1 }, { c });
	  h.make_sum (h.sum, &h.scan.n, &scan_vt, f, 1 << (c - 2), 2, &h.scan);
	},
	[] (chain &h, const form &f)
	{
	  h.execute (h.sum, 1024, f.is_push);
	}, "", 1 });
      }
    // lineitem: 4 quantity, 5 extendedprice, 6 discount, 7 tax, 10 shipdate
    {
      const table &l = Tables["lineitem"];
      const std::vector<int> &forms = Copies;
      all.push_back (bench { "TPC-H Q6", 1024, forms, 5998959, "row read", [=, &l] (chain &h, const form &f)
      {
	h.scan.above = { 5, 6 };
	h.make_scan (l, "q6f", true, false, 1024, f, { 4, 6, 10 }, { 5 });
	h.make_query (l, "q6e", f, {}, 1);
      },
      [] (chain &h, const form &f)
      {
	h.execute (h.sum, 1024, f.is_push);
      },
      "SELECT SUM (l_extendedprice * l_discount), COUNT (*) FROM lineitem WHERE l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24", 1 });
      all.push_back (bench { "TPC-H Q1 without GROUP BY", 1024, forms, 5998959, "row read", [=, &l] (chain &h, const form &f)
      {
	h.scan.above = { 4, 5, 6, 7 };
	h.make_scan (l, "q1f", true, false, 1024, f, { 10 }, { 4, 5, 6, 7 });
	h.make_query (l, "q1e", f, { 4, 5 }, 2);
      },
      [] (chain &h, const form &f)
      {
	h.execute (h.sum, 1024, f.is_push);
      },
      "SELECT SUM (l_quantity), SUM (l_extendedprice), SUM (l_extendedprice * (1 - l_discount)), SUM (l_extendedprice * (1 - l_discount) * (1 + l_tax)), COUNT (*) FROM lineitem WHERE l_shipdate <= DATE '1998-09-02'", 1 });
    }
    // a table that lies in the L3 cache (22 MB), read ten times
    for (int pct :
	 {
		 100, 1
	 })
      {
	const table &small = Tables["ts"];
	all.push_back (bench { "wide small " + std::to_string (pct) + "% scan[filter]>sum", 1024, Copies, rows, "row read", [=, &small] (chain &h, const form &f)
	{
	  h.make_scan (small, "tw." + std::to_string (pct), true, false, 1024, f, { 1 }, { 2, 3, 4 });
	  h.make_sum (h.sum, &h.scan.n, &scan_vt, f, 7, 2, &h.scan);
	},
	[] (chain &h, const form &f)
	{
	  for (int i = 0; i < 10; i++)
	    {
	      h.execute (h.sum, 1024, f.is_push);
	    }
	}, "", 1 });
      }
    for (int k :
	 {
		 1, 3, 10, 100
	 }) for (int cap :
		   {
			   1, 1024
		   })
	{
	  const int col = k == 1 ? 0 : k == 3 ? 1 : k == 10 ? 2 : 3;
	  all.push_back (bench { "join, " + std::to_string (k) + " inner", cap, Lookup, 10000, "outer row",
				 [=, &narrow, &outer] (chain &c, const form &f)
	  {
	    c.make_scan (outer, "o.0", false, false, (uint16_t) cap, f, { 0, 1, 2, 3 }, {});
	    c.make_lookup (narrow, (uint16_t) (k == 1 ? 1 : cap), f, k, { 2 });
	    c.index.outer = c.scan.n.base.out;
	    c.index.key_col = col;
	    c.join.k = k;
	    c.join.inner_col = 2;
	    c.join.own_col = c.scan.n.base.out->col_cnt;
	    if (k == 1)
	      {
		c.join.n.base.out = c.shared (c.scan.n.base.out, 1);
	      }
	    else
	      {
		ROWSET *out = c.join.n.base.out = c.shared (c.fetch.n.base.out);
		ROWSET *constant = c.own ({ DB_TYPE_INTEGER }, 1);
		out->cols[0] = constant->cols[0];
	      }
	    c.link (&c.join.n, &c.scan.n, join_outer_rows, &scan_vt);
	    c.link (&c.join.n, &c.fetch.n, join_inner_rows, &fetch_vt);
	    c.pick (&c.join.n, f.today, k == 1 ? join_one_next<true> : join_many_next<true>,
		    k == 1 ? join_one_next<false> : join_many_next<false>, join_run);
	    c.make_sum (c.sum, &c.join.n, &join_vt, f, false, k == 1 ? c.join.own_col : 2, nullptr);
	  },
	  [=] (chain &c, const form &f)
	  {
	    c.execute (c.sum, cap, f.is_push);
	  },
	  cap == 1024 ? "SELECT /*+ ORDERED USE_NL */ SUM (i.a) FROM o, tn i WHERE i.id " + (k == 1 ? std::string ("= o.id") : ">= o.l" + std::to_string (k) + " AND i.id < o.l" + std::to_string (k) + " + " + std::to_string (k)) : "", 1 });
	}
    for (int w = 0; w < 2; w++) for (int cap :
				       {
					       1, 1024
				       })
	{
	  const table &t = w ? wide : narrow;
	  all.push_back (bench { std::string (w ? "wide" : "narrow") + " LIMIT 10", cap, Waits, 2000, "execution",
				 [=, &t] (chain &c, const form &f)
	  {
	    c.make_scan (t, t.name + ".100", true, false, (uint16_t) cap, f, { 1 }, w ? std::vector<int> { 2, 3, 4 } :
			 std::vector<int> { 2 });
	    c.limit.limit = 10;
	    c.limit.n.base.out = c.shared (c.scan.n.base.out);
	    c.link (&c.limit.n, &c.scan.n, limit_rows, &scan_vt);
	    c.pick (&c.limit.n, f.today, limit_next<true>, limit_next<false>, limit_run);
	    c.make_sum (c.sink, &c.limit.n, &limit_vt, f, w ? 7 : 0, 2, nullptr);
	  },
	  [=] (chain &c, const form &f)
	  {
	    for (int i = 0; i < 2000; i++)
	      {
		c.execute (c.sink, cap, f.is_push);
	      }
	  },
	  cap == 1024 ? std::string (w ? "SELECT n, v, d FROM " : "SELECT a FROM ") + t.name + " WHERE p < 100 LIMIT 10" : "", 2000 });
	}
    for (int w = 0; w < 2; w++)
      {
	const table &t = w ? wide : narrow;
	all.push_back (bench { std::string (w ? "wide" : "narrow") + " one row by primary key", 1, Lookup, 10000, "execution",
			       [=, &t] (chain &c, const form &f)
	{
	  c.prog.reset (new program (c.th, "o.0.1"));
	  c.ctx = c.prog->ctx;
	  c.make_lookup (t, 1, f, 1, w ? std::vector<int> { 2, 3, 4 } : std::vector<int> { 2 });
	  c.make_sum (c.sink, &c.fetch.n, &fetch_vt, f, w ? 7 : 0, 2, nullptr);
	},
	[=] (chain &c, const form &f)
	{
	  for (int i = 0; i < 10000; i++)
	    {
	      c.index.key = (int64_t) i * 97 % 1000000;
	      c.execute (c.sink, 1, f.is_push);
	    }
	},
	std::string (w ? "SELECT n, v, d FROM " : "SELECT a FROM ") + t.name + " WHERE id = ?", 10000 });
      }
    return all;
  }

  void load_table (THREAD_ENTRY *th, const std::string &name)
  {
    table &t = Tables[name];
    OR_CLASSREP *rep;
    int at = -1;
    t.name = name;
    if (xlocator_find_class_oid (th, ("dba." + name).c_str (), &t.class_oid, NULL_LOCK) != LC_CLASSNAME_EXIST)
      {
	std::printf ("no table %s\n", name.c_str ());
	return;
      }
    NEVER (heap_get_class_hfid (th, &t.class_oid, &t.hfid, NULL) != NO_ERROR);
    rep = heap_classrepr_get (th, &t.class_oid, NULL, NULL_REPRID, &at);
    NEVER (rep == NULL);
    for (int c = 0; c < rep->n_attributes; c++) for (int i = 0; i < rep->n_attributes; i++)
	{
	  const OR_ATTRIBUTE &a = rep->attributes[i];
	  if (a.def_order == c)
	    {
	      t.type.push_back (a.type);
	      t.location.push_back (a.location);
	      t.position.push_back (a.position);
	      t.domain.push_back (a.domain);
	    }
	}
    NEVER ((int) t.type.size () != rep->n_attributes);
    for (int i = 0; i < rep->n_attributes; i++)
      {
	const OR_ATTRIBUTE &a = rep->attributes[i];
	std::printf ("%s column %d: type %d fixed %d location %d position %d\n", name.c_str (), a.def_order, a.type, a.is_fixed,
		     a.location, a.position);
      }
    std::printf ("%s: %d variable, fixed length %d\n", name.c_str (), rep->n_variable, rep->fixed_length);
    t.fixed_len = rep->fixed_length;
    if (rep->n_indexes > 0)
      {
	t.pk = rep->indexes[0].btid;
      }

    t.vot = 0;	// set below

    // the first record says the word that all have, and every row its OID by its id, column 0
    VPID next = { t.hfid.hpgid, t.hfid.vfid.volid };
    PGBUF_WATCHER watcher;
    PGBUF_INIT_WATCHER (&watcher, PGBUF_ORDERED_HEAP_NORMAL, &t.hfid);
    std::map<int, uint64_t> words;
    uint64_t pages = 0, by_page = 0, records = 0;
    while (!VPID_ISNULL (&next))
      {
	const VPID vpid = next;
	NEVER (pgbuf_ordered_fix (th, &vpid, OLD_PAGE, PGBUF_LATCH_READ, &watcher) != NO_ERROR);
	NEVER (heap_vpid_next (th, &t.hfid, watcher.pgptr, &next) != NO_ERROR);
	const heap_chain_image *chain;
	by_page += (word_mask (Snapshot, watcher.pgptr, &chain) & (OR_MVCC_FLAG_VALID_INSID << OR_RECORD_FLAG_SHIFT_BITS)) == 0;
	RECDES rec;
	PGSLOTID slot = 0;
	while (! (chain != NULL && (chain->flags & 1)) && spage_next_record (watcher.pgptr, &slot, &rec, PEEK) == S_SUCCESS)
	  {
	    if (rec.type != REC_HOME)
	      {
		continue;
	      }
	    const int word = OR_GET_INT (rec.data);
	    words[word]++;
	    records++;
	    if (t.vot == 0)
	      {
		NEVER ((word & OR_OFFSET_SIZE_FLAG) == OR_OFFSET_SIZE_4BYTE);
		t.two = (word & OR_OFFSET_SIZE_FLAG) == OR_OFFSET_SIZE_2BYTE;
		t.vot = OR_VAR_TABLE_SIZE_INTERNAL (rep->n_variable, (t.two ? OR_SHORT_SIZE : OR_BYTE_SIZE));
	      }
	    if (name == "lineitem")
	      {
		continue;
	      }
	    const char *fix = rec.data + mvcc_header_size_lookup[ (word >> OR_RECORD_FLAG_SHIFT_BITS) & OR_RECORD_MVCC_FLAG_MASK] +
			      t.vot;
	    const int id = OR_GET_INT (fix + t.location[0]);
	    if (t.oids.size () <= (size_t) id)
	      {
		t.oids.resize (id + 1);
	      }
	    t.oids[id] = OID { vpid.pageid, slot, vpid.volid };
	  }
	pages++;
	pgbuf_ordered_unfix (th, &watcher);
      }
    std::printf ("table %s: %zu rows, %llu pages (%llu older than the snapshot), first words", name.c_str (),
		 (size_t) records, (unsigned long long) pages,
		 (unsigned long long) by_page);
    for (const auto &w : words)
      {
	std::printf (" %08x x %llu", w.first, (unsigned long long) w.second);
      }
    std::printf ("\n");
    t.want = words.begin ()->first & (OR_MVCC_REPID_MASK | OR_OFFSET_SIZE_FLAG);
    heap_classrepr_free (rep, &at);
  }

  bool in_list (const char *list, int cap)	// "1,1024"
  {
    return ("," + std::string (list) + ",").find ("," + std::to_string (cap) + ",") != std::string::npos;
  }
  bool form_in (const char *list, const std::string &name)	// "A1;B;sql"
  {
    return (";" + std::string (list) + ";").find (";" + name + ";") != std::string::npos;
  }
  bool name_in (const char *list, const std::string &name)	// parts of names, separated by ;
  {
    std::string rest = std::string (list) + ";";
    for (size_t at; (at = rest.find (';')) != std::string::npos; rest = rest.substr (at + 1))
      {
	if (at > 0 && name.find (rest.substr (0, at)) != std::string::npos)
	  {
	    return true;
	  }
      }
    return false;
  }

  // CONTRACT_MODE: count (instructions), time (ns of CPU, forms in turn), hold (latches; a build with HOLD=1), one (a loop for perf)
  void run_all (THREAD_ENTRY *th)
  {
    const std::string mode = std::getenv ("CONTRACT_MODE");
    const char *only = std::getenv ("CONTRACT_ONLY"), *only_form = std::getenv ("CONTRACT_FORM"),
		*only_cap = std::getenv ("CONTRACT_CAP");
    const int rounds = std::getenv ("CONTRACT_ROUNDS") ? std::atoi (std::getenv ("CONTRACT_ROUNDS")) : 3;
    FILE *out = std::fopen (std::getenv ("CONTRACT_OUT"), "w");
    NEVER (out == nullptr);
    Snapshot = logtb_get_mvcc_snapshot (th);
    for (const char *name :
	 { "tn", "tw", "o", "ts", "lineitem"
	 })
      {
	load_table (th, name);
      }
    open_counter ();
    for (const bench &b : make_benches ())
      {
	if ((only != nullptr && !name_in (only, b.name)) || (only_cap != nullptr && !in_list (only_cap, b.cap)))
	  {
	    continue;
	  }
	struct runner
	{
	  std::string name;
	  std::function<void ()> run;
	  std::vector<double> cpu, elapsed;
	};
	std::vector<std::unique_ptr<chain>> chains;
	std::vector<runner> runners;
	std::string first;
	for (const int i : b.forms)
	  {
	    if (only_form != nullptr && !form_in (only_form, Forms[i].name))
	      {
		continue;
	      }
	    chain *c = new chain;
	    chains.emplace_back (c);
	    c->th = th;
	    b.make (*c, Forms[i]);
	    runners.push_back (runner { Forms[i].name, [&b, c, i] { b.run (*c, Forms[i]); }, {}, {} });
	    runners.back ().run ();	// warm, and the results are equal
	    const std::string got = result_of (c->sum.n.base.vtbl != nullptr ? c->sum : c->sink);
	    if (first.empty ())
	      {
		first = got;
		std::fprintf (out, "result|%s|%d|%s\n", b.name.c_str (), b.cap, got.c_str ());
	      }
	    if (got != first)
	      {
		std::fprintf (stderr, "DIFFERENT %s %d %s: %s, not %s\n", b.name.c_str (), b.cap, Forms[i].name, got.c_str (),
			      first.c_str ());
		std::abort ();
	      }
	  }
#if defined (SA_MODE)
	DB_SESSION *session = nullptr;
	if (!b.sql.empty () && (only_form == nullptr || form_in (only_form, "sql")))
	  {
	    session = db_open_buffer (b.sql.c_str ());
	    const int id = db_compile_statement (session);
	    if (id < 1)
	      {
		std::fprintf (stderr, "%s: %s\n", b.sql.c_str (), db_error_string (3));
		std::abort ();
	      }
	    const auto statement = [&b, session, id] (bool show) -> std::string
	    {
	      std::string text;
	      for (int i = 0; i < b.sql_repeat; i++)
		{
		  DB_QUERY_RESULT *result = nullptr;
		  DB_VALUE key;
		  db_make_int (&key, (int) ((int64_t) i * 97 % 1000000));
		  if (b.sql.back () == '?')
		    {
		      NEVER (db_push_values (session, 1, &key) != NO_ERROR);
		    }
		  NEVER (db_execute_and_keep_statement (session, id, &result) < 0);
		  if (show && i == 0 && db_query_first_tuple (result) == DB_CURSOR_SUCCESS)
		    {
		      for (int c = 0; c < db_query_column_count (result); c++)
			{
			  DB_VALUE value;
			  db_query_get_tuple_value (result, c, &value);
			  text += (c ? "/" : "") + without_zeros (item_text (&value));
			  db_value_clear (&value);
			}
		    }
		  db_query_end (result);
		}
	      return text;
	    };
	    const std::string got = statement (true);
	    std::fprintf (out, "result of row executor|%s|%s\n", b.name.c_str (), got.c_str ());
	    if (b.name.compare (0, 3, "TPC") == 0 && !first.empty () && got != first)
	      {
		std::fprintf (stderr, "DIFFERENT %s: row executor %s, not %s\n", b.name.c_str (), got.c_str (), first.c_str ());
		std::abort ();
	      }
	    runners.push_back (runner { "row executor", [statement] { (void) statement (false); }, {}, {} });
	  }
#endif
	hold = {};
	for (int round = 0; round < rounds; round++) for (size_t at = 0; at < runners.size (); at++)
	    {
	      runner &r = runners[ (at + round) % runners.size ()];
	      if (mode == "hold")
		{
		  hold = {};
		}
	      if (PARTS)
		{
		  std::memset (Clock.sum, 0, sizeof (Clock.sum));
		  mark (PARENT);
		  std::memset (Clock.sum, 0, sizeof (Clock.sum));
		}
	      timespec t0, t1;
	      clock_gettime (CLOCK_MONOTONIC, &t0);
	      const double from = mode == "count" ? (double) instructions () : cpu_ns ();
	      r.run ();
	      if (PARTS && r.name != "row executor")
		{
		  mark (PARENT);
		  static const double ns = [] ()
		  {
		    const double c = cpu_ns ();
		    const uint64_t t = __rdtsc ();
		    while (cpu_ns () - c < 2e8) {} return (cpu_ns () - c) / (double) (__rdtsc () - t);
		  }
		  ();
		  const char *const names[] = { "fix", "walk", "decode 1", "test 1", "decode 2", "test 2", "decode 3", "test 3", "decode late", "parent" };
		  for (int k = 0; k < PART_MAX; k++)
		    {
		      std::fprintf (out, "part|%s|%d|%s|%d|%s|%.2f|%.3f|%.1f\n", b.name.c_str (), b.cap, r.name.c_str (), round, names[k],
				    Clock.sum[k][0] * ns / b.per, Clock.sum[k][1] / b.per, Clock.sum[k][2] / b.per);
		    }
		  mark (PARENT);
		}
	      const double took = (mode == "count" ? (double) instructions () : cpu_ns ()) - from;
	      clock_gettime (CLOCK_MONOTONIC, &t1);
	      r.cpu.push_back (took / b.per);
	      r.elapsed.push_back ((t1.tv_sec - t0.tv_sec) * 1e3 + (t1.tv_nsec - t0.tv_nsec) / 1e6);
	      if (mode == "hold")
		{
#if HOLD
		  static const double ns = [] ()
		  {
		    const double c = cpu_ns ();
		    const uint64_t t = __rdtsc ();
		    while (cpu_ns () - c < 2e8) {} return (cpu_ns () - c) / (double) (__rdtsc () - t);
		  }
		  ();
		  const uint64_t n = std::min<uint64_t> (hold.cnt, sizeof (Held) / sizeof (Held[0]));
		  std::sort (Held, Held + n);
		  const auto at_part = [&] (double part)
		  {
		    return n ? Held[ (uint64_t) ((n - 1) * part)] * ns : 0.0;
		  };
		  std::fprintf (out, "hold|%s|%d|%s|%d|%llu|%.0f|%.0f|%.0f|%.0f|%.0f\n", b.name.c_str (), b.cap, r.name.c_str (), round,
				(unsigned long long) hold.cnt,
				hold.cnt ? hold.sum * ns / hold.cnt : 0.0, at_part (0.5), at_part (0.99), at_part (0.999), hold.longest * ns);
#endif
		}
	    }
	for (runner &r : runners)
	  {
	    std::sort (r.cpu.begin (), r.cpu.end ());
	    std::sort (r.elapsed.begin (), r.elapsed.end ());
	    std::fprintf (out, "%s|%s|%d|%s|%s|%.2f|%.2f|%.2f\n", mode.c_str (), b.name.c_str (), b.cap, b.unit.c_str (),
			  r.name.c_str (),
			  mode == "count" ? r.cpu.front () : r.cpu[r.cpu.size () / 2], r.cpu.front (), r.cpu.back ());
	    if (mode == "time")
	      {
		std::fprintf (out, "elapsed|%s|%d|ms|%s|%.2f|%.2f|%.2f\n", b.name.c_str (), b.cap, r.name.c_str (),
			      r.elapsed[r.elapsed.size () / 2], r.elapsed.front (),
			      r.elapsed.back ());
	      }
	  }
	std::fflush (out);
	runners.clear ();
#if defined (SA_MODE)
	if (session != nullptr)
	  {
	    db_close_session (session);
	  }
#endif
      }
    std::fclose (out);
    std::printf ("done\n");
  }
}

int main (int argc, char **argv)
{
  Work_dir = std::getenv ("CONTRACT_DIR");
  NEVER (er_init ((Work_dir + "/root/log/contract.err").c_str (), ER_NEVER_EXIT) != NO_ERROR);
#if defined (SA_MODE)
  ::testing::InitGoogleTest (&argc, argv);
  db_set_client_type (DB_CLIENT_TYPE_MAX);
  NEVER (db_login ("dba", NULL) != NO_ERROR);
  NEVER (db_restart ("contract", FALSE, "cdb") != NO_ERROR);
  if (std::string (std::getenv ("CONTRACT_MODE")) == "programs")
    {
      const char *q1 = "l_extendedprice * (1 - l_discount), l_extendedprice * (1 - l_discount) * (1 + l_tax)";
      const struct
      {
	const char *name, *table, *where, *list;
      } all[] =
      {
	{ "tn.100", "tn", "p < 100" }, { "tn.1", "tn", "p < 1" }, { "tw.100", "tw", "p < 100" }, { "tw.1", "tw", "p < 1" }, { "o.0", "o", "id >= 0" },
	{ "q6f", "lineitem", "l_shipdate >= DATE '1994-01-01' AND l_shipdate < DATE '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24" },
	{ "q6e", "lineitem", nullptr, "l_extendedprice * l_discount" }, { "q1f", "lineitem", "l_shipdate <= DATE '1998-09-02'" }, { "q1e", "lineitem", nullptr, q1 }
      };
      for (const auto &one : all) for (int cap :
					 {
						 1, 64, 256, 1024
					 })
	  {
	    if (db_find_class (one.table) == nullptr)
	      {
		er_clear ();
		continue;
	      }
	    row_path path (one.table, std::string ("SELECT ") + (one.list ? one.list : db_attribute_name (db_get_attributes (
				   db_find_class (one.table)))) + " FROM " + one.table
			   + (one.where ? std::string (" WHERE ") + one.where : ""));
	    NEVER (!path.ok ());
	    expr_rows rows (path, one.table, (uint16_t) cap, one.list != nullptr);
	    NEVER (!rows.native () || !rows.ok ());
	    std::ofstream file (Work_dir + "/" + one.name + "." + std::to_string (cap), std::ios::binary);
	    file.write ((const char *) rows.plan (), rows.plan ()->total_bytes);
	    if (cap == 1024)
	      {
		std::printf ("%s: %u steps\n", one.name, rows.prog ()->step_cnt);
	      }
	  }
      std::printf ("programs written\n");
    }
  else
    {
      exec_test_set_rs_vtable (RS_MOCK_VALUES, &expr_rows_vtable);
      exec_test_set_rs_size (RS_MOCK_VALUES, sizeof (expr_rows_state), sizeof (uint64_t));
      run_all (thread_get_thread_entry_info ());
    }
  (void) db_abort_transaction ();
  NEVER (db_shutdown () != NO_ERROR);
#else
  THREAD_ENTRY *th = nullptr;
  CHECK_ARGS check_args = { true, true };
  cubthread::initialize (th);
  NEVER (msgcat_init () != NO_ERROR || tz_load () != NO_ERROR);
  (void) sysprm_load_and_init ("cdb", NULL, SYSPRM_LOAD_ALL);
  NEVER (sync_initialize_sync_stats () != NO_ERROR || csect_initialize_static_critical_sections () != NO_ERROR);
  NEVER (boot_restart_server (th, false, "cdb", false, &check_args, NULL, true) != NO_ERROR);
  exec_test_set_rs_vtable (RS_MOCK_VALUES, &sum_vt);	// never called: the plan only carries the program
  exec_test_set_rs_size (RS_MOCK_VALUES, sizeof (ROW_SOURCE_STATE) + sizeof (void *), sizeof (uint64_t));
  run_together (1, [] (THREAD_ENTRY *thread_p, int)
  {
    run_all (thread_p);
  });
  (void) xboot_shutdown_server (th, ER_THREAD_FINAL);
#endif
  return 0;
}
