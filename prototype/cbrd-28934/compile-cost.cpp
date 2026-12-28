// instructions of a short statement from its text to its end, plan cache off: row_source_executor off and on, and of the two new calls alone. Never committed.
#pragma GCC diagnostic ignored "-Wsubobject-linkage"
#define main main_of_the_tests
#include COST_OF
#undef main
#include "query_planner.h"
#include "xasl.h"
#include "xasl_plan_lower.h"
#include <linux/perf_event.h>
#include <sys/syscall.h>
#include <unistd.h>
#include <climits>
static int fd;
static long long now ()
{
  long long v = 0;
  if (read (fd, &v, 8) != 8)
    {
      std::abort ();
    }
  return v;
}
class CompileCost : public PlanCompile {};
static long long cost_of (const char *sql)
{
  long long best = LLONG_MAX;
  for (int t = 0; t < 200; t++)
    {
      const long long from = now ();
      DB_SESSION *s = db_open_buffer (sql);
      const int id = db_compile_statement (s);
      DB_QUERY_RESULT *r = nullptr;
      const int rc = db_execute_and_keep_statement (s, id, &r);
      if (r != nullptr)
	{
	  db_query_end (r);
	}
      db_close_session (s);
      const long long to = now ();
      EXPECT_GE (rc, 0);
      best = std::min (best, to - from);
    }
  return best;
}
TEST_F (CompileCost, It)
{
  perf_event_attr at = {};
  at.size = sizeof (at);
  at.type = PERF_TYPE_HARDWARE;
  at.config = PERF_COUNT_HW_INSTRUCTIONS;
  at.exclude_kernel = 1;
  at.exclude_hv = 1;
  fd = (int) syscall (__NR_perf_event_open, &at, 0, -1, -1, 0);
  ASSERT_GE (fd, 0);
  cache_off off;
  for (const char *sql :
       { "SELECT 1", "SELECT s FROM pc_t WHERE a = 3", "SELECT a, s FROM pc_t WHERE b = 1",
	 "SELECT x.b, y.c FROM pc_t x, pc_u y WHERE x.a = y.a AND x.b = 1"
       })
    {
      must_run (ARM_LEGACY_EXECUTOR);
      const long long legacy = cost_of (sql);
      must_run (ARM_ROW_SOURCE_EXECUTOR);
      const long long on = cost_of (sql);
      std::printf ("COST|%s|off %lld|on %lld|difference %lld\n", sql, legacy, on, on - legacy);
    }
  static QO_PLAN plan;
  static XASL_NODE xasl;
  xasl.type = BUILDLIST_PROC;
  xasl.option = Q_ALL;
  xasl.scan_op_type = S_SELECT;
  plan.plan_type = QO_PLANTYPE_SCAN;
  plan.plan_un.scan.scan_method = QO_SCANMETHOD_SEQ_SCAN;
  long long draft = LLONG_MAX, refusal = LLONG_MAX, empty = LLONG_MAX;
  const char *words = nullptr;
  for (int t = 0; t < 50; t++)
    {
      long long a = now (), b = now ();
      empty = std::min (empty, b - a);
      a = now ();
      xasl_plan_draft_block (&xasl, &plan);
      b = now ();
      draft = std::min (draft, b - a);
      a = now ();
      words = xasl_plan_refusal (&xasl);
      b = now ();
      refusal = std::min (refusal, b - a);
    }
  std::printf ("COST|draft of a block %lld|judgment %lld|%s\n", draft - empty, refusal - empty, words);
}
int main (int argc, char **argv)
{
  ::testing::GTEST_FLAG (filter) = "CompileCost.*";
  return main_of_the_tests (argc, argv);
}
