# CBRD-28934: push against pull between two operators (prototype, not for a merge)

`contract.cpp` reads heap pages of the engine and hands batches from a scan to a parent in several ways. It answers one
question: may a scan keep its page fixed while its parent works, and does a push from the child pay? It is no part of any build.

| Name | Form |
|---|---|
| A1 | pull, the page is copied |
| A2 | pull, the values are copied, the batch ends with its page |
| A2f | pull, the values are copied, the batch goes on over several pages |
| B | pull, the page stays fixed until the next call |
| C | push, the page stays fixed |
| sql | the same statement on the row executor (SA mode only) |
| "one lazy" | the corrected loop: the first filter column is decoded in the walk, the others only for the rows that are left |
| "next" | the record 8 slots further is prefetched |

## Result tables

Each line: `kind|case|rows in a batch|unit|form|median|least|most` (`count`: the first number is the least). A `hold` line without a unit has
the round and the number of latches, then the mean, median, 99 %, 99.9 % and longest time in ns.

- `turn2.txt`, `turn3.txt`, `cause2.txt`: CPU time, three turns of five rounds. The decision is made from the medians of these.
- `hold2.txt`: how long the latch of a page is held. `parts2.txt`: the parts of a pass. `count*.txt`: instructions.
- `quiet-*.txt`: elapsed times of the first loop, on a host that was not quiet. Do not use them for a decision.
- `check-*.txt`: 50,000 rows of lineitem, to see that the sums are equal.

## To build and run it

The base is commit 11fa65b25b; the numbers were taken at 6591aca6f2, with a release tree of `unit_tests/exec`. The scripts need:

- `PROTO`: this directory. `WORKTREE`: a checkout with `build_unit_release`. `INSTALL`: its install.
- `TOOLING`: a checkout of the tooling repository (`tools/heavy`, `tools/bench-env`, `tools/ci-gcc`).
- `LINEITEM_DIR`: a directory with `lineitem.obj`, TPC-H scale 1. `check.sh` needs `lineitem-50k.obj` here, its first 50,000 rows.

`compile.sh` builds, `setup.sh` makes a database, `quiet-load.sh` loads it.

Host paths in the scripts were replaced by these variables, and the sources were formatted, for this commit. Neither has run or been
compiled in this form.
`night*.sh` (elapsed times on a quiet host) and `compile-cost.*` (the cost of a compilation, for the branch
wip/cbrd-28934-frame) were written and never run.
