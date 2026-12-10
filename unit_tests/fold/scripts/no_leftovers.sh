#!/bin/bash
# no_leftovers.sh <run dir>: the last item of the fold label. No process carries a root under <run dir> as its
# CUBRID or an item's environment (a test binary, a namespace holder), and no root is left there (a failed item keeps its root for reading: the run is red then anyway).
run_dir="${1:?run dir}"
left=0
for environ in /proc/[0-9]*/environ; do
  root=$({ tr "\0" "\n" < "$environ"; } 2>/dev/null | /usr/bin/grep -m1 -E "^(CUBRID=$run_dir/|FOLD_TEST_RUN_DIR=$run_dir\$)")
  if [ -n "$root" ]; then
    pid=${environ#/proc/}; pid=${pid%/environ}
    echo "left: pid $pid $(tr '\0' ' ' < /proc/$pid/cmdline 2>/dev/null) $root"
    left=1
  fi
done
for root in "$run_dir"/*; do
  [ -e "$root" ] || continue
  echo "left: $root"
  left=1
done
exit $left
