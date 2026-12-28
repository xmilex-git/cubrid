#!/bin/bash
# prof.sh <arm> <case> <cap> <form> [lines]: where the instructions (or EVENT) go, by function. A second perf of this user can take the locked memory: try again
export ARM=$1; . ${PROTO:?}/env.sh; cd $R/tmp; n=$(echo "$1-$2-$3-$4" | tr -c 'a-zA-Z0-9\n-' _); P=perf
echo "== $n"
for try in 1 2 3 4 5; do
  CONTRACT_MODE=count CONTRACT_OUT=$D/prof-$n.txt CONTRACT_ROUNDS=${ROUNDS:-8} CONTRACT_ONLY="$2" CONTRACT_CAP=$3 CONTRACT_FORM="$4" timeout 100 $P record -m 8 -e ${EVENT:-instructions:u -c 1000003} -o $D/prof-$n.data $S/contract-$1 > $D/prof-$n.log 2>&1 && break
  echo "try $try failed: $(tail -2 $D/prof-$n.log)"; sleep 3
done
grep count $D/prof-$n.txt; $P report -i $D/prof-$n.data --stdio --no-children -F overhead,symbol 2>/dev/null | grep -v '^#' | grep -v '^$' | head -${5:-22} | cut -c1-170
