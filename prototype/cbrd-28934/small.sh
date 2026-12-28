#!/bin/bash
# small.sh: the small table into both databases
S=${PROTO:?}
one () { export ARM=$1; . $S/env.sh; cd $R/tmp; csql -S -u dba -i $S/small.sql cdb 2>&1 | grep -iE "error|100000"; }
one sa & one sv & wait
