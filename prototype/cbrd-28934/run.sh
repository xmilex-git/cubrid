#!/bin/bash
# ARM=sa|sv run.sh <sa|sv|hold> <count|time|hold> <out> [rounds]
. ${PROTO:?}/env.sh
cd $R/tmp; CONTRACT_MODE=$2 CONTRACT_OUT=$S/$3 CONTRACT_ROUNDS=${4:-3} $S/contract-$1 > $S/$3.log 2>&1; echo "$1 $2 rc=$?"; tail -5 $S/$3.log
