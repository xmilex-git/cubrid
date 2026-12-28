#!/bin/bash
# hold2.sh: how long the page is held with the corrected loop. contract-hold is the server build, so arm-sv (no lineitem) and the wide table
export ARM=$1; . ${PROTO:?}/env.sh; cd $R/tmp
CONTRACT_MODE=hold CONTRACT_ROUNDS=5 CONTRACT_CAP=1024 CONTRACT_ONLY="100% scan[;1% scan[;TPC" CONTRACT_FORM="A1;B;A1 all;B one lazy;A2 one lazy;A2f one lazy" CONTRACT_OUT=$S/hold2.txt $S/contract-hold > $S/hold2.log 2>&1; echo "hold rc=$?"; grep -hE 'stop|DIFF' $S/hold2.log
