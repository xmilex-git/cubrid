#!/bin/bash
# recount.sh: the instructions of the scan cases after the changes (A2f, the corrected loop)
S=${PROTO:?}
(CONTRACT_ONLY="scan[;TPC" ARM=sa bash $S/run.sh sa count count2-sa.txt 1) & (CONTRACT_ONLY="scan" ARM=sv bash $S/run.sh sv count count2-sv.txt 1) & wait
