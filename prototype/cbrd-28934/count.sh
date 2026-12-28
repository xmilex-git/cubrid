#!/bin/bash
# count.sh: the instructions of all cases, both arms at the same time
S=${PROTO:?}
ARM=sa bash $S/run.sh sa count count-sa.txt 1 & ARM=sv bash $S/run.sh sv count count-sv.txt 1 & wait
