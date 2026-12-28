#!/bin/bash
# load.sh: the small table into both databases, lineitem into that of arm-sa, then the programs. Side by side
S=${PROTO:?}; N=${LINEITEM_DIR:?}
one () { export ARM=$1; . $S/env.sh; cd $R/tmp; csql -S -u dba -i $S/small.sql cdb 2>&1 | grep -iE "error|  100000"
  if [ $ARM = sa ]; then
    sed -i 's/^data_buffer_size=.*/data_buffer_size=2G/' $R/conf/cubrid.conf
    csql -S -u dba -i $S/lineitem.sql cdb; cubrid loaddb -S -u dba -d $N/lineitem.obj cdb 2>&1 | tail -1
    csql -S -u dba -c "UPDATE STATISTICS ON lineitem, ts" cdb
  fi
  CONTRACT_MODE=programs $S/contract-sa | tail -1; echo "$ARM ready"; }
one sa & one sv & wait
