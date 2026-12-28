#!/bin/bash
# check.sh: a small database of its own (arm-chk) with 50,000 rows of lineitem: the programs compile, the sums are equal
export ARM=chk; . ${PROTO:?}/env.sh
if [ ! -e $R ]; then
  mkdir -p $R/conf $R/databases/cdb $R/log $R/tmp $R/var
  for e in $I/*; do b=$(basename $e); [ -e $R/$b ] || ln -s $e $R/$b; done
  cp $I/conf/*.* $R/conf/; cd $R/tmp
  cubrid createdb --db-volume-size=128M --log-volume-size=64M -F $R/databases/cdb cdb en_US.utf8 > $D/createdb.log 2>&1 || exit 1
  csql -S -u dba -i $S/lineitem.sql cdb; cubrid loaddb -S -u dba -d $S/lineitem-50k.obj cdb 2>&1 | tail -2
fi
cd $R/tmp
CONTRACT_MODE=programs $S/contract-sa || exit 1
for m in time count; do CONTRACT_MODE=$m CONTRACT_ROUNDS=2 CONTRACT_ONLY=TPC CONTRACT_OUT=$S/check-$m.txt $S/contract-sa > $D/check.log 2>&1; echo "sa $m rc=$?"; tail -3 $D/check.log; done
CONTRACT_MODE=count CONTRACT_ROUNDS=1 CONTRACT_ONLY=TPC CONTRACT_OUT=$S/check-sv.txt $S/contract-sv > $D/check.log 2>&1; echo "sv rc=$?"; tail -2 $D/check.log
cat $S/check-time.txt $S/check-count.txt
