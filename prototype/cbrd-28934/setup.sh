#!/bin/bash
# ARM=sa|sv setup.sh: a CUBRID root of the arm with the database cdb, loaded, and the filter programs. The root must not exist
. ${PROTO:?}/env.sh
[ ! -e $R ] || { echo "the root exists"; exit 2; }
mkdir -p $R/conf $R/databases/cdb $R/log $R/tmp $R/var
for e in $I/*; do b=$(basename $e); [ -e $R/$b ] || ln -s $e $R/$b; done
cp $I/conf/*.* $R/conf/
sed -i 's/^data_buffer_size=.*/data_buffer_size=512M/' $R/conf/cubrid.conf
cd $R/tmp
cubrid createdb --db-volume-size=512M --log-volume-size=256M -F $R/databases/cdb cdb en_US.utf8 > $D/createdb.log 2>&1 || { cat $D/createdb.log; exit 1; }
csql -S -u dba -i $S/load.sql cdb > $D/load.log 2>&1; echo "$ARM load rc=$?"; grep -iE "error|^ +1000000" $D/load.log
CONTRACT_MODE=programs $S/contract-sa; echo "$ARM programs rc=$?"
