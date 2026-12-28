# the paths of this prototype; sourced. ARM=sa|sv: each has a root and a database of its own, so both run at the same time
S=${PROTO:?}; W=${WORKTREE:?}; T=$W/build_unit_release; I=${INSTALL:?}
. ${TOOLING:?}/tools/ci-gcc/env.sh > /dev/null; ulimit -c 0
D=$S/arm-${ARM:-sv}; R=$D/root
export CUBRID=$R CUBRID_DATABASES=$R/databases CUBRID_TMP=$R/tmp CONTRACT_DIR=$D CUBRID_CALL_STACK_DUMP_ON_ERROR=no CUBRID_STORED_PROCEDURE=no EXEC_TEST_ITEM=contract
export LD_LIBRARY_PATH=$T/sa:$T/cubrid:$T/cubrid-cci/cci:$I/lib PATH=$I/bin:$PATH
