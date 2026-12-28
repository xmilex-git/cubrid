#!/bin/bash
# compile-cost.sh: build compile-cost.cpp with the commands of the release unit tree of the frame, and run it
S=${PROTO:?}; W=${WORKTREE:?}; T=$W/build_unit_release; t=test_exec_plan_compile; n=compile-cost; I=${INSTALL:?}
. ${TOOLING:?}/tools/ci-gcc/env.sh > /dev/null; ulimit -c 0; cd $T || exit 2
ninja -t commands bin/$t | grep $t | tail -2 | sed -e "s#[^ ]*unit_tests/exec/$t.cpp\b#$S/$n.cpp#g" -e "s#[^ ]*$t.cpp.o#$S/$n.o#g" -e "s#-o bin/$t#-o $S/$n#g" -e "s#^: && ##; s# && :\$##" -e "s#-Werror[^ ]*##g" -e "s# -c # '-DCOST_OF=\"$W/unit_tests/exec/$t.cpp\"' -I$W/src/optimizer -c #" > $S/$n.cmds
bash -e $S/$n.cmds > $S/$n.build.log 2>&1; echo "build rc=$?"; grep -E 'error|undefined' $S/$n.build.log | cut -c1-240 | head
CUBRID=$I EXEC_TEST_ITEM=$n CUBRID_CALL_STACK_DUMP_ON_ERROR=no LD_LIBRARY_PATH=$T/sa:$T/cubrid-cci/cci:$I/lib PATH=$I/bin:$PATH $S/$n > $S/$n.log 2>&1; echo "run rc=$?"; grep -E '^COST|FAILED' $S/$n.log
