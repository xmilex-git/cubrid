#!/bin/bash
# compile.sh: contract-sa, contract-sv and contract-hold (server, with the latch times) with the commands of the release unit tree
. ${PROTO:?}/env.sh; cd $T || exit 2
one () { # <out> <test whose commands are taken> <flags>
  ninja -t commands bin/$2 | grep "$2" | tail -2 | sed -e "s#[^ ]*unit_tests/exec/$2.cpp\b#$S/contract.cpp#g" -e "s#[^ ]*$2.cpp.o\b#$S/$1.o#g" -e "s#-o bin/$2#-o $S/$1#g" -e "s#^: && ##; s# && :\$##" -e "s#-Werror[^ ]*##g" -e "s#-Wl,-rpath,[^ ]*##g" \
    -e "s# -c # $3 -falign-loops=64 -c #" > $S/$1.cmds
  bash -e $S/$1.cmds > $S/$1.build.log 2>&1; echo "$1 rc=$?"; grep -E 'error|undefined' $S/$1.build.log | cut -c1-260 | head -20
}
one contract-sa test_exec_rowset_functions "-DHOLD=0" &
one contract-sv test_exec_stop "-DHOLD=0" &
one contract-hold test_exec_stop "-DHOLD=1" &
one contract-parts test_exec_rowset_functions "-DHOLD=0 -DPARTS=1" &
wait
