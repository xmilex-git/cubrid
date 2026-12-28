#!/bin/bash
# cause.sh: each reason alone and all together: the parts of the pass, then CPU time with the row executor beside, on 4 cores of one node
REPO=${TOOLING:?}; S=${PROTO:?}; B=$REPO/tools/bench-env/bench-env; name=c28934-cause
$B open $name 4 12 || exit 1
cat > $S/cause.inner.sh <<'EOI'
#!/bin/bash
export ARM=sa; . ${PROTO:?}/env.sh; cd $R/tmp; export CONTRACT_CAP=1024
CONTRACT_MODE=time CONTRACT_ROUNDS=5 CONTRACT_ONLY="TPC;100% scan[;1% scan[" CONTRACT_FORM="B;B one lazy;B next lazy;A1 all" CONTRACT_OUT=$S/parts2.txt $S/contract-parts > $S/parts.log 2>&1; echo "parts rc=$?"
CONTRACT_MODE=time CONTRACT_ROUNDS=5 CONTRACT_ONLY="TPC;100% scan[;1% scan[" CONTRACT_FORM="A1;B;C;B all;A1 all;B one lazy;B next lazy;A2 one lazy;A2f one lazy;C one lazy;sql" CONTRACT_OUT=$S/cause2.txt $S/contract-sa > $S/cause.log 2>&1; echo "time rc=$?"
grep -hE 'stop|DIFF' $S/parts.log $S/cause.log
EOI
cat /proc/loadavg; $B run $name bash $S/cause.inner.sh; cat /proc/loadavg; $B close $name
