#!/bin/bash
# quiet-run.sh <out> <cases> <rounds>: elapsed and CPU time, forms and row executor in turn, one thread, 4 cores of one node; the caller holds the host
out=$1; REPO=${TOOLING:?}; S=${PROTO:?}; B=$REPO/tools/bench-env/bench-env; name=c28934-$out
$B open $name 4 12 || exit 1
cat > $S/$out.inner.sh <<EOI
#!/bin/bash
export ARM=sa; . $S/env.sh; X=\$D/code-$out; mkdir -p \$X
cp -L \$T/sa/libcubridsa.so $S/contract-sa \$X/; ln -sf libcubridsa.so \$X/\$(ldd \$X/contract-sa | awk '/libcubridsa/ {print \$1}')
export LD_LIBRARY_PATH=\$X:\$LD_LIBRARY_PATH; ldd \$X/contract-sa | grep libcubridsa; cd \$R/tmp
CONTRACT_MODE=time CONTRACT_ROUNDS=$3 CONTRACT_CAP=1024 CONTRACT_ONLY="$2" CONTRACT_FORM="A1;A2;A2f;B;A1 all;A2 one lazy;A2f one lazy;B one lazy;B next lazy;C one lazy;sql" CONTRACT_OUT=$S/$out.txt \$X/contract-sa > $S/$out.log 2>&1; echo "$out rc=\$?"; grep -i different $S/$out.log
EOI
date; echo "load before: $(cat /proc/loadavg)"; $B run $name bash $S/$out.inner.sh; echo "load after: $(cat /proc/loadavg)"; date; $B close $name
