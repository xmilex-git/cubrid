#!/bin/bash
# night.sh: waits for 19:00 KST of today, then the elapsed times on the free host
S=${PROTO:?}; H=${TOOLING:?}/tools/heavy/heavy
w=$(( $(TZ=Asia/Seoul date -d 'today 19:00' +%s) - $(date +%s) )); [ $w -gt 0 ] && sleep $w
echo "== heavy status before the start"; $H status
$H all bash $S/night1.sh; $H all bash $S/night2.sh; date
