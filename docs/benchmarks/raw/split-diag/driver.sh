#!/usr/bin/env bash
# split-diag driver: runs arms interleaved in the splitdiag lab, keeps raw per run.
# usage: driver.sh <outdir> <rounds> <arm>...
set -u
OUT="$1"; R="$2"; shift 2
P="${P:-ppsplitdiag}"
PY="${PY:-/nix/store/g9j1gfh2xp5c3r29saidh8m0xagvkxfr-python3-3.14.7-env/bin/python3}"
DL=/root/.local/state/pipedpeer/daemon.log
mkdir -p "$OUT"
for r in $(seq 1 "$R"); do
  for arm in "$@"; do
    d="$OUT/$arm-r$r"; rm -rf "$d"; mkdir -p "$d"
    declare -A off
    for i in 1 2 3 4; do off[$i]=$(docker exec $P-$i stat -c %s $DL); done
    cut -d' ' -f1-3 /proc/loadavg > "$d/hostload"
    case "$arm" in
      plain) cmd="$PY task.py" ;;
      noshim) cmd="pipedpeer run -e PIPEDPEER_SHIM=0 task.py" ;;
      auto) cmd="pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 -e PIPEDPEER_VERBOSE=1 task.py" ;;
      force1) cmd="pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 --distribute force task.py" ;;
      auto1) cmd="pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 task.py" ;;
      force|headcount) cmd="pipedpeer run -e PIPEDPEER_RESPECT_POOL_SIZE=1 -e PIPEDPEER_VERBOSE=1 --distribute force task.py" ;;
      bench) cmd="PIPEDPEER_RESPECT_POOL_SIZE=1 pipedpeer run task.py --distribute force" ;;  # scripts/bench-split.sh:51 verbatim
      *) echo "unknown arm $arm" >&2; exit 2 ;;
    esac
    docker exec -w /root/sd $P-1 sh -c 's=$(date +%s.%N); '"$cmd"' > /root/sd/run.log 2>&1; rc=$?; e=$(date +%s.%N); echo "$s $e $rc"' > "$d/time"
    docker cp -q $P-1:/root/sd/run.log "$d/run.log" 2>/dev/null || echo "WARN: no run.log for $d" >&2
    if [ "$arm" != plain ]; then
      j=$(docker exec $P-1 sh -c 'ls -t /var/lib/pipedpeer/pipedpeer/jobs | head -1')
      for f in receipt.json steps.json metadata.json; do docker cp -q "$P-1:/var/lib/pipedpeer/pipedpeer/jobs/$j/$f" "$d/$f" 2>/dev/null || echo "WARN: no $f in job $j ($d)" >&2; done
    fi
    for i in 1 2 3 4; do docker exec $P-$i sh -c "tail -c +$((off[$i]+1)) $DL" > "$d/daemon-$i.log"; done
    echo "$arm r$r $(cat "$d/time") load $(cat "$d/hostload")"
  done
done
