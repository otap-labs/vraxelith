#!/bin/bash
# Sustained mixed-load baseline (PLAN step 12). Binary built from 2cf6a66 (harness unchanged since 6acf6ef):
#   source scripts/env.sh && cargo build --release -p vraxelith-bench --bin sustained
#   cp target/release/sustained .tmp/sustained/bin/sustained-2cf6a66
#
# Usage: [BIN=...] run.sh NAME [default|arena2]
#   BIN overrides the binary, e.g. the diagnostic events build:
#   BIN=.tmp/sustained/bin/sustained-2cf6a66-events (2cf6a66 + ../2026-11-21-sustained/events.patch)
#   default: glibc allocator defaults (the production configuration)
#   arena2:  MALLOC_ARENA_MAX=2 (diagnostic allocator configuration)
#
# Each run is a fresh process with a fresh data directory, started from the
# repository root (the report records `git rev-parse HEAD`). The harness
# itself refuses to start without 22 GiB of memory headroom and stops at a
# 16 GiB RSS ceiling or below a 6 GiB host/cgroup reserve.
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-22-sustained-2cf6a66
BIN=${BIN:-$R/.tmp/sustained/bin/sustained-2cf6a66}
NAME=$1
CONF=${2:-default}
DATA=$R/.tmp/sustained/data-$NAME
rm -rf "$DATA"
cd "$R" || exit 1
if [ "$CONF" = arena2 ]; then
  export MALLOC_ARENA_MAX=2
else
  unset MALLOC_ARENA_MAX
fi
DEV=sdd
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
written() { awk -v d="$DEV" '$3 == d {print $10}' /proc/diskstats; }
free_h() { df -h "$R" | awk 'NR == 2 {print $4}'; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
w0=$(written)
echo "$(date -Is) start $NAME conf=$CONF load=$(load) mem_available_gib=$(avail_gib) free=$(free_h)" | tee -a "$D/raw/runs.log"
"$BIN" --dir "$DATA" --out "$D/raw/$NAME.json" \
  --rates 25000,50000,100000,150000,200000,250000,300000,400000 \
  --step-seconds 240 --drain-seconds 90 --stop-after-failures 1 \
  --rss-limit-gib 16 --reserve-gib 6 \
  > "$D/raw/$NAME.log" 2>&1
rc=$?
w1=$(written)
mb=$(( (w1 - w0) * 512 / 1000000 ))
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib) free=$(free_h) disk_written_mb=$mb" | tee -a "$D/raw/runs.log"
rm -rf "$DATA"
