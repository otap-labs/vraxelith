#!/bin/bash
# Offline merge probe on the wide, low-duplication logs fixture written by
# crates/vraxelith-bench/src/bin/merge_fixture.rs (see README.md): the
# production merge (merge_segment_files; logs stream) vs the in-memory
# merge (merge_segment_files_in_memory, the previous logs path).
#
# Usage: run.sh NAME production|in-memory [REFERENCE] [KEEP]
#
# Fresh process per run; glibc defaults (counting allocator in the probe).
# Guards: start only with 22 GiB available; stop at 16 GiB RSS or below a
# 6 GiB reserve. Waits (up to 10 min) for a 1-minute load average below 2.
# The scratch output is deleted after the run unless KEEP is set (used for
# the byte reference).
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-23-logs-stream-merge/offline
B=$R/.tmp/promote/bin
NAME=$1
ARM=$2
REF=${3:-}
KEEP=${4:-}
SCR=$R/.tmp/promote/scratch-$NAME
mkdir -p "$D/raw"
rm -rf "$SCR"
cd "$R" || exit 1
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
echo "$(date -Is) start $NAME arm=$ARM load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
REFA=()
[ -n "$REF" ] && REFA=(--reference "$REF")
"$B/merge_probe" --arm "$ARM" --capture "$R/.tmp/merge-wide" \
  --out "$D/raw/$NAME.json" --scratch "$SCR" --rss-limit-gib 16 --reserve-gib 6 \
  "${REFA[@]}" > "$D/raw/$NAME.log" 2>&1
rc=$?
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
[ -z "$KEEP" ] && rm -rf "$SCR"
exit 0
