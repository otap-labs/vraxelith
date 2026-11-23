#!/bin/bash
# Offline streaming-merge probe (PLAN step 12, R-28/R-36): the production
# merge (vraxelith_storage::merge_segment_files) vs the benchmark-only
# streaming k-way merge (crates/vraxelith-bench/src/stream_merge.rs) on the
# four captured log segments in .tmp/compaction/capture/.
#
# Usage: run.sh NAME production|streaming [REFERENCE]
#
# Fresh process per run; glibc allocator defaults (counting allocator in
# the probe). Guards: start only with 22 GiB available (RSS limit + reserve);
# stop at 16 GiB RSS or below a 6 GiB reserve. Waits (up to 10 min) for a
# 1-minute load average below 2. Binary: .tmp/stream-merge/bin/merge_probe,
# built from the commit in README.md.
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-22-stream-merge
B=$R/.tmp/stream-merge/bin
NAME=$1
ARM=$2
REF=${3:-}
SCR=$R/.tmp/stream-merge/scratch-$NAME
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
"$B/merge_probe" --arm "$ARM" --capture "$R/.tmp/compaction/capture" \
  --out "$D/raw/$NAME.json" --scratch "$SCR" --rss-limit-gib 16 --reserve-gib 6 \
  "${REFA[@]}" > "$D/raw/$NAME.log" 2>&1
rc=$?
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
