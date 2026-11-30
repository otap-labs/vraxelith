#!/bin/bash
# Trim fallback A/B at 75k (README.md). The harness of
# ../2026-11-28-concurrency-ab-75k-early-release/run.sh (pinned Collector
# v0.166.0 and collector-grpc.yaml, loadgen, mixed gRPC workload, 1800 s
# load + 300 s idle, allocator defaults, sync = always, server defaults,
# same guards), with one server binary for both arms
# (26de082 + diag-trimfb.patch: record-only flush, merge, trim and round
# events) and the arm set by one config line:
#   ARM=a  round-end trim only (the default)
#   ARM=b  plus storage.compaction_malloc_trim_fallback = "10s"
#
# Usage: run.sh NAME RATE ARM   (LOAD_S / IDLE_S override the durations, for
# the short instrumentation check only)
set -u
R=/home/labhas/personal/vraxelith
D="$(cd "$(dirname "$0")" && pwd)"
C=$R/bench-results/2026-11-25-compaction-backlog-75k
B=$R/.tmp/otelbench/bin
NAME=$1
RATE=$2
MODE=$3
S=$R/.tmp/trimfb/bin/vraxelith-trimfb-26de082
case "$MODE" in
  a) EXTRA="" ;;
  b) EXTRA='compaction_malloc_trim_fallback = "10s"' ;;
  *) echo "ARM must be a or b"; exit 2 ;;
esac
ARM=grpc
RAW=${RAW_DIR:-$D/raw}
DATA=$R/.tmp/trimfb/data-$NAME
mkdir -p "$RAW"
rm -rf "$DATA"
cd "$R" || exit 1
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
disk_gib() { df -B1G --output=avail "$R" | tail -1 | tr -d ' '; }
h() { sha256sum "$1" | cut -c1-16; }
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
if [ "$(disk_gib)" -lt 8 ]; then
  echo "$(date -Is) skip $NAME: only $(disk_gib) GiB disk free" | tee -a "$RAW/runs.log"
  exit 1
fi
echo "$(date -Is) start $NAME rate=$RATE arm=$MODE load=$(load) mem_available_gib=$(avail_gib) disk_gib=$(disk_gib) server=$(h $S) otelcol=$(h $B/otelcol-0.166.0) loadgen=$(h $B/loadgen) config=$(h $C/collector-$ARM.yaml) load_s=${LOAD_S:-1800} idle_s=${IDLE_S:-300}" | tee -a "$RAW/runs.log"
CFG=$R/.tmp/trimfb/$NAME.toml
EV=$RAW/$NAME-events.jsonl
rm -f "$EV"
cat > "$CFG" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"

[storage]
$EXTRA
EOT
VRAXELITH_DIAG_EVENTS="$EV" "$S" serve --config "$CFG" > "$RAW/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
"$B/otelcol-0.166.0" --config "$C/collector-$ARM.yaml" > "$RAW/$NAME-collector.log" 2>&1 &
CPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:28888/metrics > /dev/null && break
  sleep 0.2
done
( while kill -0 "$SPID" 2> /dev/null; do
    a=$(disk_gib); echo "$(date +%s) $a" >> "$RAW/$NAME-disk.log"
    if [ "$a" -lt 3 ]; then
      echo "$(date -Is) disk guard $NAME: $a GiB free, stopping server" | tee -a "$RAW/runs.log"
      kill -TERM "$SPID"; break
    fi
    sleep 5
  done ) &
DMON=$!
"$B/loadgen" --grpc http://127.0.0.1:24317 --http http://127.0.0.1:14318 \
  --server-pid "$SPID" --collector-pid "$CPID" \
  --collector-metrics http://127.0.0.1:28888/metrics \
  --server-metrics http://127.0.0.1:14318/metrics \
  --fixture-wait-s 60 --probe-every-s 5 --final-counts \
  --out "$RAW/$NAME.json" --rate "$RATE" \
  --load-seconds "${LOAD_S:-1800}" --idle-seconds "${IDLE_S:-300}" --rss-limit-gib 16 --reserve-gib 6 \
  --collector-rss-limit-gib 4 --smaps-every-s 5 > "$RAW/$NAME.log" 2>&1
rc=$?
kill -TERM "$CPID" 2> /dev/null
wait "$CPID"
csrc=$?
kill -TERM "$SPID" 2> /dev/null
wait "$SPID"
src=$?
wait "$DMON"
echo "$(date -Is) collector $NAME exit=$csrc server exit=$src" | tee -a "$RAW/runs.log"
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$RAW/runs.log"
rm -rf "$DATA"
gzip -f "$RAW/$NAME.json" "$RAW/$NAME-server.log" "$EV"
