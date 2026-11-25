#!/bin/bash
# Streaming metrics compaction A/B at 75k (part 2). Identical to
# ../../2026-11-25-compaction-backlog-75k/run.sh (same pinned Collector,
# loadgen, gRPC workload, 1800 s load + 300 s idle, scheduler, allocator,
# sync = always, guards), except the server: one diagnostic build of
# 6408e7d (production code identical to fd9eadf) with the backlog events
# and an env toggle (../diag-6408e7d.patch). Both arms run the same binary:
#   ARM=inmem   metrics merges in memory (current production path)
#   ARM=stream  VRAXELITH_DIAG_STREAM_METRICS=1: metrics merges stream
# Spans always merge in memory; logs always stream.
#
# Usage: run.sh NAME RATE ARM
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-25-stream-metrics-ab/p2
C=$R/bench-results/2026-11-25-compaction-backlog-75k
B=$R/.tmp/otelbench/bin
S=$R/.tmp/smetrics/bin/vraxelith-smdiag-6408e7d
NAME=$1
RATE=$2
MODE=$3
case "$MODE" in inmem) STREAM=0 ;; stream) STREAM=1 ;; *) echo "ARM must be inmem or stream"; exit 2 ;; esac
ARM=grpc
DATA=$R/.tmp/smetrics/data-$NAME
mkdir -p "$D/raw"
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
  echo "$(date -Is) skip $NAME: only $(disk_gib) GiB disk free" | tee -a "$D/raw/runs.log"
  exit 1
fi
echo "$(date -Is) start $NAME rate=$RATE arm=$ARM load=$(load) mem_available_gib=$(avail_gib) disk_gib=$(disk_gib) server=$(h $S) otelcol=$(h $B/otelcol-0.166.0) loadgen=$(h $B/loadgen) config=$(h $C/collector-$ARM.yaml) metrics_merge=$MODE" | tee -a "$D/raw/runs.log"
CFG=$R/.tmp/smetrics/$NAME.toml
EV=$D/raw/$NAME-events.jsonl
rm -f "$EV"
cat > "$CFG" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOT
VRAXELITH_DIAG_STREAM_METRICS=$STREAM VRAXELITH_DIAG_EVENTS="$EV" "$S" serve --config "$CFG" > "$D/raw/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
"$B/otelcol-0.166.0" --config "$C/collector-$ARM.yaml" > "$D/raw/$NAME-collector.log" 2>&1 &
CPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:28888/metrics > /dev/null && break
  sleep 0.2
done
( while kill -0 "$SPID" 2> /dev/null; do
    a=$(disk_gib); echo "$(date +%s) $a" >> "$D/raw/$NAME-disk.log"
    if [ "$a" -lt 3 ]; then
      echo "$(date -Is) disk guard $NAME: $a GiB free, stopping server" | tee -a "$D/raw/runs.log"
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
  --out "$D/raw/$NAME.json" --rate "$RATE" \
  --load-seconds "${LOAD_S:-1800}" --idle-seconds "${IDLE_S:-300}" --rss-limit-gib 16 --reserve-gib 6 \
  --collector-rss-limit-gib 4 --smaps-every-s 5 > "$D/raw/$NAME.log" 2>&1
rc=$?
kill -TERM "$CPID" 2> /dev/null
wait "$CPID"
csrc=$?
kill -TERM "$SPID" 2> /dev/null
wait "$SPID"
src=$?
wait "$DMON"
echo "$(date -Is) collector $NAME exit=$csrc server exit=$src" | tee -a "$D/raw/runs.log"
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
rm -rf "$DATA"
gzip -f "$D/raw/$NAME.json" "$D/raw/$NAME-server.log" "$EV"
