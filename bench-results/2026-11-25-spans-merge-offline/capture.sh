#!/bin/bash
# Capture one level-3 spans compaction merge under the 75k backlog
# workload (../2026-11-25-compaction-backlog-75k/run.sh: same pinned
# Collector, loadgen, gRPC workload, durable settings and guards). The
# server is a521bae (metrics stream) with the backlog events and a capture hook
# (capture-a521bae.patch): at the first spans merge with output level 3
# and at least VRX_CAPTURE_MERGE_BYTES of input, it copies the inputs and
# their manifest entries to .tmp/spans/capture and exits before merging.
# The generator is then stopped; this run is not a measurement.
#
# Usage: capture.sh NAME RATE
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-25-spans-merge-offline
C=$R/bench-results/2026-11-25-compaction-backlog-75k
CAP=$R/.tmp/spans/capture
B=$R/.tmp/otelbench/bin
S=$R/.tmp/spans/bin/vraxelith-capture-a521bae
NAME=$1
RATE=$2
ARM=grpc
DATA=$R/.tmp/spans/data-$NAME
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
echo "$(date -Is) start $NAME rate=$RATE arm=$ARM load=$(load) mem_available_gib=$(avail_gib) disk_gib=$(disk_gib) server=$(h $S) otelcol=$(h $B/otelcol-0.166.0) loadgen=$(h $B/loadgen) config=$(h $C/collector-$ARM.yaml)" | tee -a "$D/raw/runs.log"
CFG=$R/.tmp/spans/$NAME.toml
rm -rf "$CAP"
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
VRX_CAPTURE_SIGNAL=spans VRX_CAPTURE_LEVEL=3 VRX_CAPTURE_MERGE_BYTES=14000000 VRX_CAPTURE_DIR="$CAP" \
  VRAXELITH_DIAG_EVENTS="$EV" "$S" serve --config "$CFG" > "$D/raw/$NAME-server.log" 2>&1 &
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
  --collector-rss-limit-gib 4 --smaps-every-s 5 > "$D/raw/$NAME.log" 2>&1 &
LPID=$!
# Stop the generator once the capture is written (the server exits).
while kill -0 "$LPID" 2> /dev/null; do
  if [ -f "$CAP/capture.json" ] || ! kill -0 "$SPID" 2> /dev/null; then
    sleep 2; kill -TERM "$LPID" 2> /dev/null; break
  fi
  sleep 1
done
wait "$LPID"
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
