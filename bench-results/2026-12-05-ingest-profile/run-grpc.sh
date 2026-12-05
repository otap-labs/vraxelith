#!/bin/bash
# Part 1: gRPC ingest profile on the real (diagnostic) server.
# generator (loadgen --no-queries) -> Collector 0.166.0 (collector-grpc.yaml,
# gzip, batch 8192) -> vraxelith-diag over OTLP/gRPC; 75,000 records/s
# (50% logs, 30% spans, 20% metric points), 300 s load, 60 s idle,
# final counts. Production defaults (sync = always), auth none.
# Window: SIGUSR1 at 60 s, SIGUSR2 at 240 s after loadgen starts, with a
# 99 Hz pprof profile and the diagnostic snapshots.
# Guards: quiet host (load1 < 2), 22 GiB available, 8 GiB disk; stop at
# 16 GiB server RSS, 4 GiB Collector RSS, 6 GiB reserve, or 3 GiB disk.
# Usage: run-grpc.sh NAME
set -u
NAME=$1
R=/home/labhas/personal/vraxelith
P=$R/.tmp/prof
B=$P/bin
D=$(cd "$(dirname "$0")" && pwd)
OUT=$D/raw/grpc
mkdir -p "$OUT"
DATA=$P/grpc-data-$NAME
rm -rf "$DATA"
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
disk_gib() { df -B1G --output=avail "$R" | tail -1 | tr -d ' '; }
h() { sha256sum "$1" | cut -c1-16; }
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
awk -v a="$(avail_gib)" 'BEGIN { exit !(a >= 22) }' || { echo "$(date -Is) skip $NAME: $(avail_gib) GiB available" | tee -a "$OUT/runs.log"; exit 1; }
[ "$(disk_gib)" -ge 8 ] || { echo "$(date -Is) skip $NAME: disk" | tee -a "$OUT/runs.log"; exit 1; }
echo "$(date -Is) start $NAME load=$(load) mem_available_gib=$(avail_gib) disk_gib=$(disk_gib) server=$(h $B/vraxelith-diag) otelcol=$(h $B/otelcol-0.166.0) loadgen=$(h $B/loadgen) config=$(h $D/collector-grpc.yaml)" | tee -a "$OUT/runs.log"
CFG=$P/grpc-$NAME.toml
cat > "$CFG" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOT
rm -f "$OUT/$NAME-diag.jsonl" "$OUT/$NAME.folded"
VRAXELITH_DIAG_OUT=$OUT/$NAME-diag.jsonl VRAXELITH_DIAG_PROFILE_HZ=99 \
  VRAXELITH_DIAG_PROFILE_OUT=$OUT/$NAME.folded \
  "$B/vraxelith-diag" serve --config "$CFG" > "$OUT/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
"$B/otelcol-0.166.0" --config "$D/collector-grpc.yaml" > "$OUT/$NAME-collector.log" 2>&1 &
CPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:28888/metrics > /dev/null && break
  sleep 0.2
done
( while kill -0 "$SPID" 2> /dev/null; do
    a=$(disk_gib)
    if [ "$a" -lt 3 ]; then
      echo "$(date -Is) disk guard $NAME: $a GiB free, stopping server" | tee -a "$OUT/runs.log"
      kill -TERM "$SPID"; break
    fi
    sleep 5
  done ) &
DMON=$!
"$B/loadgen" --grpc http://127.0.0.1:24317 --http http://127.0.0.1:14318 \
  --server-pid "$SPID" --collector-pid "$CPID" \
  --collector-metrics http://127.0.0.1:28888/metrics \
  --server-metrics http://127.0.0.1:14318/metrics \
  --no-queries --final-counts \
  --out "$OUT/$NAME.json" --rate 75000 \
  --load-seconds 300 --idle-seconds 60 --rss-limit-gib 16 --reserve-gib 6 \
  --collector-rss-limit-gib 4 --smaps-every-s 5 > "$OUT/$NAME.log" 2>&1 &
LPID=$!
sleep 60; kill -USR1 "$SPID"; echo "$(date -Is) window start" >> "$OUT/runs.log"
sleep 180; kill -USR2 "$SPID"; echo "$(date -Is) window end" >> "$OUT/runs.log"
wait "$LPID"
rc=$?
kill -TERM "$CPID" 2> /dev/null
wait "$CPID"
csrc=$?
kill -TERM "$SPID" 2> /dev/null
wait "$SPID"
src=$?
kill "$DMON" 2> /dev/null
echo "$(date -Is) collector $NAME exit=$csrc server exit=$src" | tee -a "$OUT/runs.log"
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$OUT/runs.log"
gzip -f "$OUT/$NAME.folded"
rm -rf "$DATA"
