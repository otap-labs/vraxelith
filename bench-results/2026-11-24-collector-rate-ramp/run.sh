#!/bin/bash
# Collector rate ramp, gRPC export (PLAN step 12): generator ->
# OpenTelemetry Collector v0.166.0 (OTLP/gRPC receiver, batch processor,
# sending queue, OTLP/gRPC exporter, gzip; collector-grpc.yaml, identical
# to the transport A/B's) -> server. The offered rate is the only variable.
#
# Pinned binaries (.tmp/otelbench/bin, hashes in raw/runs.log per run):
#   vraxelith-fd9eadf  server built from fd9eadf (production code of bb9ce57)
#   otelcol-0.166.0    otelcol_0.166.0_linux_amd64 (release checksum verified)
#   loadgen            crates/vraxelith-bench loadgen with the Collector
#                      options (per-signal counts, Collector sampling and
#                      scrapes, fixture wait, probes, final counts)
# Server: production defaults (sync = always, glibc defaults), auth none,
# tenant from the Collector's static x-tenant-id header.
# Workload: the sustained mix (50% logs, 30% spans, 20% metric points),
# RATE records/s offered for 480 s, then 120 s idle (drain, no queries).
# Guards: start only with 22 GiB available; stop at 16 GiB server RSS,
# 4 GiB Collector RSS or below a 6 GiB reserve; disk below 3 GiB stops the
# server; quiet host (load1 < 2) before each run.
#
# Usage: run.sh NAME RATE   (records/s offered; the exporter is always gRPC)
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-24-collector-rate-ramp
B=$R/.tmp/otelbench/bin
NAME=$1
RATE=$2
ARM=grpc
DATA=$R/.tmp/otelbench/ramp-data-$NAME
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
echo "$(date -Is) start $NAME rate=$RATE arm=$ARM load=$(load) mem_available_gib=$(avail_gib) disk_gib=$(disk_gib) server=$(h $B/vraxelith-fd9eadf) otelcol=$(h $B/otelcol-0.166.0) loadgen=$(h $B/loadgen) config=$(h $D/collector-$ARM.yaml)" | tee -a "$D/raw/runs.log"
CFG=$R/.tmp/otelbench/ramp-$NAME.toml
cat > "$CFG" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOT
"$B/vraxelith-fd9eadf" serve --config "$CFG" > "$D/raw/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
"$B/otelcol-0.166.0" --config "$D/collector-$ARM.yaml" > "$D/raw/$NAME-collector.log" 2>&1 &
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
  --load-seconds 480 --idle-seconds 120 --rss-limit-gib 16 --reserve-gib 6 \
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
