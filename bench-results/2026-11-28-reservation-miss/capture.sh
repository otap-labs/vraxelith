#!/bin/bash
# Capture representative level-0 logs segments for the reservation-miss
# probe: the B server binary of the 75k A/B (vraxelith-c10diag-f852202),
# the same Collector, loadgen, gRPC workload and rate, for LOAD_S seconds
# with compaction disabled, so level-0 segments accumulate as they did
# while long merges ran. The data directory is kept for make_capture.py.
set -u
R=/home/labhas/personal/vraxelith
C=$R/bench-results/2026-11-25-compaction-backlog-75k
B=$R/.tmp/otelbench/bin
S=$R/.tmp/c10/bin/vraxelith-c10diag-f852202
OUT=$R/.tmp/rmiss
DATA=$OUT/data
rm -rf "$DATA"; mkdir -p "$OUT"
cat > "$OUT/capture.toml" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"

[storage]
compaction = false
EOT
"$S" serve --config "$OUT/capture.toml" > "$OUT/server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break; sleep 0.2; done
"$B/otelcol-0.166.0" --config "$C/collector-grpc.yaml" > "$OUT/collector.log" 2>&1 &
CPID=$!
for _ in $(seq 1 100); do curl -sf http://127.0.0.1:28888/metrics > /dev/null && break; sleep 0.2; done
"$B/loadgen" --grpc http://127.0.0.1:24317 --http http://127.0.0.1:14318 \
  --server-pid "$SPID" --collector-pid "$CPID" \
  --collector-metrics http://127.0.0.1:28888/metrics \
  --server-metrics http://127.0.0.1:14318/metrics \
  --fixture-wait-s 60 --probe-every-s 5 \
  --out "$OUT/loadgen.json" --rate 75000 \
  --load-seconds "${LOAD_S:-120}" --idle-seconds 10 --rss-limit-gib 16 --reserve-gib 6 \
  --collector-rss-limit-gib 4 > "$OUT/loadgen.log" 2>&1
echo "loadgen exit=$?"
kill -TERM "$CPID"; wait "$CPID"
kill -TERM "$SPID"; wait "$SPID"; echo "server exit=$?"
