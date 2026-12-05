#!/bin/bash
# Part 2: one HTTP logs run. Same diagnostic binary in both arms; B sets
# VRAXELITH_DIAG_WAL_RAW=1. Fresh data directory, production defaults,
# auth none, VRAXELITH_DIAG_ALLOC=1 in both arms, no profile.
# Offered 50,000 log records/s, open loop, at most 256 in flight; 10 s
# warm-up, then a 60 s window between SIGUSR1 and SIGUSR2.
# Usage: run-http.sh SIZE ARM NAME   (SIZE 50 or 500; ARM A or B)
set -u
SIZE=$1; ARM=$2; NAME=$3
R=/home/labhas/personal/vraxelith
P=$R/.tmp/prof
B=$P/bin
D=$(cd "$(dirname "$0")" && pwd)
OUT=$D/raw/http
mkdir -p "$OUT"
DATA=$P/http-data
rm -rf "$DATA"
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
raw=0; [ "$ARM" = B ] && raw=1
FX=$P/fixture-$SIZE.bin
CFG=$P/http.toml
cat > "$CFG" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOT
echo "$(date -Is) start $NAME size=$SIZE arm=$ARM wal_raw=$raw load=$(load) server=$(sha256sum $B/vraxelith-diag | cut -c1-16) fixture=$(sha256sum $FX | cut -c1-16)" | tee -a "$OUT/runs.log"
rm -f "$OUT/$NAME-diag.jsonl"
VRAXELITH_DIAG_OUT=$OUT/$NAME-diag.jsonl VRAXELITH_DIAG_ALLOC=1 VRAXELITH_DIAG_WAL_RAW=$raw \
  "$B/vraxelith-diag" serve --config "$CFG" > "$OUT/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
"$B/http_replay" replay --fixture "$FX" --url http://127.0.0.1:14318 --server-pid "$SPID" \
  --rate 50000 --warmup-s 10 --window-s 60 --max-inflight 256 \
  --out "$OUT/replay.jsonl" --label "$NAME" > /dev/null
rc=$?
sleep 1
kill -TERM "$SPID"; wait "$SPID"; src=$?
echo "$(date -Is) end $NAME exit=$rc server exit=$src load=$(load)" | tee -a "$OUT/runs.log"
rm -rf "$DATA"
