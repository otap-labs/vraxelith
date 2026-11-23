#!/bin/bash
# 50k smoke comparison with production defaults (PLAN step 12): the server
# before (base, 32aea26) and after (new, 7e0ef45) streaming logs compaction
# merges. No diagnostic switches: no trim, no flush priority, glibc
# allocator defaults, engine defaults (sync=always, synced watermark,
# current scheduler and picker). Driven by the separate generator
# (loadgen, ad4647b) at a fixed 50,000 records/s for 480 s, then 120 s idle.
# Guards: start only with 22 GiB available; stop (SIGKILL the server) at
# 16 GiB server RSS or below a 6 GiB reserve.
#
# Usage: run.sh NAME base|new
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-23-logs-stream-merge/smoke
B=$R/.tmp/promote/bin
NAME=$1
ARM=$2
DATA=$R/.tmp/promote/data-$NAME
mkdir -p "$D/raw"
rm -rf "$DATA"
cd "$R" || exit 1
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
echo "$(date -Is) start $NAME arm=$ARM load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
CFG=$R/.tmp/promote/$NAME.toml
cat > "$CFG" <<EOF
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOF
"$B/vraxelith-$ARM" serve --config "$CFG" > "$D/raw/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
"$B/loadgen" --grpc http://127.0.0.1:14317 --http http://127.0.0.1:14318 \
  --server-pid "$SPID" --out "$D/raw/$NAME.json" --rate 50000 \
  --load-seconds 480 --idle-seconds 120 --rss-limit-gib 16 --reserve-gib 6 \
  --smaps-every-s 5 > "$D/raw/$NAME.log" 2>&1
rc=$?
kill -TERM "$SPID" 2> /dev/null
wait "$SPID"
src=$?
echo "$(date -Is) server $NAME exit=$src" | tee -a "$D/raw/runs.log"
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
rm -rf "$DATA"
