#!/bin/bash
# Trim ordering A/B (PLAN step 12, R-28/R-36): the server at a fixed
# 50,000 records/s, driven by the separate generator (loadgen), with
# trimming after compaction enabled in both arms (production default,
# storage.compaction_malloc_trim = true). Arms:
#   trimfirst:  malloc_trim right after the compaction round (the earlier
#               diagnostic order; VRAXELITH_DIAG_TRIM_ORDER=trim_first);
#   flushfirst: production order: if a memtable became due during the
#               round, one flush pass first, then malloc_trim.
# One build serves both arms: d35e69e plus diag-events-order-d35e69e.patch
# (flush, compaction and trim events as JSON lines on CLOCK_MONOTONIC, and
# the ordering switch). Production scheduler (no flush priority), sync=always,
# glibc defaults. Generator .tmp/order/bin/loadgen (ad4647b). 480 s load,
# 120 s idle; start only with 22 GiB available; stop at 16 GiB server RSS or
# below a 6 GiB reserve.
#
# Usage: run.sh NAME trimfirst|flushfirst
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-23-trim-order-50k
B=$R/.tmp/order/bin
NAME=$1
ARM=$2
DATA=$R/.tmp/order/data-$NAME
mkdir -p "$D/raw"
rm -rf "$DATA" "$D/raw/$NAME-events.jsonl"
cd "$R" || exit 1
ENVA=(VRAXELITH_DIAG_EVENTS="$D/raw/$NAME-events.jsonl")
[ "$ARM" = trimfirst ] && ENVA+=(VRAXELITH_DIAG_TRIM_ORDER=trim_first)
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
# Quiet host: wait (up to 10 min) for the 1-minute load average below 2.
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
echo "$(date -Is) start $NAME arm=$ARM load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
CFG=$R/.tmp/order/$NAME.toml
cat > "$CFG" <<EOF
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOF
env "${ENVA[@]}" "$B/vraxelith" serve --config "$CFG" > "$D/raw/$NAME-server.log" 2>&1 &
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
# (Runs recorded before 2026-11-22 20:10 logged $? after $(date), always 0.)
echo "$(date -Is) server $NAME exit=$src" | tee -a "$D/raw/runs.log"
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
rm -rf "$DATA"
