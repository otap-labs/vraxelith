#!/bin/bash
# Streaming logs merge A/B in the server (PLAN step 12, R-36/R-28): the server
# at a fixed 50,000 records/s, driven by the separate generator (loadgen).
# Both arms: VRAXELITH_DIAG_TRIM=after_compaction and
# VRAXELITH_DIAG_FLUSH_PRIORITY=1 (flush between merges and before the trim),
# same picker, durability and guards. Arms:
#   prod:   every merge uses merge_segment_files (production);
#   stream: logs merges use the streaming merge
#           (VRAXELITH_DIAG_STREAM_LOGS_MERGE=1); traces and metrics stay on
#           merge_segment_files.
# One diagnostic server build serves both arms (.tmp/smsrv/bin/vraxelith,
# 5f30d50 plus diag-trim-flushprio-streamlogs.patch); generator
# .tmp/smsrv/bin/loadgen (ad4647b). glibc defaults. 480 s load, 120 s idle
# (drain); start only with 22 GiB available; stop at 16 GiB server RSS or
# below a 6 GiB reserve.
#
# Usage: run.sh NAME prod|stream
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-22-stream-merge-server
B=$R/.tmp/smsrv/bin
NAME=$1
ARM=$2
DATA=$R/.tmp/smsrv/data-$NAME
mkdir -p "$D/raw"
rm -rf "$DATA" "$D/raw/$NAME-events.jsonl"
cd "$R" || exit 1
ENVA=(VRAXELITH_DIAG_EVENTS="$D/raw/$NAME-events.jsonl" VRAXELITH_DIAG_TRIM=after_compaction VRAXELITH_DIAG_FLUSH_PRIORITY=1)
[ "$ARM" = stream ] && ENVA+=(VRAXELITH_DIAG_STREAM_LOGS_MERGE=1)
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
# Quiet host: wait (up to 10 min) for the 1-minute load average below 2.
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
echo "$(date -Is) start $NAME arm=$ARM load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
CFG=$R/.tmp/smsrv/$NAME.toml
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
