#!/bin/bash
# Final memtable admission check, 50k A/B (PLAN step 13): the server at a
# fixed 50,000 records/s, driven by the separate generator (loadgen).
# Arms (production configuration in both: streaming logs compaction, flush
# priority between merges, trim after compaction on, sync=always, glibc
# defaults):
#   base: aa02cc9 (capacity checked only before the ingest-order lock);
#   new:  b04c0e1 (final capacity check under the ingest-order lock).
# loadgen's git_commit field is the HEAD of its working directory (the
# main checkout), not the server build; runs.log records the server binary
# hash. Both carry the same diagnostics: diag-events-f657e85.patch (flush,
# compaction and trim events) and timing.py (ingest-order wait, hold, and
# WAL commit wait; R-33 definitions). Generator .tmp/adm50/bin/loadgen
# (ad4647b, same binary as the earlier 50k runs). 480 s load, 120 s idle;
# start only with 22 GiB available; stop at 16 GiB server RSS or below a
# 6 GiB reserve.
#
# Usage: run.sh NAME base|new
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-24-admission-50k
B=$R/.tmp/adm50/bin
NAME=$1
ARM=$2
DATA=$R/.tmp/adm50/data-$NAME
mkdir -p "$D/raw"
rm -rf "$DATA" "$D/raw/$NAME-events.jsonl"
cd "$R" || exit 1
ENVA=(VRAXELITH_DIAG_EVENTS="$D/raw/$NAME-events.jsonl")
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
# Quiet host: wait (up to 10 min) for the 1-minute load average below 2.
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
disk_gib() { df -B1G --output=avail "$R" | tail -1 | tr -d ' '; }
if [ "$(disk_gib)" -lt 8 ]; then
  echo "$(date -Is) skip $NAME: only $(disk_gib) GiB disk free" | tee -a "$D/raw/runs.log"
  exit 1
fi
echo "$(date -Is) start $NAME arm=$ARM load=$(load) mem_available_gib=$(avail_gib) disk_gib=$(disk_gib) server_sha256=$(sha256sum "$B/vraxelith-$ARM" | cut -c1-16)" | tee -a "$D/raw/runs.log"
CFG=$R/.tmp/adm50/$NAME.toml
cat > "$CFG" <<EOF
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOF
env "${ENVA[@]}" "$B/vraxelith-$ARM" serve --config "$CFG" > "$D/raw/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
# Disk monitor: sample free space every 5 s; stop the server below 3 GiB.
( while kill -0 "$SPID" 2> /dev/null; do
    a=$(disk_gib); echo "$(date +%s) $a" >> "$D/raw/$NAME-disk.log"
    if [ "$a" -lt 3 ]; then
      echo "$(date -Is) disk guard $NAME: $a GiB free, stopping server" | tee -a "$D/raw/runs.log"
      kill -TERM "$SPID"; break
    fi
    sleep 5
  done ) &
DMON=$!
"$B/loadgen" --grpc http://127.0.0.1:14317 --http http://127.0.0.1:14318 \
  --server-pid "$SPID" --out "$D/raw/$NAME.json" --rate 50000 \
  --load-seconds 480 --idle-seconds 120 --rss-limit-gib 16 --reserve-gib 6 \
  --smaps-every-s 5 > "$D/raw/$NAME.log" 2>&1
rc=$?
kill -TERM "$SPID" 2> /dev/null
wait "$SPID"
src=$?
wait "$DMON"
# (Runs recorded before 2026-11-22 20:10 logged $? after $(date), always 0.)
echo "$(date -Is) server $NAME exit=$src" | tee -a "$D/raw/runs.log"
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
rm -rf "$DATA"
