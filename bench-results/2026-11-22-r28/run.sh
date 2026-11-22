#!/bin/bash
# R-28 at a fixed 25,000 records/s (PLAN step 12): in-process harness vs
# the production server driven by a separate load-generator process.
#
# Usage: run.sh NAME inproc|server default|arena2|trim10
#
#   inproc: crates/vraxelith-bench/src/bin/sustained.rs, one 480 s step at
#           25,000 records/s, then 120 s idle (no ingest, no queries).
#   server: target/release/vraxelith (`serve`) in its own process, with
#           crates/vraxelith-bench/src/bin/loadgen.rs sending the same
#           workload over OTLP/gRPC and querying over HTTP; 480 s load, then
#           120 s idle.
#   default: glibc allocator defaults; arena2: MALLOC_ARENA_MAX=2 (applied to
#           the process that runs the engine).
#
# Binaries in .tmp/r28/bin (copied from target/release after building at the
# commit recorded in README.md). Memory guards: start only with 22 GiB
# available; stop at 16 GiB RSS (engine process) or below a 6 GiB reserve.
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-22-r28
B=$R/.tmp/r28/bin
NAME=$1
MODE=$2
CONF=$3
DATA=$R/.tmp/r28/data-$NAME
mkdir -p "$D/raw" "$R/.tmp/r28"
rm -rf "$DATA"
cd "$R" || exit 1
ENVA=()
[ "$CONF" = arena2 ] && ENVA=(MALLOC_ARENA_MAX=2)
# trim10 (inproc only, diagnostic): glibc defaults plus malloc_trim(0) every
# 10 s from a harness thread (sustained-trim, built at the results commit).
EXTRA=()
SUSTAINED=$B/sustained
if [ "$CONF" = trim10 ]; then
  EXTRA=(--malloc-trim-every-s 10)
  SUSTAINED=$B/sustained-trim
fi
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
echo "$(date -Is) start $NAME mode=$MODE conf=$CONF load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
if [ "$MODE" = inproc ]; then
  env "${ENVA[@]}" "$SUSTAINED" --dir "$DATA" --out "$D/raw/$NAME.json" \
    --rates 25000 --step-seconds 480 --drain-seconds 120 --idle-without-queries \
    --stop-after-failures 1 --rss-limit-gib 16 --reserve-gib 6 --smaps-every-s 5 \
    "${EXTRA[@]}" > "$D/raw/$NAME.log" 2>&1
  rc=$?
else
  CFG=$R/.tmp/r28/$NAME.toml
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
    --server-pid "$SPID" --out "$D/raw/$NAME.json" --rate 25000 \
    --load-seconds 480 --idle-seconds 120 --rss-limit-gib 16 --reserve-gib 6 \
    --smaps-every-s 5 > "$D/raw/$NAME.log" 2>&1
  rc=$?
  kill -TERM "$SPID" 2> /dev/null
  wait "$SPID"
  echo "$(date -Is) server $NAME exit=$?" | tee -a "$D/raw/runs.log"
fi
echo "$(date -Is) end $NAME exit=$rc load=$(load) mem_available_gib=$(avail_gib)" | tee -a "$D/raw/runs.log"
rm -rf "$DATA"
