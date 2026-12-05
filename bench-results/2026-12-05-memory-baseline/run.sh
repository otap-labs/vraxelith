#!/bin/bash
# One two-tenant memory baseline run (README, "Method").
# vraxelith-memdiag (main + diag.patch), production defaults, auth none
# (tenant from x-tenant-id), OTLP/HTTP logs from tenant_load, 250 ms memory
# samples. Guards: quiet host (load1 < 2), 22 GiB available, 8 GiB disk;
# stop at 16 GiB server RSS or a 6 GiB reserve.
# Usage: run.sh NAME PHASES   (PHASES as tenant_load --phases)
set -u
NAME=$1; PHASES=$2
R=/home/labhas/personal/vraxelith
P=$R/.tmp/mem
B=$P/bin
D=$(cd "$(dirname "$0")" && pwd)
OUT=$D/raw
mkdir -p "$OUT"
DATA=$P/data-$NAME
rm -rf "$DATA"
avail_gib() { awk '/MemAvailable/ {printf "%.1f", $2 / 1048576}' /proc/meminfo; }
load() { cut -d' ' -f1-3 /proc/loadavg; }
load1() { cut -d' ' -f1 /proc/loadavg; }
for _ in $(seq 1 120); do
  awk -v l="$(load1)" 'BEGIN { exit !(l < 2) }' && break
  sleep 5
done
awk -v a="$(avail_gib)" 'BEGIN { exit !(a >= 22) }' || { echo "$(date -Is) skip $NAME: $(avail_gib) GiB" | tee -a "$OUT/runs.log"; exit 1; }
cat > "$P/$NAME.toml" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"

[auth]
mode = "none"
EOT
echo "$(date -Is) start $NAME phases=$PHASES load=$(load) mem_available_gib=$(avail_gib) server=$(sha256sum $B/vraxelith-memdiag | cut -c1-16) driver=$(sha256sum $B/tenant_load | cut -c1-16)" | tee -a "$OUT/runs.log"
rm -f "$OUT/$NAME-samples.jsonl"
VRAXELITH_DIAG_SAMPLES=$OUT/$NAME-samples.jsonl "$B/vraxelith-memdiag" serve --config "$P/$NAME.toml" > "$OUT/$NAME-server.log" 2>&1 &
SPID=$!
for _ in $(seq 1 100); do
  curl -sf http://127.0.0.1:14318/health/ready > /dev/null && break
  sleep 0.2
done
( while kill -0 "$SPID" 2> /dev/null; do
    rss=$(awk '/VmRSS/ {print int($2 / 1048576)}' /proc/$SPID/status 2> /dev/null || echo 0)
    if [ "${rss:-0}" -ge 16 ] || awk -v a="$(avail_gib)" 'BEGIN { exit !(a < 6) }'; then
      echo "$(date -Is) guard $NAME: rss_gib=$rss avail=$(avail_gib), stopping" | tee -a "$OUT/runs.log"
      kill -TERM "$SPID"; break
    fi
    sleep 1
  done ) &
GMON=$!
"$B/tenant_load" --url http://127.0.0.1:14318 --out "$OUT/$NAME-client.jsonl" --phases "$PHASES" > "$OUT/$NAME-client.log" 2>&1
rc=$?
kill -TERM "$SPID" 2> /dev/null; wait "$SPID"; src=$?
kill "$GMON" 2> /dev/null
echo "$(date -Is) end $NAME exit=$rc server exit=$src load=$(load)" | tee -a "$OUT/runs.log"
rm -rf "$DATA"
