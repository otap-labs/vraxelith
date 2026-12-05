#!/bin/bash
# Part 3: correctness cases for one arm (README, "Part 3").
# Usage: run-cases.sh ARM   (A: current path; B: VRAXELITH_DIAG_WAL_RAW=1)
# Per arm, fresh data directory, max_request_bytes = 65536:
#   cases -> rows (live) -> SIGKILL + restart (WAL replay) -> rows
#   -> clean shutdown (flush) + restart -> rows.
set -u
ARM=$1
R=/home/labhas/personal/vraxelith
P=$R/.tmp/prof
D=$(cd "$(dirname "$0")" && pwd)
OUT=$D/raw/cases
mkdir -p "$OUT"
DATA=$P/cases-data-$ARM
rm -rf "$DATA"
CFG=$P/cases-$ARM.toml
cat > "$CFG" <<EOT
data_dir = "$DATA"

[server]
grpc_addr = "127.0.0.1:14317"
http_addr = "127.0.0.1:14318"
max_request_bytes = 65536

[auth]
mode = "none"
EOT
raw=0; [ "$ARM" = B ] && raw=1
start() {
  VRAXELITH_DIAG_WAL_RAW=$raw "$P/bin/vraxelith-diag" serve --config "$CFG" >> "$OUT/server-$ARM.log" 2>&1 &
  SPID=$!
  for _ in $(seq 1 100); do
    curl -sf http://127.0.0.1:14318/health/ready > /dev/null && return 0
    sleep 0.2
  done
  echo "server did not become ready"; exit 1
}
echo "$(date -Is) arm=$ARM wal_raw=$raw server=$(sha256sum "$P/bin/vraxelith-diag" | cut -c1-16)" | tee "$OUT/run-$ARM.log"
start
"$P/bin/http_replay" cases --url http://127.0.0.1:14318 --out "$OUT/cases-$ARM.jsonl" --max-request-bytes 65536 > /dev/null
"$P/bin/http_replay" rows --url http://127.0.0.1:14318 --out "$OUT/rows-$ARM-live.txt" | tee -a "$OUT/run-$ARM.log"
kill -KILL "$SPID"; wait "$SPID" 2> /dev/null
start
grep -o '"wal_records_replayed":[0-9]*\|wal_records_replayed: [0-9]*' "$OUT/server-$ARM.log" | tail -1 | tee -a "$OUT/run-$ARM.log"
"$P/bin/http_replay" rows --url http://127.0.0.1:14318 --out "$OUT/rows-$ARM-after-replay.txt" | tee -a "$OUT/run-$ARM.log"
kill -TERM "$SPID"; wait "$SPID"; echo "clean shutdown exit=$?" | tee -a "$OUT/run-$ARM.log"
start
"$P/bin/http_replay" rows --url http://127.0.0.1:14318 --out "$OUT/rows-$ARM-after-flush.txt" | tee -a "$OUT/run-$ARM.log"
kill -TERM "$SPID"; wait "$SPID"; echo "final shutdown exit=$?" | tee -a "$OUT/run-$ARM.log"
rm -rf "$DATA"
