#!/bin/bash
# Fallback-default smoke: normal server binary, trim settings omitted.
# A: backlog with compaction off; B: normal config, long first round, idle;
# C: fresh ingest after idle -> new merges.
set -u
H=$(cd "$(dirname "$0")" && pwd)
R=/home/labhas/personal/vraxelith
S=$H/vraxelith-4273b9e
G=$R/.tmp/otelbench/bin/loadgen
[ -x "$S" ] || { echo "no server binary $S"; exit 1; }
rm -rf "$H/data"; mkdir -p "$H/out"
ready() { for _ in $(seq 1 100); do curl -sf http://127.0.0.1:14318/health/ready >/dev/null && return; sleep 0.2; done; }
gen() { "$G" --grpc http://127.0.0.1:14317 --http http://127.0.0.1:14318 --server-pid "$1" --rate 75000 \
  --load-seconds "$2" --idle-seconds 3 --rss-limit-gib 16 --reserve-gib 6 --out "$H/out/$3.json" > "$H/out/$3.log" 2>&1; }
# A: backlog
"$S" serve --config "$H/backlog.toml" > "$H/out/a-server.log" 2>&1 & P=$!; ready
gen $P ${A_S:-200} gen-a; kill -TERM $P; wait $P; echo "A done exit=$?"
# B: normal server, trim settings omitted
"$S" serve --config "$H/normal.toml" > "$H/out/b-server.log" 2>&1 & P=$!; ready
python3 -B "$H/poll.py" $P http://127.0.0.1:14318/metrics > "$H/out/poll.csv" & Q=$!
# wait until the backlog round is over and the server has been idle 40 s
python3 -B - "$H/out/poll.csv" <<'PY'
import sys, time, csv
last_c, since = None, None
while True:
    time.sleep(1)
    rows = list(csv.DictReader(open(sys.argv[1])))
    if len(rows) < 4: continue
    c = rows[-1]["compactions"]
    if c != last_c: last_c, since = c, float(rows[-1]["t_s"])
    elif float(rows[-1]["t_s"]) - since >= 40 and float(c) > 0: break
PY
echo "B idle reached"; date +%s.%N > "$H/out/c-start"
# C: fresh ingest after the idle period
gen $P ${C_S:-25} gen-c
sleep 30
kill $Q; kill -TERM $P; wait $P; echo "C done exit=$?"
