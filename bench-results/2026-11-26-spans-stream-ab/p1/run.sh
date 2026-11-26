#!/bin/bash
# Low-duplication spans fixture: production (in-memory) path vs the existing
# streaming merge enabled only in the probe (--arm stream-diag), on exactly
# the same low-duplication fixture files (.tmp/spans/wide, written by
# merge_fixture --signal spans --inputs 4 --rows-per-input 600000
# --long-traces 300 --seed 7).
# Each run is a fresh merge_probe process (glibc defaults, guards: start
# only with 22 GiB available, stop at 16 GiB RSS or below a 6 GiB reserve),
# on a quiet host (load1 < 2). Three alternating pairs: production first.
# Every output is checked against the first production output (--reference).
#
# Usage: run.sh
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-26-spans-stream-ab/p1
P=$R/.tmp/spans/merge_probe2
CAP=$R/.tmp/spans/wide
S=$R/.tmp/spans/scratch-wide
mkdir -p "$D/raw"
rm -rf "$S"
mkdir -p "$S"
quiet() {
  for _ in $(seq 1 120); do
    awk -v l="$(cut -d' ' -f1 /proc/loadavg)" 'BEGIN { exit !(l < 2) }' && return
    sleep 5
  done
}
REF=""
for i in 1 2 3; do
  for arm in production stream-diag; do
    quiet
    name=$arm-$i
    echo "$(date -Is) start $name load=$(cut -d' ' -f1-3 /proc/loadavg) probe=$(sha256sum $P | cut -c1-16)" >> "$D/raw/runs.log"
    "$P" --capture "$CAP" --scratch "$S/$name" --out "$D/raw/$name.json" --arm "$arm" \
      ${REF:+--reference "$REF"} > "$D/raw/$name.log" 2>&1
    echo "$(date -Is) end $name exit=$?" >> "$D/raw/runs.log"
    if [ -z "$REF" ]; then
      REF=$(ls "$S/$name"/merged/*.parquet)
      cp "$REF" "$R/.tmp/spans/reference-wide.parquet"
      REF=$R/.tmp/spans/reference-wide.parquet
    fi
    rm -rf "$S/$name"
  done
done
