#!/bin/bash
# Low-duplication metrics fixture (part 1): production path vs streaming
# merge on exactly the same input files (.tmp/smetrics/p1-in_memory/capture,
# written by metrics_merge_diag.rs; byte-identical in every test run).
# Each run is a fresh merge_probe process (glibc defaults, guards: start
# only with 22 GiB available, stop at 16 GiB RSS or below a 6 GiB reserve),
# on a quiet host (load1 < 2). Three alternating pairs: production first.
# Every output is checked against the first production output (--reference).
#
# Usage: run.sh
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-25-stream-metrics-ab/p1
P=$R/.tmp/mmerge/merge_probe
CAP=$R/.tmp/smetrics/p1-in_memory/capture
S=$R/.tmp/smetrics/scratch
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
      cp "$REF" "$R/.tmp/smetrics/reference.parquet"
      REF=$R/.tmp/smetrics/reference.parquet
    fi
    rm -rf "$S/$name"
  done
done
