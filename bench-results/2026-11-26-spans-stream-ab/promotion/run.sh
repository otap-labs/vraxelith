#!/bin/bash
# Spans promotion check: the production route (`merge_probe --arm production`,
# i.e. merge_segment_files) on the two saved metrics fixtures, three fresh
# processes each. Each output is compared with the in-memory output
# (--reference, the previous production path for spans); the expected
# output is the earlier stream-diag output (same CRC). Guards and quiet-host wait as in the
# offline runs.
#   l3:     .tmp/spans/capture (level-3 spans merge captured at 75k; ../../2026-11-25-spans-merge-offline/)
#   lowdup: .tmp/spans/wide (low-duplication spans fixture; ../p1/)
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-26-spans-stream-ab/promotion
P=$R/.tmp/promote2/merge_probe
S=$R/.tmp/promote2/scratch
rm -rf "$S"; mkdir -p "$S" "$D/raw"
quiet() {
  for _ in $(seq 1 120); do
    awk -v l="$(cut -d' ' -f1 /proc/loadavg)" 'BEGIN { exit !(l < 2) }' && return
    sleep 5
  done
}
for fx in l3 lowdup; do
  case $fx in
    l3) CAP=$R/.tmp/spans/capture; REF=$R/.tmp/spans/reference.parquet ;;
    lowdup) CAP=$R/.tmp/spans/wide; REF=$R/.tmp/spans/reference-wide.parquet ;;
  esac
  for i in 1 2 3; do
    quiet
    name=$fx-production-$i
    echo "$(date -Is) start $name load=$(cut -d' ' -f1-3 /proc/loadavg) probe=$(sha256sum $P | cut -c1-16)" >> "$D/raw/runs.log"
    "$P" --capture "$CAP" --scratch "$S/$name" --out "$D/raw/$name.json" --arm production \
      --reference "$REF" > "$D/raw/$name.log" 2>&1
    echo "$(date -Is) end $name exit=$?" >> "$D/raw/runs.log"
    rm -rf "$S/$name"
  done
done
