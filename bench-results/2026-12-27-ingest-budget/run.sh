#!/bin/bash
# In-flight ingest budget: the measurements in README.md.
# Candidate: this commit. Parent: 7114fcd + parent-driver.patch (adds the
# same driver; production code unchanged). Build each arm, then run the
# arms alternately. Linux x86-64, Rust 1.95.0, release profile.
set -eu
CAND=${CAND:-./target/release/ingest_overlap}          # candidate driver
PAR=${PAR:-./parent-target/release/ingest_overlap}     # parent driver
OUT=${OUT:-bench-results/2026-12-27-ingest-budget/raw}
./target/release/ingest_budget_probe > "$OUT/probe.jsonl"
"$PAR"  --mode held --label parent > "$OUT/held.jsonl"
"$CAND" --mode held --limit 4063232 --label candidate >> "$OUT/held.jsonl"
: > "$OUT/burst.jsonl"
for i in 1 2 3; do
  "$PAR"  --mode burst --clients 32 --label parent-$i >> "$OUT/burst.jsonl"
  "$CAND" --mode burst --clients 32 --label candidate-$i >> "$OUT/burst.jsonl"
  "$PAR"  --mode burst --clients 32 --max-request 2097152 --label parent-2mib-$i >> "$OUT/burst.jsonl"
  "$CAND" --mode burst --clients 32 --max-request 2097152 --limit 30932992 \
          --label candidate-2mib-29.5mib-$i >> "$OUT/burst.jsonl"
done
: > "$OUT/overhead.jsonl"; : > "$OUT/saturated.jsonl"
for i in 1 2 3; do
  for b in parent candidate; do
    bin=$PAR; [ $b = candidate ] && bin=$CAND
    "$bin" --mode overhead --clients 1 --requests 150 --label $b-$i >> "$OUT/overhead.jsonl"
  done
done
for i in 1 2 3; do
  for b in parent candidate; do
    bin=$PAR; [ $b = candidate ] && bin=$CAND
    "$bin" --mode overhead --clients 4 --requests 100 --label $b-$i >> "$OUT/saturated.jsonl"
  done
done
