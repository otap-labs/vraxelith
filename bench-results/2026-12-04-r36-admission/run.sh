#!/bin/bash
# Five fresh-process runs of admission_probe (README section 2).
# usage: run.sh <label-prefix> <out.jsonl> [scratch-dir]
set -euo pipefail
cd "$(dirname "$0")/../.."
cargo build -q --locked --release -p vraxelith-bench --bin admission_probe
B=${CARGO_TARGET_DIR:-target}/release/admission_probe
scratch=${3:-${TMPDIR:-/tmp}/admission-probe}
echo "binary $(sha256sum "$B" | cut -c1-16) source $(sha256sum crates/vraxelith-bench/src/bin/admission_probe.rs | cut -c1-16)"
for i in 1 2 3 4 5; do
  echo "run $i $(date -Is) load=$(cut -d' ' -f1-3 /proc/loadavg) nproc=$(nproc)"
  "$B" --dir "$scratch" --out "$2" --iters 40 --warmup 5 --label "$1-$i" 2>/dev/null
done
echo "end $(date -Is) load=$(cut -d' ' -f1-3 /proc/loadavg)"
