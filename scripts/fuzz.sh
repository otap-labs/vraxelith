#!/usr/bin/env bash
# Fuzzing harness for PLAN step 3 (docs/fuzzing.md). Everything stays inside
# the repository: a nightly toolchain in .cargo-home/rustup, cargo-fuzz in
# .cargo-home/bin, build output in target/fuzz, scratch files in .tmp.
#
#   scripts/fuzz.sh setup                    install the toolchain and cargo-fuzz
#   scripts/fuzz.sh seeds                    regenerate fuzz/seeds from the real writers
#   scripts/fuzz.sh build                    build every target
#   scripts/fuzz.sh run TARGET SECONDS [JOBS] fuzz one target (corpus: fuzz/corpus/TARGET)
#   scripts/fuzz.sh all SECONDS [JOBS]       run every target for SECONDS each
#   scripts/fuzz.sh repro TARGET FILE        rerun one input (for example an artifact)
#
# JOBS > 1 runs that many libFuzzer processes in parallel on the same corpus.
# FUZZ_TIMEOUT (seconds, default 60) is libFuzzer's per-input timeout; under
# heavy machine load a short timeout reports system stalls as timeouts.
# Logs and a one-line summary per run go to .tmp/fuzz-logs/.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=env.sh
source "$ROOT/scripts/env.sh"
export RUSTUP_HOME="$ROOT/.cargo-home/rustup"
export PATH="$CARGO_HOME/bin:$PATH"
export CARGO_TARGET_DIR="$ROOT/target/fuzz"
TOOLCHAIN="${FUZZ_TOOLCHAIN:-nightly}"
TIMEOUT="${FUZZ_TIMEOUT:-60}"
TARGETS=(wal_segment wal_watermark wal_recovery wal_payload manifest trace_filter
         otlp_logs otlp_traces otlp_metrics segment_parquet)
LOGS="$ROOT/.tmp/fuzz-logs"
cd "$ROOT"

fuzz() { cargo "+$TOOLCHAIN" fuzz "$@" --fuzz-dir fuzz; }

run_one() {
  local t=$1 secs=$2 jobs=${3:-1} log
  mkdir -p "fuzz/corpus/$t" "$LOGS"
  log="$LOGS/$t-$(date -u +%Y%m%dT%H%M%SZ).log"
  local args=(-max_total_time="$secs" -timeout="$TIMEOUT" -rss_limit_mb=2048 -print_final_stats=1)
  if [ "$jobs" -gt 1 ]; then args+=(-jobs="$jobs" -workers="$jobs"); fi
  local start=$SECONDS status=0
  # bash `time` reports user+sys CPU of the whole process tree.
  { TIMEFORMAT="cpu_user_s=%U cpu_sys_s=%S wall_s=%R"; time \
      cargo "+$TOOLCHAIN" fuzz run --fuzz-dir fuzz "$t" "fuzz/corpus/$t" "fuzz/seeds/$t" \
        -- "${args[@]}" >"$log" 2>&1; } 2>>"$log" || status=$?
  local execs corpus
  execs=$(cat "$log" "$ROOT"/fuzz-*.log 2>/dev/null \
          | grep -o 'stat::number_of_executed_units: *[0-9]*' | awk '{s+=$2} END {print s+0}' || true)
  corpus=$(find "fuzz/corpus/$t" -type f | wc -l)
  printf '%s target=%s secs=%s jobs=%s timeout=%s exit=%s execs=%s corpus=%s %s\n' \
    "$(date -u +%FT%TZ)" "$t" "$secs" "$jobs" "$TIMEOUT" "$status" "$execs" "$corpus" \
    "$(grep -o 'cpu_user_s=.*' "$log" | tail -1)" | tee -a "$LOGS/summary.txt"
  # With -jobs, libFuzzer writes one fuzz-N.log per job into the working directory.
  cat "$ROOT"/fuzz-*.log >>"$log" 2>/dev/null || true
  rm -f "$ROOT"/fuzz-*.log
  if [ "$status" -ne 0 ]; then
    echo "  $t failed; see $log and fuzz/artifacts/$t/" >&2
  fi
  return 0
}

case "${1:-}" in
  setup)
    rustup toolchain install "$TOOLCHAIN" --profile minimal --no-self-update
    cargo "+$TOOLCHAIN" install cargo-fuzz --locked
    ;;
  seeds)
    rm -rf fuzz/seeds
    cargo run -q --release -p vraxelith-bench --bin fuzz_seeds -- fuzz/seeds
    ;;
  build)
    fuzz build
    ;;
  run)
    run_one "$2" "$3" "${4:-1}"
    ;;
  all)
    for t in "${TARGETS[@]}"; do run_one "$t" "$2" "${3:-1}"; done
    ;;
  repro)
    fuzz run "$2" "$3"
    ;;
  *)
    sed -n '2,15p' "$0"
    exit 2
    ;;
esac
