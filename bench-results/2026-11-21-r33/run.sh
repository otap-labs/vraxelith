#!/bin/bash
# R-33 benchmark runs (PLAN step 12). Binaries come from build.sh; each run
# uses a fresh data directory that is deleted afterwards. Runs of different
# builds alternate so drift on the machine affects them equally.
#
#   run.sh SET RUNS BUILD...     SET = reduced | full
#
# reduced: the 2026-11-14 configuration (BENCHMARKS.md "Milestone 3B + WAL
#          watermark"): --traces 25000 --logs 250000 --metric-series 500
#          --metric-points 60 --queries 10
# full:    harness defaults (800,048 spans, 1,000,000 logs, 600,000 metric
#          points) --queries 10
# Both: --sync always --concurrency 8, batch 500 and 50.
set -u
R=/home/labhas/personal/vraxelith
OUT=$R/bench-results/2026-11-21-r33/raw
BIN=$R/.tmp/r33/bin
DATA=$R/.tmp/r33/data
SET=$1; RUNS=$2; shift 2
case $SET in
  reduced) DS="--traces 25000 --logs 250000 --metric-series 500 --metric-points 60 --queries 10" ;;
  full) DS="--queries 10" ;;
  *) echo "unknown set $SET"; exit 2 ;;
esac
mkdir -p $OUT $DATA
for i in $(seq 1 $RUNS); do
  for batch in 500 50; do
    for build in "$@"; do
      name=$SET-$build-b$batch-$i
      extra=""
      [ "$build" = new-profile ] && extra="--profile-hz 99"
      rm -rf $DATA/$name
      echo "$(date -Is) start $name load=$(cut -d' ' -f1-3 /proc/loadavg)" | tee -a $OUT/runs.log
      # Run from the build's source tree so the report records its commit.
      case $build in base|diag|nowm) src=$R/.tmp/r33/wt-$build ;; *) src=$R ;; esac
      (cd $src && $BIN/$build --dir $DATA/$name $DS --batch $batch --concurrency 8 --sync always \
          $extra --out $OUT/$name.json) > $OUT/$name.log 2>&1
      echo "$(date -Is) end $name exit=$? load=$(cut -d' ' -f1-3 /proc/loadavg) free=$(df -h $R | awk 'NR==2{print $4}')" | tee -a $OUT/runs.log
      rm -rf $DATA/$name
    done
  done
done
