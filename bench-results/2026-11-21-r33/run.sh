#!/bin/bash
# R-33 benchmark runs (PLAN step 12). Binaries come from build.sh; each run
# uses a fresh data directory that is deleted afterwards. Runs of different
# builds alternate so drift on the machine affects them equally.
#
#   [CONC=N] [BATCHES="500 50"] run.sh SET RUNS BUILD...
#   SET = reduced | full | matched (same data as full; used for the matched
#   base/current profiles so their names do not collide with earlier runs)
#   CONC (default 8) is the number of ingest tasks; names get -cN unless 8.
#
# reduced: the 2026-11-14 configuration (BENCHMARKS.md "Milestone 3B + WAL
#          watermark"): --traces 25000 --logs 250000 --metric-series 500
#          --metric-points 60 --queries 10
# full:    harness defaults (800,048 spans, 1,000,000 logs, 600,000 metric
#          points) --queries 10
# All: --sync always, batch 500 and 50 unless BATCHES is set.
set -u
R=/home/labhas/personal/vraxelith
OUT=$R/bench-results/2026-11-21-r33/raw
BIN=$R/.tmp/r33/bin
DATA=$R/.tmp/r33/data
SET=$1; RUNS=$2; shift 2
CONC=${CONC:-8}
BATCHES=${BATCHES:-"500 50"}
CTAG=""; [ "$CONC" != 8 ] && CTAG="-c$CONC"
DEV=$(basename "$(df --output=source $R | tail -1)")
written_mb() { awk -v d="$DEV" '$3==d {print int($10*512/1e6)}' /proc/diskstats; }
case $SET in
  reduced) DS="--traces 25000 --logs 250000 --metric-series 500 --metric-points 60 --queries 10" ;;
  full|matched) DS="--queries 10" ;;
  *) echo "unknown set $SET"; exit 2 ;;
esac
mkdir -p $OUT $DATA
for i in $(seq 1 $RUNS); do
  for batch in $BATCHES; do
    for build in "$@"; do
      name=$SET-$build$CTAG-b$batch-$i
      extra=""
      case $build in *-profile) extra="--profile-hz 99" ;; esac
      rm -rf $DATA/$name
      w0=$(written_mb); f0=$(df -m --output=avail $R | tail -1)
      echo "$(date -Is) start $name load=$(cut -d' ' -f1-3 /proc/loadavg)" | tee -a $OUT/runs.log
      # Run from the build's source tree so the report records its commit.
      case $build in base|diag|nowm) src=$R/.tmp/r33/wt-$build ;; base-profile) src=$R/.tmp/r33/wt-base ;; *) src=$R ;; esac
      (cd $src && $BIN/$build --dir $DATA/$name $DS --batch $batch --sync always \
          --concurrency $CONC $extra --out $OUT/$name.json) > $OUT/$name.log 2>&1
      rc=$?
      w1=$(written_mb)
      rm -rf $DATA/$name
      sync -f $R
      f1=$(df -m --output=avail $R | tail -1)
      # disk_written_mb: all writes to the device during the run (this run's
      # included); free_delta_mb: free space change after this run's data is
      # deleted, so other activity on the disk shows as a non-zero value.
      echo "$(date -Is) end $name exit=$rc load=$(cut -d' ' -f1-3 /proc/loadavg) free=$(df -h $R | awk 'NR==2{print $4}') disk_written_mb=$((w1-w0)) free_delta_mb=$((f1-f0))" | tee -a $OUT/runs.log
    done
  done
done
