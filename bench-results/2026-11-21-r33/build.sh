#!/bin/bash
# Build the R-33 benchmark binaries (disposable; see bench-results/2026-11-21-r33/).
set -u
R=/home/labhas/personal/vraxelith
source $R/scripts/env.sh >/dev/null 2>&1
mkdir -p $R/.tmp/r33/bin
b() { # name worktree target features
  local name=$1 wt=$2 tgt=$3 feat=$4
  ( cd $wt && CARGO_TARGET_DIR=$R/target/$tgt cargo build -q --release -p vraxelith-bench $feat ) > $R/.tmp/r33/build-$name.log 2>&1 \
    && cp $R/target/$tgt/release/vraxelith-bench $R/.tmp/r33/bin/$name && echo "built $name" || echo "FAILED $name"
}
b base $R/.tmp/r33/wt-base r33-base "" &
b diag $R/.tmp/r33/wt-diag r33-diag "" &
wait
b nowm $R/.tmp/r33/wt-nowm r33-nowm "" &
b new $R release "" &
wait
b new-profile $R release "--features profile"
ls -la $R/.tmp/r33/bin
