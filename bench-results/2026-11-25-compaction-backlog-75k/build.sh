#!/bin/bash
# Build the diagnostic server: fd9eadf plus diag-fd9eadf.patch in a
# disposable worktree, shared target directory. Cargo records workspace
# sources relative to the workspace root, so touch the worktree's sources
# and check the compile log names its path.
set -u
R=/home/labhas/personal/vraxelith
D=$R/bench-results/2026-11-25-compaction-backlog-75k
W=$R/.tmp/cbacklog/wt
source $R/scripts/env.sh >/dev/null 2>&1
[ -d "$W" ] || { git -C $R worktree add --detach "$W" fd9eadf && git -C "$W" apply "$D/diag-fd9eadf.patch"; }
mkdir -p $R/.tmp/cbacklog/bin
find $W/crates -name '*.rs' -exec touch {} +
( cd $W && CARGO_TARGET_DIR=$R/target cargo build --release -p vraxelith-server --bin vraxelith ) > $R/.tmp/cbacklog/build.log 2>&1 \
  && grep -q "Compiling vraxelith-storage .*($W/crates/vraxelith-storage)" $R/.tmp/cbacklog/build.log \
  && cp $R/target/release/vraxelith $R/.tmp/cbacklog/bin/vraxelith-diag-fd9eadf && echo built || { echo FAILED; tail -20 $R/.tmp/cbacklog/build.log; }
sha256sum $R/.tmp/cbacklog/bin/vraxelith-diag-fd9eadf
