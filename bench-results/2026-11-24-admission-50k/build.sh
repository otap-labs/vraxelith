#!/bin/bash
# Build both diagnostic servers sequentially in the shared target dir (to
# reuse dependencies). Cargo records workspace sources relative to the
# workspace root, so a second worktree can look up to date: touch the
# worktree's sources first and check the compile log names its path.
set -u
R=/home/labhas/personal/vraxelith
source $R/scripts/env.sh >/dev/null 2>&1
for arm in base new; do
  W=$R/.tmp/adm50/wt-$arm
  find $W/crates -name '*.rs' -exec touch {} +
  ( cd $W && CARGO_TARGET_DIR=$R/target cargo build --release -p vraxelith-server --bin vraxelith ) > $R/.tmp/adm50/build-$arm.log 2>&1 \
    && grep -q "Compiling vraxelith-storage .*($W/crates/vraxelith-storage)" $R/.tmp/adm50/build-$arm.log \
    && cp $R/target/release/vraxelith $R/.tmp/adm50/bin/vraxelith-$arm && echo "built $arm" || { echo "FAILED $arm"; tail -20 $R/.tmp/adm50/build-$arm.log; }
  grep "Compiling vraxelith" $R/.tmp/adm50/build-$arm.log
  df -h $R | tail -1
done
sha256sum $R/.tmp/adm50/bin/vraxelith-base $R/.tmp/adm50/bin/vraxelith-new
