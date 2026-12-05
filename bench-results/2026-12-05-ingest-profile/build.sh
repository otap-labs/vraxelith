#!/bin/bash
# Build the pinned binaries used by every run in this directory.
#   vraxelith-diag  3a869d2 + diag.patch (diagnostic-only server build)
#   loadgen, http_replay  vraxelith-bench from this branch
#   otelcol-0.166.0  release otelcol_0.166.0_linux_amd64 (checksum verified)
# Release profile as in production (thin LTO, codegen-units 4, debug = 1).
set -eu
R=/home/labhas/personal/vraxelith
P=$R/.tmp/prof
D=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$P/bin"
if [ ! -d "$P/build" ]; then
  git -C "$R" worktree add --detach "$P/build" 3a869d2
  git -C "$P/build" apply "$D/diag.patch"
fi
(cd "$P/build" && CARGO_TARGET_DIR=$P/target cargo build --release -p vraxelith-server --bin vraxelith)
cp "$P/target/release/vraxelith" "$P/bin/vraxelith-diag"
(cd "$D/../.." && cargo build --locked --release -p vraxelith-bench --bin loadgen --bin http_replay)
cp "${CARGO_TARGET_DIR:-$D/../../target}/release/loadgen" "${CARGO_TARGET_DIR:-$D/../../target}/release/http_replay" "$P/bin/"
sha256sum "$P"/bin/* | cut -c1-16,65-
