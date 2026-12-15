#!/usr/bin/env bash
# Build the historical diagnostic instrument on either production revision, off-tree.
set -euo pipefail
if [[ $# != 4 ]]; then
    echo "usage: bash build.sh REV NEW_BUILD_DIR CACHED_CARGO_HOME CACHED_SERVER_TARGET" >&2
    exit 2
fi
here=$(cd "$(dirname "$0")" && pwd)
repo=$(git -C "$here" rev-parse --show-toplevel)
rev=$(git -C "$repo" rev-parse --verify "$1^{commit}")
mkdir "$2" # no reusing someone else's data
build=$(cd "$2" && pwd)
mkdir -p "$build/src" "$build/cargo-home" "$build/target" "$build/tmp"
cp -a --reflink=auto "$3/registry" "$build/cargo-home/"
cp -a --reflink=auto "$4/release" "$build/target/"
git -C "$repo" archive "$rev" Cargo.toml Cargo.lock crates | tar x -C "$build/src"
(
    cd "$build/src"
    patch -p1 < "$here/../2026-12-05-memory-baseline/diag.patch"
    CARGO_HOME="$build/cargo-home" CARGO_TARGET_DIR="$build/target" TMPDIR="$build/tmp" \
        cargo build --release --frozen -p vraxelith-server
)
printf '%s\n' "$rev"
sha256sum "$build/target/release/vraxelith" "$here/../2026-12-05-memory-baseline/diag.patch"
