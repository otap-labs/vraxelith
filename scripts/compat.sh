#!/usr/bin/env bash
# Storage-format compatibility check against an older commit (PLAN step 4,
# docs/compatibility.md):
#
#   scripts/compat.sh COMMIT NAME
#
# 1. Builds crates/vraxelith-bench/examples/compat_fixture.rs at COMMIT (git
#    worktree .tmp/compat-COMMIT, build output target/compat-COMMIT) and at
#    HEAD. Each commit needs its own target directory: Cargo hashes path
#    packages relative to the workspace root, so builds of two commits in
#    one target directory share artifact names.
# 2. The old build writes a database to
#    crates/vraxelith-query/tests/fixtures/compat/NAME/ and dumps its rows
#    (from a scratch copy) to NAME.rows.txt.
# 3. The current build opens another copy; its output goes to NAME.current.txt.
#    - Refused: the copy must be byte-identical afterwards, and the old build
#      must still read exactly NAME.rows.txt from it (rollback).
#    - Opened: the current build must read exactly NAME.rows.txt.
# 4. Reverse: the current build writes a database and the old build opens it;
#    its output goes to NAME.reverse.txt.
#    - Refused: the directory must be byte-identical afterwards.
#    - Opened: the old build must read what the current build reads.
# 3b. If the current build opened it (upgrading it in place), remove wal/
#    from that upgraded copy: the old build and the current build must both
#    refuse it without changing files or directories or creating a wal/
#    (output: NAME.upgraded-nowal.txt).
# 5. Reverse without a WAL: the same current database with wal/ removed
#    (RISKS R-37), opened by the old build; its output goes to
#    NAME.reverse-nowal.txt. Recorded either way; if refused, files and
#    directories must be unchanged and no wal/ may be created.
#
# Options (environment):
#   COMPAT_REUSE_OLD=1     reuse .tmp/compat-bin/compat_fixture-COMMIT if it
#                          exists instead of rebuilding the old commit.
#   COMPAT_KEEP_FIXTURE=1  keep the committed fixture and NAME.rows.txt
#                          instead of rewriting them with the old build (a
#                          rewrite changes timestamps, not the layout).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=env.sh
source "$ROOT/scripts/env.sh"
COMMIT=${1:?usage: compat.sh COMMIT NAME}
NAME=${2:?usage: compat.sh COMMIT NAME}
OUT="$ROOT/crates/vraxelith-query/tests/fixtures/compat"
WT="$ROOT/.tmp/compat-$COMMIT"
BIN="$ROOT/.tmp/compat-bin"
SCRATCH="$ROOT/.tmp/compat-scratch-$NAME"
EXAMPLE=crates/vraxelith-bench/examples/compat_fixture.rs
mkdir -p "$OUT" "$BIN"

say() { printf 'compat %s (%s): %s\n' "$NAME" "$COMMIT" "$*"; }
fail() { say "FAIL: $*"; exit 1; }
tree_hash() { (cd "$1" && find . -type f -print0 | sort -z | xargs -0 sha256sum; find . | sort); }
fresh_copy() { rm -rf "$SCRATCH"; cp -a "$OUT/$NAME" "$SCRATCH"; }

OLD="$BIN/compat_fixture-$COMMIT"
if [ "${COMPAT_REUSE_OLD:-0}" = 1 ] && [ -x "$OLD" ]; then
  say "reusing old build $OLD"
else
  if [ ! -d "$WT" ]; then
    git -C "$ROOT" worktree add -q --detach "$WT" "$COMMIT"
  fi
  mkdir -p "$WT/crates/vraxelith-bench/examples"
  cp "$ROOT/$EXAMPLE" "$WT/$EXAMPLE"
  say "building old commit $(git -C "$WT" rev-parse --short HEAD)"
  CARGO_TARGET_DIR="$ROOT/target/compat-$COMMIT" cargo build -q --release \
    --manifest-path "$WT/Cargo.toml" -p vraxelith-bench --example compat_fixture
  cp "$ROOT/target/compat-$COMMIT/release/examples/compat_fixture" "$OLD"
fi
say "building current tree $(git -C "$ROOT" rev-parse --short HEAD)"
cargo build -q --release --manifest-path "$ROOT/Cargo.toml" -p vraxelith-bench --example compat_fixture
CUR="$ROOT/target/release/examples/compat_fixture"

if [ "${COMPAT_KEEP_FIXTURE:-0}" = 1 ] && [ -d "$OUT/$NAME" ]; then
  say "keeping the committed fixture"
else
  rm -rf "${OUT:?}/$NAME"
  "$OLD" write "$OUT/$NAME"
  fresh_copy
  "$OLD" dump "$SCRATCH" >"$OUT/$NAME.rows.txt"
fi
say "old build wrote $(grep -c '^## ' "$OUT/$NAME.rows.txt") tables: $(grep '^## ' "$OUT/$NAME.rows.txt" | tr '\n' ' ')"

fresh_copy
before=$(tree_hash "$SCRATCH")
if "$CUR" open "$SCRATCH" >"$OUT/$NAME.current.txt" 2>&1; then
  say "current build opened it: $(cat "$OUT/$NAME.current.txt")"
  fresh_copy
  "$CUR" dump "$SCRATCH" >"$SCRATCH.current-rows.txt"
  diff -u "$OUT/$NAME.rows.txt" "$SCRATCH.current-rows.txt" >/dev/null \
    || fail "current build reads different rows (see $SCRATCH.current-rows.txt)"
  say "PASS: current build reads the same rows"
  # 3b. The upgraded copy loses its WAL.
  fresh_copy
  "$CUR" open "$SCRATCH" >/dev/null
  rm -rf "$SCRATCH/wal"
  before=$(tree_hash "$SCRATCH")
  {
    echo "# old build ($COMMIT)"
    "$OLD" open "$SCRATCH" 2>&1 && echo "OPENED"
    echo "# current build"
    "$CUR" open "$SCRATCH" 2>&1 && echo "OPENED"
  } >"$OUT/$NAME.upgraded-nowal.txt" || true
  sed -i "s|$SCRATCH|<copy>|g" "$OUT/$NAME.upgraded-nowal.txt"
  ! grep -q '^OPENED' "$OUT/$NAME.upgraded-nowal.txt" \
    || fail "an upgraded database without wal/ was opened (see $NAME.upgraded-nowal.txt)"
  [ "$before" = "$(tree_hash "$SCRATCH")" ] || fail "a refused open changed the upgraded copy"
  [ ! -e "$SCRATCH/wal" ] || fail "a refused open created a replacement wal/"
  say "PASS: upgraded copy without wal/ refused by both builds, unchanged, no replacement wal/"
else
  sed -i "s|$SCRATCH|<copy>|g" "$OUT/$NAME.current.txt"
  say "current build refused it: $(tail -1 "$OUT/$NAME.current.txt")"
  [ "$before" = "$(tree_hash "$SCRATCH")" ] || fail "refused open changed the directory"
  "$OLD" dump "$SCRATCH" >"$SCRATCH.rollback-rows.txt"
  diff -u "$OUT/$NAME.rows.txt" "$SCRATCH.rollback-rows.txt" >/dev/null \
    || fail "old build reads different rows after the refused open"
  say "PASS: refused open left the directory byte-identical; old build reads the same rows"
fi

# Reverse direction: a database written by the current build, opened by the
# old build.
NEW="$SCRATCH.new"
rm -rf "$NEW"
"$CUR" write "$NEW" >/dev/null
rm -rf "$SCRATCH"; cp -a "$NEW" "$SCRATCH"
"$CUR" dump "$SCRATCH" >"$SCRATCH.new-rows.txt"
rm -rf "$SCRATCH"; cp -a "$NEW" "$SCRATCH"
before=$(tree_hash "$SCRATCH")
if "$OLD" open "$SCRATCH" >"$OUT/$NAME.reverse.txt" 2>&1; then
  say "old build opened a database written by the current build"
  rm -rf "$SCRATCH"; cp -a "$NEW" "$SCRATCH"
  "$OLD" dump "$SCRATCH" >"$SCRATCH.old-rows.txt"
  diff -u "$SCRATCH.new-rows.txt" "$SCRATCH.old-rows.txt" >/dev/null \
    || fail "old build reads different rows from a current database"
  say "PASS: old build reads the same rows from a current database"
else
  sed -i "s|$SCRATCH|<copy>|g" "$OUT/$NAME.reverse.txt"
  say "old build refused a current database: $(tail -1 "$OUT/$NAME.reverse.txt")"
  [ "$before" = "$(tree_hash "$SCRATCH")" ] || fail "old build's refused open changed the directory"
  say "PASS: old build's refused open left the directory byte-identical"
fi

# Reverse without a WAL.
rm -rf "$SCRATCH"; cp -a "$NEW" "$SCRATCH"
rm -rf "$SCRATCH/wal"
before=$(tree_hash "$SCRATCH")
if "$OLD" open "$SCRATCH" >"$OUT/$NAME.reverse-nowal.txt" 2>&1; then
  say "old build opened a current database whose wal/ was removed: $(cat "$OUT/$NAME.reverse-nowal.txt")"
else
  sed -i "s|$SCRATCH|<copy>|g" "$OUT/$NAME.reverse-nowal.txt"
  say "old build refused a current database without wal/: $(tail -1 "$OUT/$NAME.reverse-nowal.txt")"
  [ "$before" = "$(tree_hash "$SCRATCH")" ] || fail "old build's refused open changed the directory"
  [ ! -e "$SCRATCH/wal" ] || fail "old build created a replacement wal/"
  say "PASS: refused without changes; no replacement wal/"
fi
rm -rf "$SCRATCH" "$NEW" "$SCRATCH".*-rows.txt
