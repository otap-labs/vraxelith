# Source this file to keep all build artifacts, crate caches, and temp files
# inside the repository: `source scripts/env.sh`.
_TDB_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export CARGO_HOME="$_TDB_ROOT/.cargo-home"
export CARGO_TARGET_DIR="$_TDB_ROOT/target"
export TMPDIR="$_TDB_ROOT/.tmp"
export PATH="$HOME/.cargo/bin:$PATH"
mkdir -p "$CARGO_HOME" "$TMPDIR"
