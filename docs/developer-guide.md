# Developer Guide

## Workspace layout and dependency direction

Internal crate dependencies (verified against `crates/*/Cargo.toml`):

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  server["vraxelith-server"] --> query["vraxelith-query"]
  server --> storage["vraxelith-storage"]
  server --> model["vraxelith-model"]
  bench["vraxelith-bench"] --> query
  bench --> storage
  bench --> model
  query --> storage
  query --> model
  storage --> wal["vraxelith-wal"]
  storage --> model
```

| Crate | Internal deps | Contents |
|---|---|---|
| `vraxelith-wal` | none | WAL: framing, group commit, recovery |
| `vraxelith-model` | none | Arrow schemas, OTLP->Arrow, synthetic data |
| `vraxelith-storage` | wal, model | Engine: memtables, segments, manifest, maintenance |
| `vraxelith-query` | storage, model | DataFusion TableProvider, pruning, limits |
| `vraxelith-server` | storage, query, model | Binary `vraxelith`: OTLP gRPC/HTTP, HTTP API, auth, TLS |
| `vraxelith-bench` | storage, query, model | Benchmark harness |

Keep the direction acyclic: storage must not depend on query or server.

## Building and testing

Always run `source scripts/env.sh` first in each new shell. It keeps
caches/temp inside the repo.

```bash
source scripts/env.sh                  # always: keeps caches/temp inside the repo
cargo build --workspace
cargo test --workspace                 # ~2-3 min after the first build
cargo test -p vraxelith-storage --test crash # fault injection only
cargo test -p vraxelith-server --test kill9 -- --nocapture
cargo clippy --workspace --all-targets
cargo fmt --all
```

`VRAXELITH_KEEP=1` keeps the kill -9 test's data directory for inspection.

## Invariants to preserve (read before changing storage code)

1. **Ack => durable per policy.** `Engine::ingest` returns only after the WAL
   commit for its sequence number.
2. **Visibility = durability (with `wal_sync = always`).** Snapshots include
   memtable entries only with `seq <= wal.committed_seq()`. Under
   `interval`/`Never`, `committed_seq` is the written (not synced) sequence
   (RISKS R-32).
3. **Per-stream order (I1).** Sequence assignment and memtable insertion
   happen under `ingest_order`; frozen memtables flush in FIFO order per
   stream. `flushed_seq[stream]` is therefore a prefix watermark.
4. **No record in limbo (I2).** WAL truncation computes its floor under
   `ingest_order`.
5. **Files before manifest.** Segment and filter files are fsynced and
   renamed (and their directory fsynced) before the manifest that references
   them is published.
6. **Manifest before deletion.** Files are deleted only after a published
   manifest no longer references them and no snapshot holds them.
7. **Unknown I/O state is fatal.** Failed WAL write/fsync or manifest
   publication puts the engine in read-only mode; never retry an fsync.
8. **Deterministic conversion.** `convert_*` must give identical rows for
   identical `(request, ingest_ns)`; changing rules requires bumping
   `CONVERTER_VERSION`. Old behaviour is **not** kept for replay: older
   payloads are refused on replay (`IncompatibleSchema`), so the old build
   must drain its WAL first (a clean shutdown flushes).

Invariants 5 and 6 as an ordering:

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  w["Write segment and<br/>filter files"] --> f["fsync + rename<br/>+ dir fsync"]
  f --> pub["Publish manifest<br/>referencing them"]
  pub --> chk{"Unreferenced by<br/>published manifest<br/>and held by no<br/>snapshot?"}
  chk -->|"yes"| del["Delete old files"]
```

## Adding things

### A column

1. Add it to `schema.rs`.
2. Populate it in `convert.rs` for every row (builders must stay aligned).
3. Bump `CONVERTER_VERSION` if replayed rows change. Older payloads are
   then refused on replay, so the old build must drain its WAL (clean
   shutdown flushes).
4. Handle old segments without the column (DataFusion schema adaptation).
   Add a test with an old-format file.

### A failpoint

1. Add `crate::failpoint!("name")` in a function returning `Result`.
2. In tests, enable it with `fail::cfg("name", "return")` inside a
   `FailScenario`, in a dedicated test binary.

### An index

1. Build it at segment write (`write_segment`).
2. Record its path and checksum in `SegmentMeta`.
3. Include it in orphan cleanup, `verify`, `backup`, and retention.
4. Consult it in `TelemetryTable::scan` only as a pruning step that can
   never drop matching data.

### An HTTP endpoint

1. Authorize first with the narrowest role.
2. Emit an `audit!` event for state-changing or data-reading operations.

## Formats and versions

| Structure | Version marker | Location |
|---|---|---|
| WAL segment | magic `VRXWAL\0\x01` + `FORMAT_VERSION` (2; reads 1..=2) | `vraxelith-wal/src/format.rs` |
| WAL payload | `PAYLOAD_VERSION`, `CONVERTER_VERSION` | `vraxelith-storage/src/payload.rs` |
| WAL synced watermark | magic `VRXSYNC1` per slot | `vraxelith-wal/src/watermark.rs` |
| Manifest | envelope magic + `format_version` | `vraxelith-storage/src/manifest.rs` |
| Table schemas, `series_id` | `SCHEMA_VERSION` (manifest `table_schema_version`, segment `schema_version`) | `vraxelith-model/src/lib.rs` |
| Segment | Parquet + `created_by = vraxelith <ver>` + `vraxelith.schema_version` metadata + embedded Arrow schema | `segment.rs` |
| Trace filter | magic `VRXTFLT1` | `segment.rs` |

Readers must reject versions newer than they understand. Bump
`SCHEMA_VERSION` whenever a stored column is added, removed, retyped, or
changes meaning; the engine opens only data directories of its own schema
version (`docs/design/data-model.md`, "Schema version").
