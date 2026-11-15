# Developer Guide

## Workspace layout and dependency direction

```text
vraxelith-wal      (no internal deps)        WAL: framing, group commit, recovery
vraxelith-model    (no internal deps)        Arrow schemas, OTLP→Arrow, synthetic data
vraxelith-storage  → vraxelith-wal, vraxelith-model      Engine: memtables, segments, manifest, maintenance
vraxelith-query    → vraxelith-storage, vraxelith-model  DataFusion TableProvider, pruning, limits
vraxelith-server   → storage, query, model   Binary `vraxelith`: OTLP gRPC/HTTP, HTTP API, auth, TLS
vraxelith-bench    → storage, query, model   Benchmark harness
```

Keep the direction acyclic: storage must not depend on query or server.

## Building and testing

```bash
source scripts/env.sh                  # always: keeps caches/temp inside the repo
cargo build --workspace
cargo test --workspace                 # ~2–3 min after the first build
cargo test -p vraxelith-storage --test crash # fault injection only
cargo test -p vraxelith-server --test kill9 -- --nocapture
cargo clippy --workspace --all-targets
cargo fmt --all
```

`VRAXELITH_KEEP=1` keeps the kill -9 test's data directory for inspection.

## Invariants to preserve (read before changing storage code)

1. **Ack ⇒ durable per policy.** `Engine::ingest` returns only after the WAL
   commit for its sequence number.
2. **Visibility = durability.** Snapshots include memtable entries only with
   `seq <= wal.committed_seq()`.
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
   `CONVERTER_VERSION` and keeping old behaviour for replay.

## Adding things

* **A column**: add it to `schema.rs`, populate it in `convert.rs` for every
  row (builders must stay aligned), bump `CONVERTER_VERSION` if replayed rows
  change, and handle old segments without the column (DataFusion schema
  adaptation; add a test with an old-format file).
* **A failpoint**: `crate::failpoint!("name")` in a function returning
  `Result`; tests enable it with `fail::cfg("name", "return")` inside a
  `FailScenario` in a dedicated test binary.
* **An index**: build it at segment write (`write_segment`), record its path
  and checksum in `SegmentMeta`, include it in orphan cleanup, `verify`,
  `backup`, and retention, and consult it in `TelemetryTable::scan` only as a
  pruning step that can never drop matching data.
* **An HTTP endpoint**: authorize first with the narrowest role, emit an
  `audit!` event for state-changing or data-reading operations.

## Formats and versions

| Structure | Version marker | Location |
|---|---|---|
| WAL segment | magic `VRXWAL\0\x01` + `FORMAT_VERSION` | `vraxelith-wal/src/format.rs` |
| WAL payload | `PAYLOAD_VERSION`, `CONVERTER_VERSION` | `vraxelith-storage/src/payload.rs` |
| Manifest | envelope magic + `format_version` | `vraxelith-storage/src/manifest.rs` |
| Segment | Parquet + `created_by = vraxelith <ver>` + embedded Arrow schema | `segment.rs` |
| Trace filter | magic `VRXTFLT1` | `segment.rs` |

Readers must reject versions newer than they understand.
