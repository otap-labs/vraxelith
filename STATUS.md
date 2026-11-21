# Status

_Last updated: 2026-11-15._ Checkpoint for continuing work in a new session.

## Where things stand

Milestones as in `PLAN.md` (reordered after the 2026-11-14 external
review):

| Milestone | State | Notes |
|---|---|---|
| 0-2 Research, requirements, vertical slice | Complete | |
| 3A Storage correctness | In progress | Done: crash safety, recovery, compaction, retention, WAL synced watermark with conservative recovery (R-02, step 1). Partial: schema versions (version contract + reader rule; no migrations, step 4). Partial: disk-full/EIO (ENOSPC and EIO at WAL write, segment write and manifest publication tested; in-process flush retry untested, step 2). Open: fuzzing |
| 3B OTel correctness | In progress | Done: conformance fixtures, typed values, scope/resource/schema_url, series identity, no-recorded-value, HTTP error bodies (steps 5-9, 11). Open: metrics correctness semantics (step 10) |
| 4 Resource safety and performance | Started | Time pruning, trace filters, Parquet pushdown, per-component limits; no global budget |
| 5 Signal usability | Not started | SQL and trace-by-id only |
| 6 Operational release | Partial | TLS, API keys, tenancy, audit log, metrics, backup, verify; no soak, power-loss, runbooks |
| 7 Competitive validation | Not started | In-process harness and internal results only |
| 8+ Expansion | Not started | |

- `PLAN.md` is the authoritative priority order; evidence per capability
  is in `PRODUCTION_READINESS.md`; exact OTLP field coverage is in
  `docs/design/otlp-preservation.md`.
- **Not production-ready.** Open release gates are listed in
  `PRODUCTION_READINESS.md`.

## Verified in this checkpoint

| Check | Result |
|---|---|
| `cargo test --workspace --all-features` | 88 tests pass |
| `cargo clippy --workspace --all-targets` | Clean |
| Benchmarks | Three in-process runs recorded in `BENCHMARKS.md` / `bench-results/` |

The tests include:

- property tests (including WAL truncation and bit flips against the synced
  watermark),
- fault injection at 11 points, plus the `wal-watermark-sync` failpoint,
- OTLP fidelity fixtures through flush, compaction and recovery
  (`vraxelith-storage/tests/fidelity.rs`),
- schema-version reader-rule tests,
- `google.rpc.Status` bodies for every OTLP/HTTP error,
- a reference-model test across 6 crash/restart cycles,
- a `kill -9` test of the real binary that passed 4 separate runs.

## Bugs found and fixed by testing and review

The third review round found two remaining cases, in bugs 4 and 5 below;
both are fixed.

1. **Relative `data_dir` broke queries on flushed segments** (object store
   needs absolute paths).
   - Fix: canonicalize at open.
   - Regression test: `relative_data_dir_is_queryable`.
   - Found by the benchmark harness.
2. **Failpoint tests leaked into parallel tests.**
   - Fix: isolated into their own test binaries.
3. **Converted batches pinned ~40x their size in memtables.**
   - Arrow builders pre-allocate ~1024 slots and the batches kept those
     buffers: a 10-row OTLP request pinned ~100-340 KB for ~4-5 KB of data.
   - Fix: the converter calls `shrink_to_fit` on every column; accounted
     memory per 10-row request dropped from 175-336 KB to 9-15 KB.
   - Found because the new 3B columns pushed
     `concurrent_ingest_and_snapshots_are_consistent` over its memtable
     budget. Relates to R-28 (not resolved by this).
4. **Watermark fallback could truncate acknowledged data** (R-02).
   - If the newest `SYNCED` slot was invalid, recovery fell back to the
     older slot and truncated an invalid tail. Reproduced: ack 2 records,
     damage the newest slot and the 2nd record -> startup succeeded, 1
     record kept, 30 bytes truncated.
   - The third review found a remaining case: ack 2 records, damage the
     newest slot, truncate the WAL exactly after record one (a record
     boundary) -> the log after the older slot looked valid, so startup
     succeeded and record two was lost.
   - Final fix: any damaged written watermark slot (one or both) fails
     startup with corruption; no damaged slot is ever accepted. Slots are
     44 bytes in one sector-aligned 4 KiB block, so with atomic sector writes
     a damaged slot means corruption. WAL segment format version 2 marks a
     watermark-aware build: a missing or never-written `SYNCED` next to a
     format-2 segment with data is corruption; only all-format-1 WALs fall
     back to tail truncation.
   - Regression tests: `damaged_newest_watermark_slot_and_damaged_tail_is_an_error`,
     `damaged_watermark_slot_is_refused_even_when_the_log_looks_intact`,
     `damaged_watermark_slot_and_truncation_at_a_record_boundary_is_an_error`,
     `lost_watermark_file_in_a_current_wal_is_an_error`,
     `legacy_wal_without_watermark_falls_back_to_tail_truncation`;
     unit test `any_damaged_slot_is_corruption`.
   - Found by the second review; the remaining case by the third review.
5. **Converter-v1 WAL replay could resurrect rejected records** (R-03).
   - Replaying converter-v1 WAL requests with converter v2 could accept
     records v1 rejected (e.g. a no-recorded-value point), changing the
     acknowledged dataset.
   - The third review found a remaining case: `Engine::open` ran the
     mutating `Wal::open` (new format-2 segment, watermark update) before
     the converter check, so a refused start changed the WAL and the old
     build could no longer read it.
   - Final fix: older converter versions are refused with
     `IncompatibleSchema` by a read-only startup preflight (load `MANIFEST`,
     check the table schema version, `check_wal_replayable`) that runs
     before recovery mutates anything. A refused start leaves every file
     name and byte of the data directory unchanged (lock file aside), so the
     previous build can still open it. The in-place schema upgrade is still
     persisted only after every WAL payload decoded.
   - Regression tests: `wal_written_by_an_older_converter_is_refused_not_reinterpreted`
     (asserts the file tree is byte-identical after the refused start),
     `converter_versions_on_replay`,
     `empty_data_directory_with_old_schema_version_is_upgraded`.
   - Found by the second review; the remaining case by the third review.

## Most important next steps

In `PLAN.md` order:

1. **3A, PLAN step 2:** disk-full / EIO tests. Done, in
   `crates/vraxelith-storage/tests/crash.rs`:
   - ENOSPC and EIO at WAL write (`enospc_during_wal_write_...`,
     `eio_during_wal_write_...`), each before any byte and after a short
     write;
   - ENOSPC and EIO part-way through a segment's temporary Parquet file
     (`io_errors_during_segment_write_...`);
   - ENOSPC and EIO at manifest publication, before the rename
     (`io_errors_before_manifest_rename_...`) and at the directory fsync
     after it (`io_errors_after_manifest_rename_...`, including two
     constructed power-loss states).

   Open: an in-process flush retry after a segment-write error.
2. **3A, PLAN step 3:** fuzzing of the WAL reader, manifest loader,
   trace-filter loader and OTLP decode.
3. **3A, PLAN step 4 (rest):** migrations, migration fixtures and rollback
   tests for schema versions (R-30).
4. **3B, PLAN step 10:** metrics correctness semantics (R-08): counter
   resets, gaps, overlapping writers, duplicate timestamps, out-of-order
   points, staleness, histogram aggregation, mixed temporalities.
5. **4, PLAN step 12 first:** attribute and reduce the post-3B ingest
   regression (R-33: 7-52% lower in-process throughput).
6. **4, PLAN steps 12-21:** benchmark methodology, global memory budget,
   then flush parallelization (bottleneck above ~250k records/s;
   BENCHMARKS.md) and trace-by-id scaling at 10^3-10^4 segments (ADR-0004
   revisit).
7. Make the repository public once ready (licence: Apache-2.0).

## How to resume

```bash
cd vraxelith && source scripts/env.sh   # repo-local CARGO_HOME, TMPDIR
cargo test --workspace
```

- All build artifacts, caches, and temp files stay inside the repository
  (`target/`, `.cargo-home/`, `.tmp/`, git-ignored).
- Git is local only (no remote configured).
