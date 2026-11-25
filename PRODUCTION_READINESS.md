# Production Readiness Assessment

> **Verdict: NOT production-ready.**

The single-node engine is implemented and tested for its core durability and
isolation guarantees, but several release gates are open:

- bounded RSS under mixed load, and per-tenant limits,
- soak testing,
- power-loss validation on real hardware.

Competitor benchmarks are product evidence, not a release gate (see
[Product evidence](#product-evidence-not-a-release-gate)). The order of the
remaining work is in `PLAN.md`.

## Contents

- [Evidence levels](#evidence-levels)
- [Capability matrix](#capability-matrix)
- [Release gates for "single-node production-ready"](#release-gates-for-single-node-production-ready)
- [Product evidence (not a release gate)](#product-evidence-not-a-release-gate)

## Evidence levels

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    impl["Implemented"] --> tested["Tested"]
    tested --> bench["Benchmark-validated"]
    bench --> prod["Production-validated"]
```

| Level | Meaning |
|---|---|
| **Implemented** | Code exists |
| **Tested** | Automated test exercises it |
| **Benchmark-validated** | Measured against a stated target |
| **Production-validated** | Observed in real deployments |

Nothing is production-validated.

## Capability matrix

Cell values: **Yes**, **No**, **Partial**, **Documented**, or `-` (not
applicable). "note N" refers to the numbered notes under each table.

Benchmarks are split in two columns:

| Column | Meaning |
|---|---|
| **Engine bench** | In-process harness (`vraxelith-bench` calls `Engine::ingest` / `QueryEngine::sql`); no network, gRPC/HTTP decoding or auth |
| **Transport bench** | End-to-end through OTLP gRPC/HTTP and the HTTP query API; not measured yet (PLAN step 12) |

### Ingest

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| OTLP/gRPC ingest (logs, traces, metrics; gzip/zstd) | Yes | Yes | Yes | No | `vraxelith-server/tests/server.rs`, `BENCHMARKS.md` |
| OTLP/HTTP protobuf ingest | Yes | Yes | No | No | `server.rs` (gzip, 415, bad protobuf) |
| OTLP field preservation | Yes (except `Resource.entity_refs`) | Yes (conversion; storage round trip, note 2) | - | - | See note 1 |
| OTLP/HTTP error bodies as `google.rpc.Status` (spec MUST) | Yes | Yes | - | - | `otlp_http_errors_are_google_rpc_status` (R-29) |
| OTLP/HTTP JSON (optional) | No (415 with `google.rpc.Status` body) | - | - | - | R-16, PLAN step 32 |
| Partial success for invalid records | Yes | Yes | - | - | `server.rs`, `vraxelith-model/tests/convert.rs` |

1. What is stored per OTLP field (preserved, transformed, rejected,
   omitted): [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).
   Conversion tests: `logs_preserve_types_body_and_resource_scope`,
   `spans_preserve_types_and_resource_scope`,
   `metrics_preserve_types_metadata_and_resource_scope`,
   `series_id_covers_every_identifying_property`,
   `no_recorded_value_points_are_stored_not_rejected`.
2. `typed_and_complete_rows_survive_flush_compaction_and_recovery`
   (`vraxelith-storage/tests/fidelity.rs`): logs, spans (events and links),
   and all five metric point types - gauge, sum, histogram, exponential
   histogram and summary - with exemplars and no-recorded-value (staleness)
   markers read back identical from memtable, after flush, compaction, WAL
   replay and reopen.

### Durability and recovery

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| Durable ack (fsync + group commit) | Yes | Yes (process crash) | Yes (latency) | No | See note 1 |
| Torn-write detection and truncation | Yes | Yes (property tests) | - | - | See note 2 |
| Corruption in synced WAL region reported | Yes (synced watermark) | Yes (property + acceptance tests) | No (note 3) | - | See note 3 |
| Damaged or lost watermark refused, not truncated | Yes | Yes | - | - | See note 4 |
| Older-converter WAL refused on replay | Yes (`IncompatibleSchema`) | Yes | - | - | See note 5 |
| Missing `MANIFEST` in an existing database refused, files kept | Yes (`Corruption`) | Yes | - | - | See note 6 |
| Missing required WAL segment refused, files kept (start of the log recorded in `SYNCED`) | Yes (`Corruption`) | Yes (incl. reclamation crash points) | - | - | See note 6; a prefix lost before the first start after upgrading is not detected (RISKS R-37) |
| Lost `wal/` directory refused (manifest `wal_required`, format 2); backups restore without a WAL | Yes (`Corruption`) | Yes (incl. interrupted publication, v1 adoption, old-build compatibility) | - | - | See note 6; a `wal/` lost before the first start after upgrading is not detected (RISKS R-37) |
| fsync failure handling (poison, read-only) | Yes | Yes (fault injection) | - | - | `failpoints.rs`, `crash.rs` |
| Crash during flush / compaction / manifest publication | Yes | Yes (8 injection points) | - | - | `vraxelith-storage/tests/crash.rs` |
| Disk-full and I/O errors (ENOSPC, EIO) | Yes (same path as other I/O errors) | Yes: WAL write, segment write (restart and same-process retry), manifest publication (both sides of the rename); injected faults (Gate 2) | - | - | PLAN step 2; `vraxelith-storage/tests/crash.rs` |
| SIGKILL under concurrent load | Yes | Yes (5 kills/run, repeated 4 runs) | - | - | `vraxelith-server/tests/kill9.rs` |
| Deterministic recovery, no duplicates | Yes | Yes (reference model, 6 restart cycles) | - | - | `engine.rs` `reference_model_across...` |
| Data-directory exclusivity | Yes | Yes | - | - | `data_directory_is_exclusively_locked` |

1. `vraxelith-wal/tests`, `kill9.rs`; power loss **unverified** (R-01).
   With `wal_sync = "interval"`, queries can see acknowledged but not yet
   fsynced records (R-32).
2. `truncation_is_recovered_above_the_watermark_and_reported_below`,
   `torn_tail_is_truncated_and_acked_records_survive`.
3. R-02 resolved: `corrupt_last_acknowledged_record_in_active_segment_is_an_error`,
   `bit_flip_in_acknowledged_records_is_reported`,
   `watermark_pointing_at_a_missing_segment_is_an_error`,
   `legacy_wal_without_watermark_falls_back_to_tail_truncation` (format-1
   WAL only), failpoint `wal-watermark-sync`. Cost: see BENCHMARKS.md,
   "Milestone 3B + WAL watermark" (not yet attributed; RISKS R-33).
4. Second and third review (R-02): `damaged_newest_watermark_slot_and_damaged_tail_is_an_error`,
   `damaged_watermark_slot_is_refused_even_when_the_log_looks_intact`,
   `damaged_watermark_slot_and_truncation_at_a_record_boundary_is_an_error`,
   `lost_watermark_file_in_a_current_wal_is_an_error`; unit tests
   `states_missing_never_written_and_exact`, `slots_alternate_and_newest_wins`,
   `any_damaged_slot_is_corruption`. Any damaged watermark slot refuses startup.
5. Second and third review (R-03): `wal_written_by_an_older_converter_is_refused_not_reinterpreted`
   (a refused start leaves the data directory byte-identical),
   `converter_versions_on_replay`,
   `empty_data_directory_with_old_schema_version_is_upgraded`.
6. R-37: `missing_manifest_with_flushed_segments_is_refused_and_preserved`
   (row flushed and its WAL record reclaimed; two refused opens leave the
   tree byte-identical), `missing_manifest_with_wal_data_is_refused_and_keeps_manifest_tmp`,
   `fresh_directory_with_lock_file_and_empty_dirs_initializes`. Missing WAL
   prefix: `missing_first_wal_segment_with_unflushed_records_is_refused`,
   `missing_needed_wal_segment_below_manifest_max_seq_is_refused`,
   `legitimately_reclaimed_wal_prefix_opens_with_every_row`,
   `wal_reclamation_faults_are_fatal_and_lose_nothing`; WAL crate tests for
   stale reclaims, rotation, v1 adoption and the empty start segment. Lost
   `wal/`: `lost_wal_directory_with_acknowledged_unflushed_rows_is_refused`,
   `restored_backup_without_wal_opens_with_every_row`,
   `interrupted_wal_required_publication_fails_the_open_and_recovers`,
   `version_1_manifest_is_adopted_on_first_open`.

### Storage and resources

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| Concurrent reads and writes | Yes | Yes | Yes (concurrent ingest) | No | See note 4 |
| Bounded memory per component (memtables, WAL queue, queries, requests) | Yes | Yes (note 5) | Partial (peak RSS reported) | No | R-06, R-09 residual |
| Process-wide memory budget | No | - | - | - | R-28, PLAN step 13 |
| Retention + safe reclamation with live readers | Yes | Yes | No (cost not measured) | - | `retention_drops_expired_segments_and_files` |
| Compaction (size-tiered) | Yes | Yes | Yes (time and bytes) | - | `BENCHMARKS.md` |

4. `concurrent_ingest_and_snapshots_are_consistent`, query tests during
   compaction. Queries during peak ingest are not benchmarked yet.
5. Memtable backpressure, query limits.

### Query

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| SQL query, time pruning, trace-id pruning, Parquet pushdown | Yes | Yes | Yes (latency) | No | `vraxelith-query/tests/query.rs`, `BENCHMARKS.md` |
| Consistent snapshot | Partial (per table scan, not per query) | Yes (per table) | - | - | R-31, PLAN step 22 |
| Query timeout, memory limit, concurrency limit, result cap, cancellation | Yes | Yes (API level) | No (CPU after cancel, R-20) | No | `query.rs` |
| Read-only SQL (no DDL/DML/COPY/file access) | Yes | Yes | - | - | `ddl_dml_and_file_access_are_rejected` |

### Security and tenancy

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| TLS (gRPC + HTTP) | Yes | Yes | - | No | `tls_serves_grpc_and_http` |
| API-key auth, roles, tenant binding | Yes | Yes | - | - | `auth.rs` tests, `server.rs` |
| Cross-tenant isolation via all APIs | Yes | Yes | - | - | `tenants_cannot_see_each_other`, `server.rs` |
| Audit logging | Yes | No (not asserted) | - | - | `audit!` macro |
| Per-tenant quotas / fairness | No | - | - | - | R-10, PLAN step 13 |
| Encryption at rest | No | - | - | - | R-11 (delegate to volume encryption) |

### Operations

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| Operational metrics (Prometheus text) | Yes | Yes | - | - | `server.rs` |
| Structured logging (JSON) | Yes | No | - | - | `init_logging` |
| Graceful shutdown (SIGTERM -> drain -> flush) | Yes | Yes | - | - | See note 6 |
| Config validation | Yes | Yes | - | - | `config.rs` tests |
| Backup / restore | Yes | Yes | No | - | `backup_is_a_consistent_openable_copy`, `server.rs` |
| Integrity checks (online/offline) | Yes | Yes | - | - | `corrupt_segment_is_detected_by_verify` |
| Versioned file headers | Yes | Partial (note 7) | - | - | WAL/manifest/payload/filter headers |
| Explicit schema version + reader rules | Yes (`SCHEMA_VERSION = 2`) | Yes (note 8) | - | - | R-30, PLAN step 4 |
| Upgrade/migration procedure | Documented; no migrations | No | - | - | `docs/operations.md` |
| Runbooks with acceptance criteria | No | - | - | - | PLAN step 28 |
| Docker packaging | Yes | No (image not built in CI) | - | - | `Dockerfile`, `deploy/` |

6. `kill9.rs` final SIGTERM, restart replays 0 records.
7. Version rejection tested for WAL. Parquet `created_by` is a producer
   string, not a compatibility contract; segments also carry
   `vraxelith.schema_version` metadata.
8. `data_directory_with_another_schema_version_is_refused` (older and
   newer), `empty_data_directory_with_old_schema_version_is_upgraded`.
   No migration fixtures or rollback tests.

### Not yet done

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| OTLP conformance fixtures for histogram, exp. histogram, summary through storage | No | - | - | - | Note 2 of [Ingest](#ingest) |
| Soak testing | No | - | - | - | PLAN step 26 |
| Distributed operation | No | - | - | - | Milestone 8+, PLAN step 31 |

## Release gates for "single-node production-ready"

Grouped by the `PLAN.md` milestone that closes them.

### Milestone 3A: storage correctness

- [x] **Gate 1:** WAL synced-region corruption is reported, not truncated
  (R-02): an acknowledged record corrupted in the active WAL makes recovery
  fail explicitly. Evidence:
  `corrupt_last_acknowledged_record_in_active_segment_is_an_error`,
  `bit_flip_in_acknowledged_records_is_reported`.
- [x] **Gate 2:** Disk-full tests pass. Evidence (`tests/crash.rs`):
  `enospc_during_wal_write_...`, `eio_during_wal_write_...`,
  `io_errors_during_segment_write_fail_the_flush_before_publication`,
  `io_errors_during_segment_write_are_retried_in_process`,
  `io_errors_before_manifest_rename_keep_the_previous_manifest`,
  `io_errors_after_manifest_rename_recover_from_either_manifest`. Faults are
  injected; real power loss is Gate 9.
- [x] **Gate 3:** Fuzzing of the WAL, manifest and trace-filter decoders and
  OTLP decode for >= 1 CPU-day, no crashes; Parquet segments are decoded
  only after a manifest CRC check.
  - Evidence: [`docs/fuzzing.md`](docs/fuzzing.md). Commit `b655ab7` ran
    89,460 CPU s (1.035 CPU-days) and 1.46 billion executions with no
    crashes.
  - Targets: WAL segment, watermark, recovery and payload; manifest; trace
    filter; OTLP logs, traces and metrics.
  - Findings were fixed with regression tests.
  - Parquet segments: these are covered by checking the manifest CRC
    before decoding (R-35, `tests/segment_checks.rs`), not by fuzzing.
    Queries cache the check per segment instance, so in-place damage after
    a query's check is caught by `verify` and compaction, not by later
    queries. The upstream decoder still fails on some malformed files with
    a valid CRC.
- [x] **Gate 4:** Explicit schema version with reader rules; upgrade and
  rollback tests pass on migration fixtures (R-30). Evidence:
  `data_directory_with_another_schema_version_is_refused`; fixtures written
  by `4f3fb7b` (schema 1) and `aa1cc07` (schema 2) checked in both
  directions by `scripts/compat.sh` and `crates/vraxelith-query/tests/compat.rs`
  ([`docs/compatibility.md`](docs/compatibility.md)). Fixtures come from
  commits (no releases yet); no migrations, by decision; upgrades across
  released versions are Gate 10.

### Milestone 3B: OTel correctness

- [x] **Gate 5:** OTLP preservation conformance fixtures (all signals and
  point types) survive flush, compaction and recovery, matching
  [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).
  Evidence: `crates/vraxelith-storage/tests/fidelity.rs`
  (`typed_and_complete_rows_survive_flush_compaction_and_recovery`): logs,
  spans with events and links, and gauge, sum, histogram, exponential
  histogram and summary points with exemplars and no-recorded-value
  markers read back column-for-column identical from memtables, after
  flush, after compaction, after WAL replay and after reopen.
- [x] **OTLP/HTTP error bodies (spec MUST; not a numbered gate):** errors carry a protobuf
  `google.rpc.Status` body (R-29). Evidence:
  `otlp_http_errors_are_google_rpc_status`.
- [x] **Metric query semantics (R-08, PLAN step 10; not a numbered gate):**
  expected answers and reference SQL for counter increase across resets,
  gaps, retries, arrival order, overlapping writers, mixed temporalities,
  gauge staleness and explicit-bucket histogram merges
  ([`docs/design/metrics-semantics.md`](docs/design/metrics-semantics.md)).
  Evidence: `crates/vraxelith-query/tests/metrics_semantics.rs` (10 tests
  through ingest, flush and SQL). Query functions are PLAN step 23.

### Milestone 4: resource safety

- [ ] **Gate 6:** Bounded RSS under concurrent ingest + queries +
  compaction + backup (R-28).
- [ ] **Gate 7:** Per-tenant ingest limits (R-10).

### Milestone 6: operational release

- [ ] **Gate 8:** 24 h soak with periodic SIGKILL: no loss, bounded RSS and
  file count.
- [ ] **Gate 9:** Power-loss / OS-crash durability verified on bare metal or
  LazyFS (R-01).
- [ ] **Gate 10:** Upgrade test across two released versions.
- [ ] **Gate 11:** Security review (auth, input limits, path handling) by a
  second party.
- [x] **Gate 12:** Licence decided: Apache-2.0 (R-18).

## Product evidence (not a release gate)

Shows how Vraxelith compares; it does not decide whether a release is
correct or operable.

- [ ] Benchmarks against at least two competitors with matched durability
  (PLAN step 30, milestone 7).
