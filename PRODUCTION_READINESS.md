# Production Readiness Assessment

> **Verdict: NOT production-ready.**

The single-node engine is implemented and tested for its core durability and
isolation guarantees, but several release gates are open:

- WAL synced-region corruption reporting (R-02),
- disk-full handling,
- fuzzing,
- explicit schema versions with upgrade/rollback tests,
- OTLP preservation conformance fixtures,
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
| OTLP field preservation | Partial | Partial (conversion only) | - | - | See note 1 |
| OTLP/HTTP error bodies as `google.rpc.Status` (spec MUST) | No | - | - | - | R-29, PLAN step 11 |
| OTLP/HTTP JSON (optional) | No | - | - | - | R-16, PLAN step 32 |
| Partial success for invalid records | Yes | Yes | - | - | `server.rs`, `vraxelith-model/tests/convert.rs` |

1. What is stored per OTLP field (preserved, transformed, rejected,
   omitted): [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).
   No conformance fixtures through flush, compaction and recovery yet
   (PLAN step 5).

### Durability and recovery

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| Durable ack (fsync + group commit) | Yes | Yes (process crash) | Yes (latency) | No | See note 1 |
| Torn-write detection and truncation | Yes | Yes (property tests) | - | - | See note 2 |
| Corruption in synced WAL region reported | No | - | - | - | R-02, PLAN step 1 |
| fsync failure handling (poison, read-only) | Yes | Yes (fault injection) | - | - | `failpoints.rs`, `crash.rs` |
| Crash during flush / compaction / manifest publication | Yes | Yes (8 injection points) | - | - | `vraxelith-storage/tests/crash.rs` |
| SIGKILL under concurrent load | Yes | Yes (5 kills/run, repeated 4 runs) | - | - | `vraxelith-server/tests/kill9.rs` |
| Deterministic recovery, no duplicates | Yes | Yes (reference model, 6 restart cycles) | - | - | `engine.rs` `reference_model_across...` |
| Data-directory exclusivity | Yes | Yes | - | - | `data_directory_is_exclusively_locked` |

1. `vraxelith-wal/tests`, `kill9.rs`; power loss **unverified** (R-01).
   With `wal_sync = "interval"`, queries can see acknowledged but not yet
   fsynced records (R-32).
2. `arbitrary_truncation_recovers_a_prefix`, `bit_flip_in_tail_segment...`.

### Storage and resources

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| Concurrent reads and writes | Yes | Yes | Yes (concurrent ingest) | No | See note 3 |
| Bounded memory per component (memtables, WAL queue, queries, requests) | Yes | Yes (note 4) | Partial (peak RSS reported) | No | R-06, R-09 residual |
| Process-wide memory budget | No | - | - | - | R-28, PLAN step 13 |
| Retention + safe reclamation with live readers | Yes | Yes | No (cost not measured) | - | `retention_drops_expired_segments_and_files` |
| Compaction (size-tiered) | Yes | Yes | Yes (time and bytes) | - | `BENCHMARKS.md` |

3. `concurrent_ingest_and_snapshots_are_consistent`, query tests during
   compaction. Queries during peak ingest are not benchmarked yet.
4. Memtable backpressure, query limits.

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
| Graceful shutdown (SIGTERM -> drain -> flush) | Yes | Yes | - | - | See note 5 |
| Config validation | Yes | Yes | - | - | `config.rs` tests |
| Backup / restore | Yes | Yes | No | - | `backup_is_a_consistent_openable_copy`, `server.rs` |
| Integrity checks (online/offline) | Yes | Yes | - | - | `corrupt_segment_is_detected_by_verify` |
| Versioned file headers | Yes | Partial (note 6) | - | - | WAL/manifest/payload/filter headers |
| Explicit schema version + reader rules | No | - | - | - | R-30, PLAN step 4 |
| Upgrade/migration procedure | Documented | No (only one version exists) | - | - | `docs/operations.md` |
| Runbooks with acceptance criteria | No | - | - | - | PLAN step 28 |
| Docker packaging | Yes | No (image not built in CI) | - | - | `Dockerfile`, `deploy/` |

5. `kill9.rs` final SIGTERM, restart replays 0 records.
6. Version rejection tested for WAL. Parquet `created_by` is a producer
   string, not a compatibility contract.

### Not yet done

| Capability | Implemented | Tested | Engine bench | Transport bench | Evidence |
|---|---|---|---|---|---|
| Disk-full handling | Partial (generic I/O error path) | No | - | - | PLAN step 2 |
| Fuzzing | No | - | - | - | PLAN step 3 |
| OTLP conformance fixtures | No | - | - | - | PLAN step 5 |
| Soak testing | No | - | - | - | PLAN step 26 |
| Distributed operation | No | - | - | - | Milestone 8+, PLAN step 31 |

## Release gates for "single-node production-ready"

Grouped by the `PLAN.md` milestone that closes them.

### Milestone 3A: storage correctness

- [ ] **Gate 1:** WAL synced-region corruption is reported, not truncated
  (R-02): an acknowledged record corrupted in the active WAL makes recovery
  fail explicitly.
- [ ] **Gate 2:** Disk-full tests pass.
- [ ] **Gate 3:** Fuzzing of all on-disk decoders and OTLP decode for >= 1
  CPU-day, no crashes.
- [ ] **Gate 4:** Explicit schema version with reader rules; upgrade and
  rollback tests pass on migration fixtures (R-30).

### Milestone 3B: OTel correctness

- [ ] **Gate 5:** OTLP preservation conformance fixtures (all signals and
  point types) survive flush, compaction and recovery, matching
  [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).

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
