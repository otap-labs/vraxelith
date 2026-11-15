# Production Readiness Assessment

> **Verdict: NOT production-ready.**

The single-node engine is implemented and tested for its core durability and
isolation guarantees, but several release gates are open:

- power-loss validation on real hardware,
- soak testing,
- fuzzing,
- disk-full handling,
- per-tenant quotas,
- competitive benchmarks.

## Contents

- [Evidence levels](#evidence-levels)
- [Capability matrix](#capability-matrix)
- [Release gates for "single-node production-ready"](#release-gates-for-single-node-production-ready)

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

### Ingest

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| OTLP/gRPC ingest (logs, traces, metrics; gzip/zstd) | Yes | Yes | Yes (in-process only) | `vraxelith-server/tests/server.rs`, `BENCHMARKS.md` |
| OTLP/HTTP protobuf ingest | Yes | Yes | No | `server.rs` (gzip, 415, bad protobuf) |
| OTLP/HTTP JSON | No | - | - | RISKS R-16 |
| Partial success for invalid records | Yes | Yes | - | `server.rs`, `vraxelith-model/tests/convert.rs` |

### Durability and recovery

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| Durable ack (fsync + group commit) | Yes | Yes (process crash) | Yes (latency) | See note 1 |
| Torn-write detection and truncation | Yes | Yes (property tests) | - | See note 2 |
| fsync failure handling (poison, read-only) | Yes | Yes (fault injection) | - | `failpoints.rs`, `crash.rs` |
| Crash during flush / compaction / manifest publication | Yes | Yes (8 injection points) | - | `vraxelith-storage/tests/crash.rs` |
| SIGKILL under concurrent load | Yes | Yes (5 kills/run, repeated 4 runs) | - | `vraxelith-server/tests/kill9.rs` |
| Deterministic recovery, no duplicates | Yes | Yes (reference model, 6 restart cycles) | - | `engine.rs` `reference_model_across...` |
| Data-directory exclusivity | Yes | Yes | - | `data_directory_is_exclusively_locked` |

1. `vraxelith-wal/tests`, `kill9.rs`; power loss **unverified** (R-01).
2. `arbitrary_truncation_recovers_a_prefix`, `bit_flip_in_tail_segment...`.

### Storage and resources

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| Concurrent reads and writes | Yes | Yes | Yes | See note 3 |
| Bounded memory (memtables, WAL queue, queries, requests) | Yes | Yes (note 4) | Partial (peak RSS reported) | R-06, R-09 residual |
| Retention + safe reclamation with live readers | Yes | Yes | No (cost not measured) | `retention_drops_expired_segments_and_files` |
| Compaction (size-tiered) | Yes | Yes | Yes (time and bytes) | `BENCHMARKS.md` |

3. `concurrent_ingest_and_snapshots_are_consistent`, query tests during
   compaction.
4. Memtable backpressure, query limits.

### Query

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| SQL query, time pruning, trace-id pruning, Parquet pushdown | Yes | Yes | Yes (latency) | `vraxelith-query/tests/query.rs`, `BENCHMARKS.md` |
| Query timeout, memory limit, concurrency limit, result cap, cancellation | Yes | Yes (API level) | No (CPU after cancel, R-20) | `query.rs` |
| Read-only SQL (no DDL/DML/COPY/file access) | Yes | Yes | - | `ddl_dml_and_file_access_are_rejected` |

### Security and tenancy

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| TLS (gRPC + HTTP) | Yes | Yes | No | `tls_serves_grpc_and_http` |
| API-key auth, roles, tenant binding | Yes | Yes | - | `auth.rs` tests, `server.rs` |
| Cross-tenant isolation via all APIs | Yes | Yes | - | `tenants_cannot_see_each_other`, `server.rs` |
| Audit logging | Yes | No (not asserted) | - | `audit!` macro |
| Per-tenant quotas / fairness | No | - | - | R-10 |
| Encryption at rest | No | - | - | R-11 (delegate to volume encryption) |

### Operations

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| Operational metrics (Prometheus text) | Yes | Yes | - | `server.rs` |
| Structured logging (JSON) | Yes | No | - | `init_logging` |
| Graceful shutdown (SIGTERM -> drain -> flush) | Yes | Yes | - | See note 5 |
| Config validation | Yes | Yes | - | `config.rs` tests |
| Backup / restore | Yes | Yes | No | `backup_is_a_consistent_openable_copy`, `server.rs` |
| Integrity checks (online/offline) | Yes | Yes | - | `corrupt_segment_is_detected_by_verify` |
| Versioned formats | Yes | Partial (note 6) | - | WAL/manifest/payload/filter headers |
| Upgrade/migration procedure | Documented | No (only one version exists) | - | `docs/operations.md` |
| Docker packaging | Yes | No (image not built in CI) | - | `Dockerfile`, `deploy/` |

5. `kill9.rs` final SIGTERM, restart replays 0 records.
6. Version rejection tested for WAL.

### Not yet done

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| Disk-full handling | Partial (generic I/O error path) | No | - | PLAN step 2 |
| Fuzzing | No | - | - | PLAN step 4 |
| Soak testing | No | - | - | PLAN step 3 |
| Distributed operation | No | - | - | Phase 8 |

## Release gates for "single-node production-ready"

- [ ] **Gate 1:** Power-loss / OS-crash durability verified on bare metal or
  LazyFS (R-01).
- [ ] **Gate 2:** R-02 fixed (synced-offset tracking in WAL).
- [ ] **Gate 3:** Disk-full tests pass.
- [ ] **Gate 4:** 24 h soak with periodic SIGKILL: no loss, bounded RSS and
  file count.
- [ ] **Gate 5:** Fuzzing of all on-disk decoders and OTLP decode for >= 1
  CPU-day, no crashes.
- [ ] **Gate 6:** Per-tenant ingest limits (R-10).
- [ ] **Gate 7:** Benchmarks against at least two competitors with matched
  durability.
- [ ] **Gate 8:** Upgrade test across two released versions.
- [ ] **Gate 9:** Security review (auth, input limits, path handling) by a
  second party.
- [x] **Gate 10:** Licence decided: Apache-2.0 (R-18).
