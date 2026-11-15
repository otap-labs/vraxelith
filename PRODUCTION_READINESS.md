# Production Readiness Assessment

**Verdict: NOT production-ready.** The single-node engine is implemented and
tested for its core durability and isolation guarantees, but several release
gates are open (power-loss validation on real hardware, soak testing, fuzzing,
disk-full handling, per-tenant quotas, competitive benchmarks).

Evidence levels: **Implemented** (code exists) → **Tested** (automated test
exercises it) → **Benchmark-validated** (measured against a stated target) →
**Production-validated** (observed in real deployments). Nothing is
production-validated.

## Capability matrix

| Capability | Implemented | Tested | Benchmarked | Evidence |
|---|---|---|---|---|
| OTLP/gRPC ingest (logs, traces, metrics; gzip/zstd) | ✅ | ✅ | ✅ in-process only | `vraxelith-server/tests/server.rs`, `BENCHMARKS.md` |
| OTLP/HTTP protobuf ingest | ✅ | ✅ | ❌ | `server.rs` (gzip, 415, bad protobuf) |
| OTLP/HTTP JSON | ❌ | — | — | RISKS R-16 |
| Partial success for invalid records | ✅ | ✅ | — | `server.rs`, `vraxelith-model/tests/convert.rs` |
| Durable ack (fsync + group commit) | ✅ | ✅ (process crash) | ✅ latency | `vraxelith-wal/tests`, `kill9.rs`; power loss **unverified** (R-01) |
| Torn-write detection and truncation | ✅ | ✅ property tests | — | `arbitrary_truncation_recovers_a_prefix`, `bit_flip_in_tail_segment...` |
| fsync failure handling (poison, read-only) | ✅ | ✅ fault injection | — | `failpoints.rs`, `crash.rs` |
| Crash during flush / compaction / manifest publication | ✅ | ✅ 8 injection points | — | `vraxelith-storage/tests/crash.rs` |
| SIGKILL under concurrent load | ✅ | ✅ 5 kills/run, repeated 4 runs | — | `vraxelith-server/tests/kill9.rs` |
| Deterministic recovery, no duplicates | ✅ | ✅ reference model, 6 restart cycles | — | `engine.rs` `reference_model_across...` |
| Concurrent reads and writes | ✅ | ✅ | ✅ | `concurrent_ingest_and_snapshots_are_consistent`, query tests during compaction |
| Bounded memory (memtables, WAL queue, queries, requests) | ✅ | ✅ (memtable backpressure, query limits) | Partial (peak RSS reported) | R-06, R-09 residual |
| Retention + safe reclamation with live readers | ✅ | ✅ | ❌ cost not measured | `retention_drops_expired_segments_and_files` |
| Compaction (size-tiered) | ✅ | ✅ | ✅ time and bytes | `BENCHMARKS.md` |
| SQL query, time pruning, trace-id pruning, Parquet pushdown | ✅ | ✅ | ✅ latency | `vraxelith-query/tests/query.rs`, `BENCHMARKS.md` |
| Query timeout, memory limit, concurrency limit, result cap, cancellation | ✅ | ✅ (API level) | ❌ CPU after cancel (R-20) | `query.rs` |
| TLS (gRPC + HTTP) | ✅ | ✅ | ❌ | `tls_serves_grpc_and_http` |
| API-key auth, roles, tenant binding | ✅ | ✅ | — | `auth.rs` tests, `server.rs` |
| Cross-tenant isolation via all APIs | ✅ | ✅ | — | `tenants_cannot_see_each_other`, `server.rs` |
| Read-only SQL (no DDL/DML/COPY/file access) | ✅ | ✅ | — | `ddl_dml_and_file_access_are_rejected` |
| Audit logging | ✅ | ❌ (not asserted) | — | `audit!` macro |
| Per-tenant quotas / fairness | ❌ | — | — | R-10 |
| Encryption at rest | ❌ | — | — | R-11 (delegate to volume encryption) |
| Operational metrics (Prometheus text) | ✅ | ✅ | — | `server.rs` |
| Structured logging (JSON) | ✅ | ❌ | — | `init_logging` |
| Graceful shutdown (SIGTERM → drain → flush) | ✅ | ✅ | — | `kill9.rs` final SIGTERM, restart replays 0 records |
| Config validation | ✅ | ✅ | — | `config.rs` tests |
| Backup / restore | ✅ | ✅ | ❌ | `backup_is_a_consistent_openable_copy`, `server.rs` |
| Integrity checks (online/offline) | ✅ | ✅ | — | `corrupt_segment_is_detected_by_verify` |
| Versioned formats | ✅ | Partial (version rejection tested for WAL) | — | WAL/manifest/payload/filter headers |
| Upgrade/migration procedure | Documented | ❌ (only one version exists) | — | `docs/operations.md` |
| Data-directory exclusivity | ✅ | ✅ | — | `data_directory_is_exclusively_locked` |
| Docker packaging | ✅ | ❌ image not built in CI | — | `Dockerfile`, `deploy/` |
| Disk-full handling | Partial (generic I/O error path) | ❌ | — | PLAN step 2 |
| Fuzzing | ❌ | — | — | PLAN step 4 |
| Soak testing | ❌ | — | — | PLAN step 3 |
| Distributed operation | ❌ | — | — | Phase 8 |

## Release gates for "single-node production-ready"

1. ☐ Power-loss / OS-crash durability verified on bare metal or LazyFS (R-01).
2. ☐ R-02 fixed (synced-offset tracking in WAL).
3. ☐ Disk-full tests pass.
4. ☐ 24 h soak with periodic SIGKILL: no loss, bounded RSS and file count.
5. ☐ Fuzzing of all on-disk decoders and OTLP decode for ≥ 1 CPU-day, no crashes.
6. ☐ Per-tenant ingest limits (R-10).
7. ☐ Benchmarks against at least two competitors with matched durability.
8. ☐ Upgrade test across two released versions.
9. ☐ Security review (auth, input limits, path handling) by a second party.
10. ☑ Licence decided: Apache-2.0 (R-18).
