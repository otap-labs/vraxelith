# Development Plan

Phases follow the mission brief. A phase is complete only when its code
compiles, its tests pass, invariants are verified, docs are updated, risks
are recorded, and work is committed. Status as of 2026-11-14.

| Phase | Scope | Status |
|---|---|---|
| 0 | Research and source verification | **Done** — `docs/research/*` (4 documents, ~380 verified references) |
| 1 | Requirements, workloads, architecture selection | **Done** — `docs/requirements.md`, `docs/architecture-evaluation.md`, ADR-0001…0007 |
| 2 | Vertical slice: OTLP ingest → WAL → memtable → segments → query, restart-safe | **Done** |
| 3 | Reliable single-node storage engine | **Mostly done** — see below |
| 4 | Indexing, compression, query optimization | **Started** — time pruning, trace filters, Parquet pushdown; measurement in progress |
| 5 | Metrics/logs/traces completeness | **Partial** — all OTLP data types stored; gaps listed below |
| 6 | Security, operations, fault tolerance | **Partial** — TLS, API keys, tenancy, audit log, metrics, backup, verify |
| 7 | Benchmarking and competitive evaluation | **Started** — harness + first internal results; no competitor runs yet |
| 8 | Distributed architecture | Not started |
| 9 | Commercialization readiness | Not started (licence decision pending owner) |

## Next steps, in priority order

### Phase 3 completion (correctness first)
1. R-02: persist the WAL synced offset so corruption inside synced data is
   reported, not truncated.
2. Disk-full test (ENOSPC injected at WAL write, segment write, manifest
   write) — expected: engine read-only / flush retried, no loss.
3. Long-running soak test (hours) with periodic kill -9, retention, and
   compaction; track RSS and file counts over time.
4. Fuzz the WAL reader, manifest loader, trace-filter loader, and OTLP
   decode paths (`cargo fuzz`).
5. Delta manifest (R-13) once segment counts justify it.

### Phase 4
6. Benchmark trace-by-id at 10^3–10^4 segments; decide on global trace-id
   index (ADR-0004 revisit).
7. Bounded trace-filter cache (R-09).
8. Encoding study per column (dictionary vs plain, delta for timestamps,
   zstd levels) on real public datasets (R-12).
9. Optional attribute bloom/inverted index for high-cardinality needles (P4).

### Phase 5
10. OTLP/HTTP JSON; `google.rpc.Status` error bodies; invalid-UTF-8 handling.
11. Metric temporality helpers (R-08); typed attributes (R-07).
12. Out-of-window timestamp policy (R-14).

### Phase 6
13. Per-tenant quotas and memory accounting (R-10).
14. Power-loss testing on bare metal / LazyFS (R-01).
15. Move conversion off async workers (R-05); query CPU/memory accounting (R-06, R-20).

### Phase 7
16. Comparative benchmarks vs ClickHouse (OTel exporter schema),
    GreptimeDB, VictoriaLogs/Traces, Loki, Prometheus/VictoriaMetrics with
    matched durability settings (documented per system).

### Phase 8
17. Object-storage segment tier with conditional-write manifest CAS; then
    replication / sharding design with its own ADRs and fault-injection
    acceptance tests.
