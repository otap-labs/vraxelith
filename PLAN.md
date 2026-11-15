# Development Plan

Phases follow the mission brief. Status as of 2026-11-14.

A phase is complete only when:

- its code compiles,
- its tests pass,
- invariants are verified,
- docs are updated,
- risks are recorded,
- and work is committed.

## Phases

```mermaid
flowchart LR
    p0["0 Research<br/>Done"] --> p1["1 Requirements<br/>Done"]
    p1 --> p2["2 Vertical slice<br/>Done"]
    p2 --> p3["3 Storage engine<br/>Mostly done"]
    p3 --> p4["4 Indexing, compression<br/>Started"]
    p4 --> p5["5 Signal completeness<br/>Partial"]
    p5 --> p6["6 Security, operations<br/>Partial"]
    p6 --> p7["7 Benchmarking<br/>Started"]
    p7 --> p8["8 Distributed<br/>Not started"]
    p8 --> p9["9 Commercialization<br/>Not started"]
```

| Phase | Scope | Status | Notes |
|---|---|---|---|
| 0 | Research and source verification | **Done** | `docs/research/*` (4 documents, ~380 verified references) |
| 1 | Requirements, workloads, architecture selection | **Done** | `docs/requirements.md`, `docs/architecture-evaluation.md`, ADR-0001...0007 |
| 2 | Vertical slice: OTLP ingest -> WAL -> memtable -> segments -> query | **Done** | Restart-safe |
| 3 | Reliable single-node storage engine | **Mostly done** | See [Phase 3 completion](#phase-3-completion-correctness-first) |
| 4 | Indexing, compression, query optimization | **Started** | Time pruning, trace filters, Parquet pushdown; measurement in progress |
| 5 | Metrics/logs/traces completeness | **Partial** | All OTLP data types stored; gaps listed below |
| 6 | Security, operations, fault tolerance | **Partial** | TLS, API keys, tenancy, audit log, metrics, backup, verify |
| 7 | Benchmarking and competitive evaluation | **Started** | Harness + first internal results; no competitor runs yet |
| 8 | Distributed architecture | Not started | |
| 9 | Commercialization readiness | Not started | Licence decision pending owner |

## Next steps, in priority order

Steps are numbered globally (1-21); other docs refer to them as
"PLAN step N".

### Phase 3 completion (correctness first)

1. R-02: persist the WAL synced offset so corruption inside synced data is
   reported, not truncated.
2. Disk-full test (ENOSPC injected at WAL write, segment write, manifest
   write).
   - Expected: engine read-only / flush retried, no loss.
3. Long-running soak test (hours) with periodic kill -9, retention, and
   compaction.
   - Track RSS and file counts over time.
4. Fuzz (`cargo fuzz`) these paths:
   - WAL reader
   - manifest loader
   - trace-filter loader
   - OTLP decode
5. Delta manifest (R-13) once segment counts justify it.

### Phase 4

6. Benchmark trace-by-id at 10^3-10^4 segments; decide on global trace-id
   index (ADR-0004 revisit).
7. Bounded trace-filter cache (R-09).
8. Encoding study per column on real public datasets (R-12):
   - dictionary vs plain
   - delta for timestamps
   - zstd levels
9. Optional attribute bloom/inverted index for high-cardinality needles (P4).

### Phase 5

10. OTLP/HTTP JSON; `google.rpc.Status` error bodies; invalid-UTF-8 handling.
11. Metric temporality helpers (R-08); typed attributes (R-07).
12. Out-of-window timestamp policy (R-14).

### Phase 6

13. Per-tenant quotas and memory accounting (R-10).
14. Power-loss testing on bare metal / LazyFS (R-01).
15. Move conversion off async workers (R-05); query CPU/memory accounting
    (R-06, R-20).

### Phase 7

16. Comparative benchmarks with matched durability settings (documented per
    system) vs:
    - ClickHouse (OTel exporter schema)
    - GreptimeDB
    - VictoriaLogs/Traces
    - Loki
    - Prometheus/VictoriaMetrics

### Phase 8

17. Object-storage segment tier with conditional-write manifest CAS.
    - Then: replication / sharding design with its own ADRs and
      fault-injection acceptance tests.

### OTel-native completeness (later phases)

These close the gaps in the README's "OpenTelemetry-native" claim that are
not covered by steps 10 and 11. Each lists its target phase.

18. **OTel-Arrow (OTAP) ingest** (Phase 5 or later; R-21).
    - Accept OTAP streams alongside OTLP, mapping Arrow batches directly to
      the existing tables.
19. **Profiles signal** (later phase, once OTel profiles stabilize; R-22).
    - New `profiles` table and OTLP profiles service.
20. **Semantic-convention-aware indexing** (Phase 4; R-23).
    - Promote common attributes (for example `http.*`, `db.*`, `k8s.*`) to
      dedicated columns or indexes, driven by measured query patterns.
    - Builds on step 9 (generic attribute index).
21. **Query interfaces beyond SQL** (Phase 7 or later; R-24).
    - Evaluate PromQL compatibility and TraceQL/LogQL-style APIs so
      Grafana and existing dashboards work without SQL.
