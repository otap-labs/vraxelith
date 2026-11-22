# Development Plan

This file is the **single authoritative priority order** for Vraxelith.
`STATUS.md`, `RISKS.md` and `PRODUCTION_READINESS.md` follow it. Status as of
2026-11-14.

## TL;DR

- Phases 0-2 are done and kept below as history; the work started under the
  old phases 3-7 is summarized in [Built so far](#built-so-far).
- Remaining work is ordered into milestones (from an external review,
  2026-11-14): **3A** storage correctness, **3B** OTel correctness, **4**
  resource safety and performance, **5** signal usability, **6** operational
  release, **7** competitive validation, **8+** expansion.
- Steps are numbered globally **1-36** in priority order. Other docs refer to
  them as "PLAN step N". Old numbers map to new ones in
  [Step renumbering](#step-renumbering).
- Benchmarking runs throughout. Competitor comparisons are product evidence,
  not release gates.
- Progress: **3A** step 1 done, step 4 partial, steps 2-3 open. **3B** steps
  5-9 and 11 done; step 10 (metrics correctness semantics) open.

## Contents

- [Definition of done](#definition-of-done)
- [Milestones](#milestones)
- [Done: phases 0-2 (history)](#done-phases-0-2-history)
- [Built so far](#built-so-far)
- [Milestone 3A: Storage correctness](#milestone-3a-storage-correctness)
- [Milestone 3B: OTel correctness](#milestone-3b-otel-correctness)
- [Milestone 4: Resource safety and performance](#milestone-4-resource-safety-and-performance)
- [Milestone 5: Signal usability](#milestone-5-signal-usability)
- [Milestone 6: Operational release](#milestone-6-operational-release)
- [Milestone 7: Competitive validation](#milestone-7-competitive-validation)
- [Milestone 8+: Expansion](#milestone-8-expansion)
- [Benchmarking throughout](#benchmarking-throughout)
- [Step renumbering](#step-renumbering)

## Definition of done

A milestone is complete only when:

- its code compiles,
- its tests pass,
- invariants are verified,
- its "Exit evidence" exists,
- docs are updated,
- risks are recorded,
- and work is committed.

## Milestones

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    done["0-2 Research,<br/>requirements,<br/>vertical slice<br/>Done"] --> m3a["3A Storage<br/>correctness<br/>Done"]
    m3a --> m3b["3B OTel<br/>correctness<br/>Done"]
    m3b --> m4["4 Resource safety<br/>and performance"]
    m4 --> m5["5 Signal<br/>usability"]
    m5 --> m6["6 Operational<br/>release"]
    m6 --> m7["7 Competitive<br/>validation"]
    m7 --> m8["8+ Expansion"]
    bench["Benchmarking<br/>(runs throughout)"] -.-> m4
    bench -.-> m7
```

| Milestone | Scope | Steps | Status | Exit evidence |
|---|---|---|---|---|
| 0-2 | Research, requirements, vertical slice | - | Done | Done (history below) |
| 3A | WAL watermark, ENOSPC/EIO, publication ordering, recovery, format versions | 1-4 | Done | Fault tests preserve acknowledged records or report corruption |
| 3B | Typed values, complete scope/resource mapping, metric identity and markers, HTTP errors | 5-11 | Done | Version-pinned conformance fixtures survive storage and recovery |
| 4 | Global budgets, tenant admission, bounded caches, measured flush/index improvements | 12-21 | Started (see [Built so far](#built-so-far)) | Sustained mixed workload meets a selected profile |
| 5 | Metric functions, log search, trace retrieval, cross-signal workflows | 22-25 | Not started | End-to-end queries return documented expected results |
| 6 | Restore drills, upgrades, packaging/CI, security review, soak, power loss | 26-29 | Partial (see [Built so far](#built-so-far)) | Reproducible release checklist |
| 7 | Matched durability, hardware, datasets, query semantics | 30 | Not started | Published reproducible comparisons |
| 8+ | Object storage, replication/sharding, optional transports and signals | 31-36 | Not started | Separate ADRs and failure-model tests |

## Done: phases 0-2 (history)

| Phase | Scope | Status | Notes |
|---|---|---|---|
| 0 | Research and source verification | **Done** | `docs/research/*` (4 documents, ~380 verified references) |
| 1 | Requirements, workloads, architecture selection | **Done** | `docs/requirements.md`, `docs/architecture-evaluation.md`, ADR-0001...0007 |
| 2 | Vertical slice: OTLP ingest -> WAL -> memtable -> segments -> query | **Done** | Restart-safe |

## Built so far

Work started under the old phase numbering (before the 2026-11-14 review).
What remains of it is now scheduled in the milestones below.

| Old phase | Scope | State | What exists |
|---|---|---|---|
| 3 | Reliable single-node storage engine | Mostly done | Manifest commit point, recovery, compaction, retention; crash tests |
| 4 | Indexing, compression, query optimization | Started | Time pruning, trace filters, Parquet pushdown; measurement in progress |
| 5 | Metrics/logs/traces completeness | Partial | Three tables; exact coverage in the [preservation matrix](docs/design/otlp-preservation.md) |
| 6 | Security, operations, fault tolerance | Partial | TLS, API keys, tenancy, audit log, metrics, backup, verify |
| 7 | Benchmarking and competitive evaluation | Started | Harness + first internal results; no competitor runs yet |
| 8 | Distributed architecture | Not started | Now milestone 8+ |
| 9 | Commercialization readiness | Not started | Licence decided: Apache-2.0 (R-18) |

## Milestone 3A: Storage correctness

**Scope:** make every acknowledged record either survive or be reported as
corrupt, under media corruption, disk-full and I/O errors; and fix the
format-version contract before 3B changes the stored schema.

1. **WAL synced watermark (R-02).** **Done.**
   - Done: `wal/SYNCED` with two checksummed slots; ordering write ->
     fdatasync segment -> write slot -> fdatasync watermark -> acknowledge;
     corruption below the watermark is reported; watermark failures poison
     the WAL. Acceptance test
     `corrupt_last_acknowledged_record_in_active_segment_is_an_error` passes.
     Details: ADR-0002, `docs/design/storage-engine.md`.
   - Done (second and third review): recovery is conservative. Any damaged
     watermark slot refuses startup (valid records after the other slot do
     not prove the log is complete); a missing or never-written `SYNCED`
     next to a format-2 WAL segment with data is corruption; only
     all-format-1 (legacy) WALs fall back to tail truncation. WAL segment
     `FORMAT_VERSION` is now 2.
   - Persist how far the WAL is known to be synced, so corruption inside
     synced data is reported, not truncated.
   - Specify crash ordering between WAL data and the synced watermark,
     including: watermark corruption, failed sync, and rotation.
   - A watermark updated only at rotation/checkpoint is not enough: recently
     acknowledged records could sit outside it.
   - Acceptance test: corrupt an acknowledged record in the **active** WAL
     segment; recovery must fail explicitly.
2. **Disk-full and I/O errors.** Done.
   - Inject ENOSPC and EIO at WAL write, segment write, and manifest
     publication.
   - Done (`crates/vraxelith-storage/tests/crash.rs`); after a restart
     every acknowledged record is present exactly once:
     - ENOSPC at WAL write, before any byte and after a short write;
     - EIO at WAL write, before any byte and after a short write. In both
       WAL cases the failed batch gets the OS error and the engine turns
       read-only.
     - ENOSPC and EIO at segment write, after part of the temporary Parquet
       file is written. The flush gets the OS error and nothing is
       published: the manifest keeps the same live segments and flush
       checkpoint. Recovery replays the WAL, removes the partial file, and
       a new flush succeeds.
     - ENOSPC and EIO at manifest publication: short write of
       `MANIFEST.tmp`, its fsync, and the rename itself (the previous
       manifest and flush checkpoint stay authoritative; records are
       replayed from the WAL); and the directory fsync after the rename
       (recovery is exact from the new manifest a restart sees, and from
       two constructed power-loss states where the rename is lost). The
       flush fails fatally, further writes are refused, `MANIFEST.tmp` and
       abandoned segments are removed, every live file exists, and a
       further flush, `verify()` and second reopen succeed.
     - Same-process retry after ENOSPC and EIO part-way through a segment
       write: the checkpoint is unchanged and rows stay readable once; with
       the fault cleared and no reopen, a new acknowledged batch and a
       retried flush publish everything, a second forced flush has nothing
       to publish, and a reopen is exact.
   - Real power loss is not simulated here: that is Gate 9 (R-01,
     step 27).
   - Expected: engine read-only / flush retried, no loss; publication order
     (files before manifest) holds.
3. **Fuzzing** (`cargo fuzz`). **Done** (record:
   [`docs/fuzzing.md`](docs/fuzzing.md)) for:
   - WAL reader
   - manifest loader
   - trace-filter loader
   - OTLP decode
   - Done: `scripts/fuzz.sh` with 10 targets, seeded by the real writers.
     These cover the WAL segment, watermark, recovery and payload, the
     manifest, the trace filter, OTLP logs/traces/metrics, and Parquet
     segments.
   - Done: findings fixed with regression tests. These are two
     trace-filter out-of-bounds panics, a Parquet decoder panic (now
     reported as corruption) and a watermark counter overflow. Triage also
     found compaction decoding unchecked inputs (R-34, fixed).
   - Done: qualifying campaign on `b655ab7`: 89,460 CPU s
     (1.035 CPU-days) over the 9 non-Parquet targets, with no crashes.
   - Parquet: the upstream decoder can spin or request gigabytes on
     malformed files. Every segment read now checks the manifest CRC
     before decoding instead (R-35); `segment_parquet` stays exploratory.
4. **Explicit schema and format versions** (R-30). **Done** (migrations
   deferred by decision).
   - Done: `SCHEMA_VERSION = 2` recorded in the manifest, per segment and in
     Parquet metadata; reader rule (open only the same version; upgrade a
     directory without segments; otherwise `IncompatibleSchema`), tested in
     both directions.
   - Done: compatibility fixtures written by `4f3fb7b` (schema 1) and
     `aa1cc07` (schema 2), checked in both directions by
     `scripts/compat.sh` and as regression tests
     (`crates/vraxelith-query/tests/compat.rs`); see
     [`docs/compatibility.md`](docs/compatibility.md). The v2 database opens
     with the same rows; the v1 database is refused byte-identically and
     its own build still reads the same rows; old builds refuse or read
     current databases correctly.
   - Decision: no migration code yet. The only older format is pre-release
     schema 1, which cannot be migrated losslessly; a migration is written
     when a released format must be carried forward.
   - A schema version per table plus documented supported-reader rules
     (which binary versions read which formats).
   - Migration fixtures: data directories written by each released format
     are kept and opened by newer binaries in tests.
   - Rollback tests: an older binary refuses newer formats cleanly.
   - Parquet `created_by` is a producer string, not this contract.
   - Must land before 3B changes stored columns.

**Exit evidence:** fault tests (corruption, ENOSPC/EIO, crash at each
publication point) either preserve every acknowledged record or report
corruption; fuzzers run without crashes; fixtures of the current format
open under the versioning rules.

## Milestone 3B: OTel correctness

**Scope:** stop irreversible information loss before more data is written.
Once the WAL is reclaimed, a later schema upgrade cannot reconstruct
discarded information. Converter changes bump `converter_version` (R-03);
WAL payloads of an older converter version are refused on replay, so the old
build must drain its WAL first (clean shutdown flushes).

5. **OTLP preservation matrix and conformance fixtures.** **Done.**
   - Done: matrix updated to schema version 2;
     `crates/vraxelith-storage/tests/fidelity.rs` checks rows column for
     column after memtable, flush, compaction, WAL replay and reopen.
     Storage fixtures cover logs, spans (events and links) and all metric
     point types (gauge, sum, histogram, exponential histogram, summary)
     with exemplars and no-recorded-value markers. Coverage is complete.
   - Keep [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md)
     (preserved / transformed / rejected / omitted, per field) current.
   - Version-pinned OTLP fixtures for every signal and point type, checked
     after conversion, flush, compaction, and recovery.
6. **Typed attribute values and log bodies** (R-07). **Done.**
   - Done: sibling `*_types` maps, `body_type`, lossless text, OTLP/JSON for
     nested values (ADR-0008).
   - Keep the OTel `AnyValue` type (string, int, double, bool, bytes, array,
     kvlist) for attributes and log bodies instead of rendered strings.
7. **Scope, resource and schema_url completeness** (R-26). **Done.**
   - Done: the same resource/scope columns on every table, plus
     `Metric.metadata`. `Resource.entity_refs` stays omitted.
   - Scope attributes on spans and metrics (logs already have them).
   - Resource and scope `schema_url`.
   - Resource and scope `dropped_attributes_count`.
8. **Metric series identity** (R-25). **Done.**
   - Done: `series_id` v2 (typed; all identity inputs stored as columns).
   - A versioned, typed canonical identity: includes scope attributes,
     schema URL, temporality and monotonicity; int `1` and string `"1"`
     differ.
   - Retain enough information to detect and resolve hash collisions.
9. **No-recorded-value points** (R-27). **Done.**
   - Done: stored for all point types with null values; flag kept.
   - Accept number points that set the no-recorded-value flag
     (`DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK`) instead of rejecting them
     for a missing value; keep the flag queryable.
10. **Metrics correctness semantics** (R-08). **Done** (record:
    [`docs/design/metrics-semantics.md`](docs/design/metrics-semantics.md)).
    - Done: expected answers and reference SQL for the increase of
      monotonic sums (delta and cumulative, resets with and without start
      times, mixed temporalities), gaps, retried and conflicting points,
      arrival order, overlapping writers, the latest gauge value with
      lookback and no-recorded-value markers, and explicit-bucket histogram
      merges (including a bounds change within a run). Integer counters
      keep 64-bit precision. Fixtures run through ingest, flush and the SQL API in
      `crates/vraxelith-query/tests/metrics_semantics.rs`, which reads the
      queries from the document.
    - Exponential histograms: the merge rule is defined; its reference
      query moves to step 23. Summaries are not mergeable (count and sum
      only).
    - Define supported query semantics, with documented expected results
      and test fixtures, for:
      - counter resets
      - gaps
      - overlapping writers
      - duplicate timestamps
      - out-of-order points
      - staleness
      - histogram aggregation
      - incompatible temporalities (delta and cumulative mixed)
    - Full PromQL can wait; trustworthy metric calculations cannot.
11. **OTLP/HTTP error bodies** (R-29). **Done.**
    - Done: every OTLP/HTTP 4xx/5xx is a protobuf `google.rpc.Status`; test
      `otlp_http_errors_are_google_rpc_status`.
    - Return protobuf `google.rpc.Status` for HTTP errors (spec: MUST).
    - Exercise errors from auth, body limits, decompression, decoding, and
      overload.
    - This is mandatory protobuf-path conformance; JSON encoding is
      optional and in 8+ (step 32).

**Exit evidence:** version-pinned conformance fixtures survive conversion,
flush, compaction and recovery, and match the preservation matrix.

## Milestone 4: Resource safety and performance

**Scope:** bound the whole process, not just components, then measure and
improve throughput. Starts after 3A.

12. **Benchmark methodology upgrades** (R-12).
    - Collector-to-server runs over gRPC/HTTP (transport included).
    - Concurrent ingestion of all three signals plus queries. **Baseline
      done** (`bench-results/2026-11-21-sustained/`): open-loop offered
      rate in steps, fixture-checked queries; 50,000 records/s stable (with
      `MALLOC_ARENA_MAX=2`), 100,000 failed on compaction blocking flush
      (R-36); RSS unbounded with glibc defaults (R-28). The server over
      OTLP/gRPC shows the same growth: free memory retained in glibc
      arenas, reclaimable by `malloc_trim`
      (`bench-results/2026-11-22-r28/`).
    - Cold-cache runs.
    - Cardinality churn.
    - Steady-state flush/compaction debt over long runs.
    - Validate query results for all three signals.
    - Define bytes/point: whether it includes attributes, indexes, WAL and
      metadata, before using the 4-byte target to trigger a storage
      redesign.
    - Real public datasets where licences allow.
    - Attribute the post-3B ingest regression (R-33): longer runs, a
      converter profile, and a build without the watermark. **Done**
      (`bench-results/2026-11-21-r33/`): the watermark `fdatasync` on the
      commit path explains the throughput loss; a 6-16% CPU residual is
      not attributed yet.
    - With normal durability enabled, measure ingest-order lock wait and
      hold time, WAL queue wait, disk sync latency, and Parquet encoding CPU
      under sustained mixed load. WAL queue wait can overlap lock hold time.
13. **Global memory budget and tenant admission** (R-28, R-10).
    - One process-wide budget with admission control, and per-tenant
      allocations under it (per-tenant memory accounting, token buckets).
    - Covers memtables, query pools, decoding, results, filters,
      maintenance.
    - Measure decoded compaction memory, not compressed input bytes.
14. **CPU isolation and query accounting.**
    - Move conversion off async workers (R-05).
    - Query CPU/memory accounting (R-06, R-20).
15. **Evaluate parallel flush and per-core ownership.**
    - If step 12 shows that Parquet encoding limits flush throughput while
      cores are idle, compare one worker with two workers preparing segments
      for independent streams. Use the step 13 memory budget, one WAL, and
      one manifest publisher. Preserve per-stream checkpoint order and safe
      WAL reclamation.
    - At identical load and durability, compare sustained throughput, flush
      backlog, p99 acknowledgement latency, and peak RSS. Re-run recovery
      tests before adopting parallel flush.
    - Revisit shared-nothing per-core ownership only if profiling still
      identifies contention on shared state as the dominant bottleneck.
16. **Bounded trace-filter cache** (R-09).
17. **Out-of-window timestamp policy** (R-14).
18. **Trace-by-id at 10^3-10^4 segments.**
    - Benchmark, then decide on a global trace-id index (ADR-0004 revisit).
19. **Encoding study** per column on real public datasets (R-12):
    - dictionary vs plain
    - delta for timestamps
    - zstd levels
20. **Delta manifest** (R-13) once segment counts justify it.
21. **Optional attribute bloom/inverted index** for high-cardinality
    needles (P4).

**Exit evidence:** a sustained mixed workload (all signals, queries,
compaction, backup) meets a selected requirements profile with bounded RSS.

## Milestone 5: Signal usability

**Scope:** make the stored signals answer real questions correctly.

22. **One query snapshot per query** (R-31).
    - Today each table scan takes its own snapshot, so a query joining
      tables may see them at different points.
    - Decide and document whether cross-table queries promise one
      consistent snapshot; implement a shared snapshot if they do.
23. **Metric query functions** built on the step 10 semantics (rate,
    increase, temporality conversion, histogram aggregation, including
    exponential histograms).
24. **Log search and pagination, trace retrieval, and cross-signal
    workflows** (exemplar-to-trace, trace-to-log).
25. **Collector examples and example queries.**
    - Runnable OTel Collector configurations.
    - Useful queries for every signal, and cross-signal correlation.

**Exit evidence:** end-to-end queries (through the server) return
documented expected results.

## Milestone 6: Operational release

**Scope:** a release an operator can run, restore and upgrade.

26. **Long-running soak test** (hours; 24 h for the release gate) with
    periodic kill -9, retention, and compaction.
    - Track RSS and file counts over time.
27. **Power-loss testing** on bare metal / LazyFS (R-01).
28. **Runbooks with measurable acceptance criteria:**
    - recovery,
    - restore time (restore drills),
    - disk pressure,
    - upgrade (test across two released versions).
29. **Packaging, CI and security review.**
    - Build the Docker image in CI.
    - Security review (auth, input limits, path handling) by a second
      party.

**Exit evidence:** a reproducible release checklist
(`PRODUCTION_READINESS.md` release gates).

## Milestone 7: Competitive validation

30. **Comparative benchmarks** with matched durability (documented per
    system), hardware, datasets and query semantics, vs:
    - ClickHouse (OTel exporter schema)
    - GreptimeDB
    - VictoriaLogs/Traces
    - Loki
    - Prometheus/VictoriaMetrics

**Exit evidence:** published, reproducible comparisons. These are product
evidence, not release gates.

## Milestone 8+: Expansion

**Scope:** separately scoped capabilities. Each needs its own ADRs and
failure-model tests, and none may delay fidelity for the three signals.

31. **Object-storage segment tier** with conditional-write manifest CAS.
    - Then: replication / sharding design with its own ADRs and
      fault-injection acceptance tests.
32. **OTLP/HTTP JSON** (optional) and invalid-UTF-8 handling (R-16).
33. **OTel-Arrow (OTAP) ingest** (R-21).
    - Accept OTAP streams alongside OTLP, mapping Arrow batches directly to
      the existing tables.
34. **Profiles signal** (once OTel profiles stabilize; R-22).
    - New `profiles` table and OTLP profiles service.
35. **Semantic-convention-aware indexing** (R-23).
    - Promote common attributes (for example `http.*`, `db.*`, `k8s.*`) to
      dedicated columns or indexes, driven by measured query patterns.
    - Builds on step 21 (generic attribute index).
36. **Query interfaces beyond SQL** (R-24).
    - Evaluate PromQL compatibility and TraceQL/LogQL-style APIs so
      Grafana and existing dashboards work without SQL.

Commercialization readiness (old phase 9) also sits here; no architectural
change is expected.

**Exit evidence:** separate ADRs and failure-model tests per capability.

## Benchmarking throughout

- Every milestone re-runs the benchmark harness and records results in
  `BENCHMARKS.md`; step 12 upgrades the methodology.
- Engine (in-process) and transport (end-to-end) results are reported
  separately.
- Competitor comparisons (step 30) are product evidence. They are not
  correctness or operational release gates.

## Step renumbering

Old step numbers (before 2026-11-14) -> new step numbers.

| Old | Topic | New |
|---|---|---|
| 1 | WAL synced offset (R-02) | 1 |
| 2 | Disk-full test | 2 |
| 3 | Soak test | 26 |
| 4 | Fuzzing | 3 |
| 5 | Delta manifest (R-13) | 20 |
| 6 | Trace-by-id at 10^3-10^4 segments | 18 |
| 7 | Bounded trace-filter cache (R-09) | 16 |
| 8 | Encoding study (R-12) | 19 |
| 9 | Optional attribute index (P4) | 21 |
| 10 | `google.rpc.Status` error bodies | 11 |
| 10 | OTLP/HTTP JSON, invalid UTF-8 | 32 |
| 11 | Typed attributes (R-07) | 6 |
| 11 | Metric temporality helpers (R-08) | 10 and 23 |
| 12 | Out-of-window timestamps (R-14) | 17 |
| 13 | Per-tenant quotas, memory accounting (R-10) | 13 |
| 14 | Power-loss testing (R-01) | 27 |
| 15 | Conversion off async workers; query accounting | 14 |
| 16 | Comparative benchmarks | 30 |
| 17 | Object storage, replication | 31 |
| 18 | OTAP ingest (R-21) | 33 |
| 19 | Profiles signal (R-22) | 34 |
| 20 | Semantic-convention indexing (R-23) | 35 |
| 21 | Query interfaces beyond SQL (R-24) | 36 |
| - | New in 2026-11-14 review | 4, 5, 7, 8, 9, 12, 15, 22, 24, 25, 28, 29 |
