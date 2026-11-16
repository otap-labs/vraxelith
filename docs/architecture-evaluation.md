# Architecture Evaluation

This document evaluates candidate storage architectures against the
workloads in `docs/requirements.md` and the research in `docs/research/`.
The decision is recorded in `docs/adr/0001-storage-architecture.md`.

## Summary

* Four candidates were scored: A (Loom-inspired append-only), B (columnar
  segments), C (hybrid telemetry engine), D (columnar segments with a
  Loom-style write path).
* **Candidate D is selected** with a weighted score of **4.30**, ahead of
  B (4.05), C (3.80) and A (2.80).
* D keeps ingest cheap (no per-record indexing) and pays for sorting,
  encoding and filters once, at seal time.
* The hybrid (C) is not rejected forever: its parts are separable extensions
  of D, to be added only when a benchmark shows a missed requirement.

## Contents

1. [Evaluation criteria](#1-evaluation-criteria)
2. [Candidates](#2-candidates)
3. [Scoring](#3-scoring)
4. [Why not the hybrid now](#4-why-not-the-hybrid-now)
5. [Conditions that would change the decision](#5-conditions-that-would-change-the-decision)

## 1. Evaluation criteria

Weighted by the requirements (weights sum to 100):

| # | Criterion | Weight | Why |
|---|---|---|---|
| C1 | Ingest CPU and latency (P1-P3) | 15 | Primary product promise |
| C2 | Durability correctness and simplicity of recovery | 15 | Non-negotiable; complexity breeds bugs |
| C3 | Trace-by-id latency independent of data age | 10 | Most common trace query |
| C4 | Analytical scans and aggregations (P2, P6) | 15 | Dashboards and ad-hoc analysis |
| C5 | Storage cost (bytes/event, long retention P5) | 15 | Dominant cost at scale |
| C6 | High-cardinality filtering (P4) | 10 | Needle lookups on ids |
| C7 | Path to object storage and distribution | 10 | Milestone 8+ (planned as phases 8-9 at the time) |
| C8 | Implementation risk / time to correct milestone | 10 | Small team, correctness first |

## 2. Candidates

### Candidate A - Loom-inspired append-only engine

See literature review: Loom, SOSP 2025.

* Arrival-ordered append-only record log in large in-memory blocks, flushed
  sequentially.
* Per-chunk summaries (count/min/max/histogram bins) for pruning.
* A coarse time index.
* One writer per shard.
* No compression; no per-field indexes.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  rec["Record"] --> blk["In-memory block<br/>(arrival order)"]
  rec --> sum["Per-chunk summary<br/>count/min/max/histogram<br/>bins"]
  blk -->|"sequential flush"| log["Append-only log<br/>(uncompressed)"]
  log --> tidx["Coarse time index"]
```

**Strengths**

* Lowest possible write-path CPU: one append + summary update per record
  (author-reported ~9M records/s/core).
* Trivial recovery: logs are the data.
* Excellent recent-data scans.

**Weaknesses**

* Storage cost: Loom stores records uncompressed (253 GiB for 10 min in the
  paper's experiment).
* Arrival-time ordering makes event-time ranges and trace-by-id expensive on
  old data.
* No columnar projection, so analytical queries read whole records.
* Loom's prototype does not `fsync`.

**Fit:** excellent for P1 short-retention high-frequency telemetry; poor for
P4/P5 and for trace-by-id over days.

### Candidate B - Columnar segment engine

* Memtables -> immutable compressed columnar segments (Parquet).
* Time partitioned, sorted per signal.
* Predicate/projection pushdown, vectorized execution (DataFusion).

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  ing["Ingest"] --> mt["Memtable"]
  mt -->|"flush: sort + encode"| seg["Immutable Parquet<br/>segments<br/>time partitioned,<br/>sorted per signal"]
  q["DataFusion<br/>(vectorized)"] --> mt
  q -->|"predicate/projection pushdown"| seg
```

**Strengths**

* Compression (columnar + dictionary + zstd).
* Projection pushdown and vectorized aggregation.
* Mature format and tooling.
* Natural fit for object storage (immutable files).
* Retention by dropping files.

**Weaknesses**

* Sorting and encoding cost at flush.
* Recent data is in memtables (needs its own read path).
* Small-file explosion if flushes are small.
* Needle lookups need secondary structures.

### Candidate C - Hybrid telemetry engine

* Append-oriented hot tier with selective indexing for recent data.
* Immutable compressed historical segments.
* Specialized metrics layout.
* Object-storage cold tier.
* Unified planner over tiers.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  ing["Ingest"] --> hot["Hot tier<br/>append + selective<br/>indexes"]
  ing --> met["Specialized metrics<br/>engine"]
  hot -->|"tier migration"| hist["Historical segments<br/>(immutable,<br/>compressed)"]
  hist -->|"tier migration"| cold["Object-storage cold<br/>tier"]
  plan["Unified planner"] --> hot
  plan --> met
  plan --> hist
  plan --> cold
```

**Strengths:** best of A for recent data and of B for history.

**Weaknesses**

* Significant complexity before any one path is proven:
  * two physical formats,
  * two read paths,
  * a tier-migration protocol, and
  * a specialized metrics engine.
* The hot tier's "selective indexing" duplicates what memtable scans already
  give for small hot windows.

### Candidate D - Columnar segments with a Loom-style write path (selected)

Candidate B, but:

* the write path is deliberately kept as close to A as correctness allows,
  and
* the hybrid elements of C are deferred until measured to be necessary.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  req["OTLP request"] --> val["Validate"]
  val --> wal["WAL append<br/>(one per request,<br/>group commit)"]
  wal --> mt["Unsorted memtable<br/>(Arrow, arrival<br/>order)"]
  mt -->|"seal / flush"| seal["Sort, partition,<br/>encode,<br/>compress, stats,<br/>filters"]
  seal --> seg["Immutable Parquet<br/>segment"]
  seg --> man["Manifest<br/>(min/max time, trace<br/>filter)"]
  seg -->|"size-tiered compaction"| seg
```

| Aspect | Design in D |
|---|---|
| Write path | See (1) |
| Seal | See (2) |
| History | See (3) |
| Indexes | See (4) |
| Metrics | Same engine, see (5) |
| Tiering/objects | See (6) |

1. **Write path:** validate -> one WAL append per request (group commit) ->
   append the Arrow batch to an unsorted, arrival-ordered memtable. No
   per-record index maintenance on ingest (Loom's key lesson).
2. **Seal:** sorting, time partitioning, dictionary encoding, compression,
   statistics, and filters are built once, off the ingest path, when a
   memtable is flushed (CLP / Loom lesson: pay at seal time, not at ingest).
3. **History:** immutable Parquet segments per (tenant, signal, time
   partition), sorted by a per-signal key. Size-tiered compaction within a
   partition (TWCS-like; write amplification ~ log_T of segments per
   partition, retention = drop whole segments).
4. **Indexes:**
   * per-segment min/max time in the manifest;
   * per-segment binary fuse filter over trace ids;
   * Parquet row-group/page statistics and bloom filters;
   * sort order provides clustering.

   No global inverted index yet.
5. **Metrics:** same engine, with a `series_id` column (hash of
   resource+scope+name+attributes) and sort key (metric, series, time), so
   per-series data is contiguous and dictionary/RLE encoding plus zstd
   compress it well (delta encodings not enabled yet).
   Specialized layout deferred until benchmarks show the gap (ADR-0005).
6. **Tiering/objects:** immutable segments + atomic manifest are designed to
   move to object storage unchanged (milestone 8+, PLAN step 31).

## 3. Scoring

Scores 1-5 (5 best), our analysis grounded in the research documents;
hypotheses until benchmarked. Weighted total = sum(score x weight) / 100.

| Criterion (weight) | A | B | C | D |
|---|---|---|---|---|
| C1 ingest (15) | 5 | 3 | 4 | 4 |
| C2 durability simplicity (15) | 4 | 4 | 2 | 4 |
| C3 trace-by-id (10) | 2 | 3 | 4 | 4 |
| C4 analytics (15) | 2 | 5 | 5 | 5 |
| C5 storage cost (15) | 1 | 5 | 5 | 5 |
| C6 high cardinality (10) | 2 | 3 | 4 | 3 |
| C7 object storage path (10) | 2 | 5 | 5 | 5 |
| C8 implementation risk (10) | 4 | 4 | 1 | 4 |
| **Weighted total** | **2.80** | **4.05** | **3.80** | **4.30** |

### Rationale for the key differences

**A vs D on ingest (5 vs 4)**

* D does an extra Arrow conversion and memtable append per request instead
  of a raw append.
* We accept this to keep data queryable in columnar form immediately.
* Measured cost: see `BENCHMARKS.md`.

**B vs D on ingest/trace-id**

* B as usually built (e.g. ClickHouse parts) sorts on insert and leans on
  per-part bloom filters.
* D defers sorting to flush and adds a manifest-resident pre-filter per
  segment, so trace lookup avoids opening most files.

**C on durability and risk**

* The hybrid has two formats and a migration protocol.
* Every tier boundary is a place where the field has observed data-loss bugs
  (architecture-comparison Section 4.4: hand-off races between mutable and
  immutable tiers).
* We will add tiers only when D measurably fails a requirement.

## 4. Why not the hybrid now

The task statement warns not to assume the hybrid wins. The analysis above
says it does not *yet*.

Its advantages are each separable extensions of D:

* specialized hot indexes,
* specialized metric layout,
* cold tier.

Each can be added behind the same manifest/segment abstraction when a
benchmark shows a requirement is missed. Building them up-front would
multiply the recovery protocol surface before the base engine is proven.

## 5. Conditions that would change the decision

| Trigger | Response | Reference |
|---|---|---|
| Trace-by-id p99 exceeds SLO at P3 retention (1) | Add a global trace-id index (2) | ADR-0004 follow-up |
| Metric storage exceeds 4 B/point or series queries are slow | Specialized series-chunk layout (Gorilla/XOR-style) for metrics | ADR-0005 |
| Ingest CPU dominated by Arrow conversion | Raw-protobuf memtable with conversion at flush (closer to A) (3) | |
| Needle lookups on high-cardinality attributes miss P4 | Per-segment inverted index or bloom over selected attribute keys | |

1. Because filter probes across thousands of segments dominate.
2. LSM keyed by trace id -> segment ids.
3. At the cost of slower recent queries.
