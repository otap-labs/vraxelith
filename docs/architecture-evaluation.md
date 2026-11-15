# Architecture Evaluation

This document evaluates candidate storage architectures against the
workloads in `docs/requirements.md` and the research in `docs/research/`.
The decision is recorded in `docs/adr/0001-storage-architecture.md`.

## 1. Evaluation criteria

Weighted by the requirements (weights sum to 100):

| # | Criterion | Weight | Why |
|---|---|---|---|
| C1 | Ingest CPU and latency (P1–P3) | 15 | Primary product promise |
| C2 | Durability correctness and simplicity of recovery | 15 | Non-negotiable; complexity breeds bugs |
| C3 | Trace-by-id latency independent of data age | 10 | Most common trace query |
| C4 | Analytical scans and aggregations (P2, P6) | 15 | Dashboards and ad-hoc analysis |
| C5 | Storage cost (bytes/event, long retention P5) | 15 | Dominant cost at scale |
| C6 | High-cardinality filtering (P4) | 10 | Needle lookups on ids |
| C7 | Path to object storage and distribution | 10 | Phases 8–9 |
| C8 | Implementation risk / time to correct milestone | 10 | Small team, correctness first |

## 2. Candidates

### Candidate A — Loom-inspired append-only engine

Arrival-ordered append-only record log in large in-memory blocks, flushed
sequentially; per-chunk summaries (count/min/max/histogram bins) for
pruning; a coarse time index; one writer per shard; no compression; no
per-field indexes (see literature review: Loom, SOSP 2025).

* Strengths: lowest possible write-path CPU (one append + summary update per
  record, author-reported ~9M records/s/core); trivial recovery (logs are the
  data); excellent recent-data scans.
* Weaknesses: storage cost (Loom stores records uncompressed — 253 GiB for
  10 min in the paper's experiment); arrival-time ordering makes event-time
  ranges and trace-by-id expensive on old data; no columnar projection, so
  analytical queries read whole records; Loom's prototype does not `fsync`.
* Fit: excellent for P1 short-retention high-frequency telemetry; poor for
  P4/P5 and for trace-by-id over days.

### Candidate B — Columnar segment engine

Memtables → immutable compressed columnar segments (Parquet), time
partitioned, sorted per signal, predicate/projection pushdown, vectorized
execution (DataFusion).

* Strengths: compression (columnar + dictionary + zstd), projection
  pushdown, vectorized aggregation, mature format and tooling, natural fit
  for object storage (immutable files), retention by dropping files.
* Weaknesses: sorting and encoding cost at flush; recent data is in
  memtables (needs its own read path); small-file explosion if flushes are
  small; needle lookups need secondary structures.

### Candidate C — Hybrid telemetry engine

Append-oriented hot tier with selective indexing for recent data; immutable
compressed historical segments; specialized metrics layout; object-storage
cold tier; unified planner over tiers.

* Strengths: best of A for recent data and of B for history.
* Weaknesses: two physical formats, two read paths, a tier-migration
  protocol, and a specialized metrics engine — significant complexity before
  any one path is proven. The hot tier's "selective indexing" duplicates what
  memtable scans already give for small hot windows.

### Candidate D — Columnar segments with a Loom-style write path (selected)

Candidate B, but with the write path deliberately kept as close to A as
correctness allows, and with the hybrid elements of C deferred until
measured to be necessary:

* **Write path:** validate → one WAL append per request (group commit) →
  append the Arrow batch to an unsorted, arrival-ordered memtable. No
  per-record index maintenance on ingest (Loom's key lesson).
* **Seal:** sorting, time partitioning, dictionary encoding, compression,
  statistics, and filters are built once, off the ingest path, when a
  memtable is flushed (CLP / Loom lesson: pay at seal time, not at ingest).
* **History:** immutable Parquet segments per (tenant, signal, time
  partition), sorted by a per-signal key; size-tiered compaction within a
  partition (TWCS-like; write amplification ≈ log_T of segments per
  partition, retention = drop whole segments).
* **Indexes:** per-segment min/max time in the manifest; per-segment binary
  fuse filter over trace ids; Parquet row-group/page statistics and bloom
  filters; sort order provides clustering. No global inverted index yet.
* **Metrics:** same engine, with a `series_id` column (hash of
  resource+scope+name+attributes) and sort key (metric, series, time) so
  per-series data is contiguous and delta/dictionary encodings apply.
  Specialized layout deferred until benchmarks show the gap (ADR-0005).
* **Tiering/objects:** immutable segments + atomic manifest are designed to
  move to object storage unchanged (ADR-0006, Phase 8).

## 3. Scoring

Scores 1–5 (5 best), our analysis grounded in the research documents;
hypotheses until benchmarked.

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

Rationale for the key differences:

* **A vs D on ingest (5 vs 4):** D does an extra Arrow conversion and memtable
  append per request instead of a raw append. We accept this to keep data
  queryable in columnar form immediately. Measured cost: see `BENCHMARKS.md`.
* **B vs D on ingest/trace-id:** B as usually built (e.g. ClickHouse parts)
  sorts on insert and leans on per-part bloom filters; D defers sorting to
  flush and adds a manifest-resident pre-filter per segment so trace lookup
  avoids opening most files.
* **C on durability and risk:** the hybrid has two formats and a migration
  protocol; every tier boundary is a place where the field has observed
  data-loss bugs (architecture-comparison §4.4: hand-off races between
  mutable and immutable tiers). We will add tiers only when D measurably fails
  a requirement.

## 4. Why not the hybrid now

The task statement warns not to assume the hybrid wins. The analysis above
says it does not *yet*: its advantages (specialized hot indexes, specialized
metric layout, cold tier) are each separable extensions of D, and each can be
added behind the same manifest/segment abstraction when a benchmark shows a
requirement is missed. Building them up-front would multiply the recovery
protocol surface before the base engine is proven.

## 5. Conditions that would change the decision

* Trace-by-id p99 exceeds SLO at P3 retention because filter probes across
  thousands of segments dominate → add a global trace-id index (LSM keyed by
  trace id → segment ids), ADR-0004 follow-up.
* Metric storage exceeds 4 B/point or series queries are slow → specialized
  series-chunk layout (Gorilla/XOR-style) for metrics (ADR-0005).
* Ingest CPU dominated by Arrow conversion → raw-protobuf memtable with
  conversion at flush (closer to A), at the cost of slower recent queries.
* Needle lookups on high-cardinality attributes miss P4 → per-segment
  inverted index or bloom over selected attribute keys.
