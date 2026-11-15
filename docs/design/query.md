# Query Planning and Execution

Implementation: `crates/vraxelith-query`. Engine: Apache DataFusion (ADR-0007).

## 1. Theory in brief

A scan-oriented analytical engine is fast when it (a) reads little data and
(b) processes what it reads in tight loops over columnar vectors. (a) comes
from *pruning* (skipping whole files, row groups, pages, and rows using
metadata and indexes) and *projection* (reading only needed columns). (b)
comes from vectorized operators over Arrow arrays. The planner's job is to
push predicates and projections as close to storage as possible.

## 2. Tables and isolation

`QueryEngine::session(tenant)` creates a fresh DataFusion `SessionContext`
with its own memory pool and registers three `TelemetryTable` providers
(`logs`, `spans`, `metrics`) bound to `(tenant, signal)`. Only these tables
exist; DDL, DML, `SET`, `COPY`, and file-path table references are rejected
(`SQLOptions` with DDL/DML/statements disabled). Isolation therefore does not
depend on any predicate in the SQL.

## 3. Access-path selection (per table scan)

```text
scan(projection, filters, limit):
  snapshot = engine.snapshot(tenant, signal)        # committed memtable batches + segment handles
  [lo, hi] = time bounds implied by filters on the signal's time column
             (=, <, <=, >, >=, BETWEEN on timestamp literals; AND-combined; OR ignored)
  ids      = trace ids if filters force trace_id ∈ finite literal set (=, IN, AND)
  segments = { s ∈ snapshot.segments :
                 [s.min_time, s.max_time] ∩ [lo, hi] ≠ ∅
                 ∧ (ids = ⊥ ∨ ∃ id ∈ ids : s.trace_filter.may_contain(id)) }
  plan = Union(
           MemoryScan(snapshot.mem, projection),                     # if any
           ParquetScan(segments, projection, predicate = AND(filters),
                       row-group stats + page index + bloom filters
                       + row-level filter pushdown, limit))         # if any
  DataFusion re-applies all filters above the scan (pushdown = Inexact)
```

**Indexed access vs. scan.** There is no cost-based choice to make yet: the
pruning steps are each cheap metadata checks that never remove matching data,
so they always run; whatever survives is scanned with Parquet-level pruning.
The trace filter probe costs one in-memory hash probe per segment in the time
range (plus a one-time sidecar load). When the number of segments in range
grows such that probes dominate (ADR-0004), the planned change is a global
trace-id index consulted first, with a fallback to filter probes.

## 4. Resource controls

| Control | Mechanism | Failure seen by client |
|---|---|---|
| Concurrency | semaphore (`max_concurrent_queries`), non-blocking acquire | 429 / `Overloaded` |
| Memory | per-query `FairSpillPool(memory_limit_bytes)`; sorts/aggregations spill or fail | 400 "Resources exhausted" |
| Time | `tokio::time::timeout`; dropping the stream cancels DataFusion tasks | 408 / `Timeout` |
| Result size | streaming collection aborts after `max_result_rows` | 413 / `TooManyRows` |

Memory not covered by the pool: the memtable snapshot (shared, already
resident) and Parquet decode buffers (RISKS R-06).

## 5. Example plans

`SELECT * FROM spans WHERE trace_id = '…'` over 5 segments in range: the
plan contains a `DataSourceExec` listing 1 Parquet file (the others were
eliminated by their trace filters), with the predicate pushed down
(test `trace_lookup_finds_spans_in_segments_and_memtable`).

`SELECT count(*) FROM spans WHERE start_time >= … AND start_time < …`
covering one hour of four: one file scanned (test
`time_range_queries_are_correct_and_pruned`, which also checks the count
against an unprunable formulation of the same predicate).
