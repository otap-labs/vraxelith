# Query Planning and Execution

* Implementation: `crates/vraxelith-query`
* Engine: Apache DataFusion (ADR-0007)

## 1. Theory in brief

A scan-oriented analytical engine is fast when it:

* **(a) reads little data.** This comes from *pruning* (skipping whole files, row
  groups, pages, and rows using metadata and indexes) and *projection* (reading only
  needed columns).
* **(b) processes what it reads in tight loops over columnar vectors.** This comes from
  vectorized operators over Arrow arrays.

The planner's job is to push predicates and projections as close to storage as
possible.

## 2. Tables and isolation

`QueryEngine::session(tenant)` creates a fresh DataFusion `SessionContext` with a
local spill policy and a shared reservation budget. It registers three
`TelemetryTable` providers (`logs`, `spans`, `metrics`)
bound to `(tenant, signal)`.

Only these tables exist. The following are rejected (`SQLOptions` with
DDL/DML/statements disabled):

* DDL and DML,
* `SET`,
* `COPY`,
* file-path table references.

Isolation therefore does not depend on any predicate in the SQL.

## 3. Access-path selection (per table scan)

Each scan of `logs`, `spans`, or `metrics` runs these steps:

1. **Snapshot.** Take the committed memtable batches and segment handles of
   `(tenant, signal)`.
2. **Time bounds.** Derive `[lo, hi]` from filters on the signal's time column.
3. **Trace ids** (spans and logs only). Derive a finite set of trace ids, if the
   filters force one.
4. **Segment pruning.** Keep a segment only if it overlaps `[lo, hi]` and, when trace
   ids are known, its trace filter may contain at least one of them.
5. **Plan.** Union a memory scan of the memtable batches with a Parquet scan of the
   surviving segments.
6. **Re-check.** DataFusion re-applies all filters above the scan.

```text
scan(projection, filters, limit):
  # committed memtable batches + segment handles
  snapshot = engine.snapshot(tenant, signal)

  # Time bounds implied by filters on the signal's time column.
  # Recognized: =, <, <=, >, >=, BETWEEN on timestamp literals.
  # AND-combined; OR is ignored. A missing bound means "unbounded".
  lo, hi = time_bounds(filters)

  # Trace ids, if the filters force trace_id into a finite literal set
  # (=, IN, AND). Otherwise ids = NONE, meaning "no trace-id constraint".
  ids = trace_ids(filters)

  segments = []
  for s in snapshot.segments:
      # closed intervals [s.min_time, s.max_time] and [lo, hi] overlap
      overlaps_time = (s.max_time >= lo) and (s.min_time <= hi)

      if ids is NONE:
          may_have_trace = true
      else:
          may_have_trace = false
          for id in ids:
              if s.trace_filter.may_contain(id):
                  may_have_trace = true

      if overlaps_time and may_have_trace:
          segments.append(s)

  for s in segments:                      # before any Parquet byte is read
      file = s.verified_file()            # length + CRC32C vs the manifest,
                                          # once per segment instance
      on mismatch: fail the query (corruption error, no partial result)

  plan = Union(
           MemoryScan(snapshot.mem, projection),                     # if any
           ParquetScan(segments, projection, predicate = AND(filters),
                       row-group stats + page index + bloom filters
                       + row-level filter pushdown, limit,
                       reads served from the verified files))       # if any

  # DataFusion re-applies all filters above the scan (pushdown = Inexact)
```

**Checksum before decode.** The Parquet decoder can panic, spin for seconds
or request gigabytes on malformed input (`docs/fuzzing.md`, RISKS R-35), so
corrupt bytes must never reach it. `SegmentHandle::verified_file` opens the
segment, reads it once through that descriptor while computing CRC32C, and
caches the open file only if length and checksum match the manifest. The
cache belongs to that segment instance: a new handle (after a restart, or
for a compaction output) checks again. DataFusion reads Parquet through an
object store; the query session registers a store (`verified_store`) that
serves every read with a positioned read on the verified file, so the
footer and pages come from the bytes that were checked, even if the path is
replaced afterwards. The first query touching a segment pays one full read
of it per process.

### Pruning pipeline

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  F["SQL filters"] --> TB["Time bounds lo, hi<br/>from the time column"]
  F --> TI["Trace-id set<br/>or none"]
  SN["Snapshot: memtable<br/>batches<br/>+ segment handles"] --> SEG["Segments in snapshot"]
  SN --> MEM["Committed memtable<br/>batches"]
  SEG --> P1{"Time range overlaps<br/>lo, hi?"}
  TB --> P1
  P1 -->|"no"| D1["Skip segment"]
  P1 -->|"yes"| P2{"Trace ids known?"}
  TI --> P2
  P2 -->|"no"| KEEP["Keep segment"]
  P2 -->|"yes"| P3{"Trace filter may<br/>contain any id?"}
  P3 -->|"no"| D2["Skip segment"]
  P3 -->|"yes"| KEEP
  KEEP --> V{"Length and CRC32C<br/>match the manifest?"}
  V -->|"no"| X["Fail the query:<br/>corruption error"]
  V -->|"yes"| PQ["ParquetScan:<br/>row-group stats,<br/>page index, bloom<br/>filters,<br/>row-level filter<br/>pushdown"]
  MEM --> MS["MemoryScan"]
  PQ --> U["Union"]
  MS --> U
  U --> RF["DataFusion<br/>re-applies all<br/>filters"]
```

### Indexed access vs. scan

There is no cost-based choice to make yet:

* The pruning steps are each cheap metadata checks that never remove matching data, so
  they always run.
* Whatever survives is scanned with Parquet-level pruning.
* The trace filter probe costs one in-memory hash probe per segment in the time range
  (plus a one-time sidecar load).

When the number of segments in range grows such that probes dominate (ADR-0004), the
planned change is a global trace-id index consulted first, with a fallback to filter
probes.

## 4. Resource controls

| Control | Mechanism | Failure seen by client |
|---|---|---|
| Concurrency | Semaphore (`max_concurrent_queries`), non-blocking acquire | 429 / `Overloaded` |
| Operator reservations | Per-query `FairSpillPool` and shared query limit (1) | 429 with `Retry-After: 1` for contention; 400 if the query cannot fit alone |
| Time | `tokio::time::timeout` (2) | 408 / `Timeout` |
| Result size | Streaming collection aborts after `max_result_rows` | 413 / `TooManyRows` |

1. Operators can spill before the server classifies the final error. A
   request for more memory must fit **together with all bytes already held
   by that session** under both limits and the local spill policy. If it
   fits alone but competing reservations leave insufficient room, retrying
   unchanged can succeed. A refusal that an operator handles by spilling
   does not mark the rest of the query as overloaded.
2. Dropping the stream cancels DataFusion tasks.

### 4.1 Reservation ownership and lifetime

`vraxelith_server::start` creates one `QueryEngine` in `AppState`. SQL and
trace-by-ID share it: `trace` validates the ID and calls `sql`. Each call
acquires a slot and builds a fresh session, `RuntimeEnv`, catalog and
verified segment store. The runtime receives a DataFusion `MemoryPool`
adapter with its own `FairSpillPool` and the engine's shared ledger. There
is no process singleton. Independently constructed embedded engines have
independent budgets. Plans in a reused embedded session also share that
session's local limit.

`try_grow` checks the per-session sum against both limits and asks DataFusion
to enforce local spill shares. It rolls back the local grant if shared space
is unavailable, otherwise recording the grant under the same lock. No
partial grant is visible on failure. No lock spans execution, disk I/O
or an await. The local sum matters when another spillable consumer joins
after an earlier one has already taken more than its new share.

The operator's `MemoryReservation` holds the pool via its registration.
Splitting a reservation transfers bytes, not a new grant. Shrink, free
and final drop return bytes to both budgets. Dropping a session, timing
out or cancelling does not reset the ledger: any surviving tasks still
own their reservations until they drop them. A later query can reuse
space immediately upon release.

**Limit of enforcement.** DataFusion 55.2.0 requires `MemoryPool::grow`
to succeed, unlike `try_grow`. Some joins use it for already-allocated
state, e.g. a nested-loop fallback's first batch. These notifications can
temporarily exceed either limit. Count the full amount, including in the
peak, block further discretionary growth against that debt and signal the
offending `sql`/`trace` call to stop with a resource error. A zero-byte
notification changes no balance or signal, even during an overrun. Cancellation
is cooperative, not preemptive. Direct callers of `session()` manage
execution themselves. This is a limit on **fallible grants**, not a hard
bound on every allocation or RSS.

**What is not another grant.** A memory scan does not reserve the
memtable's input again. Shared inputs remain in the storage ledger through
publication until the last view drops. DataFusion operators may reserve
estimates for their working sets, including batches they buffer; these
claims are not disjoint physical allocations. Do not add them to heap
measurements. Planning, snapshot metadata, Parquet decode buffers,
collected results and JSON encoding can allocate outside both budgets.

### 4.2 Tenant scheduling is a separate decision

The aggregate limit is first-come, first-served. `FairSpillPool` apportions
space among a session's spillable **operators**, not tenants. Several
queries from one tenant can leave a later tenant with too little memory
even when slots are free. The [overlap experiment](../../bench-results/2026-12-15-query-pool/README.md)
shows this directly. Guaranteeing headroom would require a policy for
reserving capacity or queueing queries, including when to let others
borrow idle shares and how to handle outstanding grants. This change
does not introduce such a policy.

## 5. Example plans

**Trace lookup.** `SELECT * FROM spans WHERE trace_id = '...'` over 5 segments in
range:

* The plan contains a `DataSourceExec` listing 1 Parquet file.
* The others were eliminated by their trace filters.
* The predicate is pushed down.
* Test: `trace_lookup_finds_spans_in_segments_and_memtable`.

**Time range.** `SELECT count(*) FROM spans WHERE start_time >= ... AND start_time < ...`
covering one hour of four:

* One file is scanned.
* Test: `time_range_queries_are_correct_and_pruned`. It also checks the count against
  an unprunable formulation of the same predicate.
