# Vraxelith Architecture

This is the in-depth architecture guide. The README has a one-picture overview;
this document explains the system layer by layer, then shows how the
architecture grew phase by phase (see `PLAN.md`).

For the reasoning behind each choice, see `docs/architecture-evaluation.md`
and the ADRs in `docs/adr/`. For byte-level and algorithm detail, see
`docs/design/`.

## Summary

- **Single node, single process.** One `vraxelith` server owns one data
  directory on local disk. Distribution is planned (milestone 8+), not
  built.
- **Write path:** OTLP request -> auth -> convert to Arrow -> WAL (fsync,
  group commit) -> in-memory memtable -> acknowledge.
- **Storage:** memtables are flushed to sorted, compressed **Parquet
  segments**; a checksummed **manifest** lists the live segments and is
  replaced atomically.
- **Read path:** SQL -> DataFusion over a consistent snapshot of each table
  (memtables + segments), with time and trace-id pruning. Snapshots are per
  table scan, not per query (RISKS R-31).
- **Background:** two workers. The flush worker writes memtables to
  segments. The compaction worker merges segments (size-tiered within a
  time partition) and applies retention (drops whole segments). Both
  prepare files at the same time and take turns publishing to the manifest.

## Contents

- [1. System context](#1-system-context)
- [2. Components](#2-components)
- [3. Crates](#3-crates)
- [4. Write path](#4-write-path)
- [5. Read path](#5-read-path)
- [6. Storage layout](#6-storage-layout)
- [7. Background maintenance](#7-background-maintenance)
- [8. Recovery](#8-recovery)
- [9. Tenancy and security](#9-tenancy-and-security)
- [10. Runtime model](#10-runtime-model)
- [11. Architecture by phase](#11-architecture-by-phase)
- [12. Where to go next](#12-where-to-go-next)

---

## 1. System context

Who talks to Vraxelith and what it depends on.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    sdk["OTel SDKs /<br/>OTel Collector"] -->|"OTLP gRPC :4317<br/>OTLP HTTP :4318"| vx["vraxelith server"]
    user["Users, dashboards,<br/>scripts"] -->|"SQL, trace-by-id<br/>(HTTP)"| vx
    ops["Operators"] -->|"/admin, /metrics,<br/>/health, CLI"| vx
    prom["Prometheus"] -->|"scrape /metrics"| vx
    vx --> disk[("Local disk<br/>data_dir")]
```

| Actor | Interface | Purpose |
|---|---|---|
| OTel SDKs / Collector | OTLP gRPC and OTLP HTTP (protobuf) | Send logs, traces, metrics |
| Users / tools | `POST /api/v1/query`, `GET /api/v1/traces/{trace_id}` | Query data |
| Operators | `/admin/stats`, `/admin/verify`, `/admin/backup`, CLI | Operate the node |
| Monitoring | `/metrics` (Prometheus text), `/health/live`, `/health/ready` | Observe the node |

CLI subcommands of the `vraxelith` binary: `serve`, `check-config`, `verify`,
`gen-key`, `hash-key` (see `docs/operations.md`).

---

## 2. Components

Everything inside one process, and how data moves between the parts.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TB
    subgraph api["API layer<br/>(vraxelith-server)"]
        grpc["OTLP gRPC<br/>(tonic)"]
        http["HTTP<br/>(axum)"]
        auth["Auth + TLS<br/>API key -> tenant,<br/>roles"]
    end

    subgraph model["Model<br/>(vraxelith-model)"]
        conv["OTLP -> Arrow<br/>validate, partial<br/>success"]
    end

    subgraph storage["Storage engine<br/>(vraxelith-storage)"]
        eng["Engine.ingest"]
        mem["Memtables<br/>per tenant + signal"]
        flush["Flush<br/>sort, partition,<br/>encode"]
        fw["Flush worker"]
        cw["Compaction worker<br/>merge, retention"]
    end

    walc["WAL (vraxelith-wal)<br/>CRC32C, group<br/>commit, fsync"]

    subgraph query["Query<br/>(vraxelith-query)"]
        df["DataFusion<br/>TelemetryTable +<br/>pruning"]
    end

    subgraph disk["data_dir"]
        wf[("wal/")]
        sg[("segments/")]
        mf[("MANIFEST")]
    end

    grpc --> auth
    http --> auth
    auth -->|"ingest"| conv --> eng
    eng --> walc --> wf
    eng --> mem --> flush --> sg
    flush -->|"atomic publish"| mf
    fw --> flush
    cw -->|"merge"| sg
    cw -->|"atomic publish"| mf
    auth -->|"query"| df
    df -->|"snapshot"| mem
    df -->|"snapshot"| sg
```

| Component | Responsibility | Crate |
|---|---|---|
| OTLP gRPC / HTTP | Decode requests, enforce size limits, map errors to OTLP codes | `vraxelith-server` |
| Auth + TLS | Resolve API key to tenant and roles; TLS on both listeners | `vraxelith-server` |
| Converter | OTLP protobuf -> Arrow rows; count rejected records | `vraxelith-model` |
| WAL | Durable, ordered log; one record per accepted request | `vraxelith-wal` |
| Memtables | Recent rows as Arrow batches, per (tenant, signal) | `vraxelith-storage` |
| Flush | Sort, split by time partition, write Parquet + trace filter | `vraxelith-storage` |
| Manifest | Checksummed list of live segments + per-stream `flushed_seq` | `vraxelith-storage` |
| Maintenance workers | Flush worker: flush due memtables. Compaction worker: merge segments, apply retention | `vraxelith-storage` |
| Query engine | SQL over `logs`, `spans`, `metrics`; pruning; limits | `vraxelith-query` |

---

## 3. Crates

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
    server["vraxelith-server<br/>(binary: vraxelith)"] --> query["vraxelith-query"]
    server --> storage["vraxelith-storage"]
    server --> model["vraxelith-model"]
    bench["vraxelith-bench"] --> query
    bench --> storage
    bench --> model
    query --> storage
    query --> model
    storage --> wal["vraxelith-wal"]
    storage --> model
```

- `vraxelith-wal` has no dependency on the rest of the system: it stores
  opaque payloads.
- `vraxelith-model` owns the schemas and the OTLP -> Arrow conversion, so
  storage and query agree on one definition of each table.
- `vraxelith-server` is the only crate that knows about network protocols and
  authentication.

---

## 4. Write path

### 4.1 One ingest request

```mermaid
sequenceDiagram
    autonumber
    participant C as OTLP client
    participant S as Server (gRPC/HTTP)
    participant A as Auth
    participant M as Model (convert)
    participant E as Engine
    participant W as WAL writer thread
    participant T as Memtable
    C->>S: Export(logs / traces / metrics)
    S->>S: size limit, decompress, decode protobuf
    S->>A: authorize(key, tenant header, role=Ingest)
    A-->>S: tenant
    S->>M: convert to Arrow, validate
    M-->>S: rows + rejected count
    S->>E: ingest(tenant, request, rows)
    E->>W: submit(payload), assigns seq
    E->>T: push(seq, rows)
    W->>W: batch queued records, write + fsync
    W->>W: advance synced watermark (wal/SYNCED), fsync
    W-->>E: committed
    E-->>S: ok
    S-->>C: success (or partial success with rejected count)
```

Key properties:

| Property | How it is achieved |
|---|---|
| Durable acknowledgement | Reply only after the WAL record is fsynced and covered by the synced watermark (`wal_sync = always`, the default) |
| Throughput | Group commit: one fsync covers many concurrent requests |
| No dirty reads (default) | Queries only see memtable entries with `seq <= committed_seq`; see note below |
| Ordering | A short `ingest_order` lock assigns the sequence number and inserts into the memtable together |
| Backpressure | Memtable hard limit -> retryable gRPC `UNAVAILABLE` / HTTP 503 with `Retry-After: 1` (see [`otlp.md`](design/otlp.md#responses-by-situation)) |
| Bad records | Rejected per record and reported via OTLP partial success; the rest is stored |

### 4.2 Memtable life cycle

```mermaid
stateDiagram-v2
    [*] --> Active: first row for (tenant, signal)
    Active --> Frozen: size >= memtable_flush_bytes<br/>or age >= memtable_max_age
    Frozen --> Flushed: segments written and<br/>MANIFEST published
    Flushed --> [*]: removed from memory,<br/>WAL truncated up to the floor
```

Note on visibility: with the default `wal_sync = "always"`, `committed_seq`
is the highest fsynced record, so visible == durable. With `interval` (or the
WAL-level `Never`), `committed_seq` is the highest **written** record:
queries can see records that are not yet fsynced and that an OS crash or
power loss can lose (RISKS R-32).

Queries read both active and frozen memtables, so data is queryable from the
moment it is committed (durable, with the default policy).

### 4.3 Flush: memtable -> Parquet segment

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    fz["Frozen memtable"] --> cat["Concatenate<br/>Arrow batches"]
    cat --> split["Split by<br/>time partition"]
    split --> sort["Sort by<br/>signal sort key"]
    sort --> pq["Write Parquet<br/>(tmp, fsync, rename)"]
    sort --> tf["Write trace filter<br/>(tmp, fsync, rename)"]
    pq --> pub["Publish MANIFEST<br/>(commit point)"]
    tf --> pub
    pub --> trunc["Truncate WAL"]
```

Sort keys (chosen so related rows sit together and compress well):

| Signal | Table | Sort key |
|---|---|---|
| Logs | `logs` | `(service_name, timestamp)` |
| Traces | `spans` | `(trace_id, start_time)` |
| Metrics | `metrics` | `(metric_name, series_id, timestamp)` |

Parquet settings: zstd (level 3 by default), 64K-row row groups, 8K-row data
pages, page-level statistics, the sort order recorded in the file, and
split-block bloom filters on id columns. Encodings are the Parquet writer
defaults (dictionary + RLE, plain fallback); delta encodings are not enabled.

---

## 5. Read path

### 5.1 One SQL query

```mermaid
sequenceDiagram
    autonumber
    participant U as Client
    participant H as HTTP /api/v1/query
    participant A as Auth
    participant Q as QueryEngine
    participant E as Engine
    participant P as Parquet files
    U->>H: POST SQL
    H->>A: authorize(role=Query)
    A-->>H: tenant
    H->>Q: session(tenant) - only logs, spans, metrics of this tenant
    Q->>Q: plan SQL (read-only, no DDL/DML/COPY)
    Q->>E: snapshot(tenant, signal) - once per table scan
    E-->>Q: committed memtable batches + segment handles
    Q->>Q: prune segments by time range and trace-id filter
    Q->>P: scan surviving segments (row-group stats, page index, bloom)
    P-->>Q: Arrow batches
    Q-->>H: rows (bounded by limits)
    H-->>U: JSON result
```

Snapshots are taken **per table scan**, not per query. Each table's snapshot
is consistent, but a query that reads several tables (for example a join of
`spans` and `logs`) may see them at slightly different points. Whether
cross-table queries should share one snapshot is PLAN step 22 (RISKS R-31).

### 5.2 Pruning pipeline

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    all["All segments of<br/>(tenant, table)"] -->|"time bounds<br/>from WHERE"| t["Segments overlapping<br/>the time range"]
    t -->|"trace_id = / IN<br/>(filter probe)"| f["Segments that may<br/>contain the trace"]
    f -->|"row-group stats,<br/>page index, bloom"| rg["Row groups / pages<br/>actually read"]
    rg --> ops["DataFusion operators<br/>(filters re-applied)"]
```

Every pruning step only removes data that cannot match, so results are exact
even when pruning is imperfect.

### 5.3 Query limits

| Limit | Behaviour when exceeded |
|---|---|
| Concurrent queries | Rejected immediately (HTTP 429) |
| Operator memory per query and across the server | Spill or fail: HTTP 429 for shared contention, 400 if the query cannot fit alone; [reservation limits](design/query.md#4-resource-controls) |
| Time per query | Cancelled (HTTP 408) |
| Result rows | Aborted (HTTP 413) |

---

## 6. Storage layout

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
    root["data_dir/"] --> lock["LOCK<br/>exclusive flock"]
    root --> man["MANIFEST<br/>checksummed JSON:<br/>live segments,<br/>flushed_seq per<br/>stream"]
    root --> wal["wal/"]
    root --> seg["segments/"]
    wal --> wf["00000000000000000001.wal<br/>named by first<br/>sequence number"]
    wal --> sy["SYNCED<br/>synced watermark, 2<br/>slots"]
    seg --> ten["tenant/"]
    ten --> sig["signal/"]
    sig --> pq["0000000000000017.parquet<br/>immutable segment"]
    sig --> tf["0000000000000017.tfilter<br/>trace-id filter<br/>(spans, logs)"]
```

| File | Format | Mutable? |
|---|---|---|
| WAL files | Custom: 32-byte header (`VRXWAL`), records with CRC32C | Append-only, deleted when fully flushed |
| `wal/SYNCED` | Custom: two 44-byte slots (`VRXSYNC1`) with CRC32C, 8 KiB | Slots overwritten alternately |
| Segments | Standard Apache Parquet | Immutable |
| Trace filters | Custom binary (`VRXTFLT1`), binary fuse filter | Immutable |
| MANIFEST | Checksummed JSON, replaced via tmp + fsync + rename | Replaced atomically |
| LOCK | Empty file held with `flock` | - |

Segments are plain Parquet, so external tools (DuckDB, Spark, pyarrow) can
read them. Only files listed in the MANIFEST are live. Each segment carries
its table schema version (`vraxelith.schema_version` metadata; currently 2).

The synced watermark records how far the active WAL segment is known to be
fsynced. Recovery uses it to tell a torn tail (truncated) from damage to
acknowledged records (reported). Recovery is conservative: any damaged
watermark slot (even if the other slot is valid and the log looks intact), or
a missing watermark next to a format-2 WAL segment with data, fails startup.
Details: `docs/design/storage-engine.md` and ADR-0002.

### Segment life cycle

```mermaid
stateDiagram-v2
    [*] --> Unpublished: flush or compaction writes files
    Unpublished --> Live: MANIFEST rename (commit point)
    Unpublished --> Deleted: crash - recovery deletes orphan
    Live --> Obsolete: compaction or retention publishes<br/>a manifest without it
    Obsolete --> Deleted: last reader drops its handle
    Deleted --> [*]
```

---

## 7. Background maintenance

Two workers run per engine, each on its own task, started by
`Engine::run_maintenance`:

- **Flush worker.** Wakes when a memtable freezes or gets its first row,
  at the oldest memtable's age deadline, when a compaction round ends with
  a flush due, and at least every tick. If a flush is due, it runs one
  flush pass.
- **Compaction worker.** Runs a compaction round when a flush publishes
  segments and every tick, then waits for the next wake. It applies
  retention every 60 s and never flushes.

Each worker prepares its files (decode, sort, write, `fsync`) outside the
manifest lock, so a flush is not held up by a long merge. Changes are then
published one at a time under that lock: store the new manifest, then
update the in-memory state.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
    subgraph fwk["Flush worker (flush_slot)"]
        fwake["Wake: memtable froze<br/>or got first row,<br/>age deadline, tick"] --> fprep["Prepare: sort,<br/>write and fsync<br/>segment files"]
    end
    subgraph cwk["Compaction worker (compaction_slot)"]
        cwake["Wake: flush published,<br/>tick"] --> cprep["Prepare: merge a<br/>group of small<br/>segments, fsync"]
        cprep --> ret["Every 60 s:<br/>retention"]
    end
    mem["Maintenance memory<br/>budget (1.5 GiB)"] -.->|"reserve before<br/>preparing"| fprep
    mem -.->|"reserve before<br/>preparing"| cprep
    fprep --> pub["Publication lock:<br/>store MANIFEST,<br/>update state<br/>(one change at a time)"]
    cprep --> pub
    ret --> pub
```

| Task | Rule |
|---|---|
| Flush | One pass at a time (`flush_slot`); frozen memtables are flushed oldest first per stream |
| Compaction | One round at a time (`compaction_slot`). Size-tiered: when `(stream, partition, level)` has `min_segments` (default 4) segments, merge the oldest (up to `max_input_bytes`) into one at `level + 1` |
| Retention | Drop segments whose `max_time` is older than `now - retention(signal)` |
| Memory | Flush and merge preparation reserve memory from one budget (`storage.maintenance_memory_bytes`, default 1.5 GiB) before they start. This bounds counted maintenance memory, not the process's RSS ([R-28](../RISKS.md#r-28)) |
| Publication | Every manifest change (flush, merge, retention) and a backup's copy happen under one lock, so each publishes a consistent manifest. Nothing waits for memory while holding it |
| Safe deletion | Files are deleted only after the last query holding them finishes |

`shutdown` wakes both workers and waits for them. A merge in progress
completes, and then a final flush runs. Details, invariants and tests:
[`docs/design/concurrent-flush-compaction.md`](design/concurrent-flush-compaction.md).

---

## 8. Recovery

What happens at startup, including after a crash or `kill -9`.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
    a["flock LOCK"] -->|"held by another process"| x1["fail"]
    a --> c["load MANIFEST<br/>(verify CRC32C)"]
    c -->|"segments with another<br/>schema version"| x3["refuse to start:<br/>IncompatibleSchema"]
    c --> p["read-only scan:<br/>decode every<br/>WAL payload"]
    p -->|"older converter<br/>version"| x3
    p --> b["delete MANIFEST.tmp"]
    b --> d["delete segment files<br/>not in MANIFEST"]
    d --> e["scan WAL: CRC,<br/>lengths, sequence<br/>continuity,<br/>synced watermark"]
    e -->|"torn tail of last file<br/>above the watermark"| t["truncate tail<br/>(never acknowledged)"]
    e -->|"damage below the watermark,<br/>damaged watermark slot<br/>or corruption elsewhere"| x2["refuse to start"]
    e --> r["replay records with<br/>seq > flushed_seq of<br/>their stream"]
    t --> r
    r --> s["fsync WAL, start<br/>serving"]
```

The guarantee: every acknowledged record is present exactly once after
restart (process crash), or recovery fails with an explicit corruption
error if acknowledged WAL records were damaged. Power-loss durability is not yet verified (RISKS
R-01).

The schema and converter checks (the first three steps after the lock) are read-only.
A refused start (`IncompatibleSchema`) therefore leaves every file name and byte of the
data directory unchanged (except `LOCK`, which is created if missing), so the previous build can still open it.

---

## 9. Tenancy and security

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    req["Request<br/>Authorization:<br/>Bearer key<br/>x-tenant-id<br/>(optional)"] --> tls["TLS<br/>(if configured)"]
    tls --> keys{"API keys<br/>configured?"}
    keys -->|"no (dev mode)"| dev["tenant = x-tenant-id<br/>or default, all<br/>roles"]
    keys -->|"yes"| look["hash key, look up<br/>tenant + roles"]
    look -->|"missing or unknown key"| r401["HTTP 401 /<br/>UNAUTHENTICATED"]
    look -->|"x-tenant-id differs<br/>from key's tenant"| r403["HTTP 403 /<br/>PERMISSION_DENIED"]
    look -->|"role missing"| r403
    look --> ok["principal: tenant +<br/>roles"]
    dev --> ok
    ok --> route["Ingest / Query /<br/>Admin<br/>handler, scoped to<br/>tenant"]
```

| Concept | Rule |
|---|---|
| Tenant | Bound to the API key; a client cannot pick another tenant |
| Roles | `Ingest`, `Query`, `Admin` |
| Isolation | Data is stored per tenant (`segments/<tenant>/...`, separate memtables); a query session only registers the caller's tables |
| SQL safety | Read-only: DDL, DML, `SET`, `COPY` and file-path tables are rejected |
| Secrets | Server config stores only key hashes (`hash-key`) |
| Audit | Structured audit log lines for queries, admin actions (verify, backup) and denied authorizations |

Not yet built: per-tenant quotas (RISKS R-10), encryption at rest (R-11,
delegate to volume encryption).

---

## 10. Runtime model

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    subgraph tokio["Tokio runtime"]
        g["gRPC server task"]
        h["HTTP server task"]
        fwt["Flush worker task"]
        cwt["Compaction worker task"]
        q["DataFusion query<br/>tasks"]
    end
    subgraph blocking["Tokio blocking pool"]
        io["Flush / compaction /<br/>retention / backup<br/>I/O"]
    end
    wt["WAL writer<br/>(dedicated OS<br/>thread)"]
    g --> wt
    h --> wt
    fwt --> io
    cwt --> io
```

| Shared state | Protection |
|---|---|
| Memtables and segment lists | `parking_lot::RwLock`, held only for in-memory updates |
| Sequence assignment + memtable insert | Short `ingest_order` mutex (no I/O inside) |
| Flush passes / compaction rounds | `flush_slot` / `compaction_slot`: one of each at a time, so a flush and a merge can prepare concurrently |
| Manifest changes | Async manifest mutex, the publication lock: one publisher at a time, taken last and only to publish |
| Readers | Snapshots of `Arc`-shared Arrow batches and segment handles; never block ingest |

---

## 11. Architecture by phase

How the architecture was built up, and what comes next, following
`PLAN.md`.

- Phases 0-1 produced decisions; phase 2 built the vertical slice.
- Work then started under the old phases 3-7 (diagrams below show what is
  built).
- After the 2026-11-14 external review, the remaining work is ordered into
  milestones 3A-8+. Milestone 8+ is the planned distributed design.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    p0["0 Research"] --> p1["1 Requirements +<br/>architecture choice"]
    p1 --> p2["2 Vertical slice"]
    p2 --> m3a["3A Storage<br/>correctness"]
    m3a --> m3b["3B OTel<br/>correctness"]
    m3b --> m4["4 Resource safety +<br/>performance"]
    m4 --> m5["5 Signal<br/>usability"]
    m5 --> m6["6 Operational<br/>release"]
    m6 --> m7["7 Competitive<br/>validation"]
    m7 --> m8["8+ Expansion<br/>(planned)"]
```

| Milestone | Status | Architectural result or change |
|---|---|---|
| 0 | Done | Research on papers, existing systems, storage engines |
| 1 | Done | Requirements; Candidate D selected |
| 2 | Done | End-to-end slice: OTLP -> WAL -> memtable -> Parquet -> SQL |
| 3A | In progress | Built: manifest commit point, recovery, compaction, retention, WAL synced watermark, table schema version + reader rule, disk-full/EIO handling tested at every write and publication step. Next: fuzzing, migrations |
| 3B | In progress | Built: typed attributes, complete resource/scope mapping, `series_id` v2, no-recorded-value points, `google.rpc.Status` HTTP errors (coverage: preservation matrix). Next: metrics correctness semantics |
| 4 | Started | Built: time pruning, trace-id filters, Parquet pushdown. Next: global memory budget, parallel flush |
| 5 | Not started | Shared query snapshot, metric functions, cross-signal workflows |
| 6 | Partial | Built: TLS, API keys, tenancy, audit, metrics, backup, verify. Next: soak, power loss, runbooks |
| 7 | Not started | Comparisons only; in-process benchmark harness exists |
| 8+ | Not started | Object storage + replication (design below is a plan) |

Commercialization readiness (old phase 9) is part of 8+; no architectural
change is expected.

Old phase -> milestone, for the diagrams below:

| Old phase | Diagram below | Continues in milestone |
|---|---|---|
| 3 | Reliable single-node engine | 3A |
| 4 | Indexing and query pruning | 4 |
| 5 | Signals and tables | 3B, 5 |
| 6 | Security and operations | 4 (tenant limits), 6 |
| 7 | Benchmarking | 4 (methodology), 7 |
| 8 | Distributed | 8+ |

### Phase 0-1: from research to Candidate D

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    res["Research<br/>papers, systems,<br/>storage engines"] --> req["Requirements<br/>workloads, SLOs"]
    req --> a["A: Loom-style<br/>append-only<br/>2.80"]
    req --> b["B: Columnar<br/>segments<br/>4.05"]
    req --> c["C: Hybrid<br/>engine<br/>3.80"]
    req --> d["D: Columnar segments<br/>+<br/>Loom-style write<br/>path<br/>4.30 (selected)"]
```

D keeps ingest cheap (no per-record indexing) and pays for sorting, encoding
and filters once, at flush time. Details: `docs/architecture-evaluation.md`.

### Phase 2: vertical slice

The smallest end-to-end path that survives a restart.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    otlp["OTLP"] --> wal["WAL"] --> mem["Memtable"] --> pq["Parquet<br/>segment"] --> sql["SQL<br/>(DataFusion)"]
    mem --> sql
```

### Phase 3: reliable single-node engine (now milestone 3A)

Adds the pieces that make crashes safe and keep disk use bounded.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    mem["Memtables"] --> fl["Flush"]
    fl --> seg["Segments"]
    fl --> man["MANIFEST<br/>atomic publish"]
    man --> trunc["WAL truncation<br/>per-stream<br/>flushed_seq"]
    seg --> comp["Compaction"]
    seg --> ret["Retention"]
    comp --> man
    ret --> man
    rec["Recovery on startup:<br/>orphan cleanup + WAL<br/>replay"] -.-> man
    lock["LOCK file:<br/>one process per<br/>data_dir"] -.-> rec
```

Verified by crash-injection tests at 8 points and repeated `kill -9` under
load (`docs/design/storage-engine.md` Section 7).

### Phase 4: indexing and query pruning (now milestone 4)

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    fl["Flush"] --> stats["Parquet stats +<br/>page index"]
    fl --> bloom["Parquet bloom<br/>filters<br/>trace_id, span_id"]
    fl --> fuse["Per-segment binary<br/>fuse<br/>trace filter<br/>(sidecar)"]
    q["Query"] --> tp["Time pruning<br/>(segment min/max<br/>time)"]
    q --> fp["Trace-id pruning<br/>(fuse filter probe)"]
    q --> pd["Parquet pushdown<br/>(stats, page index,<br/>bloom)"]
    stats -.-> pd
    bloom -.-> pd
    fuse -.-> fp
```

Open question (ADR-0004): trace-by-id cost at 10^3-10^4 segments per time
range; a global trace-id index is the planned fallback.

### Phase 5: signals and tables (now milestones 3B and 5)

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    l["OTLP LogRecord"] --> logs[("logs<br/>1 row per log record")]
    s["OTLP Span"] --> spans[("spans<br/>1 row per span,<br/>events + links<br/>nested")]
    m["OTLP metric data<br/>point<br/>gauge, sum,<br/>histogram,<br/>exp. histogram,<br/>summary"] --> metrics[("metrics<br/>1 row per data<br/>point,<br/>series_id")]
```

Column-level detail: `docs/design/data-model.md`. Exactly which OTLP fields
are preserved, transformed, rejected or omitted:
[`docs/design/otlp-preservation.md`](design/otlp-preservation.md). Typed
attributes, scope attributes on all tables and `schema_url` are stored since
milestone 3B ([ADR-0008](adr/0008-typed-attributes.md)).

### Phase 6: security and operations (now milestones 4 and 6)

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    subgraph sec["Security"]
        tls["TLS"]
        keys["API keys<br/>(hashed)"]
        ten["Tenant binding"]
        ro["Read-only SQL"]
        aud["Audit log"]
    end
    subgraph ops["Operations"]
        met["/metrics"]
        hl["/health/live,<br/>/health/ready"]
        bk["/admin/backup"]
        vf["/admin/verify,<br/>vraxelith verify"]
        st["/admin/stats"]
    end
    srv["vraxelith server"] --- sec
    srv --- ops
```

### Phase 7: benchmarking (now milestones 4 and 7)

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    gen["Synthetic generator<br/>(vraxelith-model<br/>synth)"] --> h["vraxelith-bench<br/>harness"]
    h -->|"Engine::ingest<br/>(in-process)"| e["Storage engine"]
    h -->|"QueryEngine::sql"| q["Query engine"]
    h --> out["bench-results/<br/>JSON + logs"]
```

The harness is in-process, so network, gRPC decoding and auth costs are not
measured yet (transport benchmarks: PLAN step 12). Competitor comparisons
have not been run (`BENCHMARKS.md`); they are milestone 7 and are not
release gates.

### Phase 8: distributed (planned, not built; now milestone 8+)

The intended direction from `PLAN.md` step 31. This diagram is a plan, not
the current system.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    c["OTLP clients"] --> ing["Ingesters<br/>WAL + memtables"]
    ing -->|"flush"| obj[("Object storage<br/>Parquet segments")]
    ing -->|"conditional-write<br/>(CAS) publish"| man[("Manifest")]
    qr["Queriers"] --> man
    qr --> obj
    u["Query clients"] --> qr
```

Planned order:

1. Object-storage segment tier with a conditional-write manifest (CAS).
2. Then a replication / sharding design for ingest, with its own ADRs and
   fault-injection acceptance tests.

Why the current design is ready for this: segments are immutable Parquet
files, the manifest is the single commit point, and queries already read
segments through DataFusion's `object_store` layer.

---

## 12. Where to go next

| Topic | Document |
|---|---|
| Why this architecture | `docs/architecture-evaluation.md`, `docs/adr/` |
| Storage engine internals, WAL format, failure scenarios | `docs/design/storage-engine.md` |
| Table schemas and OTLP mapping | `docs/design/data-model.md` |
| Field-by-field OTLP preservation | [`docs/design/otlp-preservation.md`](design/otlp-preservation.md) |
| OTLP protocol behaviour | `docs/design/otlp.md` |
| Query planning and limits | `docs/design/query.md` |
| Metric query semantics (expected answers, reference SQL) | `docs/design/metrics-semantics.md` |
| Running the server | `docs/operations.md` |
| Building and contributing | `docs/developer-guide.md` |
| Status, risks, plan | `STATUS.md`, `RISKS.md`, `PLAN.md` |
