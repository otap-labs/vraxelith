# Vraxelith Architecture

This is the in-depth architecture guide. The README has a one-picture overview;
this document explains the system layer by layer, then shows how the
architecture grew phase by phase (see `PLAN.md`).

For the reasoning behind each choice, see `docs/architecture-evaluation.md`
and the ADRs in `docs/adr/`. For byte-level and algorithm detail, see
`docs/design/`.

## Summary

- **Single node, single process.** One `vraxelith` server owns one data
  directory on local disk. Distribution is planned (Phase 8), not built.
- **Write path:** OTLP request -> auth -> convert to Arrow -> WAL (fsync,
  group commit) -> in-memory memtable -> acknowledge.
- **Storage:** memtables are flushed to sorted, compressed **Parquet
  segments**; a checksummed **manifest** lists the live segments and is
  replaced atomically.
- **Read path:** SQL -> DataFusion over a consistent snapshot (memtables +
  segments), with time and trace-id pruning.
- **Background:** one maintenance loop flushes, compacts (size-tiered within
  a time partition) and applies retention (drops whole segments).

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
flowchart TB
    subgraph api["API layer (vraxelith-server)"]
        grpc["OTLP gRPC<br/>(tonic)"]
        http["HTTP<br/>(axum)"]
        auth["Auth + TLS<br/>API key -> tenant, roles"]
    end

    subgraph model["Model (vraxelith-model)"]
        conv["OTLP -> Arrow<br/>validate, partial success"]
    end

    subgraph storage["Storage engine (vraxelith-storage)"]
        eng["Engine.ingest"]
        mem["Memtables<br/>per tenant + signal"]
        flush["Flush<br/>sort, partition, encode"]
        maint["Maintenance loop<br/>flush, compact, retention"]
    end

    walc["WAL (vraxelith-wal)<br/>CRC32C, group commit, fsync"]

    subgraph query["Query (vraxelith-query)"]
        df["DataFusion<br/>TelemetryTable + pruning"]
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
    maint --> flush
    maint --> sg
    maint --> mf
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
| Maintenance | Flush, compaction, retention | `vraxelith-storage` |
| Query engine | SQL over `logs`, `spans`, `metrics`; pruning; limits | `vraxelith-query` |

---

## 3. Crates

```mermaid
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
    W-->>E: committed
    E-->>S: ok
    S-->>C: success (or partial success with rejected count)
```

Key properties:

| Property | How it is achieved |
|---|---|
| Durable acknowledgement | Reply only after the WAL record is fsynced (`wal_sync = always`, the default) |
| Throughput | Group commit: one fsync covers many concurrent requests |
| No dirty reads | Queries only see memtable entries with `seq <= committed_seq` |
| Ordering | A short `ingest_order` lock assigns the sequence number and inserts into the memtable together |
| Backpressure | Memtable hard limit -> retryable `RESOURCE_EXHAUSTED` / HTTP 429 |
| Bad records | Rejected per record and reported via OTLP partial success; the rest is stored |

### 4.2 Memtable life cycle

```mermaid
stateDiagram-v2
    [*] --> Active: first row for (tenant, signal)
    Active --> Frozen: size >= memtable_flush_bytes<br/>or age >= memtable_max_age
    Frozen --> Flushed: segments written and<br/>MANIFEST published
    Flushed --> [*]: removed from memory,<br/>WAL truncated up to the floor
```

Queries read both active and frozen memtables, so data is queryable from the
moment it is durable.

### 4.3 Flush: memtable -> Parquet segment

```mermaid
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
    Q->>E: snapshot(tenant, signal)
    E-->>Q: committed memtable batches + segment handles
    Q->>Q: prune segments by time range and trace-id filter
    Q->>P: scan surviving segments (row-group stats, page index, bloom)
    P-->>Q: Arrow batches
    Q-->>H: rows (bounded by limits)
    H-->>U: JSON result
```

### 5.2 Pruning pipeline

```mermaid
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
| Memory per query | Spill or fail ("Resources exhausted") |
| Time per query | Cancelled (HTTP 408) |
| Result rows | Aborted (HTTP 413) |

---

## 6. Storage layout

```mermaid
flowchart TD
    root["data_dir/"] --> lock["LOCK<br/>exclusive flock"]
    root --> man["MANIFEST<br/>checksummed JSON: live segments,<br/>flushed_seq per stream"]
    root --> wal["wal/"]
    root --> seg["segments/"]
    wal --> wf["00000000000000000001.wal<br/>named by first sequence number"]
    seg --> ten["tenant/"]
    ten --> sig["signal/"]
    sig --> pq["0000000000000017.parquet<br/>immutable segment"]
    sig --> tf["0000000000000017.tfilter<br/>trace-id filter (spans, logs)"]
```

| File | Format | Mutable? |
|---|---|---|
| WAL files | Custom: 32-byte header (`VRXWAL`), records with CRC32C | Append-only, deleted when fully flushed |
| Segments | Standard Apache Parquet | Immutable |
| Trace filters | Custom binary (`VRXTFLT1`), binary fuse filter | Immutable |
| MANIFEST | Checksummed JSON, replaced via tmp + fsync + rename | Replaced atomically |
| LOCK | Empty file held with `flock` | - |

Segments are plain Parquet, so external tools (DuckDB, Spark, pyarrow) can
read them. Only files listed in the MANIFEST are live.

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

One maintenance task runs per engine. It wakes on a timer or when ingest
signals that a memtable should be flushed.

```mermaid
flowchart TD
    wake["Wake: timer tick or<br/>flush_needed signal"] --> stop{"closing or<br/>fatal error?"}
    stop -->|"yes"| exit["exit loop"]
    stop -->|"no"| fl["flush frozen / due memtables"]
    fl -->|"error"| wake
    fl --> cp["compact: merge groups of small<br/>segments in a time partition"]
    cp --> rt{"60 s since last<br/>retention?"}
    rt -->|"yes"| ret["retention: publish manifest<br/>without expired segments"]
    rt -->|"no"| wake
    ret --> wake
```

| Task | Rule |
|---|---|
| Compaction | Size-tiered: when `(stream, partition, level)` has `min_segments` (default 4) segments, merge the oldest (up to `max_input_bytes`) into one at `level + 1` |
| Retention | Drop segments whose `max_time` is older than `now - retention(signal)` |
| Safe deletion | Files are deleted only after the last query holding them finishes |

Flush, compaction, retention and backup are serialized by one manifest mutex,
so each publishes a consistent manifest.

---

## 8. Recovery

What happens at startup, including after a crash or `kill -9`.

```mermaid
flowchart TD
    a["flock LOCK"] -->|"held by another process"| x1["fail"]
    a --> b["delete MANIFEST.tmp"]
    b --> c["load MANIFEST (verify CRC32C)"]
    c --> d["delete segment files not in MANIFEST"]
    d --> e["scan WAL: CRC, lengths, sequence continuity"]
    e -->|"torn tail of last file"| t["truncate tail<br/>(never acknowledged)"]
    e -->|"corruption elsewhere"| x2["refuse to start"]
    e --> r["replay records with<br/>seq > flushed_seq of their stream"]
    t --> r
    r --> s["fsync WAL, start serving"]
```

The guarantee: every acknowledged record is present exactly once after
restart (process crash). Power-loss durability is not yet verified (RISKS
R-01).

---

## 9. Tenancy and security

```mermaid
flowchart LR
    req["Request<br/>Authorization: Bearer key<br/>x-tenant-id (optional)"] --> tls["TLS<br/>(if configured)"]
    tls --> keys{"API keys<br/>configured?"}
    keys -->|"no (dev mode)"| dev["tenant = x-tenant-id<br/>or default, all roles"]
    keys -->|"yes"| look["hash key, look up<br/>tenant + roles"]
    look -->|"missing or unknown key"| r401["HTTP 401 /<br/>UNAUTHENTICATED"]
    look -->|"x-tenant-id differs<br/>from key's tenant"| r403["HTTP 403 /<br/>PERMISSION_DENIED"]
    look -->|"role missing"| r403
    look --> ok["principal: tenant + roles"]
    dev --> ok
    ok --> route["Ingest / Query / Admin<br/>handler, scoped to tenant"]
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
flowchart LR
    subgraph tokio["Tokio runtime"]
        g["gRPC server task"]
        h["HTTP server task"]
        m["Maintenance task"]
        q["DataFusion query tasks"]
    end
    subgraph blocking["Tokio blocking pool"]
        io["Flush / compaction /<br/>retention / backup I/O"]
    end
    wt["WAL writer<br/>(dedicated OS thread)"]
    g --> wt
    h --> wt
    m --> io
```

| Shared state | Protection |
|---|---|
| Memtables and segment lists | `parking_lot::RwLock`, held only for in-memory updates |
| Sequence assignment + memtable insert | Short `ingest_order` mutex (no I/O inside) |
| Manifest changes | Async manifest mutex (one publisher at a time) |
| Readers | Snapshots of `Arc`-shared Arrow batches and segment handles; never block ingest |

---

## 11. Architecture by phase

How the architecture was built up, following `PLAN.md`. Phases 0-1 produced
decisions; phases 2-7 added the code shown above; phase 8 is the planned
distributed design.

```mermaid
flowchart LR
    p0["0 Research"] --> p1["1 Requirements +<br/>architecture choice"]
    p1 --> p2["2 Vertical slice"]
    p2 --> p3["3 Reliable engine"]
    p3 --> p4["4 Indexing +<br/>query pruning"]
    p4 --> p5["5 Signal<br/>completeness"]
    p5 --> p6["6 Security +<br/>operations"]
    p6 --> p7["7 Benchmarks"]
    p7 --> p8["8 Distributed<br/>(planned)"]
    p8 --> p9["9 Commercial<br/>readiness"]
```

| Phase | Status | Architectural result |
|---|---|---|
| 0 | Done | Research on papers, existing systems, storage engines |
| 1 | Done | Requirements; Candidate D selected |
| 2 | Done | End-to-end slice: OTLP -> WAL -> memtable -> Parquet -> SQL |
| 3 | Mostly done | Crash safety: manifest commit point, recovery, compaction, retention |
| 4 | Started | Time pruning, trace-id filters, Parquet pushdown |
| 5 | Partial | All OTLP data types stored in three tables |
| 6 | Partial | TLS, API keys, tenancy, audit, metrics, backup, verify |
| 7 | Started | In-process benchmark harness |
| 8 | Not started | Object storage + replication (design below is a plan) |
| 9 | Not started | No architectural change expected |

### Phase 0-1: from research to Candidate D

```mermaid
flowchart LR
    res["Research<br/>papers, systems,<br/>storage engines"] --> req["Requirements<br/>workloads, SLOs"]
    req --> a["A: Loom-style<br/>append-only<br/>2.80"]
    req --> b["B: Columnar<br/>segments<br/>4.05"]
    req --> c["C: Hybrid<br/>engine<br/>3.80"]
    req --> d["D: Columnar segments +<br/>Loom-style write path<br/>4.30 (selected)"]
```

D keeps ingest cheap (no per-record indexing) and pays for sorting, encoding
and filters once, at flush time. Details: `docs/architecture-evaluation.md`.

### Phase 2: vertical slice

The smallest end-to-end path that survives a restart.

```mermaid
flowchart LR
    otlp["OTLP"] --> wal["WAL"] --> mem["Memtable"] --> pq["Parquet<br/>segment"] --> sql["SQL<br/>(DataFusion)"]
    mem --> sql
```

### Phase 3: reliable single-node engine

Adds the pieces that make crashes safe and keep disk use bounded.

```mermaid
flowchart LR
    mem["Memtables"] --> fl["Flush"]
    fl --> seg["Segments"]
    fl --> man["MANIFEST<br/>atomic publish"]
    man --> trunc["WAL truncation<br/>per-stream flushed_seq"]
    seg --> comp["Compaction"]
    seg --> ret["Retention"]
    comp --> man
    ret --> man
    rec["Recovery on startup:<br/>orphan cleanup + WAL replay"] -.-> man
    lock["LOCK file:<br/>one process per data_dir"] -.-> rec
```

Verified by crash-injection tests at 8 points and repeated `kill -9` under
load (`docs/design/storage-engine.md` Section 7).

### Phase 4: indexing and query pruning

```mermaid
flowchart LR
    fl["Flush"] --> stats["Parquet stats +<br/>page index"]
    fl --> bloom["Parquet bloom filters<br/>trace_id, span_id"]
    fl --> fuse["Per-segment binary fuse<br/>trace filter (sidecar)"]
    q["Query"] --> tp["Time pruning<br/>(segment min/max time)"]
    q --> fp["Trace-id pruning<br/>(fuse filter probe)"]
    q --> pd["Parquet pushdown<br/>(stats, page index, bloom)"]
    stats -.-> pd
    bloom -.-> pd
    fuse -.-> fp
```

Open question (ADR-0004): trace-by-id cost at 10^3-10^4 segments per time
range; a global trace-id index is the planned fallback.

### Phase 5: signals and tables

```mermaid
flowchart LR
    l["OTLP LogRecord"] --> logs[("logs<br/>1 row per log record")]
    s["OTLP Span"] --> spans[("spans<br/>1 row per span,<br/>events + links nested")]
    m["OTLP metric data point<br/>gauge, sum, histogram,<br/>exp. histogram, summary"] --> metrics[("metrics<br/>1 row per data point,<br/>series_id")]
```

Column-level detail: `docs/design/data-model.md`.

### Phase 6: security and operations

```mermaid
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

### Phase 7: benchmarking

```mermaid
flowchart LR
    gen["Synthetic generator<br/>(vraxelith-model synth)"] --> h["vraxelith-bench<br/>harness"]
    h -->|"Engine::ingest<br/>(in-process)"| e["Storage engine"]
    h -->|"QueryEngine::sql"| q["Query engine"]
    h --> out["bench-results/<br/>JSON + logs"]
```

The harness is in-process, so network, gRPC decoding and auth costs are not
measured yet. Competitor comparisons have not been run (`BENCHMARKS.md`).

### Phase 8: distributed (planned, not built)

The intended direction from `PLAN.md` step 17. This diagram is a plan, not
the current system.

```mermaid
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
| OTLP protocol behaviour | `docs/design/otlp.md` |
| Query planning and limits | `docs/design/query.md` |
| Running the server | `docs/operations.md` |
| Building and contributing | `docs/developer-guide.md` |
| Status, risks, plan | `STATUS.md`, `RISKS.md`, `PLAN.md` |
