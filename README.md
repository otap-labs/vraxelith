# Vraxelith

**Vraxelith** (*VRAK-seh-lith*) is a Rust-native database for OpenTelemetry
logs, traces, and metrics.

> **Status: pre-release, not production-ready.** See
> [`PRODUCTION_READINESS.md`](PRODUCTION_READINESS.md) for exactly what is
> implemented, tested, and benchmarked.

## Contents

- [What it is](#what-it-is)
- [Why another telemetry database?](#why-another-telemetry-database)
- [Architecture overview](#architecture-overview)
- [Quick start](#quick-start)
- [Repository map](#repository-map)
- [Development](#development)
- [About the name](#about-the-name)
- [Licence](#licence)

## What it is

| Area | What you get |
|---|---|
| **Ingest** | OTLP/gRPC and OTLP/HTTP (protobuf), gzip/zstd, partial success for invalid records, retryable backpressure |
| **Durability** | Checksummed write-ahead log with group commit; by default an OK response means the data was `fsync`ed |
| **Storage** | Per-tenant, per-signal time-partitioned Parquet segments (zstd, page statistics, bloom filters) |
| **Query** | SQL via Apache DataFusion over `logs`, `spans`, `metrics` |
| **Security** | TLS, API keys bound to tenants and roles, structural tenant isolation, read-only SQL, audit log |
| **Operations** | Prometheus metrics, JSON logs, online backup, integrity verification, graceful shutdown, Docker image |

A few more details:

- **Crash recovery** is tested with fault injection and repeated `kill -9`
  under load.
- **Storage maintenance**: size-tiered compaction and retention by whole
  segments.
- **Query performance and safety**: segment pruning by time and by per-segment
  trace-id filters, Parquet predicate pushdown, and per-query
  memory/time/concurrency/result limits.

## Why another telemetry database?

Most observability backends were built for one signal (Prometheus for
metrics, Loki for logs, Tempo for traces) or are general databases with an
OpenTelemetry schema layered on top. Vraxelith starts from OpenTelemetry
instead:

- **Goal: lossless OTel semantics.** Keep OTLP semantics (temporality,
  exemplars, histograms, resource/scope) instead of flattening them to fit
  another system's model. Since milestone 3B:
  - attribute values and log bodies keep their OTel type (lossless text plus
    a type-code map, [ADR-0008](docs/adr/0008-typed-attributes.md));
  - scope attributes are stored on all three tables;
  - resource and scope `schema_url` and dropped counts are stored.

  Remaining gaps (for example `Resource.entity_refs`, metric query
  semantics, OTLP/HTTP JSON) are listed in the
  [preservation matrix](docs/design/otlp-preservation.md).
- **One engine, all three signals.** One storage format, one SQL query
  layer, one operational model.
- **Fast trace-by-id on cheap storage.** Per-segment trace filters avoid a
  separate trace index service.
- **Durable by default.** With the default `wal_sync = "always"`, data is
  acknowledged and visible to queries only after `fsync`; crash recovery is
  tested with fault injection and `kill -9`. With `interval`, queries can
  see records that are not yet fsynced.
- **Open formats.** Data is stored as standard Parquet, readable by DuckDB,
  Spark or pyarrow.
- **Rust, single binary.** Predictable memory use and simple deployment.

> **Status:** pre-release. These are design goals; see
> [`BENCHMARKS.md`](BENCHMARKS.md) for what has been measured so far and
> [`RISKS.md`](RISKS.md) for known gaps (for example, metric aggregations
> need the reference SQL in
> [`docs/design/metrics-semantics.md`](docs/design/metrics-semantics.md)
> until query functions land, R-08). No competitor benchmarks yet.
> Priorities are in [`PLAN.md`](PLAN.md).
> Background: [`docs/research/competitive-analysis.md`](docs/research/competitive-analysis.md).

## Architecture overview

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    otlp["OTLP gRPC / HTTP"] --> auth["Auth<br/>API key to<br/>tenant and role"]
    sql["SQL API"] --> auth
    auth -->|"ingest"| wal["WAL<br/>checksums, fsync,<br/>group commit"]
    wal --> mem["Memtables"]
    mem -->|"flush"| seg["Parquet segments"]
    seg -->|"listed in"| man["Manifest"]
    auth -->|"query"| df["DataFusion"]
    df -->|"reads snapshot"| mem
    df -->|"reads snapshot"| seg
    bg["Background tasks<br/>compaction and<br/>retention"] --> seg
    bg --> man
```

- **Write path:** OTLP request -> auth -> WAL (acknowledged after `fsync` by
  default) -> memtables -> flushed to Parquet segments recorded in the
  manifest.
- **Read path:** SQL API -> auth -> DataFusion over a consistent snapshot of
  memtables and segments (one snapshot per table scan). With the default
  `wal_sync = "always"`, queries see only fsynced data; with `interval`,
  they can also see written but not yet fsynced records that a crash can
  lose.
- **Background:** compaction merges segments; retention drops whole expired
  segments.

For the detailed architecture (components, write and read paths, storage
layout, recovery, security, and diagrams for each project phase), see
[docs/architecture.md](docs/architecture.md).

## Quick start

1. Set up the repo-local environment (cargo cache and temp dir):

   ```bash
   source scripts/env.sh
   ```

2. Build the server:

   ```bash
   cargo build --release -p vraxelith-server
   ```

3. Write a minimal development config:

   ```bash
   cat > /tmp/vraxelith.toml <<'EOF'
   data_dir = "/tmp/vraxelith-data"
   [auth]
   mode = "none"   # development only
   EOF
   ```

4. Start the server:

   ```bash
   ./target/release/vraxelith serve --config /tmp/vraxelith.toml
   ```

5. Send OTLP to `localhost:4317` (gRPC) or `localhost:4318` (HTTP).

6. Query it:

   ```bash
   curl -s -d '{"sql":"SELECT service_name, count(*) FROM spans GROUP BY 1"}' localhost:4318/api/v1/query
   ```

Production configuration, Docker, backups, and upgrades:
[`docs/operations.md`](docs/operations.md).

## Repository map

### Crates

| Path | Contents |
|---|---|
| `crates/vraxelith-wal` | Write-ahead log |
| `crates/vraxelith-model` | Arrow schemas, OTLP->Arrow conversion, synthetic data |
| `crates/vraxelith-storage` | Engine: memtables, segments, manifest, flush, compaction, retention, recovery |
| `crates/vraxelith-query` | DataFusion integration, pruning, query limits |
| `crates/vraxelith-server` | `vraxelith` binary: OTLP, HTTP API, auth, TLS, admin |
| `crates/vraxelith-bench` | Benchmark harness |

### Docs and tracking

| Path | Contents |
|---|---|
| [`docs/architecture.md`](docs/architecture.md) | In-depth architecture: components, write/read paths, storage layout, recovery, security, per-phase diagrams |
| `docs/research` | Literature review, system comparisons, trade-offs, competitive and licence analysis |
| `docs/design` | Storage engine, query, data model, OTLP behaviour |
| [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md) | Field-by-field OTLP preservation matrix |
| `docs/adr` | Architecture decision records |
| `PLAN.md`, `STATUS.md`, `DECISIONS.md` | Project tracking: plan (authoritative priority order), status, decisions |
| `RISKS.md`, `BENCHMARKS.md`, `PRODUCTION_READINESS.md` | Project tracking: risks, benchmarks, readiness |

## Development

1. Set up the environment:

   ```bash
   source scripts/env.sh
   ```

2. Run the tests (unit, property, fault-injection, `kill -9` tests):

   ```bash
   cargo test --workspace
   ```

3. Lint:

   ```bash
   cargo clippy --workspace --all-targets
   ```

4. Run the benchmarks:

   ```bash
   cargo run --release -p vraxelith-bench -- --dir /path/on/disk/bench --out bench-results/run.json
   ```

See [`docs/developer-guide.md`](docs/developer-guide.md).

## About the name

*Vraxelith* (*VRAK-seh-lith*) is an invented word. The ending *-lith* comes
from the Greek *lithos*, "stone", as in *monolith*: your telemetry, written in
stone.

Data is stored in immutable segments behind a crash-safe write-ahead log, so
once Vraxelith acknowledges a write, it stays written.

## Licence

Licensed under the [Apache License, Version 2.0](LICENSE). See
[`NOTICE`](NOTICE).

Unless you explicitly state otherwise, any contribution you submit for
inclusion in this project is licensed under Apache-2.0, without additional
terms or conditions.
