# Vraxelith

**Vraxelith** (*VRAK-seh-lith*) is a database for OpenTelemetry data. One
server receives OpenTelemetry (OTLP) logs, spans, and metrics from your
applications or an OpenTelemetry Collector, stores them on local disk, and
lets you query them with SQL. It is written in Rust and runs as a single
binary.

> **Status: pre-release, not production-ready.** See
> [`PRODUCTION_READINESS.md`](PRODUCTION_READINESS.md) for exactly what is
> implemented, tested, and benchmarked.

## Contents

- [Quick start: store and query one log record](#quick-start-store-and-query-one-log-record)
- [Where to go next](#where-to-go-next)
- [What it is](#what-it-is)
- [Why another telemetry database?](#why-another-telemetry-database)
- [Architecture overview](#architecture-overview)
- [Running it for real](#running-it-for-real)
- [Repository map](#repository-map)
- [Development](#development)
- [About the name](#about-the-name)
- [Licence](#licence)

## Quick start: store and query one log record

You will build the server, start it on localhost with a throwaway data
directory, send it one log record, read that record back with SQL, and
stop it. Run every command from the repository root, in **one terminal**:
later steps use shell variables set by earlier ones.

**Prerequisites** (checked on Linux):

- Git, `curl`, and Python 3 (standard library only, nothing to install).
- Rust 1.94 or newer, for example from [rustup](https://rustup.rs).
- A C compiler and linker, because two dependencies build C code
  (`build-essential` on Debian and Ubuntu).
- Network access and about 3 GB of free disk for the first build. It
  took about 8 minutes on 16 vCPUs.
- Ports 4317 and 4318 free on localhost.

1. Get the code and build the server:

   ```bash
   git clone https://github.com/otap-labs/vraxelith.git
   cd vraxelith
   source scripts/env.sh   # keeps the cargo cache, build output and temp files inside the repo
   cargo build --release --locked -p vraxelith-server
   ```

   The binary is `target/release/vraxelith`.

2. Write a configuration with a temporary data directory. It listens on
   `127.0.0.1` only and turns authentication off, which is for local
   trials only:

   ```bash
   QS=$(mktemp -d)
   cat > "$QS/vraxelith.toml" <<EOF
   data_dir = "$QS/data"

   [server]
   grpc_addr = "127.0.0.1:4317"
   http_addr = "127.0.0.1:4318"

   [auth]
   mode = "none"  # no API keys: local trial only
   EOF
   ```

3. Start the server in the background and wait until it is ready:

   ```bash
   ./target/release/vraxelith serve --config "$QS/vraxelith.toml" > "$QS/server.log" 2>&1 &
   SERVER_PID=$!
   for _ in $(seq 30); do curl -sf http://127.0.0.1:4318/health/ready && break; sleep 1; done; echo
   ```

   Expected output: `ready`. If it does not appear, read
   `"$QS/server.log"`. A warning there that authentication is disabled is
   expected.

4. Send one log record. OTLP over HTTP accepts protobuf only (JSON is not
   implemented yet), so this short script encodes one record by hand with
   the Python standard library. Real applications use an OpenTelemetry SDK
   or Collector instead (see
   [Sending data](docs/operations.md#sending-data)).

   ```bash
   python3 - <<'EOF'
   import time, urllib.request

   def varint(n):
       out = bytearray()
       while n > 0x7F:
           out.append(n & 0x7F | 0x80)
           n >>= 7
       return bytes(out + bytes([n]))

   def field(number, payload):  # a length-delimited protobuf field
       return varint(number << 3 | 2) + varint(len(payload)) + payload

   def text(s):  # AnyValue { string_value }
       return field(1, s.encode())

   record = (                                                      # LogRecord
       varint(1 << 3 | 1) + time.time_ns().to_bytes(8, "little")   # time_unix_nano
       + varint(2 << 3) + varint(9)                                # severity_number: INFO
       + field(3, b"INFO")                                         # severity_text
       + field(5, text("hello from the quick start"))              # body
   )
   service = field(1, b"service.name") + field(2, text("quickstart"))  # KeyValue
   resource_logs = field(1, field(1, service)) + field(2, field(2, record))
   request = field(1, resource_logs)                     # ExportLogsServiceRequest

   req = urllib.request.Request(
       "http://127.0.0.1:4318/v1/logs", data=request,
       headers={"Content-Type": "application/x-protobuf"})
   with urllib.request.urlopen(req) as resp:
       body = resp.read()
       print(resp.status, "accepted" if not body else f"partial success: {body!r}")
   EOF
   ```

   Expected output: `200 accepted`. With the default settings, the server
   replies only after the record is written to its log on disk and
   `fsync`ed.

5. Query it with SQL:

   ```bash
   curl -s http://127.0.0.1:4318/api/v1/query \
     -d '{"sql":"SELECT service_name, severity_text, body FROM logs"}'
   echo
   ```

   Expected output (`elapsed_ms` varies):

   ```json
   {"row_count":1,"elapsed_ms":5.284,"rows":[{"service_name":"quickstart","severity_text":"INFO","body":"hello from the quick start"}]}
   ```

   The tables are `logs`, `spans`, and `metrics`; their columns are in
   [`docs/design/data-model.md`](docs/design/data-model.md).

6. Stop the server and delete the temporary directory:

   ```bash
   kill "$SERVER_PID"; wait "$SERVER_PID"
   rm -rf "$QS"
   ```

   `kill` sends `SIGTERM`; the server flushes its in-memory data and exits
   with status 0 (`shutting down` and `shutdown complete` in its log).
   `Ctrl-C` also stops a server running in the foreground.

## Where to go next

- **How it works:** the [architecture overview](#architecture-overview)
  below, then [`docs/architecture.md`](docs/architecture.md) for the write
  and read paths, storage layout, durability, and recovery.
- **How to contribute:** [`CONTRIBUTING.md`](CONTRIBUTING.md) follows the
  record you just sent through the code and shows a first test to run.
- **What has been measured:** [`docs/benchmarks.md`](docs/benchmarks.md)
  is a three-minute guide to the latest results;
  [`BENCHMARKS.md`](BENCHMARKS.md) is the full log.
- **Running it for real** (API keys, TLS, Docker, backups, upgrades):
  [`docs/operations.md`](docs/operations.md).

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

## Running it for real

The quick start turns authentication off. For anything beyond a local
trial, use API keys bound to tenants and roles, and TLS if the server is
reachable from other machines. A starting configuration is
[`deploy/vraxelith.toml`](deploy/vraxelith.toml).
[`docs/operations.md`](docs/operations.md) covers configuration, Docker,
sending data from a Collector, querying, monitoring, backups, integrity
checks, and upgrades.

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
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | First changes, a request traced through the code, checks before a pull request |
| [`docs/architecture.md`](docs/architecture.md) | In-depth architecture: components, write/read paths, storage layout, recovery, security, per-phase diagrams |
| [`docs/operations.md`](docs/operations.md) | Configuration, deployment, monitoring, backup, upgrades |
| [`docs/benchmarks.md`](docs/benchmarks.md) | Three-minute guide to the latest benchmark results and how to check them |
| `docs/research` | Literature review, system comparisons, trade-offs, competitive and licence analysis |
| `docs/design` | Storage engine, query, data model, OTLP behaviour |
| [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md) | Field-by-field OTLP preservation matrix |
| `docs/adr` | Architecture decision records |
| `PLAN.md`, `STATUS.md`, `DECISIONS.md` | Project tracking: plan (authoritative priority order), status, decisions |
| `RISKS.md`, `BENCHMARKS.md`, `PRODUCTION_READINESS.md` | Project tracking: risks, benchmarks, readiness |

## Development

[`CONTRIBUTING.md`](CONTRIBUTING.md) is the starting point: where to make a
first change, a focused test to run, and the checks expected before a pull
request. In short:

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
   cargo fmt --all -- --check
   cargo clippy --workspace --all-targets
   ```

4. Run the in-process benchmarks (only when a change needs measuring):

   ```bash
   cargo run --release -p vraxelith-bench -- --dir /path/on/disk/bench --out bench-results/run.json
   ```

Crate dependencies, invariants, and how to add a column, index, or
endpoint: [`docs/developer-guide.md`](docs/developer-guide.md).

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
