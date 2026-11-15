# Vraxelith

**Vraxelith** (*VRAK-seh-lith*, /ˈvræk.sə.lɪθ/) is a Rust-native database
for OpenTelemetry logs, traces, and metrics.

**Status: pre-release, not production-ready.** See
[`PRODUCTION_READINESS.md`](PRODUCTION_READINESS.md) for exactly what is
implemented, tested, and benchmarked.

## What it is

* **Ingest**: OTLP/gRPC and OTLP/HTTP (protobuf), gzip/zstd, partial success
  for invalid records, retryable backpressure.
* **Durability**: checksummed write-ahead log with group commit; by default an
  OK response means the data was `fsync`ed. Crash recovery is tested with
  fault injection and repeated `kill -9` under load.
* **Storage**: per-tenant, per-signal time-partitioned Parquet segments
  (zstd, page statistics, bloom filters) with size-tiered compaction and
  retention by whole segments.
* **Query**: SQL via Apache DataFusion over `logs`, `spans`, `metrics`;
  segment pruning by time and by per-segment trace-id filters; Parquet
  predicate pushdown; per-query memory/time/concurrency/result limits.
* **Security**: TLS, API keys bound to tenants and roles, structural tenant
  isolation, read-only SQL, audit log.
* **Operations**: Prometheus metrics, JSON logs, online backup, integrity
  verification, graceful shutdown, Docker image.

## Quick start

```bash
source scripts/env.sh            # repo-local cargo cache and temp dir
cargo build --release -p vraxelith-server
cat > /tmp/vraxelith.toml <<'EOF'
data_dir = "/tmp/vraxelith-data"
[auth]
mode = "none"   # development only
EOF
./target/release/vraxelith serve --config /tmp/vraxelith.toml
# send OTLP to localhost:4317 (gRPC) or localhost:4318 (HTTP), then:
curl -s -d '{"sql":"SELECT service_name, count(*) FROM spans GROUP BY 1"}' localhost:4318/api/v1/query
```

Production configuration, Docker, backups, and upgrades:
[`docs/operations.md`](docs/operations.md).

## Repository map

| Path | Contents |
|---|---|
| `crates/vraxelith-wal` | Write-ahead log |
| `crates/vraxelith-model` | Arrow schemas, OTLP→Arrow conversion, synthetic data |
| `crates/vraxelith-storage` | Engine: memtables, segments, manifest, flush, compaction, retention, recovery |
| `crates/vraxelith-query` | DataFusion integration, pruning, query limits |
| `crates/vraxelith-server` | `vraxelith` binary: OTLP, HTTP API, auth, TLS, admin |
| `crates/vraxelith-bench` | Benchmark harness |
| `docs/research` | Literature review, system comparisons, trade-offs, competitive and licence analysis |
| `docs/design` | Storage engine, query, data model, OTLP behaviour |
| `docs/adr` | Architecture decision records |
| `PLAN.md`, `STATUS.md`, `DECISIONS.md`, `RISKS.md`, `BENCHMARKS.md`, `PRODUCTION_READINESS.md` | Project tracking |

## Development

```bash
source scripts/env.sh
cargo test --workspace            # unit, property, fault-injection, kill -9 tests
cargo clippy --workspace --all-targets
cargo run --release -p vraxelith-bench -- --dir /path/on/disk/bench --out bench-results/run.json
```

See [`docs/developer-guide.md`](docs/developer-guide.md).

## About the name

*Vraxelith* (*VRAK-seh-lith*) is an invented word. The ending *-lith* comes
from the Greek *lithos*, "stone", as in *monolith*: your telemetry, written in
stone. Data is stored in immutable segments behind a crash-safe write-ahead
log, so once Vraxelith acknowledges a write, it stays written.

## Licence

Licensed under the [Apache License, Version 2.0](LICENSE). See [`NOTICE`](NOTICE).
Unless you explicitly state otherwise, any contribution you submit for
inclusion in this project is licensed under Apache-2.0, without additional
terms or conditions.
