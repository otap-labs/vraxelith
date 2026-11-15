# Operations Guide

## Summary

* Build from source with `source scripts/env.sh` first, or run the Docker
  image via `deploy/docker-compose.yml`.
* Validate config with `vraxelith check-config`; unknown keys are errors.
* Ingest on port 4317 (OTLP/gRPC) and 4318 (OTLP/HTTP); query, health,
  metrics and admin APIs are on 4318.
* Back up with `POST /admin/backup`; verify with `POST /admin/verify` or
  offline `vraxelith verify`.
* Alert on `vraxelith_engine_fatal == 1`: the engine is read-only after an
  I/O error.

## Contents

* [Install](#install)
* [Configuration](#configuration)
* [Sending data](#sending-data)
* [Querying](#querying)
* [Monitoring](#monitoring)
* [Upgrades](#upgrades)
* [Backup and restore](#backup-and-restore)
* [Integrity checks](#integrity-checks)
* [Recovery and troubleshooting](#recovery-and-troubleshooting)

## Install

### From source

```bash
source scripts/env.sh                        # keeps cargo caches inside the repo
cargo build --release --locked -p vraxelith-server # binary: target/release/vraxelith
```

### Docker

```bash
export VRAXELITH_INGEST_KEY=$(openssl rand -hex 24) \
       VRAXELITH_QUERY_KEY=$(openssl rand -hex 24) \
       VRAXELITH_ADMIN_KEY=$(openssl rand -hex 24)
docker compose -f deploy/docker-compose.yml up --build
```

The image:

* runs as uid 10001,
* stores data in the `/var/lib/vraxelith` volume, and
* uses `deploy/vraxelith.toml`.

### Deployment topology

```mermaid
flowchart LR
  otel["OTLP exporters /<br/>OTel Collector"] -->|"OTLP/gRPC :4317"| srv["vraxelith"]
  otel -->|"OTLP/HTTP :4318"| srv
  users["Query clients"] -->|"/api/v1/* :4318"| srv
  ops["Operators"] -->|"/admin/*, /health/* :4318"| srv
  prom["Prometheus"] -->|"GET /metrics :4318"| srv
  srv --> data[("data_dir")]
  srv --> bk[("server.backup_dir")]
```

## Configuration

`vraxelith check-config --config vraxelith.toml` validates a file without
starting the server (unknown keys are errors). Key sections are below;
defaults are in the Default column ("-" = none listed). An example file is
`deploy/vraxelith.toml`.

### Top level

| Key | Default | Meaning |
|---|---|---|
| `data_dir` | - | Data directory; must be on a local filesystem that honours `fsync` |

### `server`

| Key | Default | Meaning |
|---|---|---|
| `server.grpc_addr` | `127.0.0.1:4317` | OTLP/gRPC |
| `server.http_addr` | `127.0.0.1:4318` | OTLP/HTTP, `/api/v1/*`, `/health/*`, `/metrics`, `/admin/*` |
| `server.max_request_bytes` | 32 MiB | Max decoded request size, enforced after decompression |
| `server.backup_dir` | - | Directory admin backups are written into (required for backups) |
| `server.shutdown_grace` | `30s` | Time to drain requests on SIGTERM |

### `tls`

| Key | Default | Meaning |
|---|---|---|
| `tls.cert_path`, `tls.key_path` | - | PEM files; enables TLS on both listeners |

### `auth`

| Key | Default | Meaning |
|---|---|---|
| `auth.mode` | `api_key` | `api_key` or `none` (development only, logs a warning) |
| `auth.keys[]` | - | One entry per API key; fields below |

`auth.keys[]` fields:

| Field | Meaning |
|---|---|
| `id` | Key identifier |
| `tenant` | Tenant bound to the key |
| `roles` | `ingest` / `query` / `admin` |
| `sha256` | SHA-256 of the key (use this or `from_env`) |
| `from_env` | Environment variable holding the key (use this or `sha256`) |

### `storage`

| Key | Default | Meaning |
|---|---|---|
| `storage.wal_sync` | `always` | See (1) |
| `storage.memtable_flush_bytes` | 64 MiB | Per-stream memtable size that triggers a flush |
| `storage.memtable_max_age` | `5m` | Flush older memtables; bounds WAL size and recovery time |
| `storage.memtable_hard_limit_bytes` | 1 GiB | Above this, ingestion returns retryable `UNAVAILABLE`/503 |
| `storage.partition_duration` | `1h` | Time partition size for segments |
| `storage.compaction*` | - | Size-tiered compaction within partitions |

1. `always`: fsync before acknowledging. `interval`: acknowledge after
   write, fsync every `wal_sync_interval`. With `interval`, queries can also
   see records that are written but not yet fsynced; an OS crash or power
   loss can remove them (RISKS R-32).

### `query`, `retention`, `logging`

| Key | Default | Meaning |
|---|---|---|
| `query.*` | - | Per-query memory limit, concurrency, timeout, result rows |
| `retention.logs/spans/metrics` | - | Whole segments older than this are deleted (min `1h`) |
| `logging.format` | `text` | `json` recommended in production |
| `logging.filter` | `info` | `RUST_LOG` overrides |

### API keys

```bash
vraxelith gen-key                      # prints a random key and its sha256
echo -n "$KEY" | vraxelith hash-key    # sha256 of an existing key
```

* Put only the `sha256` in the config, or reference an environment variable
  with `from_env`.
* Clients send `authorization: Bearer <key>`.
* The tenant is bound to the key; an `x-tenant-id` header that disagrees is
  rejected.

## Sending data

Any OTLP exporter works. OpenTelemetry Collector example:

```yaml
exporters:
  otlp/vraxelith:
    endpoint: vraxelith.example.com:4317
    headers: { authorization: "Bearer ${env:VRAXELITH_INGEST_KEY}" }
    compression: gzip
    retry_on_failure: { enabled: true }
    sending_queue: { enabled: true }
```

| Transport | Status | Compression |
|---|---|---|
| OTLP/gRPC | Supported | gzip, zstd |
| OTLP/HTTP protobuf | Supported | gzip, zstd |
| OTLP/HTTP JSON | Unsupported (415) | - |

See `docs/design/otlp.md`.

## Querying

```bash
curl -s -H "authorization: Bearer $VRAXELITH_QUERY_KEY" -H 'content-type: application/json' \
  -d '{"sql":"SELECT service_name, count(*) FROM spans GROUP BY 1"}' http://localhost:4318/api/v1/query
curl -s -H "authorization: Bearer $VRAXELITH_QUERY_KEY" http://localhost:4318/api/v1/traces/<32-hex trace id>
```

* Tables: `logs`, `spans`, `metrics` (schemas in `docs/design/data-model.md`).
* Attributes are maps: `attributes['http.route']`.
* SQL is read-only.

## Monitoring

`GET /metrics` (admin key) exposes Prometheus text:

* engine gauges (`vraxelith_engine_*`): ingested/rejected rows, memtable
  bytes, segments, WAL segments, compactions, `vraxelith_engine_fatal`;
* ingest request counters by transport/signal/outcome;
* latency summaries;
* auth failures.

### Alerts

| Alert on | Meaning | Action |
|---|---|---|
| `vraxelith_engine_fatal == 1` or `/health/ready` != 200 | Engine is read-only after an I/O error | See (1) |
| `vraxelith_engine_backpressure_rejections` increasing | Memtables are full | See (2) |
| `vraxelith_engine_wal_segments` growing without bound | Flushes are failing | |
| Disk usage of `data_dir` | | |

1. **Restart** the process (after checking the disk); recovery re-reads
   state from disk.
2. Flush is not keeping up or memory budget is too small.

Audit events are logged on the `audit` target:

* authorization failures,
* queries with SQL text,
* admin actions.

## Upgrades

1. Read the release notes for format changes. The custom on-disk files
   carry version headers (see below); a binary refuses to open newer
   versions of those files.
2. Take a backup (see [Backup and restore](#backup-and-restore)).
3. `SIGTERM` the old process and wait for exit. It flushes memtables and
   closes the WAL, so the new version has nothing to replay.
4. Start the new version; check `/health/ready`.

**Rollback:** restore the backup taken in step 2 if the new version wrote
newer formats.

### Format versioning: current state

| Structure | Version marker | Enforced on open? |
|---|---|---|
| WAL segment header and payload | Header version, `converter_version` in payload | Yes (newer/unknown rejected; tested for WAL) |
| Manifest envelope | `format_version` | Yes (newer rejected) |
| Trace filter | Magic `VRXTFLT1` | Yes (mismatch rejected) |
| Parquet segments | `created_by` | No (1) |

1. Parquet `created_by` is a **producer string**, not a compatibility
   contract. Nothing yet says which table schema a segment uses or which
   binaries may read it.

What is missing, and scheduled in milestone 3A as PLAN step 4 (RISKS R-30):

* an explicit schema version per table,
* documented supported-reader rules,
* migration fixtures (data directories from each released format),
* rollback tests.

## Backup and restore

### Take a backup

```bash
curl -X POST -H "authorization: Bearer $VRAXELITH_ADMIN_KEY" -H 'content-type: application/json' \
  -d '{"name":"2026-11-14"}' http://localhost:4318/admin/backup
```

What the server does:

1. Flushes memtables.
2. Hard-links (or copies) every live segment plus a manifest into
   `server.backup_dir/<name>`.

The backup contains every write acknowledged before the request and is
itself a valid data directory. Copy it off-host (e.g. `rsync`, object
storage).

```mermaid
sequenceDiagram
  participant Op as Operator
  participant S as vraxelith
  participant B as backup_dir/name
  Op->>S: POST /admin/backup
  S->>S: Flush memtables
  S->>B: Hard-link or copy live segments
  S->>B: Write manifest
  Op->>Op: Copy backup off-host
```

### Restore

1. Stop the server.
2. Point `data_dir` at a copy of the backup directory (or copy it into
   place).
3. Start the server.

### Hard links and disk space

Hard links share storage with live files. Segments are immutable, so this is
safe, but deleting live data (retention) does not free space held by
backups.

## Integrity checks

| Mode | Command | Notes |
|---|---|---|
| Online | `POST /admin/verify` (admin) | See (1) |
| Offline | `vraxelith verify --config vraxelith.toml` | Server must be stopped (2) |

1. Verifies CRC32C and decodes every segment; returns a JSON report; HTTP
   500 if errors were found.
2. The data directory is locked by the running server.

## Recovery and troubleshooting

Runbooks for recovery, restore time, disk pressure and upgrades, with
measurable acceptance criteria, are PLAN step 28 (milestone 6).

| Symptom | Cause | Action |
|---|---|---|
| `data directory ... is in use by another process` | Another `vraxelith` holds the lock | Stop the other process |
| Startup error `WAL corruption ... in <file>` (not the last file) | Media corruption in a sealed WAL segment | See (1) |
| Startup warning `truncating torn tail` | Crash during a WAL write | See (3) |
| `segment ... has N bytes, manifest says M` | Segment file damaged or replaced | Restore that file from backup; `vraxelith verify` |
| 503 with `Retry-After` on ingest | Memory budget exceeded or engine read-only | See (2) |
| Queries return 413 | Result above `query.max_result_rows` | Add `LIMIT` or aggregate |
| Queries return 429 | `max_concurrent_queries` reached | Retry, or raise the limit if memory allows |

1. Restore from backup, or (accepting loss) move the damaged WAL file and
   later ones aside.
2. Check `/health/ready`, disk, `vraxelith_engine_memtable_bytes`.
3. Normally none: with `wal_sync = "always"`, a torn tail was never
   acknowledged. Two exceptions: media corruption inside the synced region
   of the last WAL file is currently also truncated (RISKS R-02, PLAN
   step 1); and with `interval`, an OS crash can tear records that were
   already acknowledged (R-32).
