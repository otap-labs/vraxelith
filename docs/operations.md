# Operations Guide

## Install

### From source

```bash
source scripts/env.sh                        # keeps cargo caches inside the repo
cargo build --release --locked -p vraxelith-server # binary: target/release/vraxelith
```

### Docker

```bash
export VRAXELITH_INGEST_KEY=$(openssl rand -hex 24) VRAXELITH_QUERY_KEY=$(openssl rand -hex 24) VRAXELITH_ADMIN_KEY=$(openssl rand -hex 24)
docker compose -f deploy/docker-compose.yml up --build
```

The image runs as uid 10001, stores data in the `/var/lib/vraxelith` volume, and
uses `deploy/vraxelith.toml`.

## Configuration

`vraxelith check-config --config vraxelith.toml` validates a file without starting the
server (unknown keys are errors). Key sections (defaults in parentheses):

| Key | Meaning |
|---|---|
| `data_dir` | Data directory; must be on a local filesystem that honours `fsync` |
| `server.grpc_addr` (`127.0.0.1:4317`) | OTLP/gRPC |
| `server.http_addr` (`127.0.0.1:4318`) | OTLP/HTTP, `/api/v1/*`, `/health/*`, `/metrics`, `/admin/*` |
| `server.max_request_bytes` (32 MiB) | Max decoded request size, enforced after decompression |
| `server.backup_dir` | Directory admin backups are written into (required for backups) |
| `server.shutdown_grace` (`30s`) | Time to drain requests on SIGTERM |
| `tls.cert_path`, `tls.key_path` | PEM files; enables TLS on both listeners |
| `auth.mode` (`api_key`) | `api_key` or `none` (development only, logs a warning) |
| `auth.keys[]` | `id`, `tenant`, `roles` (`ingest`/`query`/`admin`), and one of `sha256` or `from_env` |
| `storage.wal_sync` (`always`) | `always`: fsync before acknowledging. `interval`: acknowledge after write, fsync every `wal_sync_interval` |
| `storage.memtable_flush_bytes` (64 MiB) | Per-stream memtable size that triggers a flush |
| `storage.memtable_max_age` (`5m`) | Flush older memtables; bounds WAL size and recovery time |
| `storage.memtable_hard_limit_bytes` (1 GiB) | Above this, ingestion returns retryable `UNAVAILABLE`/503 |
| `storage.partition_duration` (`1h`) | Time partition size for segments |
| `storage.compaction*` | Size-tiered compaction within partitions |
| `query.*` | Per-query memory limit, concurrency, timeout, result rows |
| `retention.logs/spans/metrics` | Whole segments older than this are deleted (min `1h`) |
| `logging.format` (`text`), `logging.filter` (`info`) | `json` recommended in production; `RUST_LOG` overrides |

### API keys

```bash
vraxelith gen-key                      # prints a random key and its sha256
echo -n "$KEY" | vraxelith hash-key    # sha256 of an existing key
```

Put only the `sha256` in the config, or reference an environment variable
with `from_env`. Clients send `authorization: Bearer <key>`. The tenant is
bound to the key; an `x-tenant-id` header that disagrees is rejected.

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

Supported: OTLP/gRPC (gzip, zstd) and OTLP/HTTP protobuf (gzip, zstd).
Unsupported: OTLP/HTTP JSON (415). See `docs/design/otlp.md`.

## Querying

```bash
curl -s -H "authorization: Bearer $VRAXELITH_QUERY_KEY" -H 'content-type: application/json' \
  -d '{"sql":"SELECT service_name, count(*) FROM spans GROUP BY 1"}' http://localhost:4318/api/v1/query
curl -s -H "authorization: Bearer $VRAXELITH_QUERY_KEY" http://localhost:4318/api/v1/traces/<32-hex trace id>
```

Tables: `logs`, `spans`, `metrics` (schemas in `docs/design/data-model.md`).
Attributes are maps: `attributes['http.route']`. SQL is read-only.

## Monitoring

`GET /metrics` (admin key) exposes Prometheus text: engine gauges
(`vraxelith_engine_*`: ingested/rejected rows, memtable bytes, segments, WAL
segments, compactions, `vraxelith_engine_fatal`), ingest request counters by
transport/signal/outcome, latency summaries, auth failures.

Alert on:

* `vraxelith_engine_fatal == 1` or `/health/ready` ≠ 200 — engine is read-only after
  an I/O error. **Restart** the process (after checking the disk); recovery
  re-reads state from disk.
* `vraxelith_engine_backpressure_rejections` increasing — memtables are full; flush
  is not keeping up or memory budget is too small.
* `vraxelith_engine_wal_segments` growing without bound — flushes are failing.
* Disk usage of `data_dir`.

Audit events are logged on the `audit` target (authorization failures,
queries with SQL text, admin actions).

## Upgrades

1. Read the release notes for format changes. Every on-disk structure is
   versioned (WAL segment header and payload, manifest envelope, Parquet
   `created_by`, trace filter magic). A binary refuses to open newer formats.
2. Take a backup (below).
3. `SIGTERM` the old process; wait for exit (it flushes memtables and closes
   the WAL, so the new version has nothing to replay).
4. Start the new version; check `/health/ready`.

Rollback: restore the backup taken in step 2 if the new version wrote newer
formats.

## Backup and restore

```bash
curl -X POST -H "authorization: Bearer $VRAXELITH_ADMIN_KEY" -H 'content-type: application/json' \
  -d '{"name":"2026-11-14"}' http://localhost:4318/admin/backup
```

The server flushes memtables, then hard-links (or copies) every live segment
plus a manifest into `server.backup_dir/<name>`. The backup contains every
write acknowledged before the request and is itself a valid data directory.
Copy it off-host (e.g. `rsync`, object storage).

Restore: stop the server, point `data_dir` at a copy of the backup
directory (or copy it into place), start the server.

Hard links share storage with live files; segments are immutable, so this is
safe, but deleting live data (retention) does not free space held by backups.

## Integrity checks

* Online: `POST /admin/verify` (admin) — verifies CRC32C and decodes every
  segment; returns a JSON report; HTTP 500 if errors were found.
* Offline: `vraxelith verify --config vraxelith.toml` (server must be stopped; the data
  directory is locked by the running server).

## Recovery and troubleshooting

| Symptom | Cause | Action |
|---|---|---|
| `data directory ... is in use by another process` | Another `vraxelith` holds the lock | Stop the other process |
| Startup error `WAL corruption ... in <file>` (not the last file) | Media corruption in a sealed WAL segment | Restore from backup, or (accepting loss) move the damaged WAL file and later ones aside |
| Startup warning `truncating torn tail` | Crash during a WAL write | None; truncated bytes were never acknowledged |
| `segment ... has N bytes, manifest says M` | Segment file damaged or replaced | Restore that file from backup; `vraxelith verify` |
| 503 with `Retry-After` on ingest | Memory budget exceeded or engine read-only | Check `/health/ready`, disk, `vraxelith_engine_memtable_bytes` |
| Queries return 413 | Result above `query.max_result_rows` | Add `LIMIT` or aggregate |
| Queries return 429 | `max_concurrent_queries` reached | Retry, or raise the limit if memory allows |
