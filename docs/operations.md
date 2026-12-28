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
* This build reads only table schema version 2: a version-1 data directory
  that has segments cannot be opened (see [Upgrades](#upgrades)).

## Contents

* [Install](#install)
* [Configuration](#configuration)
* [Data layout](#data-layout)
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
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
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
| `server.ingest_memory_limit_bytes` | 512 MiB, or the estimated working set of one `max_request_bytes` metrics request (about 14.5 x `max_request_bytes` + 256 KiB) if larger | One budget for OTLP requests in flight, shared by HTTP and gRPC and all signals. Reserved bytes are an estimate, not measured memory (see [ingest memory](#ingest-memory-in-flight)). Startup refuses a value below one maximum-size request, so a budget refusal is always temporary |
| `server.backup_dir` | - | Directory admin backups are written into (required for backups) |
| `server.shutdown_grace` | `30s` | Time to drain requests on SIGTERM. Listeners stop accepting; requests in progress may finish; idle connections close. Connections still open when it ends (HTTP, HTTPS and gRPC, including unfinished TLS handshakes) are closed, and their tasks must end within 5 s before storage shuts down. A clean shutdown leaves the data directory free; otherwise shutdown exits with an error naming the transport that did not stop (storage is still shut down) |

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
| `storage.memtable_hard_limit_bytes` | 1 GiB | Global budget for buffered and reader-retained memtable bytes across all signals |
| `storage.memtable_tenant_floor_bytes` | hard limit / 4 | Headroom protected for each active tenant, capped at hard limit / active tenants. `0` disables floors, not the global limit or pressure flushing |
| `storage.tenant_active_window` | `60s` | A tenant is active while it holds memtable bytes or has registered feasible demand within this window |
| `storage.memtable_pressure_freeze_min_bytes` | 1 MiB | Prefer streams at least this large when freezing under pressure; smaller streams are eligible if needed |
| `storage.partition_duration` | `1h` | Time partition size for segments |
| `storage.compaction*` | - | Size-tiered compaction within partitions |
| `storage.maintenance_memory_bytes` | 1.5 GiB | Byte budget for flush and merge preparation. A part, the flush reserve (4 x (`memtable_flush_bytes` + max record size)), only flushes take; merges use the rest, shrinking or waiting for a later round when it is short. Startup refuses a budget below the flush reserve plus a minimum merge (`compaction_max_input_bytes` plus two 4K-row inputs). It counts reservations and checkpointed measurements, not RSS. See (3) |
| `storage.compaction_malloc_trim` | `true` | Master switch for returning free allocator memory to the OS (`malloc_trim`); `false` disables both trims below. After a compaction round that merged, and after it released its slot and memory, wake the flush worker if a flush is due (it runs concurrently), then trim. Linux with glibc only; ignored elsewhere. See (2) |
| `storage.compaction_malloc_trim_fallback` | `10s` | With `compaction_malloc_trim`: also trim while a compaction round is merging, once this long has passed since the last trim ended, even during one long merge. Rounds that merge nothing (an idle server) never trigger it. `"off"` keeps trimming enabled but only after rounds (the behaviour before this default). Must be greater than zero; `"0s"` is rejected at startup. See (2) |

1. `always`: fsync before acknowledging. `interval`: acknowledges after the
   write reaches the operating system. While writes remain unsynced, the
   writer checks the deadline between batches and initiates a sync when it
   observes that `wal_sync_interval` has elapsed, even if more commands are
   queued. Scheduling and I/O can delay completion, so an OS crash or power
   loss can lose more than one interval of acknowledged writes. A failed
   periodic fsync makes the WAL read-only (requests then fail; restart to
   recover). With `interval`, queries can also
   see records that are written but not yet fsynced; an OS crash or power
   loss can remove them (RISKS R-32).
2. glibc keeps memory freed by compaction merges resident. Without the
   trim, server RSS grew 10-13 MB/s at 50,000 records/s and stayed near
   5 GB after load; with it, about 1 GB between rounds and 0.4-0.5 GB idle,
   for about 2% CPU (`bench-results/2026-11-23-trim-streaming-50k/`).
   - **Why the fallback.** Trimming only after rounds left memory freed
     during a long round resident until the round ended: 10.9-11.4 GB
     peaks at 75,000 records/s, in rounds of up to 2.5 minutes.
   - **Measured with it** (`bench-results/2026-11-29-trim-fallback-75k/`,
     two runs per arm): peaks of 4.2-4.4 GB, with no measurable CPU or
     latency cost and exact delivery.
   - **What it bounds.** It bounds how long freed memory stays resident,
     not live memory (RISKS R-28).
   - **Trims never overlap.** A round-end trim is skipped (counted as
     coalesced) while a fallback trim runs or within 2 s after one.
   - **Interval start.** The interval counts from the end of the last trim,
     not from the start of a round. While nothing merges, no trim runs.
     Once a merge starts after an idle period longer than the interval,
     the fallback trims at once, without waiting another interval.
   - **Residue after a short round.** If that round then ends within 2 s,
     its own trim is coalesced. Memory its merges freed after the fallback
     started stays resident until the next trim, which comes at the next
     merging round (`bench-results/2026-11-30-trim-fallback-default-smoke/`).
3. Reservations are claims taken before allocating; their sum never
   exceeds the budget. Allocations are measured at checkpoints and can
   exceed reservations between them; the excess is reported
   (`vraxelith_engine_*_overshoot*`). A flush larger than the reserve takes
   memory from the merge part, and one larger than the whole budget runs
   alone (`flush_memory_exclusive`); flushes are never skipped. A merge
   group that cannot fit even in its smallest form stays unmerged and
   queryable (`compaction_unfit_groups`, with a warning) until a segment
   joins or leaves it. Allocator overhead and RSS are not bounded (RISKS
   R-28).

### `query`, `retention`, `logging`

| Key | Default | Meaning |
|---|---|---|
| `query.memory_limit_bytes` | 512 MiB | DataFusion operator reservation limit per query |
| `query.shared_memory_limit_bytes` | 1 GiB | Operator reservation budget for SQL and trace lookups together on one server. Must be positive |
| `query.max_concurrent_queries` | 16 | Slots shared by both endpoints |
| `query.timeout` | `60s` | Query execution deadline |
| `query.max_result_rows` | 100,000 | Maximum rows returned per query |
| `retention.logs/spans/metrics` | - | Whole segments older than this are deleted (min `1h`) |
| `logging.format` | `text` | `json` recommended in production |
| `logging.filter` | `info` | `RUST_LOG` overrides |

The smaller available budget applies. Operators can spill to temporary
disk. If that cannot resolve a memory shortage, SQL and trace lookups
return no partial rows. **HTTP 429** with `Retry-After: 1` means competing
reservations prevented a grant that could fit alone. Retry with backoff.
**HTTP 400** (`Resources exhausted`) means the query's own reservations
and requested growth cannot fit its local policy or the shared cap even
without competitors. Narrow the query or review the limits. Slot
exhaustion is still HTTP 429; timeout is 408.
Tenants do not have reserved query headroom. These settings do not bound
RSS, input snapshots, or response buffers. Some mandatory DataFusion
allocations can temporarily exceed a limit; the server stops that query
and accounts for the bytes until released.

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

## Data layout

```text
<data_dir>/
  LOCK                exclusive lock held by the running server
  MANIFEST            checksummed JSON: live segments, table schema version
  wal/
    <seq>.wal         WAL segments, named by their first sequence number
    SYNCED            synced watermark and start of the log (8 KiB)
  segments/<tenant>/<signal>/
    <id>.parquet      immutable segments
    <id>.tfilter      trace-id filter sidecars (spans, logs)
```

* `wal/SYNCED` records how far the active WAL segment is known to be fsynced,
  and where the required log starts (the first WAL file that must exist).
  On startup it separates a torn tail of never-acknowledged writes (truncated)
  from damage to acknowledged records (startup refused), and a WAL prefix the
  server reclaimed from one that was lost.
* **Deleting WAL files is never safe.** A missing WAL file at or after the
  recorded start fails startup with every file left in place (RISKS R-37).
  WAL files below the start are leftovers of an interrupted cleanup and are
  removed on startup.
* Recovery is conservative: if it cannot prove that discarded data was never
  acknowledged, startup fails instead of truncating.
  * Any damaged `SYNCED` slot (one or both): startup fails, even if the other
    slot is valid and the WAL looks intact. Valid records after the remaining
    slot do not prove the log is complete (it could be cut at a record
    boundary). Treat it as storage corruption (troubleshooting note (5)).
  * `SYNCED` missing or all zero while a WAL file of format version 2
    (written by a watermark-aware build) holds data: startup fails.
    **Deleting `SYNCED` is not a workaround**; it is detected.
* Only a legacy WAL whose files are all format version 1 (written before the
  watermark existed) falls back to the old behaviour: an invalid tail of the
  last WAL file is truncated with a warning, without proof that it was
  unacknowledged. `SYNCED` is then created.

Details: `docs/design/storage-engine.md` Section 2.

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

### Query results as JSON

`POST /api/v1/query` returns `{"row_count": N, "elapsed_ms": T, "rows": [...]}`,
one JSON object per row, keyed by column name.

| SQL value | JSON |
|---|---|
| Finite float (`DOUBLE`, `FLOAT`, `HALF`) | Number, e.g. `1.5` |
| NaN | String `"NaN"` |
| +Infinity | String `"Infinity"` |
| -Infinity | String `"-Infinity"` |
| SQL `NULL` (any type) | Key omitted from the row object |
| Other types | Unchanged (Arrow JSON encoding) |

* JSON has no NaN or infinity. Before 2026-11-24, all three were returned
  as `null`, which a client could not tell apart.
* The same applies to floats inside lists, maps and structs.
* SQL still sees the original values: `value_double IS NULL` is false for
  them, `isnan(value_double)` is true for NaN, and comparisons and
  aggregates are unchanged.
* A staleness marker (a no-recorded-value point) has `NULL` values, so its
  value keys are omitted, and `flags & 1` set (`"flags": 1`). It is told
  apart from other missing values by `flags`. For example, an integer gauge
  point also omits `value_double`, but has `"flags": 0` and a `value_int`.

## Monitoring

`GET /metrics` (admin key) exposes Prometheus text:

* engine gauges (`vraxelith_engine_*`): ingested/rejected rows, memtable
  bytes, segments, WAL segments, compactions, `malloc_trims` and
  `malloc_trim_micros` (count and total duration of all trims),
  `malloc_trim_fallbacks` (those started by the fallback interval) and
  `malloc_trims_coalesced` (round-end trims skipped because a fallback
  trim was running or had just ended), maintenance memory (`maintenance_reserved_bytes`, its peak,
  flush and merge overshoot counters, `merge_memory_abandons`,
  `merge_memory_deferred`, `compaction_unfit_groups`),
  `vraxelith_engine_fatal`;
* ingest budget gauges `vraxelith_ingest_memory_limit_bytes`,
  `vraxelith_ingest_memory_reserved_bytes`, `vraxelith_ingest_memory_peak_bytes`
  and `vraxelith_ingest_requests_in_flight`, and the counter
  `vraxelith_ingest_memory_refusals_total{transport}` (also under
  `ingest_memory` in `/admin/stats`). Reserved bytes are estimates; a
  steady refusal rate means the budget, not storage, is the limit;
* aggregate query gauges `vraxelith_query_memory_limit_bytes`,
  `vraxelith_query_memory_reserved_bytes`, `vraxelith_query_memory_peak_bytes`
  and `vraxelith_query_memory_forced_overruns` (mandatory growth events
  above either cap). `/admin/stats` has the same fields without the
  `vraxelith_` prefix. Peak and event count are since server start;
* ingest request counters by transport/signal/outcome;
* latency summaries;
* auth failures.

### Ingest memory in flight

Every OTLP request reserves its share of `server.ingest_memory_limit_bytes`
before the allocations it covers, and returns it when its batch enters a
memtable (where the memtable limit counts it) or when it ends earlier
(refusal, malformed input, client disconnect, shutdown). A request that does
not fit beside those in flight gets HTTP 503 with `Retry-After: 1` or gRPC
`UNAVAILABLE`; nothing reaches the WAL.

| Transport | Reserved before | Not covered (happens earlier) |
|---|---|---|
| OTLP/HTTP | Body buffer (at the declared length, or as it grows when chunked), decompressed buffer (as it grows), then the decoded request, Arrow conversion and WAL encode copies (estimated) | hyper's read buffers |
| OTLP/gRPC | The decoded request, Arrow conversion and WAL encode copies (estimated), reserved when the handler starts | tonic's frame buffer, decompression and Prost decode, which finish before the handler runs. Each is bounded per message by `max_request_bytes` only |

The estimate is 9.5x (logs), 13.5x (spans) or 14.5x (metrics) the protobuf
size plus 256 KiB, about 10% above the measured working set of realistic
requests. Records that are nearly empty on the wire decode to far more (up to
about 190x for empty log records); the budget does not bound them.
There is no per-tenant share: one tenant can use the whole budget, and other
tenants' requests are refused (and retried) until its requests finish.

### Alerts

| Alert on | Meaning | Action |
|---|---|---|
| `vraxelith_engine_fatal == 1` or `/health/ready` != 200 | Engine is read-only after an I/O error | See (1) |
| `vraxelith_engine_backpressure_rejections` increasing | Temporary memtable capacity or share refusals | See (2) |
| `vraxelith_engine_wal_segments` growing without bound | Flushes are failing | |
| Disk usage of `data_dir` | | |

1. **Restart** the process (after checking the disk); recovery re-reads
   state from disk.
2. Check `vraxelith_engine_admission_refusals_total{reason="capacity"}` versus
   `reason="share"`. A capacity refusal registers demand and wakes the flush
   worker when a flush can help. It credits unpinned frozen data, then freezes the largest
   useful streams, oldest first on ties. A share refusal means the batch
   cannot fit alongside other active tenants' floors, even after a flush.
   Both return HTTP 503 with `Retry-After: 1` or gRPC `UNAVAILABLE`; retry
   with backoff. Smaller batches can help. `/admin/stats` also breaks down
   refusals for the first 1,024 distinct refused tenant IDs since startup;
   aggregate counts cover all tenants. `memtable_pressure_freezes` counts
   only newly frozen memtables.

`vraxelith_engine_memtable_bytes` is buffered data (active + frozen).
`vraxelith_engine_memtable_retained_bytes` is published data still shared
by readers. Their sum, `vraxelith_engine_memtable_charged_bytes`, is what
admission counts. `/admin/stats` adds `memtable_retained_bytes_by_tenant`;
Prometheus exposes only totals. A slice can hold the original converted
batch's entire charge, even after its snapshot or query plan is dropped.
Embedded callers can retain data indefinitely. Drop unused snapshots,
batches and shared results if capacity refusals say readers are pinning
memory. Releasing the final view of published data frees headroom without
another flush. A flush cannot reclaim bytes still in use by readers.

Audit events are logged on the `audit` target:

* authorization failures,
* queries with SQL text,
* admin actions.

## Upgrades

1. Read the release notes for format changes. The custom on-disk files
   carry version headers, and the data directory carries a table schema
   version (see below); a binary refuses to open versions it cannot read.
2. Take a backup (see [Backup and restore](#backup-and-restore)).
3. `SIGTERM` the old process and wait for exit. It flushes memtables and
   closes the WAL, so the new version has nothing to replay. This matters:
   a new build refuses WAL records of an older converter version.
4. Start the new version; check `/health/ready`.

**Rollback:** restore the backup taken in step 2 if the new version wrote
newer formats.

**WAL start record (2026-11-24, RISKS R-37):** builds from this change write
version 2 `SYNCED` slots, which record the start of the log.

* Upgrade: the first start of the new build adopts the first WAL file on disk
  as the start (startup warning `the WAL start is not recorded ...`) and
  records it. A WAL file lost **before** that first start cannot be
  detected; afterwards a lost WAL file is refused.
* Downgrade: an older build reads a version 2 slot as damaged and refuses to
  start ("a written slot of the synced watermark is damaged"). Roll back by
  restoring the backup from step 2 (`docs/compatibility.md`).

**WAL-required record (manifest format 2, RISKS R-37):** the manifest
records that the data directory uses a WAL, so a lost `wal/` is refused
instead of starting an empty WAL.

* Upgrade: the first start of the new build reads the format 1 manifest,
  creates or recovers the WAL, and publishes format 2 with
  `wal_required = true` before serving. A `wal/` lost **before** that first
  start cannot be detected.
* Downgrade: builds before this change refuse format 2 ("manifest format 2
  is newer than supported 1") without changing anything, also when `wal/`
  is gone. Roll back by restoring the backup from step 2.

### Table schema version

This build uses table schema version **2** (`SCHEMA_VERSION`). Version 2
added typed attributes, complete resource/scope columns, metric metadata
and `series_id` v2 (`docs/design/data-model.md`, "Schema version").

Reader rule, applied when the server opens `data_dir`:

| Data directory | Result |
|---|---|
| Same schema version | Opens |
| Other version, **no segments** | Upgraded in place, if every WAL record uses the current converter version (1) |
| Other version (older or newer), **with segments** | Startup fails with `IncompatibleSchema` |

1. The upgrade is persisted only after all WAL payloads decoded with the
   current `converter_version`. A WAL record written by an older converter
   version fails startup with `IncompatibleSchema` (see the troubleshooting
   table, note (7)).

Both checks run in a read-only startup preflight, before recovery changes
anything on disk. A refused start (`IncompatibleSchema`) leaves every file
name and byte of the data directory unchanged (except `LOCK`, which is created if missing), so the
previous build can still open it.

* **A version-1 data directory with segments cannot be opened by this
  build.** No migration exists yet.
* To upgrade anyway: start this build on an empty data directory, or keep
  running the build that wrote the data.
* The upgrade procedure above flushes memtables on shutdown (step 3), so a
  version-1 directory that has received data normally has segments.

### Format versioning: current state

| Structure | Version marker | Enforced on open? |
|---|---|---|
| WAL segment header | `format_version` (writes 2, reads 1..=2) | Yes (newer/unknown rejected; tested for WAL) |
| WAL payload | `converter_version` | Yes (older -> `IncompatibleSchema`; newer/unknown -> corruption) |
| WAL synced watermark (`wal/SYNCED`) | Magic per slot: writes `VRXSYNC2` (with the start of the log), reads `VRXSYNC1` and `VRXSYNC2` | Yes (any damaged slot -> refused; see [Recovery](#recovery-and-troubleshooting)) |
| Manifest envelope | `format_version` (writes 2, reads 1..=2; must equal the checksummed body's `format_version`; format 2 requires `wal_required`) | Yes (newer, unsupported or disagreeing rejected) |
| Table schema (manifest) | `table_schema_version` (absent => 1) | Yes (reader rule above) |
| Segment entries (manifest) | `schema_version` (absent => 1) | Recorded |
| Trace filter | Magic `VRXTFLT1` | Yes (mismatch rejected) |
| Parquet segments | `created_by`, `vraxelith.schema_version` metadata | No (1) |

1. Parquet `created_by` is a **producer string**, not a compatibility
   contract; `vraxelith.schema_version` is informational for external
   readers. The manifest's `table_schema_version` is what the server checks.

Compatibility evidence: fixtures written by older commits are opened by
this build, and this build's directories by the older builds, in
[`compatibility.md`](compatibility.md). There are no migrations between
schema versions (a decision, RISKS R-30): keep running the build that wrote
a version-1 directory, or start this build on an empty one.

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

`<name>` must not exist: the server creates it itself, atomically. A second
backup to the same name, even one started at the same time or by another
server, is refused (400) and leaves the first untouched. Nothing in the
destination is ever overwritten; where hard links are unavailable, each
segment is copied into a new file. The manifest is written last, after every
new file and directory entry of the backup has been synced. A backup that
fails before its manifest is written removes what it created, and only that.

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

A backup has no `wal/`, and its `MANIFEST` says so (`wal_required =
false`). The first start creates the WAL and records `wal_required = true`
before serving, so from the first new write on, a lost `wal/` is refused.
Never delete `wal/` from a live data directory: it is refused even after a
clean shutdown, because the manifest cannot know the WAL was empty.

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
| Startup error `WAL corruption in <last .wal file> ...: ... inside the synced region ...: acknowledged records are damaged` (or `... are missing`) | Acknowledged records in the last WAL file are damaged or truncated | See (4) |
| Startup error `WAL corruption in .../wal/SYNCED ...: synced watermark refers to WAL segment N which does not exist` | The newest WAL file was deleted or lost | See (4) |
| Startup error `data corruption: .../wal is missing, or its SYNCED file is missing or was never written, but MANIFEST records that this data directory uses a WAL ...` | `wal/` (or `wal/SYNCED`) deleted or lost; files left unchanged, no WAL created | See (4) |
| Startup error `WAL corruption in .../wal/<N>.wal ...: required WAL segment <N>.wal is missing: the log starts at sequence N ...` | A WAL file that still held unreclaimed records was deleted or lost (files left unchanged) | See (4) |
| Startup error `WAL corruption in .../wal ...: the log ends at sequence X and still holds unreclaimed records ..., but sequence numbers through Y are already in use` | Segments hold rows the WAL no longer reaches (possible with `wal_sync = "interval"`/`"never"` after an OS crash, R-32) | See (4) |
| Startup error `WAL corruption in .../wal/SYNCED ...: a version 1 slot of the synced watermark is newer than a version 2 slot` | `SYNCED` replaced or damaged | See (5) |
| Startup warning `the WAL start is not recorded ... adopting the first surviving segment` | First start after upgrading from a build without the WAL start record | None; recorded on this start |
| Startup warning `removed WAL segments below the recorded start (interrupted reclamation)` | Crash while the server was removing reclaimed WAL files | None |
| Startup error `WAL corruption in .../wal/SYNCED ...: a written slot of the synced watermark is damaged; recovery cannot prove which acknowledged WAL records exist` (or `... has the wrong length`) | Damaged `SYNCED` file (one or both slots): storage corruption | See (5) |
| Startup error `WAL corruption in .../wal/SYNCED ...: the synced watermark is missing or was never written, but segment ... was written by a watermark-aware build and holds data ...` | `SYNCED` deleted, lost or zeroed | See (5) |
| Startup warning `WAL segments predate the synced watermark (format version 1) ...` | Legacy WAL written before the watermark existed | None; `SYNCED` is created on open |
| Startup error `incompatible data directory: a WAL record was written by converter version 1 ...` | WAL written by an older build, not drained | See (7) |
| Startup error `incompatible data directory: ... table schema version X, but this build reads only version Y` | Data written by a build with another schema version | See (6) |
| Startup warning `truncating torn tail` | Crash during a WAL write | See (3) |
| Startup error `data corruption: segment ... listed in MANIFEST is missing; refusing to start (database files were left unchanged)` | A segment file the manifest lists was deleted or lost | See (8) |
| Startup error `data corruption: segment ... has N bytes, manifest says M; refusing to start (database files were left unchanged)` | Segment file truncated, extended or replaced | See (8) |
| Startup error `data corruption: WAL record N in .../wal/<file>: WAL payload: ...; this build cannot replay it ...` | A WAL record with intact framing and checksum whose payload header this build cannot read (written by another build, or damaged before its checksum was computed) | See (8) |
| `segment ... has N bytes, manifest says M` (compaction, not at startup) | Segment file changed after startup | Restore that file from backup; `vraxelith verify` |
| 503 with `Retry-After` on ingest | Temporary capacity, tenant share, or engine read-only | Back off; check `/admin/stats` |
| 400 / `INVALID_ARGUMENT` asking to split the batch | Its **accepted rows alone** exceed the entire memtable limit | Split it rather than retrying unchanged. No rows from a refused request reach the WAL |
| Queries return 413 | Result above `query.max_result_rows` | Add `LIMIT` or aggregate |
| Queries return 429 | No free query slot or temporary shared memory contention | Retry with backoff, respecting `Retry-After` |
| Queries return 400 `Resources exhausted` | The query cannot fit alone | Narrow the query or review both memory limits |

1. Restore from backup, or (accepting loss) move the damaged WAL file and
   later ones aside.
2. Check `/health/ready`, disk, `vraxelith_engine_memtable_charged_bytes`.
3. Normally none: with `wal_sync = "always"`, a torn tail is above the
   synced watermark and was never acknowledged. Exception: with `interval`,
   an OS crash can tear records that were already acknowledged (R-32).
4. Acknowledged data is damaged; the server refuses to start rather than
   silently drop it. Investigate the media (`dmesg`, SMART, filesystem
   errors), then restore from backup. Accepting loss instead (moving WAL
   files aside) loses acknowledged records.
5. Acknowledged WAL data may be damaged, or its extent is unknown. Treat it
   as storage corruption: investigate the media (disk) and restore from
   backup. No automatic override exists. Deleting `SYNCED` does not help: a
   missing watermark next to a format-2 WAL is detected.
6. Run the build that wrote the data, or start this build from an empty data
   directory (see [Table schema version](#table-schema-version)). No
   migration exists yet.
7. Old WAL records are refused, not reinterpreted: the new converter could
   accept records the old one rejected. Recover with the build that wrote
   the WAL and shut it down cleanly (`SIGTERM`; this flushes the WAL), then
   start this build. Or start from an empty data directory. The refused
   start is detected by a read-only preflight and leaves the data directory
   untouched (every file name and byte, except `LOCK`, created if missing), so the old build can
   still open it.
8. Refused by the read-only startup preflight: every file is left as it was,
   including `MANIFEST.tmp` and unlisted segment files, so nothing an
   investigation may need is removed (only `LOCK` may be created). Restore
   the named file from a backup, or the whole data directory; a later start
   then removes the leftovers as usual. A WAL record this build cannot read
   may need the build that wrote it.
