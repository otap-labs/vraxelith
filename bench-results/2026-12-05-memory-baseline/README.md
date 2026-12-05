# Memory baseline for step 13: two tenants, ingest and queries overlapping maintenance

Milestone 4, PLAN step 13. Base: `1a7eda9` (main after PR #24).

Status: **method written before the measured runs** (this commit).
- A pilot (`raw/pilot-1-*`) set the burst rate. It ran an earlier, lighter
  query mix and is kept but not used for the results.
- An isolated probe for shared buffers ran before this commit. It uses
  production code and its result is deterministic.

## Questions

1. **Headroom.** Can one tenant consume the memtable headroom another
   tenant needs? Evidence would be the light tenant being refused while
   its own accounted memtable bytes are far below an equal share of the
   limit.
2. **Attribution.** At the peaks, which existing counters account for the
   live heap, and how do live heap, reserved bytes and RSS relate? What
   remains unattributed?
3. **Shared Arrow buffers.** How large, and how long-lived, are memtable
   buffers that a query snapshot keeps alive after their flush has
   released them from `memtable_bytes`?

## Instrumentation (diagnostic build only)

`diag.patch` applies to `1a7eda9`. It extends the ingest-profile patch
(`../2026-12-05-ingest-profile/`). Production code in this PR is
unchanged. A sampler thread writes one line every 250 ms.

**What each sampled counter covers:**

| Counter | Covers | Kind |
|---|---|---|
| `live_heap_bytes` | Requested bytes allocated minus freed through the Rust global allocator since process start. Excludes allocator metadata and free memory the allocator keeps | **Live**, exact for Rust allocations |
| `rss_kib`, `rss_anon_kib`, `rss_file_kib` | `/proc/self/status`: resident pages, anonymous vs file-backed | **Resident** |
| `malloc_*` (`mallinfo2`) | glibc arena bytes, in use, free inside arenas, mmapped. Free arena bytes can include pages that are no longer resident | Allocator view |
| `memtable_bytes`, `memtable_by_tenant` | Accounted memtable Arrow bytes (`get_array_memory_size`), active plus frozen: what admission compares with `memtable_hard_limit_bytes` | **Accounted**; the buffers are live |
| `snapshot_retained_bytes` | Arrow bytes of memtables already flushed (no longer in `memtable_bytes`) whose columns something else still references. Checked at publication, swept every 250 ms | **Live**, not accounted anywhere |
| `maintenance_reserved_bytes` | Flush and merge reservations (claims made before allocating) | **Reserved**: may be above or below what is live |
| `wal_inflight_bytes` | WAL payload bytes submitted but not yet written | **Live**: the payload buffers queued |
| `ingest_inflight_body_bytes` | Decompressed body bytes of HTTP ingest requests inside handlers. Their decoded structs and converted batches are not included | **Live**, lower bound for request memory |
| `query_pool_reserved_bytes` | Sum of DataFusion pool reservations over running queries (sorts, aggregations). Scan buffers, results and response JSON are not included | **Reserved** by operators |

**Unattributed live heap.** Computed two ways:
- `live_heap - (memtable + snapshot_retained + wal_inflight +
  ingest_inflight_bodies + query_pool)`;
- the same, also minus `maintenance_reserved`. This version is labelled
  as such, because a reservation is a claim, not a measurement.

**RSS minus live heap** is allocator overhead plus memory freed but kept
resident (R-28).

## Workload

**Server.** `vraxelith-memdiag` with production defaults:
- 1 GiB `memtable_hard_limit_bytes`;
- 1.5 GiB maintenance budget;
- 512 MiB pool per query, 16 concurrent queries;
- `sync = always`, the trim fallback;
- `auth = none`, tenant from `x-tenant-id`.

**Client.** `tenant_load` over OTLP/HTTP, logs only, 500 records per
request, open loop.
- In-flight cap: 512 requests per tenant.
- A refused request is counted, not retried.

**Phases** (records/s for noisy / steady):

| Phase | Seconds | noisy | steady |
|---|---|---|---|
| warm | 30 | 30,000 | 5,000 |
| burst | 90 | 300,000 | 5,000 |
| recover | 45 | 30,000 | 5,000 |
| idle | 15 | 0 | 0 |

**Queries, throughout:**
- Light, both tenants, every 0.5 s:
  `SELECT service_name, count(*) ... GROUP BY service_name`, which scans
  memtables and segments.
- Heavy aggregation, noisy, every 2 s: group by
  `trace_id, span_id, body`.
- Large result, steady, every 5 s: `SELECT * FROM logs LIMIT 50000`.

Three runs, fresh data directory each. Guards: quiet host, 22 GiB
available; stop at 16 GiB RSS or a 6 GiB reserve.

## Reported per run

- **Per tenant and phase:** offered, acknowledged, refused (503); ack
  p50 and p99; query status and latency.
- **Steady tenant during burst:** its refused fraction while its own
  accounted memtable bytes were below 512 MiB (half the limit).
- **At the sample of maximum RSS and the sample of maximum live heap:**
  every counter above, the two unattributed figures, RSS minus live
  heap, and anonymous vs file-backed RSS.
- **Snapshot retention:** maximum retained bytes, the number of samples
  with any, and the longest continuous stretch.

## Isolated probe (not the server)

`snapshot_retention_probe`: an in-process engine (production code), with
a counting allocator in the probe binary.
- The same data is flushed twice: once with no snapshot held, and once
  with a snapshot of the stream held across the flush and then released.
- It reports accounted memtable bytes and live heap at each step.
- Sizes: 20, 80 and 160 requests of 500 log records.
