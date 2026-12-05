# Memory baseline for step 13: two tenants, ingest and queries overlapping maintenance

Milestone 4, PLAN step 13. Base: `1a7eda9` (main after PR #24).

**Result.** The design and recommendation that use these results are in
[`docs/design/memory-budget.md`](../../docs/design/memory-budget.md).
- **One tenant takes the headroom another needs.** During the noisy
  tenant's burst, the steady tenant was refused on 7.0-8.8% of its
  requests. It held at most 78 MiB of the 1,024 MiB memtable limit.
- **Live heap is mostly accounted.** At its peak (2.4 GB), accounted
  memtable bytes plus maintenance reservations cover it to within about
  0.2 GB.
- **RSS is not.** RSS reached 5.5-5.8 GB; 4.1-4.7 GB of that was memory
  the allocator kept resident beyond the live heap.
- **Snapshot retention is small here.** Flushed memtable bytes held by
  query snapshots peaked at 64-128 MiB, for at most 1 s at a time.
- **Pressure does not cause a flush.** Reaching the memtable limit does
  not make any memtable due for flushing (isolated probe).

Method status: written before the measured runs (`af34ec7`).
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

## Results

**Runs.** `base-1`, `base-2` and `base-3`, 12:14-12:27 on 2026-12-05.
- Server sha256 `324b2cad1ab39d97`, driver `d72c5b83b2cf6a55`.
- Every run exited cleanly; no guard stopped a run.
- Full tables are in [`analysis.md`](analysis.md), from
  `python3 analyze.py raw base-1 base-2 base-3`.
- The host is shared: load1 was below 2 at each start, and 6-8.5 at the
  ends, from the run itself.

### Real server: does one tenant consume the other's headroom?

| | base-1 | base-2 | base-3 |
|---|---|---|---|
| noisy, burst: refused | 4,673 of 53,484 (8.7%) | 3,773 of 53,481 (7.1%) | 4,311 of 53,488 (8.1%) |
| **steady, burst: refused** | **79 of 900 (8.8%)** | **63 of 900 (7.0%)** | **73 of 900 (8.1%)** |
| steady's accounted memtable while refused | 10-73 MiB | 15-78 MiB | 13-76 MiB |
| noisy's accounted memtable while steady was refused | 900-1,012 MiB | 888-1,006 MiB | 901-1,009 MiB |
| steady ack p99 during burst (max of per-second p99) | 214 ms | 326 ms | 249 ms |

**Yes.** The steady tenant sends 5,000 records/s, which is 1.7% of
noisy's burst rate. It was refused at about the same rate as the noisy
tenant while holding at most 7.6% of the limit. The noisy tenant held
87-99%.

Recovery was immediate in every run. In the recover phase the steady
tenant was refused 2, 0 and 2 times (out of 450). Every query returned
200; none were refused.

### Real server: live, reserved and resident memory at the peaks

Median of the three runs (MiB); the range is in `analysis.md`.

| Counter | At max live heap (burst) | At max RSS (start of recover) |
|---|---|---|
| RSS (anon / file) | 5,112 (5,035 / 77) | 5,741 (5,664 / 77) |
| **Live heap** | **2,406** | 1,406 |
| Accounted memtable (noisy / steady) | 1,024 (983 / 41) | 683 (633 / 48) |
| Snapshot-retained | 0 (one run: 64) | 0 (one run: 64) |
| WAL in flight / ingest bodies in flight | 0 / 0 | 0 / 0 |
| Query pool reserved | 93 | 1 |
| **Maintenance reserved** (claims) | **1,103** | 824 |
| Unattributed live, excluding reservations | 1,295 | 682 |
| **Unattributed live, minus reservations too** | **192** (164-202) | -142 (-296 to -136) |
| **RSS minus live heap** | 2,716 | **4,228** (4,127-4,651) |
| glibc free in arenas | 7,644 | 8,882 |

**Reading:**
- **Live heap.** About 2.4 GB at its peak. Accounted memtable bytes plus
  maintenance reservations account for all but 164-202 MiB. The other
  counters (WAL, in-flight bodies, query pool) are small at that moment.
  - At max RSS the "minus reservations" figure is negative: reservations
    then exceeded what the flush and merges had allocated, as expected of
    claims.
  - The remainder (up to about 0.36 GB at the burst maximum) is not
    measured by any counter: decoded and converted request copies,
    Parquet scan buffers, query results and response JSON, segment
    handles and trace filters, transport buffers.
- **RSS.** RSS is mostly anonymous memory beyond the live heap: 4.1-4.7
  GB at its maximum, freed by Rust but kept resident by glibc (R-28).
  File-backed RSS is constant at 76-77 MiB. glibc's "free in arenas"
  (7.4-9.7 GB) exceeds RSS, so it includes pages that are no longer
  resident.
- **Budgets.** A budget on live allocations, as this design proposes,
  does not bound RSS. RSS needs the trim policy, or allocator headroom on
  top of the budget.

| Run | Max query pool reserved | Max WAL in flight | Max ingest bodies in flight |
|---|---|---|---|
| base-1 | 140 MiB | 11 MiB | 11 MiB |
| base-2 | 137 MiB | 14 MiB | 15 MiB |
| base-3 | 130 MiB | 10 MiB | 10 MiB |

### Real server: memtable bytes kept alive by snapshots after their flush

| Run | Max retained | Samples with any | Longest stretch |
|---|---|---|---|
| base-1 | 64 MiB | 38 of 670 | 0.5 s |
| base-2 | 128 MiB | 43 of 680 | 1.0 s |
| base-3 | 128 MiB | 39 of 674 | 0.75 s |

Here the retained bytes are one or two 64 MiB memtables, held by
sub-second light queries. A query can hold its snapshot up to the 60 s
query timeout.

### Isolated probe: shared buffers after a flush (`raw/probe.jsonl`)

Production engine, in process; identical in three runs.

| Requests (500 records) | Accounted memtable before flush | Snapshot held | Live heap freed at flush | Freed at snapshot release | Accounted after flush |
|---|---|---|---|---|---|
| 20 | 4.36 MB | no | 4.53 MB | - | 0 |
| 20 | 4.36 MB | yes | 0.013 MB | 4.52 MB | 0 |
| 80 | 17.49 MB | no | 18.15 MB | - | 0 |
| 80 | 17.49 MB | yes | 0.060 MB | 18.13 MB | 0 |
| 160 | 34.97 MB | no | 36.31 MB | - | 0 |
| 160 | 34.97 MB | yes | 0.122 MB | 36.26 MB | 0 |

With a snapshot held, 99.7% of the memtable's live heap outlives its
flush, while admission already counts it as free. Live heap is 1.04x the
accounted bytes.

### Isolated probe: memory pressure does not make a flush due (`raw/pressure-probe.jsonl`)

Production engine, in process, with background maintenance (1 s tick).
- Memtable limit 64 MiB; per-stream flush threshold 48 MiB.
- Identical in three runs.

| Tenants | Accounted at fill | Retries in 10 s / refused | Flushes in 10 s | Forced flush, then |
|---|---|---|---|---|
| a, b (31.9 + 32.1 MiB) | 64.0 MiB | 40 / **40** | **0** | 2 memtables flushed; next request admitted |
| a only (control) | 40.0 MiB | 20 / 0 | 0 (below threshold) | - |

**Reading:**
- **The stall.** With two streams each below the per-stream threshold, a
  full memtable budget refuses every request. The flush worker finds
  nothing due until a memtable reaches `memtable_max_age` (5 min).
- **With production limits** (1 GiB, 64 MiB per stream), this takes 17
  or more streams each below 64 MiB: for example 6 or more tenants
  sending all three signals.

## Limitations

- **Scope.**
  - One host, synthetic logs, OTLP/HTTP only.
  - The burst rate was chosen to exceed flush throughput; this measures
    contention, not sustained capacity.
  - Two tenants. Effects with many tenants are argued from the probe,
    not measured.
- **Instrumentation.**
  - The diagnostic allocator and 250 ms sampler add overhead to every
    allocation.
  - The snapshot-retained sweep finds sharing by reference counts at
    publication and at each sweep. It holds a flushed memtable at most
    one sweep interval longer than its last outside reference.
- **Counter coverage.**
  - In-flight ingest counts decompressed bodies only.
  - The query pool counts operator reservations only.
