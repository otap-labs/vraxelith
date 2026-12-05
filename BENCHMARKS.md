# Benchmarks

All numbers below were measured by `crates/vraxelith-bench` and are
reproducible from the raw JSON/logs in `bench-results/`.

> **New here?** Start with [`docs/benchmarks.md`](docs/benchmarks.md), a
> three-minute guide to the latest result (75,000 records/s through the
> Collector, 2026-11-28) and how to check it. This file is the full log;
> the latest entry is
> [Concurrent flush and compaction at 75k](#concurrent-flush-and-compaction-at-75k-two-ab-experiments-2026-11-28).

> **No competitor comparisons have been run yet**; nothing here supports a
> claim relative to other systems.

## TL;DR

- Three in-process runs on 2026-11-14 (WSL2, AMD EPYC 7763).
- Ingest: 93k-966k records/s depending on signal, sync mode, and
  concurrency.
- Above ~250k records/s the **flush path is the bottleneck**.
- Storage: ~48 bytes per span, ~4x compression vs OTLP protobuf (synthetic,
  likely optimistic).
- Warm queries: p50 9.6-30.6 ms at ~2.4 M rows.
- Segment format (2026-11-15): Parquet stays the default.
  - Dictionary-encoded Arrow IPC matches its size for logs and spans.
  - Parquet is 4-23x faster on trace, service and series lookups.
  - IPC is faster only for full scans.
  - See [ADR-0009](docs/adr/0009-segment-format-evidence.md).

## Contents

- [Environment](#environment-all-runs-2026-11-14)
- [Method](#method)
- [Results](#results)
  - [Ingest throughput](#ingest-throughput)
  - [Storage](#storage)
  - [Recovery](#recovery)
  - [Queries](#queries-warm-after-compaction-24-m-rows-total)
- [Milestone 3B + WAL watermark: before/after](#milestone-3b--wal-watermark-beforeafter-2026-11-14)
- [Segment format: Parquet vs Arrow IPC](#segment-format-parquet-vs-arrow-ipc-2026-11-15)
- [Not yet measured](#not-yet-measured)
- [Reproduce](#reproduce)

## Environment (all runs, 2026-11-14)

| Item | Value |
|---|---|
| CPU | AMD EPYC 7763 (16 vCPU visible) |
| RAM | 31 GiB |
| OS | Linux 6.18 **WSL2** |
| Disk | Virtualized NVMe disk; data dir under the repository on the same disk |
| Build | Release (`lto=thin`, `codegen-units=4`) |
| Code | git commit `fcb747d` + bench query fix (raw files record the pre-rewrite hash `c6abddd`) |
| Mode | In-process: harness calls `Engine::ingest` and `QueryEngine::sql` directly |

Caveats:

- WSL2 fsync latency is not representative of bare metal (RISKS R-01); treat
  `sync=always` latencies as indicative only.
- Network, gRPC decoding, and auth costs are **excluded** (in-process
  harness).

## Method

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    gen["1 Generate data<br/>(untimed)"] --> ing["2 Ingest<br/>N tasks"]
    ing --> crash["3 Simulate crash,<br/>time recovery"]
    crash --> comp["4 Flush + compact,<br/>measure bytes"]
    comp --> qry["5 Query benchmarks"]
    qry --> val["6 Validate counts"]
```

1. **Generate** deterministic synthetic OTLP requests (excluded from
   timing):

   | Signal | Records | Shape |
   |---|---|---|
   | Spans | 800,048 | 100k traces x 8, ~496 spans/request |
   | Logs | 1,000,000 | 500/request |
   | Metric points | 600,000 | 2,000 series x 5 types x 60 points |

   Timestamps are spread over 6 h. Total OTLP protobuf: 345.4 MB.
2. **Ingest** each signal with N concurrent tasks.
   - Retryable backpressure is retried after 5 ms (counted in latency).
   - Background maintenance (flush, compaction) runs concurrently with a
     200 ms tick.
3. **Simulate a crash** (drop the engine without shutdown) and time
   `Engine::open` (recovery).
4. **Force a flush** and run compaction until idle; measure segment bytes.
5. **Run each query benchmark** sequentially (warm: page cache and trace
   filters populated by earlier runs); report p50/p95/p99.
6. **Validate** that the stored span count equals the ingested count.

Measurement definitions:

| Metric | Definition |
|---|---|
| CPU | Process user+system time (`getrusage`) during the ingest phase, including background flush/compaction threads |
| Peak RSS | `VmHWM`; **includes the pre-generated requests** held in memory by the harness |

## Results

### Ingest throughput

| Run | Signal | Records/s | OTLP MB/s | CPU-s per M records | Request p50 / p99 (ms) |
|---|---|---|---|---|---|
| `sync=always`, 8 tasks | spans | 145,432 | 20.1 | 8.8 | 24.4 / 42.5 |
| `sync=always`, 8 tasks | logs | 114,411 | 20.3 | 6.7 | 24.9 / 44.3 |
| `sync=always`, 8 tasks | metrics | 93,413 | 9.0 | 7.6 | 25.0 / 43.8 |
| `sync=always`, 32 tasks | spans | 504,982 | 69.8 | 19.3 | 18.3 / 35.6 |
| `sync=always`, 32 tasks | logs | 865,012 | 153.1 | 10.6 | 13.3 / 26.2 |
| `sync=always`, 32 tasks | metrics | 232,994 | 22.4 | 22.5 | 8.9 / 406.9 |
| `sync=interval` (100 ms), 8 tasks | spans | 782,948 | 108.3 | 7.6 | 2.2 / 22.5 |
| `sync=interval` (100 ms), 8 tasks | logs | 966,298 | 171.1 | 6.9 | 2.4 / 28.8 |
| `sync=interval` (100 ms), 8 tasks | metrics | 233,585 | 22.5 | 12.1 | 1.4 / 339.2 |

#### Interpretation

- **fsync-bound at 8 writers.** With 8 writers and `fsync` per group commit,
  throughput is fsync-bound (~25 ms per request on this WSL2 disk).
- **Group commit helps.** It amortizes the fsync: 32 writers give 3.5-7.5x
  more throughput at lower per-request latency.
- **Flush is the bottleneck at >= ~250k records/s.**
  - In both fast runs the memtables were at the 1 GiB hard limit when the
    crash was simulated (`memtable_bytes_at_crash` ~ 1.04 GB).
  - The metrics phase (the last one) hit retryable backpressure (p99
    340-410 ms).
  - Flush is currently one task processing streams sequentially, with
    single-threaded sort + zstd per segment.
  - **Action:** parallelize flush across streams/partitions (PLAN step 15,
    milestone 4).
- **CPU per million records rises with 32 tasks** (10.6-22.5 vs 6.7-8.8
  CPU-s). Not yet profiled; candidates are contention on the ingest-order
  lock or runtime overhead.
- **P2 CPU target.** Against the P2 target "<= 1 core per 50k events/s"
  (= 20 CPU-s per M), the 8-task runs (6.7-12.1) meet it in-process;
  network/gRPC cost is not included.

### Storage

| Metric | `always`, 8 tasks | `interval`, 8 tasks | `always`, 32 tasks |
|---|---|---|---|
| Bytes per span (Parquet, after compaction) | 48.1 | 48.1 | 48.1 |
| Bytes per log record | 46.5 | 46.5 | 52.0 |
| Bytes per metric point (mixed types) | 2.48 | 1.64 | 1.64 |
| Compression vs. OTLP protobuf | 3.99x | 4.02x | 4.02x |
| Trace filter sidecars | 1.04 MB (~1.3 B/span) | 1.04 MB | 1.14 MB |
| Write amplification (note 1) | 1.26 | 1.26 | 1.26 |
| Segments after compaction | 64 | 36 | 36 |

Note 1: write amplification = (WAL + flush + compaction bytes) / OTLP bytes.

- **Compression is likely optimistic.** The synthetic data is highly regular
  (8 services, 6 routes, sequential counters), so results may not hold for
  real telemetry (RISKS R-12).
- **Write amplification is low** because data spans only 6 partitions and
  compaction merged few segments. It will grow with longer runs
  (size-tiered: ~log_4 of segments per partition).

### Recovery

| Run | Memtable bytes at crash | WAL records replayed | Open time |
|---|---|---|---|
| `always`, 8 | 168 MB | 509 | 0.43 s |
| `interval`, 8 | 1.04 GB | 3,127 | 4.96 s |
| `always`, 32 | 1.04 GB | 3,181 | 6.35 s |

Recovery time scales with unflushed data (replay re-runs OTLP->Arrow
conversion). It is bounded by `memtable_hard_limit_bytes` and
`memtable_max_age`.

### Queries (warm, after compaction; ~2.4 M rows total)

| Query | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|
| Trace by id (note 1) | 15.7 | 18.8-20.2 | 21.8-23.4 |
| Logs: count for one service in a 15-min window | 9.6-9.8 | 11.1-15.8 | 12.0-25.2 |
| Logs: errors by service, all time | 20.9-21.3 | 22.1-23.1 | 22.9-23.5 |
| Spans: p99 duration by service over 1 h | 17.9-18.9 | 20.7-21.4 | 21.7-23.0 |
| Logs: needle, all time (note 2) | 29.4-30.6 | 32.3-33.9 | 32.6-33.9 |
| Metrics: one metric, one attribute value, max by series | 11.9-13.6 | 14.2-17.8 | 16.6-19.4 |

Notes:

1. `SELECT * ... WHERE trace_id = ? ORDER BY start_time`, 200 random ids.
2. `attributes['user.id'] = ?` (full scan of map column).

Observations:

- Ranges span the three runs.
- All queries are within the P1/P2 SLO hypotheses at this (small) data
  size.
- Trace-by-id at 15 ms is dominated by fixed per-query planning and Parquet
  footer reads, not data volume.
- How trace-by-id scales with 10^3-10^4 segments is the open question for
  ADR-0004.

## Milestone 3B + WAL watermark: before/after (2026-11-14)

Same machine, same harness, release builds of the code before (`base`,
commit `4f3fb7b`) and after (`new`, uncommitted 3B + 3A changes) these
changes, run alternately. `sync=always`, 8 tasks, reduced dataset
(`--traces 25000 --logs 250000 --metric-series 500 --metric-points 60
--queries 10`), two runs each. Raw files: `bench-results/2026-11-14-3b-*.json`.

The `new` build combines three changes, so the effects below are **not
attributed** to any one of them:

1. typed attribute maps, complete resource/scope columns, `series_id` v2;
2. the synced watermark (one extra small `fdatasync` per group commit);
3. the memory-accounting fix (memtables now freeze at their configured
   size in real bytes, so they hold up to ~15x more rows before flushing).

Mean of two runs:

| Batch | Signal | base rec/s | new rec/s | Change | base CPU s / M rec | new CPU s / M rec |
|---|---|---|---|---|---|---|
| 500 | spans | 513k | 398k | -22% | 6.46 | 6.85 |
| 500 | logs | 611k | 507k | -17% | 5.49 | 6.52 |
| 500 | metrics | 468k | 225k | -52% | 6.83 | 9.22 |
| 50 | spans | 74k | 61k | -18% | 14.87 | 22.10 |
| 50 | logs | 74k | 69k | -7% | 10.88 | 13.56 |
| 50 | metrics | 469k | 392k | -16% | 4.79 | 4.27 |

| Storage and memory | base | new |
|---|---|---|
| Bytes per span (batch 500) | 48.33 | 48.68 (+0.7%) |
| Bytes per log (batch 500) | 47.35 | 47.38 |
| Peak RSS, batch 500 | 768-847 MB | 676-741 MB |
| Peak RSS, batch 50 | 501-513 MB | 1,604-1,731 MB (1) |

Notes:

1. Expected after the accounting fix: before it, a 50-record batch was
   accounted at ~40x its real size, so memtables froze after ~1.6 MiB of
   real data. They now fill to `memtable_flush_bytes` (64 MiB per stream)
   as configured. Accounting is still ~1.3-1.6x below real allocations for
   50-row batches (per-batch fixed overhead; RISKS R-28).

Interpretation:

- **Storage cost of typed values and the new columns is negligible** on
  this data (+0.7% bytes per span).
- **Ingest throughput dropped 7-52% and CPU per record rose up to ~50%.**
  Each ingest phase lasts only 0.3-0.7 s, so these runs cannot separate
  conversion cost, the extra `fdatasync`, and larger flushes overlapping the
  next phase (metrics runs last). Attributed on 2026-11-21 (next section).

## R-33 attribution: watermark sync vs CPU (2026-11-21)

Same machine and harness settings (`sync=always`, 8 tasks, batch 500 and
50), `4f3fb7b` against `fef7106`, 3 alternating runs each, with longer
phases (2-44 s, several flushes each). Builds, commands, patches, raw data
and all tables:
[`bench-results/2026-11-21-r33/`](bench-results/2026-11-21-r33/README.md).

| Batch | Signal | `4f3fb7b` rec/s | `fef7106` rec/s | Change | Without watermark sync (diagnostic) |
|---|---|---|---|---|---|
| 500 | spans | 300,099 | 215,623 | -28% | 299,517 |
| 500 | logs | 296,990 | 205,760 | -31% | 288,860 |
| 500 | metrics | 159,722 | 133,078 | -17% | 189,960 |
| 50 | spans | 31,903 | 22,439 | -30% | 33,923 |
| 50 | logs | 33,162 | 23,310 | -30% | 35,043 |
| 50 | metrics | 150,750 | 131,509 | -13% | 184,123 |

Medians of 3 runs; ranges are in the results directory.

- **The slowdown is the watermark `fdatasync`.** Each group commit syncs
  the WAL segment (mean about 5.8 ms on this WSL2 disk) and then the
  watermark file (mean 2.7 ms), in series. With 8 writers and about 4
  records per commit, request latency is mostly this commit wait (p50
  14.7-16.8 ms, 10.5 ms without the watermark sync). Removing only the
  watermark sync, in a diagnostic build that weakens durability, restores
  `4f3fb7b` throughput.
- **CPU per record is 20-33% higher for spans and logs.** Without the
  watermark sync the remaining difference is 6-16%; it is not attributed
  (the old build was not profiled).
- **Where CPU goes in `fef7106`:** flush 2.2-4.9 CPU s per million records
  (sort, Parquet write, concat and split), conversion 1.1-1.7 at batch 500
  and 4.6-8.0 at batch 50 (a fixed cost of 0.2-0.35 ms per request), WAL
  payload encoding 0.5-0.9.
- **Flush kept up:** no backpressure in any run. At about 290k records/s
  (the old build, or the diagnostic build) memtables grow through the 3-4 s
  batch-500 phases.
- **Harness artifact:** the harness clones every request before ingest,
  8-15% of sampled CPU in every build; CPU per record figures include it.

Follow-up (same directory, quiet disk):

- **32 writers, batch 500:** disabling the watermark sync increased
  throughput by 14-24% relative to the durable build (35-41% at 8
  writers); the durable build's request p99 was 5-13 ms higher. Larger
  commit groups (9-16 records instead of 4) help explain the narrower gap.
  Neither build hit admission backpressure, but both accumulated flush
  backlog during the short runs (memtables grow through every phase, up to
  about 860 MB of the 1 GiB limit).
- **Matched profiles of both builds:** at batch 50 the CPU increase is
  mostly conversion (spans +3.55, logs +1.86 CPU s per million records),
  partly offset by fewer flushes. At batch 500 it is spread over flush,
  conversion and WAL payload encoding. Identical work (the harness clone
  and the request drop) also costs 0.5-2.5 more in `fef7106`; that cause is
  not identified.

## Sustained mixed load (2026-11-21/22)

What ingest rate can the durable engine sustain while it is queried and
flush and compaction keep up? One engine (`sync=always`, synced
watermark, default configuration, 1 s maintenance), an open-loop offered
rate rising in 4-minute steps, logs/spans/metrics at 50/30/20% of records
(about 500 per request, mostly current-hour timestamps), and fixture-checked
trace-id and service/time queries throughout. Commands, settings, raw data,
15 s time series and charts:
[`bench-results/2026-11-21-sustained/`](bench-results/2026-11-21-sustained/README.md).

| Allocator | 25k records/s | 50k records/s | 100k records/s |
|---|---|---|---|
| glibc defaults (production) | Stable; RSS 0.6 -> 11.7 GB | RSS hit the 16 GiB safety ceiling after 100 s | Not reached |
| `MALLOC_ARENA_MAX=2` (diagnostic), 2 runs | Stable; request p99 51-55 ms | Stable; request p99 75-85 ms, trace p99 234-268 ms, window p99 125-165 ms, RSS 3.6-5.9 GB | Failed: acknowledged 27-36% of offered |

- **Highest stable rate observed: 50,000 records/s**, only with the
  non-default allocator setting. **First failing rate: 100,000 records/s.**
  Rates between them were not tested.
- **RSS is not bounded by live data with glibc defaults:** RSS grew about
  45 MB/s at 25,000 records/s while live heap stayed mostly at 0.2-1 GB, and
  stayed at 5 GB after load stopped (live heap 72 MB).
- **Why 100,000 failed:** a compaction round held the manifest lock for
  93 s (one merge of 15 MB of input took 68 s and raised live heap from 2 to
  14 GB). Flush runs in the same maintenance loop, so memtables waited up to
  100 s, hit the 1 GiB limit, and ingest stopped. Rejected retries kept
  about 9 cores busy converting requests again.
- Queries returned correct results throughout; latency targets are not set.
- Synthetic, highly compressible data (a cycled request pool) on a shared
  WSL2 host; one run per configuration.
- **Isolated merge** ([`bench-results/2026-11-22-compaction/`](bench-results/2026-11-22-compaction/README.md)):
  a captured logs merge of 14.7 MB (9.1M rows) decodes to 4.7 GB and peaks
  at 13.0 GB of live heap in 37 s with nothing else running (three full
  copies alive: decoded, concatenated, sorted), matching the 12.1 GB jump
  seen under load, where it took 68 s. Merges now release the decoded
  batches right after concatenation: on the same capture the peak fell to
  8.8 GB and the merge to 32.5-32.7 s, with byte-identical output (not a
  bound; R-28 and R-36 stay open).

## Sustained mixed load after the compaction early release (2026-11-22)

Same harness, workload, rates and memory guards on `2cf6a66` against the
saved baseline:
[`bench-results/2026-11-22-sustained-2cf6a66/`](bench-results/2026-11-22-sustained-2cf6a66/README.md).

- **glibc defaults:** RSS still grows throughout the 25k step (about
  35 MB/s, baseline 47 MB/s) while live heap stays near 170 MB; runs now
  reach the 16 GiB ceiling at 455-506 s instead of 345 s (in the 50k or
  100k step). Request p99 at 25k: 16-18 ms (baseline 62 ms).
- **`MALLOC_ARENA_MAX=2`:** 25k and 50k remain stable with 26-40% lower
  peak live heap; 100k still fails the same way (94 s compaction round,
  flushes delayed up to 119 s, 115 s without acknowledgements; peak live
  heap 10.7 GB instead of 14.4 GB).
- Next engineering change recommended: allocator retention, then flush
  scheduling.

## R-28: server vs in-process memory at 25,000 records/s (2026-11-22)

Fixed 25,000 records/s for 480 s, then 120 s idle, on `2cf6a66`. The
production server is driven over OTLP/gRPC by a separate generator
(`loadgen`), compared with the in-process harness:
[`bench-results/2026-11-22-r28/`](bench-results/2026-11-22-r28/README.md).

| Run | RSS end of load / end of idle | Ingest / trace p99 ms | CPU s per M acked |
|---|---|---|---|
| server, glibc defaults | 11.3 / 5.3 GB (21 MB/s) | 42.9 / 55.6 | 29.5 (generator 6.5) |
| in-process, glibc defaults | 13.9 / 5.2 GB (26 MB/s) | 39.1 / 64.2 | 35.1 |
| server, `MALLOC_ARENA_MAX=2` | 3.4 / 3.4 GB (5.8 MB/s) | 67.9 / 130.4 | 70.2 (generator 6.2) |
| in-process, `malloc_trim(0)` every 10 s (2 runs) | 0.6-1.4 / 0.35 GB (1.1-1.3 MB/s) | 26.4-51.6 / 69.5-76.4 | 36.5-36.6 |

The server grows; the generator stays below 85 MB. The growth is free
memory that glibc keeps resident in its arena heaps, not live data: the
in-process run had 0.29 GB in use and 14.6 GB free inside arenas.
`malloc_trim` returns it; it was a harness diagnostic, not tested in the
server.

### Server: malloc_trim(0) after compaction (2026-11-22)

Diagnostic server build (`ad4647b` plus `diag-trim.patch`), same 25k
workload. Three alternating runs per arm:
[`bench-results/2026-11-22-r28-server-trim/`](bench-results/2026-11-22-r28-server-trim/README.md).

| Arm (median of 3) | Server RSS peak / end of load / end of idle | CPU s per M acked | Ingest / trace / window p99 ms |
|---|---|---|---|
| off | 13.0 / 12.6 / 4.3 GB | 28.2 | 44.1 / 43.8 / 16.4 |
| trim after each merging compaction round | 5.0 / 0.56 / 0.41 GB | 29.0 | 43.4 / 47.5 / 17.2 |

Trims took 195-346 ms (19 per run) with no acknowledgement gap above
100 ms (the logging threshold) around them. No memtable became due during
a trim, but 27 of 57 trims started while a memtable was already waiting
behind the compaction round, and each added its full duration to that
wait. The peak is the compaction working set and is not reduced.

### Server: malloc_trim(0) after compaction at 50,000 records/s (2026-11-22)

Same binaries and method at 50k:
[`bench-results/2026-11-22-r28-server-trim-50k/`](bench-results/2026-11-22-r28-server-trim-50k/README.md).
All three runs without trimming stopped on the 16 GiB RSS guard at
304 s, so the arms are compared over the first 304 s.

| Arm (3 runs) | Server RSS at 304 s | CPU s per M acked | p99 of per-second request max | Retries |
|---|---|---|---|---|
| off | 16.0-16.5 GB (guard stop) | 23.0-23.7 | 114-142 ms | 0 |
| trim after each merging compaction round | 3.7-4.3 GB | 22.9-23.3 | 121-134 ms | 0 |

- **Trim runs after 304 s.** They completed and returned to 0.37-0.65 GB
  after idle. They then hit R-36: compaction rounds of 42.7-55.6 s from
  401 s delayed flushes up to 64 s, causing backpressure from 445 s and
  ingest p99 up to 15.5 s.
- **Flush penalty, repeatable but bounded.** About two thirds of trims
  start with a flush already waiting on compaction and add their full
  duration to it: up to 0.33-0.40 s before 304 s, and up to 1.06 s after
  the long rounds.

### R-36: flush priority between merges at 50,000 records/s (2026-11-22)

Same 50k workload and trim policy in both arms; diagnostic switch on vs
off. Three alternating runs per arm:
[`bench-results/2026-11-22-r36-flush-priority/`](bench-results/2026-11-22-r36-flush-priority/README.md).
With priority on, a compaction round stops between merges once a flush is
due, and a due flush runs before the trim.

| Arm | Longest flush wait | Retries | Ack gap time >= 1 s | Ingest p99 | Peak memtable (limit 1,074 MB) | Segments end of idle |
|---|---|---|---|---|---|---|
| current scheduling | 57-61 s (one run stopped at the RSS guard) | 0-27,197 | 0-14.6 s | 0.05-8.8 s | 1,040-1,075 MB | 26 |
| flush priority | 36-44 s | 0 | 0 | 42-85 ms | 907-1,008 MB | 23-32 |

The remaining long waits are a single in-progress logs merge of 35-42 s.

### Offline streaming merge vs the production merge (2026-11-22)

The captured 9.1M-row logs merge (four inputs, 14.7 MB of Parquet), three
alternating fresh-process runs per arm:
[`bench-results/2026-11-22-stream-merge/`](bench-results/2026-11-22-stream-merge/README.md).

| Arm | Merge s | Peak live heap | Peak RSS | Output |
|---|---|---|---|---|
| production (`merge_segment_files`) | 33.6-33.8 | 8,772 MB | 9.3 GB | 8,541,887 bytes |
| streaming k-way merge (benchmark only) | 14.5-14.6 | 410 MB | 0.39 GB | byte-identical |

- **Checks.** Both arms passed: rows, values and duplicate multiplicity
  equal to the inputs; sort order; output CRC; trace-filter membership.
- **Byte identity.** The capture's equal-key rows are exact duplicates
  (synthetic data), so tie order cannot show in the bytes.
- **Ties that differ.** A unit fixture with differing tie payloads checks
  that the streaming merge is stable and that both merges keep the same
  rows. Production's tie order is unspecified.

### Streaming logs merge in the server at 50,000 records/s (2026-11-22)

Only logs compaction was switched to the streaming merge. Flush priority,
trim after compaction, picker, durability and workload were identical in
both arms. Three alternating pairs, 480 s load plus a 120 s drain:
[`bench-results/2026-11-22-stream-merge-server/`](bench-results/2026-11-22-stream-merge-server/README.md).

| Arm | Longest wait behind an in-progress logs merge | Longest behind other flushes | Longest flush wait | Longest logs merge | Peak memtable | Peak RSS | Trace p99 | Segments after drain |
|---|---|---|---|---|---|---|---|---|
| production merge | 33.0-34.7 s | 4.7-5.5 s | 36-40 s | 35-39 s | 900-952 MB | 11.7-12.6 GB | 111-128 ms | 30-32 |
| streaming logs merge | 11.3-11.6 s | 1.7 s | 12-13 s | 14-15 s | 412-434 MB | 4.7-5.2 GB | 55-61 ms | 18 |

Neither arm had retries or acknowledgement gaps of 1 s or more, and every
query returned the expected fixture records.

### Logs compaction streams by default (2026-11-23)

`7e0ef45` streams logs compaction merges; spans and metrics keep the
in-memory merge:
[`bench-results/2026-11-23-logs-stream-merge/`](bench-results/2026-11-23-logs-stream-merge/README.md).

- **Wide, low-duplication fixture** (4 x 600K rows, every row distinct,
  random trace ids, 8 extra attributes; 462 MiB of Parquet), three runs per
  arm:

  | Merge | Time | Peak heap | Peak RSS |
  |---|---|---|---|
  | streaming | 18.9-19.3 s | 1,178 MB | 1.17 GB |
  | in-memory (previous) | 25.6-27.6 s | 4,599 MB | 4.2 GB |

  - Both produced byte-identical output, with all rows, the sort order and
    trace-filter membership (2.4M distinct ids) correct.
- **50k smoke with production defaults** (one pair, compared over the
  common 333 s):
  - The old server reached the 16 GiB guard at 333 s; the new one was at
    11.7 GB.
  - Longest acknowledgement gap: 898 ms vs 126 ms.
  - No retries and no query mismatches in either run.
  - The new server completed 480 s, but its RSS still grew, to 15.1 GB
    (R-28).

### Trim after compaction with streaming logs compaction, 50k (2026-11-23)

Production streaming logs compaction and the production scheduler in both
arms; only the diagnostic `malloc_trim(0)` after merging compaction rounds
was toggled. Three alternating pairs, no guard stops:
[`bench-results/2026-11-23-trim-streaming-50k/`](bench-results/2026-11-23-trim-streaming-50k/README.md).

| Arm | Peak RSS | End of load | Slope 240-480 s | End of idle | CPU s per M acked | Ingest / trace p99 | Most added to a due flush |
|---|---|---|---|---|---|---|---|
| off | 14.8-15.6 GB | 13.8-14.7 GB | 10-13 MB/s | 4.7-5.3 GB | 22.4-22.6 | 41-51 / 62-71 ms | - |
| trim | 4.9-5.3 GB | 3.9-4.9 GB | 1.7-2.4 MB/s (floor after trims 0.5-1.3) | 0.40-0.50 GB | 22.5-23.6 | 42 / 68-74 ms | 0.41-0.43 s |

Neither arm had retries or query mismatches. Decision: promote (see
README).

### Trim ordering after promotion, 50k (2026-11-23)

`d35e69e` trims after compaction by default (Linux/glibc), running a due
flush first. Trimming was on in both arms; only the order was toggled.
Three alternating pairs, no guard stops:
[`bench-results/2026-11-23-trim-order-50k/`](bench-results/2026-11-23-trim-order-50k/README.md).

| Order | Trims with a pre-due memtable waiting | Their longest wait | Most a trim added | Flush wait p99 / max | RSS peak / end of idle | CPU s per M acked |
|---|---|---|---|---|---|---|
| trim first | 22-24 per run | 20-22.5 s | 0.47 s | 19.8 / 22.5 s | 5.3-5.7 / 0.37-0.47 GB | 23.5-24.2 |
| due flush first (production) | 2-7 per run (due during the pre-trim flush) | 2.7-4.3 s | 0.59 s | 17.0 / 24.6 s | 4.4-5.4 / 0.35-0.37 GB | 22.6-24.8 |

The maximum flush waits in both arms come from compaction rounds (R-36).

### Flush priority between merges, 50k (2026-11-24)

`f657e85`: background compaction rounds yield to a due flush between
merges. Compared with `2bfa499`, both with production streaming logs
compaction and trim. Three alternating pairs, no guard stops:
[`bench-results/2026-11-24-flush-priority-50k/`](bench-results/2026-11-24-flush-priority-50k/README.md).

| Scheduler | Time behind additional merges | Longest flush wait | Longest wait behind the in-progress merge | Peak memtable | Longest ack gap | Live segments after drain |
|---|---|---|---|---|---|---|
| previous (`2bfa499`) | 45-75 s per run (max 15.2 s) | 17.1-19.5 s | 13.0-14.3 s | 524-547 MB | 104-151 ms | 24 |
| yield to due flush | about 1 s (max 0.7 s) | 10.1-16.2 s | 8.5-13.7 s | 344-458 MB | below 100 to 514 ms (unexplained) | 27-31 (nothing eligible) |

Neither arm had retries or query mismatches, and compaction finished by
489 s in both.

### Final memtable admission check, 50k (2026-11-24)

`b04c0e1` moves the final memtable capacity check into the ingest-order
critical section (correctness: `tests/admission.rs`). Compared with
`aa02cc9`, same production configuration, three alternating pairs in one
session, no guard stops:
[`bench-results/2026-11-24-admission-50k/`](bench-results/2026-11-24-admission-50k/README.md).
**No measurable cost.**

| Build | Order hold mean (exact) | Order hold p50 / p99 | Order wait mean | Commit wait mean | Ingest p99 | Longest ack gap | Accepted |
|---|---|---|---|---|---|---|---|
| `aa02cc9` | 40.56-41.56 us | 49.2 us / 0.115 ms | 1.39-1.53 us | 4.27-4.97 ms | 25.6-27.5 ms | below 100-813 ms | 49,992-49,997 rec/s |
| `b04c0e1` | 39.61-41.63 us | 49.2 us / 0.115-0.131 ms | 1.37-1.41 us | 4.16-5.20 ms | 27.1-30.5 ms | 101-824 ms | 49,991-49,997 rec/s |

- **Lock section:** the hold-time means differ by -0.2 us, within the
  run-to-run spread. The p99 moves by at most one histogram bucket.
- **Ingest p99:** the overlapping difference comes with an unchanged lock
  section. It follows WAL commit-wait variation.
- **Acknowledgement gaps:** the two 0.8 s gaps (one per arm) are
  `fdatasync` stalls.
- **Correctness:** 0 retries and 0 query mismatches in every run.

### OpenTelemetry Collector to server: OTLP/gRPC vs OTLP/HTTP, 50k (2026-11-24)

Setup:
- generator -> Collector v0.166.0 (core; OTLP/gRPC receiver, batch
  processor 8192 / 200 ms, sending queue, gzip) -> server `fd9eadf`
  (production defaults, `sync = always`);
- only the Collector's exporter differs between arms;
- three alternating pairs, 480 s load plus 120 s drain, no guard stops:
  [`bench-results/2026-11-24-collector-transport-50k/`](bench-results/2026-11-24-collector-transport-50k/README.md).

**No material difference.**

| Export | Delivered (offered = Collector accepted = exported = server rows) | Retries / drops | Server CPU per M | Collector CPU per M | Export round trip mean (Collector client) | Server engine ingest mean | Queue wait | End to end p50 (probe) |
|---|---|---|---|---|---|---|---|---|
| OTLP/gRPC | 24.0 M records per run, all three signals | 0 / 0 | 19.1-19.5 s | 5.4-5.5 s | 21.4-22.1 ms | 11.0-11.8 ms | about 0 ms | 218-227 ms |
| OTLP/HTTP protobuf | 24.0 M records per run, all three signals | 0 / 0 | 19.1-19.3 s | 5.4-5.5 s | 20.1-21.0 ms | 11.2-12.1 ms | about 0 ms | 231-243 ms |

- **Delivery:** the queue drained within 1 s of the load ending, and query
  results were correct.
- **End to end:** the Collector's 200 ms batch timeout dominates.
- **Export round trip:** about half of it is server ingest; the rest is
  transport and decoding.

### OpenTelemetry Collector to server: rate ramp, OTLP/gRPC (2026-11-24)

Setup:
- same pinned binaries, Collector configuration, durable settings,
  workload and guards as the transport comparison;
- only the offered rate changes;
- 480 s load plus 120 s drain, fresh data directory per run;
- pre-registered criteria for whether a rate holds during load:
  [`bench-results/2026-11-24-collector-rate-ramp/`](bench-results/2026-11-24-collector-rate-ramp/README.md).

**Pre-registered verdicts: 50k passed 1/1, 75k passed 1/2 (one marginal
miss on the live-segment trend), 100k passed 0/2. This does not establish
75k as sustained capacity. Server compaction fell behind first.**

| Rate | Runs passed: verdicts | Live segments, max in last load quarter | Peak memtables (hard limit 1.07 GB) | Rejections / retries | Ack -> queryable p50 / p99 | Peak RSS server / Collector |
|---|---|---|---|---|---|---|
| 50k | 1/1: pass (control) | 42 | 0.44 GB | 0 / 0 | 226 / 321 ms | 3.9 GB / 168 MB |
| 75k | 1/2: pass; fail (segment trend 1.78 vs control 1.76 per min, all else held) | 46-48 | 0.60-0.69 GB | 0 / 0 | 243-247 / 330-436 ms | 4.2-4.9 GB / 201 MB |
| 100k | 0/2: fail; fail | 76-97 | 0.91-1.06 GB | 1 / 1 (r100k-1) | 158-225 / 305-313 ms | 6.8-7.9 GB / 221 MB |

- **Delivery:** every run delivered and reconciled every record per signal.
  Backlog at the end of the load was under 1 s of offered records, and the
  Collector queue held at most 13 of 1000 batches. At 100k, the shortfall
  is background maintenance, not delivery.
- **Bottleneck:** flushes scale with rate (19 / 29 / 38 per minute), but
  merges stay at 12-17 per minute. Compaction holds the manifest lock for
  a whole merge, and flushes wait on that lock (17-21 s stalls at 100k).
- **Correctness:** 0 query mismatches and 0 generator retries in every run.

### Compaction backlog at 75k, 30-minute runs (2026-11-25)

Setup:
- the same pinned gRPC workload, on a diagnostic build of `fd9eadf` that
  records flush, merge and eligible-work events (production code
  unchanged);
- one 50k control and two 75k runs of 1800 s each;
- criteria committed before the runs:
  [`bench-results/2026-11-25-compaction-backlog-75k/`](bench-results/2026-11-25-compaction-backlog-75k/README.md).

**Work eligible for compaction under the picker's rules did not keep
growing in the one complete 75k run. The second 75k run hit the 16 GiB
RSS guard at 926 s, so the pre-registered two-run answer is not
established.** The limits found are flush latency and merge memory, not
merge throughput.

| Run | Eligible work drains to zero (per 5-min window) | Due -> flush start p99 / max | Memtable peak (1 GiB limit) / rejections | Peak RSS server / Collector | Delivery |
|---|---|---|---|---|---|
| 50k | 19-35 times | 33 / 41 s | 959 MB / 0 | 13.4 GB / 230 MB | all reconciled, 0 retries |
| 75k-1 | 2-34 times | 34 / 46 s | at limit / 164 | 11.1 GB / 1.1 GB | all reconciled, 40 Collector retries |
| 75k-2 | 25-35 times (3 windows) | 41 / 48 s | at limit / 151 | 16.3 GB: guard stop at 926 s | not reconciled (stopped) |

- **Flushes wait behind merges.** 81-87% of the waiting time of flushes
  delayed more than 10 s fell inside a merge in progress. Those were
  mostly level-3 and level-4 merges taking 25-55 s, and the merge holds
  the manifest lock throughout.
- **Merge memory.** Level-3 span and metric merges (not streamed; only
  logs are) coincided with RSS rises of 8-11 GB in 20 s (R-28).
- **Live segments are a poor proxy.** Total live segments rose to 166,
  while eligible work kept returning to zero.

### Level-3 metrics merge, offline: in-memory vs streaming (2026-11-25)

Setup:
- one captured level-3 metrics merge, comparable to the backlog run's
  guard-tripping event: 4 inputs, 9.4 MB of Parquet, 10.66 M rows (99.7%
  exact duplicates);
- three alternating fresh-process pairs in `merge_probe`;
- diagnostic only, production unchanged:
  [`bench-results/2026-11-25-metrics-merge-offline/`](bench-results/2026-11-25-metrics-merge-offline/README.md).

| Merge | Time | Peak live heap | Peak RSS | Output |
|---|---|---|---|---|
| production (in-memory: decode, concat, sort) | 43.0-43.9 s | 10.3 GB | 11.9-12.2 GB | reference |
| existing streaming merge, called for metrics | 17.4-17.5 s | 359 MB | 395 MB | same rows, values and duplicates; same sort key at every position; differs only in order within equal keys |

The in-memory peak is the decoded inputs (5.2 GB) plus the concatenation
(5.1 GB), then the concatenation plus the sorted copy (5.1 GB).

### Streaming metrics compaction: low-duplication correctness and a 75k A/B (2026-11-25)

Measured with a diagnostic env toggle. Metrics streaming was then
promoted to the default; the production route reproduces these outputs
byte for byte (`promotion/` in the same directory):
[`bench-results/2026-11-25-stream-metrics-ab/`](bench-results/2026-11-25-stream-metrics-ab/README.md).

- **Correctness (low-duplication fixture, 1.07 M rows, 11 inputs).**
  - Every documented metric answer holds through actual compacted
    segments with both paths.
  - Same rows, values, duplicates, declared order and CRCs.
  - Streaming 2.8-3.0 s and 839 MB; in memory 3.8-4.5 s and 1.24 GB.
- **75k A/B** (ABBA, 30 minutes, everything identical but the metrics
  merge path; every attempt kept):

| | in memory (2 runs) | streaming metrics (2 runs) |
|---|---|---|
| Level-3 metrics merge RSS rise | +6.0 to +14.5 GB | +0.7 to +1.5 GB |
| Flush wait behind metrics merges, first 1100 s | 297, 567 s | 126, 72 s |
| Flush wait behind spans merges, first 1100 s | 450, 595 s | 552, 569 s |
| Peak server RSS | 10.5 GB; 16.6 GB (guard stop at 1253 s) | 16.4 GB (guard stop at 1100 s, spans merge); 12.5 GB |
| Memtable-budget rejections / Collector retries | 113 / 30; 191 / 49 | 136 / 27; 156 / 36 |
| Delivery after drain (completed runs) | exact | exact |

**Streaming removed the metrics merge memory spike. The full server still
does not meet the 75k criteria.** Level-3 spans merges (in memory) add
7.5-11.1 GB and remain the largest source of flush waiting.

### Level-3 spans merge, offline: in-memory vs streaming (2026-11-25)

Setup:
- one captured level-3 spans merge, comparable to the A/B guard stops: 4
  inputs, 14.5 MB of Parquet, 11.25 M rows, 3,410 distinct trace ids,
  99.76% exact duplicates;
- three alternating fresh-process pairs in `merge_probe`;
- streaming enabled only in the probe; production unchanged:
  [`bench-results/2026-11-25-spans-merge-offline/`](bench-results/2026-11-25-spans-merge-offline/README.md).

| Merge | Time | Peak live heap | Peak RSS | Output |
|---|---|---|---|---|
| production (in memory) | 44.3-46.4 s | 10.35 GB | 12.7 GB | reference |
| streaming (probe only) | 18.1-18.2 s | 404 MB | 410 MB | byte-identical |

Both outputs pass every check:
- order, rows, values and duplicates;
- every input trace id is in the filter;
- lookups of traces split across all 4 inputs return every span, with
  their events and links.

The duplicated data hides tie order and filter scale; a low-duplication
span fixture is untested.

### Streaming spans compaction: low-duplication check and a 75k A/B (2026-11-26)

Measured with a diagnostic env toggle. Span streaming was then promoted
to the default; the production route reproduces these outputs byte for
byte (`promotion/` in the same directory). Decisions as recorded: the
2.0 GB server-RSS criterion failed and sustained 75k was not met:
[`bench-results/2026-11-26-spans-stream-ab/`](bench-results/2026-11-26-spans-stream-ab/README.md).

- **Offline, low-duplication spans** (2.4 M spans, 701,251 trace ids,
  equal-key groups with differing payloads across inputs and batch
  boundaries):
  - in memory: 26.6-27.0 s, 3.65 GB heap;
  - streaming: 18.3-18.9 s, 1.06 GB;
  - same rows, values, duplicates, order and CRCs;
  - every input trace id in the filter;
  - exact spans, events and links for eight looked-up traces.
- **75k A/B** (ABBA, 30 minutes; logs and metrics stream in both arms;
  every attempt kept):

| | in memory (2 runs) | streaming spans (2 runs) |
|---|---|---|
| Large span merge RSS rise / median duration | +5.1 to +14.7 GB / 21.4, 45.6 s | -0.2 to +2.3 GB / 16.4, 13.8 s |
| Flush wait behind spans merges | 787, 1,392 s | 354, 258 s |
| Flush wait behind logs merges | 753, 1,398 s | 1,208, 854 s |
| Peak server RSS | 10.4 GB; 16.2 GB (guard stop in the drain) | 7.6, 5.3 GB |
| Rejections / Collector retries | 52 / 10; 396 / 129 | 173 / 59; 92 / 20 |

**Predeclared verdicts:**
- Q1: waits reduced, spike not. One streaming merge rose 2.3 GB against a
  2.0 GB bound.
- Q2: 75k not met. Memtables reach the limit in every run, and logs merges
  are now the largest source of flush waits.

### Concurrent flush and compaction at 75k: two A/B experiments (2026-11-28)

Setup:
- A = `d4fc6ad` (serialized maintenance) against a concurrent build B,
  in the order A, B, B, A; 75,000 records/s for 1800 s of load plus 300 s
  of drain; the same pinned gRPC workload, Collector, durable settings and
  guards as the backlog runs; record-only diagnostic builds;
- criteria committed before any run, reused unchanged by the follow-up;
- **original**, results in `cc0b92d`: B = `f852202` (memory reservations,
  flush and merge preparation outside the publication lock, two background
  workers):
  [`bench-results/2026-11-28-concurrency-ab-75k/`](bench-results/2026-11-28-concurrency-ab-75k/README.md);
- **follow-up**, results in `6d55b63`: B = `de1afdc` (the same, plus
  release of finished input batches before their replacements load):
  [`bench-results/2026-11-28-concurrency-ab-75k-early-release/`](bench-results/2026-11-28-concurrency-ab-75k-early-release/README.md).

| | Original, B = `f852202` | Follow-up, B = `de1afdc` |
|---|---|---|
| Sustained 75k, C1-C6 (both B runs) | **Met** | **Met** |
| B rejections / Collector retries | 0 / 0 | 0 / 0 |
| Post-drain row counts against offered counts, per signal (all runs) | Matched | Matched |
| Longest due -> publication, B (A) | 2.0, 1.9 s (70.4, 47.7 s) | 1.8, 1.8 s (46.8, 66.2 s) |
| Merge memory accounting (Question A, part 4) | **Failed**: 95 and 184 output-batch checkpoints over by more than their batch; largest excess over the reservation 288.8 MB | **Passed**: 0 of 12,767 and 0 of 13,360 |
| Question A overall | **No** | **Yes** |

- **Peak server RSS** (reported, not judged): original B 12.0 and 12.6 GB
  (A 6.9 and 5.3 GB); follow-up B 10.5 and 11.3 GB (A 5.0 and 7.1 GB).
  R-28 stays open, and the 2.0 GB span-RSS criterion stays recorded as
  failed.
- The original verdicts stand. The follow-up ran at another time, so the
  difference between the two B builds is not a controlled comparison of
  early release alone.
- Limits: two runs per build, diagnostic builds, one host.

### Conversion before memtable admission, per refused request (2026-12-04)

- **Setup.** In-process `admission_probe` at `a40029d`:
  - free memtable room set exactly; five fresh processes;
  - thread CPU per stage;
  - criteria committed before the runs:
    [`bench-results/2026-12-04-r36-admission/`](bench-results/2026-12-04-r36-admission/README.md).

**Kept as is: skipping conversion for refused requests would save little,
and no exact early decision exists.**

| Collector-sized request (about 8,500 records) | Logs | Spans | Metrics |
|---|---|---|---|
| Refused, server CPU (gunzip + prost + `Engine::ingest`) | 11.8 ms | 12.5 ms | 8.4 ms |
| of which conversion | 3.5 ms (30%) | 4.6 ms (37%) | 4.8 ms (58%) |
| Avoidable at 2 refusals/s (modeled: ten consumers retrying every 5 s) | 0.007 core | 0.009 core | 0.010 core |
| Refusal rate at which skipping conversion saves 0.25 core | about 71/s | about 54/s | about 52/s |
| Accepted with headroom, caller CPU / wall | 13.0 / 19.5 ms | 10.9 / 15.5 ms | 10.1 / 14.3 ms |

- **Outcomes match the current rules.**
  - Fits exactly: accepted. One byte over: 503 / `UNAVAILABLE`, with no
    WAL record.
  - A partially valid request is charged only for its accepted rows.
  - An all-invalid request at zero room gets 200 with partial success.
  - Reopen replays exactly the accepted records.
- **Refusal rates.**
  - 2/s is a modeled sustained rate, not a bound.
  - The saved 75k runs on the concurrent design had no refusals.
  - The older serialized runs refused roughly 4-6/s while at the limit.
- **Exact bounds are partial.** Before building the batch, exact lower
  bounds on the charge reach 8-36% of it.

### Successful ingestion CPU, and reusing HTTP request bytes in the WAL (2026-12-05)

- **Setup.** Diagnostic build of `3a869d2` (exact stage timers, WAL wait
  timers, a pprof window) serving real traffic. Method and criteria were
  committed before the runs:
  [`bench-results/2026-12-05-ingest-profile/`](bench-results/2026-12-05-ingest-profile/README.md).
  - **gRPC:** the Collector pipeline at 75,000 records/s, three runs.
  - **HTTP logs:** identical protobuf bodies at 50 and 500 records per
    request, alternating A/B, 8 runs per size.

**Kept as is.** Background compaction and flush dominate ingestion CPU;
reusing request bytes saves 4.2%, under the 5% bar.

| gRPC, real server | Median share of server CPU (10.6-11.3 s per M accepted records) |
|---|---|
| Compaction / flush (background) | 36.5% / 29.8% |
| Prost decode | 9.4% |
| Arrow conversion | 7.5% |
| WAL payload encode (re-encode 4.8%, envelope 0.4%) | 5.2% |
| Request free | 3.8% |
| gzip, WAL writer, transport, trim, runtime | 2.4%, 1.6%, 1.4%, 1.4%, 0.4% |

- **HTTP logs, reused request bytes (B) vs current (A).**
  - Server CPU -4.2% at both 50 and 500 records per request; every B run
    is below both A runs of its block.
  - Ack p99 is within A's range.
  - Responses, stored rows and WAL replay are identical.
  - WAL records grow with client-sent unknown fields or non-canonical
    encodings, up to 7.3x within the request limit.
- **WAL waits (gRPC, means).** Queue 0.16 ms, `fdatasync` 3.5 ms per
  batch, handover to commit 5.7 ms.
- **Borrowed views not evaluated.** Prost decode plus request free is
  12-14% of server CPU, under the 20% bar.

## Segment format: Parquet vs Arrow IPC (2026-11-15)

Evidence for [ADR-0009](docs/adr/0009-segment-format-evidence.md). It
compares the current Parquet segment encoding with Arrow IPC files on
identical sorted data. Parquet stays the default.

Raw data:

- `bench-results/2026-11-15-format.json`: every sample, the environment,
  the dataset definition and statistics, and the dictionary decisions.
- `bench-results/2026-11-15-format.plans.txt`: every physical plan with
  execution metrics.
- `bench-results/2026-11-15-format.md`: medians for all 8 formats.

Source: `crates/vraxelith-bench/src/bin/format_bench/`.

### Environment

The same machine as above: WSL2 (kernel 6.18.58.1), AMD EPYC 7763, 16
logical CPUs, 32 GB RAM, ext4 on a virtual disk. Rust 1.95.0, release
profile. arrow, arrow-ipc and parquet 59.3.2; DataFusion 55.2.0;
object_store 0.13.2.

The run started from commit `aa1cc07` plus the uncommitted benchmark code;
both are committed with this section.

### Dataset ("format dataset v1")

The dataset is deterministic (seed 42) and is converted by the production
OTLP converters, so the schema and value encodings are exactly what the
engine stores. All rows fall in one hour-aligned partition.

- **Shared:** 40 services on 400 resources (10 attributes each), 6 scopes,
  250 routes. Value selection is skewed, as in production traffic.
- **Logs:** 1,000,000 rows.
  - 994,900 distinct bodies from 300 templates; 8% kvlist bodies and some
    stack traces.
  - 4-10 attributes, including 1M possible `user.id` values.
  - 48% of rows contain an array or kvlist value; 70% carry trace ids.
- **Spans:** 1,000,000 rows.
  - 53,856 traces of 5-60 spans; 2,400 distinct span names.
  - HTTP, database, messaging and internal attributes, including
    high-cardinality `url.path` and `db.query.text`.
  - Exception events with stack traces, span events and links; 9% of rows
    have nested values.
- **Metrics:** 998,400 points.
  - 60 metrics: 24 counters, 3 delta sums, 3 up-down counters, 20 gauges,
    8 histograms with 15 buckets, 1 exponential histogram, 1 summary.
  - 4,800 series of 208 points each, at 15 s steps with jitter.
  - Gauges are random walks; 6,656 histogram exemplars.

### Formats

| Format | Container and arrays | Compression |
|---|---|---|
| `parquet-zstd3` | Current segment writer settings (ADR-0003) | ZSTD level 3 (current) |
| `parquet-none` | Current settings | None |
| `ipc-plain-*` | Arrow IPC file, 64Ki-row record batches, arrays as converted | none, LZ4_FRAME, ZSTD level 3 |
| `ipc-dict-*` | As above, dictionary-encoded strings | none, LZ4_FRAME, ZSTD level 3 |

**Dictionary encoding rule.** Every Utf8 array, at top level or inside a
map, list or struct, is dictionary-encoded when its distinct values are at
most half its non-null values. Each column uses the smallest signed key type
that fits and one dictionary for the whole file. That selected 11 of 19
string arrays for logs, 19 of 30 for spans and 15 of 26 for metrics; no cast
fell back.

### Method

**Sorting.** Each signal's data is sorted once by its segment sort key
before any format is written, so every format stores identical rows in
identical order.

**Write phases.** Each phase is repeated 3 times per format and the median
is reported:

- dictionary preparation (dictionary formats only);
- encoding into memory;
- publication: durable write of those bytes through the segment writer's
  routine (CRC32C, temp file, fsync, rename, parent-directory fsync);
- streaming write: the encoder writes straight into that routine, as the
  engine writes segments.

Two byte-level checks pass for every format:

- The encoded bytes equal the streamed file.
- `parquet-zstd3` output equals the production `write_parquet` output.

**Queries.** There are 16 queries: 7 for logs, 5 for spans and 4 for
metrics. Each runs at DataFusion `target_partitions` 1 and 8, and every run
uses a fresh session with an explicit schema, so nothing is cached between
runs. Parquet reads use the engine's options: filter pushdown, filter
reordering, bloom filters and the page index.

Each query is run:

- once to record the plan with metrics and the result digest;
- 5 times after an eviction request;
- 5 times warm.

Every format returned identical digests for all 32 query and partition-count
pairs.

**Measurement definitions:**

| Measure | Definition |
|---|---|
| Elapsed | Session creation to the last collected batch |
| CPU | Process user plus system time (`getrusage`) |
| Peak heap | Peak growth of bytes allocated through the global allocator; includes results, excludes the page cache |
| Logical read | `rchar` from `/proc/self/io`: bytes returned by read syscalls |
| Physical read | `read_bytes` from `/proc/self/io`: bytes the kernel fetched from the block device |
| After eviction | `posix_fadvise(POSIX_FADV_DONTNEED)` on the file before the run; residency then measured with `mincore` |

**Cache verification.** Across all 1,280 runs after an eviction request, at
most 0.07% of the file's pages were still resident, and physical reads
matched or exceeded logical reads; Parquet exceeded them because of
readahead. So the eviction took effect inside the Linux guest.

The WSL2 host may still have served those reads from its own cache.
"After eviction" therefore means "not in the guest page cache", not "read
from cold storage".

### Results

Medians, in ms, with 1 partition unless the column says otherwise; logical
reads are from runs after eviction. For all 8 formats, CPU time, peak heap
and physical reads, see `bench-results/2026-11-15-format.md`.

#### logs (1000000 rows)

| Query | Parquet zstd3 | IPC plain zstd3 | IPC dict zstd3 | Parquet zstd3, 8 partitions | IPC dict zstd3, 8 partitions | Parquet logical read MB | IPC dict logical read MB |
|---|---|---|---|---|---|---|---|
| window_rows | 127 | 836 | 374 | 34 | 138 | 28.9 | 93.1 |
| service_errors | 9 | 188 | 96 | 7 | 74 | 0.6 | 93.1 |
| body_search | 135 | 269 | 169 | 30 | 102 | 24.5 | 93.1 |
| attr_needle | 562 | 521 | 1421 | 107 | 357 | 60.0 | 93.1 |
| trace_logs | 16 | 289 | 199 | 15 | 97 | 3.1 | 93.1 |
| severity_counts | 56 | 197 | 119 | 24 | 77 | 0.8 | 93.1 |
| full_scan | 1064 | 792 | 368 | 198 | 130 | 91.9 | 93.1 |

#### spans (1000000 rows)

| Query | Parquet zstd3 | IPC plain zstd3 | IPC dict zstd3 | Parquet zstd3, 8 partitions | IPC dict zstd3, 8 partitions | Parquet logical read MB | IPC dict logical read MB |
|---|---|---|---|---|---|---|---|
| trace_lookup | 16 | 788 | 369 | 21 | 236 | 2.7 | 74.4 |
| window_count | 55 | 124 | 104 | 14 | 215 | 5.8 | 74.4 |
| op_latency | 136 | 251 | 218 | 51 | 238 | 4.6 | 74.4 |
| route_errors | 380 | 300 | 736 | 72 | 363 | 23.0 | 74.4 |
| full_scan | 1108 | 744 | 319 | 197 | 223 | 73.8 | 74.4 |

#### metrics (998400 rows)

| Query | Parquet zstd3 | IPC plain zstd3 | IPC dict zstd3 | Parquet zstd3, 8 partitions | IPC dict zstd3, 8 partitions | Parquet logical read MB | IPC dict logical read MB |
|---|---|---|---|---|---|---|---|
| series_window | 6 | 120 | 26 | 12 | 13 | 0.9 | 18.6 |
| metric_rollup | 6 | 61 | 18 | 12 | 14 | 0.8 | 18.6 |
| histogram_totals | 14 | 65 | 20 | 13 | 14 | 1.9 | 18.6 |
| full_scan | 846 | 448 | 155 | 186 | 39 | 16.1 | 18.6 |

#### Size and write cost

| Signal | Format | Bytes/row | Dictionary prep ms | Encode CPU ms | Publish ms | Streaming write CPU ms |
|---|---|---|---|---|---|---|
| logs | parquet-zstd3 | 93.7 | - | 3568 | 187 | 3622 |
| logs | parquet-none | 348.7 | - | 2305 | 1091 | 2445 |
| logs | ipc-plain-none | 960.2 | - | 659 | 3849 | 636 |
| logs | ipc-plain-lz4 | 322.2 | - | 940 | 1249 | 1052 |
| logs | ipc-plain-zstd3 | 207.1 | - | 2196 | 806 | 2312 |
| logs | ipc-dict-none | 325.0 | 4161 | 237 | 1278 | 375 |
| logs | ipc-dict-lz4 | 155.8 | 4095 | 713 | 615 | 617 |
| logs | ipc-dict-zstd3 | 93.1 | 4026 | 1406 | 248 | 1448 |
| spans | parquet-zstd3 | 74.8 | - | 3359 | 133 | 3256 |
| spans | parquet-none | 237.1 | - | 2173 | 659 | 2333 |
| spans | ipc-plain-none | 966.5 | - | 1572 | 3729 | 1185 |
| spans | ipc-plain-lz4 | 315.6 | - | 1674 | 1297 | 1253 |
| spans | ipc-plain-zstd3 | 197.3 | - | 2030 | 791 | 1988 |
| spans | ipc-dict-none | 305.6 | 3379 | 249 | 1207 | 387 |
| spans | ipc-dict-lz4 | 126.4 | 3521 | 393 | 446 | 503 |
| spans | ipc-dict-zstd3 | 74.4 | 3466 | 1083 | 218 | 1155 |
| metrics | parquet-zstd3 | 16.0 | - | 1563 | 39 | 1607 |
| metrics | parquet-none | 50.3 | - | 1351 | 84 | 1416 |
| metrics | ipc-plain-none | 848.1 | - | 135 | 3133 | 549 |
| metrics | ipc-plain-lz4 | 174.5 | - | 302 | 608 | 447 |
| metrics | ipc-plain-zstd3 | 116.8 | - | 667 | 337 | 1183 |
| metrics | ipc-dict-none | 266.2 | 1661 | 63 | 810 | 364 |
| metrics | ipc-dict-lz4 | 35.1 | 1635 | 128 | 101 | 161 |
| metrics | ipc-dict-zstd3 | 18.7 | 1632 | 273 | 68 | 292 |


### Observations

- **Size.** Dictionary encoding, not the container, accounts for Parquet's
  advantage. `ipc-dict-zstd3` is within 1% of Parquet for logs and spans,
  and 17% larger for metrics.
- **Data skipping.** With 1 partition, the IPC path read the whole file
  for every query; projection saved CPU, not bytes. With 8 partitions, each
  partition re-read the dictionaries (`ipc-dict-none`: 554 MB logical reads
  from a 325 MB file).
- **Parquet pruning.** Statistics pruned 16 row groups to 1 for the trace
  and series lookups and to 5 for one service, and the page index pruned
  further. The IPC scans report no pruning metrics.
- **Full scans.** Dictionary IPC returns every row and column 2.9-5.5x
  faster than Parquet with 2.9-3.6x less peak heap, partly because its
  results stay dictionary-encoded.
- **Attribute maps.** Lookups like `attributes['k'] = v` are unpruned in
  every format. Dictionary-encoded maps are 2-2.7x slower than plain ones in
  DataFusion 55.
- **Encode cost.** Parquet encode CPU is 1.6-3.6 s per 1M rows on one
  thread, and compression is about 35% of it for logs and spans and about
  14% for metrics. This does not attribute the ingest regression; R-33
  stays open.
- **Bytes per metric point.** 16.0 here, against 1.64-2.48 on the older,
  more repetitive synthetic metrics. It counts the Parquet file only (data,
  dictionaries, statistics, page index, bloom filters, footer), not the
  trace filter, manifest or WAL.

### Limits

- One WSL2 machine; see "Cache verification" above. fsync on the virtual
  disk is R-01.
- Synthetic data, with one segment of 16-94 MB per signal. Manifest time
  pruning and the per-segment trace filter apply to both formats and are not
  exercised.
- DataFusion `ListingTable` instead of the engine's `TelemetryTable`, with
  the same Parquet options.
- One IPC reader. The result is that the tested IPC/DataFusion path lacked
  equivalent pruning, not that IPC cannot have it.
- Dictionaries are built by casting after conversion; building them at
  ingest is not measured.
- Medians of 5 runs (3 for writes), with no confidence intervals.

## Not yet measured

The engine benchmarks at the top of this file are in-process. Later
entries also drive the production server over OTLP, mostly through an
OpenTelemetry Collector, with all three signals and queries running
together. PLAN step 12 (milestone 4) and [R-12](RISKS.md#r-12) list the
methodology. Each item below says what has been measured and what is
still open.

- **Transport (gRPC/HTTP).** Measured on one host over loopback, with
  authentication off and no TLS: Collector to server over OTLP/gRPC and
  OTLP/HTTP protobuf at 50k
  ([comparison](#opentelemetry-collector-to-server-otlpgrpc-vs-otlphttp-50k-2026-11-24),
  [report](bench-results/2026-11-24-collector-transport-50k/README.md)),
  and a generator sending OTLP/gRPC straight to the server
  ([R-28 at 25k](#r-28-server-vs-in-process-memory-at-25000-recordss-2026-11-22)).
  Open: a real network between client and server, TLS, and the cost of
  API-key authentication.
- **Queries during ingestion.** Measured: logs, spans and metric points
  ingested together (50/30/20% of records) while trace-by-id and logs
  time-window queries run throughout, in-process
  ([sustained mixed load](#sustained-mixed-load-2026-11-2122)) and through
  the Collector at 50k-100k
  ([transport](bench-results/2026-11-24-collector-transport-50k/README.md),
  [rate ramp](bench-results/2026-11-24-collector-rate-ramp/README.md),
  [75k backlog](bench-results/2026-11-25-compaction-backlog-75k/README.md),
  [75k A/Bs](#concurrent-flush-and-compaction-at-75k-two-ab-experiments-2026-11-28)).
  These report query latency and correctness under ingest, and the time
  until an acknowledged record is queryable. Open: one client issued the
  queries one after another, so these runs do not establish maximum
  concurrent query throughput. Metrics were not queried under load.
- **Result validation.** Measured in the Collector runs: post-drain row
  counts against offered counts for each signal, and fixture-checked
  results of the span and log queries. Open: checking stored content row
  by row after a run under load.
- **Cold-cache queries** (drop page cache; WSL2 makes this unreliable). The
  segment format benchmark evicts its files from the guest page cache; see
  its limits.
- **Compaction over time.** Measured: whether work waiting for compaction
  keeps growing during 30-minute runs at 50k and 75k
  ([backlog](#compaction-backlog-at-75k-30-minute-runs-2026-11-25)). Open:
  runs longer than 30 minutes, to show whether compaction reaches a steady
  state.
- **Retention cleanup cost.** Not measured.
- **Cardinality churn**, and a definition of bytes per point (R-12). Not
  measured or defined.
- Object-storage requests (no object-storage tier yet).
- Any competitor - milestone 7 (PLAN step 30; product evidence, not a
  release gate):
  - ClickHouse
  - GreptimeDB
  - OpenObserve
  - Loki
  - Prometheus/VictoriaMetrics
  - Loom

## Reproduce

1. Set up the environment and build the harness:

   ```bash
   source scripts/env.sh
   cargo build --release -p vraxelith-bench
   ```

2. Run the three configurations, each into a fresh directory:

   ```bash
   ./target/release/vraxelith-bench --dir /fresh/dir --sync always --concurrency 8  --out bench-results/a.json
   ./target/release/vraxelith-bench --dir /fresh/dir2 --sync interval --concurrency 8 --out bench-results/b.json
   ./target/release/vraxelith-bench --dir /fresh/dir3 --sync always --concurrency 32 --out bench-results/c.json
   ```

Raw outputs of the runs above: `bench-results/2026-11-14-*.json` and `.log`.

3. Segment format benchmark (about 25 minutes, about 3 GB of free disk;
   memory use was not measured, and the machine had about 13 GB in use
   during the recorded run):

   ```bash
   cargo run --release -p vraxelith-bench --bin format_bench -- \
       --dir .tmp/format-bench --out bench-results/2026-11-15-format
   ```

   Defaults: `--rows 1000000 --partitions 1,8 --runs 5 --write-runs 3 --seed 42`.

> **Note:** the first run (`default-always`) used a metrics query with a bug
> in the harness (filtered on shard values the generator did not produce for
> that batch size). Its last metrics query returned 0 rows; its latency is
> not comparable and is excluded from the table.
