# Benchmarks

All numbers below were measured by `crates/vraxelith-bench` and are
reproducible from the raw JSON/logs in `bench-results/`.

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

## Contents

- [Environment](#environment-all-runs-2026-11-14)
- [Method](#method)
- [Results](#results)
  - [Ingest throughput](#ingest-throughput)
  - [Storage](#storage)
  - [Recovery](#recovery)
  - [Queries](#queries-warm-after-compaction-24-m-rows-total)
- [Milestone 3B + WAL watermark: before/after](#milestone-3b--wal-watermark-beforeafter-2026-11-14)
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
  next phase (metrics runs last). This is a measured regression with an
  open follow-up: longer runs, a profile of the converter, and a run with
  the watermark disabled in a test build (PLAN milestone 4).

## Not yet measured

All results above are **engine** (in-process) benchmarks. PLAN step 12
(milestone 4) adds the missing methodology: Collector-to-server
(transport) runs, concurrent signals and queries, cold cache, cardinality
churn, steady-state flush/compaction debt, result validation for all three
signals, and a definition of bytes/point (RISKS R-12).

- End-to-end over gRPC/HTTP (network, decode, auth).
- Cold-cache queries (drop page cache; WSL2 makes this unreliable).
- Concurrent query throughput; queries during peak ingest.
- Retention cleanup cost; long-run compaction overhead.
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

> **Note:** the first run (`default-always`) used a metrics query with a bug
> in the harness (filtered on shard values the generator did not produce for
> that batch size). Its last metrics query returned 0 rows; its latency is
> not comparable and is excluded from the table.
