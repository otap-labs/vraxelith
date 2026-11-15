# Benchmarks

All numbers below were measured by `crates/vraxelith-bench` and are reproducible
from the raw JSON/logs in `bench-results/`. **No competitor comparisons have
been run yet**; nothing here supports a claim relative to other systems.

## Environment (all runs, 2026-11-14)

* AMD EPYC 7763 (16 vCPU visible), 31 GiB RAM, Linux 6.18 **WSL2** on a
  virtualized NVMe disk. WSL2 fsync latency is not representative of bare
  metal (RISKS R-01); treat `sync=always` latencies as indicative only.
* Release build (`lto=thin`, `codegen-units=4`), git commit `c6abddd` + bench
  query fix. Data dir under the repository on the same disk.
* In-process: the harness calls `Engine::ingest` and `QueryEngine::sql`
  directly. Network, gRPC decoding, and auth costs are **excluded**.

## Method

1. Generate deterministic synthetic OTLP requests (excluded from timing):
   800,048 spans (100k traces × 8, ~496 spans/request), 1,000,000 logs
   (500/request), 600,000 metric points (2,000 series × 5 types × 60 points),
   timestamps spread over 6 h. Total OTLP protobuf: 345.4 MB.
2. Ingest each signal with N concurrent tasks; retryable backpressure is
   retried after 5 ms (counted in latency). Background maintenance (flush,
   compaction) runs concurrently with a 200 ms tick.
3. Simulate a crash (drop the engine without shutdown) and time `Engine::open`
   (recovery).
4. Force a flush and run compaction until idle; measure segment bytes.
5. Run each query benchmark sequentially (warm: page cache and trace filters
   populated by earlier runs); report p50/p95/p99.
6. Validate the stored span count equals the ingested count.

CPU = process user+system time (`getrusage`) during the ingest phase,
including background flush/compaction threads. Peak RSS = `VmHWM` and
**includes the pre-generated requests** held in memory by the harness.

## Results

### Ingest throughput

| Run | Signal | Records/s | OTLP MB/s | CPU-s per M records | Request p50 / p99 (ms) |
|---|---|---|---|---|---|
| `sync=always`, 8 tasks | spans | 145,432 | 20.1 | 8.8 | 24.4 / 42.5 |
| | logs | 114,411 | 20.3 | 6.7 | 24.9 / 44.3 |
| | metrics | 93,413 | 9.0 | 7.6 | 25.0 / 43.8 |
| `sync=always`, 32 tasks | spans | 504,982 | 69.8 | 19.3 | 18.3 / 35.6 |
| | logs | 865,012 | 153.1 | 10.6 | 13.3 / 26.2 |
| | metrics | 232,994 | 22.4 | 22.5 | 8.9 / 406.9 |
| `sync=interval` (100 ms), 8 tasks | spans | 782,948 | 108.3 | 7.6 | 2.2 / 22.5 |
| | logs | 966,298 | 171.1 | 6.9 | 2.4 / 28.8 |
| | metrics | 233,585 | 22.5 | 12.1 | 1.4 / 339.2 |

Interpretation:

* With 8 writers and `fsync` per group commit, throughput is fsync-bound
  (~25 ms per request on this WSL2 disk). Group commit amortizes it: 32
  writers give 3.5–7.5× more throughput at lower per-request latency.
* At ≥ ~250k records/s the **flush path becomes the bottleneck**: in both fast
  runs the memtables were at the 1 GiB hard limit when the crash was
  simulated (`memtable_bytes_at_crash` ≈ 1.04 GB), and the metrics phase (the
  last one) hit retryable backpressure (p99 340–410 ms). Flush is currently
  one task processing streams sequentially, with single-threaded sort +
  zstd per segment. **Action:** parallelize flush across streams/partitions
  (PLAN Phase 4).
* CPU per million records rises with 32 tasks (10.6–22.5 vs 6.7–8.8 CPU-s);
  not yet profiled (contention on the ingest-order lock or runtime overhead
  are candidates).
* Against the P2 target "≤ 1 core per 50k events/s" (= 20 CPU-s per M), the
  8-task runs (6.7–12.1) meet it in-process; network/gRPC cost is not included.

### Storage

| Metric | `always`, 8 tasks | `interval`, 8 tasks | `always`, 32 tasks |
|---|---|---|---|
| Bytes per span (Parquet, after compaction) | 48.1 | 48.1 | 48.1 |
| Bytes per log record | 46.5 | 46.5 | 52.0 |
| Bytes per metric point (mixed types) | 2.48 | 1.64 | 1.64 |
| Compression vs. OTLP protobuf | 3.99× | 4.02× | 4.02× |
| Trace filter sidecars | 1.04 MB (~1.3 B/span) | 1.04 MB | 1.14 MB |
| Write amplification (WAL + flush + compaction bytes) / OTLP bytes | 1.26 | 1.26 | 1.26 |
| Segments after compaction | 64 | 36 | 36 |

The synthetic data is highly regular (8 services, 6 routes, sequential
counters), so compression is likely **optimistic** for real telemetry
(RISKS R-12). Write amplification is low because data spans only 6
partitions and compaction merged few segments; it will grow with longer runs
(size-tiered: ~log₄ of segments per partition).

### Recovery

| Run | Memtable bytes at crash | WAL records replayed | Open time |
|---|---|---|---|
| `always`, 8 | 168 MB | 509 | 0.43 s |
| `interval`, 8 | 1.04 GB | 3,127 | 4.96 s |
| `always`, 32 | 1.04 GB | 3,181 | 6.35 s |

Recovery time scales with unflushed data (replay re-runs OTLP→Arrow
conversion), bounded by `memtable_hard_limit_bytes` and `memtable_max_age`.

### Queries (warm, after compaction; ~2.4 M rows total)

| Query | p50 (ms) | p95 (ms) | p99 (ms) |
|---|---|---|---|
| Trace by id (`SELECT * … WHERE trace_id = ? ORDER BY start_time`), 200 random ids | 15.7 | 18.8–20.2 | 21.8–23.4 |
| Logs: count for one service in a 15-min window | 9.6–9.8 | 11.1–15.8 | 12.0–25.2 |
| Logs: errors by service, all time | 20.9–21.3 | 22.1–23.1 | 22.9–23.5 |
| Spans: p99 duration by service over 1 h | 17.9–18.9 | 20.7–21.4 | 21.7–23.0 |
| Logs: needle `attributes['user.id'] = ?`, all time (full scan of map column) | 29.4–30.6 | 32.3–33.9 | 32.6–33.9 |
| Metrics: one metric, one attribute value, max by series | 11.9–13.6 | 14.2–17.8 | 16.6–19.4 |

Ranges span the three runs. All queries are within the P1/P2 SLO hypotheses
at this (small) data size. Trace-by-id at 15 ms is dominated by fixed
per-query planning and Parquet footer reads, not data volume; how it scales
with 10³–10⁴ segments is the open question for ADR-0004.

## Not yet measured

* End-to-end over gRPC/HTTP (network, decode, auth).
* Cold-cache queries (drop page cache; WSL2 makes this unreliable).
* Concurrent query throughput; queries during peak ingest.
* Retention cleanup cost; long-run compaction overhead.
* Object-storage requests (no object-storage tier yet).
* Any competitor (ClickHouse, GreptimeDB, OpenObserve, Loki,
  Prometheus/VictoriaMetrics, Loom) — Phase 7.

## Reproduce

```bash
source scripts/env.sh
cargo build --release -p vraxelith-bench
./target/release/vraxelith-bench --dir /fresh/dir --sync always --concurrency 8  --out bench-results/a.json
./target/release/vraxelith-bench --dir /fresh/dir2 --sync interval --concurrency 8 --out bench-results/b.json
./target/release/vraxelith-bench --dir /fresh/dir3 --sync always --concurrency 32 --out bench-results/c.json
```

Raw outputs of the runs above: `bench-results/2026-11-14-*.json` and `.log`.
Note: the first run (`default-always`) used a metrics query with a bug in the
harness (filtered on shard values the generator did not produce for that
batch size), so its last metrics query returned 0 rows; its latency is not
comparable and is excluded from the table.
