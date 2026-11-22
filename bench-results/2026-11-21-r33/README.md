# R-33: post-3B ingest regression (2026-11-21)

Attribution of the ingest slowdown first reported in BENCHMARKS.md
("Milestone 3B + WAL watermark") (PLAN step 12, RISKS R-33). Measurement
only: no production code was changed.

## Builds

| Name | Source | Notes |
|---|---|---|
| `base` | `4f3fb7b` (the original baseline) + this harness | Harness `crates/vraxelith-bench/{src/main.rs,Cargo.toml}` from the commit that adds these results; engine code unchanged |
| `new` | `fef7106` + this harness | Current engine |
| `new-profile` | as `new`, `--features profile` | Sampled CPU profile (`pprof`, 99 Hz) |
| `diag` | `fef7106` + [`diag.patch`](diag.patch) | WAL and engine timers (diagnostic only) |
| `nowm` | `diag` + [`nowm-watermark-only.patch`](nowm-watermark-only.patch) | Watermark `fdatasync` removed; the slot is still written. WAL data `fdatasync` unchanged. **Changes the acknowledgement guarantee: diagnostic only** |

The harness at `4f3fb7b` and `fef7106` was identical before this change; the
new harness only adds measurements (per-phase engine counters, a 100 ms
timeline, optional profiling), so both engines run the same harness.
[`nowm.patch`](nowm.patch) is the complete `nowm` diff.

Toolchain: `rustc 1.95.0 (59807616e 2026-04-14)`, release profile
(`lto = "thin"`, `codegen-units = 4`, `debug = 1`).

Environment: AMD EPYC 7763 (16 vCPU), 31 GiB, Linux 6.18 WSL2, virtual
NVMe; shared machine with a background load average of about 3-5 during
the runs (`raw/runs.log` records it per run).

## Commands

```bash
bench-results/2026-11-21-r33/build.sh        # worktrees in .tmp/r33, binaries in .tmp/r33/bin
R=bench-results/2026-11-21-r33/run.sh
$R reduced 3 base new                         # the 2026-11-14 configuration
$R full 3 base new                            # harness defaults: several flushes per phase
$R full 3 diag nowm
$R full 1 new-profile
python3 bench-results/2026-11-21-r33/summarize.py > bench-results/2026-11-21-r33/summary.md
```

All runs: `--sync always --concurrency 8`, batch 500 and 50, alternating
builds within each repetition, a fresh data directory per run.

- `reduced`: `--traces 25000 --logs 250000 --metric-series 500
  --metric-points 60 --queries 10` (as on 2026-11-14).
- `full`: 800,048 spans, 1,000,000 logs, 600,000 metric points,
  `--queries 10`. Phases last 2.3-44 s and include 2-44 flushes.

Metrics requests always hold one series (300 points), so the metrics
workload does not change with `--batch`.

Raw results: `raw/*.json` (one per run), `raw/*.log`, `raw/runs.log`,
`raw/*.folded.gz` (profiles). Tables: [`summary.md`](summary.md).

## Findings

1. **The slowdown reproduces.** `full`, medians of 3 runs, `new` vs `base`:

   | Batch | Spans | Logs | Metrics |
   |---|---|---|---|
   | 500 | -28% (CPU/record +26%) | -31% (+33%) | -17% (-4%) |
   | 50 | -30% (+20%) | -30% (+22%) | -13% (+9%) |

   Ranges across runs do not overlap for spans and logs. The `reduced`
   configuration gives -13% to -31%.

2. **The watermark `fdatasync` accounts for the throughput loss.** Removing
   only that sync (`nowm` vs `diag`) raises throughput by 35-41% (batch
   500) and 33-51% (batch 50). `nowm` is then within -3% to +22% of
   `base`: spans at batch 500 run at 299,517/s against 300,099/s. The
   diagnostic timers cost little (`diag` is within +5% of `new`).

   Mechanism (`diag`): every group commit does a data `fdatasync`
   (mean 5.6-6.1 ms, p99 12.6-14.7 ms) and then a watermark store (mean
   2.7 ms, p99 6.3-7.3 ms), in series. With 8 writers a commit carries
   about 4 records, so request latency is mostly commit wait: commit p50
   is 14.7-16.8 ms with the watermark sync and 10.5 ms without it. Queue
   wait p50 drops from 5.2-7.3 ms to 3.2-5.2 ms. The ingest-order lock is
   not a factor (wait p99 <= 0.01 ms, hold p99 <= 0.05 ms).

3. **CPU per record rises less, and is only partly explained.** Without
   the watermark sync, CPU per record falls 6-15% for spans and logs
   (fixed per-second costs spread over more records), leaving `nowm` 6-16%
   above `base` for spans and logs and -1% to +10% for metrics. This
   residual is not attributed: `base` has no timers or profile.

4. **Where `fef7106` spends CPU** (exact thread CPU, `diag`, s per million
   records):

   | | Spans b500 | Logs b500 | Metrics b500 | Spans b50 | Logs b50 | Metrics b50 |
   |---|---|---|---|---|---|---|
   | Conversion | 1.45 | 1.06 | 1.68 | 8.04 | 4.63 | 1.82 |
   | WAL payload encode | 0.79 | 0.66 | 0.51 | 0.82 | 0.88 | 0.52 |
   | Flush, total | 2.77 | 3.06 | 3.01 | 4.88 | 3.31 | 2.23 |
   | of which sort | 0.97 | 0.90 | 0.86 | 1.20 | 0.68 | 0.83 |
   | of which Parquet write | 1.30 | 1.85 | 1.05 | 1.96 | 1.71 | 0.74 |
   | of which concat and split | 0.74 | 0.53 | 1.04 | 1.69 | 0.88 | 1.06 |
   | Process total | 10.06 | 8.54 | 7.98 | 24.88 | 19.24 | 8.62 |

   - Conversion has a large fixed cost per request: about 0.35 ms per
     span request and 0.20 ms per log request, plus about 0.7 us per
     record (fitted from the batch 50 and 500 runs: span requests hold 48
     and 496 spans, log requests 50 and 500 records). It dominates at
     batch 50.
   - The sampled profile (`new-profile`, coverage 70-83%; potentially
     affected by cleanup, superseded by the matched profiles below) agrees:
     conversion 10-18% of samples at batch 500 and 21-27% at batch 50;
     flush (sort, Parquet encode, zstd, other) 25-53%.
   - **Harness artifact:** 8-15% of samples are the harness cloning each
     request before ingest, and 13-28% are freeing the request after
     ingest (a server pays the free, but decodes instead of cloning).
     Both builds pay the same, but the clone inflates CPU per record.
   - Flush timers include compaction output written during the phase;
     compaction took 0% of profile samples.

5. **Flush kept up at `new` speeds.** No run had a retryable rejection
   (the 1 GiB memtable limit was never hit). At batch 50 memtable bytes
   are flat through every phase. At batch 500 the spans phase rises while
   the first memtables fill and then levels off; at the faster `base` and
   `nowm` rates (about 290k records/s) memtable bytes keep rising through
   the 3-4 s phases, consistent with flush being the bottleneck above
   about 250k records/s (BENCHMARKS.md). The phases are too short to show
   whether that backlog would reach the limit. Memtable bytes are each
   build's own accounting, which the accounting fix changed, so they are
   not comparable between `base` and the others; flush counts are
   (`base` flushes 33-44 times per batch-50 phase, `new` 7 times).

## Limitations

- WSL2 `fdatasync` latency is not representative of bare metal (R-01);
  the watermark's share depends on the device's sync latency.
- `nowm` drops a durability guarantee and is not a candidate build.
- The residual CPU difference (finding 3) needs a `base` profile or
  conversion micro-benchmark to attribute.
- The sampled profile loses 17-30% of samples (coalesced `SIGPROF`); use
  shares, not absolute counts.
- In-process only (no gRPC decode or network), one machine.

## Follow-up: concurrency 32 and matched profiles (2026-11-21, 22:09-22:31)

Additional builds and commands:

| Name | Source | Notes |
|---|---|---|
| `base-profile` | `4f3fb7b` + this harness, `--features profile` | Built from `.tmp/r33/wt-base` like `base` |

```bash
CONC=32 BATCHES=500 bench-results/2026-11-21-r33/run.sh full 3 diag nowm
bench-results/2026-11-21-r33/run.sh matched 3 base-profile new-profile
```

`run.sh` now also logs, per run, all writes to the device
(`disk_written_mb`, this run's included) and the change in free space after
the run's data is deleted (`free_delta_mb`). Before each set, a 30 s idle
check wrote 1-3 MB with no change in free space; during the runs
`free_delta_mb` stayed between -8 and +1 MB (the run's own result files).
The disk was quiet.

### Concurrency 32, batch 500: `diag` vs `nowm`

Medians of 3 alternating runs (ranges in [`summary.md`](summary.md)).

| Signal | Concurrency | `diag` rec/s | `nowm` rec/s | Gap | Request p99 ms (`diag` / `nowm`) | Records per group commit (`diag` / `nowm`) |
|---|---|---|---|---|---|---|
| spans | 8 | 221,841 | 299,517 | +35% | 32.1 / 26.0 | 4.0 / 3.9 |
| spans | 32 | 448,770 | 513,280 | +14% | 49.9 / 43.8 | 11.0 / 9.1 |
| logs | 8 | 210,903 | 288,860 | +37% | 32.3 / 28.3 | 4.0 / 4.0 |
| logs | 32 | 524,280 | 626,872 | +20% | 55.0 / 42.1 | 14.9 / 13.9 |
| metrics | 8 | 134,670 | 189,960 | +41% | 32.7 / 26.9 | 4.0 / 4.0 |
| metrics | 32 | 442,401 | 550,458 | +24% | 40.1 / 35.2 | 15.9 / 15.5 |

- **The gap narrows but does not close.** At 32 writers, disabling the
  watermark sync increased throughput by 14-24% relative to the durable
  build (35-41% at 8 writers); the durable build's request p99 was 5-13 ms
  higher.
- **Larger commit groups help explain the narrower gap.** With more writers, each group
  commit carries 9-16 records instead of 4, so one watermark sync is shared
  by more records. The slower `diag` commit cycle (data sync 7.0-8.8 ms
  plus watermark 2.6-2.7 ms) collects slightly larger groups than `nowm`,
  which offsets part of its cost. Throughput still equals group size times
  sync rate: for spans, 11.0 x 82 syncs/s against 9.1 x 110 syncs/s
  predicts a ratio of 1.11; measured 1.14.
- **Neither build hit admission backpressure, but both accumulated flush
  backlog during the short runs.** At 32 writers memtable bytes rise
  through every phase in both builds (spans about 80 -> 350 MB, logs
  300-360 -> 590-660 MB, metrics 620-670 -> 780-860 MB of the 1 GiB
  limit), with 0-2 flushes per phase, and no run had a retryable
  rejection. The 3-6 s phases cannot show how the growing backlog would
  affect either build, or the gap between them, in longer runs.
- CPU per record is much higher at 32 writers (spans about 18 vs 10 CPU s
  per million records) in both builds; not investigated here.

### Matched CPU profiles: `4f3fb7b` vs `fef7106`

Same settings (`sync=always`, 8 tasks, full data, 99 Hz), 3 alternating
runs per build and batch, quiet disk, coverage 72-89%. CPU per million
records by category is the sampled share times the measured phase CPU
(tables in [`summary.md`](summary.md)). Medians, spans and logs:

| Batch | Signal | Total | Conversion | Flush (sort, encode, zstd, other) | WAL payload encode | WAL writer | Request clone (harness) + drop |
|---|---|---|---|---|---|---|---|
| 500 | spans | 8.11 -> 10.50 (+2.39) | +0.17 | +1.21 | +0.35 | +0.12 | +0.81 |
| 500 | logs | 6.79 -> 8.65 (+1.86) | +0.30 | +0.75 | +0.26 | +0.06 | +0.47 |
| 50 | spans | 19.34 -> 23.20 (+3.86) | +3.55 | -1.56 | +0.17 | +0.27 | +1.91 |
| 50 | logs | 15.13 -> 18.83 (+3.70) | +1.86 | -1.27 | +0.28 | +0.67 | +2.48 |

- **Batch 50: conversion is the main increase** (spans 3.29 -> 6.84,
  logs 2.20 -> 4.06 CPU s per million records), consistent with the
  per-request fixed cost of the 3B converter (typed attributes, complete
  resource and scope columns). Fewer, larger flushes after the accounting
  fix save 1.3-1.6.
- **Batch 500: the increase is spread out.** Flush (mostly sort and
  "other", which includes concat and split) +0.75 to +1.21, conversion
  +0.17 to +0.30, WAL payload encoding +0.26 to +0.35.
- **Identical code also got slower.** The harness clone and the drop of the
  same request objects (identical bytes in both builds; the generator did
  not change) cost 0.5-2.5 CPU s per million records more in `fef7106`.
  That part of the residual is not new code; peak RSS is the same at batch
  500 (1.65-1.73 GB in both builds), so memory size alone does not explain
  it. The cause (allocator state, cache or TLB effects of larger
  memtables, or CPU contention) is not identified by these runs.
- The metrics phase rose 2% (batch 500) and 16% (batch 50); conversion
  +0.13 to +0.41.

### Earlier profile: potentially affected by cleanup

During `full-new-profile-b50-1` free space on the disk rose by about 13 GB
(33 -> 46 GB, `raw/runs.log`): a large deletion by another process
overlapped the run. The quiet-disk repeat (`matched-new-profile-b50-*`)
confirms that its spans and logs totals were within 5% (22.91 vs 23.11-24.04
and 19.75 vs 17.87-19.26 CPU s per million records), but its metrics phase,
the last one, was 42% higher (12.46 vs 8.71-9.21). Treat the earlier
profile tables, and finding 4's sampled shares, as superseded by the matched
profiles; the exact thread-CPU timers of finding 4 come from the `diag`
runs, which did not overlap the cleanup.
