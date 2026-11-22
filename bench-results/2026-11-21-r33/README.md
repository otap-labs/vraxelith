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
   - The sampled profile (`new-profile`, coverage 70-83%) agrees:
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
