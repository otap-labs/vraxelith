# Sustained mixed-load baseline (PLAN step 12, 2026-11-21/22)

Question: what ingest rate can the current durable engine sustain while
users query it and background flush and compaction keep up?

Short answer on this host: **50,000 records/s** is the highest stable rate
observed, and only with a non-default allocator setting. **100,000
records/s** failed: a compaction round blocked flushes for up to 100 s,
memtables hit the 1 GiB limit and ingest stopped. With the production
allocator defaults, process RSS grew without bound at every rate (about
45 MB/s at 25,000 records/s) and hit the 16 GiB ceiling 100 s into the
50,000 records/s step; live heap stayed far lower. No production code was
changed; latency targets are not set, so p99 values are reported without a
pass/fail judgment.

## Setup

| Item | Value |
|---|---|
| Harness | `crates/vraxelith-bench/src/bin/sustained.rs` at `6acf6ef` (`2031ddc` adds the binary) |
| Engine | `EngineConfig` defaults as the server uses them: `sync=always`, synced watermark, 1 h partitions, memtable flush at 64 MiB per stream, 1 GiB memtable limit, 5 min memtable age, compaction at 4 segments (max 512 MiB input); `run_maintenance` every 1 s (the server default) |
| Host | AMD EPYC 7763, 16 vCPU, 31 GiB, Linux 6.18 WSL2, virtual NVMe; shared machine |
| Toolchain | `rustc 1.95.0`, release profile (`lto = "thin"`, `codegen-units = 4`) |

### Workload

- **Open loop.** A dedicated generator thread sends each request at its
  scheduled time regardless of earlier requests; retryable rejections are
  retried after 5 ms inside the request's own task. The generator's lag and
  the requests it skipped because 2,048 requests were already in flight are
  recorded separately.
- **Mix (records):** logs 50%, spans 30%, metrics 20%, about 500 records
  per request: logs 500 records (one resource), spans 62 traces x 8 spans,
  metrics one series x 5 point types x 100 points.
- **Timestamps:** 90% of requests in the minute before the step plus the
  step itself, 10% 5-55 minutes earlier.
- **Data:** 64 distinct requests per signal per step, cycled (generated
  for the next step while a step runs). Repeated data compresses very
  well, which makes segments small and decoded compaction inputs large
  relative to file size (see the findings).
- **Rates:** 25k, 50k, 100k, 150k, 200k, 250k, 300k, 400k records/s, 240 s
  each on one engine, stopping after the first failing step, then 90 s
  offering nothing.
- **Queries, back to back with 250 ms pauses:** trace-id lookup
  (`QueryEngine::trace`, the trace-by-id path) and
  `SELECT count(*) FROM logs WHERE service_name = ? AND timestamp in [from, to)`.
  Both are checked against fixtures ingested at the start of each step
  (4 traces of 8 spans, 200 logs under a unique service), and query every
  fixture so far, so they read memtables, flushed and compacted segments.
- **Harness overhead in the measured process:** cloning pooled requests,
  and one shared counter updated on every allocation (live heap).

### Stability criteria (all must hold for a step)

| Criterion | Rule |
|---|---|
| Generator kept up | No request skipped for the in-flight cap; generator lag p99 <= 50 ms |
| Acknowledged the offered rate | Records acknowledged within the step >= 98% of offered; in flight at step end <= 1 s of requests |
| No backpressure | No retryable rejection |
| Memtable not growing | Not (memtable at step end above 2 x 3 streams x 64 MiB = 384 MiB and its slope over the last two thirds of the step x step length >= 64 MiB) |
| Compaction keeping up | Live segments grow by at most 2 x 4 x 3 = 24 over the last two thirds |
| Queries correct | Every fixture query returned the expected count |

RSS is reported, not judged; a safety stop ends the run (below).

### Memory safety on a shared host

Each run is a fresh process. It starts only with at least 22 GiB of host
`MemAvailable` (and cgroup headroom, where a limit is set; none was), and
stops at once if process RSS exceeds 16 GiB or available memory falls
below a 6 GiB reserve. Headroom before each start is in the JSON and in
`raw/runs.log` (28.6-29.1 GiB available, no cgroup limit).

## Commands

```bash
source scripts/env.sh
cargo build --release -p vraxelith-bench --bin sustained     # at 6acf6ef
cp target/release/sustained .tmp/sustained/bin/sustained-6acf6ef
bench-results/2026-11-21-sustained/run.sh default default    # glibc defaults
bench-results/2026-11-21-sustained/run.sh arena2 arena2      # MALLOC_ARENA_MAX=2
.tmp/sustained/bin/sustained-6acf6ef --dir .tmp/sustained/data-ret \
  --out bench-results/2026-11-21-sustained/raw/default-retention.json \
  --rates 25000 --step-seconds 120 --drain-seconds 60 \
  --rss-limit-gib 16 --reserve-gib 6                         # retention check
# Diagnostic build: 6acf6ef + events.patch (engine flush/compaction events)
BIN=.tmp/sustained/bin/sustained-6acf6ef-events \
  bench-results/2026-11-21-sustained/run.sh events-arena2 arena2
python3 bench-results/2026-11-21-sustained/analyze.py        # summary.md, *.svg
```

Raw results: `raw/default.json`, `raw/arena2.json`,
`raw/events-arena2.json` (with `engine_events`),
`raw/default-retention.json`, their `.log` files and
`raw/runs.log`. Generated tables and 15 s time series:
[`summary.md`](summary.md); charts: [`default.svg`](default.svg),
[`arena2.svg`](arena2.svg), [`events-arena2.svg`](events-arena2.svg).
`raw/aborted-2031ddc-run1.log` is the first attempt (`2031ddc`), stopped by
hand after 5 minutes when RSS reached 11 GB at 25,000 records/s; that
prompted the live-heap counter and safety stops.

## Results

### Glibc defaults (`default`, the production configuration)

| Step | Offered | Acked/s | Retries | Request p99 ms | Trace p99 ms | Window p99 ms | RSS max MB | Live heap max MB | Memtable max MB | Flushes / compactions | Verdict |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 25,000 | 24,997 | 0 | 62 | 78 | 18 | 11,662 | 3,845 | 392 | 39 / 19 | stable |
| 1 | 50,000 | 50,004 | 0 | 59 | 119 | 37 | 17,197 | 4,104 | 738 | 30 / 14 | safety stop at 345 s (RSS 16 GiB), about 100 s into the step |

RSS grew steadily (0.6 GB at 20 s, 5.8 GB at 120 s, 11.6 GB at 240 s)
while live heap was mostly 0.2-1 GB with spikes to 3-4 GB. A separate
retention run (`raw/default-retention.json`: 120 s at 25,000 records/s,
then 60 s offering nothing) shows glibc keeping freed memory: RSS reached
5.04 GB and stayed there for the whole minute without load, while live
heap fell to 72 MB. Ingest, flush, compaction and
queries were otherwise keeping up in both steps (no retries, flat
memtables, correct queries, generator lag p99 about 1 ms).

### `MALLOC_ARENA_MAX=2` (diagnostic allocator setting)

Two runs (`arena2`; `events-arena2` is the same configuration with engine
event logging):

| Step | Offered | Acked/s | Retries | Not sent | Request p50 / p99 ms | Trace p99 ms | Window p99 ms | RSS max MB | Live heap max MB | Memtable max MB | Verdict |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 0 | 25,000 | 24,999 / 24,991 | 0 / 0 | 0 / 0 | 14 / 51-55 | 108-128 | 50-53 | 4,151-4,325 | 3,599-3,813 | 257 | stable |
| 1 | 50,000 | 49,978 / 49,976 | 0 / 0 | 0 / 0 | 20-21 / 75-85 | 234-268 | 125-165 | 5,745-5,859 | 3,520-3,980 | 338-378 | stable |
| 2 | 100,000 | 27,416 / 36,352 | 78,406 / 69,166 | 24,157 / 24,431 | 577-19,563 / 111,237-138,495 | 20,062-24,023 | 29,099-34,222 | 14,719-15,639 | 14,414-15,079 | 1,074 | failed: backpressure, acknowledged 27-36% of offered, generator fell behind |

- At 50,000 records/s RSS fluctuated between 3.6 and 4.7 GB in the last
  2 minutes of the step without a steady rise (default allocator: rising
  throughout), but CPU per
  acknowledged record was about 60 CPU s per million, against about 34 with
  the default allocator.
- **The generator** kept up in the stable steps (lag p99 9-28 ms) and fell
  behind in the failing step (lag p99 29-87 s), when the same overloaded
  process also starved it.
- **Queries** returned the expected counts in every run, including during
  the stall and the drain; their p99 rose to 20-34 s during the stall.

### Why 100,000 records/s failed (diagnostic events)

Engine events (`events.patch`, seconds on the run's monotonic clock):

| Interval | Median | Max |
|---|---|---|
| Memtable due -> flush starts waiting for the manifest lock | 0.00 | 99.9 |
| Flush lock wait -> acquired | 0.00 | 0.00 |
| Flush work, one memtable | 0.71 | 3.91 |
| Memtable due -> flush work ends | 0.93 | 121.2 |
| Compaction round (holds the manifest lock) | 0.00 | 93.0 |
| One merge | 1.56 | 68.4 |

1. At 510.9 s, 0.3 s after a flush round, the maintenance loop started a
   compaction round and held the manifest lock until 604.0 s: 8 merges,
   one of which (logs, 15 MB of input) took 68.4 s (530.4-598.8 s).
2. Flush runs in the same loop after compaction, so the three memtables
   that froze at 510.5-511.9 s waited until 604.0 s (and the logs memtable
   until 630.3 s). Once flush asked for the lock it got it at once: this is
   serialization in the maintenance loop, not lock contention.
3. Memtables reached the 1 GiB limit at about 530 s; from then until the
   round ended every ingest was rejected as retryable, and in-flight
   requests reached the 2,048 cap at about 545 s.
4. During the 68 s merge live heap rose from about 2 GB to 14.4 GB and fell
   to 2.0 GB as it ended. Compaction decodes, concatenates and sorts all
   inputs in memory, bounded only by compressed input bytes (512 MiB); the
   cycled pool data compresses so well that 15 MB of input holds far more
   rows than its size suggests (R-28).
5. Rejected retries kept about 9 CPU cores busy: `Engine::ingest` converts
   a request before checking the memtable limit, so every retry converts it
   again. Allocator contention with `MALLOC_ARENA_MAX=2` may also have
   slowed the merge; this was not isolated.
6. A second long round (708.6-787.3 s, 78.7 s, 10 merges) repeated the
   pattern. The backlog drained only partly in the 90 s drain.

The uninstrumented `arena2` run shows the same sequence (flush counter
frozen from about 505 s to 590 s, compaction counter frozen 515-590 s,
acknowledgements at zero from 530 s).

### Other observations

- **One-off start-up stall:** with glibc defaults, one acknowledgement took
  1.5 s at about 20 s, at the first flush; later flushes added under 50 ms.
  Not seen with `MALLOC_ARENA_MAX=2`; not explained.
- **CPU per record** in this harness (34-62 CPU s per million) includes
  queries, the request clones and the live-heap counter, and is not
  comparable with the in-process ingest benchmarks.

## Answer and open questions

- **Highest stable rate observed:** 50,000 records/s (both
  `MALLOC_ARENA_MAX=2` runs). With glibc defaults, 25,000 records/s met
  every criterion for its 4 minutes, but RSS was still growing at about
  45 MB/s, so no rate was shown to be sustainable over longer runs.
- **First failing rate:** 100,000 records/s (both `MALLOC_ARENA_MAX=2`
  runs). Rates between 50,000 and 100,000 were not tested.
- **Open:** whether the 68 s merge is mostly decoded size or allocator
  contention; the start-up stall; RSS growth with glibc defaults over
  longer runs at low rates; behaviour with realistic (less compressible)
  data.

## Limitations

- WSL2 on a shared host; `fdatasync` latency is not representative of bare
  metal (R-01). Background load average was 2-13 during the runs.
- The cycled request pool makes data far more compressible than real
  telemetry, which inflates decoded compaction inputs and understates disk
  usage.
- The harness runs in the engine's process: its generator, request clones,
  allocation counter and queries share CPU and the allocator with the
  engine.
- One run per configuration (plus one instrumented repeat); steps of 4
  minutes.
