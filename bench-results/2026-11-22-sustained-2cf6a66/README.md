# Sustained mixed load on 2cf6a66 vs the saved baseline (2026-11-22)

Measurement only. Same harness and method as
[`../2026-11-21-sustained/`](../2026-11-21-sustained/README.md) (baseline,
engine as at `495edac`; the baseline binaries were built from `6acf6ef`,
whose `crates/` and `Cargo.lock` are identical to `495edac`), now on
`2cf6a66`, which releases a compaction merge's decoded batches before
sorting.

Generated tables: [`comparison.md`](comparison.md) (side by side, per
rate) and [`summary.md`](summary.md) (per run, 15 s time series); charts
`*.svg`; raw JSON and logs in `raw/`.

## What was run

| Run | Binary | Allocator | Baseline counterpart |
|---|---|---|---|
| `default` | `2cf6a66` | glibc defaults (production) | `default` |
| `arena2` | `2cf6a66` | `MALLOC_ARENA_MAX=2` | `arena2` |
| `events-arena2` | `2cf6a66` + [`events-2cf6a66.patch`](events-2cf6a66.patch) | `MALLOC_ARENA_MAX=2` | `events-arena2` |
| `events-default` | `2cf6a66` + the same patch | glibc defaults | none |

Identical to the baseline: the `sustained` harness (unchanged since
`6acf6ef`), workload, rates (25k, 50k, 100k, ... records/s), 240 s steps,
90 s drain, stop after the first failing step, and the memory guards (start
only with 22 GiB available; stop at 16 GiB RSS or below a 6 GiB reserve).
The events patch has the same content as the baseline's
(`../2026-11-21-sustained/events.patch`), applied to `2cf6a66`.

```bash
source scripts/env.sh
cargo build --release -p vraxelith-bench --bin sustained        # at 2cf6a66
cp target/release/sustained .tmp/sustained/bin/sustained-2cf6a66
# events build: worktree at 2cf6a66 + events-2cf6a66.patch, same command
N=bench-results/2026-11-22-sustained-2cf6a66
$N/run.sh default default
$N/run.sh arena2 arena2
BIN=.tmp/sustained/bin/sustained-2cf6a66-events $N/run.sh events-arena2 arena2
BIN=.tmp/sustained/bin/sustained-2cf6a66-events $N/run.sh events-default default
python3 $N/compare.py; python3 $N/analyze.py
```

## Differences that affect the comparison

1. **Plain `arena2` stopped after 50k, so its 100k step is missing.** The
   50k step failed only the generator criterion (generator lag p99 51.1 ms
   against a 50 ms limit; baseline 27.6 ms). Every record was
   acknowledged, with no retries, flat memtables and correct queries: the
   harness's in-process generator fell marginally behind, not the engine.
   The 100k comparison therefore uses the `events-arena2` pair.
2. **Flush delay is only measured in events builds.** "Longest due ->
   flush start" needs the engine events; plain runs show n/a.
3. **`events-default` has no baseline counterpart.**
4. **Safety-stop times vary between runs of one configuration:** with
   glibc defaults, `default` stopped at 455 s and `events-default` at
   506 s. One run per configuration; RSS growth is not fully repeatable.
5. **Host:** 40 GB free disk at the start (baseline 45-46), 28.5-29.0 GiB
   available memory; load average 0.5-9 during the runs.

## Results by configuration

Peak values per step; times in ms unless marked.

### glibc defaults (production)

| Rate | Run | Accepted / offered | Retries | Request p99 | Trace p99 | Window p99 | Peak RSS MB | Peak live heap MB | Peak memtable MB | Due -> flush start, longest | Outcome |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 25k | baseline | 100% | 0 | 62 | 78 | 18 | 11,662 | 3,845 | 392 | n/a | stable |
| 25k | `default` | 100% | 0 | 16 | 41 | 16 | 8,983 | 2,401 | 245 | n/a | stable |
| 25k | `events-default` | 100% | 0 | 18 | 57 | 15 | 9,413 | 2,547 | 257 | 11.8 s | stable |
| 50k | baseline | 100% | 0 | 59 | 119 | 37 | 17,197 | 4,104 | 738 | n/a | safety stop at 345 s (RSS) |
| 50k | `default` | 100% | 0 | 41 | 108 | 33 | 17,196 | 2,452 | 379 | n/a | safety stop at 455 s (RSS), 213 s into the step |
| 50k | `events-default` | 100% | 0 | 24 | 103 | 28 | 16,821 | 2,629 | 377 | 14.9 s | stable |
| 100k | `events-default` | 100% | 0 | 19 | 53 | 21 | 17,210 | 1,525 | 262 | 1.9 s | safety stop at 506 s (RSS), 24 s into the step |

### `MALLOC_ARENA_MAX=2`

| Rate | Run | Accepted / offered | Retries | Request p99 | Trace p99 | Window p99 | Peak RSS MB | Peak live heap MB | Peak memtable MB | Due -> flush start, longest | Longest compaction round | No-ack seconds | Outcome |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 25k | baseline (events) | 100% | 0 | 55 | 128 | 53 | 4,151 | 3,599 | 257 | 12.1 s | 11.4 s | 0 | stable |
| 25k | `events-arena2` | 100% | 0 | 51 | 118 | 64 | 3,704 | 2,478 | 258 | 11.7 s | 11.1 s | 0 | stable |
| 50k | baseline (events) | 100% | 0 | 75 | 234 | 125 | 5,745 | 3,520 | 338 | 11.9 s | 12.4 s | 0 | stable |
| 50k | `events-arena2` | 100% | 0 | 86 | 289 | 152 | 4,851 | 2,570 | 357 | 11.6 s | 12.1 s | 0 | stable |
| 100k | baseline (events) | 36% | 69,166 | 138,495 | 20,061 | 29,099 | 14,719 | 14,414 | 1,074 | 118.3 s | 93.0 s | 118 | failed |
| 100k | `events-arena2` | 37% | 61,090 | 96,362 | 22,354 | 19,917 | 14,166 | 10,682 | 1,096 | 119.0 s | 94.4 s | 115 | failed |

The plain `arena2` pair agrees at 25k and 50k (peak live heap 3,813 ->
2,427 and 3,980 -> 2,614 MB; peak RSS 4,325 -> 3,384 and 5,859 -> 4,679
MB); see [`comparison.md`](comparison.md).

## Answers

**Does default-allocator RSS still grow throughout the 25k step? Yes.**
RSS rose steadily while live heap stayed flat at about 165-180 MB between
peaks:

| Seconds into the 25k step | 15 | 60 | 120 | 180 | 235 |
|---|---|---|---|---|---|
| Baseline RSS MB | 482 | 2,695 | 5,759 | 7,786 | 10,920 |
| `2cf6a66` RSS MB | 480 | 2,487 | 4,250 | 6,033 | 8,241 |
| `2cf6a66` live heap MB | 203 | 165 | 165 | 168 | 179 |

The growth is slower (about 35 MB/s against 47 MB/s) and both
default-allocator runs got further into the ramp before the 16 GiB
ceiling (455 s and 506 s against 345 s), but RSS still has no bound: it is
allocator retention, not live data.

**Does the tuned 100k step still stall behind compaction? Yes, unchanged.**
In `events-arena2` a compaction round held the manifest lock for 94.4 s
(510-604 s; baseline 93.0 s), including a 15 MB logs merge that took
72.1 s (baseline 68.4 s); memtables waited up to 119 s to start flushing
(baseline 118 s), reached the 1 GiB limit, and acknowledgements stopped for
115 s (baseline 118 s). Live heap during that merge levelled off near
10.2 GB instead of 14.4 GB. The isolated 12-18% merge speed-up did not
appear under load. With glibc defaults the run stopped on RSS at 506 s,
before that round would have started, so the stall is unconfirmed there.

## Recommendation

**Next engineering change: allocator retention.**

- In the production configuration it is the first limit reached at every
  rate: both default-allocator runs ended at the 16 GiB RSS ceiling within
  8.5 minutes, at 25k-100k records/s, while live heap stayed at 0.17-2.6 GB.
  No other limit was reached first in that configuration.
- Compaction memory: the early release lowered peak live heap by 26-40%
  per step and RSS growth at 25k by about a quarter, but did not change the RSS trend or
  the 100k stall. Further compaction-memory work alone would not address
  either failure measured here.
- Flush scheduling is the next limit once RSS is bounded: with
  `MALLOC_ARENA_MAX=2`, 100k records/s fails on a 94 s compaction round
  that delays flushes by up to 119 s, and even at 25k-50k flushes wait
  12-15 s behind routine rounds. It should follow allocator work, measured
  with the same harness.

R-28 and R-36 stay open.

## Limitations

- One run per configuration; synthetic, highly compressible data (a cycled
  request pool); shared WSL2 host.
- The `MALLOC_ARENA_MAX=2` numbers are a diagnostic configuration, with
  more CPU per record and more generator lag than glibc defaults.
