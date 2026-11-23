# R-36: flush priority between merges, at 50,000 records/s

Question: in the 50k server runs, how much of the longest flush waits comes
from *additional* merges started while a flush was already due? Does
giving that flush priority (between merges and before the trim) remove
the stalls, with compaction still making progress? Diagnostic build only;
production defaults are unchanged. PLAN step 12, R-36 (R-28 stays open).

Files:
- [`analysis.md`](analysis.md), from `analyze.py`.
- [`flush-waits.md`](flush-waits.md), from
  `../2026-11-22-r28-server-trim-50k/flush_waits.py`, which breaks down
  every wait of at least 2 s.
- Raw: `raw/NAME.json` (loadgen report and 1 s timeline),
  `raw/NAME-events.jsonl` (server events), `raw/NAME-server.log`,
  `raw/runs.log`.

## Step 1: breakdown of the saved 50k waits (no rerun)

From the saved event timelines of `bench-results/2026-11-22-r28-server-trim-50k/`
at `66e3336`
([`../2026-11-22-r28-server-trim-50k/flush-waits.md`](../2026-11-22-r28-server-trim-50k/flush-waits.md)):

- Every wait of at least 2 s, from memtable due to flush start, is split
  into four parts:
  - the remainder of the merge already running when the memtable became due;
  - additional merges started after it was due;
  - trim time;
  - other time: gaps between merges and other streams' flushes queued
    first.
- All required timestamps were present, so no rerun was needed.

| Runs | Wait time in waits >= 2 s | In-progress merge | Additional merges | Trim | Other |
|---|---|---|---|---|---|
| off (0-304 s) | 89-102 s per run | 35-40% | 48-51% | 0% | 8-17% |
| trim (full runs) | 252-325 s per run | 16-17% | 63-68% | 3-4% | 12-16% |

Longest wait per trim run (all three in the round that started at 401 s):

| Run | Wait | In-progress merge remainder | Additional merges (n, s, longest) | Trim | Other |
|---|---|---|---|---|---|
| trim-1 | 64.0 s | 6.1 s | 1, 44.0 s, logs 11.8 MB 44.0 s | 0.9 s | 12.9 s |
| trim-2 | 61.3 s | 0.7 s | 3, 49.6 s, logs 12.0 MB 40.9 s | 1.1 s | 10.0 s |
| trim-3 | 50.1 s | 0.2 s | 5, 41.6 s, logs 7.8 MB 22.3 s | 0.8 s | 7.5 s |

Additional merges were the largest part, so flush priority was the
experiment to run. The breakdown also bounds what priority can recover:
in each longest wait it is the additional merges plus the trim (42-51 s).

There is a floor, though. A memtable that becomes due *during* the
longest merge (22-44 s here) still waits for that merge, so scheduling
alone cannot bring the longest wait much below the longest single merge.

## Step 2: the experiment

- **Build.** One diagnostic server binary: `66e3336` plus
  [`diag-trim-flushprio.patch`](diag-trim-flushprio.patch) (sha256
  `c31f9687d672761595a63a7ca98298d52430996c0673def4c9a87d06953704f4`).
  It is `diag-trim.patch` (events, optional trim) plus a switch,
  `VRAXELITH_DIAG_FLUSH_PRIORITY=1`, with three effects:
  - **Yield.** `compact()` stops between merges once a flush is due, by the
    same due rule as `flush_locked`. It always completes at least one merge
    per call, so compaction keeps making progress. The rest of the round
    runs on the next maintenance pass.
  - **Flush before trim.** If a flush is due when `compact()` returns
    having merged, the maintenance loop flushes before the trim.
  - **Events.** `compaction_yield` and `flush_before_trim`.
- **Guarantees.**
  - **Manifest.** Each merge publishes its manifest before the yield
    check. A yield therefore ends a round exactly where a one-merge round
    already ends; the publication and WAL paths are unchanged.
  - **Tests.** All 32 `vraxelith-storage` tests pass with the switch on
    and off. They include the reference model across flush, compaction and
    restarts, crash points during flush, compaction and publication, and
    fidelity. Clippy is clean.
  - **Coverage gap.** The existing tests hit the yield only once (one
    yield in 241 merges).
  - **Focused test.** The patch adds
    `tests/flush_priority.rs`. With a frozen memtable, `compact()` stops
    after one merge; after a flush, the remaining merge runs, and then
    there is nothing left to merge. No row is lost or duplicated, also
    after reopening (WAL replay), and `verify` passes. The test fails
    without the switch (2 merges instead of 1).
- **Generator.** `loadgen` at `ad4647b`, the same binary as the trim
  experiments (sha256
  `60eae05cef2ef3e32705accf70c68f85bfaa4d18553f03971e3b546ab87fbb11`).
- **Arms.** Both arms set `VRAXELITH_DIAG_TRIM=after_compaction`, so both
  trim after every `compact()` call that merged; this is the identical
  trim policy.
  - `base` is the current scheduling.
  - `prio` adds `VRAXELITH_DIAG_FLUSH_PRIORITY=1`.
  - Prio splits rounds, so it trims more often: 49-58 trims vs 30-34.
- **Runs.**
  ```
  for i in 1 2 3; do
    bench-results/2026-11-22-r36-flush-priority/run.sh base-$i base; sleep 60
    bench-results/2026-11-22-r36-flush-priority/run.sh prio-$i prio; sleep 60
  done
  python3 -B bench-results/2026-11-22-r36-flush-priority/analyze.py
  python3 -B bench-results/2026-11-22-r28-server-trim-50k/flush_waits.py bench-results/2026-11-22-r36-flush-priority
  ```
- **Workload and guards.** Same as the 50k trim runs:
  - 50,000 records/s offered, open loop, for 480 s, then 120 s idle, from
    a fresh server process each run.
  - Same signal mix and fixture-checked queries; glibc defaults.
  - Quiet-host check: 1-minute load below 2 (0.48-1.92 at start).
  - Guards: 22 GiB available to start; stop at 16 GiB server RSS or below
    a 6 GiB reserve.

## Results

| Run | Longest flush wait s | Flush wait p99 s | Waits >= 10 s | Longest ack gap s | Ack gap time >= 1 s | Retries | Accepted / offered rec/s | Ingest p99 ms | Request max s | Trace / window p99 ms | Server CPU s per M acked |
|---|---|---|---|---|---|---|---|---|---|---|---|
| base-1 | 57.1 | 50.8 | 8 | 9.4 | 11.4 s | 24,682 | 49,997 / 50,000 | 6,225 | 13.3 | 225 / 55 | 27.6 |
| base-2 | >= 39.6 (stopped) | 11.7 | 3 | 0.25 | 0 | 0 | 49,992 / 50,000 | 50 | 0.26 | 151 / 35 | 25.8 |
| base-3 | 61.4 | 60.2 | 7 | 11.4 | 14.6 s | 27,197 | 49,998 / 50,000 | 8,823 | 17.9 | 298 / 79 | 31.7 |
| prio-1 | 36.5 | 34.3 | 3 | 0.49 | 0 | 0 | 49,995 / 50,000 | 41.5 | 0.48 | 121 / 38 | 25.6 |
| prio-2 | 43.9 | 40.7 | 3 | 0.79 | 0 | 0 | 50,000 / 50,000 | 85.3 | 0.89 | 199 / 51 | 26.4 |
| prio-3 | 42.5 | 37.1 | 3 | 0.86 | 0 | 0 | 49,996 / 50,000 | 71.9 | 0.86 | 136 / 55 | 26.7 |

| Run | Merges (longest s) | Live segments: max during load / end of load / end of idle | Peak memtable MB (limit 1,074) | Trims (total s) | Yields | Server RSS peak / end of load / end of idle MB | Query mismatches |
|---|---|---|---|---|---|---|---|
| base-1 | 92 (34.4) | 50 / 32 / 26 | 1,075 | 34 (10.2) | - | 14,299 / 2,618 / 815 | 0 |
| base-2 | 77 (8.5) | 40 / 27 / - | 1,040 | 30 (7.7) | - | 16,442 (guard) / - / - | 2 (see below) |
| base-3 | 92 (41.0) | 48 / 22 / 26 | 1,074 | 34 (10.2) | - | 14,949 / 1,835 / 744 | 0 |
| prio-1 | 85 (35.5) | 62 / 28 / 28 | 907 | 51 (12.9) | 34 | 11,493 / 599 / 482 | 0 |
| prio-2 | 84 (42.1) | 70 / 49 / 23 | 1,008 | 49 (12.5) | 31 | 12,424 / 1,159 / 383 | 0 |
| prio-3 | 105 (38.6) | 83 / 32 / 32 | 956 | 58 (13.9) | 30 | 13,244 / 685 / 467 | 0 |

- **base-2 hit the RSS guard at 437 s, inside its long compaction round.**
  - Its merges in progress are cut off, so its "longest merge" (8.5 s)
    and flush waits are truncated. At the kill, three memtables had
    already waited 33-40 s and were never flushed.
  - Its two query "mismatches" are one trace/window pair that got no
    response (`None`), consistent with the server being killed mid-query;
    the server log shows no errors.
  - Its retries and acknowledgement gaps cover only the time before the
    stall would have reached backpressure. The base arm's typical outcome
    is base-1 and base-3.
- **Backlog.** Live segments, across all streams, sampled every 30 s:

  | t s | base-1 | base-2 | base-3 | prio-1 | prio-2 | prio-3 |
  |---|---|---|---|---|---|---|
  | 300 | 26 | 21 | 23 | 26 | 23 | 29 |
  | 390 | 40 | 40 | 40 | 40 | 40 | 46 |
  | 420 | 25 | 27 | 25 | 37 | 37 | 43 |
  | 450 | 25 | stopped | 25 | 46 | 37 | 51 |
  | 480 | 36 | | 22 | 28 | 49 | 32 |
  | 600 | 26 | | 26 | 28 | 23 | 32 |

  Prio flushes during the long rounds, so live segments climb higher
  there (up to 62-83 per run). Compaction then catches up: 23-32 segments
  at the end of idle vs 26, with 84-105 merges vs 77-92.

### Where the remaining waits come from (prio)

| Run | Wait time in waits >= 2 s | In-progress merge | Additional merges | Trim | Other |
|---|---|---|---|---|---|
| base-1 / base-2 / base-3 | 298 / 125 / 314 s | 14% / 32% / 18% | 69% / 52% / 64% | 3-5% | 10-15% |
| prio-1 / prio-2 / prio-3 | 162 / 192 / 188 s | 87% / 85% / 67% | 0% / 0% / 21% | 0-1% | 11-14% |

Longest prio waits:
- **prio-1 and prio-2.** The memtable became due at 416 s, while a
  single logs merge was running; it waited out that merge's remaining
  29.4 s and 34.6 s. The merges took 35.5 s and 42.1 s on 11.2 MB and
  11.7 MB of input.
- **prio-3.** The logs memtable became due at 406.6 s, while the spans
  flush was running. That flush pass had already taken its work list (at
  406.4 s), so it did not include logs. The next `compact()` call (407.2 s)
  then ran its first merge (logs, 12.3 MB) for 38.6 s. The patch always
  runs a call's first merge, to guarantee progress.
- **Other.** The remaining 3.9-9.3 s of each wait is other streams'
  memtables, which had queued up during the merge, being flushed one by
  one first.

## Conclusion

**Flush priority removed the stalls in these runs, but not the long
flush waits.**
- **Stalls.** Retries went from 24,682-27,197 (base-1, base-3) to 0, and
  acknowledgement-gap time of 1 s or more from 11-15 s to 0. Ingest p99
  fell from 6.2-8.8 s to 42-85 ms, and request max from 13-18 s to
  0.5-0.9 s.
- **Accepted rate.** About 50,000 records/s in every run; base caught up
  through retries.
- **Flush waits.** The longest wait fell from 57-61 s (base-2: at least
  40 s when stopped) to 36-44 s, a median of 57.1 to 42.5 s. p99 fell
  from 51-60 s to 34-41 s.
- **Why the stalls went away.** Between merges, the other streams'
  memtables now flush. Peak memtable bytes stayed at 907-1,008 MB, under
  the 1,074 MB limit (base: 1,040-1,075). That margin is thin: 66-167 MB,
  or 6-16% of the limit.
- **Compaction.** It kept making progress; the backlog rose during the
  long round and drained after it.
- **Memory.** Peak RSS fell from 14.3-16.4 GB to 11.5-13.2 GB.
- **CPU.** Server CPU per acknowledged record was 25.6-26.7 vs 27.6-31.7 s
  per M; base's figure includes its retries.

**What scheduling can still recover: little.**
- **Merge floor.** With priority on, one in-progress merge now accounts
  for 67-87% of the remaining long-wait time, and the longest waits sit
  on single logs merges of 35-42 s.
- **Ceiling.** Any scheduling that leaves a running merge alone is
  bounded by that merge's length. The rest is:
  - the queued flushes of other streams (3.9-9.3 s per longest wait);
  - the always-run first merge of a call (prio-3, 38.6 s). Re-checking
    for due memtables after a flush pass, or before a call's first merge,
    could avoid it, at some risk to compaction progress.
- **Also unaddressed.** Priority does not shorten the merge, nor bound
  its memory: those same merges drove RSS to 11.5-13.2 GB.

**Recommended next experiment: the long logs merge itself.**
- **The merge.** 11-12 MB of compressed logs input taking 35-44 s. That
  is the same class as the captured 9.1M-row merge in
  `bench-results/2026-11-22-compaction/` (14.7 MB, 32.5 s after the
  early release, 8.8 GB peak live heap).
- **Experiment.** Bound merges by decoded size or rows, not compressed
  bytes. Include the picker regression test for an oversized first
  segment (R-36 notes).
- **Measure.** Merge time and peak live heap on that capture, then this
  50k workload with the same trim policy, with and without flush
  priority. Judge by longest flush wait, acknowledgement gaps, accepted
  rate and backlog.
- **Alternative.** Holding the manifest lock only for publication would
  let flushes run during a merge and remove the merge floor from flush
  waits. It would not reduce merge memory; whether merge publication
  stays correct when flushes interleave needs its own design.

## Limits

- 50k only, synthetic and compressible data, three runs per arm, WSL2.
- base-2 was stopped by the RSS guard during the long round; its flush
  waits after about 400 s are truncated.
- Priority has to stay below the memtable limit to avoid backpressure; at
  50k the margin was 6-16%. A higher rate, or a longer merge, would
  exceed it.
- More trims with priority: 49-58 vs 30-34, 12.5-13.9 s vs 7.7-10.2 s of
  trim time per run.
- Ack gaps are logged only above 100 ms. Per-request latencies have no
  timestamps.
- Not enabled by default. R-28 stays open: trimming cannot cap live merge
  memory. R-36 stays open.
