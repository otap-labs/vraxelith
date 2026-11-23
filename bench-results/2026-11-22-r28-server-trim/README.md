# R-28: malloc_trim(0) after compaction, measured in the server

Question: can the production server return the free memory glibc retains
(see `bench-results/2026-11-22-r28/`) to the OS without a meaningful
pause? Compared: trimming off vs `malloc_trim(0)` after each compaction
round that merged segments. Diagnostic build only; the production default
is unchanged. PLAN step 12, R-28.

Generated tables: [`analysis.md`](analysis.md) (from `analyze.py`). Raw:
`raw/NAME.json` (loadgen report and 1 s timeline), `raw/NAME-events.jsonl`
(server flush, compaction and trim events), `raw/NAME-server.log`,
`raw/runs.log`.

## Build

- Revision `ad4647b` with [`diag-trim.patch`](diag-trim.patch) applied for
  the server build only. The `git_commit` in each JSON is `ad4647b`.
  - Patch sha256 `0e9fc134aa19946315bfba075f6608e6bedac5a060aeb04041812383bb456bfb`.
  - Server binary (`.tmp/r28trim/bin/vraxelith`, release) sha256
    `ae4f0ab57943c04a120bdbe65390c2f9e284cbf2da8570a788d6164d8e39cffe`.
- Generator: `loadgen` built at `ad4647b` without the patch, sha256
  `60eae05cef2ef3e32705accf70c68f85bfaa4d18553f03971e3b546ab87fbb11`.
  `ad4647b` adds acknowledgement-gap logging and a CLOCK_MONOTONIC t0.
- Production engine code is otherwise as of `2cf6a66`.
- What the patch does:
  - **Events.** `VRAXELITH_DIAG_EVENTS=PATH` writes flush, compaction and
    trim events as JSON lines on CLOCK_MONOTONIC. These are the event points
    of `bench-results/2026-11-22-sustained-2cf6a66/events-2cf6a66.patch`,
    written to a file instead of memory.
  - **Trim.** `VRAXELITH_DIAG_TRIM=after_compaction` makes `run_maintenance`
    call `malloc_trim(0)` on a blocking thread when `compact()` returns at
    least one merge.
  - **Lock and loop.** `compact()` has already returned, so the manifest
    lock is released. The trim is awaited inside the maintenance loop, so
    the next flush check waits for it; this is the delay measured below.
  - **Arms.** Both arms use the same binary; only `VRAXELITH_DIAG_TRIM`
    differs. Both write events.

## Method

```
for i in 1 2 3; do
  bench-results/2026-11-22-r28-server-trim/run.sh off-$i off;  sleep 60
  bench-results/2026-11-22-r28-server-trim/run.sh trim-$i trim; sleep 60
done
python3 -B bench-results/2026-11-22-r28-server-trim/analyze.py
```

- Same workload as `bench-results/2026-11-22-r28/` (server mode), sent by
  the separate `loadgen` process over OTLP/gRPC:
  - 25,000 records/s offered, open loop, for 480 s, then 120 s idle with
    no ingest and no queries.
  - Same signal mix and fixtures, with fixture-checked trace and window
    queries over HTTP.
  - `auth.mode = "none"`, glibc allocator defaults, engine defaults
    (sync=always, synced watermark, current scheduler).
- Alternating arms, with 60 s between runs. Each run starts only once the
  1-minute load average is below 2; the values are in `raw/runs.log`
  (0.74-1.91 at start).
- Guards: start only with 22 GiB available; stop at 16 GiB server RSS or
  below a 6 GiB reserve. No run hit a guard. The `server ... exit=0` lines
  in `raw/runs.log` are not real exit codes: `$?` was logged after
  `$(date)`. Fixed in `run.sh` afterwards.
- Host: WSL2, 16 vCPUs, glibc 2.43, shared machine.
- Acknowledgement gap: a period in which no request was acknowledged at
  all. At 50 requests/s the normal gap is about 20 ms; every gap above
  100 ms is logged.

## Results

| Run | Server RSS peak / end of load / end of idle MB | Server CPU s per M acked | Ingest p99 ms | Trace p99 ms | Window p99 ms | Request max ms |
|---|---|---|---|---|---|---|
| off-1 | 13,038 / 12,605 / 3,830 | 28.1 | 43.1 | 43.8 | 15.0 | 122 |
| off-2 | 13,937 / 13,129 / 5,339 | 29.5 | 44.1 | 40.9 | 16.8 | 781 |
| off-3 | 11,223 / 10,883 / 4,301 | 28.2 | 44.6 | 46.5 | 16.4 | 223 |
| trim-1 | 4,857 / 767 / 410 | 28.7 | 42.7 | 40.0 | 16.0 | 210 |
| trim-2 | 5,125 / 560 / 455 | 29.7 | 43.4 | 47.6 | 17.2 | 134 |
| trim-3 | 5,015 / 523 / 398 | 29.0 | 44.7 | 47.5 | 17.4 | 199 |
| **off, median** | **13,038 / 12,605 / 4,301** | **28.2** | **44.1** | **43.8** | **16.4** | |
| **trim, median** | **5,015 / 560 / 410** | **29.0** | **43.4** | **47.5** | **17.2** | |

All runs acknowledged 24,996-25,001 of 25,000 records/s, with no retries
and no query mismatches. Each flushed 78 times and had 19 compaction rounds
that merged. Generator CPU was 5.8-6.6 s per M acknowledged records.

### Trims and the next flush

| | trim-1 | trim-2 | trim-3 |
|---|---|---|---|
| Trims (all released memory) | 19 | 19 | 19 |
| Trim duration p50 / max ms | 195 / 330 | 224 / 346 | 221 / 337 |
| Total trim time over 480 s | 4.2 s | 4.4 s | 4.3 s |
| Server RSS released per trim, median / largest MB | 1,402 / 3,912 | 1,336 / 3,522 | 1,517 / 4,184 |
| Memtables that became due during a trim | 0 | 0 | 0 |
| Longest memtable due to flush start, s (off runs: 9.8-10.7) | 10.6 | 9.8 | 9.4 |
| Acknowledgement gaps > 100 ms within 1 s of a trim | 0 | 0 | 0 |
| Longest acknowledgement gap in the run, ms (off runs: 114-796) | 149 | 118 | 141 |

- **Flush delay (corrected; per-trim detail in
  [`analysis-per-trim.md`](analysis-per-trim.md)).** No memtable became due
  *during* a trim. However, 27 of the 57 trims (9 per run) started while a
  memtable was already waiting: it had become due during the compaction
  round just before. The maintenance loop awaits the trim, so each of
  these trims (108-346 ms) added its full duration to the wait of 33
  memtables. Their total waits were 0.6-10.6 s, mostly the compaction
  round (R-36). Across all flushes the arms' wait distributions are
  similar (p99 9.7 s with trim vs 9.8 s off, max 10.6 vs 10.7 s). An
  earlier version of this README called the flush question untested;
  that was wrong.
- **Acknowledgement gaps.** Only gaps above 100 ms are logged; shorter
  gaps are not resolved. No such gap overlapped a trim (+-1 s).
  In the trim arm the longest gap per run was 118-149 ms, and 4 of the 13
  gaps above 100 ms overlapped a compaction round. In the off arm the
  longest were 114-796 ms; the 796 ms gap (off-2, at 124 s) is the longest
  of all six runs.
- **Peak RSS.** In the trim arm the peak occurred inside the longest
  compaction round of each run (about 10 s, 4 merges), before that round's
  trim. That peak is the compaction working set plus memory not yet
  returned, which a trim after the round cannot reduce.

### RSS over time (server, MB)

| t s | off-1 | off-2 | off-3 | trim-1 | trim-2 | trim-3 |
|---|---|---|---|---|---|---|
| 60 | 2,165 | 2,599 | 2,192 | 887 | 856 | 825 |
| 180 | 5,810 | 6,048 | 4,936 | 1,245 | 1,360 | 1,112 |
| 300 | 8,709 | 8,834 | 7,640 | 782 | 738 | 665 |
| 420 | 11,822 | 11,234 | 10,222 | 1,352 | 1,275 | 1,176 |
| 480 (end of load) | 12,605 | 13,129 | 10,883 | 767 | 560 | 523 |
| 510 (idle) | 3,830 | 5,339 | 4,301 | 410 | 455 | 398 |

With trimming off, RSS grows throughout the load phase. With trim after
compaction there is no upward trend across the run: the 30 s samples from
30 to 480 s range from 0.39 to 2.2 GB.

Between trims, RSS still climbs:
- During compaction rounds.
- Also between rounds, to plateaus of 1.6-2.1 GB, because memory freed
  between compactions is retained until the next trim.

Each trim then returns most of it.

## Conclusion

In the server at 25,000 records/s, `malloc_trim(0)` after each compaction
round that merged segments:
- **Memory.** Removed the RSS growth: median end of load 0.56 vs 12.6 GB,
  end of idle 0.41 vs 4.3 GB, peak 5.0 vs 13.0 GB.
- **Cost.** About 3% server CPU per acknowledged record (median 29.0 vs
  28.2 s per M; the per-run ranges overlap). Ingest p99 was unchanged
  (43.4 vs 44.1 ms). Trace and window p99 were slightly higher (47.5 vs
  43.8 ms and 17.2 vs 16.4 ms), within the run-to-run range of the off arm.
- **Pauses, as measured.** Trims took 195-346 ms on a blocking thread.
  - No acknowledgement gap above 100 ms (the logging threshold) occurred
    within 1 s of any trim.
  - Trims delayed flushes that were already waiting behind the preceding
    compaction round: 27 of 57 trims each added their full 108-346 ms to
    such a wait. No memtable became due during a trim.
  - Shorter stalls, and query latency around individual trims, were not
    measured.

This confirms in the server what the in-process `mallinfo2` and trim runs
showed: most of the server's growth was free memory retained by glibc,
returnable to the OS.

## Limits

- One rate (25k), synthetic and highly compressible data, three runs per
  arm, WSL2.
- Compaction ran 19 rounds per run here. A workload with many more
  compaction rounds would trim more often, at about 200 ms per trim. A
  workload that compacts rarely would trim rarely, so retained memory
  could build up between trims; it reached 1.6-2.1 GB between rounds
  here.
- Trim time may grow with arena size and count. The largest trim here
  released 4.2 GB in under 0.35 s.
- Trimming does not bound peak memory. Live allocations during a merge
  (about 2.5 GB here, 8.8-13 GB in `bench-results/2026-11-22-compaction/`)
  are unchanged, so R-28 stays open for the process-wide budget and the
  decoded-compaction bound (PLAN step 13).
- Not tested: other allocators, trimming after flushes, or trimming on a
  timer in the server.
