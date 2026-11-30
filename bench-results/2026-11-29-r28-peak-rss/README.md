# R-28: what accounts for peak server RSS at sustained 75k

**Question.** In the sustained 75k concurrent-server runs, peak server RSS
reached 10.5 and 11.3 GB (`rab-b-1`, `rab-b-2` in
[`../2026-11-28-concurrency-ab-75k-early-release/`](../2026-11-28-concurrency-ab-75k-early-release/README.md)),
about twice arm A, and not explained by counted memory. What accounts for
it?

This is a measurement task.
- No production code changed.
- Published verdicts are unchanged: Question A yes, Question B met, and the
  2.0 GB span-RSS criterion recorded as failed.
- R-28 stays open.

## Short answer

The peak is **glibc keeping freed memory resident between trims**.
Allocations still alive did not account for it.
- **At the peak** (12,098 MB RSS):
  - live allocations were 331 MB;
  - the highest live value at any moment of the 154 s trim-free gap was
    1,208 MB.
- **The next `malloc_trim(0)`:**
  - returned 10,636 MB in 1.33 s;
  - live bytes rose slightly across it, 214 -> 254 MB;
  - file-backed resident memory stayed at 77 MB throughout.
- **Why the gap was long.** The production trim runs only after a
  compaction round that merged.
  - The peak fell in the longest round of the run: 139.5 s, 29 merges,
    including a 58 s level-4 logs merge.
  - Allocation churn of about 2 GB/s in that gap re-faulted pages inside
    glibc's arena address space and left them resident.
  - That address space had grown to 14.0 GB while live allocations
    stayed under 1.2 GB.

## Builds and commits

- **Main** at the start: `ac465fb`. Merged PRs: #12 (`304707a`, an
  ancestor of `ac465fb`) and #13 (`ac465fb`), verified with `gh pr view`.
- **Server:** `ac465fb` + [`diag-r28.patch`](diag-r28.patch).
  - Patch sha256 prefix `09d8dad952f82d7a`.
  - Binary `vraxelith-r28diag-ac465fb`, release `-p vraxelith-server`,
    sha256 prefix `3a91535461ba0cda`.
- **Diagnostics:** this directory, committed on branch
  `diag/r28-peak-rss`.
- **Production code between the published B binary (`de1afdc`) and
  `ac465fb`** (not on the ingest, flush or merge paths under
  `sync = always`):
  - the backup collision and directory-sync fixes;
  - stats/compaction lock order;
  - startup refusal checks;
  - WAL interval-mode deadline;
  - incremental recovery replay.
- **Harness:** [`run.sh`](run.sh) is the published `run.sh` with only the
  binary, output directory and scratch paths changed (`diff` in the
  commit). Unchanged:
  - pinned Collector v0.166.0 and `collector-grpc.yaml`;
  - `loadgen`, the mixed gRPC workload at 75,000 records/s, 1800 s load
    plus 300 s idle;
  - glibc defaults, `sync = always`;
  - server defaults, including `malloc_trim` after compaction rounds;
  - the 16 GiB RSS, 6 GiB reserve and disk guards.
- **Host:** WSL2 (kernel 6.18.58.1), 16 vCPUs, 31 GiB.

## 1. Saved evidence (`saved_analysis.py` -> [`saved_analysis.md`](saved_analysis.md))

Read first: the original allocator investigation
([`../2026-11-22-r28/`](../2026-11-22-r28/README.md)), the server trim
runs, the reservation-miss diagnosis
([`../2026-11-28-reservation-miss/`](../2026-11-28-reservation-miss/README.md)),
and the 75k early-release comparison.

| Run | Peak | Steepest 30 s rise | Trim-free gap with the peak | Ordinary 60 s |
|---|---|---|---|---|
| rab-b-1 | 10,514 MB at 1214 s | +5,305 MB, 1396-1427 s | 1093-1217 s (124 s) | 900-960 s, max 5,144 MB |
| rab-b-2 | 11,308 MB at 1218 s | +5,210 MB, 1416-1446 s | 1105-1220 s (115 s) | 1680-1740 s, max 4,407 MB |

What the saved data shows, in both runs:
- The peak is in the **longest gap between trims** of the run: 124 and
  115 s, against a median gap of 10 s.
  - Inside it, a long logs merge chain ran (L3, then a 56 s L4 merge,
    then wide L1 merges), with flushes continuing (61 and 56 published).
  - RSS climbed about 75 MB/s throughout the gap.
  - As the next trim ran, RSS fell from 10.5 to 1.4 GB (rab-b-1,
    1214-1216 s) and from 11.3 to 1.1 GB (rab-b-2, 1218-1220 s).
- Growth is anonymous memory in glibc secondary-arena heaps:
  - smaps arena heaps went from 1.5 to 10.4 GB in 208-234 heaps;
  - file-backed stayed at 70-71 MB;
  - the main heap and other anonymous memory stayed under 51 MB.
- **Counted memory stayed small:** memtables 42-199 MB, maintenance
  reservations at most 878 MB, the largest single merge's decode
  measurement 548 MB.
- Across all gaps, the RSS rise ranks with gap length (Spearman 0.94 and
  0.93) and with flushes published in the gap (0.93; collinear with
  length).

**Missing from the saved runs** (why step 2 was needed):
- live heap in the server;
- glibc free bytes, and how much of them is resident;
- exact trim times and the RSS each trim released (only a 1 s counter);
- compaction round boundaries;
- RSS faster than 1 s;
- query and ingest memory;
- which thread or arena retains pages.

Live heap is not inferred from RSS minus reservations.

## 2. Instrumentation ([`diag-r28.patch`](diag-r28.patch), record-only)

The patch has two parts:
- the published event patch (`diag-de1afdc.patch`, unchanged; it applied
  cleanly to `ac465fb`);
- R-28 additions, enabled only with `VRAXELITH_DIAG_EVENTS`, except for
  the allocator wrapper, which is always compiled into this diagnostic
  binary.

Every reading is written to the same events file on one clock,
`CLOCK_MONOTONIC`, which is also `loadgen`'s clock.

What each counter covers:

| Field | Source | Covers | Does not cover |
|---|---|---|---|
| `rss_kib`, `anon_kib`, `file_kib`, `shmem_kib` (200 ms) | `/proc/self/status` VmRSS, RssAnon, RssFile, RssShmem | Resident pages of the process, split by backing | Which allocation or subsystem owns a page |
| `live` | Counting `GlobalAlloc` wrapping `System` (glibc malloc, unchanged) | Requested bytes of Rust allocations not yet freed | malloc chunk overhead and rounding; C libraries that call malloc directly (zstd, lz4: counted by glibc in use, not here); thread stacks; non-malloc mmaps |
| `live_hwm` | Same, `fetch_max` on every allocation | Highest `live` since the previous sample, so peaks between samples are not missed | - |
| `tag_alloc[i]`, `tag_free[i]` | Same, by a thread-local tag | Bytes allocated (freed) by a thread while inside an operation: `ingest` (each poll of `Engine::ingest`), `flush` (the two `prepare_flush` blocking closures), `merge` (the `prepare_merge` blocking closure), `query` (each poll of the SQL and trace HTTP handlers, and the segment-verification closure); everything else is `other` | **Ownership.** Memory allocated under one tag and freed under another is not netted, so these are allocation volumes (churn), not live bytes per subsystem. Tasks spawned by a tagged future (for example DataFusion's) are `other`. |
| `mallinfo` (every 1 s, and before/after each trim) | glibc `mallinfo2` | `uordblks + hblkhd`: bytes glibc counts in use (including chunk overhead); `fordblks`: bytes in free chunks; `arena`: bytes obtained from the kernel for non-mmapped chunks | Residency. **`fordblks` includes free pages already returned with `madvise`**, so it can far exceed RSS. It holds each arena's lock while walking it (p50 7.9 ms, max 1.1 s, during a trim). |
| `trim` | `after_round` | Request, start and end of each `malloc_trim(0)`, with the readings above before and after | Why glibc chose which pages to release |
| `round` | `compaction_step` | End of each compaction round, its start and number of merges | - |

The `anon - live` column below is therefore an upper bound on
resident-but-free malloc memory. It also contains malloc overhead, thread
stacks and other anonymous mappings, which are not attributed further.

## 3. Validation and the guarded run

**Check (`check/`, 120 s load, 60 s idle).**
- 905 samples, largest gap 0.23 s.
- 13 trim events = the engine counter (13).
- Every input recorded.
- Live peaked at 533 MB (exact high-water mark) while RSS reached
  2,057 MB.
- Each trim released close to `anon - live`.
- Server CPU 14.5 s per million acked, against 13.5 for the published B
  check (one run each).

**Guarded run `r28-1` (`raw/`, analysis in [`analysis.md`](analysis.md)).**
- One 1800 s run at 75k, plus 300 s idle. It completed with no guard stop.
- Acked 74,999 of 75,000 records/s; 0 retries; 0 query mismatches; ack
  p99 7.4 ms.
- 10,362 memory samples (largest gap 1.31 s, during the largest trim);
  158 trims recorded = the engine counter.
- **The large peak reproduced at the same point in the load:**
  12,098 MB at 1259 s, against 10,514 and 11,308 MB at 1214 and 1218 s
  in the published runs.
- **Not comparable on CPU:**
  - 29.5 s per million acked, against 23.2 and 20.4 in the published B
    runs.
  - The counting allocator adds contended atomics on every allocation and
    free; `mallinfo2` also costs CPU.
  - This run's CPU figures are not used for any conclusion.

## 4. Findings (`r28-1`)

### Peak window

The trim-free gap 1105.4-1259.2 s; the next trim ran 1259.2-1260.6 s.
Units are MiB.

| Point | t s | RSS | anon | file | live | live HWM | glibc in use | glibc free | glibc arena system | anon - live | memtables | reserved |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| Previous trim ended | 1105.4 | 976 | 900 | 77 | 146 | 157 | 399 | 11,464 | 11,860 | 754 | 140 | 0 |
| 25% of gap | 1143.8 | 5,909 | 5,833 | 77 | 463 | 551 | 429 | 11,479 | 11,871 | 5,370 | 160 | 478 |
| 50% of gap | 1182.2 | 7,739 | 7,662 | 77 | 421 | 423 | 435 | 11,592 | 11,958 | 7,242 | 121 | 254 |
| Highest live in gap | 1225.5 | 10,467 | 10,390 | 77 | 1,146 | 1,208 | 1,111 | 12,215 | 13,322 | 9,244 | 170 | 651 |
| **Peak RSS** | 1259.0 | **12,098** | 12,022 | 77 | **331** | 406 | 403 | 13,650 | 14,017 | **11,691** | 132 | 218 |
| Trim start | 1259.2 | 12,076 | 12,000 | 77 | 214 | - | 239 | 13,782 | 14,017 | 11,785 | - | - |
| Trim end (+1.33 s) | 1260.6 | 1,441 | 1,364 | 77 | 254 | - | 292 | 13,714 | 14,002 | 1,110 | - | - |

- glibc columns come from the latest `mallinfo2` sample at or before the
  point (at most 1 s earlier); the trim rows are taken at the trim.
- Memtables and reservations are from `/metrics` at 1 s.
- Running during the gap: one compaction round of 29 merges (139.5 s), the
  longest of 158 rounds that merged (median 1.4 s). It included logs
  L3 (15.6 s) and L4 (58.2 s, 36.8 M rows), then wide L1 and spans and
  metrics merges. 61 flushes ran alongside it.
- Allocation volume in the gap: 321.9 GB in 154 s, about 2.1 GB/s.
  - By tag, in MB/s: merge 1,266, other 484, flush 191, ingest 142,
    query 13.
- **Unattributed at the peak:**
  - 11,691 MB of `anon - live`;
  - 10,636 MB of it was released by the trim, so it was free malloc
    memory that was resident;
  - the remaining 1,110 MB after the trim (overhead, stacks,
    partially-used pages, other mappings) is not attributed.

### Answers

**Did live allocations grow?** Only modestly, and not with RSS.
- Over the load phase, live had a median of 239 MB and a maximum of
  1,146 MB; the exact high-water mark was 1,208 MB.
- In the peak gap, RSS rose 11.1 GB while live stayed between 50 and
  1,146 MB.
- At the RSS peak, live was 331 MB.

**Did resident memory stay high after the allocations fell?** Yes.
- Within the gap, live repeatedly fell back to 50-460 MB while RSS kept
  rising.
- The next trim released 10,636 MB in 1.33 s, with live 214 -> 254 MB.
- Over the load phase, 157 trims released 297.5 GB in total, while live
  across them changed by +1.4 GB in sum.
- glibc's free bytes did not move across the trim (13,782 -> 13,714 MB):
  the pages stayed in glibc's free lists, and only their residency was
  returned.

**Did file-backed mappings contribute materially?** No.
- RssFile was 68-77 MB for the whole run, and shmem was 0.
- The published runs show the same: 70-71 MB.

**What connects the growth to an operation?**
- **Attribution (mechanism, from code and the event order):**
  - The trim runs only in `after_round`, after a compaction round that
    merged.
  - The peak gap is exactly the longest round: 1105.4 s is the previous
    trim, and the round ran 1119.7-1259.2 s.
  - So the compaction scheduler's round length decides **how long freed
    memory accumulates** before it is returned.
  - The same holds in both published runs: the peak was in the longest
    trim-free gap, 124 and 115 s.
- **Not attributed to the long round's own allocations.**
  - Among the 55 gaps over 10 s, RSS rose at a median of 142 MB/s
    (p10 72, p90 184).
  - The peak gap had the slowest rate, 72 MB/s; the 65 s gap had
    115 MB/s.
  - The peak is high because the gap was long, not because accumulation
    was faster.
- **Coincidence only:**
  - Across the 156 gaps, the rise ranks with bytes allocated in the gap
    (Spearman 0.80) and gap length (0.75) more than with live maximum
    (0.57).
  - Measured every 200 ms outside trims, RSS rose fastest while a flush
    ran: +346 MB/s with only a flush, +291 with both a flush and a merge,
    +129 with only a merge, +63 with neither.
  - These are time coincidences, not ownership. Merges allocate most
    (1.13 TB over the load) but coincide with slower RSS growth than
    flushes. The tag counts are churn, and cannot say whose freed chunks
    stay resident.
- **Context:** glibc's arena address space grew from 2.2 GB at 30 s, to
  11.4 GB by 600 s, to 14.0 GB at the peak, while live stayed under
  1.2 GB.
  - The smaps arena-heap count was 202-238.
  - Churn between trims re-faults pages inside that address space, so it
    is the ceiling for retained resident memory: peak RSS was 86% of it.
  - Why glibc spreads allocations over about 200 heaps instead of reusing
    free chunks was not measured (no per-arena or per-thread data).

## Limits

- One instrumented run, one host (WSL2), synthetic and compressible
  workload, diagnostic build.
- Higher CPU in the diagnostic build:
  - CPU per record was about 27-45% above the published B runs.
  - The peak reproduced at the same time and size class, but timing
    effects of the extra CPU are not excluded.
- `mallinfo2` holds arena locks while walking them. Its slowest calls
  (0.25-1.1 s) overlapped the largest trims and delayed those samples.
  The trim's own before and after readings are unaffected.
- Tags measure allocation volume by the allocating thread, not ownership
  of retained pages. Untagged (`other`) churn is large (800 GB over the
  load) and unexplained by subsystem.
- The 1,110 MB of `anon - live` left after the largest trim is
  unattributed.

## Recommended next decision (not implemented)

**The decision:** whether to decouple returning free memory from
compaction round completion.

Possible forms:
- trim after each merge instead of each round;
- trim on a timer while maintenance runs;
- trim after a set amount of allocation.

This is a production behaviour change and needs its own measured A/B. It
is not tuning of the allocator.

**What this evidence predicts** if retained free memory between trims is
the whole explanation:
- Peak RSS is about the live high-water mark, plus the per-gap
  accumulation rate (p90 184 MB/s here) times the longest interval
  between trims, plus about 1.1 GB that trims cannot return.
- Trimming at most every 10 s would predict roughly 4 GB at this
  workload (1.2 + 1.8 + 1.1), against 12.1 GB.
- Cost seen here:
  - trims took p50 276 ms and at most 1.33 s on a blocking thread;
  - 48 s of trim time in 1800 s;
  - ack latency near the largest trim stayed at most 15.6 ms per second;
  - more frequent trims each release less, and their cost per call was
    not measured.

**Smallest further diagnostic, only if per-arena attribution is wanted
first:**
- record `malloc_info(3)` at trim start (per-arena system and free sizes);
- record each thread's arena.

That would show whether the retained pages sit in the blocking-pool
threads' arenas (flush and merge) or in the Tokio workers' (ingest,
queries).

Not done here: allocator swaps, `MALLOC_ARENA_MAX`, tuning, a memory cap,
or a higher rate.

## Reproduce

```
# server: git checkout ac465fb && git apply diag-r28.patch
#         cargo build --release -p vraxelith-server; copy target/release/vraxelith
#         to .tmp/r28peak/bin/vraxelith-r28diag-ac465fb
RAW_DIR=$PWD/check LOAD_S=120 IDLE_S=60 ./run.sh r28chk-1 75000
RAW_DIR=$PWD/raw ./run.sh r28-1 75000
python3 -B saved_analysis.py                       # -> saved_analysis.md
python3 -B analyze.py check r28chk-1 > check/analysis.md
python3 -B analyze.py raw r28-1 > analysis.md
```
