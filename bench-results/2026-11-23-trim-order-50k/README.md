# Trim ordering: due flush first, then trim (production) vs trim first (50k)

Question: with trimming after compaction enabled in both arms, does
flushing a memtable that became due during the compaction round *before*
the trim (the production order in `d35e69e`) keep due flushes from waiting
behind the trim? Does that cost anything else? The earlier on/off
comparison (`bench-results/2026-11-23-trim-streaming-50k/`) already
measured what trimming itself gains; this isolates the order. PLAN step 12,
R-28/R-36.

Generated tables: [`analysis.md`](analysis.md), from `analyze.py`, which is
based on the on/off analysis plus an ordering section. Raw:
`raw/NAME.json` (loadgen report and 1 s timeline), `raw/NAME-events.jsonl`
(server events), `raw/NAME-server.log`, `raw/NAME.log`, `raw/runs.log`.

## The implementation (`d35e69e`)

After a compaction round that completed at least one merge, with the
manifest lock released, `Engine::after_compaction`:
1. **Gate.** Does nothing unless `storage.compaction_malloc_trim` is on
   (the default) and the platform is Linux with glibc; elsewhere it is a
   no-op.
2. **Stop check.** Skips everything once the engine is shutting down or
   read-only.
3. **Pre-trim flush.** If a memtable is due, by the same `active_due`
   criteria as the maintenance flush, runs one flush pass. Error handling
   is unchanged: a retryable failure keeps the memtable for the next pass
   and does not end the maintenance pass, so retention still runs. If the
   engine turned read-only, the trim is skipped. An empty pass is skipped.
4. **Trim.** Calls `malloc_trim(0)` on a blocking thread, holding no
   engine lock, and records `malloc_trims` and `malloc_trim_micros` in
   `EngineStats`. `/metrics` exports both as `vraxelith_engine_*`.

The scheduler's between-merge policy is unchanged; there is no flush
priority.

Tests in `crates/vraxelith-storage/tests/maintenance.rs` make a memtable
due *during* compaction deterministically. A callback on the
`compaction-before-write` failpoint ingests from inside the merge, while
the manifest lock is held. They cover:
- the disabled switch: no early flush and no trim;
- a round without a merge: no trim;
- a memtable due during compaction is flushed before the trim starts.
  Removing the pre-trim flush makes it fail, along with the retryable and
  fatal tests that depend on that pass;
- an empty pre-trim flush pass is skipped;
- a retryable pre-trim flush failure keeps the memtable, still trims, and
  the next pass flushes;
- a fatal pre-trim flush failure skips the trim, and rows recover from the
  WAL.

`cargo test --workspace --all-features` passes (121 tests), and clippy
(`-D warnings`) and `cargo fmt --check` are clean.

## Method

- **Build.** One server binary: `d35e69e` plus
  [`diag-events-order-d35e69e.patch`](diag-events-order-d35e69e.patch)
  (sha256 `a62d8e3fb1476bafffe94b1f4cf02ae3e87857349f0a06b248c959e9f33ef4cc`;
  binary sha256
  `ea523f87d79c4b0f5810c326f024bda34f6448e8af4317e33dbe49818e3e0ad6`).
- **The patch** adds:
  - flush, compaction and trim events as JSON lines on CLOCK_MONOTONIC (the
    earlier diagnostic events), plus a `pre_trim_flush` event;
  - `VRAXELITH_DIAG_TRIM_ORDER=trim_first`, which skips the pre-trim flush
    pass. That restores the trim-first order of the earlier diagnostic
    trim. With the variable set, the ordering test above fails, which
    confirms the switch.
- **Arms.**
  - **flushfirst:** the production order.
  - **trimfirst:** with the variable set.

  Both run the production configuration (trim on by default), the
  production scheduler, sync=always and glibc defaults.
- **Generator.** `loadgen` at `ad4647b` (sha256
  `60eae05cef2ef3e32705accf70c68f85bfaa4d18553f03971e3b546ab87fbb11`).
- **Workload.** 50,000 records/s offered for 480 s, then 120 s idle, from
  a fresh server each run. Same signal mix and fixture-checked queries;
  same guards: 16 GiB server RSS, 6 GiB reserve. **No run hit a guard.**
- **Run order.** The arms alternated: flushfirst-1, trimfirst-2,
  flushfirst-2, trimfirst-3, flushfirst-3, trimfirst-1. trimfirst-1 was
  meant to run first, but the loop started before `run.sh` was written,
  so it ran last. Quiet host each time: 1-minute load below 2 (0.23-1.95
  at start). Commands are in `run.sh`.

## Results

### Flushes waiting across a trim

For each trim, memtables whose flush was pending when the trim started:
- **pre-due:** the memtable became due before the trim started;
- **during:** it became due during the call.

"Trim share" is the part of that memtable's wait spent inside the trim.

| Run | Trims (ms p50 / max) | Pre-trim flush passes | Trims with a pre-due memtable waiting | Pre-due: most a trim added / longest wait | Trims with a memtable due during the call | During: most a trim added / longest wait |
|---|---|---|---|---|---|---|
| trimfirst-1 | 37 (275 / 475) | 0 | 22 | 0.47 s / 20.3 s | 4 | 0.28 s / 0.7 s |
| trimfirst-2 | 37 (247 / 467) | 0 | 24 | 0.47 s / 22.3 s | 4 | 0.19 s / 1.4 s |
| trimfirst-3 | 38 (243 / 459) | 0 | 24 | 0.46 s / 22.5 s | 5 | 0.23 s / 1.5 s |
| flushfirst-1 | 37 (264 / 587) | 22 | 6 | 0.59 s / 4.3 s | 2 | 0.36 s / 0.4 s |
| flushfirst-2 | 37 (263 / 581) | 24 | 2 | 0.55 s / 2.7 s | 1 | 0.32 s / 0.3 s |
| flushfirst-3 | 37 (275 / 585) | 23 | 7 | 0.58 s / 3.5 s | 4 | 0.18 s / 0.2 s |

- **Trim first.** About two thirds of the trims (22-24 per run) start
  while a memtable that became due during the compaction round is still
  waiting. Each adds up to 0.47 s to a wait already up to 20-22.5 s long.
- **Due flush first.** The pre-trim flush runs before 22-24 trims per run.
  Only 2-7 trims still find a pre-due memtable waiting.
  - All 17 such memtables (8, 2 and 7 per run) became due during the
    pre-trim flush pass itself, after it had taken its work list. None
    were left over from compaction.
  - Their waits are short (at most 2.7-4.3 s), but the trim still adds up
    to 0.55-0.59 s to them.
- **Due during the call.** In both arms, 1-5 trims per run had a memtable
  become due during the call; it waits for the rest of the trim, at most
  0.36 s.
- **Trim length.** Trims are somewhat longer after a pre-trim flush:
  median 263-275 ms against 243-275 ms, and maximum 581-587 ms against
  459-475 ms. The flush frees its encode buffers just before the trim.

### Flush delays overall

| Arm (3 runs) | Flushes | Wait p50 | p90 | p99 | max |
|---|---|---|---|---|---|
| trimfirst | 451 | 0.00 s | 3.51 s | 19.75 s | 22.54 s |
| flushfirst | 455 | 0.00 s | 3.51 s | 17.03 s | 24.56 s |

The longest waits in both arms come from compaction rounds of up to
21-22 s holding the manifest lock (R-36), not from the trim.

### Memory, cost and latency

| Run | RSS peak / end of load / end of idle MB | Slope 240-480 s | RSS floor after trims MB | Server CPU s per M acked | Ingest p99 ms | Trace / window p99 ms | Longest ack gap ms | Peak memtable MB |
|---|---|---|---|---|---|---|---|---|
| trimfirst-1 | 5,307 / 4,148 / 470 | 1.7 MB/s | 615-1,465 | 23.7 | 35.0 | 76 / 35 | 808 | 577 |
| trimfirst-2 | 5,460 / 3,639 / 367 | 0.9 MB/s | 548-1,319 | 24.2 | 28.7 | 90 / 36 | 101 | 570 |
| trimfirst-3 | 5,710 / 4,183 / 389 | 3.6 MB/s | 790-1,871 | 23.5 | 31.5 | 76 / 32 | 112 | 592 |
| flushfirst-1 | 4,970 / 3,195 / 350 | 2.3 MB/s | 484-1,066 | 24.8 | 59.9 | 75 / 39 | 1,001 | 546 |
| flushfirst-2 | 4,441 / 4,207 / 357 | 3.2 MB/s | 637-1,208 | 22.6 | 27.8 | 70 / 31 | 164 | 592 |
| flushfirst-3 | 5,391 / 4,246 / 366 | 2.7 MB/s | 744-1,248 | 23.9 | 28.8 | 80 / 35 | 115 | 592 |

- **Overall.** All runs accepted 49,992-49,997 of 50,000 records/s, with
  no retries and no query mismatches.
- **Memory** is the same between the arms:
  - peak 4.4-5.7 GB;
  - 0.35-0.47 GB after idle;
  - an RSS floor after trims of about 0.5-1.9 GB, rising 0.4-2.8 MB/s.
- **CPU** medians are 23.9 (flushfirst) and 23.7 (trimfirst) s per
  million acknowledged records.
- **Ingest p99** medians are 28.8 and 31.5 ms; trace and window p99 are
  similar.
- **Two long acknowledgement gaps,** one per arm: 1.0 s in flushfirst-1 and
  0.8 s in trimfirst-1. Each happened about a second after a trim had
  ended, with no merge or flush running. The same two runs had the
  highest request max (1.15 and 0.84 s); flushfirst-1 also had the highest
  ingest p99 (59.9 ms). These are not attributable to the trim order.

## Conclusion

Keep the production order (due flush first, then trim):
- **Fewer delayed flushes.** It removes most cases where the trim delays a
  memtable that became due during the compaction round: from 22-24 trims
  per run with such a memtable waiting (on waits of up to 22 s) to 2-7. The
  remaining cases are memtables that became due during the pre-trim flush
  pass, and their waits were at most 4.3 s.
- **No other measured cost.** Memory, CPU, ingest and query latency are
  the same as trimming first.
- **Residual delay.** A memtable that becomes due during the pre-trim
  pass, or during the call, can still wait up to the trim's length
  (0.6 s here). Re-checking for due memtables after the pre-trim pass
  would shrink this further; it was not tested.

R-28 stays open: peak live memory inside a compaction round, spans and
metrics merging in memory, and no process-wide budget. R-36 stays open:
flush waits up to 24.6 s behind compaction rounds. Protobuf profiling and
allocator alternatives remain queued.

## Limits

- 50k only; synthetic data; three pairs; WSL2.
- Only acknowledgement gaps above 100 ms are logged. Per-request latencies
  are not timestamped.
