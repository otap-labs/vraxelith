# Flush priority between merges (production scheduler), 50k A/B

Change under test: `f657e85` (`storage: background compaction yields to a
due flush between merges`).
- **Background rounds yield.** Background maintenance stops a compaction
  round before starting another merge once at least one merge has
  published and `flush_due()` is true. The loop then starts its next pass
  at once: flush first, then resume compaction.
- **Explicit `compact()`** keeps running the whole round.

Compared with `2bfa499`, the previous scheduler, at 50,000 records/s.
Production streaming logs compaction and trim settings (trim on, due flush
before trim) are identical in both arms. PLAN step 12, R-36.

Generated tables: [`analysis.md`](analysis.md) from `analyze.py`, which is
based on the stream-merge A/B analysis. Raw: `raw/NAME.json` (loadgen
report and 1 s timeline), `raw/NAME-events.jsonl` (server events),
`raw/NAME-server.log`, `raw/NAME.log`, `raw/runs.log`.

## Tests (regular storage suite)

`crates/vraxelith-storage/tests/maintenance.rs`, module `flush_priority`.
A failpoint callback inside the merge makes memtables become due during
compaction deterministically. The tests:
- **A memtable that becomes due during a merge is flushed before the next
  merge starts.** Trimming is off, so only the scheduler can do it. The
  first pass yields after one merge; the second flushes, then merges.
- **Explicit `compact()` runs the whole round,** with no flush between
  merges.
- **Compaction keeps progressing with several due tenants.** Two tenants
  have two merge groups each, and at every merge three other tenants get
  due memtables: two by age (`memtable_max_age` of 1 ms) and one by size.
  Every pass completes exactly one merge, the loop finishes, and both
  tenants end fully merged (one level-1 segment per partition).
- **The real loop flushes promptly with trimming off.** With a 30 s tick,
  an age-due memtable (which sends no wake-up notification) from the
  first merge is flushed before the second merge, within seconds.

Checks on the tests:
- Disabling the yield (background rounds run whole) fails the first,
  third and fourth tests.
- Removing the immediate next pass fails the fourth.
- The existing maintenance tests (trim, pre-trim flush, failures) pass
  unchanged.
- `cargo test --workspace --all-features` passes (125 tests), and clippy
  `-D warnings` and `cargo fmt --check` are clean.

Merge publication and recovery are unchanged: a yield happens only between
merges, after the previous merge's manifest is published.

## Method

- **Binaries.** Both arms run production code plus an events-only
  instrumentation patch: flush, compaction and trim events as JSON lines,
  plus a `compaction_yield` event in `new`. Neither sets the patch's
  ordering switch.
  - `base`: `2bfa499` plus [`diag-events-2bfa499.patch`](diag-events-2bfa499.patch)
    (sha256 `a62d8e3f...`); binary
    `ea523f87d79c4b0f5810c326f024bda34f6448e8af4317e33dbe49818e3e0ad6`,
    identical to the build used in
    `bench-results/2026-11-23-trim-order-50k/`.
  - `new`: `f657e85` plus [`diag-events-f657e85.patch`](diag-events-f657e85.patch)
    (sha256 `ca357cbd...`); binary
    `005f599d89ed2581d4874adef58c435c629a310f014d48aa447256892361b049`.
  - Generator: `loadgen` at `ad4647b` (sha256 `60eae05c...`).
- **Settings.** Production configuration: trim after compaction on, sync=always,
  glibc defaults.
- **Workload.** 50,000 records/s for 480 s, then 120 s idle (the drain),
  from a fresh server each run, with fixture-checked queries.
- **Runs.** Three alternating pairs (`base-N`, then `new-N`) on a quiet
  host (1-minute load below 2; 0.72-1.98 at start). Commands are in
  `run.sh`.
- **Guards.** Start with 22 GiB available; stop at 16 GiB server RSS or
  below a 6 GiB reserve. No run hit a guard.
- **Flush wait.** Measured from a memtable becoming due (size threshold)
  to its flush work starting. It is split into the remaining time of the
  merge running when it became due, additional merges started during the
  wait, trim, other streams' flushes, and the rest.

## Results

### Flush waits

| Run | Rounds (yielded) | Longest flush wait | Longest time behind additional merges | Time behind additional merges, all waits >= 2 s | Longest time behind the in-progress merge (logs / spans or metrics) | Waits >= 2 s / >= 10 s | Total time in waits >= 2 s |
|---|---|---|---|---|---|---|---|
| base-1 | 36 (0) | 19.5 s | 15.2 s | 74.9 s | 14.3 / 7.9 s | 24 / 5 | 161 s |
| base-2 | 37 (0) | 17.1 s | 15.0 s | 44.7 s | 13.0 / 9.9 s | 24 / 4 | 164 s |
| base-3 | 37 (0) | 18.5 s | 13.8 s | 70.4 s | 13.4 / 8.6 s | 23 / 5 | 152 s |
| new-1 | 49 (19) | 14.2 s | 0.17 s | 0.0 s | 12.4 / 10.2 s | 15 / 3 | 89 s |
| new-2 | 57 (24) | 10.1 s | 0.69 s | 0.0 s | 8.5 / 4.6 s | 9 / 1 | 45 s |
| new-3 | 48 (16) | 16.2 s | 0.30 s | 0.0 s | 13.7 / 6.3 s | 15 / 2 | 81 s |

Medians: total time behind additional merges, over all waits, was 76.6 s
for base and 1.1 s for new.

- **Time behind additional merges is gone.** Without priority it was
  27-46% of the time spent in long waits, up to 15 s for a single flush.
  With priority no wait of 2 s or more includes any, and the largest
  single remnant is 0.69 s.
- **Shorter long waits.** The longest flush wait fell from 17.1-19.5 s to
  10.1-16.2 s. Total time in waits of at least 2 s fell from 152-164 s to
  45-89 s per run.
- **What remains is the merge already running** when the memtable became
  due: 83-88% of long-wait time with priority. That is logs merges up to
  13.7 s and spans/metrics merges up to 10.2 s (R-36), plus other streams'
  flushes queued behind it (up to 2.5 s).

### Load, memory and latency (480 s load)

| Run | Accepted / offered rec/s | Retries | Ingest p99 ms | Trace / window p99 ms | Request max ms | Longest ack gap ms | Server CPU s per M acked | Peak memtable MB | Peak RSS MB | Trims |
|---|---|---|---|---|---|---|---|---|---|---|
| base-1 | 49,996 / 50,000 | 0 | 37.0 | 81 / 51 | 130 | 138 | 26.3 | 547 | 4,732 | 36 |
| base-2 | 49,993 / 50,000 | 0 | 36.9 | 84 / 44 | 153 | 151 | 26.2 | 524 | 4,611 | 37 |
| base-3 | 50,000 / 50,000 | 0 | 34.3 | 68 / 44 | 106 | 104 | 25.1 | 525 | 4,855 | 37 |
| new-1 | 49,992 / 50,000 | 0 | 40.3 | 77 / 31 | 574 | 514 | 25.0 | 413 | 4,285 | 49 |
| new-2 | 49,991 / 50,000 | 0 | 37.5 | 53 / 30 | 642 | 396 | 21.4 | 344 | 3,213 | 57 |
| new-3 | 50,000 / 50,000 | 0 | 34.7 | 72 / 29 | 118 | below 100 | 24.2 | 458 | 4,248 | 48 |

The load generator logs only acknowledgement gaps above 100 ms; "below
100" means none were logged.

- **Peak memtable** fell from 524-547 MB to 344-458 MB, since memtables no
  longer wait through additional merges.
- **Query p99** improved: window 29-31 ms against 44-51 ms, trace similar
  or lower.
- **Ingest p99** was similar: 34.7-40.3 ms against 34.3-37.0 ms.
- **Server CPU** per acknowledged record was 21.4-25.0 s against
  25.1-26.3 s per million.
- **Trims.** Yielded rounds each trim after their merges, so new trimmed
  48-57 times against 36-37.
- **No retries and no query mismatches** in any run.
- **Acknowledgement gaps: an unexplained difference.** Two of three new
  runs had a gap above 300 ms; no base run had one above 151 ms.
  - The gaps don't overlap scheduler work:
    - new-1's 514 ms gap was at 7 s, just after the first flush, with no
      merge or trim running;
    - new-2's three back-to-back gaps (396, 254 and 191 ms at 442.8-443.7 s)
      fell between two empty compaction rounds, with no merge, flush or
      trim in progress.
  - These events cannot attribute them. They match the isolated 0.5-1 s
    stalls seen earlier in both arms of other runs (for example the
    trim-order A/B), but with three pairs the difference is not ruled out.
    Watch this in later runs.

### Compaction backlog through the drain

| Run | Merges | Longest logs merge | Live segments: max during load / end of load / end of drain | Merges started in the drain | Last merge ended |
|---|---|---|---|---|---|
| base-1 | 96 | 15.2 s | 42 / 27 / 24 | 0 | 487 s |
| base-2 | 96 | 15.0 s | 40 / 30 / 24 | 1 | 489 s |
| base-3 | 96 | 13.8 s | 40 / 27 / 24 | 0 | 486 s |
| new-1 | 94 | 14.2 s | 40 / 31 / 28 | 0 | 489 s |
| new-2 | 92 | 10.6 s | 43 / 34 / 31 | 0 | 480 s |
| new-3 | 94 | 14.2 s | 44 / 30 / 27 | 0 | 486 s |

- **Compaction kept up in both arms.** Merging finished by 480-489 s, at
  the end of load or within 9 s of it. During the drain, maintenance kept
  running every second and found nothing eligible to merge, so neither
  arm has unmerged eligible groups left.
- **The new scheduler leaves 27-31 live segments against 24.** Groups are
  picked at different moments when flushes interleave with merges, so the
  final layout leaves a few more segments below `min_segments` per group.
  This is a few more files for queries to open, not pending work.

## Conclusion

The new scheduler does what it promises:
- **Due flushes no longer wait for additional merges:** 45-75 s per run
  before, about 1 s after.
- **Flush waits are shorter overall.** The longest fell from 17-19.5 s to
  10-16 s.
- **Peak memtable use is lower:** 413 MB against 525 MB at the median.
- **Compaction still keeps up through the drain.**

R-36 stays open for the time a due flush spends inside a single running
merge: up to 13.7 s here, and longer for larger merges. That needs flushes
that can run while a merge holds the manifest lock, or shorter merges.

The acknowledgement-gap difference above is unexplained and should be
watched.

## Limits

- 50k only; synthetic data; three pairs; WSL2.
- Only acknowledgement gaps above 100 ms are logged. Per-request latencies
  are not timestamped.
- The instrumentation patch is in both arms; its only behavior change is
  the event file.
