# Design: concurrent flush and compaction preparation, one serialized publication path

Status: **proposed, for review** (2026-11-26, on `d4fc6ad`). Nothing here
is implemented. Production code, benchmarks and the scheduler are
unchanged.

Recorded decisions this design does not revisit:
- **Sustained 75k is unmet.**
- **The predeclared 2.0 GB span-RSS criterion failed** (one streaming span
  merge rose 2.3 GB; `bench-results/2026-11-26-spans-stream-ab/`).
- **R-28 and R-36 stay open.**

## 1. Problem

Every signal now compacts through the streaming merge, but a due flush
still cannot start while a merge runs. In the two all-streaming runs at
75k (`sab-stream-1`, `sab-stream-2`, 1800 s each):

| Run | Longest due-to-flush-start wait | Wait inside merges: logs / spans / metrics | Wait outside merges | Memtables at >= 99% of limit | Rejections / Collector retries |
|---|---|---|---|---|---|
| sab-stream-1 | 69.2 s | 1,208 / 354 / 213 s | 745 s | 36 s | 173 / 59 |
| sab-stream-2 | 47.9 s | 854 / 258 / 163 s | 464 s | 14 s | 92 / 20 |

- **Waits inside merges.** 70-73% of the flush waiting fell inside a
  merge: 1,775 and 1,275 s.
- **The cause** is the manifest lock. `compact_round` holds it for each
  whole merge (decode, interleave, Parquet write, filter, publication).
  `flush_locked` needs the same lock before writing its file, so a flush
  becomes due, waits for the merge to finish, then writes.
- **Not addressed here.** The waits outside merges (flushes within one
  pass run one after another, WAL commit waits) are a separate problem.

## 2. Goal and non-goals

**Goal.** One background compaction and one flush may *prepare* their
output files at the same time. Every manifest change still goes through
one serialized publication path.

**Unchanged:**
- the manifest format;
- the durable publication order (file, file sync, directory sync,
  manifest tmp, sync, rename, directory sync);
- the WAL reclamation rule (section 6);
- reader snapshot semantics;
- backup consistency;
- the per-stream order of flushed memtables.

**Not in scope:**
- parallel flushes of different streams;
- more than one concurrent merge;
- splitting merges by time;
- a process-wide memory budget (R-28).

## 3. Today

```
maintenance loop (one task):
  flush(false)                     -- manifest lock: prepare + publish each memtable
  compact_round(yield_to_flush)    -- manifest lock held across every merge:
       pick -> merge (prepare 10-50 s) -> publish -> pick -> ...
  (yield between merges only; never inside one)
explicit compact(), apply_retention(), backup(): manifest lock for their whole duration
```

- **Ids.** `next_segment_id` is read from the in-memory manifest under the
  lock.
- **Run ownership.** Every lock holder runs on its own task (`run_owned`,
  R-38). A cancelled caller therefore never releases the lock while a
  worker still writes.

## 4. Proposal

### 4.1 Locks and their order

| Lock | Held for | Holders |
|---|---|---|
| `flush_slot` (mutex) | one flush pass, prepare and publish | maintenance flush worker, explicit `flush()`, `backup()`, `shutdown()` |
| `compaction_slot` (mutex) | one compaction round | maintenance compaction worker, explicit `compact()` |
| `publish` (the existing manifest mutex) | applying one change to the latest manifest: validate, store, update in-memory state | flush publication, merge publication, retention, backup (whole copy) |

- **Lock order.** Take `flush_slot`, then `compaction_slot`, then
  `publish`. Nothing waits for a slot while holding `publish`, and nothing
  holds `compaction_slot` while waiting for `flush_slot`. Only backup and
  shutdown take more than one slot.
- **Flush order.** One flush at a time keeps the existing per-stream rule:
  frozen memtables flush oldest first, so a stream's flushed rows are a
  sequence-number prefix.
- **Merges.** One merge at a time (the compaction slot) keeps the picker's
  view simple. Two merges can never claim the same input.

### 4.2 Scheduling: two workers instead of one loop

`run_maintenance` starts two owned tasks.

- **Flush worker.** It waits on `flush_needed` (already notified when
  `insert_mem` freezes a memtable and on a memtable-budget rejection) or
  on the tick. When `flush_due()` is true, it takes `flush_slot` and runs
  one pass. The pass never takes `compaction_slot`, so a running merge
  cannot delay it beyond its short `publish` sections.
- **Compaction worker.** It waits on the tick or on a "segments published"
  notification. It takes `compaction_slot` and runs a round of merges. It
  no longer needs to yield to flushes (`yield_to_flush`), because flushes
  no longer wait for it. Trim-after-compaction moves to this worker
  unchanged. A trim still takes no engine lock.
- **Retention** stays on the tick. It takes only `publish`.

### 4.3 Sequence: one overlapping flush and merge

```
t   compaction worker (holds compaction_slot)        flush worker                          publish lock
0   pick inputs {L0:a,b,c,d} from state snapshot
    reserve merge memory (5)
    id = alloc_id() -> 1001
1   prepare: stream-merge a..d into
      segments/t/logs/0000000000001001.parquet.tmp
2                                                     memtable M (stream t/logs) becomes due;
                                                      flush_needed notified
3                                                     take flush_slot; reserve flush memory
                                                      ids = alloc_id() -> 1002 (and 1003 if
                                                        M spans two partitions)
4                                                     prepare: concat, split, sort, write
                                                        0000000000001002.parquet(.tmp -> rename),
                                                        sync file and directory
5                                                     take publish ----------------------->  held
                                                      next = latest.clone(); append 1002;
                                                      flushed_seq, max_seq; store; swap state
                                                      (add handle, pop M); release publish <-- released
6                                                     truncate_wal() (rule unchanged, section 6)
7   ... still writing 1001 ...
8   prepare done: rename 1001.tmp -> 1001.parquet,
      write 1001.tfilter, sync, directory sync
9   take publish --------------------------------------------------------------------------->  held
    validate: a,b,c,d still in latest manifest for t/logs (section 4.5)
    next = latest.clone(); remove a..d; add 1001; store; swap state;
    mark a..d obsolete; release publish <-------------------------------------------------------  released
10  release reservation; pick again or end round
```

The flush published at step 5, while the merge was still preparing.
Before this design it would have started only after step 9.

### 4.4 Collision-free output paths

- **One allocator.** Segment ids come from a single in-memory allocator
  (`AtomicU64`). At open it is set to `manifest.next_segment_id`, after
  orphan removal. `alloc_id()` returns a fresh id that no other operation
  holds.
- **File names.** A file path is `segments/<tenant>/<signal>/<id:016>.parquet`
  (and `.tfilter`), so ids that differ give paths that differ, even when
  a flush and a merge target the same stream and partition.
- **Publication.** It sets
  `next.next_segment_id = max(latest.next_segment_id, highest id it publishes + 1)`.
  An id allocated and then abandoned leaves a gap. Gaps are valid: ids
  only need to be unique and increasing.
- **After a restart.** The allocator starts again from the manifest. An
  id that was allocated but never published can be handed out again. This
  is safe because `Engine::open` deletes every file not referenced by the
  manifest (`remove_orphans`, `.tmp` files included) before any new file
  is written.
- **Why the allocator is needed.** Today the id comes from the manifest
  under the lock, so the lock is what prevents collisions. Once
  preparation runs outside the lock, a separate allocator is required.

### 4.5 Merge input validation before publication

The merge prepared against a snapshot of state taken when it picked its
inputs. Under `publish` it applies its change to the **latest** manifest,
not to that snapshot:

1. Its stream entry must still list every input id. Retention, or an
   explicit operation that removed one, invalidates the merge.
2. Input ids are unique and never reused while published, so presence by
   id is sufficient. Partition and level cannot change for a published
   id.
3. On success: `next = latest.clone()`; remove the input ids from that
   stream's entry; add the output's metadata; bump `version` and
   `next_segment_id`; `publish(next)` (store, then swap). In-memory state
   is updated under the state write lock as today: inputs out, output in,
   in one step. Then the inputs are marked obsolete.
4. On failure (an input is gone): nothing is published. The output files
   are deleted before `publish` is released. Their ids were never
   published, so no reader or manifest can reference them. The round
   continues with a new pick, and a counter records the stale merge.

A flush publication validates nothing about other segments. It only
appends its outputs and advances `flushed_seq` and `max_seq` of its own
stream on the latest manifest. Because only one flush runs at a time, its
memtable is still the oldest frozen one of its stream.

### 4.6 Prepared output on cancellation, shutdown or crash

| Event | Flush | Merge |
|---|---|---|
| Caller cancelled (dropped future) | The work runs on its own task (`run_owned`) and completes or fails; nothing is half-published | Same |
| Shutdown | `shutdown()` sets `closing`; takes `flush_slot`; waits for the compaction worker to finish or abandon; then runs the final forced flush and closes the WAL. A flush in progress completes | The streaming merge checks `stopping()` between output batches. If set, it stops before publication, deletes its `.tmp` output and returns `Abandoned`; the compaction slot is released |
| Publication fails (manifest store) | Fatal, as today; later publications fail with the fatal error | Same |
| Crash before publication | Output files (`.tmp` or final name) are not in the manifest: removed as orphans at the next open | Same |
| Crash after `MANIFEST` rename, before state swap or input deletion | The manifest is authoritative on reopen; the output is live; the memtable rows are covered and WAL replay skips them by `flushed_seq` | The output is live; the inputs are no longer in the manifest and are removed as orphans |

There is no new on-disk state, so recovery needs no change. Bounded
shutdown time follows from the per-batch abandon check: at most one
64K-row output batch after `closing` is set.

## 5. Readers, backup, retention

- **Reader snapshots** are unchanged.
  - A snapshot is taken under the state read lock: committed memtable
    rows plus the published segment handles.
  - Prepared outputs are not in state and are invisible until their
    publication swaps them in. That swap is atomic under the state write
    lock: for a flush, add the segments and pop the memtable; for a merge,
    remove the inputs and add the output.
  - A snapshot therefore sees each row exactly once, either before or
    after a swap.
  - The handles a reader holds keep obsolete input files on disk until it
    drops them, as today.
- **Backup** takes `flush_slot` and then `publish`, and holds `publish`
  for the forced flush and the whole copy, as today.
  - A merge preparing during a backup can finish preparing, but cannot
    publish until the backup releases `publish`.
  - The backup's manifest copy lists only published segments, whose files
    it pins, so the copy is consistent. Prepared, unpublished outputs are
    never copied.
- **Retention** takes `publish` only.
  - It may remove a segment that a preparing merge uses as input. That
    merge then fails validation (section 4.5) and discards its output, so
    expired data is never resurrected.

## 6. WAL reclamation rule (unchanged)

- **The rule.** WAL records through sequence `s` are reclaimed only when
  every row with a sequence `<= s` is in a durably published segment.
  `truncate_wal` computes `s` as the minimum sequence still in any
  memtable, under `ingest_order`, minus one.
- **Why concurrency keeps it.** A memtable leaves state only in its
  flush's publication, after the manifest naming its segment is durable.
  `truncate_wal` still runs after a flush publication, outside `publish`.
- **Merges never move the floor.** A merge never reclaims WAL. Its output
  carries the union of its inputs' sequence ranges.
- **Persist before unlink.** The writer-serialized `reclaim_through`
  (persist the new start, then unlink, then sync the directory) is
  untouched.

## 7. Memory: what each operation may use, and the flush reservation

A worker-count limit (one flush, one merge) bounds how many operations
run, not how many bytes they use. This design therefore adds a byte
budget for maintenance work.

- **`maintenance_memory_bytes`** (new, default 1.5 GiB): a byte semaphore
  shared by the flush and compaction workers.
- **`flush_reserve_bytes`** (derived): a part of the budget that only a
  flush can take. Compaction may hold at most
  `maintenance_memory_bytes - flush_reserve_bytes`.
- **Config validation** refuses a budget smaller than
  `flush_reserve_bytes` plus the minimum merge reservation (two inputs,
  4K-row batches). The engine therefore cannot start in a state where
  either worker can never run.

### 7.1 Flush

- **Estimate.** `reserve = 3 x memtable accounted bytes + writer_bound`.
  - The 3x covers the three copies a flush makes today: concatenation,
    partition split, and the sorted copy in `write_segment`.
  - `writer_bound` covers the Parquet writer's in-progress row group (at
    most `max_row_group_rows` rows) plus the trace-id strings for the
    filter.
- **The flush reserve** is the estimate for the largest frozen memtable
  allowed: `memtable_flush_bytes + max_request_bytes`, because a memtable
  freezes once it reaches `memtable_flush_bytes` and one more request can
  overshoot it. With the defaults (64 MiB + 32 MiB) that is about
  300 MiB.
- **A flush within the reserve never waits.** Because only one flush runs
  at a time, it obtains the reserve immediately, whatever compaction
  holds.
- **A larger flush** (a memtable grown past the reserve) takes the excess
  from the shared part of the budget. If that part is held by a merge, it
  waits for the merge's next release point (7.2) and never blocks on the
  whole merge.

### 7.2 Merge

- **Estimate, before preparation**, from data already known or cheap to
  read (the Parquet footers, without decoding):
  - the compressed input bytes, held whole for the CRC check, as today;
  - `inputs x batch_rows x decoded bytes per row`, from the footers'
    uncompressed row-group sizes;
  - one output batch: `batch_rows x the widest input's bytes per row`;
  - the writer's row group;
  - the trace-id hashes: `min(rows, HASH_COMPACT_AT) x 8` plus
    `distinct_estimate x 8`;
  - the filter build.
- **If the reservation cannot be obtained**, the worker shrinks the merge
  before it waits:
  1. it halves `batch_rows` down to 4K rows;
  2. it then takes fewer inputs (oldest first, at least 2);
  3. only then does it wait for budget, holding nothing.

  A flush is never blocked by that wait.
- **Growth beyond the estimate.** A merge that finds itself growing (a row
  wider than the footer average) tries to top up between output batches.
  If it cannot, it abandons, deletes its `.tmp` output and retries with
  half the batch rows. A counter records it. A merge therefore never
  exceeds its reservation by more than one output batch.

### 7.3 Covered and not covered

- **Covered** (live heap, counted against the budget): all flush and merge
  allocations listed above. That is input file bytes, decoded batches,
  sort keys, interleave indices, output batches, Parquet writer buffers,
  trace-id hashes and filters.
- **Not covered:**
  - memtables (their own hard limit and admission check);
  - query memory (its own pools);
  - ingest decoding and conversion;
  - network buffers;
  - allocator retention and fragmentation, so RSS can exceed live heap.

  This is a bound on maintenance live heap, not on process RSS. R-28
  stays open.

### 7.4 Progress

- **Compaction is never starved forever.** Its own share of the budget
  (`budget - flush_reserve`) is never taken by flushes within their
  reserve. Flushes that overflow the reserve release their excess as soon
  as they publish. The minimum merge always fits that share, by config
  validation.
- **Merges move forward.** Once a merge is prepared, publication needs
  only `publish`, which no holder keeps across a long operation (backup
  excepted, as today). A stale merge (an input expired) is discarded and
  re-picked, so the next pick can only see live segments.

## 8. Invariants (checked by tests)

1. No two operations write the same path. Allocated ids are unique, and a
   published id is never reused.
2. The manifest changes only under `publish`. Every change is computed
   from the latest manifest, and the store is durable before the
   in-memory swap.
3. A merge publishes only if all of its inputs are live in the latest
   manifest. Otherwise nothing it wrote survives.
4. Readers see each acknowledged row exactly once.
5. WAL records are reclaimed only after their rows are in a durably
   published segment.
6. Per stream, flushed rows remain a sequence-number prefix.
7. Maintenance live heap stays within `maintenance_memory_bytes`, plus at
   most one output batch per running merge.

## 9. Acceptance test (deterministic)

File: `crates/vraxelith-storage/tests/crash.rs` (failpoints feature).

1. **Setup.**
   - Open with `min_segments = 3` and `memtable_flush_bytes` small enough
     that a few requests make a memtable due.
   - Ingest into `t/logs` and force 3 flushes, giving 3 level-0 segments
     `a, b, c`.
   - Ingest into `t/spans` rows that are acknowledged but not flushed.
   - Record every acknowledged row in the reference `Model`.
2. **Pause the merge.** A new failpoint `compaction-prepared`, after the
   merge output is written and before `publish` is taken, blocks on a
   `std::sync::Barrier` through a `fail::cfg_callback`. A second barrier
   signals "reached".
   - Spawn `engine.compact()`.
   - Wait, with a 10 s bound, until the failpoint is reached.
   - Assert that the merge output file `<id>.parquet` exists and that
     `MANIFEST` does not reference it.
3. **Make a flush due and observe it publish.**
   - Ingest into `t/spans` until `flush_due()`. Record the acknowledged
     rows.
   - Call `engine.flush(false)` with a 10 s timeout. It must return
     `Ok(n >= 1)` while the merge is still paused.
   - Assert that `Manifest::load` now lists the new spans segment, that
     its version is higher, and that `a, b, c` are still listed.
   - **On `d4fc6ad` this step times out: the flush waits for the
     manifest lock.** That is the regression this test pins.
4. **Release and finish both.**
   - Release the barrier. `compact()` returns `Ok(1)`.
   - Assert that the latest manifest lists the merge output and the flush
     output, and not `a, b, c`.
   - Assert that `next_segment_id` is greater than every id, and that ids
     are unique.
   - Assert that the merge was applied to the manifest containing the
     flush. The flush segment survives the merge publication.
5. **Reopen and verify.**
   - `shutdown()`, then reopen.
   - `Manifest::load` succeeds: CRC and versions agree.
   - `verify()` reports every segment's length and CRC as matching.
   - `orphan_files_removed == 0`.
   - `model.check(&engine)`: exactly the acknowledged rows, including
     duplicates, in every stream.
6. **Variants in the same file.**
   - **Retention during the pause** removes `a`. The merge fails
     validation and publishes nothing; its output is gone. After reopen,
     `orphan_files_removed == 0`, and the rows equal the model minus the
     expired ones.
   - **Shutdown during the pause.** The merge abandons and shutdown
     completes within 10 s. After reopen, there are no orphans and the
     rows are exact.
   - **Crash during the pause**, as a child process exit at the failpoint.
     The reopen removes the prepared output as an orphan. `a, b, c` and
     every acknowledged row remain.

Unit tests:
- the allocator never repeats an id, under concurrent allocation;
- a reservation that cannot be met shrinks the merge before it waits;
- a flush within the reserve never waits while a merge holds the rest of
  the budget.

## 10. Follow-up 75k A/B (after implementation; criteria fixed before the runs)

- **Arms.** `d4fc6ad` (serialized) against the concurrent build, with
  everything else identical:
  - the pinned Collector, the gRPC workload at 75,000 records/s;
  - 1800 s load plus 300 s idle;
  - the allocator, `sync = always`, the guards;
  - all signals streaming.
- **Order and retention.** ABBA, two runs per arm. Every attempt is kept;
  matched elapsed windows are used if a run stops early.
- **Measures.**
  - Due-to-flush-start wait: its maximum, its p99, and the total split by
    whether a merge was in progress.
  - Merge durations.
  - Memtable headroom.
  - Rejections and retries.
  - Peak RSS, and peak maintenance reservation against the budget.
  - Delivery after drain, and query correctness.
- **Question A: did concurrent preparation remove flush waits behind
  merges?** Yes if, in both concurrent runs, all of the following hold:
  - the total flush wait while a merge is in progress falls by at least
    75% against the lower serialized run;
  - the longest due-to-flush-start wait is at most 10 s;
  - the peak maintenance reservation stays within the budget;
  - every signal reconciles exactly.
- **Question B: was sustained 75k met?** The backlog criteria C1-C6
  apply unchanged. Both concurrent runs must complete without a guard stop
  and pass C1, C2, C4 (memtables never at 80% of the limit, 0 rejections),
  C5 (0 retries, exact reconciliation, 0 mismatches) and C6.
- **The two answers are reported separately.**
- **Memory is not re-judged.** The 2.0 GB span-RSS criterion stays
  recorded as failed. This experiment does not change merge memory.
