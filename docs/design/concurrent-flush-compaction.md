# Design: concurrent flush and compaction preparation, one serialized publication path

Status: **proposed, for review**. Revision 3 (2026-11-27, on `a47aae7`;
code at `d4fc6ad`). The overlap itself is not implemented, and production
scheduling stays serialized. Three prerequisites are implemented as
separate slices: writer ownership (section 4.8); the split of flush and
merge into preparation (write and sync the output) and publication (store
the manifest, then update in-memory state), still under one manifest lock
held across both phases (storage-engine.md F36); and the shared
segment-id allocator (section 4.4, F37); and the maintenance memory
reservations (section 7, F38). The first overlap milestone is
implemented for explicit calls (sections 4.1, 4.3, 4.5, 4.7, 5 and 9.1;
storage-engine.md F40), and the two background workers (4.2, 9.2; F41).
See "Implementation status" below.

## Implementation status (overlap and background workers)

**Now overlaps.**
- `flush_slot` and `compaction_slot` exist. The manifest mutex is the
  publication lock, taken last and only to apply one change to the latest
  manifest (or for a backup copy).
- An explicit `flush()` prepares and publishes while `compact()` prepares
  a merge or holds a prepared one waiting to publish (and the reverse).
  `backup()` (flush under `flush_slot`, copy under the lock) and
  `apply_retention()` (lock only) also proceed during a merge's
  preparation.
- Merge publication rechecks the fatal state and input liveness on the
  latest manifest; a stale merge deletes its output and publishes
  nothing; after a fatal error a queued merge changes nothing.
- Memory is released before waiting for the lock; taking it under the
  lock is a debug assertion (R2). Flush priority (an oversized flush asks
  a preparing merge to abandon) is now reachable.

**Background workers, as shipped.** `run_maintenance(tick)` starts a
flush worker and a compaction worker on their own tasks. They are counted
under the same lock as the start of shutdown (none starts once shutdown
has begun) and `run_maintenance` returns when both have exited. Aborting
the `run_maintenance` future does not stop them; `shutdown()` does. They
hold the engine weakly between steps, so dropping every other reference
without shutdown (a crash test) releases the engine and its directory
lock; each worker then exits at its next wake.
- **Flush worker.** Wakes on `flush_needed` (a memtable froze, a memtable
  got its first row, a compaction round ended with a flush due, shutdown
  began) or at the earlier of the next `tick` and the oldest active
  memtable's age deadline (`created + memtable_max_age`), so age-based
  flushes happen on time when ingest goes quiet. If `flush_due()`, it runs
  one pass under `flush_slot`. After a failed pass it waits a full `tick`
  before retrying. It never takes `compaction_slot`.
- **Compaction worker.** Runs a round at start, then on each wake: a
  flush publication (any flush pass that published) or the `tick`. It
  always waits for a wake between rounds, so idle or deferred compaction
  does not spin. The round runs on an owned task under
  `compaction_slot`; when that task returns, the slot and every merge
  reservation are released, and only then (`after_round`) does the worker
  notify the flush worker if a flush is due and run `malloc_trim` on a
  blocking thread. Retention runs from this worker every 60 s.
- **Fallback trim worker** (added later; on by default, 10 s;
  `CompactionOptions::malloc_trim_fallback`).
  - While a round is merging, it trims once the interval has passed since
    the last trim ended, including during one long merge.
  - It holds no slot, lock or reservation across the trim.
  - A round-end trim is skipped while a fallback trim runs or within 2 s
    after one.
  - Shutdown wakes and joins it with the other two workers.
  - Evidence: `bench-results/2026-11-29-trim-fallback-75k/`.
- **Removed:** the single loop, `maintenance_pass`, the `yield_to_flush`
  rule and the pre-trim flush. Explicit `compact()` runs a whole round,
  as before.
- **Shutdown, as shipped.** It closes the admission gate and sets
  `closing`, wakes both workers, waits for in-flight ingest sequencing,
  then for both workers to exit, then for every admitted owned operation,
  then runs the final flush under `flush_slot` (skipped if fatal) and
  closes the WAL. A worker asleep is woken, so it cannot strand shutdown.
  A worker in an operation finishes it: a flush pass completes; a
  compaction round completes the merge in progress and starts no further
  merge. Merges do not abandon at shutdown (section 4.6, step 2, is not
  implemented); shutdown waits for the merge in progress, with no fixed
  bound.

**Still serialized.**
- One flush pass at a time and one compaction round at a time.
- Every publication, retention and backup copy, under the lock.

**Next.** The follow-up 75k A/B (section 10). Its criteria are to be
checked against this implementation before any measured run.

Recorded decisions this design does not revisit:
- **Sustained 75k is unmet.**
- **The predeclared 2.0 GB span-RSS criterion failed** (one streaming span
  merge rose 2.3 GB; `bench-results/2026-11-26-spans-stream-ab/`).
- **R-28 and R-36 stay open.**

## Changes in revision 3

1. **Permanently unfit operations** (section 7.5). A flush whose need
   exceeds the whole budget still runs, alone, with its overshoot
   recorded: it cannot be dropped. A merge whose minimum form does not fit
   the compaction share is skipped and reported, never retried in a loop.
2. **Reservations and measured allocations** are now separate terms
   (section 7.0). The budget invariant is stated on reservations, which
   are exact. Measured allocations are compared with them at checkpoints.
3. **The A/B memory threshold** is defined exactly (section 10). For each
   merge checkpoint, the overshoot (measured minus reserved) must not
   exceed the measured size of the output batch emitted at that
   checkpoint.
4. **The compaction slot** is released when the round ends, before any
   pre-trim flush and before the trim (section 4.2).

## Changes in revision 2

1. **Liveness of memory permits against locks.**
   - Revision 1 let a backup hold `publish` while its forced flush waited
     for memory that a prepared merge held. The merge, in turn, waited for
     `publish` to release that memory: a deadlock.
   - Now no operation waits for memory while it holds `publish`.
   - Permits are released when preparation ends, before queuing for
     `publish`.
   - A backup prepares its flush before it takes `publish` (section 7.4,
     walkthrough A).
2. **Fatal publication.**
   - Defined what a prepared operation queued behind a failed manifest
     store does.
   - Which locks and permits it holds, and who releases them
     (section 4.7, walkthrough B).
3. **Estimates versus enforceable bounds.**
   - Revision 1 claimed a merge never exceeds its reservation by more
     than one output batch. That is not enforceable: Arrow and Parquet
     allocate inside library code.
   - Section 7.2 now separates admission estimates, exact quantities, and
     check-after-allocate limits.
   - Input CRCs are verified before any Parquet metadata is parsed. Revision
     1 read footers of unverified files.
4. **Shutdown and directory ownership.**
   - Revision 1 claimed shutdown ends within one output batch. That is
     corrected: no fixed time bound exists (section 4.6).
   - Section 4.8 states how worker ownership of the data directory ends
     before another engine can open it.

Also added:
- an acceptance test that drives the real background loop (section 9.2);
- a due-to-publication measure for the A/B (section 10).

## 1. Problem

Every signal now compacts through the streaming merge, but a due flush
still cannot start while a merge runs. In the two all-streaming runs at
75k (`sab-stream-1`, `sab-stream-2`, 1800 s each):

| Run | Longest due-to-flush-start wait | Wait inside merges: logs / spans / metrics | Wait outside merges | Memtables at >= 99% of limit | Rejections / Collector retries |
|---|---|---|---|---|---|
| sab-stream-1 | 69.2 s | 1,208 / 354 / 213 s | 745 s | 36 s | 173 / 59 |
| sab-stream-2 | 47.9 s | 854 / 258 / 163 s | 464 s | 14 s | 92 / 20 |

- **Waits inside merges.** 70-73% of the flush waiting fell inside a
  merge.
- **The cause** is the manifest lock. `compact_round` holds it for each
  whole merge, and `flush_locked` needs it before writing its file.
- **Not addressed here.** The waits outside merges: flushes within one
  pass run one after another, and WAL commit waits.

## 2. Goal and non-goals

**Goal.** One background compaction and one flush may *prepare* output
files at the same time. Every manifest change still goes through one
serialized publication path.

**Unchanged:**
- the manifest format;
- the durable publication order;
- the WAL reclamation rule (section 6);
- reader snapshot semantics;
- backup consistency;
- per-stream flush order;
- CRC verification of every input before it is decoded or parsed.

**Not in scope:**
- parallel flushes;
- more than one concurrent merge;
- a process-wide memory budget (R-28).

## 3. Today (`d4fc6ad`)

```
maintenance loop (one task):
  flush(false)                     -- manifest lock: prepare + publish each memtable
  compact_round(yield_to_flush)    -- manifest lock held across every merge
compact(), apply_retention(), backup(): manifest lock for their whole duration
```

- **Ids.** Segment ids come from `next_segment_id` under the lock.
- **Run ownership.** Every lock holder runs on its own task (`run_owned`,
  R-38), so a cancelled caller cannot release the lock while a worker
  writes.
- **The directory lock** (`Engine::_lock`, an exclusive file lock on
  `LOCK`) is released when the `Engine` is dropped.

## 4. Proposal

### 4.1 Locks, permits and their order

| Resource | Kind | Held for | Holders |
|---|---|---|---|
| `flush_slot` | async mutex | one flush pass, from preparation to publication | flush worker, explicit `flush()`, `backup()`, `shutdown()` |
| `compaction_slot` | async mutex | one compaction round | compaction worker, explicit `compact()` |
| `publish` | the existing manifest mutex | applying one change to the latest manifest | flush and merge publication, retention, backup (copy phase) |
| memory permits | byte semaphore (section 7) | **preparation only** | flush and merge preparation |

**Rules:**

- **R1. Lock order.** Take `flush_slot`, then `compaction_slot`, then
  `publish`. Nothing takes a slot while holding `publish`.
- **R2. No memory wait under `publish`.** No task waits for memory permits
  while it holds `publish`. A task that holds `publish` never needs new
  memory permits.
- **R3. Permits end with preparation.** Permits are released when
  preparation ends, after the output files are written and synced, or
  when preparation is abandoned. They are never held while waiting for
  `publish`.
- **R4. Every holder finishes and releases.** Each holder of `publish`
  completes in bounded work: one manifest store and an in-memory swap, or
  a backup copy. It then releases `publish` whether it succeeded or
  failed.

**Why there is no wait cycle.**
- **Permits.** A task waiting for permits holds at most a slot (R2). A
  task that holds permits is preparing, and preparation needs no lock it
  does not already hold (R3). Slot holders never wait on each other
  except in R1 order.
- **`publish`.** A task waiting for `publish` holds no permits (R3), and
  `publish` holders do not wait for anything (R4).

### 4.2 Scheduling: two workers instead of one loop

`run_maintenance` starts two owned tasks, tracked by the engine
(section 4.8).

- **Flush worker.** It wakes on `flush_needed` or on the tick. When
  `flush_due()` is true, it takes `flush_slot` and runs one pass. It never
  takes `compaction_slot`.
- **Compaction worker.** It wakes on the tick or on a "segments published"
  notification. It takes `compaction_slot` and runs a round. The
  `yield_to_flush` rule is no longer needed.
- **Trim after compaction, in order:**
  1. The round ends. The worker releases `compaction_slot` and every merge
     reservation; nothing it holds survives the round.
  2. If `flush_due()`, it only notifies `flush_needed`. The flush worker
     runs that flush with its own slot and reservation. The compaction
     worker never flushes and never waits for the flush.
  3. It runs `malloc_trim` on a blocking thread, holding no slot, lock or
     reservation.

  Today (serialized), `after_compaction` runs a pre-trim flush itself.
  That flush starts only after the round's `run_owned` task has returned
  and released the manifest lock, so no compaction state is held across
  it either. With two workers the pre-trim flush becomes unnecessary,
  because a trim no longer delays a due flush.
- **Retention** runs from the compaction worker's tick. It takes only
  `publish`.

### 4.3 Sequence: one overlapping flush and merge

```
compaction worker [holds compaction_slot]        flush worker                        publish
pick {a,b,c,d}; take merge permits (7.3)
id 1001; prepare 1001.parquet.tmp ...
                                                 M due -> flush_needed
                                                 take flush_slot; take flush permits
                                                 ids 1002(,1003); write+sync 1002.parquet
                                                 release flush permits (R3)
                                                 take publish --------------------->  held
                                                 apply to latest manifest; store;
                                                 swap state (add 1002, pop M)
                                                 release publish <-------------------  free
                                                 truncate_wal(); release flush_slot
... write+sync 1001.parquet, 1001.tfilter
release merge permits (R3)
take publish ----------------------------------------------------------------------->  held
validate a..d live in latest manifest (4.5); store; swap; mark a..d obsolete
release publish <--------------------------------------------------------------------  free
```

### 4.4 Collision-free output paths

- **One allocator.** Segment ids come from an in-memory `AtomicU64`. At
  open, after orphan removal, it is set to `manifest.next_segment_id`.
- **Unique paths.** Each prepared file is named
  `segments/<tenant>/<signal>/<id:016>.parquet` (and `.tfilter`) with a
  fresh id, so a concurrent flush and merge never share a path.
- **Publication** sets `next_segment_id = max(latest.next_segment_id,
  highest published id + 1)`. Abandoned ids are gaps.
- **After a restart** the allocator starts from the manifest again. That
  is safe because `Engine::open` removes every unreferenced file
  (`.tmp` files included) before writing anything.
- **Implemented** (`SegmentIds`, with scheduling still serialized):
  - The allocator starts at the larger of `next_segment_id` and the
    highest live id + 1, so it never hands out a referenced id.
  - A flush reserves one id per partition after splitting the memtable
    and before writing any file; a merge reserves its id before reading
    its inputs.
  - Ids stop at `u64::MAX - 1`, so `next_segment_id` (at most `u64::MAX`)
    never wraps. A reservation that does not fit changes nothing, writes
    nothing and makes the engine read-only (the condition is permanent).
  - A preparation that fails in process removes what it wrote under its
    own ids (they were never published). Before, a retry reused the same
    id and overwrote the leftover; with fresh ids it would accumulate.
  - The on-disk format and the recovery rules are unchanged.

### 4.5 Merge input validation before publication

Under `publish`, the merge applies its change to the **latest** manifest:

1. If the engine is fatal, stop (section 4.7).
2. The stream entry must still list every input id. Ids are unique and
   never reused while published, so presence by id is sufficient.
3. On success: clone the latest manifest, remove the inputs, add the
   output, bump `version` and `next_segment_id`, then store. Swap
   in-memory state under the state write lock: inputs out and output in,
   in one step. Then mark the inputs obsolete.
4. If an input is gone (retention removed it): publish nothing. Delete the
   prepared files while still holding `publish`; they were never
   referenced. Then pick again.

A flush publication appends its outputs and advances its stream's
`flushed_seq` and `max_seq` on the latest manifest. Only one flush runs at
a time, so its memtable is still the oldest frozen one of its stream.

### 4.6 Cancellation and shutdown (corrected)

- **Caller cancelled.** The work runs on an owned task and completes or
  fails. Nothing is half-published.
- **Shutdown**, in order:
  1. Set `closing`. From then on, `run_owned` refuses new operations with
     `ShuttingDown`, and the workers stop starting new work.
  2. **Compaction worker.** At its next abandon point it deletes its
     `.tmp` output, releases its permits and `compaction_slot`, and exits.
     The abandon points are:
     - before reading inputs;
     - after the CRC checks;
     - between output batches;
     - before the filter build;
     - before taking `publish`.
     A merge that already holds `publish` completes its publication (R4).
  3. **Flush worker.** It finishes its current pass and exits. A flush is
     never abandoned: its rows are only in the memtable and the WAL.
  4. **Backup.** A backup in progress finishes its copy.
  5. Take `flush_slot`, run the final forced flush (skipped if fatal, as
     today), close the WAL, and await both worker tasks (section 4.8).
- **No fixed time bound** (correcting revision 1). Shutdown waits for the
  longest step that cannot be interrupted. Each step's duration depends
  on its data:
  - one output batch of up to 64K rows: interleave and Parquet encode;
  - reading and verifying the input files;
  - building one trace filter;
  - one flush pass over every frozen memtable;
  - one backup copy.

  The guarantee is that shutdown ends after the current step of each
  operation, not within a stated time.

### 4.7 Fatal publication

A manifest store that fails (rename, file sync or directory sync) leaves
the durable manifest unknown. It is either the previous manifest or the
new one. The engine becomes fatal (read-only) as today.

- **Holder of `publish` when the store fails.** It sets fatal and returns
  the error. Releasing its guard releases `publish`; returning from its
  owned task releases its slot.
- **Every other task, at its next `publish` acquisition or abandon
  point:**
  - sees fatal;
  - does **not** store, swap or delete anything in the data directory.
    A prepared output is referenced by neither candidate manifest, so the
    next open removes it as an orphan;
  - releases what it holds, ends its operation with the fatal error, and
    exits.
- **Effect on the engine.** Ingest is refused. Queries continue on the
  in-memory state, as today. `shutdown()` skips the final flush and closes
  the WAL.
- **On reopen:**
  - the loaded manifest decides which publication survived;
  - orphan removal deletes unreferenced prepared files;
  - WAL replay restores every acknowledged row that no published segment
    holds.

### 4.8 Worker ownership and the directory lock

- **Today.** `run_owned` tasks hold an `Arc<Engine>`, which keeps the
  engine and its `LOCK` file lock alive while they run. But the
  `spawn_blocking` closures that write segment and manifest files hold
  only paths.
  - If the async side of an operation were dropped (for example the
    runtime shuts down without `shutdown()`), the last `Arc<Engine>`
    could drop.
  - That would release `LOCK` while a blocking thread still writes or
    renames a file.
  - A new engine in the same process could then open the directory and
    run orphan removal while the old thread writes.
- **Implemented** (the prerequisite slice, independent of the overlap;
  storage-engine.md F33, F34):
  1. **Race-safe admission.** One mutex guards `{closed, active}`.
     - `run_owned` checks `closed` and increments `active` under it. A
       `closed` gate refuses with `ShuttingDown` before the operation
       starts.
     - `shutdown()` sets `closed`, and the ingest `closing` flag, under the
       same mutex. It then waits until `active == 0` before its final flush
       and WAL close.
     - An operation racing shutdown is therefore either admitted (counted
       before `closed` was set, and awaited by shutdown) or refused
       without starting. Nothing can be admitted after shutdown has
       started waiting.
     - The count is decremented when the owned task ends: completion,
       error, or the runtime dropping it. Shutdown's own final flush
       bypasses the gate.
  2. **Leases.** The directory lock becomes a `DirLease`
     (`Arc<fs::File>`). The engine holds one, and clones go to:
     - every `spawn_blocking` closure that writes in or from the data
       directory: flush segment writes, merges, manifest stores and the
       backup copy;
     - every segment handle marked obsolete. Its `Drop` deletes files, and
       a reader can drop it after the engine is gone.

     `LOCK` is released only when the engine **and** every lease are
     dropped, which is after the last such writer returns. A writer that
     outlives its async owner (a runtime shut down, or a caller and its
     task dropped) keeps the directory locked until it finishes. Another
     `Engine::open`, from any runtime or process, fails with the existing
     "in use" error until then.
  3. **Field order.** `Engine` drops `wal` (which joins the WAL writer
     thread) before its lease, so the WAL writer never outlives `LOCK`
     either.
  4. **Process death.** The OS releases the file lock. Startup orphan
     removal deletes any partial file.
  5. **A surviving engine after its runtime is gone.** The lease protects
     a *reopen*. A retained `Arc<Engine>` used from another runtime needs
     a second guard. If an owned operation's future is dropped before
     completing (its runtime shut down), its manifest lock is released
     while its blocking worker may still write.
     - The owned future (`OwnedRun`) therefore marks the engine fatal
       before it releases its locks.
     - Admission and every manifest-lock holder check the fatal flag, so
       later work on that engine is refused promptly (storage-engine.md
       F35).
     - Caller cancellation does not drop the owned future: the task
       continues, so nothing changes for it.
     - In the overlap design, every worker future is an `OwnedRun` for the
       same reason.
- **After a normal `shutdown()`**, no owned operation is running, and
  dropping the engine releases its lease. `LOCK` is released as soon as
  the last obsolete handle still held by a reader is dropped.

## 5. Readers, backup, retention

- **Reader snapshots** are unchanged.
  - Prepared outputs are invisible until publication swaps them in. That
    swap is atomic under the state write lock.
  - A reader sees each row exactly once.
  - Held handles keep obsolete input files on disk until dropped.
- **Backup** takes `flush_slot`, prepares its forced flush **without**
  `publish` (permits as any flush, R2), and publishes it. It then holds
  `publish` for the copy, as today.
  - A merge prepared meanwhile waits for `publish`, holding no permits
    (R3), and publishes after the copy.
  - The copy lists only published segments, pinned by their handles, so
    it is consistent. Prepared, unpublished outputs are never copied.
- **Retention** takes `publish`. A merge whose input it removed fails
  validation (4.5) and discards its output, so expired data is never
  resurrected.

## 6. WAL reclamation rule (unchanged)

- **The rule.** WAL records through `s` are reclaimed only when every row
  with a sequence `<= s` is in a durably published segment. `s` is the
  minimum sequence still in any memtable, under `ingest_order`, minus
  one.
- **Why concurrency keeps it.**
  - A memtable leaves state only in its flush's publication, after the
    manifest naming its segment is durable. `truncate_wal` runs after that
    publication, outside `publish`.
  - Merges never reclaim WAL.
- **Persist before unlink.** The writer-serialized `reclaim_through` is
  untouched.

## 7. Memory

A worker-count limit bounds operations, not bytes, so this design adds a
byte budget.

- **`maintenance_memory_bytes`** (new; default 1.5 GiB): a byte semaphore
  for flush and merge preparation.
- **`flush_reserve_bytes`**: a share only flushes may take. Merges may
  hold at most `budget - flush_reserve_bytes`.
- **Config validation** refuses a budget that cannot fit the flush
  reserve plus a minimum merge (section 7.3).

**Implemented** (with scheduling still serialized; `memory.rs`,
storage-engine.md F38):
- The budget is two semaphores in KiB units: the flush reserve and the
  shared rest. `flush_reserve_bytes` is derived, not configured:
  `4 x (memtable_flush_bytes + max_record_bytes)` (three copies plus a
  writer bound of one more). Validation refuses a budget below the
  reserve plus `max_input_bytes` and two 4K-row inputs at 1 KiB per row.
- A flush reserves before it concatenates and splits the memtable. The
  reservation moves into each blocking worker, is checked at two
  checkpoints (after the split; at each partition's sorted copy) and is
  dropped when the files are written or the preparation fails.
- A merge is admitted by estimate and never waits: shrink, defer or mark
  unfit (7.4, 7.5). Inside the merge: the footer estimate after every CRC
  check, a checkpoint after each output batch, an exact reservation before
  the trace-id hash vector grows, an estimate before the filter is built.
  Every one of these is an abandon point. Shrunk merges write row groups
  of their batch rows.
- Decoded estimates use each input's row count (a batch holds at most
  its input's rows), so a few very wide rows are not costed as full
  64K-row batches.
- "The largest bytes per row measured for the signal" is only a hint for
  sizing a merge's first attempt. It comes from the most recent completed
  merge of the signal, and it never makes a group unfit: only the group's
  own evidence does (its exact compressed bytes, or the bytes per row its
  own footers or checkpoints show). If the hint alone says even the
  smallest form cannot fit, the merge is tried at full size with the
  whole merge share, and its own footers decide.
- The merge holds each input to its manifest `file_bytes` at the read
  itself: a file of another length is corruption before it is read, and
  at most `file_bytes + 1` bytes are read, so the exact input reservation
  bounds what the read can allocate.
- **R2 under serialized scheduling.** Preparation still runs under the
  manifest lock. Merges never wait for memory. A flush waits only for
  memory a merge holds, and no merge prepares while a flush runs, except
  the blocking worker of an owned operation whose runtime went away; that
  makes the engine fatal, which refuses the flush first. The debug
  assertion of section 9.3 belongs to the scheduling slice, when
  preparation leaves the lock.

### 7.0 Terms: reservations and measured allocations

- **Reservation:** bytes an operation takes from the
  `maintenance_memory_bytes` semaphore **before** allocating. It is a
  claim, computed from exact quantities or from estimates.
  - Reservations are exact numbers, and their sum is enforced: it never
    exceeds the budget, because the semaphore refuses the excess.
  - "Permits" in this document means reservations.
- **Measured allocation:** bytes an operation has actually allocated, as
  far as they can be observed: `get_array_memory_size` of the batches it
  holds, `ArrowWriter::in_progress_size`, and vector capacities.
  - They are measured at checkpoints (after each decode, each output batch
    and each writer call), not continuously.
- **Overshoot at a checkpoint** = measured allocation - reservation, when
  positive. Between checkpoints, measured allocations can exceed
  reservations; nothing stops an allocation inside Arrow or Parquet.
  Overshoot is detected at the next checkpoint and recorded.
- **What the budget guarantees:** the sum of reservations is at most the
  budget, always. Every operation's measured allocation is compared with
  its reservation at each checkpoint, and an excess triggers a top-up,
  an abandon (merges) or a recorded overshoot (flushes). This is not a
  guarantee on live heap between checkpoints, and not on RSS (R-28).

### 7.1 What is counted, and what kind of number it is

| Quantity | Kind | How it is known |
|---|---|---|
| Compressed input bytes held for the merge (files read whole for the CRC check) | **Exact, enforceable** | Manifest `file_bytes`, summed before reading |
| Number of inputs; rows per decoded batch; rows per output batch; rows per Parquet row group | **Exact, enforceable** | Configuration and the merge's own choice |
| Trace-id hashes | **Exact, enforceable** | Entry count x 8 bytes, deduplicated at the threshold |
| Decoded bytes of the current input batches | Estimate before decoding; **measured after** | Footer uncompressed sizes, parsed only after the CRC check; then `get_array_memory_size` |
| Output batch; sort keys; interleave indices | Estimate before; **measured after** | Rows x measured bytes per row |
| Parquet writer in-progress buffers | Estimate before; **measured after each write** | `ArrowWriter::in_progress_size` |
| Flush copies (concatenation, partition split, sorted copy) | **Estimate** | 3 x accounted memtable bytes. Accounted bytes run 1.3-1.6x below real allocations (R-28) |
| Allocator overhead, fragmentation, retention | **Not counted, not bounded** | RSS can exceed counted bytes |

**Enforceable bounds** are those on exact quantities: they are checked
before the allocation happens.

Decoded and encoded sizes can only be **estimated** before allocation and
**checked after** it. A single row can be arbitrarily wide within the
request size limit. So the budget is:
- **admission by estimate**, enforced exactly for the exact quantities;
- **check-after-allocate** for the measured ones.

When a measured value exceeds what the operation holds:
- **A merge** tries to take the difference. If it cannot, it abandons at
  that point, deletes its `.tmp` output and releases its permits. It
  retries later with half the batch rows (down to 4K) or fewer inputs.
- **A flush** takes the difference from the shared part, never waiting
  under `publish` (R2). If the shared part is held by a merge, the merge
  is signalled to abandon at its next abandon point (flush priority,
  section 7.4).

**The overshoot is not a fixed number of bytes.** Between two checks a
merge can exceed its permits by at most the measured size of one set of
current input batches plus one output batch. A flush can exceed its
estimate until its next check. Both overshoots are recorded as counters.

This is a bound on maintenance live heap, enforced at check points. It is
not an RSS bound, and R-28 stays open.

### 7.2 CRC before metadata

Merge preparation order:
1. Take permits for the exact compressed input bytes (manifest
   `file_bytes`).
2. Read each input whole and verify its CRC32C against the manifest
   (`open_verified`, as today).
3. **Only after the CRC passes**, parse each file's Parquet footer from
   the verified bytes. Compute the decoded estimate for the first batches,
   the output batch and the writer, and take those permits.
4. Decode, merge and write, checking measured sizes against held permits
   at each output batch.

If step 3 cannot obtain its permits, the merge releases everything and
first shrinks (fewer batch rows, then fewer inputs). If that does not
help, it waits holding nothing and re-reads the inputs later. No Parquet
metadata of an unverified file is ever parsed.

A flush writes from memtables only; it reads no files.

### 7.3 Sizes

- **Flush reserve:** `3 x (memtable_flush_bytes + max_request_bytes) +
  writer_bound`.
  - A memtable freezes at `memtable_flush_bytes`, and one more request
    can overshoot it.
  - With the defaults (64 MiB + 32 MiB, accounted), about 300 MiB.
- **Minimum merge:** compressed bytes of two inputs plus two inputs x 4K
  decoded rows plus a 4K-row output batch, using the largest
  bytes-per-row the engine has measured for the signal.
  - Before any measurement, a configured default is used (1 KiB per
    row).
- **Config validation:** `budget >= flush_reserve + minimum merge` for
  the largest `max_input_bytes`.

### 7.4 Flush priority and compaction progress

- **A flush within the reserve never waits for memory.** Only one flush
  runs, and the reserve is its own.
- **An oversized flush** (memtable above the reserve estimate, or a
  measured overshoot) takes the excess from the shared part.
  - If a merge holds it, the flush raises `flush_needs_memory`.
  - The merge abandons at its next abandon point and releases its permits
    (R3).
  - The flush waits holding `flush_slot` and its reserve, but never
    `publish` (R2).
- **Compaction progress.** Merges lose their permits only to oversized
  flushes. Each abandon lowers the retry's batch rows, down to the
  minimum merge, which fits the compaction share by config validation.
  Once prepared, a merge needs only `publish`, which every holder releases
  after bounded work (R4). An input removed meanwhile makes the merge
  stale; it is discarded and re-picked.

### 7.5 Permanently unfit operations

An operation is permanently unfit when even its smallest form cannot be
reserved within the share it may use, whatever other operations release.

- **Flush.** Unfit when its reservation, `3 x` the accounted bytes of the
  memtable plus the writer bound, exceeds the whole budget. Possible
  causes are a configuration change, or a memtable grown past the reserve
  while flushes lagged. Its rows exist only in the memtable and the WAL,
  so it cannot be skipped.
  1. The flush raises `flush_needs_memory` and waits, without `publish`,
     until every merge reservation is released. A merge releases at its
     next abandon point, and no new merge starts while the flag is set.
  2. It then takes **the whole budget** and runs alone, in exclusive mode.
     Its overshoot, the reservation it could not take, is recorded on
     `flush_exclusive` and in the overshoot counters.
  3. It publishes normally and releases the budget.

  Exclusive mode never waits for anything other than merges reaching
  abandon points, so it ends. The memtable hard limit and admission keep
  memtable growth bounded, as today. A configuration whose flush reserve
  exceeds the budget is refused at startup, so exclusive mode happens
  only for memtables that overshoot that reserve.
- **Merge.** Unfit when its minimum form does not fit the compaction
  share (`budget - flush_reserve`): two inputs, 4K-row batches, with their
  compressed bytes held whole for the CRC check. This can happen when one
  input is close to `max_input_bytes`, or rows are very wide.
  - The group is marked unfit, keyed by its input ids. The picker skips it
    until its inputs change (a new segment joins the group, or retention
    removes one) or the budget changes.
  - Unfit groups are reported (`compaction_unfit_groups`, with the
    estimate and the share in a warning). Other groups keep merging.
  - The segments stay unmerged and queryable. The only cost is more files
    to read, and they are counted in live segments.
  - Merges are optional work, so no exclusive mode exists for them. A
    later change (checking CRCs in a streaming pass instead of holding
    files whole) could make such groups fit. That is out of scope here.

### Walkthrough A: an oversized flush during a backup

**Start.**
- The compaction worker holds `compaction_slot` and merge permits of
  900 MiB. It is preparing merge 1001.
- `backup()` starts.

| Step | Backup (flush part) | Merge 1001 | `publish` |
|---|---|---|---|
| 1 | Takes `flush_slot` (free: no flush running). Needs 450 MiB for a 150 MiB frozen memtable: its 300 MiB reserve plus 150 MiB shared. The shared part is held by the merge, so it raises `flush_needs_memory` and waits, holding `flush_slot` and its reserve | Preparing; holds `compaction_slot` and 900 MiB | free |
| 2 | Waiting | At its next abandon point (after the current output batch) it sees the flag. It deletes `1001.parquet.tmp`, releases its 900 MiB and keeps `compaction_slot` | free |
| 3 | Takes 150 MiB, prepares and syncs the flush output, then releases its permits (R3) | Waits for memory to retry with half the batch rows; holds only `compaction_slot` | free |
| 4 | Takes `publish`; publishes the flush; keeps `publish` and copies the pinned segments; releases `publish` and `flush_slot` | Takes smaller permits from the compaction share; prepares the retry | held by backup, then free |
| 5 | Done | Prepared; releases permits; takes `publish`; validates inputs; publishes | held by merge, then free |

**Who releases what:**
- the merge releases its own permits at an abandon point;
- the backup releases `publish` after its copy, and its permits after
  preparation.

No step waits for a resource held by a task that is waiting. Revision 1
deadlocked at step 1, because the backup held `publish` there.

### Walkthrough B: a prepared merge queued behind a fatal manifest publication

**Start.**
- The flush worker holds `flush_slot` and `publish` and is storing the
  manifest for flush 1002.
- Merge 1001 is prepared, has released its permits (R3), holds
  `compaction_slot`, and waits for `publish`.

| Step | Flush 1002 | Merge 1001 | State |
|---|---|---|---|
| 1 | Manifest rename or directory sync fails. Sets fatal. Its memtable stays in memory (not popped) | Waiting for `publish`; holds `compaction_slot` only | Durable manifest is either the previous one or the one with 1002 |
| 2 | Returns the error: its `publish` guard drops, then the owned task returns and `flush_slot` is released. The flush worker sees fatal and exits | Acquires `publish`; sees fatal (4.5, step 1). Stores nothing, swaps nothing, deletes nothing | Read-only; queries continue |
| 3 | - | Releases `publish` and `compaction_slot`, returns the fatal error; the compaction worker exits | `1001.parquet` and `.tfilter` remain on disk, unreferenced by either candidate manifest |
| 4 | `shutdown()` skips the final flush, closes the WAL, awaits both tracked tasks (already exited); the engine drops; leases are gone, so `LOCK` is released | - | - |
| 5 | **Reopen:** the loaded manifest decides whether 1002 is live. Orphan removal deletes `1001.*`, and `1002.*` too if the old manifest survived. WAL replay restores every acknowledged row not in a published segment | - | No row lost, no file collision |

**Who releases what.** Each holder releases its own lock or slot when its
operation returns. No other task forcibly releases anything, and nothing
waits on a task that has exited.

## 8. Invariants (checked by tests)

1. No two operations write the same path. A published id is never
   reused.
2. The manifest changes only under `publish`, computed from the latest
   manifest, with the store durable before the in-memory swap.
3. A merge publishes only if every input is live in the latest manifest.
4. Readers see each acknowledged row exactly once.
5. WAL records are reclaimed only after their rows are in a durably
   published segment.
6. Per stream, flushed rows are a sequence-number prefix.
7. **Locks and memory:**
   - no task waits for memory while holding `publish`;
   - no task holds permits while waiting for `publish`;
   - no task takes a slot while holding `publish`.
8. Every input is CRC-verified before its Parquet metadata is parsed or
   it is decoded.
9. `LOCK` stays held while any engine-owned writer can touch the data
   directory.
10. After a fatal error, no task stores, swaps or deletes in the data
    directory.

## 9. Acceptance tests

### 9.1 Deterministic, explicit operations

File: `crates/vraxelith-storage/tests/crash.rs` (failpoints feature).

1. **Setup.**
   - Open with `min_segments = 3`.
   - Ingest into `t/logs` and force 3 flushes, giving segments `a, b, c`.
   - Ingest acknowledged, unflushed rows into `t/spans`.
   - Record every acknowledged row in the reference `Model`.
2. **Pause the merge.** A new failpoint `compaction-prepared`, after the
   output is synced and the permits are released, before `publish`, blocks
   on a barrier through `fail::cfg_callback`.
   - Spawn `engine.compact()`.
   - Wait, with a 10 s bound, for the failpoint.
   - Assert that the output file exists and that `MANIFEST` does not
     reference it.
3. **Make a flush due and observe it publish.**
   - Ingest into `t/spans` until `flush_due()`.
   - `engine.flush(false)` must return `Ok(n >= 1)` within 10 s while the
     merge is paused.
   - `Manifest::load` then lists the new spans segment, at a higher
     version, with `a, b, c` still listed.
   - **On `d4fc6ad` this times out.**
4. **Release and finish both.**
   - Release the barrier. `compact()` returns `Ok(1)`.
   - The manifest holds both outputs and not `a, b, c`. Ids are unique,
     and `next_segment_id` exceeds them all.
5. **Reopen and verify.**
   - `shutdown()`, then reopen.
   - `Manifest::load` succeeds.
   - `verify()` reports all segment CRCs as matching.
   - `orphan_files_removed == 0`.
   - `model.check()`: exactly the acknowledged rows, including duplicates.
6. **Variants:**
   - **Retention during the pause.** The merge goes stale, and its output
     is deleted. After reopen there are no orphans, and the rows equal the
     model minus the expired ones.
   - **Shutdown during the pause.** The merge abandons and shutdown
     returns. A second `Engine::open` on the directory succeeds only after
     the engine is dropped.
   - **Fatal during the pause (walkthrough B).** A failpoint on
     `manifest-before-rename` makes the flush publication fail. The paused
     merge is released: it must return fatal and leave its files
     untouched. On reopen they are removed as orphans, and every
     acknowledged row is present.
   - **Oversized flush during backup (walkthrough A).** A small budget and
     a paused merge are set up. `backup()` with a memtable above the
     reserve must complete within 10 s. The merge's abandon counter must
     increase, and the backup must open with every row it contained.
   - **Crash during the pause**, as a child process exit. On reopen, the
     prepared output is an orphan, and `a, b, c` and every acknowledged
     row remain.

### 9.2 The real background loop

Same file. This test exercises the two workers as the server runs them,
without explicit `flush()` or `compact()` calls.

1. **Start.**
   - Open with `min_segments = 3`, a small `memtable_flush_bytes`, and the
     memtable hard limit well above it.
   - Spawn `run_maintenance(tick = 50 ms)`.
   - Configure `compaction-prepared` to pause (barrier).
2. **Build the merge input.**
   - Ingest into `t/logs` until the flush worker has published 3 level-0
     segments, by polling `Manifest::load`.
   - The compaction worker picks them and reaches the failpoint. Wait for
     it within 10 s.
   - Record every acknowledged row.
3. **Make another memtable due.** Ingest into `t/spans` until a memtable
   freezes; note the time.
   - Poll `Manifest::load` until a new `t/spans` segment appears. This
     must happen within 10 s while the merge is still paused.
   - The failpoint hit count is unchanged, and `a, b, c` are still listed.
   - **On `d4fc6ad` this times out:** the flush and the compaction round
     share one loop.
4. **Release.**
   - Release the barrier.
   - Poll until the merge output replaces `a, b, c` in the manifest
     (bounded).
   - Ingest more rows, and wait until the flush worker publishes them.
5. **Shut down and verify.**
   - `shutdown()`: both tracked tasks must have returned when it returns.
   - Drop the engine and reopen.
   - Check manifest integrity, `verify()`, `orphan_files_removed == 0`,
     and `model.check()` for exactly the acknowledged rows.

### 9.3 Unit tests

- **Allocator:** no repeated id under concurrent allocation.
- **Permits:**
  - a merge that cannot obtain decoded-size permits shrinks before it
    waits;
  - a flush within the reserve never waits while a merge holds the rest;
  - an oversized flush makes a merge abandon at its next abandon point.
- **CRC first:** a corrupt input whose footer would mislead the estimate
  fails with a corruption error before any footer is parsed.
- **Lock discipline:** taking memory permits while holding `publish` is a
  debug assertion.

## 10. Follow-up 75k A/B (after implementation; criteria fixed before the runs)

- **Arms.** `d4fc6ad` (serialized) against the concurrent build. All
  signals stream in both. The pinned Collector, the gRPC workload at
  75,000 records/s, 1800 s load plus 300 s idle, the allocator,
  `sync = always` and the guards are identical.
- **Order and retention.** ABBA, two runs per arm. Every attempt is kept;
  matched elapsed windows are used if a run stops early.
- **Measures, per flush, from engine events:**
  - **due to flush start** (as before);
  - **flush start to publication:** preparation plus the wait for
    `publish`;
  - **due to publication** (new; the primary measure). After this change
    a flush may start at once but still queue for `publish`, behind a
    merge publication or a backup copy;
  - for each: the maximum, the p99, and the total split by whether a
    merge was in progress.
- **Other measures:**
  - the wait for `publish`, by holder;
  - merge abandons and retries;
  - the peak counted maintenance memory against the budget, with
    overshoot counters;
  - merge durations;
  - memtable headroom;
  - rejections and retries;
  - peak RSS;
  - delivery after drain;
  - query correctness.
- **Question A: did concurrent preparation remove flush waits behind
  merges?** Yes if, in both concurrent runs, all of the following hold:
  - the longest due-to-publication time is at most 10 s;
  - the total due-to-publication time while a merge is in progress falls
    by at least 75% against the lower serialized run;
  - the peak sum of **reservations** stays within the budget. That is
    exact: the semaphore enforces it, and the run checks that the
    enforcement held;
  - every recorded **merge** overshoot passes the one-output-batch
    threshold: overshoot_bytes = measured allocation - reservation at a
    checkpoint must not exceed out_batch_bytes, the measured Arrow size
    (`get_array_memory_size`) of the output batch emitted at that same
    checkpoint. Overshoots at checkpoints that emit no batch (decode,
    writer close) must be 0. Flush overshoots and exclusive-mode flushes
    are reported, with their sizes, but not judged by this threshold;
  - every signal reconciles exactly.
- **Question B: was sustained 75k met?** The backlog criteria C1-C6 apply
  unchanged. Both concurrent runs must complete without a guard stop and
  pass C1, C2, C4, C5 and C6.
- **The two answers are reported separately.**
- **Memory is not re-judged.** The 2.0 GB span-RSS criterion stays
  recorded as failed; this experiment does not change merge memory.
