# Concurrency A/B at 75k (design section 10)

Rules below were written and committed before any measured run. Results
are appended after the runs; the rules are not edited afterwards.

## Arms and attribution

- **A = `d4fc6ad`**: serialized maintenance. One maintenance loop; the
  manifest lock is held across flush and merge preparation; no memory
  reservations.
- **B = `f852202`**: the combined concurrency work:
  - maintenance memory reservations (`1ae624f`, `9a804f4`);
  - flush and merge preparation outside the publication lock
    (`9927bcc`, `d5a2468`, `47c8940`);
  - the two background workers (`f852202`).
- The result is attributed to that **combined** change. A
  scheduler-only comparison (against `47c8940`) is not part of this
  experiment.
- All signals stream their merges in both arms.

## Setup

Identical to the previous 75k A/Bs and the 30-minute backlog runs
(`run.sh`; from the server start on, byte-identical to
`../2026-11-26-spans-stream-ab/p2/run.sh`):
- pinned Collector v0.166.0 and `collector-grpc.yaml`;
- `loadgen` and the mixed gRPC workload at 75,000 records/s;
- 1800 s of load plus 300 s idle (drain);
- allocator defaults, `sync = always`, server defaults;
- the same guards: start with 22 GiB available; stop at 16 GiB server
  RSS, 4 GiB Collector RSS or a 6 GiB reserve; disk below 3 GiB stops the
  server; quiet host.

**Binaries.** One server binary per arm, built from the arm commit plus a
record-only diagnostic patch (`diag-d4fc6ad.patch`,
`diag-f852202.patch`). The patches only read state and append JSON
events (`VRAXELITH_DIAG_EVENTS`). Binary sha256 prefixes:
`vraxelith-c10diag-d4fc6ad` `74c01347894dc2d9`,
`vraxelith-c10diag-f852202` `4ef86bf0cca561e5` (also in `raw/runs.log`).
With the events disabled, the storage test suites pass on both patched
arms. Events:
- `flush_start` and `eligible`, as in the backlog runs;
- `flush_end` at publication (manifest stored and state swapped), with
  due, start, publication-lock request and acquisition (B), and
  publication times;
- `merge_start` and `merge_end` with the outcome;
- `publish_lock`: request, acquisition and release of the publication
  (manifest) lock by `flush`, `compaction` (A: a whole round), `merge`
  (B: one publication), `retention` or `backup`;
- B only, `merge_memory` per merge attempt: measured allocation against
  the reservation held at decode, at every output batch and at writer
  close; batch-checkpoint counts; outcome.

**Order.** `cab-a-1`, `cab-b-1`, `cab-b-2`, `cab-a-2` (ABBA), each in a
fresh data directory. Every attempt is kept; there are no reruns.

**Instrumentation check.** Before ABBA, one short run per arm (120 s of
load, 60 s idle, same harness and rate) checks that every input below is
recorded and that `analyze.py` computes every criterion. It is kept in
`check/` and is not evidence for either question.

## Definitions (implemented in `section10.py`)

- **Timed flush:** a flush of a memtable due by size or age (`reason`
  `size`, `size_late` or `age`; forced flushes excluded). Due time: the
  freeze for size; `created + memtable_max_age` for age.
- **Due to flush start:** as before (A: after the flush pass obtained the
  manifest lock; B: when preparation starts).
- **Flush start to publication:** preparation plus the wait for the
  publication lock plus publication.
- **Due to publication** (primary): due time to publication of the
  memtable's segments, so it includes every wait, for the lock or
  otherwise. A flush not published by the end of the run is kept, with
  its value censored at the stop, as a lower bound.
- **While a merge is in progress:** the part of each flush's due to
  publication interval that overlaps a merge interval (`merge_start` to
  `merge_end`, any signal and outcome; one compaction round runs at a
  time, so merges never overlap). The rest is "outside".
- **Wait for the publication lock, by holder:** for each acquisition, the
  overlap of its wait (request to acquisition) with the holds of the
  others (acquisition to release), summed by waiter and holder.
- **Merge overshoot (B):** at a checkpoint, overshoot = measured
  allocation - reservation held, if positive.
  - **Measured allocation:** the merge's counted parts, with the decoded
    part measured: exact compressed inputs, Arrow size
    (`get_array_memory_size`) of the held input batches and of the
    output batch, sort keys, interleave indices, the writer's
    `in_progress_size`, and trace-id hashes (capacity x 8).
  - **Output-batch checkpoint:** after each output batch is written. Its
    overshoot must not exceed that batch's own Arrow size
    (`out_batch_bytes`).
  - **Decode checkpoint (no output batch):** after every input is
    CRC-checked and its first batch decoded and keyed. Overshoot must
    be 0.
  - **Writer-close checkpoint (no output batch):** immediately before
    `ArrowWriter::close`, with the in-progress row group that close
    encodes. Overshoot must be 0.
  - **Absent is not zero.** A prepared merge attempt must carry both the
    decode and the close measurement. A merged `merge_end` must contain
    a prepared `merge_memory` record. Anything missing makes the rule
    **unmeasured**, which never counts as a pass. An abandoned attempt
    carries only the checkpoints it reached.
- **Peak reservations:** `maintenance_reserved_peak_bytes` (the peak sum
  of reservations, sampled at every acquisition) against
  `maintenance_memory_budget_bytes`, from the server's `/metrics`. A
  missing metric is unmeasured.
- **Common window:** if any run stops early, every measure is also
  reported over `[load start, load start + the shortest load)` for all
  four runs. Over a full load, the common window is the full load.
  Criteria comparing arms (the 75% reduction) use the common window.
  Criteria within one run use its full run. Delivery is judged only for
  completed drains.

## Question A: did concurrent preparation remove flush waits behind merges?

**Yes** only if, in **both** B runs, all of these hold:
1. The longest due-to-publication time during load is at most 10 s,
   censored values included.
2. Over the common window, the total due-to-publication time while a
   merge is in progress is at most 25% of the lower of the two A runs
   (a fall of at least 75%).
3. The peak sum of reservations is within the budget.
4. The merge overshoot rule passes over the whole run, load and drain:
   no decode or close overshoot, and no output-batch overshoot above its
   batch. Nothing may be absent.
5. Every signal reconciles exactly after the drain.

If any part is unmeasured and none fails, the answer is "unmeasured".
Flush overshoots and exclusive-mode flushes are reported with their sizes
and not judged.

## Question B: was sustained 75k met?

The backlog criteria C1-C6 apply unchanged
(`../2026-11-25-compaction-backlog-75k/README.md`). **Met** only if both B
runs complete the 1800 s load without a guard stop and pass C1, C2, C4,
C5 and C6. C3 is reported.

The two answers are reported separately. Memory is not re-judged: the
2.0 GB span-RSS criterion stays recorded as failed.

## Also reported

For each run:
- the maximum, p99 and total of each flush timing, split by the merge in
  progress;
- lock waits by holder;
- merge abandons, flush-priority abandons, deferrals, stale discards and
  unfit groups;
- flush oversized and exclusive counts and overshoots;
- the measured peak;
- merge durations;
- memtable headroom;
- rejections and retries;
- peak RSS;
- delivery by signal;
- ack-to-queryable latency;
- query mismatches.

## Fixture demonstration (before any run; `fixture/`)

`tests/diag_section10.rs` (in both patches) ran on both arms.
`fixture/fixture_check.py` applied the same `section10.py` rules to the
events and wrote `fixture/fixture.md`:
- **Flush timing includes the wait for publication.** A merge was paused
  for 1.5 s inside its manifest store, holding the lock, while a spans
  memtable became due:
  - A: due to start 1.515 s, start to publication 0.032 s, due to
    publication 1.547 s; the lock wait was attributed to `compaction`;
  - B: due to start 0.002 s, start to publication 1.519 s, due to
    publication 1.521 s; the lock wait was attributed to the `merge`
    publication.
- **Decode and close compared with the reservation (B).** Every prepared
  merge carried both measurements, all within their reservations; for
  example, a logs merge with decode 52.6 MB of 270.1 MB and close 8.5 MB
  of 270.1 MB.
- **Absent is not zero.** On damaged copies of B's events, a prepared
  merge without its close measurement, and a merge without its
  `merge_memory` record, were each judged **unmeasured**.
- **Finding, before the runs.** On a tiny merge (one 150-row output
  batch) the batch checkpoint exceeded the reservation by 702,639 bytes,
  more than the batch. The interleave index vector is allocated at the
  full batch capacity (64K x 16 bytes = 1 MiB), while the estimate counts
  the actual rows. At 75k, output batches are tens of MB, so this may not
  occur; if it does, part 4 fails. Arm B stays `f852202` as predeclared.

## Instrumentation check (before ABBA; `check/`)

`chk-a-1` and `chk-b-1`: one short run per arm (120 s of load, 60 s idle,
75,000 records/s, same harness). Both completed. The output of
`analyze.py check chk-a-1 chk-b-1` is in `check/analysis.md`.
- **Every input was recorded.**
  - Both arms: flush starts and publications (56 timed flushes each, all
    published), merges, lock holds and eligible work.
  - B: one `merge_memory` record per merge (30 of 30 with decode and close
    measured) and every memory counter in `/metrics`.
- **Every criterion was computed**, with no unmeasured part.
- **Implementation fixes (rules unchanged).** The check showed two bugs in
  `section10.flushes`, now fixed:
  - Flush starts and ends were paired by a due time converted twice to
    the monotonic clock, so rounding could break the pairing. They are
    now paired in event order, which is exact because flushes run one at
    a time.
  - The start time of a censored flush mixed clocks.
- **Arm A's publication-lock waits are 0.** Its single maintenance loop
  runs flush and compaction one after the other, so a flush waits for the
  loop (due to start), not for the lock. The split by merge in progress
  captures that wait.
- **Finding: the merge overshoot rule failed in `chk-b-1`.**
  - Decode and close were within their reservations in every merge
    (largest measured/reserved 0.67 at decode, 0.15 at close).
  - 7 of 221 output-batch checkpoints exceeded the reservation by more
    than their batch: by up to 47.0 MB, against batches of about 28 MB.
  - This is a measurement, not a gap. Consumed input batches are kept
    until the next output batch, so the excess between checkpoints can
    reach about one set of input batches. That is the bound section 7.1
    describes, while the criterion allows one output batch.
  - Part 4 is expected to fail in the measured runs too; ABBA runs as
    planned.

## Limits of the instrumentation

- The writer-close checkpoint is taken immediately before `close()`.
  Allocations made inside `close()` are not observable without
  instrumenting the allocator.
- Arm A has no reservations: parts 3 and 4 are judged on B only.
- Measured allocation is sampled at checkpoints, not continuously, and is
  not RSS (R-28).
