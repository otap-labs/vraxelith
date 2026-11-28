# Concurrency A/B at 75k with early batch release (design section 10)

A new result, alongside `../2026-11-28-concurrency-ab-75k/` (`cc0b92d`).
That experiment's verdicts stand as published: Question A **no** (part 4,
the merge overshoot rule, failed); sustained 75k **met**. Nothing here
edits them.

Rules below were written and committed before any measured run. Results
are appended after the runs; the rules are not edited afterwards.

## Arms and attribution

- **A = `d4fc6ad`**: serialized maintenance, as before. The same binary
  as the earlier experiment (`vraxelith-c10diag-d4fc6ad`,
  `74c01347894dc2d9`, built from `d4fc6ad` +
  `../2026-11-28-concurrency-ab-75k/diag-d4fc6ad.patch`). Keeping it
  lets the original flush-delay criterion (part 2, against the lower A
  run) apply.
- **B = `de1afdc`**: the combined concurrency work of the earlier B arm
  (`f852202`: memory reservations, preparation outside the publication
  lock, two workers), plus `de1afdc`. `de1afdc` releases each finished
  input batch before its replacement is decoded, and measures bytes per
  row over at least one output batch's worth of rows. It is the only
  code change between `f852202` and `de1afdc`
  (`git diff --stat f852202 de1afdc -- crates`: `memory.rs`,
  `stream_merge.rs`).
- The result is attributed to the combined change `d4fc6ad` ->
  `de1afdc`.
- Differences from the earlier B runs are reported, not judged: they
  ran at another time, so they are not a controlled comparison of
  early release alone.

## Setup

**Harness.** `run.sh` is `../2026-11-28-concurrency-ab-75k/run.sh` with
only the B binary, the output directory and the scratch paths changed.
Everything else is the same:
- pinned Collector v0.166.0 and `collector-grpc.yaml`;
- `loadgen` and the mixed gRPC workload at 75,000 records/s;
- 1800 s of load plus 300 s idle (drain);
- allocator defaults, `sync = always`, server defaults;
- the same guards: 16 GiB server RSS, 4 GiB Collector RSS, a 6 GiB
  reserve, disk below 3 GiB stops the server, quiet host.

**B binary:** `vraxelith-c10diag-de1afdc`, sha256 prefix
`6a3deabde4fd89aa`, built from `de1afdc` + `diag-de1afdc.patch`
(release, `-p vraxelith-server`). The patch is
`../2026-11-28-concurrency-ab-75k/diag-f852202.patch`, which applied
unchanged to `de1afdc`, plus record-only additions:
- **Per output-batch checkpoint:** the emitted batch's rows, and whether
  it was written early. "Early" means an input batch finished, including
  an input's last batch.
- **Per `merge_memory` record:**
  - `rows_checkpointed` against `rows_merged`;
  - `early_batches`;
  - the smallest emitted batch (`min_out_rows`, `min_out_bytes`);
  - `fail_checkpoints`: the first 64 checkpoints over the reservation by
    more than their own emitted batch, each with its rows, bytes, early
    flag, excess, measured and reserved.

With the events disabled, the storage test suites pass on the patched
tree (`cargo test -p vraxelith-storage --all-features`).

**Order.** `rab-a-1`, `rab-b-1`, `rab-b-2`, `rab-a-2` (ABBA), each in a
fresh data directory. Every attempt is kept; there are no reruns.

## Rules (unchanged)

The definitions, Question A (parts 1 to 5) and Question B (C1-C6, from
`../2026-11-25-compaction-backlog-75k/README.md`) are those of
`../2026-11-28-concurrency-ab-75k/README.md`, "Definitions", "Question A"
and "Question B". `analyze.py` imports
`../2026-11-28-concurrency-ab-75k/section10.py` unchanged; the C1-C6
analysis is imported as before. Restated for the change in batch sizes:

- **Output-batch checkpoints, small batches included.**
  - A checkpoint follows every emitted output batch, including the
    smaller ones written early, down to a few rows.
  - The overshoot there (measured allocation minus the reservation held,
    if positive) must not exceed **that emitted batch's own** Arrow size,
    however small.
  - The bytes per row averaged over whole-batch windows only sizes later
    reservations. The rule does not use it.
- **Decode and writer-close checkpoints (no output batch):** overshoot
  must be 0.
- **Absent is not zero:** a missing decode or close measurement, or a
  missing `merge_memory` record, makes part 4 unmeasured, never a pass.
- **Common window:** if any run stops early, comparisons across arms
  (part 2) use `[load start, load start + the shortest load)`.
  Delivery is judged only for completed drains.
- **Question A** is "yes" only if every part passes in both B runs.
  **Question B** ("met") needs both B runs to complete the load without
  a guard stop and pass C1, C2, C4, C5 and C6. The two are reported
  separately. The 2.0 GB span-RSS criterion stays recorded as failed.

**Reported, not judged** (`analyze.py`, "Output-batch checkpoints in
detail"):
- per B run: checkpoints, early batches, rows checkpointed against rows
  merged, and the smallest batch;
- every checkpoint over by more than its emitted batch: signal, level,
  inputs, emitted rows and bytes, early or not, and the excess. That
  shows whether a remaining miss is the same failure mode as before
  (finished batches held on high-fan-in, multi-batch merges).

## Fixture demonstration (before any run; `fixture/`)

`fixture/fixture_check.py` applies the unchanged `section10.py` to two
sets of events: arm A's earlier fixture events (same binary), and arm B's
from `tests/diag_section10.rs` on the new build. It writes
`fixture/fixture.md`.

**Flush timing still includes the wait for publication.** A merge was
paused 1.5 s inside its manifest store while a spans memtable became
due:
- B: due to start 0.013 s, start to publication 1.537 s, due to
  publication 1.550 s;
- the 1.439 s lock wait was attributed to the `merge` publication;
- A, as before: 1.515, 0.032 and 1.547 s.

**Decode and close against the reservation.**
- Present in every prepared merge.
- Example, a logs merge: decode 52.6 of 270.1 MB, close 8.4 of
  270.1 MB.

**Early batches are observed.**
- Server-path merges recorded every emitted batch: rows checkpointed
  equal rows merged (90,000, 3,000 and 150), and all their batches were
  written early (an input finished).
- In the stream-merge unit fixture (4 inputs, 8-row batches), 30 of 30
  emitted batches were checkpointed, 20 of them early, the smallest with
  2 rows.
- A synthetic early batch of 4 rows and 1,000 bytes, 1,500 bytes over,
  fails the rule and is recorded with its own size. A full batch over by
  less than its size passes.

**Absent is not zero.** On damaged copies of B's events, a merge without
its close measurement, and a merge without its `merge_memory` record,
are each judged **unmeasured**.

**Finding, as before the earlier runs: the fixture's part 4 is FAIL.**
- A 150-row logs merge exceeded its reservation at its first, early
  50-row batch: by 649,218 bytes, against 26,046 bytes of batch.
- The interleave index vector is allocated at the full batch capacity
  (64K x 16 bytes = 1 MiB), while the estimate counts the merge's actual
  rows. The earlier fixture showed the same: 702,639 bytes on a 150-row
  batch.
- In the earlier 75k runs no merge whose inputs fit in one batch missed
  (0 of 680; `../2026-11-28-reservation-miss/`).
- If this occurs at 75k, part 4 fails; the detail table will show it.
  B stays `de1afdc`.

## Instrumentation check (before ABBA; `check/`)

`rchk-a-1` and `rchk-b-1`: one short run per arm (120 s of load, 60 s
idle, 75,000 records/s, same harness and binaries). Both completed. The
output of `analyze.py check rchk-a-1 rchk-b-1` is in `check/analysis.md`.
It is not evidence for either question.

- **Every input was recorded.**
  - Both arms: flushes (56 timed each, all published), merges and lock
    holds.
  - B:
    - 30 of 30 merges with decode and close measured;
    - every memory counter in `/metrics`;
    - 434 output-batch checkpoints, 292 of them written early, the
      smallest 4 rows and 7,108 bytes;
    - rows checkpointed equal rows merged in every merge (13,137,715).
- **Every criterion was computed**, with no unmeasured part.
- In this check no checkpoint exceeded the reservation. The earlier
  check (`f852202`) had 7 of 221 over by more than their batch.
