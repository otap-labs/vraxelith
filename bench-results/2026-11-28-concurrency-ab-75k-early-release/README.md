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

## Results

**Every attempt completed** 1800 s of load and the 300 s drain, with no
guard stop: `rab-a-1`, `rab-b-1`, `rab-b-2`, `rab-a-2`.
- All runs are kept in `raw/`, with `runs.log`.
- `analysis.md` is generated by `analyze.py`.
- No run stopped early, so the common window is the full load.

### Question A: did concurrent preparation remove flush waits behind merges? **Yes.** Every part passed in both B runs.

| B run | 1. Longest due -> publication | 2. In-merge due -> publication (limit 25% of the lower A run, 1,321 s) | 3. Peak reservations / budget | 4. Merge overshoot rule | 5. Reconciliation |
|---|---|---|---|---|---|
| rab-b-1 | pass: 1.8 s | pass: 223 s | pass: 885 / 1,611 MB | pass | pass |
| rab-b-2 | pass: 1.8 s | pass: 231 s | pass: 975 / 1,611 MB | pass | pass |

**Flush waits.**

| Run | Longest due -> publication | p99 | Total in-merge |
|---|---|---|---|
| A runs | 46.8 and 66.2 s | 32.6 and 49.0 s | 1,321 and 1,818 s |
| B runs | 1.8 and 1.8 s | 1.3 and 1.3 s | 223 and 231 s (-83% against the lower A run) |

- Flush preparation (start to publication) was about the same in every
  run: 508 to 528 s in total.
- In B, publication-lock waits were under 0.1 s.

**Part 4, the merge overshoot rule.**
- No decode or close overshoot. The largest measured/reserved was 0.93
  and 0.91 at decode, 0.33 and 0.32 at close.
- Nothing was absent: 527 and 799 merge attempts, all prepared, none
  abandoned, each with decode and close.

| B run | Output-batch checkpoints | Written early | Over the reservation | Over by more than their emitted batch | Largest excess | Smallest batch |
|---|---|---|---|---|---|---|
| rab-b-1 | 12,767 | 8,190 | 79 | **0** | 14.3 MB | 1 row |
| rab-b-2 | 13,360 | 8,760 | 55 | **0** | 19.1 MB | 1 row |

- Rows checkpointed equal rows merged in every merge (428,766,246 and
  427,845,029), so every emitted batch, of any size, was judged.
- **No checkpoint still misses**, so there is no failure to attribute.
- The excesses that remain within their batch came from 24 merges, all
  4-input merges at levels 3 and 4 (logs and spans), plus one level-1
  logs merge in `rab-b-1`.
  - The largest, a level-3 logs merge, was 14.3 and 19.1 MB over, with at
    least 9.3 MB of its batch to spare.
  - The high-fan-in level-1 merges no longer appear (up to 15 and 18
    inputs).
- No abandons, deferrals, stale discards, unfit groups, or oversized or
  exclusive flushes.

### Question B: was sustained 75k met? **Met.** Both B runs completed and passed C1-C6.

| Run | C1 | C2 | C3 | C4: min headroom, rejections | C5: Collector retries | C6 |
|---|---|---|---|---|---|---|
| rab-a-1 | pass | pass | pass | FAIL: 0 MB (16 s at the limit), 97 | FAIL: 22 | pass |
| rab-b-1 | pass | pass | pass | pass: 861 MB, 0 | pass: 0 | pass |
| rab-b-2 | pass | pass | pass | pass: 859 MB, 0 | pass: 0 | pass |
| rab-a-2 | pass | pass | pass | FAIL: 0 MB (33 s at the limit), 161 | FAIL: 50 | pass |

### Delivery after drain (every run, exact)

| Run | Logs | Spans | Metric points | Generator retries | Query mismatches | Ack -> queryable p50 / p99 |
|---|---|---|---|---|---|---|
| rab-a-1 | 67,500,000 = 67,500,000 | 40,500,384 = 40,500,384 | 27,000,000 = 27,000,000 | 0 | 0 | 246 / 372 ms |
| rab-b-1 | exact | exact | exact | 0 | 0 | 251 / 338 ms |
| rab-b-2 | exact | exact | exact | 0 | 0 | 240 / 358 ms |
| rab-a-2 | exact | exact | exact | 0 | 0 | 250 / 350 ms |

### Memory (reported, not judged)

| Run | Peak server RSS | Peak sum of reservations | Largest measured allocation of one operation |
|---|---|---|---|
| rab-a-1 | 5.0 GB | - | - |
| rab-a-2 | 7.1 GB | - | - |
| rab-b-1 | **10.5 GB** | 885 MB | 606 MB |
| rab-b-2 | **11.3 GB** | 975 MB | 687 MB |

- Peak RSS in B is still about 1.5 to 2 times A's. It is not explained
  by counted memory (R-28, open).
- The 16 GiB guard was not reached.

### Beside the earlier B runs (`f852202`; not a controlled comparison)

| | Earlier (`cab-b-1`, `cab-b-2`) | Now (`rab-b-1`, `rab-b-2`) |
|---|---|---|
| Checkpoints over by more than their batch | 95, 184 | 0, 0 |
| Checkpoints over the reservation | 432, 551 | 79, 55 |
| Largest excess | 91.8, 288.8 MB | 14.3, 19.1 MB |
| Largest measured allocation | 684, 982 MB | 606, 687 MB |
| Peak sum of reservations | 953, 1,034 MB | 885, 975 MB |
| Peak server RSS | 12.0, 12.6 GB | 10.5, 11.3 GB |
| Longest due -> publication | 2.0, 1.9 s | 1.8, 1.8 s |

### Conclusion and limits

**Attribution.** The combined change `d4fc6ad` -> `de1afdc`: memory
reservations, preparation outside the publication lock, two workers, and
early release of finished input batches.
- Flush waits behind merges were removed: longest 46.8 and 66.2 s ->
  1.8 s.
- Every output-batch checkpoint stayed within its reservation plus its
  own batch.
- Memtables stayed far from the limit.
- Sustained 75k was met.
- **Question A: yes. Question B: met.**

**The earlier experiment's verdicts are unchanged:** for `f852202`,
Question A no and Question B met.

**Peak RSS** is still about twice arm A's. It is reported, not judged,
and R-28 stays open. The 2.0 GB span-RSS criterion stays recorded as
failed.

**Limits:**
- two runs per arm;
- diagnostic builds (record-only patches);
- measured allocation is sampled at checkpoints and is not RSS;
- the writer-close checkpoint is taken before `close()`;
- no tuning or higher rate was tried.
