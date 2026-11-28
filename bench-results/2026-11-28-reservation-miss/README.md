# Output-batch reservation misses and peak RSS in the 75k concurrency A/B

Follow-up to `../2026-11-28-concurrency-ab-75k/` (`cc0b92d`). The
published results stand unchanged: sustained 75k **met**; Question A
**no**, because the merge overshoot rule failed. Nothing here changes
production code or defaults.

## 1. Saved evidence (read-only; `saved_analysis.py` -> `saved_analysis.md`)

**Not recorded by the saved events:**
- the time, index, measured bytes and reservation of each output-batch
  checkpoint (only per-merge summaries exist: the count over, the count
  over by more than the batch, the largest excess, the smallest margin);
- the output-batch size at the largest excess. Below it is inferred as
  excess + smallest margin, which is exact only if both come from the
  same checkpoint;
- any breakdown of the measured bytes (input batches, sort keys, output
  batch, writer, indices, hashes);
- rows per input, so "inputs larger than one batch" below is estimated
  as output batches x 64K / inputs;
- what made up RSS (only total, anonymous and file-backed, each second).

| Run | Worst miss | Peak RSS | Coincide? |
|---|---|---|---|
| cab-b-1 | metrics L1, **13 inputs**, 3.1 MB in, 64K batch rows. Reservation 521 MB at admission, 613 MB final; decode 466 of 521 MB. 1 checkpoint over, by **91.8 MB**, against a batch of about 30.1 MB (inferred). At 1207-1210 s. No flush overlapped | 11,951 MB at 1212 s; +5,085 MB from 1152 s | **yes**, the miss is inside the interval |
| cab-b-2 | logs L1, **14 inputs**, 32.2 MB in, 64K batch rows. Reservation 592 MB at admission, 982 MB final; decode 548 of 592 MB. 2 checkpoints over, by up to **288.8 MB**, against a batch of about 28.0 MB (inferred). At 1190-1195 s. No flush overlapped | 12,618 MB at 1510 s; +5,233 MB from 1450 s | **no**: the peak came 255 s later |

- **cab-b-1, peak interval (1152-1213 s).** 21 merges ran in sequence.
  - Four of them, besides the worst, were 12- to 18-input level-1
    merges.
  - The reservation (1 s samples) peaked at 953 MB.
  - Memtables were 55-175 MB.
- **cab-b-2, peak interval (1450-1511 s).** 18 merges ran, mostly 4- to
  8-input ones.
  - Several missed by 30-109 MB.
  - The reservation peaked at 715 MB, while RSS rose 5.2 GB.
- **Similar merge within its reservation.** cab-b-1: metrics L1, 13
  inputs, but only 0.4 MB in and a single output batch. Its inputs fit
  in one batch each.
- **By input size, both runs:**

  | Run | Merges with inputs within one batch: misses | Merges with larger inputs: misses |
  |---|---|---|
  | cab-b-1 | 0 of 453 | 94 of 339 |
  | cab-b-2 | 0 of 227 | 170 of 300 |

- **The saved data cannot show the cause.** The per-checkpoint
  breakdown is not recorded.

## 2. Targeted offline probe (`probe/`, `capture.sh`, `make_capture.py`)

**Capture.**
- The B server binary of the A/B, the same Collector, loadgen, gRPC
  workload and rate, ran for 120 s with compaction disabled, so level-0
  segments accumulated as they did while long merges ran.
- Taken: the first 14 level-0 logs segments, by id, of the current
  partition. That is 33.4 MB and 2,119,211 rows, 150,700-152,001 rows per
  input, against cab-b-2's worst merge: 14 inputs, 32.2 MB, 32 output
  batches.

**Probe.**
- `merge_probe --arm engine`, built from `cc0b92d` (storage code =
  `f852202`) plus `probe/probe-cc0b92d.patch`. The patch is record-only,
  except an environment toggle for the prototype below. It adds:
  - a breakdown event at decode and at every output-batch checkpoint,
    taken before the checkpoint can top the reservation up;
  - a hook to seed the bytes-per-row hint;
  - a `--max-record-bytes` option.
- Settings as in the run:
  - budget 1,610,612,736 bytes;
  - flush reserve 402,669,568 bytes (request limit 32 MiB + 4 KiB);
  - the logs hint the run had then, 445 bytes per row (from the
    preceding logs merge).
- Admission reserved **593.2 MB**; the run reserved 591.95 MB.
- Probe binary `b85c6caf09ba0608`; three fresh-process runs.

**Reproduced, identically in 3 of 3 runs.** Two checkpoints went over by
more than their batch, by up to **169.1 MB**. The reservation peaked at
895 MB. Every run merged correctly: length and CRC, 2,119,211 rows, full
rows equal to the inputs, sort order, and the trace filter.

**Breakdown.** At decode: 14 batches of 64K rows (490.6 MB), sort keys
24.8 MB, inputs 33.4 MB, reservation 593.2 MB.

| Output batch | Held input batches (current + consumed) | Consumed batches, MB | Sort keys, MB | Output batch, MB | Writer in progress, MB | Indices, MB | Hashes, MB | Measured, MB | Reservation before, MB | Excess, MB |
|---|---|---|---|---|---|---|---|---|---|---|
| 1-13 | 14 (14 + 0) | 0 | 24.8 | 27.2 | 0.0 | 1.0 | 0.5-8.4 | 577-586 | 593.2 | none |
| 14 | 19 (14 + 5) | **175.2** | 26.2 | 28.1 | 0.0 | 1.0 | 8.4 | 762.3 | 593.2 | **169.1 > 28.1** |
| 15 | 23 (14 + 9) | **315.4** | 28.8 | 28.0 | 0.0 | 1.0 | 8.4 | 895.3 | 762.3 | **133.1 > 28.0** |
| 16 | 14 (14 + 0) | 0 | 28.8 | 28.0 | 0.0 | 1.0 | 8.4 | 579.9 | 895.3 | none |

**Cause.**
- The 14 inputs have similar key ranges, so their cursors finish their
  first 64K-row batch within the same one or two output windows.
- A finished batch stays in `held` until the next output batch is
  written, because pending interleave indices point into it, while its
  replacement is already decoded.
- So up to 9 consumed batches (315 MB) were held beside the 14 current
  ones. The estimate allows the current batches plus one.
- Neither the writer (whose row group was flushed at each 64K-row
  output batch) nor the sort keys explain the excess.
- With inputs of one batch each (14 inputs of 7,000-7,500 rows), the
  probe found no overshoot, matching the saved runs.
- With 4 large inputs, 2 consumed batches were held and the probe found
  an excess of 20.2 MB, within the 28 MB batch. The saved runs show
  4-input merges also missing, by up to 63 MB.

## 3. Prototype correction (probe only; `VRAXELITH_PROBE_RELEASE_ON_REFILL=1`)

When a cursor finishes its batch: clear its current keys, write out the
pending output rows, which drops the finished batch, and only then decode
the replacement. Same capture, three alternating fresh-process pairs:

| Path | Time | Checkpoints | Most input batches held | Excess over the reservation | Measured peak | Reservation peak | Peak live heap | Peak RSS | Output |
|---|---|---|---|---|---|---|---|---|---|
| Current (3 runs) | 4.19-4.36 s | 33 | 24 (338 MB consumed) | 2, up to 169.1 MB, both above the batch | 895 MB | 895 MB | 1,020 MB | 893-896 MB | 2,910,426 B, 33 row groups |
| Release on refill (3 runs) | 4.15-4.19 s | 72 | 14 (36 MB consumed) | **none** | **590 MB** | **593 MB** (no top-up) | **716 MB** | **689-690 MB** | 2,880,806 B, 33 row groups |

- **Output.** The same rows and values (full-row multiset), the same
  order (sort keys equal row by row, 0 rows moved), the same row groups,
  valid length and CRC.
- The bytes differ: smaller writes split data pages differently.
- **4 large inputs:** the excess fell from 20.2 MB to none, the measured
  peak from 256 to 188 MB, and the time from 1.21 to 1.16 s.

## 4. Recommendation

Promoted in `de1afdc`, with bytes per row measured over whole-batch
windows. See `promotion/README.md`.

**Smallest correction supported by the measurements: release on
refill.**
- In `stream_merge::merge_streaming_with`, before decoding a cursor's
  next batch, write out the pending output rows and drop the finished
  batch. That is about ten lines.
- This removes the cause instead of reserving for it:
  - held input batches stay at most the current ones plus one, which is
    what the estimate already counts;
  - the representative merge's measured peak falls by 34%;
  - time is unchanged, and the row-group layout is unchanged.
- **Consequences to accept:**
  - smaller, more frequent output writes (here 72 instead of 33);
  - output bytes no longer identical to the current path's. The
    byte-equality references of earlier fixtures would need
    regenerating, as the streaming promotions did;
  - every checkpoint stays measured.
- **Alternative, not preferred:** an accounting-only fix (reserve the
  replacement batch before decoding it, or count two batches per input).
  It would satisfy the rule but keep the extra ~300 MB live, and raise
  reservations or force smaller batches.
- **Before claiming it closes Question A**, rerun this probe and the
  fixture rule check, then the section 10 A/B. Not run here.

## 5. Peak server RSS: not explained by the misses

- In cab-b-1 the worst miss falls inside the peak interval; in cab-b-2 it
  does not.
- In both peak intervals, RSS rose by more than 5 GB within 60 s, while
  the sum of reservations stayed at or below 953 and 715 MB, and the
  largest measured merge allocation at or below 982 MB.
- Median RSS during load was similar in both arms: 1.7 and 2.2 GB in B,
  against 1.7 and 1.4 GB in A. Only the peaks differ.
- Arm B ran more merges (792 and 526, against 462 and 677) but fewer
  trims (222 and 165, against 286 and 360), because a trim follows each
  merging round and B's rounds group merges differently.
- **Allocator retention cannot be separated from live memory with the
  saved data** (R-28 stays open). Release on refill lowers each large
  merge's live peak (here by about 300 MB), but nothing measured shows it
  would remove a 5 GB RSS rise.
- **Next measurement if wanted** (not run): RSS around each trim and the
  allocator's own statistics during a peak interval.
