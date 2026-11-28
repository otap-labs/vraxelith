# Release on refill: promotion check (`de1afdc`)

Production change: `de1afdc`, on `b55ce99`. The streaming merge, used
for logs, spans and metrics, writes out the pending output rows when a
cursor finishes an input batch, then decodes the replacement. The
reservation formula (`memory::merge_decoded_estimate`) and the
benchmark thresholds are unchanged. The published 75k results stand:
Question A **no**, sustained 75k **met**. Not pushed; the server
benchmark was not rerun; the separate RSS peak was not investigated.

## 1. Change beyond the prototype: how bytes per row is measured

- The prototype (`b55ce99`) wrote early output batches as small as
  4 rows.
- Each checkpoint took bytes per row from its own batch, and
  `prepare_merge` stores the largest value as the signal's hint.
- On this capture that would have been **1714** bytes per row instead
  of **446**, raising every later logs reservation about 3.8x. A single
  probe merge could not show it.
- `de1afdc` therefore measures bytes per row over windows of at least
  one output batch's worth of rows, or over the whole output for
  smaller merges.
- Stored hint after the merge (`probe_hint` event): 446 on both paths.

## 2. Regression (`stream_merge::tests::finished_input_batches_are_released_before_their_replacements_load`)

**Setup.**
- 4 inputs, each taking every fourth row of one sorted logs batch:
  120 rows over 10 ns, plus its first 40 rows again.
- 8-row batches, which finish together.
- Every input has an equal-key group across a batch boundary
  (asserted); there are 40 exact duplicates.

**Checked:**
- at most 4 input batches held;
- the full row sequence equal to a stable sort of the inputs;
- the multiset with its duplicates;
- sort order;
- the trace filter.

**Mutation check:** with the old refill path restored (keeping the new
stat), it fails with "held 7 input batches for 4 inputs".

## 3. Saved 14-input logs probe through the production engine arm

**Setup.**
- `merge_probe --arm engine`, which runs `Engine::compact` and the
  budgeted merge, on `capture14`: 14 level-0 logs inputs, 33.4 MB,
  2,119,211 rows.
- Run settings: `--max-record-bytes 33558528 --bytes-per-row-hint 445`,
  default 1.5 GiB budget.

**Binaries** (record-only probe additions, no behavior change):
- **base:** `cc0b92d` + `probe-base-cc0b92d.patch` (the `b55ce99` probe
  patch, toggle unset, plus a `probe_hint` event);
- **new:** `de1afdc`'s storage code + `probe-new.patch` (the same patch
  without its two toggle hunks).
- The `memory.rs` hunk in `probe-new.patch` reflects only a clippy
  rewrite (`checked_div`) made after the probe tree was copied. The two
  forms are equivalent.
- Hashes are in `sha256.txt`.

**Runs:** three alternating fresh-process pairs, identical settings;
`summary.md` comes from `summarize.py`. Each result below was identical
in all three runs of a path, except time and RSS:

| | Base (old path) | New (`de1afdc`) |
|---|---|---|
| Reservation misses (over / over by more than the batch) | 2 / 2, up to 169.1 MB | **0 / 0** |
| Measured peak / reservation peak | 895.3 / 895.3 MB (top-up) | **589.7 / 593.2 MB** (none) |
| Peak live heap | 1,020.1 MB | **715.6 MB** |
| Peak RSS | 881.7-898.8 MB | 689.2-689.7 MB |
| Elapsed | 4.36-4.59 s | 4.30-4.37 s |
| Most input batches held (finished batches, MB) | 24 (337.8) | **14** (35.7) |
| Output batches written (smallest, rows) | 33 (22,059) | 72 (4) |
| Stored logs bytes-per-row hint | 446 | 446 |
| Row groups (rows each) | 33 (64K x 32, 22,059) | 33 (identical) |
| Output file | 2,910,426 B | 2,880,806 B (-1.0%) |
| Length and CRC, rows = inputs, full rows = inputs, sort order, trace filter | pass | pass |

**Contents and order** (`compare_outputs.py`, `compare-pair1.json`):
- The decoded tables are equal row by row, including the order within
  the 30,500 equal-key groups. The probe's reference check agrees: sort
  keys equal row by row, 0 rows moved.
- Schema, key-value metadata, encodings and dictionary use are equal.

**Parquet byte differences:**
- Row groups 0-13 are byte-identical.
- Groups 14-32 differ: 561 of 990 column chunks, and data pages 7,770
  against 7,742.
- From the first finished batch on, output batches no longer line up
  with row groups. The writer assembles each 64K-row group from two
  writes, and pages are cut at write boundaries.
- Each path's output is identical across its three runs
  (`sha256.txt`).

## 4. Checks

- `cargo fmt --all -- --check`: clean.
- `cargo clippy --workspace --all-targets --all-features -D warnings`:
  clean.
- `cargo test --workspace --all-features`: 32 binaries, all pass. That
  includes:
  - the stream-merge suites for logs, metrics (through
    `merge_segment_files`) and spans (split traces, equal keys,
    duplicates, filter, events and links);
  - the out-of-order and CRC corruption tests;
  - the engine, maintenance, crash and admission suites;
  - the query reference and metric-semantics suites over compacted
    output.

## 5. Not established here

- Whether section 10 part 4 now passes in the server. That needs the
  75k A/B, which was not rerun.
- The separate peak-RSS rises, from `../README.md` section 5. R-28
  stays open.
