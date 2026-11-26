# Promotion: metrics compaction streams by default

Change: `merge_segment_files` routes metrics through
`stream_merge::merge_streaming`, the implementation logs already use and
the one exercised by the A/B in `9d9a8ae`. Spans keep
`merge_segment_files_in_memory`. No diagnostic switch or instrumentation
is in production.

## Production route on the saved fixtures (`run.sh`, `raw/`)

`merge_probe --arm production` calls `merge_segment_files`. It ran three
times per fixture, each in a fresh process with guards and on a quiet
host. Every output was compared with the previous in-memory production
output (`--reference`). Probe sha256 `675dea6d632a2bc2`.

| Fixture | Path taken | Output CRC32C (all 3 runs) | Same as the earlier `stream-diag` output | Merge | Peak live heap / RSS |
|---|---|---|---|---|---|
| Level-3 capture at 75k (`../../2026-11-25-metrics-merge-offline/`), 10,662,505 rows | `stream_merge` | 2229723420 | yes (byte-identical) | 16.5-16.7 s (in memory: 43.0-43.9 s) | 359 MB / 396 MB (in memory: 10.3 GB / 11.9-12.2 GB) |
| Low-duplication fixture (`../p1/`), 1,065,169 rows | `stream_merge` | 3376646597 | yes (byte-identical) | 2.9-3.0 s (in memory: 3.8-4.5 s) | 839 MB / 763-770 MB (in memory: 1,243 MB / 1.3 GB) |

Every run passed every check:
- length and CRC;
- rows equal to the inputs;
- full rows and values equal to the inputs (multiset), so duplicates are
  kept: 10,634,380 and 10,571;
- the declared `(metric_name, series_id, timestamp)` order across batch
  boundaries;
- sort keys equal to the old in-memory output at every row position. Only
  the order within equal keys differs: 837,744 and 4,484 rows.

## Tests through the production entry point

- **Equal keys and duplicates.**
  `stream_merge::tests::metrics_equal_keys_and_duplicates_keep_every_row_through_merge_segment_files`
  - Inputs: metrics with the same sort key and different gauge values and
    histogram buckets in different inputs, plus exact duplicates within
    and across inputs.
  - Through `merge_segment_files`, the merge reports the streaming phase.
  - Every row and duplicate is kept, and ties keep input order. The same
    holds with 7-row batches, which split tie groups.
- **Out of order at a batch boundary.**
  `engine.rs::compaction_refuses_a_metrics_input_out_of_sort_order_at_a_batch_boundary`
  is the logs regression, generalized to both signals.
  - A 70,000-row metrics segment with a valid CRC is out of order at row
    65,536.
  - `compact()` fails with corruption naming the input. The `MANIFEST`
    bytes are unchanged, and no output is published.
  - The three inputs stay live and readable (reference model), and the
    engine stays writable.
  - Reopening removes the abandoned temporary file.
- **Discrimination.** With metrics routed back to the in-memory merge,
  both metrics tests fail, and both pass with the change.
- **Reference SQL through compacted output.**
  `metrics_semantics.rs::documented_answers_hold_after_compaction`
  - Every documented fixture goes into one tenant under its own metric
    name, spread over four flushed segments of one partition. The
    conflicting values, retried copies, the reset and the overlapping
    writers sit in different inputs.
  - Then `compact()`, then checks that one level-1 segment with every row
    remains and that memtables are empty.
  - Every documented answer holds: conflict detection, counter resets,
    histogram aggregation, gauge staleness and integer precision.

## Workspace checks

- `cargo fmt --all -- --check`: clean.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`:
  clean.
- `cargo test --workspace --all-features`: every test binary passed, 0
  failed. That includes the storage crash and recovery suite with
  failpoints (29), `engine.rs` (13), `maintenance.rs` (10),
  `metrics_semantics.rs` (11) and the storage unit tests (13).

## Not changed

- Span compaction.
- The 75k verdict: not met.
- R-28 and R-36 stay open.

No second 75k campaign was run. The four-run A/B in `../p2/` answers the
policy question.
