# Promotion: span compaction streams by default

Change: `merge_segment_files` now merges every signal with
`stream_merge::merge_streaming`, the implementation measured in
`fd11478`. Spans were the last signal on the in-memory merge.
`merge_segment_files_in_memory` stays public for benchmarks and tests as
the reference. Scheduling, durability and manifest publication are
unchanged. No diagnostic switch or instrumentation is in production.

## Decisions, as recorded

- **Span streaming is the default.**
- **The predeclared 2.0 GB server-RSS criterion for large span merges
  failed** in the A/B (`../p2/`). One streaming merge (15.7 MB of input)
  raised RSS by 2.3 GB; in memory they rose 5.1-14.7 GB. The Question 1
  verdict stays "waits reduced, spike not".
- **Sustained 75k was not met** (Question 2). Memtables reach the limit
  in every run, with rejections and Collector retries.
- **R-28 and R-36 stay open.**

## Production route on the saved fixtures (`run.sh`, `raw/`)

`merge_probe --arm production` calls `merge_segment_files`. It ran three
times per fixture, each in a fresh process with guards and on a quiet
host. Every output was compared with the in-memory output (`--reference`).
Probe sha256 `5874126f8ee7b5f3`.

| Fixture | Path taken | Output CRC32C (all 3 runs) | Same as the earlier `stream-diag` output | Merge | Peak live heap / RSS |
|---|---|---|---|---|---|
| Level-3 spans capture at 75k (`../../2026-11-25-spans-merge-offline/`), 11,249,280 rows | `stream_merge` | 465561462 | yes; also byte-identical to the in-memory output (every equal-key group is identical) | 18.0-18.1 s (in memory: 44.3-46.4 s) | 404 MB / 412-414 MB (in memory: 10.35 GB / 12.7 GB) |
| Low-duplication spans fixture (`../p1/`), 2,400,360 rows | `stream_merge` | 1836873207 | yes | 18.6-19.5 s (in memory: 26.6-27.0 s) | 1,058 MB / 1,074-1,075 MB (in memory: 3,653 MB / 3.84 GB) |

Every run passed every check:
- length and CRC;
- rows, and full rows and values equal to the inputs, with 11,222,000 and
  34,432 duplicates kept;
- `(trace_id, start_time)` order across batches;
- sort keys equal to the in-memory output at every position;
- every input trace id present in the written filter;
- the trace lookups (3 and 8) return exactly the inputs' spans, events
  and links.

## Tests through the production entry point

- **Split traces, equal keys and duplicates.**
  `stream_merge::tests::spans_split_traces_equal_keys_and_duplicates_through_merge_segment_files`
  - Six traces, each split across three inputs. The second input holds,
    for every span, one with the same `(trace_id, start_time)` but a
    different span id, attributes, an added event and an added link. Exact
    duplicates repeat within and across inputs.
  - Through `merge_segment_files`, the merge reports the streaming phase.
  - Every row and duplicate is kept, sorted, with ties in input order.
  - The written filter contains every input trace id.
  - Looking each trace up (filter, then scan) returns exactly its input
    rows, events and links.
  - The same holds with 3-row batches, which split tie groups.
- **Out of order at a batch boundary.**
  `engine.rs::compaction_refuses_a_spans_input_out_of_sort_order_at_a_batch_boundary`
  extends the shared regression used for logs and metrics.
  - A 70,000-span segment with a valid CRC is out of order at row 65,536.
  - `compact()` fails with corruption naming the input. The `MANIFEST`
    bytes are unchanged, and no output is published.
  - The three inputs stay live and readable (reference model), and the
    engine stays writable.
  - Reopening removes the abandoned temporary file.
- **Discrimination.** With spans routed back to the in-memory merge, both
  span tests fail, and both pass with the change.

## Checks

- `cargo fmt --all -- --check`: clean.
- `cargo clippy --workspace --all-targets --all-features -- -D warnings`:
  clean.
- `cargo test --workspace --all-features`: every test binary passed, 0
  failed. That includes:
  - the storage crash and recovery suite with failpoints (29);
  - `engine.rs` (14, including the logs, metrics and spans
    batch-boundary regressions);
  - the storage unit tests (14);
  - `maintenance.rs` (10);
  - `metrics_semantics.rs` (11).

## Not changed

- The scheduler (flush priority, the compaction round and its lock).
- Durability and the WAL.
- No new rate ramp or 75k campaign was run.
