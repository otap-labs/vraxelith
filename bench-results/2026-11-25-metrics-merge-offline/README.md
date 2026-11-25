# Offline level-3 metrics merge: production path vs streaming (diagnostic)

**One representative level-3 metrics merge, replayed offline:**
- Input: 4 inputs, 9.4 MB of Parquet, 10.66 M rows.
- Production in-memory path: peaks at 10.3 GB of live heap and 11.9-12.2
  GB of RSS, and takes 43.0-43.9 s.
- Full decode, concatenation and sort explain essentially all of that
  peak. The decoded inputs (5.2 GB) and their concatenation (5.1 GB) are
  alive together, and then so are the concatenation and the sorted copy
  (5.1 GB).
- The existing streaming k-way merge, called directly for metrics as a
  diagnostic, merges exactly the same files with 359 MB of peak live heap
  and 394-395 MB of RSS, in 17.4-17.5 s.
- Both outputs pass every check: rows and values, duplicate counts, sort
  order across batch boundaries, length and CRC.

No production behavior changed. The 75k verdict in
`../2026-11-25-compaction-backlog-75k/` stands.

## Input: a captured merge comparable to the observed event

The inputs of the observed event (the s75k-2 level-3 metrics merge during
which the server crossed the 16 GiB guard) were not retained: each
backlog run deletes its data directory. So one comparable merge was
captured:

- **Capture run.**
  - Script: `capture.sh capture-75k 75000`.
  - Same pinned Collector, generator, gRPC workload at 75,000 records/s,
    durable settings and guards as the backlog runs.
  - Server: the backlog diagnostic build plus a capture hook,
    `capture-fd9eadf.patch` (the diff from `fd9eadf`, events and hook).
  - Trigger: the first `metrics` merge with output level 3 and at least
    6 MB of input. The hook copied the input segments and their manifest
    entries, then exited before merging. The generator was stopped.
  - This run is not a measurement.
- **Record.** `raw/capture.json` lists the inputs with ids, levels, rows,
  bytes, CRCs, sequence and time ranges. `raw/capture-inputs.sha256` has
  the file hashes. The inputs (9.4 MB) stay in `.tmp/mmerge/capture/` and
  are not committed.

| | Observed event (s75k-2) | Captured merge |
|---|---|---|
| Stream, output level | `bench/metrics`, 3 | `bench/metrics`, 3 |
| Inputs | 4 | 4, all level 2 |
| Compressed input | 10.7 MB | 9.37 MB (12% smaller) |
| Rows | not recorded by the events | 10,662,505 |
| When | 889 s into a 75k load, current-hour partition | 843 s into a 75k run, current-hour partition |
| Schema | metrics schema version 2 (build `fd9eadf`) | the same |
| In the server | RSS 1.1 -> 16.3 GB in 37 s, still running when stopped | - |

- **Row count of the observed event.** The events record bytes, not rows.
  At the captured merge's 1.14 rows per compressed byte, the observed
  event would hold about 12 M rows; this is an estimate.
- **Other main-partition level-3 metrics merges.** In the backlog runs
  these were 4.3-7.8 MB, taking 17.7-33.6 s and adding 5.6-10.2 GB of RSS.

**Data shape.**
- **Duplication:** 10,634,380 of 10,662,505 rows (99.7%) are exact
  duplicates of another row. The generator replays a pool of 64
  pre-built requests.
- **Keys:** there are 25,565 distinct sort keys
  `(metric_name, series_id, timestamp)`. Every row shares its key with
  others, and 2,508 key groups contain rows that differ.
- **Compression:** decoded Arrow is about 550x the Parquet size. Real metrics
  with less duplication would decode to fewer bytes per compressed byte.

## Method

- **Probe.** `merge_probe` (`crates/vraxelith-bench/src/bin/merge_probe.rs`)
  replays the merge in a fresh process:
  - glibc defaults;
  - no ingestion, queries or maintenance running;
  - guards: start only with 22 GiB available, stop at 16 GiB RSS or below
    a 6 GiB reserve;
  - a counting allocator records live heap and its peak per phase, and
    RSS is sampled every 100 ms.
- **Arms.**
  - `production`: `vraxelith_storage::merge_segment_files`, the function
    `Engine::merge` runs. For metrics it is the in-memory path. Phases:
    decode (read, CRC-check and decode every input), concat (then release
    the decoded batches), sort (`segment::sort_batch`), write, filter.
  - `stream-diag` (new, diagnostic):
    `vraxelith_storage::stream_merge::merge_streaming`, called directly
    with `Signal::Metrics`.
    - It is the k-way merge production uses for logs, keyed by
      `Signal::sort_columns()`: for metrics `(metric_name, series_id,
      timestamp)`, ascending, nulls first, the order `sort_batch`
      declares.
    - It checks each input's order within and across its 64K-row batches.
    - Production does not run it for metrics.
- **Runs.** `run.sh`: three alternating pairs, production first, each run
  on a quiet host (load1 < 2). Every output after the first is compared
  with the first production output.
- **Checks on every output (`check_output`, streaming through the file).**
  - Length and CRC.
  - Row count equal to the inputs'.
  - The declared sort order. The previous key is carried across batch
    boundaries, so ordering across batches is checked too.
  - The multiset of 128-bit hashes of full rows (every column) equal to
    the inputs'. This compares rows, values and duplicate multiplicities.
  - Duplicate and equal-key group counts.
- **Build.** The probe was built from the working tree at `9752aa9` plus
  the `stream-diag` arm, as committed with these results. The JSON files
  record `9752aa9`. Probe sha256 `7c572a235c4bb6e0`.

## Results

`analysis.md` has every run, phase and check.

### Memory

| Arm (3 runs) | Peak live heap | Peak RSS |
|---|---|---|
| production (in-memory) | 10,318 MB | 11,919-12,221 MB |
| stream-diag | 359 MB | 394-395 MB |

Production by phase (identical across runs within 1%):

| Phase | Seconds | Arrow produced | Live heap start -> end (peak) | RSS at end |
|---|---|---|---|---|
| decode | 10.1-10.6 | 5,190 MB | 0 -> 5,192 MB (5,217) | 4.8 GB |
| concat | 8.2-8.3 | 5,126 MB | 5,192 -> 5,126 MB (10,318) | 8.4 GB |
| sort | 14.7-15.1 | 5,104 MB | 5,126 -> 10,230 MB (10,272) | 11.9-12.2 GB |
| write | 9.2-9.4 | - | 10,230 -> 10,230 MB (10,294) | 11.9-12.2 GB |

- **Peak.** The 10.3 GB peak is reached twice:
  - at the end of concat: decoded batches plus the concatenated copy;
  - during sort and write: the concatenated batch plus the sorted copy,
    both kept until the write finishes.

  The input files are 9.4 MB, so decoding, concatenating and sorting full
  inputs explain essentially all of the peak.
- **Streaming.** It held at most 240 MB of decoded input batches (4
  inputs x up to 64K rows), one output batch of at most 32 MB, the 9.4 MB
  of input files, and under 0.1 MB of unflushed writer state.

### Time

| Arm (3 runs) | Merge |
|---|---|
| production | 43.01-43.86 s |
| stream-diag | 17.37-17.54 s |

- **Production:** decode 10.1-10.6 s, concat 8.2 s, sort 14.7-15.1 s,
  write 9.2-9.4 s.
- **Streaming:** decode 4.5-4.8 s, interleave 3.4 s, Parquet write
  8.5 s, key conversion and selection 0.8 s, order check 0.04 s.
- **Saving:** the concatenation and the full sort are gone, and decoding
  took about half as long. Why decoding is faster was not investigated.

### Output equivalence

| Check | production (3 runs) | stream-diag (3 runs) |
|---|---|---|
| Length and CRC match the returned metadata | yes | yes |
| Rows | 10,662,505 = inputs | 10,662,505 = inputs |
| Sorted by `(metric_name, series_id, timestamp)`, across batch boundaries | yes | yes |
| Full rows and values = inputs (multiset, duplicates counted) | yes | yes |
| Exact duplicate rows | 10,634,380 | 10,634,380 |
| Equal-key groups / groups with differing rows | 25,565 / 2,508 | 25,565 / 2,508 |
| Output | byte-identical across runs (CRC 1602505462) | byte-identical across runs (CRC 2229723420) |
| Against production-1 | identical | not byte-identical. Sort keys are equal at every row position; 837,744 rows sit at different positions, all within equal-key groups |

- **Order within equal keys.** Streaming keeps input order (stable).
  Production uses `lexsort_to_indices`, whose order within equal keys is
  unspecified.
- **Sizes.** The two Parquet files differ by 554 bytes: 8,302,331 vs
  8,301,777.
- **Trace ids.** Metrics have no trace-id column, so no trace filter is
  written by either arm.

## What this does and does not show

- **Shown:** for this merge, the production metrics path's memory is
  dominated by full decode plus two full copies (concat, sort), about 550x the
  compressed input. The existing streaming merge bounds it to its batch
  buffers and is 2.5x faster, with equivalent output.
- **Not shown:**
  - Behavior on low-duplication metrics. The logs wide fixture
    (`../2026-11-23-logs-stream-merge/`) is the closest earlier evidence
    for streaming on non-duplicated data.
  - Spans.
  - Whether a faster, smaller merge changes the 75k flush-latency result
    in the server.
- **Not changed:** production behavior. No server ramp was rerun.
