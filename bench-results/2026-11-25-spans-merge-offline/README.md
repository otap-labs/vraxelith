# Offline level-3 spans merge: production in-memory vs streaming (probe only)

**On a captured level-3 spans merge comparable to the guard-stop events
(4 inputs, 14.5 MB of Parquet, 11.25 M rows):**

| Merge (3 fresh runs each) | Time | Peak live heap | Peak RSS |
|---|---|---|---|
| Production in-memory merge | 44.3-46.4 s | 10.35 GB | 12.70-12.72 GB |
| Streaming merge (probe only) | 18.1-18.2 s | 404 MB | 408-412 MB |

The streaming output is byte-identical to the production output: CRC
465561462, 9,416,625 bytes, the same in all six runs. Every check passed
in every run:
- sort order across batch boundaries;
- rows, values and duplicate counts;
- length and CRC;
- the filter against every input trace id;
- the split-trace lookups, events and links included.

Production behavior, the scheduler and the default are unchanged (`a521bae`).
This README stops at the offline comparison.

## Capture: comparable to, not the same as, the guard-stop event

The guard-stop merges were not retained: each A/B run deletes its data
directory. One comparable merge was captured instead:

- **Script:** `capture.sh capture-75k 75000`.
- **Run:** the same pinned Collector, generator, gRPC workload at 75,000
  records/s, durable settings and guards as the A/B. The server is
  `a521bae` (metrics stream, spans in memory) with the backlog events and
  a capture hook (`capture-a521bae.patch`).
- **Hook:** at the first `spans` merge with output level 3 and at least
  14 MB of input, it copied the inputs and their manifest entries to
  `.tmp/spans/capture/`, then exited before merging.
- **Record:** `raw/capture.json` and `raw/capture-inputs.sha256`. The
  inputs are not committed.

| | Guard-stop event (`ab-stream-1`, streaming-metrics arm) | Other guard stop (`ab-inmem-2`) | Captured merge |
|---|---|---|---|
| Stream, output level, inputs | `bench/spans`, 3, 4 | `bench/spans`, 3, 4 | `bench/spans`, 3, 4 (all level 2) |
| Compressed input | 14.8 MB | 16.7 MB | 14.5 MB |
| When | 1059 s into a 75k load | 1220 s | about 1066 s after server start |
| Earlier level-3 spans merge in the same run | 13.2 MB, 38.6 s | 13.4 MB, 37.9 s | 12.8 MB, 36.5 s |
| In the server | RSS 2.3 -> 16.0 GB, stopped by the guard | 1.3 -> 16.2 GB, stopped | (exited before merging) |
| Rows / distinct trace ids | not recorded by the events | not recorded | 11,249,280 / 3,410 |
| Build | `6408e7d` diagnostic, metrics streaming | same, metrics in memory | `a521bae` + events + hook |

**How the capture differs.**
- It is a different run, hour partition and data directory, with 2-13%
  less compressed input than the two stop events.
- Its build streams metrics by default. This matches the `ab-stream`
  runs; span merging is identical in all three builds.
- Rows and trace ids of the original events are unknown.

**Data shape.**
- The generator replays a pool of pre-built requests. Of the 11,249,280
  rows, 11,222,000 (99.76%) are exact duplicates of another row.
- 3,410 distinct trace ids. Every trace has spans in all 4 inputs.
- There are 27,280 equal-key groups `(trace_id, start_time)` covering
  every row, and none holds rows that differ. So the order of equal-key
  rows is not observable here, and the two outputs are byte-identical.
- Decoded Arrow is 5.2 GB, 360x the Parquet size.

## Method

- **Probe.** `merge_probe` (`crates/vraxelith-bench/src/bin/merge_probe.rs`)
  in fresh processes:
  - glibc defaults, nothing else running, quiet host (load1 < 2);
  - guards: start only with 22 GiB available, stop at 16 GiB RSS or below
    a 6 GiB reserve;
  - three alternating pairs, production first (`run.sh`). Probe sha256
    `e6a13a491d1d07bb`, built at `a521bae` with the span checks below.
- **Arms.**
  - `production`: `merge_segment_files`, which for spans is the in-memory
    merge `Engine::merge` runs.
  - `stream-diag`: `stream_merge::merge_streaming`, called directly with
    `Signal::Traces`. This is the merge logs and metrics use; production
    does not run it for spans.
- **Memory.** A counting allocator measures live heap per phase, and RSS
  is sampled every 100 ms. For the in-memory merge, the filter phase is
  measured separately. For streaming, the merge reports its pending
  trace-id hashes and the hash and filter build times.
- **Checks on every output.**
  - Length and CRC against the returned metadata.
  - Rows, and the multiset of full-row hashes (every column, events and
    links included) against the inputs. This also checks duplicate
    counts.
  - `(trace_id, start_time)` order, with the previous key carried across
    batch boundaries.
  - Equal-key groups.
  - Byte comparison with the first production output.
- **Span checks (new in the probe).**
  - Every distinct input trace id is checked against the written filter.
  - The traces split across the most input files are looked up the way a
    trace query does: filter check, then a scan of the merged segment.
  - Their returned spans are compared with the inputs' spans as full
    rows, and events and links are counted.

## Results (`analysis.md` has every run and phase)

### Time and memory

| | Production in-memory | Streaming (probe) |
|---|---|---|
| Merge | 44.30-46.44 s | 18.06-18.19 s |
| Peak live heap | 10,354 MB | 404 MB |
| Peak RSS | 12,701-12,719 MB | 408-412 MB |

**Production by phase:**

| Phase | Seconds | Live heap start -> end (peak) |
|---|---|---|
| decode | 10.0-10.8 | 0 -> 5,239 MB (5,258) |
| concat | 7.8-8.3 | 5,239 -> 5,078 MB (10,317) |
| sort | 15.3-16.2 | 5,078 -> 10,220 MB (10,265) |
| write | 10.1-10.2 | 10,220 MB (10,284) |
| filter | 0.36-0.39 | 10,220 MB (10,354) |

The peak is reached first when the decoded inputs (5.2 GB) and their
concatenation (5.1 GB) are alive together. Then the concatenation and the
sorted copy (5.1 GB) are both kept until the write finishes.

**Streaming steps.** Decode 4.3 s, interleave 3.1 s, Parquet write 9.6 s,
key conversion and selection 0.8 s, order check 0.05 s. It held:
- at most 214 MB of decoded input batches (4 inputs x 64K rows);
- one output batch of at most 29 MB;
- the 14.5 MB of input files.

### Trace-id hashes and filter construction

| | Production in-memory | Streaming (probe) |
|---|---|---|
| Filter construction | 0.36-0.39 s; live heap rose by 134 MB, from 10,220 to 10,354 MB | hash collection 0.17 s, filter build and write 0.03 s |
| Pending trace-id hashes | - | at most 4,130,040 (33.0 MB, 8 bytes each), just below the 4,194,304 dedup threshold |
| Distinct trace ids / filter size | 3,410 / 4,640 bytes | 3,410 / 4,640 bytes |

The production filter's 134 MB is measured over a 10.2 GB baseline that
also holds the sorted batch. Streaming hash memory is bounded by about
32 MiB (the dedup threshold) plus 8 bytes per distinct trace id, whatever
the row count.

### Correctness (every run, both arms)

| Check | Result |
|---|---|
| Length and CRC match the returned metadata | yes |
| Rows | 11,249,280 = inputs |
| Full rows and values = inputs (multiset; events, links and attributes included) | yes |
| Exact duplicate rows | 11,222,000 |
| Equal-key groups / groups with differing rows | 27,280 / 0 |
| Sorted by `(trace_id, start_time)` within and across batches (172 output batches) | yes |
| Written filter contains every output trace id | yes (11,249,280 checked) |
| Written filter contains every input trace id | yes (11,249,280 ids, 3,410 distinct) |
| Traces split across input files | 3,410 of 3,410, each across 4 files |
| Output against production-1 | byte-identical (CRC 465561462) |

**Split-trace lookups.** The three traces split across the most inputs:
`fff2a1c14a51a116569de52389e23111`, `fff1edddfcef2008a1427ecaa4686b18`
and `ffe98d79cddf30d36fbecddb5d135964`. In every run of both arms, for
each of them:
- the filter reports the trace present;
- the scan returns 3,304 spans, the inputs' spans as full rows;
- they carry 413 events and 413 links, equal to the inputs.

## What this does and does not show

- **Shown.** For this merge, the production spans path's memory is
  dominated by full decode plus two full copies (concat, sort). The
  existing streaming merge bounds it to its batch buffers (25x less heap)
  and is 2.5x faster, with identical output bytes and every trace
  retrievable.
- **Not shown.**
  - **Behavior on low-duplication spans.** Here every equal-key group is
    identical, so a tie-order difference could not appear, and there are
    only 3,410 distinct trace ids. With many distinct trace ids, pending
    hashes reach the 4,194,304-entry threshold (32 MiB) and are
    deduplicated repeatedly, and the filter is larger. A wide span
    fixture would test that, as the metrics part 1 did.
  - The server effect: flush latency, peak RSS and the 75k criteria.
- **Not changed.** The production default (spans merge in memory), the
  scheduler, and the 75k verdict.
