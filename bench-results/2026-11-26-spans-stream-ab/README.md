# Streaming spans compaction: low-duplication correctness, then a 75k server A/B

Diagnostic only. The production default is unchanged at `a204fec`: logs
and metrics stream, spans merge in memory. The scheduler is unchanged.

## Part 1: low-duplication span fixture, offline (`p1/`)

**Passed.** On identical inputs, both span merge paths keep:
- the same rows, values and duplicate counts;
- the declared `(trace_id, start_time)` order within and across batches;
- valid length and CRC;
- every input trace id in the filter, with zero false negatives;
- the exact spans, events and links of the selected split traces.

Only the order inside equal-key groups differs.

| Merge (3 fresh runs each) | Time | Peak live heap (whole merge, filter included) | Peak RSS |
|---|---|---|---|
| Production in-memory | 26.6-27.0 s | 3,653 MB | 3,830-3,841 MB |
| Streaming (probe only) | 18.3-18.9 s | 1,058 MB | 1,073 MB |

### Fixture (`merge_fixture --signal spans --inputs 4 --rows-per-input 600000 --long-traces 300 --seed 7`)

- **Generation.** Spans are built as OTLP, converted with the production
  converter, sorted by the span sort key and written with the segment
  writer, like flushed level-0 segments.
- **Size.** 4 inputs, 2,400,360 spans and 418.5 MB of Parquet. Decoded
  Arrow is 2.0 GB, 4.8x the Parquet size, against 360x for the duplicated
  server capture.
- **Traces.** 701,251 distinct trace ids:
  - mostly short traces of 1-4 spans, plus up to 300 long traces of
    500-3,000 spans;
  - each span goes to a random input, so 480,038 traces are split across
    inputs.
- **Span contents.** Random name, kind, duration and status; 6 attributes
  of four types; 0-3 events with attributes; 0-2 links with attributes.
- **Exact duplicates.** 22,885 spans are copied into another input and
  11,547 into the same input. The output has 34,432 duplicate rows.
- **Equal keys with different payloads.** 68,851 spans got a sibling with
  the same `(trace_id, start_time)` but a different span id, attributes,
  events and links, in another input. The output has 68,886 equal-key
  groups with differing rows.
- **Groups across batch boundaries.** At each of the 36 input batch
  boundaries (64K rows, 9 per input), 10 spans share the key of the row 5
  before the boundary, so an equal-key group straddles every one. In the
  output, 3 equal-key groups cross 64K-row output batches.

### Results (`p1/analysis.md`; probe sha256 `8f4678c76490b21d`, three alternating fresh-process pairs, guards as before)

| Check (every run, both arms) | Result |
|---|---|
| Length and CRC match the returned metadata | yes |
| Rows | 2,400,360 = inputs |
| Full rows and values = inputs (multiset; events, links and attributes included) | yes |
| Exact duplicate rows | 34,432 |
| Equal-key groups / with differing rows / across output batches | 103,316 / 68,886 / 3 |
| Sorted by `(trace_id, start_time)` within and across batches | yes |
| Filter contains every input trace id (zero false negatives) | yes: 2,400,360 ids, 701,251 distinct |
| Filter contains every output trace id | yes |
| Output | Each arm is byte-identical across its runs. Against production, streaming keeps the same sort key at every position; 49,106 rows sit elsewhere within equal-key groups |

**Lookups.** Each lookup runs the filter, then scans the merged file, and
compares full rows. In every run of both arms, the returned spans equal
the inputs' spans exactly, events and links included:

| Trace | Why chosen | Input files | Spans | Events | Links |
|---|---|---|---|---|---|
| 8acbf848... | longest trace | 4 | 3,139 | 4,862 | 3,105 |
| 663d70b8..., f848baf8... | most split, most spans | 4 | 3,136; 3,134 | 4,681; 4,764 | 3,133; 3,116 |
| 1a6d191a... | equal-key group across a batch boundary of input 0 | 4 | 1,198 | 1,832 | 1,192 |
| 1a8bb8fc... | equal-key group across a batch boundary of input 1 | 1 | 11 | 19 | 12 |
| 27e5af3d... | equal-key pair with differing payloads across inputs | 3 | 6 | 9 | 11 |
| 0ad32b09... | 2-span trace split across 2 inputs | 2 | 2 | 3 | 2 |

**Time and memory, production by phase.**

| Phase | Seconds | Live heap peak |
|---|---|---|
| decode | 5.2-5.9 | 2,150 MB |
| concat | 2.4 | 3,646 MB |
| sort | 4.3-4.4 | 3,594 MB |
| write | 14.0-14.3 | 3,653 MB |
| filter | 0.12-0.13 | +51 MB, from 3,585 to 3,636 MB |

**Streaming.**
- **It held:**
  - the 418.5 MB of input files (read whole for the CRC check);
  - up to 382 MB of decoded batches;
  - one output batch of up to 43 MB;
  - 10 MB of writer state;
  - 2,400,360 pending trace-id hashes (19.2 MB). This is below the
    4,194,304 dedup threshold, so no dedup ran during the merge.
- **Filter.** Build and write took 0.08 s, for a 794,656-byte filter in
  both arms.
- **Time.** Parquet writing dominates both paths (12-14 s).

**First pass.** It ran with the previous probe build (`e6a13a491d1d07bb`),
which lacked the designated lookups and the output-boundary count. It is
kept in `p1/raw/first-pass-previous-probe/` and gives the same time,
memory and base checks.

## Part 2: 75k server A/B, span compaction only (criteria written before any run)

### Setup

- **Identical to the metrics A/B and the 30-minute backlog runs:**
  - pinned Collector v0.166.0 and `collector-grpc.yaml`;
  - `loadgen` and the mixed gRPC workload at 75,000 records/s;
  - 1800 s load plus 300 s idle;
  - scheduler, glibc allocator defaults, `sync = always`;
  - the same guards: start with 22 GiB available; stop at 16 GiB server
    RSS, 4 GiB Collector RSS or a 6 GiB reserve; disk below 3 GiB stops
    the server; quiet host.
- **One binary**, `vraxelith-ssdiag-a204fec`, built from
  `diag-a204fec.patch`: the backlog events, a per-merge `merge_path`
  event, and the toggle. Its hash is in `p2/raw/runs.log`. The storage
  and query test suites pass with the toggle on.
- **Logs and metrics** stream in both arms (production). Only the
  environment differs:
  - `inmem`: spans merge in memory (current production);
  - `stream`: `VRAXELITH_DIAG_STREAM_SPANS=1`.
- **Order:** `sab-inmem-1`, `sab-stream-1`, `sab-stream-2`,
  `sab-inmem-2` (ABBA), two repeats per arm, fresh data directory each.
- **Retention.** Every attempt is kept, including guard stops. There are
  no reruns.

### Measures

- **Per spans merge:** duration and RSS rise, from the 1 s samples: the
  highest RSS from merge start to 2 s after merge end, minus the RSS at
  merge start. A merge running at a stop ends at the stop.
- **Flush wait behind merges, by signal.** For every size- or age-due
  flush during load, the time from becoming due to flush start is split
  by the merge in progress: spans, metrics, logs, or outside any merge.
- **Memtable headroom:** the minimum, and seconds at 99% or more of the
  1 GiB limit.
- **Rejections and retries:** memtable-budget rejections, Collector
  export retries, generator retries.
- **Delivery after drain:** per-signal reconciliation.
- **Peak server RSS**, and the largest 20 s rises with the merges in
  progress.
- **Matched windows.** If any run ends early at `t_stop`, every measure is
  also reported over `[load start, min t_stop)` for all four runs.

### Question 1: did streaming reduce the span-merge spike and the associated flush waits?

Large span merge: output level 3 and at least 5 MB of input. Two parts,
each reported.

- **Spike reduced** if all of the following hold:
  - (a) each `stream` run has at least 2 large span merges during load;
  - (b) every large span merge in the `stream` runs raises RSS by at most
    2.0 GB;
  - (c) at least one large span merge in the `inmem` runs raises RSS by
    at least 4 GB.

  Inconclusive if (a) or (c) fails.
- **Waits reduced** if, over the matched window, the flush wait behind
  spans merges in each `stream` run is below 50% of the lower of the two
  `inmem` runs.
- **Answer:**
  - "reduced" if both parts hold;
  - "spike reduced, waits not" or "waits reduced, spike not" if one does;
  - otherwise "not reduced" (or inconclusive).

  Median large-span-merge duration per arm is reported alongside.

### Question 2: did the server meet the sustained 75k criteria?

The criteria are the backlog C1-C6, unchanged
(`../2026-11-25-compaction-backlog-75k/README.md`).

- **Met** only if both `stream` runs complete the 1800 s load without a
  safety stop and pass:
  - C1 (eligible work drains every window);
  - C2 (eligible work not growing);
  - C4 (memtables never at 80% of the hard limit, 0 rejections);
  - C5 (0 generator and Collector retries, exact reconciliation, 0 query
    mismatches, not generator-limited);
  - C6 (at least 5 large merges).

  C3 is reported.
- **Not met** otherwise, naming the failing criteria.

The two questions are answered separately.

### Results

All four attempts are kept: `p2/raw/`, `p2/analysis.md`, generated by
`p2/analyze.py`.
- Three runs completed load and drain.
- `sab-inmem-2` completed its 1800 s load, then hit the 16 GiB RSS guard
  at 1849 s, during the drain. Its delivery could not be reconciled.
- Every run therefore has a full 1800 s load, so the matched window is
  the whole load.

The `merge_path` events confirm the paths in every run: logs and metrics
`streaming`; spans `in_memory` or `streaming` as set.

#### Question 1: did streaming reduce the span-merge spike and the associated flush waits? **By the predeclared rule: waits reduced, spike not.**

| Run | Large span merges (L3, >= 5 MB): input, duration, RSS rise | Median duration |
|---|---|---|
| sab-inmem-1 | 8.3 MB 21.4 s +7.0 GB; 6.6 MB 17.7 s +5.1; 8.6 MB 22.8 s +6.8; 7.0 MB 19.6 s +6.8; 9.6 MB 28.1 s +8.8 | 21.4 s |
| sab-inmem-2 | 13.4 MB 39.1 s **+11.1 GB**; 15.3 MB 52.1 s **+14.7 GB** | 45.6 s |
| sab-stream-1 | 13.4 MB 15.2 s +1.7 GB; 13.8 MB 16.4 s +1.9; 15.7 MB 20.6 s **+2.3** | 16.4 s |
| sab-stream-2 | 11.5 MB 13.0 s -0.2 GB; 11.7 MB 13.8 s +1.0; 13.1 MB 16.7 s +1.7 | 13.8 s |

- **Spike: not reduced by the predeclared bound.**
  - (a) Each stream run had at least 2 large span merges.
  - (c) The control reproduced the spike: +5.1 to +14.7 GB.
  - (b) Fails: one stream merge, the 15.7 MB merge in `sab-stream-1`,
    raised RSS by 2.3 GB, above the 2.0 GB bound.
  - Measured, the rise fell from 5.1-14.7 GB to -0.2 to +2.3 GB on
    similar or larger inputs. Median durations were 13.8-16.4 s on
    11.5-15.7 MB inputs, against 21.4 s (6.6-9.6 MB) and 45.6 s
    (13.4-15.3 MB) in memory.
    In the stream runs, logs merges also raised RSS by up to 2.6 GB, so
    part of each rise is background.
- **Waits: reduced.** Over the matched window (the full load), the flush
  wait behind spans merges was 354 and 258 s, against 787 and 1,392 s.
  Both are below 50% of the lower in-memory run.

#### Question 2: did the server meet the sustained 75k criteria? **No.**

| Run | Load | C1 | C2 | C3 | C4 headroom | C5 delivery | C6 |
|---|---|---|---|---|---|---|---|
| sab-stream-1 | complete | pass | pass | pass | FAIL (at the limit 36 s; 173 rejections) | FAIL (59 Collector retries) | pass |
| sab-stream-2 | complete | pass | pass | pass | FAIL (at the limit 14 s; 92 rejections) | FAIL (20 Collector retries) | pass |
| sab-inmem-1 | complete | pass | pass | pass | FAIL (52 rejections) | FAIL (10 Collector retries) | pass |
| sab-inmem-2 | complete; guard stop at 1849 s, in the drain | pass | pass | pass | FAIL (396 rejections) | FAIL (guard stop, 129 Collector retries) | pass |

#### Flush waits, memory, delivery (full load = matched window)

| Run | Peak server RSS | Flush wait behind merges: metrics / spans / logs / outside, s | Longest wait | Min headroom / s at >= 99% of limit | Rejections | Collector peak RSS |
|---|---|---|---|---|---|---|
| sab-inmem-1 | 10.4 GB | 89 / 787 / 753 / 681 | 38.4 s | 1 MB / 5 s | 52 | 0.6 GB |
| sab-inmem-2 | 16.2 GB (guard) | 187 / 1,392 / 1,398 / 1,301 | 80.4 s | 0 MB / 79 s | 396 | 3.0 GB |
| sab-stream-1 | 7.6 GB | 213 / 354 / 1,208 / 745 | 69.2 s | 0 MB / 36 s | 173 | 2.3 GB |
| sab-stream-2 | 5.3 GB | 163 / 258 / 854 / 464 | 47.9 s | 0 MB / 14 s | 92 | 1.0 GB |

- **Peak RSS** fell from 10.4 and 16.2 GB to 7.6 and 5.3 GB. In the stream
  runs, the largest 20 s rises were level-3 and level-4 **logs** merges
  (+2.4 to +3.2 GB), not span merges.
- **Total flush wait** was 2,520 and 1,739 s streaming, against 2,310 and
  4,278 s in memory.
  - Waits behind logs merges are now the largest share in both stream
    runs (1,208 and 854 s).
  - The longest single wait (69.2 s in `sab-stream-1`) fell in window w5.
    Memtables reached the limit there in every run.
- **The arms vary widely run to run.** `sab-inmem-2` was much worse than
  `sab-inmem-1`.
- **Delivery after drain.** The three completed runs reconciled every
  signal exactly: 67.5 M logs, 40.5 M spans, 27.0 M metric points.
  - Generator retries: 0 in every run.
  - Query mismatches: 0 in every run.
  - Ack to queryable p50: 241-253 ms.
  - `sab-inmem-2`'s p99 reached 3.4 s before its stop.

### Conclusion and limits

- **Streaming span merges cut the RSS rise of large span merges** from
  5.1-14.7 GB to at most 2.3 GB in the server (offline: 3.5x less heap).
  They shortened those merges and cut the flush wait behind span merges to
  less than half. One merge
  still exceeded the predeclared 2.0 GB bound, so the spike verdict is
  "not reduced" as written.
- **The server still does not meet 75k.** Memtables reach the 1 GiB limit
  in every run, with rejections and Collector retries. With span merges
  streamed, logs merges become the largest source of flush waiting and of
  RSS rises.
- **Limits.**
  - Two runs per arm, with wide run-to-run variation.
  - RSS rises are process-level and include background growth.
- **Not changed.** The production default (spans merge in memory) and the
  scheduler.
