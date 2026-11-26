# Streaming metrics compaction: correctness on low-duplication data, then a 75k server A/B

Diagnostic only. The production default is unchanged: metrics merge in
memory. Checkpoint: `6408e7d`.

## Build

- **Diagnostic build.** `diag-6408e7d.patch`, a disposable worktree of
  `6408e7d`, whose production code is identical to `fd9eadf`. It adds:
  - the backlog events (`../2026-11-25-compaction-backlog-75k/diag-fd9eadf.patch`);
  - an env toggle in `merge_segment_files`. With
    `VRAXELITH_DIAG_STREAM_METRICS=1`, metrics merges call the existing
    `stream_merge::merge_streaming`, the function logs already use. Spans
    always merge in memory;
  - a `merge_path` event per merge, recording which path ran;
  - the part 1 test (`crates/vraxelith-query/tests/metrics_merge_diag.rs`,
    ignored by default).
- **Same build for both arms.** The storage and query test suites pass
  with the toggle on.

## Part 1: correctness on a low-duplication fixture

**Passed.** Every documented answer holds through actual compacted
segments with both merge paths. On identical inputs, both paths produce
the same rows, values and duplicate counts, the declared order across
batch boundaries, and matching CRCs. Only the order within equal keys
differs. Streaming took 2.8-3.0 s against 3.8-4.5 s, and its peak live
heap was 839 MB against 1,243 MB: a smaller memory gain than on the
duplicated server capture, explained below.

### Fixture (`metrics_merge_diag.rs`)

- **Tenant and partition.** One tenant, one hour partition, ingested
  through `Engine::ingest`, flushed into 11 level-0 segments. There were
  four planned flushes; memtables froze at 64 MB.
- **Size.** 1,065,169 rows and 20.3 MB of Parquet; inputs hold 2,287 to
  130,497 rows. Each input over 64K rows is read in more than one batch.
- **Bulk data (1,065,058 points).**
  - 64 resources with varied `host.name` and `process.pid`.
  - 12 metric names: cumulative and delta monotonic counters with
    occasional resets (integer and double), gauges ending in a
    no-recorded-value marker, and histograms with three bucket layouts,
    `min` and `max`.
  - About 40,000 series, each with five point attributes of four types
    (string, int, double, bool) and 25-35 points over 40 minutes. 10% of
    points land in a random other segment.
  - Duplicates: about 1% of points are re-sent unchanged into another
    segment.
  - Conflicts, metric names 0 and 1 only: about 1% of points get a second
    point with the same sort key `(metric_name, series_id, timestamp)` and
    a different value or buckets, in another segment.
- **Documented fixtures.** Every fixture of
  `docs/design/metrics-semantics.md`, each under its own metric name, with
  one series' points spread over different segments:
  - reset, no start time, delta, doubles, int-to-double;
  - mixed temporalities, gaps;
  - retries in two segments, and a conflicting delta value in a third;
  - arrival order;
  - the three overlapping-writer cases;
  - the gauge with markers, where series `e`'s value and marker share a
    sort key in different segments;
  - histograms with two layouts, bounds change within a run;
  - integer precision, including a 2^53 conflict across segments.

### Reference SQL through compacted outputs

- **Two fresh processes per arm** (`p1/raw/test-*.json`), one with
  `VRAXELITH_DIAG_STREAM_METRICS=1`.
- **Per process.**
  - Capture the level-0 inputs. They are byte-identical in every run:
    `p1/raw/capture-inputs.sha256`.
  - `Engine::compact`: one merge of all 11 inputs.
  - Check that exactly one level-1 metrics segment remains, that it has
    every row, and that memtables are empty, so queries read only the
    compacted file.
  - Check from the events that every metrics merge took the expected path.
  - Run every reference query read from the document.
- **Every documented answer holds in both arms.**
  - Counter increases: 52/20, 12/5, 80, 53.0/20.5, 10 + 15.5, 64/25, 104,
    gaps 52/35 and 8 with one listed gap, retries 64 and 208, order 52/20,
    writers 38 and 9.
  - Conflict and overlap detection:
    - `conflicting values` for the delta conflict and the 2^53 conflict;
    - the run-overlap, decrease-within-run and two delta-overlap reports;
    - nothing for the reset.
  - Gauge latest: 13.
  - Histogram buckets and sums: `10,100` 5, 5, 1 / 336 and `5,50` 0, 3, 1 /
    300; the bounds-change rows; the window with only the change returns
    0.
  - Integer precision: 1, 2^63 exactly, and the 2^53 decrease.
- **Engine outputs.** The compacted segment's CRC is the same in both runs
  of each arm (in memory 1837841846, streaming 3376646597), and equal to
  the corresponding `merge_probe` output below. The SQL ran on exactly the
  files the probe checked.
- **Bulk reference queries** (24 queries, no documented answer; compared
  across 2 arms x 2 runs):

  | Bulk queries | Variation across the four results |
  |---|---|
  | Counter `sum-increase` (2 windows) and `sum-overlaps`, all 4 names | none |
  | Conflict-free names 2 and 3: `gauge-latest`, `histogram-buckets` | none, except `gauge-latest` name 2 |
  | Conflict-free names 2 and 3: `histogram-sum`; `gauge-latest` name 2 | floating-point totals differ by at most 2.1e-16 relative (1-2 ulp) |
  | Conflicted names 0 and 1: `gauge-latest` and the histogram queries | up to 1.7% |

  - The floating-point differences also occur between two runs of the
    same arm on byte-identical files. They come from the query engine's
    summation order, not from the merge.
  - The conflicted answers also vary between runs of the same arm on
    identical files. The document defines these answers as undefined:
    `gauge-latest` orders only by timestamp and marker, and the histogram
    windows only by timestamp, so equal-key values are taken in execution
    order.
  - No defined answer depends on the merge path.

### Same inputs, both merges (`merge_probe`, three alternating fresh-process pairs; `p1/analysis.md`)

| | in memory (production) | streaming (diagnostic) |
|---|---|---|
| Merge | 3.75-4.47 s | 2.78-2.99 s |
| Peak live heap | 1,243 MB | 839 MB |
| Peak RSS | 1,269-1,297 MB | 749-773 MB |
| Rows | 1,065,169 = inputs | 1,065,169 = inputs |
| Full rows and values (multiset) = inputs | yes | yes |
| Exact duplicate rows | 10,571 | 10,571 |
| Equal-key groups / with differing payloads | 15,862 / 5,292 | 15,862 / 5,292 |
| Sorted by `(metric_name, series_id, timestamp)` across batch boundaries | yes | yes |
| Length and CRC | match | match |
| Against in-memory output | - | same sort key at every position; 4,484 rows at other positions within equal-key groups |

- **In-memory peak.** Decoded inputs (603 MB) plus the concatenation, then
  the concatenation plus the sorted copy (640 MB). Decoded data is 30x
  the Parquet size here, against about 550x in the duplicated server
  capture.
- **Why streaming saves less here.** Its buffers scale with inputs x
  batch rows. With 11 inputs of up to 130K rows, the first 64K-row batch
  of each input is most of the data, so it held up to 603 MB of decoded
  input. The saving comes from skipping the concatenated and sorted
  copies.

## Part 2: 75k server A/B (criteria written before any run)

### Setup

- **Identical to the 30-minute backlog runs**
  (`../2026-11-25-compaction-backlog-75k/`):
  - pinned Collector v0.166.0 and `collector-grpc.yaml`;
  - `loadgen` and the mixed gRPC workload at 75,000 records/s;
  - 1800 s load plus 300 s idle;
  - scheduler, glibc allocator defaults, `sync = always`;
  - the same guards: start with 22 GiB available; stop at 16 GiB server
    RSS, 4 GiB Collector RSS or a 6 GiB reserve; disk below 3 GiB stops
    the server; quiet host.
- **One server binary**, `vraxelith-smdiag-6408e7d`, hash in
  `p2/raw/runs.log`. Only the environment differs between arms:
  - `inmem`: metrics merge in memory, the current production path;
  - `stream`: `VRAXELITH_DIAG_STREAM_METRICS=1`.

  Spans stay on the in-memory path in both arms.
- **Order:** `ab-inmem-1`, `ab-stream-1`, `ab-stream-2`, `ab-inmem-2`
  (ABBA), two repeats per arm, fresh data directory each.
- **Retention.** Every attempt is kept, including guard stops. There are
  no reruns: a run that stops early is reported as it ended.

### Measures

- **Peak server RSS.** Also: the largest 20 s RSS rises, and the merges in
  progress during them.
- **RSS rise per metrics merge.** Taken from the generator's 1 s samples:
  the highest RSS from merge start to 2 s after merge end, minus the RSS
  at merge start. A merge still running when the server stopped ends at
  the stop. A merge is isolated when no spans merge of output level 2 or
  more overlaps that interval.
- **Flush wait behind merges, by signal.** For every size- or age-due
  flush during load, the wait from becoming due to flush start is split by
  overlap with the merge in progress. Merges are serialized by the
  manifest lock. Totals are reported in seconds behind metrics, spans and
  logs merges, and outside any merge.
- **Memtable headroom:** the minimum during load, and seconds at 99% or
  more of the 1 GiB hard limit.
- **Rejections and retries:** server memtable-budget rejections, Collector
  export retries, generator retries.
- **Delivery after drain:** per-signal reconciliation, as in the backlog
  runs.
- **Matched windows.** If any run ends early at `t_stop`, every measure is
  also reported over `[load start, min t_stop)` for all four runs, and per
  complete 5-minute window present in every run.

### Question 1: did streaming metrics remove the observed memory spike?

The observed spike: level-3 metrics merges added 5.6-15 GB of RSS
(backlog runs and `../2026-11-25-metrics-merge-offline/`).

- **Removed** if all of the following hold:
  - (a) each `stream` run has at least 2 isolated level-3 metrics merges
    during load;
  - (b) every isolated level-3 metrics merge in the `stream` runs raises
    RSS by at most 1.5 GB;
  - (c) at least one isolated level-3 metrics merge in the `inmem` runs
    raises RSS by at least 4 GB (the control reproduces the spike).
- **Not removed** if (b) fails.
- **Inconclusive** if (a) or (c) fails.

### Question 2: did the full server meet the 75k criteria?

The criteria are the backlog run's C1-C6, unchanged
(`../2026-11-25-compaction-backlog-75k/README.md`).

- **Met** only if both `stream` runs complete the 1800 s load without a
  safety stop and pass:
  - C1 (eligible work drains every window);
  - C2 (eligible work not growing);
  - C4 (memtables never at 80% of the hard limit, 0 rejections);
  - C5 (0 generator and Collector retries, exact reconciliation, 0 query
    mismatches, not generator-limited);
  - C6 (at least 5 large merges).

  C3 (flush-delay growth) is reported, as before.
- **Not met** otherwise. The README names the failing criteria.

The two questions are answered separately. Removing the metrics spike does
not imply that the server meets 75k, and the reverse holds too.

### Results

All four attempts are kept: `p2/raw/`, `p2/analysis.md`, generated by
`p2/analyze.py`.
- `ab-inmem-1` and `ab-stream-2` completed the 1800 s load.
- `ab-stream-1` hit the 16 GiB RSS guard at 1100 s, 37 s into a level-3
  **spans** merge.
- `ab-inmem-2` hit the same guard at 1253 s, during a level-3 spans merge
  overlapping a level-2 logs merge.

The events confirm the paths in every run: metrics `in_memory` or
`streaming` as set, spans `in_memory`, logs `streaming`.

#### Question 1: did streaming metrics remove the observed memory spike? **Yes, by the predeclared criteria.**

| Run | Level-3 metrics merges during load (all isolated): RSS rise, duration |
|---|---|
| ab-inmem-1 | 0.2 MB: +0.9 GB, 0.5 s; 5.0 MB: **+7.2 GB**, 21.1 s; 5.1 MB: **+6.0 GB**, 21.8 s |
| ab-inmem-2 | 1.1 MB: +1.5 GB, 3.5 s; 9.7 MB: **+14.5 GB**, 46.2 s |
| ab-stream-1 | 1.1 MB: +0.9 GB, 2.2 s; 9.2 MB: +0.7 GB, 16.6 s |
| ab-stream-2 | 0.3 MB: -0.2 GB; 5.9 MB: +1.49 GB, 10.6 s; 4.0 MB: +1.45 GB, 6.9 s; 0.4 MB: +1.42 GB, 0.9 s; 7.8 MB: +1.43 GB, 14.6 s |

- **Criteria.**
  - (a) Each stream run had at least 2 isolated level-3 metrics merges.
  - (b) Every one raised RSS by at most 1.5 GB. The largest was 1.49 GB,
    close to the threshold.
  - (c) The control reproduced the spike: +6.0 to +14.5 GB.
- **Rises in the stream runs are mostly background.** A 0.4 MB level-3
  merge also showed +1.4 GB in its 3 s window. The streaming merge itself
  measured 359-839 MB offline.
- **Duration.** Metrics merges of 4-10 MB took 6.9-16.6 s streaming
  against 21-46 s in memory.
- **Lower levels too.** In memory, level-2 metrics merges raised RSS by up
  to 4.8 GB. Streaming, no metrics merge at any level raised it by more
  than 1.7 GB.

#### Question 2: did the full server meet the 75k criteria? **No.**

| Run | Load | C1 | C2 | C3 | C4 headroom | C5 delivery | C6 |
|---|---|---|---|---|---|---|---|
| ab-stream-1 | guard stop at 1100 s (L3 spans merge, +10.4 GB in 20 s) | pass | n/a | n/a | FAIL (at the limit; 136 rejections) | FAIL (guard stop, 27 Collector retries) | pass |
| ab-stream-2 | complete | pass | pass | pass | FAIL (at the limit for 26 s; 156 rejections) | FAIL (36 Collector retries) | pass |
| ab-inmem-1 | complete | pass | pass | pass | FAIL (113 rejections) | FAIL (30 Collector retries) | pass |
| ab-inmem-2 | guard stop at 1253 s (L3 spans merge, +11.1 GB) | pass | n/a | n/a | FAIL (191 rejections) | FAIL (guard stop, 49 Collector retries) | pass |

- **What streaming metrics leaves open:**
  - level-3 spans merges add 7.5-11.1 GB within 20 s in every run. They
    were the largest rises in both stream runs, and they caused the
    stream-run guard stop;
  - flushes still wait behind spans and logs merges, so memtables reach
    the 1 GiB limit at 75k in both arms.
- **Eligible work.** It drained in every window of every run (C1). C2
  holds in both completed runs.

#### Full load and matched window

| Run | Peak server RSS | Flush wait behind merges: metrics / spans / logs / outside, s | Longest wait | Min headroom / s at >= 99% of limit | Rejections |
|---|---|---|---|---|---|
| **Full load** | | | | | |
| ab-inmem-1 (1800 s) | 10.5 GB | 392 / 943 / 860 / 835 | 43.1 s | 0 MB / 15 s | 113 |
| ab-stream-1 (1100 s) | 16.4 GB | 126 / 552 / 342 / 429 | 45.0 s | 1 MB / 23 s | 136 |
| ab-stream-2 (1800 s) | 12.5 GB | 149 / 1,047 / 882 / 866 | 49.7 s | 0 MB / 26 s | 156 |
| ab-inmem-2 (1253 s) | 16.6 GB | 631 / 631 / 353 / 654 | 53.0 s | 0 MB / 30 s | 191 |
| **Matched: first 1100 s** | | | | | |
| ab-inmem-1 | 8.9 GB | 297 / 450 / 146 / 320 | 27.5 s | 139 MB / 0 s | 0 |
| ab-stream-1 | 16.4 GB | 126 / 552 / 342 / 429 | 45.0 s | 1 MB / 23 s | 136 |
| ab-stream-2 | 9.9 GB | 72 / 569 / 164 / 297 | 30.2 s | 61 MB / 0 s | 0 |
| ab-inmem-2 | 15.6 GB | 567 / 595 / 340 / 612 | 53.0 s | 0 MB / 26 s | 161 |

- **Flush wait behind metrics merges.** Over the matched first 1100 s it
  fell from 297 and 567 s (in memory) to 126 and 72 s (streaming). Over
  the complete runs it fell from 392 s to 149 s.
- **Wait behind spans merges** did not change: 450-595 s matched, and
  943-1,047 s over the complete runs. Spans are now the largest share.
- **Peak RSS** did not separate the arms. Spans merges set the peak in
  both, and each arm had one guard stop.
- **Delivery after drain.** Both completed runs reconciled every signal
  exactly: 67.5 M logs, 40.5 M spans, 27.0 M metric points.
  - Generator retries: 0 in every run.
  - Query mismatches: 0, except 2 in `ab-stream-1`. Both returned no
    response when the guard killed the server.
  - Ack to queryable p50: 247-251 ms.
  - The guard-stopped runs could not be reconciled.

### Conclusion and limits

- **Streaming metrics compaction** removed the metrics merge memory spike
  and shortened metrics merges and the flush wait behind them. Correctness
  checks on low-duplication data passed (part 1).
- **The full server still does not meet 75k.** Spans merges (in memory)
  produce the same size of spike and remain the largest source of flush
  waiting.
- **Limits.**
  - Two runs per arm. Thresholds are fixed, but rises close to 1.5 GB in
    `ab-stream-2` include background growth.
  - One guard stop per arm, so the matched window ends at 1100 s.
- **Not done.** The production default was not changed, and spans were
  not tested on the streaming path.
