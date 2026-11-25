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

PART2_RESULTS
