# Isolated compaction merge (PLAN step 12, 2026-11-22)

One expensive compaction from the sustained mixed-load workload
(`bench-results/2026-11-21-sustained/`), reproduced with ingestion, queries
and maintenance stopped, to find which allocation dominates and how to
bound it. No production code was changed.

## Method

1. **Capture (diagnostic build, not measured).** The sustained harness ran
   its usual schedule (25k then 50k records/s, 240 s each, then 100k) with
   [`capture.patch`](capture.patch) applied to `6acf6ef` (the engine events
   of the sustained study plus a hook in `Engine::merge`). When the engine
   was about to start the first merge with at least 14 MB of input, the hook
   copied the input segments and their manifest entries and exited before
   merging. As in the instrumented sustained run, this phase used
   `MALLOC_ARENA_MAX=2`, because with glibc defaults RSS reaches the 16 GiB
   safety ceiling before the 100k step. Captured about 510 s into the run,
   early in the 100k step: [`raw/capture.json`](raw/capture.json).
2. **Measure.** `merge_probe` (`crates/vraxelith-bench/src/bin/merge_probe.rs`)
   replays that merge in a fresh process with glibc defaults, nothing else
   running, and the engine's merge steps in the engine's order with the same
   values alive (`Engine::merge` keeps the decoded batches and the
   concatenated batch until its blocking task returns):
   decode (`read_parquet_verified` per input), `concat`, `sort_batch`,
   `write_parquet`, `build_trace_filter` and its file. A counting allocator
   over the system allocator records live heap and its peak per phase.
   Arrow bytes are `get_array_memory_size`. Memory guards as in the
   sustained runs: start only with 22 GiB available, stop at 16 GiB RSS or
   below a 6 GiB host or cgroup reserve. Three runs.

WAL, allocator and scheduler settings were not changed for the measurement
(the probe does not use the WAL or the scheduler; the allocator is glibc
defaults).

```bash
# Capture (diagnostic build: 6acf6ef + capture.patch, built from .tmp/sustained/wt-events)
MALLOC_ARENA_MAX=2 VRX_CAPTURE_MERGE_BYTES=14000000 VRX_CAPTURE_DIR=.tmp/compaction/capture \
  .tmp/sustained/bin/sustained-6acf6ef-capture --dir .tmp/compaction/db \
  --out .tmp/compaction/build.json --rates 25000,50000,100000,150000 \
  --step-seconds 240 --drain-seconds 0 --stop-after-failures 1 \
  --rss-limit-gib 16 --reserve-gib 6
# Measure (glibc defaults), three times, each a fresh process
cargo build --release -p vraxelith-bench --bin merge_probe
target/release/merge_probe --capture .tmp/compaction/capture \
  --scratch .tmp/compaction/scratch-N --out bench-results/2026-11-22-compaction/raw/probe-N.json
```

The probe was built from the working tree at `495edac` with
`merge_probe.rs` as committed with these results, so the JSON files record
`495edac`.

The captured input segments (14.7 MB of Parquet) stay in
`.tmp/compaction/capture/` and are not committed; `raw/capture.json` holds
their manifest entries and checksums. Logs: `raw/*.log`, `raw/runs.log`.

## Captured merge

Logs stream, one hour partition, four level-2 segments merging into level 3:

| Input | Rows | File bytes |
|---|---|---|
| 71 | 2,425,200 | 3,099,787 |
| 154 | 2,442,840 | 5,081,537 |
| 242 | 2,447,894 | 3,139,474 |
| 328 | 1,804,612 | 3,343,399 |
| **Total** | **9,120,546** | **14,664,197** (1.6 bytes per row) |

Output: 9,120,546 rows, 8,541,887 bytes.

## Results (three runs, glibc defaults)

| Phase | Seconds | Arrow bytes produced | Live heap at end | Peak live heap |
|---|---|---|---|---|
| Decode (read, CRC, Parquet to Arrow) | 6.8-7.5 | 4,696 MB (515 bytes per row) | 4,697 MB | 4,712 MB |
| Concat | 6.6-6.7 | 4,075 MB | 8,772 MB | 8,772 MB |
| Sort | 12.2-12.3 | 4,145 MB | 12,917 MB | 12,953 MB |
| Parquet write | 11.0-11.4 | (8.5 MB file) | 12,917 MB | 12,965 MB |
| Trace filter | 0.2 | - | 12,917 MB | 12,985 MB |
| **Merge** | **37.0-37.5** | | | **12,985 MB** (RSS 11.4 GB) |

- **Decoded size, not file size, drives memory:** 14.7 MB of Parquet
  decodes to 4.7 GB of Arrow, 320 times larger. Compaction's input cap
  (`max_input_bytes`, 512 MiB) limits compressed bytes, so it does not
  bound this.
- **The peak is three full copies alive at once:** decoded batches
  (4.7 GB), the concatenated batch (4.1 GB) and the sorted batch (4.1 GB).
  Writing the Parquet file adds under 50 MB.
- **Time** is spread over all four phases, about 4 us per row in total.

## Comparison with the mixed-load timeline

The sustained run with engine events (`events-arena2`) had a logs merge of
14.9 MB input (similar size; not the same files) from 530.4 s to 598.8 s:

| | Mixed load (`events-arena2`) | Isolated (`merge_probe`) |
|---|---|---|
| Elapsed | 68.4 s | 37.0-37.5 s |
| Live heap increase | 2.3 -> 14.4 GB (+12.1 GB) | 0 -> 13.0 GB peak |
| Shape | Rose for about 40 s, flat for about 28 s, dropped to 2.0 GB at the end | Rose through decode, concat and sort (25.6 s), flat through the write (11 s) |

The merge's three copies account for the live-heap jump in the mixed run.
Under load it took 1.8 times as long (CPU spent on rejected retries, other
flush and query work, and `MALLOC_ARENA_MAX=2` there); because the round holds
the manifest lock, that whole time also blocks flushes (R-36).

## Recommendation

**Next change: release the decoded batches right after concatenation,
before sorting.** In `Engine::merge` the decoded batches stay alive until
the merge's blocking task returns, although nothing reads them after
`concat`. Dropping them removes one of the three copies measured above
without changing which segments are compacted. On this capture the
expected peak falls from 13.0 GB to about the concat peak (8.8 GB: decoded
plus concatenated), with sorting then holding the concatenated and sorted
copies (about 8.2 GB). Verify by rerunning the same capture through the
updated merge path: compare peak live heap and elapsed time, and check the
output's row count, ordering and integrity (`verify`).

This removes a measured source of memory pressure; it is not a bound.
R-28 (no process-wide memory bound) and R-36 (compaction delays flushes)
stay open.

Bounding the size of one merge is a separate, larger decision:

- **A row cap limits rows, not bytes.** About 1.4 KB of peak live heap and
  4 us per input row are measurements of this log fixture only; wider log
  bodies or nested attributes can use much more memory at the same row
  count.
- **It does not bound flush delay.** `Engine::compact` holds the manifest
  lock across a whole round of merges, so shorter merges can still add up
  to a long round.
- **A naive cap can block eligible merges.** `pick_compaction` scans a
  group's segments in id order and stops at the first input that would
  exceed the cap; three of the four captured inputs already exceed
  2M rows. If an oversized segment comes first, the group can be skipped
  on every round even when two smaller segments later in it would fit.
  Any cap needs a regression test for that case.
- The structural fix is a streaming k-way merge of the already-sorted
  inputs, with memory bounded per batch rather than per merge.

## Limitations

- One captured merge, from synthetic, highly compressible data (a cycled
  request pool); real telemetry decodes to fewer rows per compressed byte.
- The capture phase ran under `MALLOC_ARENA_MAX=2`; it only chose the
  inputs, which are plain Parquet files.
- WSL2 on a shared host (load average 1.4-3.6 during the probes).
