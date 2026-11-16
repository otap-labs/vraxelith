# ADR-0009: Keep Parquet as the persistent segment format

* Status: Accepted (2026-11-15). Parquet stays the default; revisit
  conditions below.
* Context: [ADR-0003](0003-segment-format-and-sort-keys.md) (Parquet
  settings and sort keys), RISKS R-33, R-23.
* Evidence: `crates/vraxelith-bench/src/bin/format_bench/`,
  `bench-results/2026-11-15-format.{json,plans.txt,md}`, method and limits in
  [`BENCHMARKS.md`](../../BENCHMARKS.md#segment-format-parquet-vs-arrow-ipc-2026-11-15).

## Context

ADR-0003 chose Parquet for its encoders, page index, bloom filters,
DataFusion pushdown and interoperability, but without measuring the
obvious alternative: Arrow IPC files. IPC stores the memtable's Arrow
arrays almost as they are, so it is cheaper to write and to read whole.

An earlier informal comparison favoured Parquet but could not support a
decision:

* It compared only plain (non-dictionary) IPC arrays.
* The two write paths did different work: Parquet was durably published,
  IPC was not.
* It used an optimistic synthetic dataset.
* Its code and results were deleted.

This ADR records a reproducible comparison instead.

## Question

For persistent segments, which gives the better trade-off of size, write
cost and query cost on telemetry workloads: Parquet, or Arrow IPC with
plain or dictionary-encoded arrays?

## Method (summary)

* **Same logical data.** "Format dataset v1" has 1M rows per signal,
  converted by the production OTLP converters. It has realistic cardinality
  and nested values: 48% of log records have an array or kvlist value. The
  data is sorted once by the segment sort key before any format is written.
* **Eight formats:**
  * `parquet-zstd3`: the current settings.
  * `parquet-none`: the current settings, uncompressed.
  * `ipc-plain-{none,lz4,zstd3}`
  * `ipc-dict-{none,lz4,zstd3}`
  * IPC record batches have 64Ki rows, the same as Parquet row groups.
* **Writes.** Measured separately:
  * encoding to memory;
  * durable publication, using the segment writer's routine (CRC32C, temp
    file, fsync, rename, directory fsync);
  * a streaming durable write, in which the encoder writes straight into
    that routine;
  * dictionary preparation, for the dictionary formats only.
* **Queries.** 16 queries across the three signals, run with
  DataFusion 55.2 at 1 and 8 target partitions, warm and after a page-cache
  eviction request. Each run uses a fresh session, as the engine does.
* **Result checks.** All 8 formats returned identical result digests for
  every query at both partition counts.

## Results

Medians of 5 runs per query and 3 runs per write phase. Query times are
warm with 1 partition, in ms.

| Signal | Query | Parquet zstd3 | IPC plain zstd3 | IPC dict zstd3 | Parquet logical read MB | IPC dict logical read MB |
|---|---|---|---|---|---|---|
| logs | one service, ERROR+ | 9 | 188 | 96 | 0.6 | 93.1 |
| logs | logs of one trace | 16 | 289 | 199 | 3.1 | 93.1 |
| logs | 1% time window, all columns | 127 | 836 | 374 | 28.9 | 93.1 |
| logs | `attributes['user.id'] = ...` | 562 | 521 | 1421 | 60.0 | 93.1 |
| logs | every row and column | 1064 | 792 | 368 | 91.9 | 93.1 |
| spans | one trace | 16 | 788 | 369 | 2.7 | 74.4 |
| spans | latency per operation | 136 | 251 | 218 | 4.6 | 74.4 |
| spans | every row and column | 1108 | 744 | 319 | 73.8 | 74.4 |
| metrics | one series, 10 minutes | 6 | 120 | 26 | 0.9 | 18.6 |
| metrics | every row and column | 846 | 448 | 155 | 16.1 | 18.6 |

| Signal | Bytes/row: Parquet zstd3 | IPC plain zstd3 | IPC dict zstd3 | Encode CPU ms: Parquet zstd3 | Parquet none | IPC dict zstd3 (+ dictionary prep) |
|---|---|---|---|---|---|---|
| logs | 93.7 | 207.1 | 93.1 | 3568 | 2305 | 1406 (+4026) |
| spans | 74.8 | 197.3 | 74.4 | 3359 | 2173 | 1083 (+3466) |
| metrics | 16.0 | 116.8 | 18.7 | 1563 | 1351 | 273 (+1632) |

### Findings

1. **Size comes from dictionary encoding, not the container.**
   * With dictionaries and zstd level 3, IPC matches Parquet for logs and
     spans (within 1%).
   * It is 17% larger for metrics, where Parquet's run-length and
     bit-packed encodings of the sorted numeric columns help.
   * The earlier claim that IPC zstd is about 2x larger (40x for metrics)
     came from plain arrays and an optimistic metrics generator. It is
     withdrawn.
   * Bytes per point are data dependent: 16.0 here versus 1.6-2.5 on the
     older synthetic metrics.
2. **The tested IPC path cannot skip data.**
   * DataFusion's Arrow file source (arrow-rs `FileReader`) has no
     statistics, page index, bloom filters or predicate pushdown. Filters
     run after decoding.
   * With 1 partition it read the whole file for every query, even a count
     over 2 columns; logical reads equalled the file size. Projection reduced
     decoding work (CPU), not bytes read, because whole record-batch blocks
     are read.
   * With 8 partitions, each partition re-read the dictionaries, so logical
     reads reached 1.7x the file size.
   * Parquet's statistics pruned 16 row groups to 1 (trace, series) or 5
     (service), and the page index pruned further.
   * Against dictionary IPC, Parquet was faster on every query except the
     full scans: 4-23x on service, trace and series lookups, and 1.25-3x on
     the rest (time windows, body search, aggregations, attribute lookups).
3. **Whole-segment reads favour dictionary IPC.**
   * It returned every row and column 2.9-5.5x faster than Parquet, with
     2.9-3.6x less peak heap.
   * Part of this is that results stay dictionary-encoded, and the later
     cost of decoding them is not measured. Parquet returns plain strings.
4. **Attribute-map lookups are unpruned in every format.**
   * `attributes['k'] = v` took 380-562 ms with Parquet and 300-521 ms with
     plain IPC.
   * Dictionary-encoded maps were 2-2.7x slower (736-1421 ms) in
     DataFusion 55.
5. **Writes.**
   * Parquet encoding costs 1.6-3.6 s of CPU per 1M rows on one thread.
   * Compression is about 35% of that for logs and spans, and about 14% for
     metrics; `parquet-none` is the comparison.
   * Dictionary IPC encodes in 0.3-1.4 s once dictionaries exist, but
     building them after the fact took longer (1.6-4.0 s) than Parquet's
     whole encode.
   * Durable publication is small for compressed files (39-248 ms) and
     scales with bytes (3.1-3.8 s for about 1 GB of uncompressed IPC).

## Decision

Keep Parquet, with the ADR-0003 settings and ZSTD level 3, as the persistent
segment format.

Telemetry queries are mostly selective: a time range, a service, a trace, a
series. That is where the tested IPC path loses by an order of magnitude,
because it cannot skip data. Parquet files are also as small as dictionary-encoded IPC for logs and
spans (within 1%) and 17% smaller for metrics; DataFusion prunes them
natively; and external tools can read them.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    mem["Memtables<br/>Arrow arrays"] -->|"flush: sort,<br/>encode"| seg["Parquet<br/>segments"]
    seg -->|"statistics,<br/>page index,<br/>bloom filters"| q["Selective queries<br/>skip data"]
```

Arrow IPC is not rejected for other roles. It remains a candidate for
memtable spill, query-result transport and OTAP ingest, and each of those
needs its own validation.

## Consequences

* **Engine behaviour is unchanged.** `segment.rs` now exposes
  `parquet_writer_props`, `write_bytes_atomic` and `write_atomic_with`, so
  the benchmark uses the production settings and publication routine. The
  benchmark checks that its Parquet output is byte-identical to
  `write_parquet`'s.
* **Whole-segment readers pay Parquet's decode cost.** This affects
  compaction, export and `SELECT *`; see follow-up 1.
* **Parquet encoding is a measurable flush cost.** That is not an
  attribution of the ingest regression (R-33). The before/after runs used
  the same Parquet writer, and although the extra 3B columns add encoding
  work, nothing was profiled. R-33 stays open.
* **Lower zstd levels must be benchmarked before use.** Compression is at
  most about 35% of encode CPU here. Sorting, other encodings, copies or
  fsync could dominate on the real flush path.

## Follow-ups (not decided here)

1. Keep string columns as Arrow dictionaries in the segment schema, so that
   Parquet's dictionary pages are read back as dictionary arrays. This would
   test whether whole-segment reads approach dictionary-IPC speed while
   keeping pruning. Untested.
2. Profile the flush path (sort, encode, compression, publication) under
   real ingest, as part of R-33 / PLAN step 12.
3. Attribute filters need an index or promoted columns in any format
   (R-23, PLAN step 35).

## Revisit when

* Workloads are dominated by whole-segment reads.
* A custom IPC reader with per-batch statistics in the manifest, memory
  mapping and batch skipping exists. It was not tested here.
* A profile shows flush CPU is dominated by Parquet encoding at target
  ingest rates.
* Results differ on real telemetry or on bare-metal storage.

## Limits of this evidence

* **One machine, WSL2.** Reads after the eviction request were physical
  reads from the guest's point of view: mincore showed at most 0.07% of
  pages resident, and `read_bytes` matched the bytes read. The Windows host
  may still have served them from its cache, so these are not cold-storage
  numbers. fsync behaviour on the virtual disk is R-01.
* **Synthetic data, one segment per signal.** Each signal is a single
  1M-row segment of 16-94 MB. Multi-segment effects, manifest time pruning
  and the per-segment trace filter are not exercised; they apply equally to
  both formats.
* **DataFusion `ListingTable`, not the engine's `TelemetryTable`.** The
  Parquet read options are the same.
* **One IPC reader.** The claim is that "the tested IPC/DataFusion path
  lacked equivalent pruning", not that IPC cannot have it.
* **Dictionary preparation is not the real path.** The dictionary rule is a
  heuristic applied after the fact; building dictionaries at ingest was not
  measured.
* **Statistics are simple.** Medians of 5 runs, no confidence intervals.
  Some medians are noisy; for example, one plain-IPC query was faster after
  eviction than warm.
