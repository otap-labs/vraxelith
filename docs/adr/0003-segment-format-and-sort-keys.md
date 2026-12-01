# ADR-0003: Segment format (Parquet) and per-signal sort keys

* Status: Accepted (Phase 2)

## Decision

### Parquet settings

Segments are Apache Parquet files written by `arrow-rs`:

| Setting | Value |
|---|---|
| Compression | ZSTD level 3 |
| Row group size | 64K rows |
| Data page size | 8K rows |
| Statistics | Page-level |
| Encoding | Dictionary (default) |
| Bloom filters | Split-block, on `trace_id`/`span_id` |

### Sort keys

Per-signal sort keys, also recorded as Parquet `sorting_columns`:

| Signal | Sort key | Why |
|---|---|---|
| logs | `(service_name, timestamp)` | |
| spans | `(trace_id, start_time)` | Clusters a trace's spans so statistics and bloom filters prune trace lookups (1) |
| metrics | `(metric_name, series_id, timestamp)` | Contiguous series |

1. Row-group statistics and bloom filters.

**Recorded sort key.** Parquet `SortingColumn.column_idx` indexes **leaf** columns of the
Parquet schema, not top-level Arrow fields. Segments resolve each key through the Parquet
schema the writer derives (`segment::sorting_columns`), ascending, nulls first, the order
`sort_batch` and the streaming merge produce.

**Segments written before 2026-11-30.** These used top-level Arrow positions.
- **Metrics declared the wrong key.** Nested fields (the `metadata` attribute maps) precede
  `series_id` and `timestamp`, so the declaration resolves to
  `(metric_name, is_monotonic, series_id)`. The rows themselves are sorted by the real key.
- **Logs and spans are unaffected.** Their key columns precede every nested field.
- **No migration.** A compaction merge rewrites a file with the correct declaration. Files
  never merged again keep the old one until retention deletes them.
- **Vraxelith's reader does not use the declaration.** The query scan never declares or
  infers an output ordering (`crates/vraxelith-query/tests/compat.rs` reads such files).
- **External readers that infer ordering from it may be misled.** DataFusion's
  `ListingTable` (DataFusion 55, with `collect_statistics` on, the default) derives a scan
  ordering from the first row group's `sorting_columns`. On an old metrics segment that
  ordering holds only if every metric name has a single `is_monotonic` value in the file. Give such readers the order explicitly instead (for
  example `WITH ORDER (metric_name, series_id, timestamp)`).

### Attributes

Attributes are `Map<Utf8,Utf8>` columns holding each value as lossless text, plus a
sibling `Map<Utf8,UInt8>` type map for non-string values
(`crates/vraxelith-model/src/anyvalue.rs`; [ADR-0008](0008-typed-attributes.md)).

## Why Parquet rather than a custom format?

* Mature encoders/decoders.
* Page index and bloom filters.
* DataFusion pushdown for free.
* Readable by every analytics tool (vendor neutrality, export).

The research (architecture-comparison Section 6.1 item 6) notes Loki moved to a custom
format to put all metadata in one read. We compensate by keeping per-segment metadata
(time range, trace filter location, checksums) in our manifest.

Measured against Arrow IPC (plain and dictionary-encoded) in
[ADR-0009](0009-segment-format-evidence.md):

* File size is within 1% of dictionary-encoded IPC for logs and spans, and
  17% smaller for metrics.
* Lookups are 4-23x faster, because statistics and the page index skip
  data.
* IPC was faster only for full scans.

## Consequences

* Typed attribute values are preserved through the type maps of ADR-0008 (RISKS R-07,
  resolved in table schema version 2).
* Logs sorted by service then time means a time-range query across services touches
  every row group's statistics; acceptable while partitions are 1 h.
