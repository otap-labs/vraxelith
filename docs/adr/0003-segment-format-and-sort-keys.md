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

### Attributes

Attributes are `Map<Utf8,Utf8>` columns. Non-string values are rendered as canonical
strings / JSON (`crates/vraxelith-model/src/anyvalue.rs`).

## Why Parquet rather than a custom format?

* Mature encoders/decoders.
* Page index and bloom filters.
* DataFusion pushdown for free.
* Readable by every analytics tool (vendor neutrality, export).

The research (architecture-comparison Section 6.1 item 6) notes Loki moved to a custom
format to put all metadata in one read. We compensate by keeping per-segment metadata
(time range, trace filter location, checksums) in our manifest.

## Consequences

* Typed attribute values are not preserved (RISKS R-07).
* Logs sorted by service then time means a time-range query across services touches
  every row group's statistics; acceptable while partitions are 1 h.
