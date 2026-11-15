# ADR-0003: Segment format (Parquet) and per-signal sort keys

* Status: Accepted (Phase 2)

## Decision

* Segments are Apache Parquet files written by `arrow-rs`: ZSTD level 3,
  64K-row row groups, 8K-row data pages, page-level statistics, dictionary
  encoding (default), split-block bloom filters on `trace_id`/`span_id`.
* Per-signal sort keys (also recorded as Parquet `sorting_columns`):
  * logs: `(service_name, timestamp)`
  * spans: `(trace_id, start_time)` — clusters a trace's spans so row-group
    statistics and bloom filters prune trace lookups
  * metrics: `(metric_name, series_id, timestamp)` — contiguous series
* Attributes are `Map<Utf8,Utf8>` columns; non-string values are rendered as
  canonical strings / JSON (`crates/vraxelith-model/src/anyvalue.rs`).

## Why Parquet rather than a custom format?

Mature encoders/decoders, page index and bloom filters, DataFusion pushdown
for free, readable by every analytics tool (vendor neutrality, export). The
research (architecture-comparison §6.1 item 6) notes Loki moved to a custom
format to put all metadata in one read; we compensate by keeping per-segment
metadata (time range, trace filter location, checksums) in our manifest.

## Consequences

* Typed attribute values are not preserved (RISKS R-07).
* Logs sorted by service then time means a time-range query across services
  touches every row group's statistics; acceptable while partitions are 1 h.
