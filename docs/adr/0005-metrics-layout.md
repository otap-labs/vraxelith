# ADR-0005: Metrics stored in the columnar engine with series ids (no specialized TSDB yet)

* Status: Accepted (Phase 2), revisit after metrics benchmarks

## Decision

Metric data points are rows in a `metrics` table with one row per data point,
all OTel point types in one schema (number, histogram, exponential histogram,
summary, exemplars), temporality and monotonicity preserved. `series_id` =
xxh3 over canonicalized resource attributes, scope, metric name, type, unit,
and point attributes. Segments are sorted by `(metric_name, series_id,
timestamp)` so each series is contiguous and Parquet's dictionary/RLE and
delta encodings apply.

## Why not a Gorilla/Prometheus-style series store now?

It would add a second storage engine (series index, chunk format, head
block, its own WAL/checkpoint semantics). The research shows Prometheus
reaches ~1–2 bytes/sample (project-reported); we will measure our bytes per
point and series-query latency and adopt a specialized layout only if the
gap matters for the target profiles.

## Consequences

* No delta→cumulative conversion or rate() semantics at ingest; temporality is
  stored, and correct aggregation is the query's responsibility (RISKS R-08).
