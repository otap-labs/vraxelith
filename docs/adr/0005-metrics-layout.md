# ADR-0005: Metrics stored in the columnar engine with series ids (no specialized TSDB yet)

* Status: Accepted (Phase 2), revisit after metrics benchmarks

## Decision

Metric data points are rows in a `metrics` table, one row per data point:

* All OTel point types share one schema: number, histogram, exponential histogram,
  summary, exemplars.
* Temporality and monotonicity are preserved.
* `series_id` = xxh3 over canonicalized:
  * resource attributes,
  * scope,
  * metric name, type, unit,
  * point attributes.

  Since table schema version 2 this is `series_id` v2: typed, and it also covers
  scope attributes, schema URLs, temporality and monotonicity (RISKS R-25). Definition:
  [`docs/design/data-model.md`](../design/data-model.md#series-id).
* Segments are sorted by `(metric_name, series_id, timestamp)`. So each series is
  contiguous and Parquet's dictionary/RLE encoding and zstd compress it well.
  (Delta encodings are not enabled; the writer uses Parquet defaults.)

Column details: `docs/design/data-model.md`.

## Why not a Gorilla/Prometheus-style series store now?

It would add a second storage engine:

* series index,
* chunk format,
* head block,
* its own WAL/checkpoint semantics.

The research shows Prometheus reaches ~1-2 bytes/sample (project-reported). We will
measure our bytes per point and series-query latency. We adopt a specialized layout
only if the gap matters for the target profiles.

## Consequences

* No delta->cumulative conversion or rate() semantics at ingest. Temporality is
  stored, and correct aggregation is the query's responsibility (RISKS R-08).
