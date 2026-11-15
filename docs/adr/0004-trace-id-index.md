# ADR-0004: Trace-id lookup via per-segment binary fuse filters

* Status: Accepted (Phase 2), revisit at Phase 4 benchmarks

## Decision

Each segment containing trace ids gets a sidecar binary fuse filter (8-bit
fingerprints, ~9 bits/key, FPR ≈ 0.4%) over xxh3-64 hashes of the distinct
trace ids. The query planner probes the filters of all segments within the
time range and only opens segments that may contain the id; inside a
segment, the `trace_id` sort order plus Parquet statistics/bloom filters
narrow to row groups/pages.

## Alternatives considered

* Global sorted trace-id → (segment, time) index (ClickHouse OTel exporter
  side table, VictoriaTraces): O(log n) lookup, but a second LSM with its own
  compaction and crash protocol. Deferred until filter probes become the
  bottleneck (expected at ~10^4 segments in range).
* Parquet bloom filters only: requires opening every file's footer.

## Consequences

Lookup cost is O(segments in range) filter probes (in-memory after first
load, cached per segment handle without eviction — RISKS R-09).
