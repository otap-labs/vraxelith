# ADR-0004: Trace-id lookup via per-segment binary fuse filters

* Status: Accepted (Phase 2), revisit at Phase 4 benchmarks

## Decision

Each segment containing trace ids gets a sidecar binary fuse filter:

| Property | Value |
|---|---|
| Fingerprints | 8-bit |
| Space | ~9 bits/key |
| False-positive rate (FPR) | ~ 0.4% |
| Keys | xxh3-64 hashes of the distinct trace ids |

Lookup:

1. The query planner probes the filters of all segments within the time range.
2. It only opens segments that may contain the id.
3. Inside a segment, the `trace_id` sort order plus Parquet statistics/bloom filters
   narrow to row groups/pages.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  Q["Trace-id lookup"] --> T["Segments within<br/>the time range"]
  T --> F{"Binary fuse filter:<br/>may contain id?"}
  F -->|"no"| S["Skip segment"]
  F -->|"yes"| O["Open segment"]
  O --> P["trace_id sort order<br/>+<br/>Parquet statistics<br/>and bloom filters"]
  P --> R["Matching row<br/>groups/pages"]
```

## Alternatives considered

| Alternative | Trade-off |
|---|---|
| Global sorted trace-id -> (segment, time) index (1) | O(log n) lookup, but a second LSM with its own compaction and crash protocol (2) |
| Parquet bloom filters only | Requires opening every file's footer |

1. As in the ClickHouse OTel exporter side table and VictoriaTraces.
2. Deferred until filter probes become the bottleneck (expected at ~10^4 segments in
   range).

## Consequences

Lookup cost is O(segments in range) filter probes. Filters are in memory after first
load, cached per segment handle without eviction (RISKS R-09).
