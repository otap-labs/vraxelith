# Risks and Open Issues

Status legend: **Open** (unmitigated), **Mitigated** (reduced, residual risk
described), **Accepted** (known limitation, documented).

| ID | Risk | Impact | Status | Mitigation / next step |
|---|---|---|---|---|
| R-01 | WSL2 virtual disk may not honour `fsync` like bare metal; power-loss durability is untested on real hardware | Acknowledged data loss on power failure would go unnoticed | Open | Run crash tests with dm-flakey/LazyFS or real power-cut on bare metal (Phase 6) |
| R-02 | Corruption inside the synced region of the **last** WAL segment is treated as a torn tail and truncated, not reported | Silent loss of acknowledged records after media corruption | Open | Persist last-synced offset (e.g. in a small sidecar updated at rotation/checkpoint) and refuse to truncate below it |
| R-03 | WAL replay re-runs the OTLP→Arrow converter; any change to conversion rules changes replayed rows | Rows after crash differ from rows acknowledged | Mitigated | `converter_version` in payload; replay refuses unknown versions. Converter changes must bump the version and keep old logic for replay |
| R-04 | At-least-once delivery: a client that times out after our fsync but before the reply will retry, producing duplicates | Duplicate rows | Accepted | OTLP has no idempotency key; document. Possible future: dedup by (trace_id, span_id) at compaction for spans |
| R-05 | Ingest conversion runs on async worker threads; very large requests can delay other tasks | Latency spikes | Open | Move conversion to `spawn_blocking` or a bounded CPU pool after profiling |
| R-06 | DataFusion memory pool does not account for memtable snapshots or Parquet decode buffers | Query memory can exceed `memory_limit_bytes` | Open | Measure peak RSS under concurrent queries; account snapshot bytes; cap row-group read sizes |
| R-07 | Attribute values are stored as strings (`Map<Utf8,Utf8>`); original OTel types (int/double/bool/bytes) are not recoverable | Lossy round-trip for typed attributes; numeric comparisons need casts | Accepted (v1) | Typed attribute columns or a variant encoding in a later format version |
| R-08 | Metric temporality is stored but not normalized; aggregating delta and cumulative series together gives wrong answers | Incorrect query results if users mix temporalities | Open | Query helpers / views per temporality; document; consider cumulative→delta at query time |
| R-09 | Trace filters are loaded lazily and never evicted | Memory grows with retained segment count (~1.1 bytes/span) | Open | LRU cache with byte budget, or global trace-id index (ADR-0004 follow-up) |
| R-10 | No per-tenant ingest quotas or fair scheduling; one tenant can fill the shared memtable budget | Noisy neighbour causes retryable rejections for others | Open | Per-tenant memory accounting and token buckets (Phase 6) |
| R-11 | No encryption at rest | Data readable from disk | Accepted (v1) | Delegate to dm-crypt/EBS encryption; Parquet modular encryption later |
| R-12 | Benchmarks use synthetic data | Compression and query results may not transfer to real telemetry | Open | Use public datasets (e.g. Loghub, OTel demo traces) where licences allow |
| R-13 | Manifest is rewritten in full on every flush/compaction | O(segments) cost per publication; slow at 10^5 segments | Open | Delta manifest (edit log + periodic snapshot) |
| R-14 | Out-of-retention or far-future timestamps are accepted and create many partitions/small segments | Small-file explosion; data immediately deleted by retention | Open | Configurable acceptance window with explicit partial-success rejection |
| R-15 | Compaction reads all inputs into memory (bounded by `max_input_bytes`) | Memory spikes during compaction | Mitigated | Bounded by config; streaming k-way merge later |
| R-16 | OTLP/HTTP JSON and invalid-UTF-8 replacement (spec: replace, prost: reject) are not supported | Some clients' requests are rejected as a whole | Accepted | Documented in `docs/design/otlp.md`; implement JSON in Phase 5 |
| R-17 | Single node: no replication | Host or disk loss loses data since last backup | Accepted until Phase 8 | Backups via admin API; replication design in Phase 8 |
| R-18 | Project licence undecided | Blocks external distribution | Open — owner decision | See `docs/research/competitive-analysis.md` Part 3 |
| R-19 | DataFusion/Arrow upgrade cadence (monthly majors) | Maintenance cost, API churn | Accepted | Pin versions; upgrade deliberately with full test suite |
| R-20 | Query cancellation is tested at API level (timeout, abort) but CPU release after cancel is not measured | Cancelled queries may keep consuming CPU briefly | Open | Measure with CPU accounting in the benchmark harness |
