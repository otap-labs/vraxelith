# Risks and Open Issues

Contents:

- [Status legend](#status-legend)
- [Summary by status](#summary-by-status)
- [Risk register](#risk-register)
- [Details](#details)

## Status legend

| Status | Meaning |
|---|---|
| **Open** | Unmitigated |
| **Mitigated** | Reduced; residual risk described |
| **Accepted** | Known limitation, documented |

## Summary by status

| Status | Risks |
|---|---|
| Open | R-01, R-02, R-05, R-06, R-08, R-09, R-10, R-12, R-13, R-14, R-20 |
| Mitigated | R-03, R-15 |
| Accepted | R-04, R-07 (v1), R-11 (v1), R-16, R-17 (until Phase 8), R-19, R-21, R-22, R-23, R-24 |
| Resolved | R-18 |

## Risk register

Short form. Full description and mitigation for each risk are in
[Details](#details).

| ID | Risk | Impact | Status |
|---|---|---|---|
| [R-01](#r-01) | Power-loss durability untested on real hardware | Acknowledged data loss on power failure would go unnoticed | Open |
| [R-02](#r-02) | Corruption in synced region of last WAL segment is truncated | Silent loss of acknowledged records after media corruption | Open |
| [R-03](#r-03) | WAL replay re-runs the OTLP->Arrow converter | Rows after crash differ from rows acknowledged | Mitigated |
| [R-04](#r-04) | At-least-once delivery: client retries after our fsync | Duplicate rows | Accepted |
| [R-05](#r-05) | Ingest conversion runs on async worker threads | Latency spikes | Open |
| [R-06](#r-06) | DataFusion memory pool misses snapshots and decode buffers | Query memory can exceed `memory_limit_bytes` | Open |
| [R-07](#r-07) | Attribute values stored as strings | Lossy round-trip for typed attributes; numeric comparisons need casts | Accepted (v1) |
| [R-08](#r-08) | Metric temporality stored but not normalized | Incorrect query results if users mix temporalities | Open |
| [R-09](#r-09) | Trace filters loaded lazily, never evicted | Memory grows with retained segment count (~1.1 bytes/span) | Open |
| [R-10](#r-10) | No per-tenant ingest quotas or fair scheduling | Noisy neighbour causes retryable rejections for others | Open |
| [R-11](#r-11) | No encryption at rest | Data readable from disk | Accepted (v1) |
| [R-12](#r-12) | Benchmarks use synthetic data | Compression and query results may not transfer to real telemetry | Open |
| [R-13](#r-13) | Manifest rewritten in full on every flush/compaction | O(segments) cost per publication; slow at 10^5 segments | Open |
| [R-14](#r-14) | Out-of-retention / far-future timestamps accepted | Small-file explosion; data immediately deleted by retention | Open |
| [R-15](#r-15) | Compaction reads all inputs into memory | Memory spikes during compaction | Mitigated |
| [R-16](#r-16) | No OTLP/HTTP JSON; no invalid-UTF-8 replacement | Some clients' requests are rejected as a whole | Accepted |
| [R-17](#r-17) | Single node: no replication | Host or disk loss loses data since last backup | Accepted until Phase 8 |
| [R-18](#r-18) | Project licence | - | **Resolved** |
| [R-19](#r-19) | DataFusion/Arrow upgrade cadence (monthly majors) | Maintenance cost, API churn | Accepted |
| [R-20](#r-20) | CPU release after query cancel not measured | Cancelled queries may keep consuming CPU briefly | Open |
| [R-21](#r-21) | No OTel-Arrow (OTAP) ingest | OTAP pipelines must convert to OTLP first | Accepted (PLAN step 18) |
| [R-22](#r-22) | No profiles signal | OTel profiles cannot be stored | Accepted (PLAN step 19) |
| [R-23](#r-23) | No semantic-convention awareness beyond `service.name` | Filters on common attributes (`http.*`, `db.*`) scan map columns | Accepted (PLAN step 20) |
| [R-24](#r-24) | SQL is the only query interface | No PromQL/TraceQL/LogQL; Grafana and existing dashboards need SQL | Accepted (PLAN step 21) |

## Details

### R-01

- **Risk:** WSL2 virtual disk may not honour `fsync` like bare metal;
  power-loss durability is untested on real hardware.
- **Mitigation / next step:** run crash tests with dm-flakey/LazyFS or real
  power-cut on bare metal (Phase 6).

### R-02

- **Risk:** corruption inside the synced region of the **last** WAL segment
  is treated as a torn tail and truncated, not reported.
- **Mitigation / next step:** persist last-synced offset (e.g. in a small
  sidecar updated at rotation/checkpoint) and refuse to truncate below it.

### R-03

- **Risk:** WAL replay re-runs the OTLP->Arrow converter; any change to
  conversion rules changes replayed rows.
- **Mitigation:** `converter_version` in payload; replay refuses unknown
  versions. Converter changes must bump the version and keep old logic for
  replay.

### R-04

- **Risk:** at-least-once delivery. A client that times out after our fsync
  but before the reply will retry, producing duplicates.
- **Mitigation / next step:** OTLP has no idempotency key; document.
  Possible future: dedup by (trace_id, span_id) at compaction for spans.

### R-05

- **Risk:** ingest conversion runs on async worker threads; very large
  requests can delay other tasks.
- **Mitigation / next step:** move conversion to `spawn_blocking` or a
  bounded CPU pool after profiling.

### R-06

- **Risk:** the DataFusion memory pool does not account for memtable
  snapshots or Parquet decode buffers.
- **Mitigation / next step:**
  - measure peak RSS under concurrent queries;
  - account snapshot bytes;
  - cap row-group read sizes.

### R-07

- **Risk:** attribute values are stored as strings (`Map<Utf8,Utf8>`);
  original OTel types (int/double/bool/bytes) are not recoverable.
- **Mitigation / next step:** typed attribute columns or a variant encoding
  in a later format version.

### R-08

- **Risk:** metric temporality is stored but not normalized; aggregating
  delta and cumulative series together gives wrong answers.
- **Mitigation / next step:**
  - query helpers / views per temporality;
  - document;
  - consider cumulative->delta at query time.

### R-09

- **Risk:** trace filters are loaded lazily and never evicted.
- **Mitigation / next step:** LRU cache with byte budget, or global
  trace-id index (ADR-0004 follow-up).

### R-10

- **Risk:** no per-tenant ingest quotas or fair scheduling; one tenant can
  fill the shared memtable budget.
- **Mitigation / next step:** per-tenant memory accounting and token buckets
  (Phase 6).

### R-11

- **Risk:** no encryption at rest.
- **Mitigation / next step:** delegate to dm-crypt/EBS encryption; Parquet
  modular encryption later.

### R-12

- **Risk:** benchmarks use synthetic data.
- **Mitigation / next step:** use public datasets (e.g. Loghub, OTel demo
  traces) where licences allow.

### R-13

- **Risk:** the manifest is rewritten in full on every flush/compaction.
- **Mitigation / next step:** delta manifest (edit log + periodic snapshot).

### R-14

- **Risk:** out-of-retention or far-future timestamps are accepted and
  create many partitions/small segments.
- **Mitigation / next step:** configurable acceptance window with explicit
  partial-success rejection.

### R-15

- **Risk:** compaction reads all inputs into memory (bounded by
  `max_input_bytes`).
- **Mitigation:** bounded by config; streaming k-way merge later.

### R-16

- **Risk:** OTLP/HTTP JSON and invalid-UTF-8 replacement (spec: replace,
  prost: reject) are not supported.
- **Mitigation / next step:** documented in `docs/design/otlp.md`; implement
  JSON in Phase 5.

### R-17

- **Risk:** single node, no replication.
- **Mitigation / next step:** backups via admin API; replication design in
  Phase 8.

### R-18

- **Risk:** project licence.
- **Resolution:** Apache-2.0 chosen; `LICENSE`, `NOTICE` added.

### R-19

- **Risk:** DataFusion/Arrow upgrade cadence (monthly majors).
- **Mitigation:** pin versions; upgrade deliberately with full test suite.

### R-20

- **Risk:** query cancellation is tested at API level (timeout, abort) but
  CPU release after cancel is not measured.
- **Mitigation / next step:** measure with CPU accounting in the benchmark
  harness.

### R-21

- **Risk:** OTel-Arrow (OTAP) ingest is not supported; only OTLP.
- **Mitigation / next step:** OTAP pipelines can export OTLP today; native
  OTAP ingest is PLAN step 18.

### R-22

- **Risk:** the OTel profiles signal is not supported.
- **Mitigation / next step:** PLAN step 19, once the OTel profiles data model
  stabilizes.

### R-23

- **Risk:** no semantic-convention awareness beyond extracting
  `service.name`; attributes such as `http.*`, `db.*`, `k8s.*` live only in
  map columns, so filters on them cannot use column statistics.
- **Mitigation / next step:** PLAN step 20 (promote common attributes to
  columns or indexes based on measured query patterns).

### R-24

- **Risk:** SQL is the only query interface; there is no PromQL, TraceQL or
  LogQL support.
- **Mitigation / next step:** PLAN step 21 (evaluate compatibility APIs).
