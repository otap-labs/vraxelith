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
| **Resolved** | Closed; kept for reference |

## Summary by status

| Status | Risks |
|---|---|
| Open | R-01, R-02, R-05, R-06, R-07, R-08, R-09, R-10, R-12, R-13, R-14, R-20, R-25, R-26, R-27, R-28, R-29, R-30, R-31 |
| Mitigated | R-03, R-15 |
| Accepted | R-04, R-11 (v1), R-16, R-17 (until milestone 8+), R-19, R-21, R-22, R-23, R-24, R-32 |
| Resolved | R-18 |

## Risk register

Short form. Full description and mitigation for each risk are in
[Details](#details). "PLAN step N" refers to the step numbering in
`PLAN.md`.

| ID | Risk | Impact | Status |
|---|---|---|---|
| [R-01](#r-01) | Power-loss durability untested on real hardware | Acknowledged data loss on power failure would go unnoticed | Open (PLAN step 27) |
| [R-02](#r-02) | Corruption in synced region of last WAL segment is truncated | Silent loss of acknowledged records after media corruption | Open (PLAN step 1) |
| [R-03](#r-03) | WAL replay re-runs the OTLP->Arrow converter | Rows after crash differ from rows acknowledged | Mitigated |
| [R-04](#r-04) | At-least-once delivery: client retries after our fsync | Duplicate rows | Accepted |
| [R-05](#r-05) | Ingest conversion runs on async worker threads | Latency spikes | Open (PLAN step 14) |
| [R-06](#r-06) | DataFusion memory pool misses snapshots and decode buffers | Query memory can exceed `memory_limit_bytes` | Open (PLAN step 14) |
| [R-07](#r-07) | Attribute values stored as strings | Lossy round-trip for typed attributes; numeric comparisons need casts | Open (PLAN step 6) |
| [R-08](#r-08) | Metric temporality stored but not normalized; other metric semantics undefined | Incorrect query results if users mix temporalities | Open (PLAN steps 10, 23) |
| [R-09](#r-09) | Trace filters loaded lazily, never evicted | Memory grows with retained segment count (~1.1 bytes/span) | Open (PLAN step 16) |
| [R-10](#r-10) | No per-tenant ingest quotas or fair scheduling | Noisy neighbour causes retryable rejections for others | Open (PLAN step 13) |
| [R-11](#r-11) | No encryption at rest | Data readable from disk | Accepted (v1) |
| [R-12](#r-12) | Benchmarks use synthetic data and do not validate workload requirements | Compression, throughput and query results may not transfer to real deployments | Open (PLAN steps 12, 19) |
| [R-13](#r-13) | Manifest rewritten in full on every flush/compaction | O(segments) cost per publication; slow at 10^5 segments | Open (PLAN step 20) |
| [R-14](#r-14) | Out-of-retention / far-future timestamps accepted | Small-file explosion; data immediately deleted by retention | Open (PLAN step 17) |
| [R-15](#r-15) | Compaction reads all inputs into memory | Memory spikes during compaction | Mitigated |
| [R-16](#r-16) | No OTLP/HTTP JSON (optional); no invalid-UTF-8 replacement | Some clients' requests are rejected as a whole | Accepted (PLAN step 32) |
| [R-17](#r-17) | Single node: no replication | Host or disk loss loses data since last backup | Accepted until milestone 8+ |
| [R-18](#r-18) | Project licence | - | **Resolved** |
| [R-19](#r-19) | DataFusion/Arrow upgrade cadence (monthly majors) | Maintenance cost, API churn | Accepted |
| [R-20](#r-20) | CPU release after query cancel not measured | Cancelled queries may keep consuming CPU briefly | Open (PLAN step 14) |
| [R-21](#r-21) | No OTel-Arrow (OTAP) ingest | OTAP pipelines must convert to OTLP first | Accepted (PLAN step 33) |
| [R-22](#r-22) | No profiles signal | OTel profiles cannot be stored | Accepted (PLAN step 34) |
| [R-23](#r-23) | No semantic-convention awareness beyond `service.name` | Filters on common attributes (`http.*`, `db.*`) scan map columns | Accepted (PLAN step 35) |
| [R-24](#r-24) | SQL is the only query interface | No PromQL/TraceQL/LogQL; Grafana and existing dashboards need SQL | Accepted (PLAN step 36) |
| [R-25](#r-25) | Metric series identity incomplete and untyped | Distinct metric streams can share a `series_id` | Open (PLAN step 8) |
| [R-26](#r-26) | Scope attributes missing on spans/metrics; `schema_url` and dropped counts omitted | Irreversible loss of OTLP fields once the WAL is reclaimed | Open (PLAN step 7) |
| [R-27](#r-27) | Number points with the no-recorded-value flag are rejected | Valid OTLP staleness markers are lost and counted as rejected | Open (PLAN step 9) |
| [R-28](#r-28) | No process-wide memory budget | Process RSS is not bounded under mixed load; risk of OOM | Open (PLAN step 13) |
| [R-29](#r-29) | OTLP/HTTP error bodies are not `google.rpc.Status` | Violates an OTLP spec MUST; clients cannot parse error details | Open (PLAN step 11) |
| [R-30](#r-30) | No explicit schema/format version contract | Upgrades and rollbacks have no defined reader rules | Open (PLAN step 4) |
| [R-31](#r-31) | Query snapshots are taken per table scan | A cross-table query may see tables at different points | Open (PLAN step 22) |
| [R-32](#r-32) | `wal_sync = interval` makes unsynced data visible | Queries can return rows that an OS crash or power loss removes | Accepted (documented) |

## Details

### R-01

- **Risk:** WSL2 virtual disk may not honour `fsync` like bare metal;
  power-loss durability is untested on real hardware.
- **Mitigation / next step:** run crash tests with dm-flakey/LazyFS or real
  power-cut on bare metal (milestone 6, PLAN step 27).

### R-02

- **Risk:** corruption inside the synced region of the **last** WAL segment
  is treated as a torn tail and truncated, not reported.
- **Mitigation / next step:** PLAN step 1 (milestone 3A, before flush
  parallelization).
  - Persist a synced watermark and refuse to truncate below it.
  - A sidecar updated only at rotation/checkpoint is **insufficient**:
    records acknowledged after the last update would sit outside the
    persisted watermark, so their corruption would still be truncated.
  - The fix must specify crash ordering between WAL data and the synced
    watermark, including watermark corruption, a failed sync, and rotation.
  - Acceptance test: corrupt an acknowledged record in the **active** WAL
    segment; recovery must fail explicitly.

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
- **Mitigation / next step:** PLAN step 6 (milestone 3B): typed attribute
  columns or a variant encoding, also for log bodies, under the explicit
  format versioning of PLAN step 4. Exact current behaviour:
  [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).

### R-08

- **Risk:** metric temporality is stored but not normalized; aggregating
  delta and cumulative series together gives wrong answers. More generally,
  query semantics for metrics are undefined.
- **Mitigation / next step:**
  - PLAN step 10 (milestone 3B): define supported semantics, with documented
    expected results and fixtures, for counter resets, gaps, overlapping
    writers, duplicate timestamps, out-of-order points, staleness, histogram
    aggregation, and incompatible temporalities;
  - PLAN step 23 (milestone 5): metric query functions on top of them
    (query helpers / views per temporality, cumulative->delta at query
    time);
  - document.

### R-09

- **Risk:** trace filters are loaded lazily and never evicted.
- **Mitigation / next step:** LRU cache with byte budget, or global
  trace-id index (ADR-0004 follow-up).

### R-10

- **Risk:** no per-tenant ingest quotas or fair scheduling; one tenant can
  fill the shared memtable budget.
- **Mitigation / next step:** per-tenant memory accounting and token buckets
  under a process-wide budget (milestone 4, PLAN step 13; see R-28).

### R-11

- **Risk:** no encryption at rest.
- **Mitigation / next step:** delegate to dm-crypt/EBS encryption; Parquet
  modular encryption later.

### R-12

- **Risk:** benchmarks use synthetic data, and the methodology does not
  validate workload requirements:
  - signals are ingested one after another, not concurrently;
  - transport (gRPC/HTTP) is excluded;
  - queries run after ingestion and compaction, warm cache only;
  - "bytes per point" is not defined (does it include attributes, indexes,
    WAL, metadata?).
- **Mitigation / next step:**
  - use public datasets (e.g. Loghub, OTel demo traces) where licences
    allow;
  - PLAN step 12: Collector-to-server runs, concurrent signals and queries,
    cold cache, cardinality churn, steady-state flush/compaction debt,
    result validation for all three signals, and a bytes/point definition
    before the 4-byte target triggers a storage redesign.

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

- **Risk:** optional OTLP/HTTP JSON encoding and invalid-UTF-8 replacement
  (spec: replace, prost: reject) are not supported.
- **Scope:** only these two. HTTP error bodies (`google.rpc.Status`) are a
  separate, mandatory item: R-29.
- **Mitigation / next step:** documented in `docs/design/otlp.md`; PLAN
  step 32 (milestone 8+).

### R-17

- **Risk:** single node, no replication.
- **Mitigation / next step:** backups via admin API; replication design in
  milestone 8+ (PLAN step 31).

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
  OTAP ingest is PLAN step 33.

### R-22

- **Risk:** the OTel profiles signal is not supported.
- **Mitigation / next step:** PLAN step 34, once the OTel profiles data model
  stabilizes.

### R-23

- **Risk:** no semantic-convention awareness beyond extracting
  `service.name`; attributes such as `http.*`, `db.*`, `k8s.*` live only in
  map columns, so filters on them cannot use column statistics.
- **Mitigation / next step:** PLAN step 35 (promote common attributes to
  columns or indexes based on measured query patterns).

### R-24

- **Risk:** SQL is the only query interface; there is no PromQL, TraceQL or
  LogQL support.
- **Mitigation / next step:** PLAN step 36 (evaluate compatibility APIs).

### R-25

- **Risk:** metric series identity is incomplete and untyped.
  - `series_id` hashes scope name/version and metric name/type/unit, but not
    scope attributes, schema URL, temporality or monotonicity.
  - Attribute values are hashed as rendered strings, so int `1` and string
    `"1"` are indistinguishable.
  - Distinct metric streams can therefore receive the same `series_id`.
- **Mitigation / next step:** PLAN step 8: a versioned, typed canonical
  identity, retaining enough information to resolve hash collisions.

### R-26

- **Risk:** information is lost irreversibly at conversion:
  - scope attributes are stored for logs but not for spans and metrics;
  - resource and scope `schema_url` are not stored;
  - resource and scope `dropped_attributes_count` are not stored.

  Once the WAL is reclaimed, a later schema upgrade cannot reconstruct them.
- **Mitigation / next step:** PLAN step 7, verified by the conformance
  fixtures of PLAN step 5. Field list:
  [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).

### R-27

- **Risk:** the number-point converter rejects points with no value without
  checking the no-recorded-value flag, so valid OTLP points (for example
  staleness markers) are counted as rejected and lost.
- **Mitigation / next step:** PLAN step 9.

### R-28

- **Risk:** memory limits are per component, not process-wide.
  - Query pools alone default to 16 x 512 MiB = 8 GiB, before memtables,
    decoding, results, trace filters and maintenance.
  - Compaction is bounded by compressed input bytes, not decoded memory.
- **Mitigation / next step:** PLAN step 13: a shared memory budget with
  admission control and tenant allocations underneath (with R-10); measure
  decoded compaction memory; release gate on bounded RSS under concurrent
  ingestion, queries, compaction and backup.

### R-29

- **Risk:** OTLP/HTTP error responses use a custom JSON body
  (`{"error": "..."}`), but the OTLP spec says servers MUST return a
  protobuf `google.rpc.Status`.
- **Mitigation / next step:** PLAN step 11 (milestone 3B, mandatory
  protobuf-path conformance), with tests for errors from auth, body limits,
  decompression, decoding and overload.

### R-30

- **Risk:** there is no explicit schema/format version contract. The
  versioned headers (WAL, manifest, trace filter) protect individual files,
  but Parquet `created_by` is only a producer string, and there are no
  supported-reader rules, migration fixtures or rollback tests.
- **Mitigation / next step:** PLAN step 4 (milestone 3A, before 3B changes
  stored columns).

### R-31

- **Risk:** each table scan takes its own engine snapshot, so a query that
  joins tables (for example `spans` and `logs`) can see them at different
  points in time. No consistent cross-table snapshot is promised.
- **Mitigation / next step:** PLAN step 22: document the contract; implement
  one shared snapshot per query if cross-table consistency is promised.

### R-32

- **Risk:** with `wal_sync = "interval"` (and the WAL-level
  `SyncPolicy::Never`), the WAL publishes records as committed once
  written, before `fsync`. Queries can then see rows that an OS crash or
  power loss removes. Visibility equals durability only with the default
  `wal_sync = "always"`.
- **Mitigation:** documented in `docs/design/storage-engine.md`,
  `docs/architecture.md` and `docs/operations.md`; `always` is the
  default.
