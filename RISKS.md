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
| Open | R-01, R-05, R-06, R-09, R-10, R-12, R-13, R-14, R-20, R-28, R-31, R-33, R-36 |
| Mitigated | R-03, R-08, R-15, R-30, R-35, R-37 |
| Accepted | R-04, R-11 (v1), R-16, R-17 (until milestone 8+), R-19, R-21, R-22, R-23, R-24, R-32 |
| Resolved | R-02, R-07, R-18, R-25, R-26, R-27, R-29, R-34, R-38, R-39 |

## Risk register

Short form. Full description and mitigation for each risk are in
[Details](#details). "PLAN step N" refers to the step numbering in
`PLAN.md`.

| ID | Risk | Impact | Status |
|---|---|---|---|
| [R-01](#r-01) | Power-loss durability untested on real hardware | Acknowledged data loss on power failure would go unnoticed | Open (PLAN step 27) |
| [R-02](#r-02) | Corruption in synced region of last WAL segment is truncated | Silent loss of acknowledged records after media corruption | **Resolved** (PLAN step 1) |
| [R-03](#r-03) | WAL replay re-runs the OTLP->Arrow converter | Rows after crash differ from rows acknowledged | Mitigated |
| [R-04](#r-04) | At-least-once delivery: client retries after our fsync | Duplicate rows | Accepted |
| [R-05](#r-05) | Ingest conversion runs on async worker threads | Latency spikes | Open (PLAN step 14) |
| [R-06](#r-06) | DataFusion memory pool misses snapshots and decode buffers | Query memory can exceed `memory_limit_bytes` | Open (PLAN step 14) |
| [R-07](#r-07) | Attribute values stored as strings | Lossy round-trip for typed attributes; numeric comparisons need casts | **Resolved** (PLAN step 6) |
| [R-08](#r-08) | Metric temporality stored but not normalized; other metric semantics undefined | Incorrect query results if users mix temporalities | Mitigated (semantics and reference SQL defined, step 10; query functions, step 23) |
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
| [R-25](#r-25) | Metric series identity incomplete and untyped | Distinct metric streams can share a `series_id` | **Resolved** (PLAN step 8) |
| [R-26](#r-26) | Scope attributes missing on spans/metrics; `schema_url` and dropped counts omitted | Irreversible loss of OTLP fields once the WAL is reclaimed | **Resolved** (PLAN step 7) |
| [R-27](#r-27) | Number points with the no-recorded-value flag are rejected | Valid OTLP staleness markers are lost and counted as rejected | **Resolved** (PLAN step 9) |
| [R-28](#r-28) | No process-wide memory budget | Process RSS is not bounded under mixed load; risk of OOM | Open (PLAN step 13) |
| [R-29](#r-29) | OTLP/HTTP error bodies are not `google.rpc.Status` | Violates an OTLP spec MUST; clients cannot parse error details | **Resolved** (PLAN step 11) |
| [R-30](#r-30) | No explicit schema/format version contract | Upgrades and rollbacks have no defined reader rules | Mitigated (PLAN step 4 done; migrations deferred by decision) |
| [R-31](#r-31) | Query snapshots are taken per table scan | A cross-table query may see tables at different points | Open (PLAN step 22) |
| [R-32](#r-32) | `wal_sync = interval` makes unsynced data visible | Queries can return rows that an OS crash or power loss removes | Accepted (documented) |
| [R-33](#r-33) | Ingest throughput regression after milestone 3B and the WAL watermark, not yet attributed | 7-52% lower in-process ingest throughput; up to ~50% more CPU per record | Open (PLAN step 12) |
| [R-34](#r-34) | Compaction merged inputs without checking their checksums | A corrupt segment that still decodes was rewritten under a new, valid checksum, hiding the corruption from `verify` | **Resolved** |
| [R-36](#r-36) | A compaction round blocks flushes; admission rejects only after conversion (measured: kept) | Under sustained load memtables reach their limit and ingest stops for tens of seconds; retries burn CPU | Open (PLAN steps 13, 15) |
| [R-37](#r-37) | Startup treated missing metadata as absent state | A deleted `MANIFEST`, a lost first unreclaimed WAL segment, or a lost `wal/` directory silently lost acknowledged rows | Mitigated (all three refused; residual: losses before the first start after upgrading, a foreign `wal/`, `MANIFEST` and `wal/` lost together with no segments) |
| [R-38](#r-38) | Cancelling a maintenance caller released the manifest lock while its worker still ran | A cancelled compaction's merge overwrote a segment a later flush had published (wrong file under a valid manifest entry) | **Resolved** |
| [R-39](#r-39) | A WAL failure did not wake commit waiters | A flush waiting for a record whose write failed hung forever, holding the manifest lock, and graceful shutdown hung behind it | **Resolved** |
| [R-35](#r-35) | Parquet decoder spins, panics or requests gigabytes on some malformed files | Without a checksum check first, a corrupt segment could stall or crash a query or the process | Mitigated (all segment reads check the CRC first; upstream decoder unchanged) |

## Details

### R-01

- **Risk:** WSL2 virtual disk may not honour `fsync` like bare metal;
  power-loss durability is untested on real hardware.
- **Mitigation / next step:** run crash tests with dm-flakey/LazyFS or real
  power-cut on bare metal (milestone 6, PLAN step 27).

### R-02

- **Risk:** corruption inside the synced region of the **last** WAL segment
  is treated as a torn tail and truncated, not reported.
- **Original plan:** PLAN step 1 (milestone 3A). A sidecar updated only at
  rotation/checkpoint is **insufficient**: records acknowledged after the
  last update would sit outside the persisted watermark. The fix had to
  specify crash ordering, watermark corruption, a failed sync, and rotation.
- **Resolution:** a durable synced watermark, `wal/SYNCED`
  (`crates/vraxelith-wal/src/watermark.rs`; ADR-0002;
  `docs/design/storage-engine.md`):
  - two checksummed slots in separate 4 KiB blocks, updated alternately;
  - per group commit: write records, `fdatasync` segment, write slot,
    `fdatasync` watermark, then acknowledge;
  - recovery reports an invalid record or missing bytes below the watermark
    as `WalError::Corruption` and truncates only above it;
  - a failed watermark write/sync poisons the WAL;
  - recovery is conservative: it fails whenever it cannot prove that
    discarded data was never acknowledged (rules below).
- **Second review:** the first version fell back silently to the older slot
  when the newest `SYNCED` slot was invalid, and truncated an invalid tail.
  It cannot tell an interrupted watermark update from damage to a committed
  watermark, so acknowledged records could be truncated (reproduced: ack 2
  records, damage newest slot + 2nd record -> startup succeeded, 1 record
  kept, 30 bytes truncated). Fixed:
  - each slot is empty (all zero), valid, or damaged; a damaged slot no
    longer falls back silently (final rule: third review, below);
  - WAL segment `FORMAT_VERSION` bumped 1 -> 2 ("written by a
    watermark-aware build"; readers accept 1..=2). `SYNCED` missing or never
    written while a format-2 segment holds data -> `WalError::Corruption`;
    the file is never recreated before this check;
  - only a WAL whose segments are all format 1 falls back to tail
    truncation, with a warning; `SYNCED` is then created.
  - Deleting `SYNCED` is no longer a workaround for a current WAL.
- **Third review:** found the remaining case. Ack 2 records, damage the
  newest `SYNCED` slot, truncate the WAL exactly after record one (a record
  boundary) -> the log after the older slot looked valid, so startup
  succeeded and record two was lost. Valid records after the remaining slot
  do not prove the log is complete. Fixed:
  - `watermark::read` returns only `Missing`, `NeverWritten` (all zero) or
    `Exact(w)`;
  - any damaged written slot (one or both) -> `WalError::Corruption` ("a
    written slot of the synced watermark is damaged; recovery cannot prove
    which acknowledged WAL records exist"). No automatic override exists;
    operators treat it as storage corruption and restore from backup;
  - rationale: each slot is 44 bytes inside one sector-aligned 4 KiB block,
    so a crash during an update does not tear it on devices with atomic
    sector writes (the assumption PostgreSQL makes for `pg_control`); a
    damaged slot therefore means corruption. The two alternating slots make
    a torn update on devices without atomic sector writes detected (startup
    refused: an availability cost, no silent loss) rather than misread.
- **Tests:**
  - `corrupt_last_acknowledged_record_in_active_segment_is_an_error` (the
    acceptance test);
  - property tests `truncation_is_recovered_above_the_watermark_and_reported_below`
    and `bit_flip_in_acknowledged_records_is_reported`;
  - `watermark_pointing_at_a_missing_segment_is_an_error`;
  - `damaged_newest_watermark_slot_and_damaged_tail_is_an_error` (the
    second reviewer's reproduction),
    `damaged_watermark_slot_is_refused_even_when_the_log_looks_intact`,
    `damaged_watermark_slot_and_truncation_at_a_record_boundary_is_an_error`
    (the third reviewer's reproduction);
  - `lost_watermark_file_in_a_current_wal_is_an_error` (deleted and
    all-zero cases), `legacy_wal_without_watermark_falls_back_to_tail_truncation`
    (format-1 segment);
  - unit tests `states_missing_never_written_and_exact`,
    `slots_alternate_and_newest_wins`,
    `any_damaged_slot_is_corruption`;
  - failpoint `wal-watermark-sync` in
    `io_failures_poison_the_wal_and_recovery_keeps_acked_records`.
- **Residual:** one extra small `fdatasync` per group commit. (benchmark of
  the watermark cost: see BENCHMARKS.md) Power loss on real hardware is
  still untested (R-01).

### R-03

- **Risk:** WAL replay re-runs the OTLP->Arrow converter; any change to
  conversion rules changes replayed rows.
- **Mitigation:** `converter_version` in payload; replay refuses unknown
  (newer) versions as corruption. Converter changes must bump
  `CONVERTER_VERSION`; old logic is **not** kept for replay.
- **Milestone 3B:** `CONVERTER_VERSION` is now 2.
- **Second review:** replaying converter-v1 WAL requests with converter v2
  could accept records v1 rejected (e.g. a no-recorded-value point),
  changing the acknowledged dataset. Policy now:
  - payloads with an older converter version (1) are refused with
    `Error::IncompatibleSchema` ("Recover with the build that wrote it
    (shutting it down cleanly flushes the WAL), or start from an empty data
    directory.");
  - the old build must drain its WAL before an upgrade (clean shutdown
    flushes);
  - the in-place schema upgrade of a data directory without segments is
    persisted only after every WAL payload decoded with the current
    converter version.
- **Third review:** `Engine::open` called the mutating `Wal::open` (new
  segment `00000000000000000002.wal` in format v2, watermark update) before
  the converter check, so a refused start changed the WAL, and format-2
  segments are unreadable by the old build. Fixed:
  - a read-only startup preflight runs first: load `MANIFEST`, check the
    table schema version (`check_schema_version` no longer writes), and
    `check_wal_replayable` (scans every WAL segment via
    `vraxelith_wal::segment_bases` + `scan_segment`, decodes each payload,
    returns `IncompatibleSchema` for any converter-version-1 record);
  - only then does recovery mutate anything (`MANIFEST.tmp` removal, orphan
    removal, `Wal::open`, replay, schema upgrade);
  - a refused start leaves the data directory byte-identical (every file
    name and byte, except `LOCK`, created if missing), so the previous build can still open
    it.
- **Tests:** `converter_versions_on_replay` (unit),
  `wal_written_by_an_older_converter_is_refused_not_reinterpreted` (builds
  a directory exactly as the previous build leaves it: table schema 1,
  format-1 WAL segments with a mixed request incl. a staleness marker, no
  `SYNCED`, a `MANIFEST.tmp` crash leftover -> `IncompatibleSchema`; then
  the full file tree is byte-identical, every WAL segment is still format 1
  and scans cleanly, and no `SYNCED` was created; the test fails with the
  preflight disabled),
  `empty_data_directory_with_old_schema_version_is_upgraded` (a truly empty
  v1 directory still upgrades).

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
- **Resolution:** PLAN step 6, table schema version 2
  ([ADR-0008](docs/adr/0008-typed-attributes.md)). Every attribute map has a
  sibling `Map<Utf8,UInt8>` type map holding only non-string entries; logs
  have `body_type`. Values are stored as lossless text, nested values as
  OTLP/JSON. Numeric comparisons still need casts on the text value.
  Tests: `logs_preserve_types_body_and_resource_scope`,
  `spans_preserve_types_and_resource_scope`,
  `metrics_preserve_types_metadata_and_resource_scope`, and
  `typed_and_complete_rows_survive_flush_compaction_and_recovery`.
  Field list:
  [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).

### R-08

- **Risk:** metric temporality is stored but not normalized; aggregating
  delta and cumulative series together gives wrong answers. More generally,
  query semantics for metrics are undefined.
- **Mitigation (done, PLAN step 10):**
  [`docs/design/metrics-semantics.md`](docs/design/metrics-semantics.md)
  defines the expected answers for counter resets, gaps, overlapping
  writers, duplicate timestamps, out-of-order points, staleness,
  explicit-bucket histogram aggregation and mixed temporalities. It gives a
  reference SQL query for each, plus queries that report gaps, overlaps
  and conflicts. Tests: `crates/vraxelith-query/tests/metrics_semantics.rs`
  (the queries are read from the document).
- **Residual:** users must use these queries themselves; plain `SUM` over
  the stored values still gives wrong answers. Exponential histograms have
  a merge rule but no reference query. Answers for a window can change
  when late points arrive. Overlapping writers with the same or no start
  time are only partly detectable.
- **Next step:** PLAN step 23 (milestone 5): metric query functions on top
  of these semantics (increase, rate, temporality conversion, histogram
  merges including exponential histograms).

### R-09

- **Risk:** trace filters are loaded lazily and never evicted.
- **Mitigation / next step:** LRU cache with byte budget, or global
  trace-id index (ADR-0004 follow-up).

### R-10

- **Risk:** no per-tenant ingest quotas or fair scheduling; one tenant can
  fill the shared memtable budget.
- **Measured (2026-12-05, `bench-results/2026-12-05-memory-baseline/`).**
  - **Cross-tenant refusals.** While a noisy tenant burst at 300,000
    records/s, a steady tenant at 5,000 records/s was refused on 7.0-8.8%
    of its requests, holding at most 78 MiB of the 1 GiB limit.
  - **Flush stall under pressure** (isolated probe). Reaching the limit
    never makes a memtable due. When every stream is below the per-stream
    flush threshold, admission refuses until a memtable ages out (up to
    5 min).
  - **Design for review:** per-tenant floors with pressure freezing
    (`docs/design/memory-budget.md`).
    - Revision 2 adds one admission rule for every batch, demand
      registration and expiry, and a testable progress condition.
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
- **Resolution:** PLAN step 8, `series_id` v2 (table schema version 2): a
  typed hash over resource attributes and schema URL, scope name, version,
  attributes and schema URL, metric name, point type, unit, temporality,
  monotonicity and point attributes (attribute sets as unordered sets).
  Description and metadata are not identifying. All inputs are stored as
  columns, so a collision can be resolved by grouping on them.
  Definition: [`docs/design/data-model.md`](docs/design/data-model.md#series-id).
  Test: `series_id_covers_every_identifying_property`.

### R-26

- **Risk:** information is lost irreversibly at conversion:
  - scope attributes are stored for logs but not for spans and metrics;
  - resource and scope `schema_url` are not stored;
  - resource and scope `dropped_attributes_count` are not stored.

  Once the WAL is reclaimed, a later schema upgrade cannot reconstruct them.
- **Resolution:** PLAN step 7, table schema version 2. Every table ends
  with the same resource and scope columns: attributes (typed), dropped
  counts, schema URLs, scope name and version. Metrics also store
  `Metric.metadata`. Still omitted: `Resource.entity_refs` (development
  status in OTel). Verified through flush, compaction and recovery by
  `typed_and_complete_rows_survive_flush_compaction_and_recovery`
  (PLAN step 5). Field list:
  [`docs/design/otlp-preservation.md`](docs/design/otlp-preservation.md).

### R-27

- **Risk:** the number-point converter rejects points with no value without
  checking the no-recorded-value flag, so valid OTLP points (for example
  staleness markers) are counted as rejected and lost.
- **Resolution:** PLAN step 9. Points with the no-recorded-value flag are
  stored for all point types, with all value fields null; histogram bucket
  validation is skipped for them; `flags` and exemplars are kept. Test:
  `no_recorded_value_points_are_stored_not_rejected`. Query semantics for
  staleness are in `docs/design/metrics-semantics.md` (R-08, PLAN step
  10).

### R-28

- **Risk:** memory limits are per component, not process-wide.
  - Query pools alone default to 16 x 512 MiB = 8 GiB, before memtables,
    decoding, results, trace filters and maintenance.
  - Compaction is bounded by compressed input bytes, not decoded memory.
- **Measured (2026-11-21, `bench-results/2026-11-21-sustained/`):** under
  sustained mixed ingest and queries with glibc defaults, process RSS grew
  about 45 MB/s at 25,000 records/s and stayed at 5 GB after load stopped,
  while live heap was mostly 0.2-1 GB (72 MB after load). One compaction
  merge of 15 MB of highly compressible input raised live heap from about
  2 to 14 GB. With `MALLOC_ARENA_MAX=2`, RSS stayed at 3.6-5.9 GB at 50,000
  records/s, at about twice the CPU per record.
- **Isolated merge (2026-11-22, `bench-results/2026-11-22-compaction/`):**
  one captured logs merge of 14.7 MB of Parquet (9.1M rows) decoded to
  4.7 GB of Arrow (320x) and peaked at 13.0 GB of live heap in 37 s:
  decoded batches, the concatenated batch and the sorted batch are all
  alive at once. The compressed-byte input cap does not bound this.
  Merges now release the decoded batches after concatenation (peak
  8.8 GB on the same capture); memory still scales with decoded input.
  Rerun under sustained load (`bench-results/2026-11-22-sustained-2cf6a66/`):
  with glibc defaults RSS still grows about 35 MB/s at 25,000 records/s
  with live heap near 170 MB, reaching 16 GiB at 455-506 s; allocator
  retention is the first limit in the production configuration.
- **Server vs in-process at 25,000 records/s (2026-11-22,
  `bench-results/2026-11-22-r28/`):** the production server (OTLP/gRPC from
  a separate generator) grows like the in-process harness: 21 MB/s to
  11.3 GB in 480 s, with 5.3 GB still resident after 120 s idle. The
  generator stays below 85 MB.
  - All of the server's growth (in-process: 99%) is resident glibc
    secondary-arena heaps, 62 to 203 of them.
  - In-process `mallinfo2`: 14.6 GB free inside arenas and 0.29 GB in
    use. The memory is retained free memory, not live data; it grows in
    steps during compaction peaks of about 2.4 GB live heap.
  - A diagnostic `malloc_trim(0)` every 10 s kept RSS at 0.35-3.6 GB.
    It cost about 4% CPU, with calls of 130 ms median and 0.4 s max.
  - `MALLOC_ARENA_MAX=2` still grows about 6 MB/s at about twice the CPU.
  - Trim in the server and server live bytes are not yet measured.
- **Server trim after compaction (2026-11-22,
  `bench-results/2026-11-22-r28-server-trim/`):** three alternating runs per
  arm, diagnostic build. `malloc_trim(0)` after each compaction round that
  merged cut median server RSS from 12.6 to 0.56 GB at end of load, 4.3 to
  0.41 GB after idle, and 13.0 to 5.0 GB at peak.
  - Cost: about 3% server CPU per record.
  - Trims took 195-346 ms on a blocking thread, with no acknowledgement
    gap above 100 ms (the logging threshold) around them.
  - Flushes: no memtable became due during a trim, but 27 of 57 trims
    started while a memtable was already waiting behind the compaction
    round. Each added its full duration to that wait.
  - At 50,000 records/s (`bench-results/2026-11-22-r28-server-trim-50k/`):
    - All three off runs hit the 16 GiB guard at 304 s. With trimming,
      RSS at 304 s was 3.7-4.3 GB, and all three runs completed, returning
      to 0.37-0.65 GB after idle.
    - Over the common 304 s, CPU, retries and per-second latency were
      unchanged.
    - Flush penalty: about two thirds of trims added their full
      0.33-0.40 s (up to 1.06 s after long rounds) to a flush already
      waiting on compaction.
    - Merges still peaked at 11-15.6 GB.
  - Peak memory is still the compaction working set.
  - Not enabled by default.
- **Trim after compaction with streaming logs compaction (2026-11-23,
  `bench-results/2026-11-23-trim-streaming-50k/`).** Three 50k pairs, with
  the production scheduler in both arms:
  - **Without trim:** RSS grows 10-13 MB/s through steady load to
    14.8-15.6 GB, and stays at 4.7-5.3 GB after idle.
  - **With trim:** peak 4.9-5.3 GB; the floor after each trim is about
    1 GB; 0.4-0.5 GB after idle.
  - **Cost:** about 2% CPU and a few milliseconds of query p99. Up to
    0.43 s is added to an already-due flush in about two thirds of trims.
  - **Decision:** promote, Linux/glibc only, with a due flush run before
    the trim, in a separate change. Peak memory is still not bounded.
- **Promoted (2026-11-23, `d35e69e`).** After a round that merged, the
  engine flushes any memtable that became due, then calls
  `malloc_trim(0)`.
  - **Switch and metrics.** On by default on Linux/glibc, with
    `storage.compaction_malloc_trim` to disable it. Metrics:
    `malloc_trims` and `malloc_trim_micros`.
  - **Ordering A/B** (`bench-results/2026-11-23-trim-order-50k/`).
    Flushing first cut the trims that delayed a memtable due during the
    round from 22-24 to 2-7 per run. Those remaining had become due during
    the pre-trim flush, with waits of at most 4.3 s against up to 22 s.
    Memory, CPU and latency were the same.
  - **Still open:** peak live memory in a round and process-wide budgeting.
- **Memtable limit enforced under concurrent ingestion (2026-11-24, PLAN
  step 13).** The early capacity check ran outside the ingest-order lock,
  so concurrent requests that each fit could all be admitted and overshoot
  `memtable_hard_limit_bytes`. The final check now runs under that lock
  with the converted batch size, before WAL submission
  (`tests/admission.rs`). This bounds only buffered memtable bytes: not
  temporary decode/conversion allocations, query memory, or live merge
  memory.
- **Merge memory under sustained Collector load (2026-11-25,
  `bench-results/2026-11-25-compaction-backlog-75k/`).** In 30-minute runs
  through the Collector, level-3 span and metric merges (which do not use
  the streaming merge) coincided with RSS rises of 8-11 GB in 20 s.
  - Peak server RSS: 13.4 GB at 50k, 11.1 GB in one 75k run.
  - The other 75k run crossed the 16 GiB guard during a level-3 metrics
    merge.
  - Such merges also hold the manifest lock for 25-55 s, delaying flushes
    until memtables reach `memtable_hard_limit_bytes`.
- **Offline level-3 metrics merge (2026-11-25,
  `bench-results/2026-11-25-metrics-merge-offline/`).** A captured merge
  comparable to the one that crossed the guard: 9.4 MB of Parquet,
  10.66 M rows, 99.7% exact duplicates.
  - The production in-memory path peaked at 10.3 GB of live heap and 12.2
    GB of RSS in 43 s: decoded inputs plus the concatenation, then the
    concatenation plus the sorted copy.
  - The existing streaming merge, called directly as a diagnostic, used
    359 MB in 17.4 s, with equivalent output (same rows and values, same
    sort keys at every position).
  - Production still uses the in-memory path for metrics and spans.
- **Streaming metrics compaction, diagnostic A/B (2026-11-25,
  `bench-results/2026-11-25-stream-metrics-ab/`).** Production default
  unchanged.
  - With metrics merges streamed, level-3 metrics merges raised RSS by at
    most 1.5 GB, against 6.0-14.5 GB in memory.
  - Level-3 spans merges, still in memory, raised RSS by 7.5-11.1 GB in
    20 s. That caused one guard stop in each arm.
  - Correctness checks on low-duplication metrics passed. Spans remain the
    unbounded merge.
- **Metrics compaction streams (2026-11-25, `bench-results/2026-11-25-stream-metrics-ab/`).**
  `merge_segment_files` now routes metrics through the streaming merge, as
  logs. Spans keep the in-memory merge, which still decodes all inputs at
  once.
  - The production route reproduces the diagnostic streaming outputs byte
    for byte on both saved fixtures. On the captured level-3 merge: 359 MB
    and 16.6 s, against 10.3 GB and 43 s before.
  - **Still open:** span merges (7.5-11.1 GB rises at 75k), streaming
    buffers that grow with the input count, and process-wide budgeting.
  - The 75k verdict is unchanged: not met.
- **Offline level-3 spans merge (2026-11-25,
  `bench-results/2026-11-25-spans-merge-offline/`).** A captured merge
  comparable to the guard stops: 14.5 MB, 11.25 M rows.
  - In memory: 10.35 GB of live heap and 12.7 GB of RSS, 44-46 s.
  - The existing streaming merge, run only in the probe: 404 MB and 18 s,
    with byte-identical output and every trace retrievable.
  - Spans still merge in memory in production.
- **Streaming spans, diagnostic A/B at 75k (2026-11-26,
  `bench-results/2026-11-26-spans-stream-ab/`).**
  - Large span merges raised RSS by at most 2.3 GB streaming, against
    5.1-14.7 GB in memory. Peak server RSS was 5.3-7.6 GB, against 10.4
    GB and one guard stop.
  - Low-duplication offline checks passed.
  - Default unchanged. R-28 stays open: there is still no process-wide
    budget, and logs merges now cause the largest rises (up to 3.2 GB).
- **Spans compaction streams (2026-11-26; promotion evidence in
  `bench-results/2026-11-26-spans-stream-ab/promotion/`).** Every signal
  now merges through `stream_merge::merge_streaming`; the in-memory merge
  remains only as a benchmark reference.
  - **Decision:** span streaming is the default.
  - **Recorded as is:** the predeclared 2.0 GB server-RSS criterion for
    large span merges failed. One merge rose 2.3 GB, against 5.1-14.7 GB
    in memory.
  - **Recorded as is:** sustained 75k was not met.
  - **Still open:** R-28 (no process-wide budget; compressed inputs held
    whole; logs merges raise RSS by up to 3.2 GB) and R-36.
- **Peak RSS at sustained 75k (2026-11-29,
  `bench-results/2026-11-29-r28-peak-rss/`).** One instrumented run
  (counting allocator, `mallinfo2`, RSS by backing, trim and round events
  on one clock).
  - The 10-12 GB peaks are freed glibc memory that stays resident between
    trims, not live allocations: at a 12.1 GB peak, live was 0.33 GB
    (at most 1.2 GB in the gap).
  - The next trim returned 10.6 GB in 1.3 s. File-backed memory stayed
    at 77 MB.
  - Trims run only after a compaction round, and the peak fell in the
    longest round (139.5 s, 154 s without a trim).
  - No allocation was attributed to a subsystem.
- **Fallback trim during compaction rounds (2026-11-29,
  `bench-results/2026-11-29-trim-fallback-75k/`, ABBA at 75k).**
  - **What it does.** While a round is merging, the engine also trims 10 s
    after the last trim, including during one long merge.
  - **Measured.** Peak RSS fell from 10.9-11.4 GB to 4.2-4.4 GB, and the
    longest gap between trims from 133-153 s to 16 s. CPU per record,
    ingest and query p99, flush delay and acknowledgement gaps showed no
    regression, and delivery was exact.
  - **Now the default** on Linux/glibc (`storage.compaction_malloc_trim_fallback`,
    `"off"` for round-end only). `compaction_malloc_trim = false` still
    disables both trims.
  - **R-28 stays open.** This bounds how long freed memory stays resident,
    not live memory: there is still no process-wide budget.
- **Mitigation / next step:** PLAN step 13: a shared memory budget with
  admission control and tenant allocations underneath (with R-10); bound
  decoded compaction memory, not just compressed input; choose allocator
  settings (or allocator) by measured RSS. Smallest supported first
  change: release free allocator memory after maintenance rounds
  (`malloc_trim(0)` on glibc after a compaction round that merged; measured
  in the server, see above). This does not bound
  peak memory. Release gate on bounded RSS under
  concurrent ingestion, queries, compaction and backup.
- **Related fix (does not resolve R-28):** converted batches kept the
  Arrow builders' pre-allocated buffers (~1024 slots), so a 10-row OTLP
  request pinned ~100-340 KB in the memtable for ~4-5 KB of data (~40x).
  The converter now calls `shrink_to_fit` on every column; accounted memory
  per 10-row request dropped from 175-336 KB to 9-15 KB. Found when
  `concurrent_ingest_and_snapshots_are_consistent` exceeded its memtable
  budget.
- **Remaining gap:** a counting allocator shows real allocations are still
  ~1.3-1.6x the accounted size for ~50-row batches (per-batch fixed
  overhead: array metadata and nested field types). Memtables now fill to
  `memtable_flush_bytes` in (accounted) real bytes, so peak RSS can be
  higher than before the fix (BENCHMARKS.md, batch-50 runs).

### R-29

- **Risk:** OTLP/HTTP error responses use a custom JSON body
  (`{"error": "..."}`), but the OTLP spec says servers MUST return a
  protobuf `google.rpc.Status`.
- **Resolution:** PLAN step 11. Every 4xx/5xx response of `/v1/logs`,
  `/v1/traces` and `/v1/metrics` is a protobuf `google.rpc.Status`
  (`application/x-protobuf`), including framework errors (413 body limit,
  405). Status code and headers (`Retry-After`) are kept. Code mapping:
  [`docs/design/otlp.md`](docs/design/otlp.md). Test:
  `otlp_http_errors_are_google_rpc_status` (missing key, wrong role, JSON
  content type, bad protobuf, bad gzip, raw and decompressed body over
  limit, overload 503 + `Retry-After`, GET 405).

### R-30

- **Risk:** there is no explicit schema/format version contract. The
  versioned headers (WAL, manifest, trace filter) protect individual files,
  but Parquet `created_by` is only a producer string, and there are no
  supported-reader rules, migration fixtures or rollback tests.
- **Mitigation (done):** PLAN step 4, partially.
  - Version contract: `vraxelith_model::SCHEMA_VERSION = 2`; the manifest
    records `table_schema_version`, each segment entry `schema_version`
    (both absent => 1), and Parquet files carry `vraxelith.schema_version`
    metadata.
  - Reader rule: a build opens a data directory only if its
    `table_schema_version` equals `SCHEMA_VERSION`; a directory without
    segments is upgraded in place; otherwise open fails with
    `IncompatibleSchema`. Tests: `data_directory_with_another_schema_version_is_refused`
    (older and newer), `empty_data_directory_with_old_schema_version_is_upgraded`.
- **Mitigation (done, step 4):** compatibility fixtures from `4f3fb7b`
  (schema 1) and `aa1cc07` (schema 2), checked in both directions with the
  old builds (`scripts/compat.sh`) and as regression tests
  (`docs/compatibility.md`).
- **Residual:** no migrations (by decision: the only older format is
  pre-release schema 1, which cannot be migrated losslessly); version-1
  data directories with segments are refused. Fixtures come from commits,
  not releases; each format-changing release must add one. Builds before
  `aa1cc07` enforce no table schema version (they refuse newer directories
  only through the WAL format). Parquet `created_by` remains informational.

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

### R-33

- **Risk:** after milestone 3B (typed attributes, complete resource/scope
  columns, `series_id` v2), the synced watermark, and the memory-accounting
  fix, short in-process runs show ingest throughput 7-52% lower and CPU per
  record up to ~50% higher (BENCHMARKS.md, "Milestone 3B + WAL watermark").
  The runs are too short (0.3-0.7 s per phase) to attribute the cost.
- **Attribution (2026-11-21, PLAN step 12;
  `bench-results/2026-11-21-r33/`):** reproduced at -13% to -31% with
  phases of 2-44 s. The throughput loss is the watermark `fdatasync`: it
  runs after the data sync in every group commit (2.7 ms mean against
  5.8 ms on this WSL2 disk), and a diagnostic build without it restores the
  old throughput. At 32 writers, disabling the watermark sync increased
  throughput by 14-24% relative to the durable build (35-41% at 8
  writers); larger commit groups help explain the narrower gap. Neither
  build hit admission backpressure there, but both accumulated flush
  backlog during the short runs. CPU per record is 20-33% higher for
  spans and logs: matched profiles put the batch-50 increase mostly in
  conversion (per-request fixed cost of the 3B converter); at batch 500 it
  is spread over flush, conversion and WAL encoding, and identical work
  (request clone and drop) also got slower for an unidentified reason.
- **Next step:** reduce the cost of the second sync on the commit path
  without weakening the acknowledgement guarantee (for example, overlap or
  amortize it), measured on bare metal as well (R-01); reduce the
  converter's per-request fixed cost. Storage cost is unaffected (+0.7% bytes per span).
- **Related evidence (not an attribution):** the segment format benchmark
  (ADR-0009) measured Parquet segment encoding at 1.6-3.6 s of CPU per 1M
  rows on one thread, about 35% of it zstd for logs and spans. The flush
  path should be profiled as part of step 12. Lower zstd levels must be
  benchmarked rather than assumed to help; sorting, encoding, copies or
  fsync may dominate.

### R-34

- **Risk:** compaction decoded its input segments without checking them
  against the CRC32C recorded in the manifest. A corrupt input that still
  decodes (a bit flip in plain-encoded data, or a file replaced by another
  valid segment) was merged, and the output got a new, valid checksum, so
  `verify` could no longer detect the corruption. Found while triaging the
  fuzzing results (PLAN step 3).
- **Resolution:** compaction reads each input once, checks it against the
  manifest CRC and decodes from those bytes
  (`segment::read_parquet_verified`). A mismatch fails the compaction with
  `Error::Corruption` naming the file; nothing is published and the engine
  stays writable. Test: `compaction_refuses_an_input_that_does_not_match_its_checksum`.
- **Residual:** none for queries since R-35's mitigation: they check each
  segment's CRC before decoding it.

### R-36

- **Risk:** the maintenance loop runs flush and then a whole compaction
  round, and the round holds the manifest lock across all its merges, so
  no memtable can be flushed until it ends. Each merge decodes,
  concatenates and sorts its inputs in memory. Admission control checks the
  memtable limit only after converting a request, so every rejected retry
  converts it again.
- **Conversion before admission, measured (2026-12-04,
  `bench-results/2026-12-04-r36-admission/`): kept.**
  - **Cost.** A capacity-refused Collector-sized request costs 8.4-12.5 ms
    of server CPU. Conversion is 30-58% of that, and transport decoding
    (gzip, prost) is most of the rest.
  - **Cost per refused batch.** Conversion costs 3.5-4.8 ms per refused
    Collector-sized batch. Avoidable cores = refusals/s x that cost; the
    0.25-core threshold is reached at about 52-71 refusals/s.
  - **Modeled rate.** At 2/s, the sustained retry rate modeled from ten
    consumers retrying every 5 s, the saving is under 0.01 core.
  - **Observed rates.**
    - The saved 75k runs on the concurrent design had no refusals.
    - Older serialized runs refused roughly 4-6/s while at the limit,
      about 0.03 core.
  - **No exact early decision.** Capacity is charged on the accepted
    rows' Arrow bytes. Exact lower bounds reach only 8-36% of them, and
    computing them needs a pass over the records.
  - **The 2026-11-21 CPU burn** came from a client retrying every 5 ms.
    The remedy is retry pacing or fewer refusals, which are client-visible
    decisions.
- **Measured (2026-11-21, `bench-results/2026-11-21-sustained/`):** at
  100,000 records/s a 93 s compaction round (one 68 s merge) delayed
  flushes by up to 100 s after their memtables were due; memtables reached
  the 1 GiB limit and ingest stopped for about a minute, with about 9 cores
  busy on rejected retries. 50,000 records/s was stable.
- **Measured at a fixed 50,000 records/s from start (2026-11-22,
  `bench-results/2026-11-22-r28-server-trim-50k/`):** the server with glibc
  defaults and trimming after compaction kept memory low enough to run the
  full 480 s. In all three runs, compaction rounds of 42-56 s after about
  400 s (one logs merge alone took 44 s):
  - delayed flushes by up to 50-64 s;
  - filled memtables to the limit, starting backpressure at 445 s;
  - left the server without acknowledgements for up to 15 s.
  Per run: 2,358-40,790 retries, ingest p99 0.06-15.5 s. Rounds before
  304 s were at most 9.5-12.4 s in both arms. Runs without trimming
  stopped on the memory guard at 304 s, before these rounds.
- **Where those waits come from, and flush priority (2026-11-22,
  `bench-results/2026-11-22-r36-flush-priority/`).**
  - **Breakdown.** In the saved 50k timelines, 63-68% of long-wait time
    (waits of at least 2 s) was additional merges started after the
    memtable was due.
  - **Experiment.** A diagnostic switch made a round stop between merges
    (after at least one) once a flush was due, and flushed before
    trimming. Three runs per arm, same trim policy.
  - **Stalls removed.** Retries fell from 24,682-27,197 to 0 and
    acknowledgement gaps of 1 s or more from 11-15 s to 0. Ingest p99
    fell from 6.2-8.8 s to 42-85 ms.
  - **Long waits remain.** The longest flush wait only fell from 57-61 s
    to 36-44 s. 67-87% of what remains is a single in-progress logs merge
    (11-12 MB input, 35-42 s).
  - **Thin margin.** Peak memtable bytes stayed 6-16% under the
    backpressure limit.
  - **Progress.** Compaction caught up after the round (end-of-idle
    segments 23-32 vs 26).
  - **Next.** Bound or split that merge (decoded size or rows), or hold
    the manifest lock only for publication.
- **Offline streaming merge (2026-11-22,
  `bench-results/2026-11-22-stream-merge/`):** a benchmark-only k-way
  merge of the already-sorted inputs, tested on the captured 9.1M-row logs
  merge:
  - 14.6 s vs 33.7 s, and 410 MB vs 8.8 GB peak live heap (0.39 vs
    9.3 GB RSS);
  - byte-identical Parquet, the same full rows, sort order and
    trace-filter membership.
  Concat and sort disappear; Parquet encoding (7.5 s) remains.
- **Streaming logs merge in the server (2026-11-22,
  `bench-results/2026-11-22-stream-merge-server/`).** A 50k A/B with only
  logs compaction switched, flush priority and trim identical in both
  arms, three pairs:
  - **Primary question.** The longest time a due flush waited for an
    in-progress logs merge fell from 33.0-34.7 s to 11.3-11.6 s. Waiting
    behind other flushes fell from 4.7-5.5 s to 1.7 s.
  - **Other measures.**
    - Longest flush wait: 36-40 s down to 12-13 s.
    - Peak memtable: 900-952 MB down to 412-434 MB.
    - Peak RSS: 11.7-12.6 GB down to 4.7-5.2 GB.
    - No retries and no acknowledgement gaps of 1 s or more in either arm.
    - Fewer live segments after the drain: 18 vs 30-32.
  - **Input order check.** The streaming merge checks input sort order
    within and across batches. An out-of-order input with a valid CRC
    fails the merge before manifest publication, and the inputs stay live.
  - Diagnostic only; not enabled by default.
- **Logs compaction now streams (2026-11-23, `7e0ef45`,
  `bench-results/2026-11-23-logs-stream-merge/`).** Spans and metrics keep
  the in-memory merge.
  - **Wide fixture** (2.4M distinct rows with random trace ids, 462 MiB of
    Parquet): 1.18 GB peak heap vs 4.6 GB, 19 s vs 27 s, byte-identical
    output.
  - **Streaming memory** still follows the compressed input size (held
    whole for the CRC check) and batch rows times row width.
  - **50k smoke with production defaults:** the old server hit the 16 GiB
    RSS guard at 333 s. The new one completed 480 s, but its RSS still grew
    to 15.1 GB (allocator retention).
- **Flush priority between merges promoted (2026-11-24, `f657e85`,
  `bench-results/2026-11-24-flush-priority-50k/`).** Background compaction
  rounds stop before another merge once a flush is due, and the loop
  flushes at once. Explicit `compact()` is unchanged. At 50k, three pairs
  against `2bfa499`:
  - **Additional merges:** time a due flush spent behind them fell from
    45-75 s per run (up to 15 s for one flush) to about 1 s.
  - **Overall flush wait:** the longest fell from 17-19.5 s to 10-16 s.
  - **Peak memtable:** 344-458 MB against 524-547 MB.
  - **Compaction** still finished early in the drain.
  - **Still open:** the time a flush waits inside a single running merge,
    up to 13.7 s here.
- **Metrics merges stream (2026-11-25, A/B in
  `bench-results/2026-11-25-stream-metrics-ab/`, promoted after it).** At
  75k, the flush wait behind metrics merges in the first 1100 s fell from
  297 and 567 s to 126 and 72 s, and metrics merges took 6.9-16.6 s
  instead of 21-46 s. Waits behind spans and logs merges are unchanged,
  and memtables still reach their limit at 75k. Still open.
- **Streaming spans, diagnostic A/B (2026-11-26,
  `bench-results/2026-11-26-spans-stream-ab/`).** The flush wait behind
  spans merges fell from 787 and 1,392 s to 354 and 258 s. Waits behind
  logs merges are now the largest share, at 854-1,208 s. Memtables still
  reach the limit at 75k. Spans streaming is now the default (2026-11-26); still open.
- **Mitigation / next step:** PLAN steps 13 and 15: let flush run while a
  compaction round is in progress (or bound rounds by time and decoded
  size), parallelize flush, and admit or reject before converting (measured
  2026-12-04: not worthwhile, see above). Done
  (`bench-results/2026-11-22-compaction/`): a merge now releases its
  decoded batches right after concatenation; on the captured merge the
  peak live heap fell from 13.0 to 8.8 GB and the merge from 37-40 s to
  33 s, with byte-identical output. This bounds neither memory nor flush
  delay: under sustained load at 100,000 records/s (`MALLOC_ARENA_MAX=2`)
  a 94 s compaction round still delayed flushes by up to 119 s
  (`bench-results/2026-11-22-sustained-2cf6a66/`). A per-merge row cap would limit
  rows, not bytes, would not shorten a round of merges, and needs care
  in `pick_compaction` not to skip groups whose first segment is
  oversized. Measure
  again with realistic, less compressible data.

### R-35

- **Risk:** the `parquet` crate (59.3.2) can spend seconds of CPU rejecting
  some malformed files: fuzzing found a 14-byte file that takes 9.5 s and
  a mutated 10.5 KB segment that takes 12.8 s (docs/fuzzing.md, finding
  4). The footer's Thrift data declares a huge element count that is
  iterated without consuming input.
- **Mitigation (done):** every decoder of segment bytes checks the
  manifest CRC32C first, so a file damaged before its check never reaches
  the Parquet decoder. `verify` and compaction check the whole file on
  every run, open it once and decode that same file (tests:
  `verify_decodes_the_file_it_checked`,
  `compaction_refuses_an_input_that_does_not_match_its_checksum`); queries
  check each segment once per segment instance
  (`SegmentHandle::verified_file`) before reading even the footer, decode
  from that same open file, and fail with a corruption error on a mismatch
  (tests: `crates/vraxelith-query/tests/segment_checks.rs`). Also found by
  the same fuzz target: a 16 KB file that makes the decoder request an
  8.4 GB allocation (docs/fuzzing.md, finding 6), covered by the same check.
- **Residual:** a segment whose bytes match its manifest CRC but are
  malformed (a writer bug, or a deliberately crafted file with a matching
  manifest entry) still reaches the decoder. A segment modified in place
  after a query verified it in this process is read unverified by later
  queries (the check is per segment instance, not per read); `verify` and
  compaction check afresh and report it (test
  `corrupt_segment_is_detected_by_verify`). Report the inputs upstream.

### R-37

- **Risk:** startup reads a missing metadata file as "nothing there"
  instead of as damage.
- **Missing `MANIFEST` (fixed, 2026-11-24).** Reported by an independent
  review against `b04c0e1`: after a row was acknowledged, flushed to
  Parquet and its WAL record reclaimed, deleting `MANIFEST` made
  `Engine::open` treat the directory as fresh. It wrote an empty manifest
  and deleted the surviving Parquet file as an orphan; startup succeeded
  and the row was gone. Now, when `MANIFEST` is missing, `Engine::open`
  checks under the data-directory lock, before removing `MANIFEST.tmp`,
  writing a manifest, opening or truncating the WAL, or removing orphans:
  any file under `wal/` or `segments/`, or a `MANIFEST.tmp`, means an
  existing database, and startup fails with `Corruption` leaving every
  file unchanged. Restoring `MANIFEST` (for example from a backup)
  recovers. A fresh directory (at most the lock file and empty directories
  from an interrupted first open) still initializes. A first open that
  crashed while writing its first `MANIFEST.tmp` is also refused; deleting
  that temporary file allows a fresh start.
- **Tests (`crates/vraxelith-storage/tests/crash.rs`):**
  `missing_manifest_with_flushed_segments_is_refused_and_preserved` (the
  review's case; checks the row's WAL record is gone, then two refused
  opens with a byte-identical tree and no `MANIFEST`; restoring it
  recovers every row), `missing_manifest_with_wal_data_is_refused_and_keeps_manifest_tmp`,
  `fresh_directory_with_lock_file_and_empty_dirs_initializes`. With the
  new check disabled (the startup path before the fix), the first two
  opened as fresh databases; the first removed 14 segment and filter
  files as orphans.
- **Missing first unreclaimed WAL segment (fixed, 2026-11-24).** Reported
  by an independent review against `b04c0e1`: two acknowledged requests in
  separate WAL segments, nothing flushed, the first segment removed. WAL
  recovery checked continuity only between surviving segments, accepted
  the later one as the start, and returned one row instead of two. Neither
  `manifest.max_seq` nor per-stream `flushed_seq` can tell a lost prefix
  from a reclaimed one (two-stream fixture below). Fix
  (`docs/design/wal-start-record.md`, ADR-0002 "Start of the log"):
  - every `wal/SYNCED` slot (now version 2) records `start_base`, the first
    WAL segment that must exist;
  - reclamation (`Wal::reclaim_through`) runs on the WAL writer thread,
    serialized with group commits and rotation: it writes and
    `fdatasync`s a slot with the new start (under every sync policy)
    before unlinking, then syncs the directory. Equal or older requests
    are no-ops; if the slot cannot be made durable nothing is unlinked and
    the engine becomes read-only;
  - recovery (`vraxelith_wal::validate`, shared by `Wal::open` and the
    engine's read-only startup preflight) refuses a missing start segment
    with a corruption error before any file changes, and removes segments
    below the start (an interrupted reclamation);
  - the start moves at open only when no record remains at or after it;
    `min_next_seq` (from `manifest.max_seq`) beyond the end of a log that
    still holds records is refused instead of creating a gap. This makes
    such a directory, possible with `wal_sync = interval`/`never` after an
    OS crash (R-32), refuse to start; before, the first start succeeded
    and created a gap that a later start refused.
- **Tests:** `crates/vraxelith-storage/tests/crash.rs`:
  `missing_first_wal_segment_with_unflushed_records_is_refused` (review's
  case; before: 100 of 200 rows),
  `missing_needed_wal_segment_below_manifest_max_seq_is_refused` (two
  streams, `max_seq = 3` covers the surviving segment while seq 2 of
  another stream is needed; before: 400 of 460 rows; `MANIFEST.tmp`, a WAL
  temp file and an orphan segment are left in place; two refused opens,
  byte-identical tree), control
  `legitimately_reclaimed_wal_prefix_opens_with_every_row` (reclaimed
  prefix, empty last segment, start unchanged across reopens),
  `manifest_max_seq_beyond_the_wal_does_not_move_its_start`,
  `wal_reclamation_faults_are_fatal_and_lose_nothing` (failed watermark
  sync: nothing unlinked; crash after the start is durable, before the
  first unlink and part-way through). `vraxelith-wal/tests/wal.rs`: stale
  and equal requests, rotation after reclaim, v1 adoption, refused jump,
  recreated empty start segment. Mutation-checked: removing the refusal,
  unlinking before recording the start, or skipping the engine preflight
  each fails a test. Follow-up (`vraxelith-wal/tests/failpoints.rs`,
  `reclaim_failure_stops_later_reclaims_and_rotation_in_the_same_batch`):
  after a reclaim failure poisoned the WAL, a second reclaim queued in the
  same writer batch still wrote `SYNCED` and unlinked four segments, and
  the end-of-batch rotation still created a segment. Both now stop once
  the WAL is poisoned; every pending caller gets a result.
- **Upgrade and downgrade:** a version 1 `SYNCED` slot does not record the
  start, so the first start of this build adopts the first surviving WAL
  segment and records it. **A WAL prefix lost before that first start
  cannot be detected.** An older build reads a version 2 slot as damaged
  and refuses to start (checked with the `aa1cc07` build,
  `docs/compatibility.md`).
- **Lost `wal/` directory (fixed, 2026-11-24).** With every segment and
  `SYNCED` gone, startup read an empty WAL and continued at
  `max_seq + 1`. Reproduced on `ceb07b3`:
  `lost_wal_directory_with_acknowledged_unflushed_rows_is_refused` opened
  with 0 of 50 acknowledged rows (`max_seq = 0`, nothing flushed). A real
  backup legitimately has no `wal/`, so the manifest now records it
  (`docs/design/wal-required-record.md`):
  - envelope format 2 with an explicit boolean `wal_required`; format 1 is
    read as false and adopted;
  - `Engine::open` publishes `true` after `Wal::open` (WAL and a written
    `SYNCED` slot durable), before replay or serving; a failed publication
    fails the open; no later publication for it;
  - the read-only preflight refuses `wal_required` with `wal/` or `SYNCED`
    missing or `SYNCED` all zero, before any change (`segments/` is now
    created only after the preflight);
  - `Engine::backup` writes its copy with `false` and returns exactly that
    manifest; the source stays `true`.
- **Tests:** `crash.rs`
  `lost_wal_directory_with_acknowledged_unflushed_rows_is_refused`,
  `restored_backup_without_wal_opens_with_every_row` (restore, then a new
  unflushed write, then a lost `wal/` is refused),
  `lost_wal_directory_after_clean_shutdown_is_refused`,
  `missing_or_zeroed_synced_with_a_required_wal_is_refused`,
  `interrupted_wal_required_publication_fails_the_open_and_recovers`,
  `wal_required_is_published_once`,
  `version_1_manifest_is_adopted_on_first_open`; `manifest.rs` format
  unit test; `compat.rs`
  `current_build_adopts_a_manifest_format_1_database_written_by_ceb07b3`.
  Mutation-checked. Old builds (`ceb07b3`, `aa1cc07`, `4f3fb7b`) refuse
  format 2, also without `wal/`, unchanged and without creating a WAL
  (`docs/compatibility.md`).
- **Envelope version (fixed, 2026-11-24, on `d73e118`).** The envelope's
  `format_version` is outside the CRC. Changing only it from 2 to 1 made
  `load` apply the format 1 default (`wal_required = false`): with `wal/`
  removed, startup recreated the WAL and opened with 0 of 40 acknowledged
  rows. `load` now accepts only formats 1 and 2, requires the checksummed
  body's `format_version` to equal the envelope's before normalizing or
  applying legacy defaults, and refuses a format 1 body that carries
  `wal_required`. Test: `crash.rs`
  `envelope_version_disagreeing_with_the_body_is_refused` (two refused
  opens, surviving tree unchanged, no WAL created); the `manifest.rs` unit
  test now refuses a format 2 body under a format 1 envelope (and the
  reverse). Either check alone refuses the reproduction; disabling the
  agreement check fails the unit test.
- **Refusal wording:** a refused start preserves the database contents
  (manifest, segments, WAL) and creates no replacement WAL; `LOCK` may be
  created if it was missing (`acquire_lock` runs before the preflight).
- **Residual:**
  - a `wal/` lost before the first start of a build with this change
    (adoption) cannot be detected;
  - a `wal/` replaced by another database's WAL (would need a WAL identity);
  - `MANIFEST` and `wal/` lost together in a directory with no segments
    looks fresh;
  - deleting `wal/` after a clean shutdown is refused (conservative).

  Missing or truncated segment files that the manifest references are
  refused (size check at startup).

### R-38

- **Risk:** flush, compaction, retention and backup hold the manifest
  mutex across awaits on blocking workers that write segment files or the
  manifest. Dropping the caller's future at such an await (a cancelled
  `compact()`, or the server aborting its maintenance task) released the
  mutex while the worker kept running.
- **Found (2026-11-24, on `b1af5e3`):** `compact()` cancelled while its
  merge worker was paused before writing its output; a flush of the same
  stream then took the lock at once, reused the same `next_segment_id`,
  and published segment 4; the released worker then renamed its merge
  output over that file. `verify` reported "segment 4 has more than 18572
  bytes, manifest says 13668" (startup would refuse it). Paused before the
  merge's manifest rename instead, the flush also ran while the worker was
  paused (serialization released), but in that interleaving rows and the
  manifest checksum survived: the stale in-memory manifest rolled the
  merge back and the worker's late rename found no `MANIFEST.tmp`.
- **Resolution:** each of these operations runs on its own task
  (`Engine::run_owned`), which owns the manifest guard until the operation
  completes, including its in-memory updates. A cancelled caller only
  detaches. Residual: shutting down the Tokio runtime itself still cancels
  such a task at its next await; nothing else can then run on that runtime.
- **Tests:** `crates/vraxelith-storage/tests/crash.rs`
  `cancelled_compaction_cannot_overwrite_a_later_flush`,
  `cancelled_maintenance_compaction_cannot_overwrite_a_later_flush`,
  `cancelled_compaction_publication_cannot_race_a_later_flush`: pause the
  worker with a failpoint, abort the caller, start a flush, check that it
  does not complete while the worker is paused, release, wait (bounded)
  for both, then check unique segment ids, the manifest checksum, `verify`,
  and the exact acknowledged rows (multiset) before and after reopening.
  All three fail without the fix (removing only the maintenance wrapper
  fails the maintenance variant).

### R-39

- **Risk:** `Wal::wait_committed` slept on the committed-sequence watch,
  but poisoning the WAL only set a flag. A waiter for a record that was
  never committed was woken only by a later commit (none comes after a
  poison) or by dropping the WAL.
- **Found (2026-11-24, on `d2306f8`):** with the writer blocked inside a
  write, `wait_committed(6)` was parked (polled once, `Pending`); the write
  then failed. With the WAL still open, the waiter was never woken. A
  failure landing between the waiter's poison check and its sleep (failpoint
  `wal-wait-before-sleep`) left it waiting past the 5 s bound. In the
  engine, a flush waiting for such a record held the manifest lock forever:
  `flush` and a graceful `shutdown` behind it were each still waiting 10 s
  after the failure.
- **Resolution:** `Shared::poison` notifies the watch (`send_modify`, value
  unchanged) after setting the flag. A waiter that checked the flag before
  it was set has already marked the current value seen, so its sleep
  returns at once and the next check sees the poison. The committed
  sequence and waits for committed records are unchanged.
- **Tests:** `vraxelith-wal/tests/failpoints.rs`
  `parked_commit_waiter_is_woken_by_a_write_failure` (custom waker; WAL
  kept open), `write_failure_between_check_and_sleep_still_wakes_the_waiter`;
  `vraxelith-storage/tests/crash.rs`
  `flush_and_shutdown_waiting_on_a_failed_wal_write_finish_with_errors`
  (both finish with errors within 10 s). All three fail without the fix.
