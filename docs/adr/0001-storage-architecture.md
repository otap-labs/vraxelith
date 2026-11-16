# ADR-0001: Storage architecture - columnar segments with a Loom-style write path

* Status: Accepted (Phase 1)
* Context: `docs/requirements.md`, `docs/architecture-evaluation.md`, `docs/research/*`

## Decision

Adopt Candidate D:

1. WAL ->
2. unsorted per-stream Arrow memtables ->
3. immutable, sorted, time-partitioned Parquet segments,
4. published through an atomic manifest.

Background work:

* size-tiered compaction within partitions;
* retention by dropping whole segments.

No per-record index maintenance on the ingest path.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  W[("WAL")] --> M["Unsorted per-stream<br/>Arrow memtables"]
  M -->|"flush: sort, partition"| S[("Immutable Parquet<br/>segments<br/>time-partitioned")]
  S -->|"atomic publish"| MF[("Manifest")]
  S -->|"size-tiered, within partition"| C["Compaction"]
  S -->|"drop whole segments"| R["Retention"]
```

## Consequences

Positive:

* (+) One physical format for all history. Immutable files make backup, retention, and
  a future object-storage tier straightforward.
* (+) Recovery protocol is small: manifest + WAL replay above per-stream `flushed_seq`
  (see `docs/design/storage-engine.md`).

Negative:

* (-) Data in memtables is scanned unsorted and uncompressed; memtable size and age are
  bounded to keep this cheap.
* (-) Flush does a sort; at P3 rates flush CPU must be measured.

## Alternatives

Candidates A, B, C in `docs/architecture-evaluation.md`. Revisit conditions are listed
in Section 5 there.
