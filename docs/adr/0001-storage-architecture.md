# ADR-0001: Storage architecture — columnar segments with a Loom-style write path

* Status: Accepted (Phase 1)
* Context: `docs/requirements.md`, `docs/architecture-evaluation.md`, `docs/research/*`

## Decision

Adopt Candidate D: WAL → unsorted per-stream Arrow memtables → immutable,
sorted, time-partitioned Parquet segments published through an atomic
manifest; size-tiered compaction within partitions; retention by dropping
whole segments. No per-record index maintenance on the ingest path.

## Consequences

* (+) One physical format for all history; immutable files make backup,
  retention, and a future object-storage tier straightforward.
* (+) Recovery protocol is small: manifest + WAL replay above per-stream
  `flushed_seq` (see `docs/design/storage-engine.md`).
* (−) Data in memtables is scanned unsorted and uncompressed; memtable size
  and age are bounded to keep this cheap.
* (−) Flush does a sort; at P3 rates flush CPU must be measured.

## Alternatives

Candidates A, B, C in `docs/architecture-evaluation.md`; revisit conditions
are listed in §5 there.
