# ADR-0002: WAL format, group commit, and the acknowledgement contract

* Status: Accepted (Phase 2)

## Decision

* One WAL shared by all streams; one record per accepted OTLP request,
  containing the re-encoded request, tenant, and ingest timestamp
  (`crates/vraxelith-storage/src/payload.rs`).
* Record framing: 24-byte header (CRC32C over length/seq/kind/flags + payload,
  length, sequence number, kind) — `crates/vraxelith-wal/src/format.rs`.
* A single writer thread batches all queued records into one `write` and one
  `fdatasync` (group commit). Producers are bounded by an in-flight byte
  semaphore (backpressure).
* `SyncPolicy::Always` (default): acknowledge only after `fdatasync`.
  `Interval`: acknowledge after `write`, sync periodically. The policy is
  explicit in configuration.
* Any failed `write`/`fsync` **poisons** the WAL and makes the engine
  read-only until restart (Linux may drop dirty pages after a failed
  `fsync`; retrying could report false success).
* Recovery truncates an invalid suffix of the *last* segment only (torn
  writes of never-acknowledged records); invalid data in earlier segments,
  sequence gaps between segments, or a missing segment are reported as
  corruption.
* WAL payloads are replayed through the same deterministic converter;
  `converter_version` in the payload guards against silent changes.

## Why store the OTLP request, not Arrow?

The request is ~3–5× smaller than its Arrow form and the converter is
deterministic given `(request, ingest_ns)`. The cost is re-running conversion
on replay and a dependency on converter determinism (RISKS R-03).

## Known limitation

We do not yet record the "last synced offset" separately, so corruption that
lands inside the already-synced region of the *last* segment is treated as a
torn tail and truncated rather than reported (RISKS R-02).
