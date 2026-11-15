# ADR-0002: WAL format, group commit, and the acknowledgement contract

* Status: Accepted (Phase 2)

## Decision

### Records

* One WAL shared by all streams.
* One record per accepted OTLP request, containing the re-encoded request, tenant, and
  ingest timestamp (`crates/vraxelith-storage/src/payload.rs`).
* Record framing (`crates/vraxelith-wal/src/format.rs`): a 24-byte header with
  * CRC32C over length/seq/kind/flags + payload,
  * length,
  * sequence number,
  * kind.
* Byte-level layout: `docs/design/storage-engine.md` Section 2, "WAL file format".

### Group commit and backpressure

* A single writer thread batches all queued records into one `write` and one
  `fdatasync` (group commit).
* Producers are bounded by an in-flight byte semaphore (backpressure).

### Acknowledgement contract

The policy is explicit in configuration.

| `SyncPolicy` | Acknowledge after |
|---|---|
| `Always` (default) | `fdatasync` |
| `Interval` | `write`; sync periodically |

### Failure handling

* Any failed `write`/`fsync` **poisons** the WAL and makes the engine read-only until
  restart. Reason: Linux may drop dirty pages after a failed `fsync`, so retrying could
  report false success.
* Recovery truncates an invalid suffix of the *last* segment only (torn writes of
  never-acknowledged records).
* These are reported as corruption:
  * invalid data in earlier segments,
  * sequence gaps between segments,
  * a missing segment.
* WAL payloads are replayed through the same deterministic converter.
  `converter_version` in the payload guards against silent changes.

```mermaid
stateDiagram-v2
  [*] --> Healthy: open and recover
  Healthy --> Healthy: write and sync succeed
  Healthy --> Poisoned: write or fsync fails
  Poisoned --> [*]: restart, recover from disk
  note right of Poisoned: engine is read-only
```

## Why store the OTLP request, not Arrow?

* The request is ~3-5x smaller than its Arrow form.
* The converter is deterministic given `(request, ingest_ns)`.
* The cost: re-running conversion on replay, and a dependency on converter determinism
  (RISKS R-03).

## Known limitation

We do not yet record the "last synced offset" separately. So corruption that lands
inside the already-synced region of the *last* segment is treated as a torn tail and
truncated rather than reported (RISKS R-02).
