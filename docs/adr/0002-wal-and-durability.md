# ADR-0002: WAL format, group commit, and the acknowledgement contract

* Status: Accepted (Phase 2); amended in milestone 3A (synced watermark, RISKS R-02)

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

* Any failed `write`/`fsync` - including a failed write or `fdatasync` of the synced
  watermark - **poisons** the WAL and makes the engine read-only until restart.
  Reason: Linux may drop dirty pages after a failed `fsync`, so retrying could report
  false success.
* Recovery truncates an invalid suffix of the *last* segment only, and only **above**
  the synced watermark (torn writes of never-acknowledged records). See
  [Synced watermark](#synced-watermark).
* These are reported as corruption:
  * invalid data in earlier segments,
  * sequence gaps between segments,
  * a missing segment,
  * in the last segment, an invalid record or missing bytes **below** the watermark.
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

## Synced watermark

Without it, corruption inside the already-synced region of the *last* segment looked
like a torn tail and was truncated rather than reported (RISKS R-02, now resolved).

### File

`wal/SYNCED` (8 KiB, `crates/vraxelith-wal/src/watermark.rs`) records how far the WAL is
known to be synced:

* Two 44-byte checksummed slots at offsets 0 and 4096, in separate 4 KiB blocks so one
  torn write cannot damage both.
* Slot fields: magic `VRXSYNC1`, counter, segment base, synced byte offset, last synced
  seq, CRC32C.
* Updates alternate slots; the reader takes the valid slot with the highest counter. An
  all-zero file means "never written".

Byte layout: `docs/design/storage-engine.md` Section 2.

### Ordering per group commit

```mermaid
sequenceDiagram
  participant P as Producers
  participant W as WAL writer thread
  participant S as Active segment
  participant M as SYNCED file
  P->>W: queued records
  W->>S: 1. write records
  W->>S: 2. fdatasync
  W->>M: 3. write next slot
  W->>M: 4. fdatasync
  W-->>P: 5. publish committed seq (acknowledge)
```

* The watermark never claims non-durable bytes: it is written only after step 2.
* Under `SyncPolicy::Always`, no record is acknowledged before a durable watermark
  covers it.
* Crash between steps 2 and 4: the previous slot is in force. The newer records are
  synced but were never acknowledged, so treating them as a tail is safe.
* A failure in step 3 or 4 poisons the WAL like a failed data `fsync`.
* `Interval` and `Never` also advance the watermark on each sync (so damage below it is
  detected), but acknowledgements do not wait for it (RISKS R-32 unchanged).

### Rotation and open

* Rotation: the old segment is synced (and the watermark advanced), the new segment is
  created, and the watermark moves to the new segment's start.
* Open: the previous last segment is fsynced before the watermark moves past it; the
  watermark is then set to the new active segment.

### Recovery rules

| On disk | Result |
|---|---|
| Invalid record, or file shorter than the watermark offset, **below** the watermark | `WalError::Corruption` (acknowledged records damaged / missing) |
| Invalid suffix **above** the watermark | Torn tail, truncated |
| Watermark names a segment newer than the last one on disk | `WalError::Corruption` |
| Both slots invalid (file not all zero) | `WalError::Corruption` |
| No `SYNCED` file (WAL from an older build) | Old behaviour: truncate invalid tail, with a warning; file created on open |

Decision flow and crash cases: `docs/design/storage-engine.md` Sections 6 and 7.

### Cost

One extra small `fdatasync` per group commit.
Measured together with the 3B changes, ingest throughput fell 7-52% in short
in-process runs; the share due to the watermark is not yet attributed (see
BENCHMARKS.md, "Milestone 3B + WAL watermark", and RISKS R-33).

### Alternative rejected

A watermark updated only at rotation or checkpoint is insufficient: records
acknowledged after the last update would sit outside it, so their corruption would
still be truncated.
