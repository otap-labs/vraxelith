# ADR-0002: WAL format, group commit, and the acknowledgement contract

* Status: Accepted (Phase 2); amended in milestone 3A (synced watermark, RISKS R-02;
  conservative recovery and WAL segment format version 2 after the second review);
  amended 2026-11-24 (start of the log recorded in the watermark, RISKS R-37)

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
* Segment header: magic plus `FORMAT_VERSION` (now `2`; readers accept `1..=2`).
  Version 2 means "written by a watermark-aware build"; the record framing is
  unchanged.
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
* Poisoning wakes every `wait_committed` waiter, which then returns the poison error;
  waits for already committed records still succeed and the committed sequence is
  unchanged. (Before RISKS R-39, a waiter for an uncommitted record slept until the WAL
  was dropped.)
* Recovery truncates an invalid suffix of the *last* segment only, and only **above**
  the synced watermark (torn writes of never-acknowledged records). See
  [Synced watermark](#synced-watermark).
* Recovery is conservative: whenever it cannot prove that discarded data was never
  acknowledged, it fails with corruption instead of truncating.
* These are reported as corruption:
  * invalid data in earlier segments,
  * sequence gaps between segments,
  * a missing segment,
  * in the last segment, an invalid record or missing bytes **below** the watermark.
* WAL payloads are replayed through the same deterministic converter.
  `converter_version` in the payload guards against silent changes:
  * older version (e.g. 1 when `CONVERTER_VERSION` is 2) -> `IncompatibleSchema`;
  * unknown (newer) version -> corruption.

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
* Policy: a converter change bumps `CONVERTER_VERSION` and does **not** keep old logic
  for replay. Payloads of an older version are refused, because the new converter
  could accept records the old one rejected (e.g. a no-recorded-value point) and so
  change the acknowledged dataset. The old build must drain its WAL first (a clean
  shutdown flushes).
* The check runs in a read-only startup preflight (`check_wal_replayable`), before
  recovery mutates anything. A refused start therefore leaves every file name and byte
  of the data directory unchanged (except `LOCK`, which is created if missing), so the previous build can still
  open it (RISKS R-03).

## Synced watermark

Without it, corruption inside the already-synced region of the *last* segment looked
like a torn tail and was truncated rather than reported (RISKS R-02, now resolved).

### File

`wal/SYNCED` (8 KiB, `crates/vraxelith-wal/src/watermark.rs`) records how far the WAL is
known to be synced:

* Two checksummed slots at offsets 0 and 4096, in separate 4 KiB blocks so one torn
  write cannot damage both.
* Slot fields (version 2, 52 bytes): magic `VRXSYNC2`, counter, segment base, synced
  byte offset, last synced seq, start base (first WAL segment that must exist), CRC32C.
  Version 1 slots (44 bytes, magic `VRXSYNC1`, no start base) are still read; this build
  writes only version 2. See [Start of the log](#start-of-the-log).
* Updates alternate slots; the reader takes the valid slot with the highest counter.

Each slot is classified as:

| Slot | Meaning |
|---|---|
| empty | All zero: never written |
| valid | Magic and CRC32C check |
| damaged | Neither valid nor all zero |

`watermark::read` turns this into a `WatermarkState`:

| State | When |
|---|---|
| `Missing` | No `SYNCED` file |
| `NeverWritten` | File is all zero |
| `Exact(w)` | Every written slot is valid |
| (error) | Any written slot is damaged (one or both) -> `WalError::Corruption` |

A single damaged slot is refused even when the other slot is valid and the log after it
looks intact (see "Why a damaged slot is refused" below).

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
* A torn write in step 3 is only possible on a device without atomic sector writes. It
  leaves that slot damaged, and the next startup refuses (availability cost, no silent
  loss).
* A failure in step 3 or 4 poisons the WAL like a failed data `fsync`.
* `Interval` and `Never` also advance the watermark on each sync (so damage below it is
  detected), but acknowledgements do not wait for it (RISKS R-32 unchanged).

### Rotation and open

* Rotation: the old segment is synced (and the watermark advanced), the new segment is
  created, and the watermark moves to the new segment's start.
* Open: the previous last segment is fsynced before the watermark moves past it; the
  watermark is then set to the new active segment.
* Every slot write (open, rotation, group commit, reclamation) carries the current start
  base. A normal group commit still does one slot write and one `fdatasync`.

### Start of the log

The watermark bounds the end of the log; until RISKS R-37 nothing bounded its start.
`Wal::remove_through` deleted a prefix of segments, and at startup a correctly
reclaimed prefix looked the same as a lost one: recovery accepted the first surviving
segment as the start and silently dropped acknowledged records before it. Neither
`manifest.max_seq` (the highest sequence in any segment, not a bound below which
nothing is needed) nor per-stream `flushed_seq` (a lost record's stream is unknown) can
tell the two apart. Design and alternatives: `docs/design/wal-start-record.md`.

* **Record:** `start_base` in every version 2 slot: every record with a smaller sequence
  number is no longer needed, and the segment named `start_base` must exist.
* **Reclamation** (`Wal::reclaim_through(checkpoint)`, async): the storage engine
  computes `checkpoint` under `ingest_order` after the manifest containing those records
  is durable, releases the lock, and sends the request to the WAL writer thread, which
  serializes it with group commits and rotation:
  1. victims are the leading segments whose successor base is `<= checkpoint + 1` (never
     the active segment); a request that would not advance the start (equal or older)
     is a successful no-op with no slot write;
  2. write a slot with the last durable position and the new start, `fdatasync` it
     (under every `SyncPolicy`);
  3. unlink the victims, then `fsync` the WAL directory.

  If step 2 fails, nothing is unlinked; any failure poisons the WAL, and the engine
  becomes read-only (uncertain durability). Once poisoned, the writer does nothing more
  with the rest of its batch: later reclaims get the poison error (no slot write, no
  unlink) and the end-of-batch rotation is skipped; appends committed earlier in the
  batch keep their success.
* **Recovery** (`vraxelith_wal::validate`, read-only, shared by `Wal::open` and the
  engine's startup preflight): segments below the recorded start are leftovers of an
  interrupted reclamation (removed after all checks pass); the first remaining segment
  must be the start segment, otherwise `WalError::Corruption` ("required WAL segment
  ... is missing") with every file left in place. Exception: if the start segment is
  missing but it is also the watermark's segment and the watermark records no synced
  byte in it, it cannot have held an acknowledged record and is recreated.
* **Moving the start at open:** only when the WAL holds no record at or after the start
  and the caller's `min_next_seq` is beyond its end (then the start moves to
  `min_next_seq`; the slot is written before the empty segments are removed). If records
  remain, `min_next_seq` beyond the end is refused (corruption): moving the start could
  skip a needed record, and a gap could not be told from a lost segment.
* **Version 1 slots:** the start is unknown, so the first open adopts the first
  surviving segment (with a warning) and records it. A prefix lost **before** that
  first open cannot be detected. A build without this change reads a version 2 slot as
  damaged and refuses to start (downgrade is refused, not silently wrong).
* **Not covered:** loss of the whole `wal/` directory (segments and `SYNCED`) still reads
  as an empty WAL; detecting it needs a record outside `wal/` (RISKS R-37).

### Recovery rules

`SYNCED` is read (never created) before the segments are scanned, so a lost file is
detected rather than silently replaced.

| On disk | Result |
|---|---|
| `Exact`: invalid record, or file shorter than the watermark offset, **below** the watermark | `WalError::Corruption` (acknowledged records damaged / missing) |
| `Exact`: invalid suffix **above** the watermark | Torn tail, truncated |
| Watermark names a segment newer than the last one on disk | `WalError::Corruption` |
| Recorded start segment missing (unless empty and unsynced, see above) | `WalError::Corruption`; files unchanged |
| Segments below the recorded start | Removed (interrupted reclamation) |
| Version 1 slot newer than a version 2 slot | `WalError::Corruption` |
| `min_next_seq` beyond the end of a log that still holds records | `WalError::Corruption`; files unchanged |
| Any written slot damaged (one or both), whatever the log looks like | `WalError::Corruption` (1) |
| `Missing` or `NeverWritten`, and a format-2 segment holds data | `WalError::Corruption` (2) |
| `Missing` or `NeverWritten`, all segments format 1 (legacy WAL) | Truncate invalid tail of last segment, with a warning; `SYNCED` then created |

1. Error text: "a written slot of the synced watermark is damaged; recovery cannot prove
   which acknowledged WAL records exist". See the next section for why.
2. A watermark-aware build wrote that segment, so the file was lost, not legitimately
   absent: acknowledged records cannot be told apart from a torn tail. Deleting
   `SYNCED` is therefore not a way to force truncation.

Decision flow and crash cases: `docs/design/storage-engine.md` Sections 6 and 7.

### Why a damaged slot is refused

* Valid records after the remaining slot do **not** prove the log is complete. The third
  review round reproduced this: acknowledge 2 records, damage the newest slot, truncate
  the WAL exactly after record one (a record boundary). The log after the older slot
  looked valid, so the previous rule accepted it and lost record two.
* Each slot is 44 bytes inside one sector-aligned 4 KiB block. On devices with atomic
  sector writes (the assumption PostgreSQL makes for `pg_control`), a crash during an
  update does not tear a slot, so a damaged slot means corruption.
* Two alternating slots are kept so that, on devices **without** atomic sector writes, a
  torn update is detected (and refused) rather than misread.
* Operator action: treat it as storage corruption; restore from backup and investigate
  the disk. No automatic override exists.

### Cost

One extra small `fdatasync` per group commit.
Measured together with the 3B changes, ingest throughput fell 7-52% in short
in-process runs; the share due to the watermark is not yet attributed (see
BENCHMARKS.md, "Milestone 3B + WAL watermark", and RISKS R-33).

### Alternative rejected

A watermark updated only at rotation or checkpoint is insufficient: records
acknowledged after the last update would sit outside it, so their corruption would
still be truncated.
