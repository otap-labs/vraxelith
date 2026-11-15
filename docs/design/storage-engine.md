# Storage Engine Design

This document explains the single-node storage engine:

* the theory it relies on,
* the on-disk formats,
* the concurrency model,
* the crash-recovery protocol, with worked failure scenarios.

Code references are to `crates/vraxelith-wal` and `crates/vraxelith-storage`.

## Summary

* **Write path:** each accepted OTLP request becomes one WAL record (group-committed fsync),
  then an unsorted append to a per-(tenant, signal) Arrow memtable.
* **Visibility:** with the default `wal_sync = "always"`, rows become visible to queries
  exactly when they become durable. With `interval` (or the WAL-level `Never`), they
  become visible once written, before `fsync` (RISKS R-32).
* **Snapshots:** taken per table scan, not per query (RISKS R-31).
* **Flush:** frozen memtables are sorted into time-partitioned Parquet segments. The
  rename of `MANIFEST` is the commit point.
* **Compaction and retention:** size-tiered merges within a time partition; retention
  drops whole segments.
* **Synced watermark:** `wal/SYNCED` durably records how far the active WAL segment is
  synced. Recovery truncates a torn tail only above it; damage below it is reported as
  corruption (RISKS R-02, resolved).
* **Recovery:** check the table schema version, load the manifest, delete orphans,
  replay the WAL above each stream's `flushed_seq`.
* Every crash point in Section 7 is exercised by a test.

## Contents

1. [Background theory](#1-background-theory)
2. [Components and data layout](#2-components-and-data-layout)
3. [Write path](#3-write-path)
4. [Flush (memtable -> segment)](#4-flush-memtable---segment)
5. [Compaction and retention](#5-compaction-and-retention)
6. [Recovery](#6-recovery)
7. [Worked failure scenarios](#7-worked-failure-scenarios)
8. [Concurrency model](#8-concurrency-model)
9. [Memory bounds](#9-memory-bounds)

## 1. Background theory

### 1.1 Write-ahead logging

A database must not acknowledge a write until the write would survive a crash. Writing
every change in place durably is expensive (random I/O, several fsyncs).

A **write-ahead log** turns this into one sequential append:

1. The change is described in a log record.
2. The log is made durable.
3. The "real" data structures are updated later, lazily.

After a crash, replaying the log reconstructs any in-memory state that was lost.

Two facts about POSIX/Linux durability drive the details:

1. `write(2)` only copies data to the page cache. Data is durable only after
   `fsync`/`fdatasync` returns successfully on the file **and** - for newly created or
   renamed files - after the **parent directory** has been fsynced, because the
   directory entry is separate metadata.
2. If `fsync` fails, Linux may have already marked the failed pages clean and dropped
   the error. A second `fsync` can then succeed without the data ever reaching disk
   (the PostgreSQL "fsyncgate" discovery, 2018). The only safe reaction is to stop
   trusting in-memory state and recover from what is provably on disk.

**Group commit** amortizes the cost of `fsync`. While one fsync is in progress, new
records queue up; the next fsync covers all of them. Latency per request stays ~1
fsync, and throughput scales with batch size.

### 1.2 LSM trees and immutable segments

A log-structured merge tree (O'Neil et al., 1996):

1. buffers writes in memory (a *memtable*),
2. periodically writes the buffer out as an immutable sorted run,
3. merges runs in the background.

Its costs are expressed as amplification:

| Cost | Meaning | Typical value |
|---|---|---|
| **Write amplification** | Bytes written to storage per byte ingested | Leveled, fan-out T: ~ T x levels. Size-tiered: ~ number of tiers ~ log_T(N) |
| **Read amplification** | Runs consulted per lookup | |
| **Space amplification** | Stale/duplicate bytes kept before compaction | |

Telemetry is unusual:

* it is append-only (no updates or deletes of individual rows),
* it is mostly time-ordered,
* it is retained for a fixed period.

That makes **time-partitioned immutable segments** (Cassandra TWCS, Druid, Prometheus
blocks) a better fit than a general LSM. Compaction only merges segments within a time
partition (bounded write amplification), and retention drops whole partitions instead
of writing tombstones.

### 1.3 Columnar storage

Analytical queries touch few columns and many rows. Storing each column contiguously
lets a query read only the columns it needs (projection pushdown). It also lets
encoders exploit per-column regularity:

| Technique | Applies to |
|---|---|
| Dictionary encoding | Low-cardinality strings (service names, severity) |
| Delta encoding | Sorted timestamps |
| Run-length encoding | Sorted keys |
| General-purpose compressor (zstd) | On top of the above |

Per-chunk min/max statistics ("zone maps") let a scan skip chunks that cannot match a
predicate.

## 2. Components and data layout

```text
<data_dir>/
  LOCK                       exclusive flock held by the running engine
  MANIFEST                   checksummed JSON; the set of live segments
  wal/
    00000000000000000001.wal WAL segment, named by its first sequence number
    00000000000000004711.wal
    SYNCED                   synced watermark (8 KiB, two checksummed slots)
  segments/<tenant>/<signal>/
    0000000000000017.parquet immutable segment
    0000000000000017.tfilter trace-id filter sidecar (spans, logs)
```

Component overview:

```mermaid
flowchart LR
  C["OTLP client"] -->|"Export"| S["Server: auth, decode"]
  S -->|"convert + validate"| E["Engine.ingest"]
  E -->|"1 record"| W[("WAL")]
  E -->|"Arrow batch"| M["Active memtable<br/>per tenant+signal"]
  M -->|"freeze"| F["Frozen memtables"]
  F -->|"sort, partition, encode"| P[("Parquet segments")]
  P -->|"publish"| MF[("MANIFEST")]
  P -->|"merge"| K["Compaction"]
  Q["Query: DataFusion"] --> M
  Q --> F
  Q --> P
```

### WAL file format

Defined in `crates/vraxelith-wal/src/format.rs`. All integers are little-endian.

Segment header (32 bytes, once per WAL file):

| Bytes | Field | Type | Meaning |
|---|---|---|---|
| 0..8 | magic | [u8; 8] | `"VRXWAL\0\x01"` |
| 8..12 | format_version | u32 | `1` |
| 12..20 | base_seq | u64 | Sequence number of the first record |
| 20..28 | created_ms | u64 | Informational |
| 28..32 | header_crc | u32 | CRC32C of the preceding 28 bytes |

Record (24-byte header, then payload):

| Bytes | Field | Type | Meaning |
|---|---|---|---|
| 0..4 | crc | u32 | CRC32C of header bytes [4..24) followed by the payload |
| 4..8 | len | u32 | Payload length |
| 8..16 | seq | u64 | Sequence number |
| 16 | kind | u8 | Record kind |
| 17 | flags | u8 | Must be 0 in format v1 |
| 18..24 | reserved | [u8; 6] | Must be 0 |
| 24.. | payload | [u8; len] | Re-encoded OTLP request + tenant + ingest timestamp |

The checksum covers the length field, so a torn or zero-filled header is detected
rather than interpreted as a valid zero-length record.

### Synced watermark file format

Defined in `crates/vraxelith-wal/src/watermark.rs`. `wal/SYNCED` is 8 KiB and holds two
44-byte slots, at offsets 0 and 4096. They sit in separate 4 KiB blocks so one torn
write cannot damage both. Each slot (little-endian):

| Bytes | Field | Meaning |
|---|---|---|
| 0..8 | magic | `VRXSYNC1` |
| 8..16 | counter | Incremented on every update |
| 16..24 | segment base | Base sequence number of the segment the watermark names |
| 24..32 | synced offset | Bytes of that segment known to be synced |
| 32..40 | last synced seq | Last record inside the synced range |
| 40..44 | crc | CRC32C of bytes 0..40 |

* Updates alternate slots (`counter % 2`).
* Readers take the valid slot with the highest counter.
* A file of all zeros means "never written".
* Everything up to the offset of the named segment, and every earlier segment, was
  synced.

The data directory layout and the table schema version are otherwise unchanged; Parquet
segments carry `vraxelith.schema_version` key-value metadata
(`docs/design/data-model.md`, "Schema version").

## 3. Write path

```text
ingest(tenant, request):
  rows, rejected = convert(request, ingest_ns)     # validation; no I/O
  if rows empty: return partial-success(rejected)
  if memtable_bytes + size(rows) > hard_limit: return RESOURCE_EXHAUSTED (retryable)
  payload = encode(tenant, ingest_ns, request)
  lock(ingest_order):                              # short critical section
      pending = wal.submit(payload)                # assigns seq, enqueues
      memtable[tenant, signal].push(seq, rows)     # unsorted append
  wal_seq = await pending                          # group-committed fsync
  return OK(+ partial-success(rejected))
```

```mermaid
sequenceDiagram
  participant H as Request handler
  participant L as ingest_order lock
  participant W as WAL writer thread
  participant M as Memtable
  H->>H: convert + validate (no I/O)
  H->>L: acquire
  H->>W: submit(payload), assigns seq
  H->>M: push(seq, rows), unsorted
  H->>L: release
  W->>W: batch queued records, one write + fsync
  W-->>H: committed (group commit)
  H-->>H: reply OK (+ partial success)
```

### Group commit and the synced watermark

Each group commit of the WAL writer thread runs five steps:

1. write the queued records to the active segment;
2. `fdatasync` the segment;
3. write the next watermark slot;
4. `fdatasync` the `SYNCED` file;
5. publish the committed sequence number (acknowledge).

```mermaid
sequenceDiagram
  participant P as Producers
  participant W as WAL writer thread
  participant S as Active segment
  participant M as SYNCED file
  P->>W: submit records (queued)
  W->>S: 1. write records
  W->>S: 2. fdatasync
  W->>M: 3. write next slot (counter + 1)
  W->>M: 4. fdatasync
  W-->>P: 5. publish committed seq (acknowledge)
```

Why this order is safe:

* The watermark never claims non-durable bytes: it is written only after step 2
  returned.
* Under `SyncPolicy::Always`, no record is acknowledged before a durable watermark
  covers it.

Crash cases:

| Crash point | Watermark in force | Recovery |
|---|---|---|
| During steps 1-2 | Previous slot | Invalid suffix is above it: truncated (never acknowledged) |
| Between steps 2 and 4 (slot not written, torn or not synced) | Previous slot | Newer records are synced but were never acknowledged: treated as tail (safe) |
| After step 4, before step 5 | New slot | Records kept and replayed; not acknowledged, so the client may retry (R-04) |

Failures: a failed write or `fdatasync` in step 3 or 4 **poisons** the WAL exactly like
a failed data `fsync` (failpoint `wal-watermark-sync`).

Rotation:

1. The old segment is synced and the watermark advanced.
2. The new segment is created.
3. The watermark moves to the new segment's start.

Sync policies: `Interval` and `Never` also advance the watermark on every sync, so
damage below it is detected. Acknowledgements do not wait for it (RISKS R-32
unchanged).

Cost: one extra small `fdatasync` per group commit.
Measured together with the 3B changes, ingest throughput fell 7-52% in short
in-process runs; the share due to the watermark is not yet attributed (see
BENCHMARKS.md, "Milestone 3B + WAL watermark", and RISKS R-33).

### Why the `ingest_order` lock?

It makes two invariants hold at all times:

* **I1 (per-stream order):** within one stream's memtables, entries appear in
  increasing sequence order. Hence a frozen memtable is a contiguous *prefix* of the
  stream's unflushed records.
* **I2 (no record in limbo):** while the lock is held, every sequence number that has
  been assigned is in some memtable. WAL truncation computes its safe point under the
  same lock, so it can never delete the only copy of a record that was assigned but not
  yet inserted.

The lock covers a channel send and a vector push - no I/O. So it is not a throughput
bottleneck at the rates measured so far (see `BENCHMARKS.md`).

### Visibility (read path)

Memtable entries carry their sequence number. A query snapshot includes only entries
with `seq <= wal.committed_seq()`. What "committed" means depends on the sync policy
(`crates/vraxelith-wal/src/lib.rs`):

| `wal_sync` | `committed_seq` | Can a query see data a crash removes? |
|---|---|---|
| `always` (default) | Highest **synced** sequence | No: visible == durable (no dirty reads) |
| `interval` | Highest **written** sequence | Yes, on OS crash or power loss (1) |
| `Never` (WAL-level `SyncPolicy`, not in server config) | Highest **written** sequence | Yes, on OS crash or power loss (1) |

1. Records written to the page cache but not yet fsynced are already visible; an OS
   crash or power loss can lose them (RISKS R-32). A process crash alone does not.

Each table scan takes its own snapshot. A query that reads several tables (for example
a join of `spans` and `logs`) gets one snapshot per table, not one consistent snapshot
for the whole query (RISKS R-31, PLAN step 22).

```mermaid
flowchart LR
  Q["Query"] --> S["Snapshot of the stream"]
  S --> MB["Memtable batches<br/>committed entries only"]
  S --> SH["Segment handles<br/>from the manifest"]
  MB --> DF["DataFusion scan"]
  SH --> DF
```

## 4. Flush (memtable -> segment)

```text
flush_memtable(stream, frozen):
  await wal.committed_seq >= frozen.max_seq       # never persist unacked rows
  rows = concat(frozen.batches)
  for (partition, part) in split_by_time(rows, partition_duration):
      part = sort(part, signal.sort_key)
      write part.parquet.tmp; fsync; rename -> part.parquet; fsync(dir)
      write part.tfilter.tmp; fsync; rename; fsync(dir)
  manifest' = manifest + segments, flushed_seq[stream] = frozen.max_seq
  write MANIFEST.tmp; fsync; rename -> MANIFEST; fsync(dir)     # commit point
  in memory: add segment handles, remove frozen memtable       # atomically
  truncate_wal()
```

```mermaid
sequenceDiagram
  participant F as Flush task
  participant W as WAL
  participant D as Disk
  participant S as Engine state
  F->>W: wait until committed_seq reaches frozen.max_seq
  loop each time partition
    F->>F: sort by signal sort key
    F->>D: write part.parquet.tmp, fsync
    F->>D: rename to part.parquet, fsync(dir)
    F->>D: write part.tfilter.tmp, fsync, rename, fsync(dir)
  end
  F->>D: write MANIFEST.tmp (new segments, flushed_seq), fsync
  F->>D: rename to MANIFEST, fsync(dir)
  Note over D: commit point
  F->>S: add segment handles, remove frozen memtable (atomic)
  F->>W: truncate_wal()
```

The **commit point** is the rename of the manifest:

* Before it, the new segment files are orphans that recovery deletes.
* After it, the segments are live and replay skips their records.

**WAL truncation** (`truncate_wal`):

1. Under `ingest_order`, compute `floor = min(seq of every entry in every memtable)`.
2. Delete WAL files whose records are all `< floor`.

The active WAL file is never deleted.

## 5. Compaction and retention

Segments are grouped by `(stream, partition_start, level)`. When a group has
`min_segments` members (default 4), up to `max_input_bytes` of the oldest are merged
into one segment at `level + 1`:

1. read,
2. concatenate,
3. sort,
4. write,
5. publish a manifest that adds the output and removes the inputs in one rename.

This is size-tiered compaction within a time partition, so each row is rewritten about
`log_min_segments(segments per partition)` times.

Retention publishes a manifest without segments whose `max_time` is older than
`now - retention(signal)`.

### Safe reclamation

* Segments removed from the manifest are marked *obsolete*.
* Their files are deleted when the last `Arc<SegmentHandle>` is dropped.
* A running query holds handles from its snapshot, so files it is reading are never
  deleted underneath it.
* If the process dies first, the files are unreferenced by the manifest and recovery
  deletes them.

### Segment lifecycle

```mermaid
stateDiagram-v2
  [*] --> Unpublished: flush or compaction writes files
  Unpublished --> Live: MANIFEST rename (commit point)
  Unpublished --> Deleted: crash, recovery deletes orphan
  Live --> Obsolete: compaction or retention publishes a manifest without it
  Obsolete --> Deleted: last SegmentHandle dropped
  Obsolete --> Deleted: crash, recovery deletes unreferenced file
  Deleted --> [*]
```

## 6. Recovery

```text
open(data_dir):
  flock(LOCK) or fail                       # one process per directory
  delete MANIFEST.tmp
  manifest = load(MANIFEST) (verify CRC32C) or create empty
  check table_schema_version == SCHEMA_VERSION
      (no segments: upgrade in place; otherwise fail: IncompatibleSchema)
  delete files under segments/ not referenced by manifest   # orphans, *.tmp
  check every referenced segment exists with recorded size
  wal.open(min_next_seq = manifest.max_seq + 1):
      read wal/SYNCED (create if missing; warn if segments exist)
      scan all WAL files: CRC, length bounds, sequence continuity
      LAST file: damage below the watermark -> refuse to start (corruption)
                 invalid suffix above it -> truncate (torn, never acknowledged)
      invalid data elsewhere / gaps -> refuse to start (corruption)
      fsync the previous last segment, move the watermark to the active segment
  for record in wal (in seq order):
      if record.seq <= manifest.flushed_seq[record.stream]: skip   # already in segments
      else: convert(record) and push into memtable (flushing if memory is high)
  wal.sync()                                # make replayed tail durable before serving
```

```mermaid
flowchart TD
  A["flock(LOCK)"] -->|"already locked"| X1["fail"]
  A --> B["delete MANIFEST.tmp"]
  B --> C["load MANIFEST, verify CRC32C<br/>or create empty"]
  C --> D["delete unreferenced files<br/>under segments/"]
  D --> E["check referenced segments exist<br/>with recorded size"]
  C -->|"segments with another<br/>schema version"| X3["fail: IncompatibleSchema"]
  E --> F["wal.open: check CRC, length bounds,<br/>sequence continuity, watermark"]
  F -->|"invalid suffix of last file<br/>above the watermark"| G["truncate torn tail"]
  F -->|"damage below the watermark,<br/>invalid data elsewhere or gaps"| X2["refuse to start: corruption"]
  F -->|"valid"| R["replay records in seq order"]
  G --> R
  R -->|"seq within flushed_seq of its stream"| SK["skip"]
  R -->|"otherwise"| IN["convert, push into memtable<br/>flush if memory is high"]
  SK --> SY["wal.sync()"]
  IN --> SY
  SY --> SV["serve"]
```

### Last WAL segment: truncate or refuse?

Rules, applied to the segment the watermark names (the last one):

* An invalid record, or a file shorter than the watermark offset, **below** the
  watermark -> `WalError::Corruption` ("... inside the synced region ...: acknowledged
  records are damaged" / "... acknowledged records are missing").
* An invalid suffix **above** the watermark -> torn tail, truncated.
* A watermark naming a segment newer than the last one on disk -> `WalError::Corruption`.
* Both slots invalid in a non-zero file -> `WalError::Corruption` (the extent of
  acknowledged data is unknown).
* No `SYNCED` file (WAL written by an older build) -> old behaviour: truncate the
  invalid tail, with a warning. The file is recreated on open, so the next recovery is
  protected again.

```mermaid
flowchart TD
  A["scan last WAL segment"] --> B{"SYNCED file exists?"}
  B -->|"no (older build)"| L["warn, truncate invalid tail"]
  B -->|"yes"| C{"a valid slot?"}
  C -->|"no, file not all zero"| X["refuse: corruption"]
  C -->|"never written"| T["truncate invalid suffix"]
  C -->|"yes"| D{"names a segment newer<br/>than the last on disk?"}
  D -->|"yes"| X
  D -->|"no"| E{"damage or missing bytes<br/>below the watermark?"}
  E -->|"yes"| X
  E -->|"no"| T
  T --> OK["continue recovery"]
  L --> OK
```

On open, after the scan, the previous last segment is fsynced before the watermark
moves past it, and the watermark is set to the new active segment.

### Why per-stream `flushed_seq` rather than one global checkpoint?

Streams flush independently. With a single checkpoint we would have to keep the
minimum across streams. Replay would then re-insert records of streams that had
already flushed - producing duplicates.

Invariant I1 makes "all records of stream s with seq <= flushed_seq[s] are in segments"
true, so skipping by per-stream watermark is exact.

## 7. Worked failure scenarios

Each scenario below is exercised by a test (`crates/*/tests`).

| # | Crash point | State on disk | Recovery result |
|---|---|---|---|
| F1 | Before WAL fsync completes | Record possibly partially written | Torn tail above the watermark truncated; request never acknowledged; client retries |
| F2 | After WAL fsync, before reply | Record durable | Replayed; client may retry -> duplicate rows (at-least-once, see R-04) |
| F3 | During segment write (before rename) | `*.parquet.tmp` | Orphan deleted; records replayed from WAL |
| F4 | After segment rename, before manifest rename | Unreferenced `.parquet` | Orphan deleted; records replayed |
| F5 | After manifest rename, before memtable release | New manifest live | Replay skips records <= flushed_seq; no duplicates |
| F6 | During compaction before publish | Output orphan, inputs live | Orphan deleted; inputs intact |
| F7 | After compaction publish, before input deletion | Inputs unreferenced | Inputs deleted as orphans |
| F8 | `fsync` returns EIO | Unknown | WAL poisoned -> engine read-only, readiness fails (1) |
| F9 | SIGKILL at arbitrary times under concurrent load | Any of the above | All acknowledged traces present exactly once |
| F10 | Bit flip in a segment | Corrupt file | Detected by `verify` (CRC + decode) |
| F11 | Bit flip in a sealed WAL segment | Corrupt record | Startup refuses with corruption error |
| F12 | Corruption of an acknowledged record in the active WAL segment | Damage below the watermark | Startup refuses with corruption error (not truncated) |
| F13 | Between data fsync and watermark fsync | Records synced, watermark not advanced | Previous slot in force; tail treated as unacknowledged (it was never acknowledged) |
| F14 | Watermark write or fsync fails | Unknown | WAL poisoned -> engine read-only, as F8 (1) |

(1) Restart recovers from disk.

Tests per scenario:

| # | Test |
|---|---|
| F1 | `vraxelith-wal` `truncation_is_recovered_above_the_watermark_and_reported_below`, `io_failures_poison...` |
| F2 | `kill9` |
| F3 | `crash.rs` `segment-before-sync` |
| F4 | `crash.rs` `manifest-before-rename` |
| F5 | `crash.rs` `manifest-after-rename` |
| F6 | `crash.rs` `compaction-before-write` |
| F7 | `crash.rs` (compaction, `manifest-after-rename`) |
| F8 | `wal_fsync_failure_makes_engine_read_only_and_recovers` |
| F9 | `vraxelith-server/tests/kill9.rs` |
| F10 | `corrupt_segment_is_detected_by_verify` |
| F11 | `corruption_in_sealed_segment_is_an_error` |
| F12 | `corrupt_last_acknowledged_record_in_active_segment_is_an_error`, `bit_flip_in_acknowledged_records_is_reported` |
| F13 | `truncation_is_recovered_above_the_watermark_and_reported_below`, `torn_newest_slot_falls_back_to_previous` |
| F14 | `io_failures_poison_the_wal_and_recovery_keeps_acked_records` (failpoint `wal-watermark-sync`) |

## 8. Concurrency model

| Component | Model |
|---|---|
| **WAL writer** | One OS thread; producers are async and bounded by an in-flight byte semaphore |
| **Engine state** | A `parking_lot::RwLock` over memtables and segment lists (1) |
| **Maintenance** | Flush, compaction, retention, and backup serialized by the async manifest mutex (2) |
| **Queries** | Take a snapshot and never block ingestion (3) |

1. Held only for in-memory updates (never across I/O).
2. Their I/O runs on Tokio's blocking pool.
3. Memtable batches are `Arc`-shared Arrow arrays; segments are `Arc` handles.

## 9. Memory bounds

| Consumer | Bound | Config |
|---|---|---|
| WAL queue | `max(256 MiB, max_record)` bytes in flight | derived |
| Memtables (hard limit) | Exceeding it -> retryable `RESOURCE_EXHAUSTED` | `storage.*` |
| Memtables (freeze) | Freeze at `memtable_flush_bytes` or `memtable_max_age` | `storage.*` |
| Query operators | Per-query `FairSpillPool` | `query.memory_limit_bytes` |
| Concurrent queries | Semaphore | `query.max_concurrent_queries` |
| Request size | Decoded size limit (gRPC and HTTP, post-decompression) | `server.max_request_bytes` |
| Trace filters | One per segment, loaded lazily, **not evicted** | RISKS R-09 |
| Compaction | `max_input_bytes` of inputs read into memory | `storage.compaction_max_input_bytes` |
