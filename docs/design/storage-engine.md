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
* **Conservative recovery:** a damaged watermark slot, or a missing watermark next to
  a format-2 WAL segment with data, makes startup fail rather than truncate data that
  may have been acknowledged.
* **Converter versions:** WAL payloads of an older converter version are refused
  (`IncompatibleSchema`), not reinterpreted (RISKS R-03).
* **Recovery:** a read-only preflight first loads the manifest, checks the table schema
  version, checks every WAL payload header is replayable and checks that every segment
  the manifest lists exists with its recorded size; a refused start changes nothing on
  disk. Then recovery deletes orphans and replays the WAL above each stream's
  `flushed_seq`, one record at a time (it holds one encoded record, not the backlog);
  flushes during replay reclaim no WAL segment.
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
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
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
| 8..12 | format_version | u32 | `2` (readers accept `1..=2`) (1) |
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

(1) `FORMAT_VERSION = 2` means "written by a watermark-aware build"; the record
framing is the same as in version 1. Recovery uses it to tell a legitimately old WAL
(no watermark yet) from one whose `SYNCED` file was lost (Section 6).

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
* Each slot is **empty** (all zero, never written), **valid**, or **damaged**
  (neither).
* Everything up to the offset of the named segment, and every earlier segment, was
  synced.

`watermark::read` (which never creates the file) returns a `WatermarkState`:

| State | On disk |
|---|---|
| `Missing` | No `SYNCED` file |
| `NeverWritten` | All zero |
| `Exact(w)` | Every written slot valid; `w` is the newest |
| `WalError::Corruption` | Any written slot damaged (one or both), or wrong file length |

One damaged slot is refused even if the other is valid
(Section 6, "Why any damaged slot is refused").

The data directory layout and the table schema version are otherwise unchanged; Parquet
segments carry `vraxelith.schema_version` key-value metadata
(`docs/design/data-model.md`, "Schema version").

## 3. Write path

```text
ingest(tenant, request):
  rows, rejected = convert(request, ingest_ns)     # validation; no I/O
  if rows empty: return partial-success(rejected)
  check_wal_payload_size(tenant, request)          # original protobuf + envelope, no encoding
  lock(ingest_order):
      check_tenant_admission(tenant, size(rows))   # early refusal skips encoding
  payload = encode(tenant, ingest_ns, request)
  lock(ingest_order):                              # short critical section
      check_tenant_admission(tenant, size(rows))   # final decision before WAL
      pending = wal.submit(payload)                # assigns seq, enqueues
      memtable[tenant, signal].push(seq, rows)     # unsorted append
  wal_seq = await pending                          # group-committed fsync
  return OK(+ partial-success(rejected))
```

Admission comes after conversion because the admitted quantity is the
accepted rows' Arrow bytes. A request's own size cannot stand in for it:
a partially valid request may fit when the whole would not, and a request
with no valid rows returns partial success without being charged. Skipping
conversion for refused requests was measured and not adopted: it is
30-58% of a refused request's CPU, 3.5-4.8 ms per refused Collector-sized
batch: under 0.01 core at a modeled 2 refusals/s, about 0.03 core at the
roughly 4-6/s observed in older serialized 75k runs
(`bench-results/2026-12-04-r36-admission/`).

```mermaid
sequenceDiagram
  participant H as Request handler
  participant L as ingest_order lock
  participant W as WAL writer thread
  participant M as Memtable
  H->>H: convert + validate (no I/O)
  H->>L: acquire
  H->>H: final memtable admission check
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
| Between steps 2 and 4 (slot not written or not synced) | Previous slot | Newer records are synced but were never acknowledged: treated as tail (safe) |
| In step 3, torn slot write (only possible without atomic sector writes) | None: one slot damaged | Startup refused (availability cost, no silent loss) |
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

It also makes the memtable hard limit exact under concurrency: memtable inserts
happen only under the lock, so the final admission check (with the converted
batch size) and the insert see the same buffered bytes, apart from flushes, which
only shrink them. Two requests that each fit, but not together, cannot both be
admitted. A rejected request is not written to the WAL, so replay does not
restore it. The check covers only buffered memtable bytes, not the temporary
memory of decoding and conversion before it. Both checks register feasible
demand under the same lock, so a new registration cannot change protected
headroom between the final decision and insertion. For the share rule,
pressure-freeze ordering, and retry conditions see
[memory budget, section 6](memory-budget.md#6-recommendation-the-first-enforceable-change).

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
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  Q["Query"] --> S["Snapshot of the<br/>stream"]
  S --> MB["Memtable batches<br/>committed entries<br/>only"]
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
into one segment at `level + 1`. Every input is first read whole and checked against
its manifest CRC32C. Every signal is merged the same way:

* **Streaming k-way merge** (`stream_merge.rs`). Inputs are already sorted by
  the sort key. Each input is decoded in 64K-row batches and merged on the sort key;
  the output is written in 64K-row batches, one Parquet row group each.
  * **Order check.** Each input's order is checked as it is consumed, within and
    across batches; equal keys are valid. An out-of-order input fails the merge as
    corruption before publication.
  * **Tie order.** Rows with equal keys keep input order (the picker's segment
    order), then row order.
  * **Memory** scales with the number of inputs times the batch size, plus the
    compressed input files and the distinct trace-id hashes for the filter.
* **Reference only: in memory** (`merge_segment_files_in_memory`). Decode,
  concatenate, sort (an unstable sort, so the order of rows with equal keys is
  unspecified), write. Memory scales with the decoded size of all inputs. The engine
  no longer uses it; benchmarks and tests compare the streaming merge with it.

**Rollout.**
- Logs stream since 2026-11-23.
- Metrics stream since 2026-11-25 (`bench-results/2026-11-25-stream-metrics-ab/`):
  - the metric reference queries give the documented answers through compacted
    segments (`metrics_semantics.rs` `documented_answers_hold_after_compaction`);
  - equal-key points with different values keep every row
    (`stream_merge::tests::metrics_equal_keys_and_duplicates_keep_every_row_through_merge_segment_files`).
- Spans stream since 2026-11-26 (`bench-results/2026-11-26-spans-stream-ab/`):
  - traces split across inputs, equal-key spans with different payloads, and
    duplicates keep every row;
  - the trace filter contains every input trace id;
  - a trace lookup returns its exact spans, events and links
    (`stream_merge::tests::spans_split_traces_equal_keys_and_duplicates_through_merge_segment_files`).

The merge then publishes a manifest that adds the output and removes the inputs in
one rename.

**Flush priority between merges.** Background maintenance (`run_maintenance`) runs
compaction rounds that stop before starting another merge once at least one merge has
published and a flush is due (`flush_due`: a frozen memtable, or an active one past
`memtable_flush_bytes` or `memtable_max_age`). The loop then starts its next pass at
once: it flushes first, then resumes compaction. Every round that finds an eligible
group completes at least one merge, so compaction keeps making progress however often
flushes become due. A flush can still wait for the merge already running (RISKS R-36).
An explicit `Engine::compact()` runs the whole round, as before.

After a compaction round that completed at least one merge, with the manifest lock
released, the engine returns free allocator memory to the OS
(`CompactionOptions::malloc_trim`, on by default; Linux with glibc only):

1. if a memtable became due during the round (same criteria as the maintenance flush),
   it runs one flush pass first, so the trim does not delay it;
2. unless the engine is shutting down or read-only, it calls `malloc_trim(0)` on a
   blocking thread, holding no engine lock.

glibc otherwise keeps memory freed by merges resident (RISKS R-28). `malloc_trims` and
`malloc_trim_micros` in `EngineStats` count the calls and their duration.

**Fallback trim during a round.** A round can merge for minutes (one 75k run had a
139.5 s round and a 58 s level-4 merge). While a round is merging, a third maintenance
worker therefore also trims once `CompactionOptions::malloc_trim_fallback` has passed
since the last trim ended. The default is `DEFAULT_MALLOC_TRIM_FALLBACK`, 10 s.

- **Scope.** It fires during a single long merge too. Rounds that merge nothing never
  arm it.
- **Gate.** One gate serializes trims, so they never overlap. A round-end trim is
  skipped (`malloc_trims_coalesced`) while a fallback trim runs or within 2 s after one.
- **No locks or slots.** The worker holds the engine weakly between steps, and holds no
  slot, lock or reservation across the trim. Shutdown wakes and joins it.
- **Idle to active.** The interval counts from the end of the last trim. After an
  idle period (rounds that merge nothing) longer than the interval, the first merge of
  the next round triggers a fallback trim at once. A round that then ends within 2 s has
  its own trim coalesced, so memory its merges freed after that trim started stays
  resident until the next trim (the next merging round). Test:
  `after_idle_the_fallback_fires_as_soon_as_a_merge_starts`.
- **Settings.** `None` restores round-end-only trimming. A zero interval is refused by
  `EngineConfig::validate`. `malloc_trim = false` disables both trims.
- **Measured** (`bench-results/2026-11-29-trim-fallback-75k/`). Peak RSS fell from
  10.9-11.4 GB to 4.2-4.4 GB at 75,000 records/s, with no measurable CPU or latency
  cost.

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
  # read-only preflight: nothing on disk changes before these checks pass
  manifest = load(MANIFEST) (verify CRC32C; envelope format 1 or 2 must equal the
      checksummed body's format_version), if present
  no MANIFEST: any file under wal/ or segments/, or MANIFEST.tmp
      -> fail: Corruption (existing database; nothing changed)
  check table_schema_version == SCHEMA_VERSION     # no write here
      (no segments: upgrade needed, persisted after WAL decoding;
       otherwise fail: IncompatibleSchema)
  vraxelith_wal::validate(min_next_seq = manifest.max_seq + 1)   # shared with wal.open
      read wal/SYNCED (never create): start of the log, synced watermark
      recorded start segment missing -> fail: Corruption ("required WAL segment")
      continuity, watermark checks, gaps; min_next_seq beyond a log with records
          -> fail: Corruption
  manifest.wal_required and wal/SYNCED missing, wal/ missing, or SYNCED all zero
      -> fail: Corruption ("uses a WAL"; nothing changed, no wal/ created)
  check_wal_replayable: scan every required WAL segment, decode each payload
      older converter version -> fail: IncompatibleSchema
  # recovery: mutations start here
  create segments/ if missing
  delete MANIFEST.tmp
  no MANIFEST loaded (fresh directory): create empty
  delete files under segments/ not referenced by manifest   # orphans, *.tmp
  check every referenced segment exists with recorded size
  wal.open(min_next_seq = manifest.max_seq + 1):
      validate again (same code; nothing has changed the WAL since)
      read wal/SYNCED, never create it here: Missing / NeverWritten / Exact
      any written slot damaged -> refuse (corruption)
      version-1 slot (no start recorded): adopt the first segment, warn
      remove *.wal.tmp and segments below the recorded start (interrupted reclaim)
      scan required WAL files: CRC, length bounds, sequence continuity
      no watermark and a format-2 segment holds data -> refuse (corruption)
      LAST file: damage below the watermark -> refuse to start (corruption)
                 invalid suffix above it -> truncate (torn, never acknowledged)
                 legacy WAL (all format 1, no watermark) -> truncate, warn
      invalid data elsewhere / gaps -> refuse to start (corruption)
      fsync the previous last segment, create SYNCED if missing,
      move the watermark to the active segment (version-2 slot with the start)
  if not manifest.wal_required: publish it true (open fails if this fails)
      # the WAL and a written SYNCED slot are durable; before replay/serving
  persist an in-place schema upgrade (the preflight decoded every payload header)
  for record in wal (in seq order, one at a time, inside the WAL scan):
      if record.seq <= manifest.flushed_seq[record.stream]: skip   # already in segments
      else: convert(record) and push into memtable
      if memtables > memtable_hard_limit / 2:
          stop the scan after this record; flush every memtable (no WAL reclamation);
          resume the scan at the next sequence number
  wal.sync()                                # make replayed tail durable before serving
```

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  A["flock(LOCK)"] -->|"already locked"| X1["fail"]
  A --> C["load MANIFEST,<br/>verify CRC32C"]
  C -->|"segments with another<br/>schema version"| X3["fail:<br/>IncompatibleSchema"]
  C --> P["read-only WAL checks:<br/>start, continuity,<br/>payload versions"]
  P -->|"older converter<br/>version"| X4["fail:<br/>IncompatibleSchema"]
  P -->|"required WAL segment<br/>missing"| X5["fail:<br/>Corruption,<br/>files unchanged"]
  P --> B["delete MANIFEST.tmp,<br/>create empty<br/>MANIFEST if none"]
  B --> D["delete unreferenced<br/>files<br/>under segments/"]
  D --> E["check referenced<br/>segments exist<br/>with recorded size"]
  E --> F["wal.open: check CRC,<br/>length bounds,<br/>sequence continuity,<br/>watermark"]
  F -->|"invalid suffix of last file<br/>above the watermark"| G["truncate torn tail"]
  F -->|"damage below the watermark,<br/>damaged slot, invalid<br/>data elsewhere or gaps"| X2["refuse to start:<br/>corruption"]
  F -->|"valid"| DC["persist schema<br/>upgrade if needed"]
  G --> DC
  DC --> R["replay records in<br/>seq order, one<br/>at a time"]
  R -->|"seq within flushed_seq of its stream"| SK["skip"]
  R -->|"otherwise"| IN["convert, push into<br/>memtable; if memory<br/>is high: stop scan,<br/>flush (no WAL<br/>reclamation), resume"]
  SK --> SY["wal.sync()"]
  IN --> SY
  SY --> SV["serve"]
```

### Read-only startup preflight

`Engine::open` runs the compatibility checks before recovery changes anything on disk:

1. load `MANIFEST`; if it is missing, the directory must be fresh: at most the lock
   file and empty directories (an interrupted first open). Any file under `wal/` or
   `segments/`, or a `MANIFEST.tmp`, means a database existed, and startup refuses
   with a corruption error. Initializing it would publish an empty manifest and delete
   its segments as orphans, losing acknowledged rows whose WAL records were already
   reclaimed;
2. check the table schema version (`check_schema_version` no longer writes; it returns
   whether an in-place upgrade is needed);
3. `vraxelith_wal::validate`: the read-only part of WAL recovery, the same code
   `Wal::open` runs. It refuses a missing required segment (from the start recorded in
   `wal/SYNCED`), gaps, damaged synced data or watermark slots, and `min_next_seq`
   beyond the end of a log that still holds records (RISKS R-37);
4. `check_wal_replayable`: a read-only scan of every required WAL segment that applies
   replay's own `IngestPayload::decode` to each valid record (framing and checksum
   intact). It returns `IncompatibleSchema` for a converter-version-1 record and
   `Corruption` for any other payload header this build refuses (unknown signal kind,
   unsupported payload or converter version, truncated header, tenant not UTF-8). The
   scan stops at the first invalid record, as replay does: torn tails and invalid
   framing are left to `Wal::open`, which repairs or refuses them. The request body is
   decoded only during replay;
5. `listed_segments`: every segment the manifest lists must exist with its recorded
   size (file metadata only; no Parquet read). Trace filters are optional here and are
   checked when loaded. Contents are checked by `verify` and on read.

Only then does recovery mutate anything: `MANIFEST.tmp` removal, orphan removal,
`Wal::open` (truncation, new segment, watermark), (if needed) persisting the schema
upgrade, and replay.

### Replay memory and recovery flushes

Replay reads and converts one WAL record at a time, inside the WAL scan: it holds one
encoded record (`RecoveryInfo::replay_peak_payload_bytes`, at most the largest replayed
record), not the backlog. Previously it collected every unflushed payload first, so its
memory grew with the encoded WAL even when few rows were accepted (a 1,045 MB backlog of
mostly rejected records: 1,051 MB of peak live heap before, 76 MB after).

The rows replay converts go into memtables. When they pass half of
`memtable_hard_limit_bytes`, the scan stops after the current record, every memtable is
flushed, and the scan resumes at the next sequence number. The flush runs after the WAL
reader has returned, so it never waits on the reader. It reclaims no WAL segment: the
reclamation checkpoint (the oldest record still in a memtable, or the end of the log when
none is) does not count records replay has not read yet, and with every memtable flushed
it would remove segments holding them. The first flush after recovery reclaims as usual.
A recovery interrupted after such a flush finds the published segments and each
stream's advanced `flushed_seq`, and the full WAL: the next open skips the flushed
records and replays the rest (F42).

Not bounded by this: the converted rows (up to half of `memtable_hard_limit_bytes`
before a flush), the WAL reader's buffers (1 MiB plus one record), the flush's own
memory (maintenance memory budget), and the allocator's retention (RSS).

Guarantee: a refused start (`IncompatibleSchema` from the schema or converter checks,
`Corruption` for a missing `MANIFEST` in an existing database, or a WAL `Corruption` from
`validate`, or `wal_required` with the WAL gone, or a manifest whose envelope and body
versions disagree, or a WAL payload header the decoder refuses, or a listed segment
that is missing or has another size than the manifest records) preserves the database
contents: every file name and byte of the manifest, segments and WAL is unchanged, no
directory is created, and no replacement WAL is created. That includes `MANIFEST.tmp`
and unlisted (orphan) segment files, which an operator may need. The only possible
change is `LOCK`: `acquire_lock` takes the lock before the preflight and creates the
file if it is missing. The previous build can therefore still open it.

The last two cases are covered by `tests/crash.rs`: a listed segment missing, one byte
shorter or one byte longer, and a WAL record past the flushed rows with an unsupported
payload version or a truncated header (written by the WAL's own writer, so framing,
checksum and watermark are valid). Each is opened twice with a `MANIFEST.tmp` and an
unlisted segment present, and every directory entry and byte (except a new, empty
`LOCK`) is compared with the snapshot taken before.

Not covered by the preflight: a WAL record whose header decodes but whose request body
fails to decode or convert is found only during replay, after `MANIFEST.tmp` and
orphan removal and `Wal::open`. The preflight does not decode request bodies, which
would double startup decoding work.

Why: previously `Engine::open` called the mutating `Wal::open` (new segment
`00000000000000000002.wal` in format v2, watermark update) before the converter check.
A refused start thus changed the WAL, and format-2 segments are unreadable by the old
build, which undermined "recover with the old build".

### Last WAL segment: truncate or refuse?

Recovery fails conservatively whenever it cannot prove that discarded data was never
acknowledged. `SYNCED` is read before the segments and is never recreated before this
decision, so a lost file is detected rather than silently replaced.

Watermark exact (`Exact`), applied to the segment the watermark names (the last one):

* An invalid record, or a file shorter than the watermark offset, **below** the
  watermark -> `WalError::Corruption` ("... inside the synced region ...: acknowledged
  records are damaged" / "... acknowledged records are missing").
* An invalid suffix **above** the watermark -> torn tail, truncated.
* A watermark naming a segment newer than the last one on disk -> `WalError::Corruption`.

Damaged slot:

* Any written slot damaged (neither valid nor all zero), one or both ->
  `WalError::Corruption` ("a written slot of the synced watermark is damaged; recovery
  cannot prove which acknowledged WAL records exist").
* This holds even when the other slot is valid and the log after it looks intact.
  There is no override; the operator treats it as storage corruption (restore from
  backup, investigate the disk).

Why any damaged slot is refused:

* Valid records after the remaining slot do **not** prove the log is complete. The
  third review round reproduced this: acknowledge 2 records, damage the newest slot,
  truncate the WAL exactly after record one (a record boundary). The log after the
  older slot looked valid, so the previous rule accepted it and lost record two.
* Each slot is 44 bytes inside one sector-aligned 4 KiB block. On devices with atomic
  sector writes (the assumption PostgreSQL makes for `pg_control`), a crash during an
  update does not tear a slot, so a damaged slot means corruption.
* Two alternating slots are kept so that, on devices **without** atomic sector writes, a
  torn update is detected (refused) rather than misread.

Missing vs legacy:

* `SYNCED` missing or never written (all zero) while any format-2 segment holds data
  -> `WalError::Corruption` ("the synced watermark is missing or was never written,
  but segment ... was written by a watermark-aware build and holds data; acknowledged
  records cannot be told apart from a torn tail").
* Only a WAL whose segments are all format version 1 (written before the watermark
  existed) falls back to truncating the invalid tail of the last segment, with a
  warning. `SYNCED` is then created, so the next recovery is protected again.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  A["read SYNCED"] --> B{"state?"}
  B -->|"missing or<br/>never written"| V{"v2 segment<br/>with data?"}
  V -->|"yes"| X["refuse:<br/>corruption"]
  V -->|"no, legacy"| L["warn, truncate<br/>invalid tail"]
  B -->|"any written<br/>slot damaged"| X
  B -->|"exact"| D{"names a<br/>segment newer<br/>than last?"}
  D -->|"yes"| X
  D -->|"no"| E{"damage below<br/>watermark?"}
  E -->|"yes"| X
  E -->|"no"| T["truncate any<br/>suffix above it"]
  T --> OK["continue<br/>recovery"]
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
| F15 | Watermark slot damaged (committed slot, or torn slot write without atomic sector writes); log looks intact, even if truncated at a record boundary | One slot damaged | Startup refuses with corruption error (availability cost, no silent loss) |
| F16 | Committed watermark slot damaged, plus damaged data after the other slot | One slot damaged, invalid tail | Startup refuses with corruption error (not truncated) |
| F17 | `SYNCED` deleted or zeroed in a current (format 2) WAL with data | Watermark missing / never written | Startup refuses with corruption error |
| F18 | Legacy WAL (all segments format 1), no `SYNCED` | Invalid tail possible | Tail truncated with a warning; `SYNCED` created |
| F19 | WAL written by converter version 1, data directory upgraded | Old payloads in WAL | `IncompatibleSchema` from the read-only preflight; data directory left byte-identical |
| F20 | ENOSPC/EIO at WAL write, before any byte or after a short write | Nothing, or a torn record above the watermark | Batch fails with the OS error; WAL poisoned -> engine read-only (1); torn tail truncated |
| F21 | ENOSPC/EIO part-way through a segment's temporary Parquet file | Partial `*.parquet.tmp`; manifest unchanged | Flush fails with the OS error (not fatal): writes continue and the next flush in the same process retries and publishes; after a restart instead, the orphan is deleted and records replayed from WAL |
| F22 | ENOSPC/EIO writing or fsyncing `MANIFEST.tmp`, or at the rename | Previous `MANIFEST`; `MANIFEST.tmp` (partial or complete); new segment files | Flush fails fatally -> read-only (1); previous manifest and `flushed_seq` authoritative; `MANIFEST.tmp` and new segments deleted; records replayed from WAL |
| F23 | ENOSPC/EIO at the directory fsync after the manifest rename | New `MANIFEST` visible to any process; whether the rename survives a power loss is unknown (the directory fsync failed, and after a failed fsync a retry cannot prove durability) | Flush fails fatally -> read-only (1). Process restart: new manifest; replay skips its records. Power loss (2): either the previous or the new manifest; with the previous one, new segments and `MANIFEST.tmp` are deleted and records replayed from WAL |
| F24 | Corrupt compaction input (checksum mismatch, even if it still decodes) | Input file differs from the manifest CRC | Compaction fails with a corruption error before writing; nothing published; engine stays writable; `verify` reports the file |
| F25 | Compaction input (any signal) with a valid CRC but rows out of sort order | Input file matches the manifest; merge output partially written to `*.parquet.tmp` | Compaction fails with a corruption error naming the input; nothing published; inputs stay live and readable; engine stays writable; the temporary file is deleted as an orphan at the next start |
| F26 | `MANIFEST` missing (deleted or lost) in an existing database | Segment files, WAL, possibly `MANIFEST.tmp`; no `MANIFEST` | Startup refuses with a corruption error before any change; every file kept, so restoring `MANIFEST` (for example from a backup) recovers. A fresh directory (lock file and empty directories only) still initializes |
| F27 | A required WAL segment (at or after the recorded start) deleted or lost, later segments and `SYNCED` intact | Records of that segment gone | Startup refuses with a corruption error naming the segment, before any change; every file kept |
| F28 | Crash during WAL reclamation: after the new start is durable, before or part-way through unlinking | Segments below the recorded start remain | Startup removes them as leftovers; every needed record is at or after the start |
| F29 | WAL reclamation cannot record the new start (write or `fdatasync` of `SYNCED` fails) | Nothing unlinked; slot possibly written | WAL poisoned -> engine read-only (1); restart recovers with either start |
| F30 | Caller of flush, compaction (or the maintenance task), retention or backup cancelled while a blocking worker writes a segment or the manifest | Worker still running | The operation continues on its own task and keeps its slot (and, while publishing, the publication lock) until it completes. A flush may prepare and publish while a cancelled merge's worker is still preparing (its ids are its own, F37); it waits while that worker holds the publication lock. No segment id is reused |
| F31 | WAL write or sync fails while a flush waits for that record to commit (`wait_committed`) | WAL poisoned | The waiter is woken with the poison error; the flush fails (engine read-only) and releases the manifest lock, so a shutdown waiting behind it finishes with an error |
| F32 | Whole `wal/` directory (or `SYNCED`) lost, manifest `wal_required = true` | Segments and `MANIFEST` only | Startup refuses with a corruption error before any change; no replacement WAL is created. A backup (manifest copy with `wal_required = false`) opens and sets it before serving |
| F33 | The async owner of a blocking segment, manifest or backup writer goes away (caller and task dropped, or the runtime shut down) while the writer still runs; or an obsolete segment handle outlives the engine | The writer may still create, rename or delete files in the data directory | The writer and obsolete handles hold a lease on the directory lock (`LOCK`): another `Engine::open` (any runtime or process) is refused as "in use" until the last lease drops; the next open removes the abandoned output as an orphan and replays the WAL |
| F34 | Flush, compaction, retention or backup requested while `shutdown()` begins | - | Admission and the start of shutdown share one lock: the operation is either admitted (counted) and awaited by shutdown, or refused with `ShuttingDown` before it starts. Shutdown's own final flush runs after every admitted operation has ended |
| F35 | The runtime running an owned operation shuts down while its blocking worker writes, and a surviving `Arc<Engine>` is used from another runtime | The owned task, and the manifest lock it held, are dropped; the blocking worker may still write its output | The owned future marks the engine fatal before its locks are released (`OwnedRun`): later flush, compaction, retention, backup and ingest on that engine are refused, so nothing is published that the orphaned worker could overwrite. Reopening (after the worker's lease drops, F33) recovers every acknowledged row. A cancelled caller is unaffected: its owned task continues normally |
| F36 | Crash, runtime shutdown or I/O error after a flush or merge has written and synced its output (preparation) but before the manifest store (publication); or an ambiguous store (rename done, directory sync failed) | Output files exist on disk; the manifest may or may not reference them | Preparation and publication are separate steps under the same manifest lock (scheduling stays serialized). Before publication the manifest is unchanged and in-memory state is untouched: readers see the frozen memtable or the merge inputs exactly once, never the prepared output. Publication persists the manifest and only then swaps in-memory state. A failed or ambiguous store leaves the prepared output and the merge inputs in place (fatal); reopen loads whichever manifest survived, removes unreferenced output as orphans, and recovers every acknowledged row from segments and the WAL |
| F37 | Segment ids: a preparation is abandoned (error, cancellation of its runtime, crash) after reserving ids; two prepared outputs publish in either order; or the id space runs out | Reserved ids unused (gaps), possibly with orphan files under them | Ids come from one in-memory allocator shared by flush and merge preparation, reserved before any file is written (one per flush partition, one per merge), so prepared outputs never share a path. Publication moves `next_segment_id` to at least the highest published id + 1 and never backward; gaps are valid. A preparation that fails in process removes the files written under its own ids (segment and filter, final or `.tmp`; never published, so unreferenced): retries use fresh ids and would otherwise leave one more file per attempt. On open the allocator starts past the recovered manifest only after orphan removal, so an id is reused only once its orphan files are gone. Ids stop at `u64::MAX - 1`; a reservation that does not fit writes and publishes nothing and makes the engine read-only, and every acknowledged row survives a restart |
| F38 | Maintenance memory cannot be reserved: a flush needs more than its reserve or than the whole budget; a merge's estimate or a measured checkpoint exceeds what it can reserve; a flush or merge fails, or its async owner goes away, while it holds a reservation | - | Flushes are never skipped (their rows exist only in memtables and the WAL): an oversized flush takes the excess from the shared part, asking running merges to abandon at their next abandon point; one larger than the budget takes all of it (exclusive) and its excess is recorded. A merge never waits: it shrinks (halved batch rows, then fewer inputs), is deferred to a later round, or, if its smallest form cannot fit the merge share by the group's own evidence (its compressed bytes, or the bytes per row its own footers or checkpoints show; never the signal-wide hint left by another merge), is marked unfit and skipped until its group changes; its inputs stay live and readable, and other groups keep merging. An abandoned merge removes its partial output. Reservations are released when preparation ends (before publication), including on errors, by the blocking worker that holds them, so a worker that outlives its async owner keeps its reservation until it finishes |
| F39 | A live segment's length changes after startup (grown or truncated; the CRC check at read would also fail, but only after reading it whole) | Segment file differs from its manifest entry | The merge opens each input and compares its length with the manifest's `file_bytes` before reading, and reads at most `file_bytes + 1` bytes: a mismatch is a corruption error naming the file, before publication. The manifest and the live inputs are unchanged, the merge's reservation is released and no output is left; the engine stays writable |
| F40 | Overlapping explicit flush and merge (`flush()`, `backup()` or `apply_retention()` while `compact()` prepares or waits to publish): a retention removes a prepared merge's input, or a publication fails (fatal) while a prepared merge is queued | Prepared merge output unreferenced | Preparation runs outside the publication lock, under `flush_slot` or `compaction_slot`; memory is released before waiting for the lock, and taking memory under it is a debug assertion. Under the lock each operation rechecks the fatal state and applies its change to the latest manifest. A merge whose input is gone deletes its output and publishes nothing (expired rows are not resurrected). After a fatal error a queued merge stores, swaps and deletes nothing; the next open removes its output as an orphan and replays the WAL. A backup flushes under `flush_slot` and copies under the lock: one published state, never an unpublished output |
| F42 | Crash during recovery after a flush during replay published segments | Segments for part of the replayed records; their streams' `flushed_seq` advanced; WAL unchanged (recovery flushes reclaim nothing) | Next open skips records <= each stream's `flushed_seq` and replays the rest: no loss, no duplicates. Before, that flush reclaimed every non-active WAL segment, including records replay had collected but not yet converted, and the next open lost them |
| F41 | Background maintenance: a flush becomes due (by size, or by age with ingest quiet) while the background merge is in progress or paused; a background flush fails; nothing to merge, or merges deferred for memory; shutdown with workers asleep or in an operation | - | Two workers (`run_maintenance`) on their own tasks. The flush worker wakes on notifications and at memtable age deadlines, flushes under `flush_slot` while the compaction worker's merge prepares or waits, and retries a failed pass after a tick. The compaction worker waits for a wake between rounds and trims only after its round released the slot and reservations. Shutdown wakes both, waits for the operation each is in (a round starts no new merge once closing), joins both, then flushes and closes the WAL |

(1) Restart recovers from disk.

(2) Filesystem assumption: `rename` replaces the name atomically, so after
a power loss `MANIFEST` is the complete previous or the complete new file
(the new file was fsynced before the rename), and `MANIFEST.tmp` may or may
not exist. The tests construct both "rename lost" states on disk; real
power-loss validation is a separate release gate (RISKS R-01, PLAN step 27).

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
| F13 | `truncation_is_recovered_above_the_watermark_and_reported_below`, `slots_alternate_and_newest_wins` (unit: newest valid slot wins) |
| F14 | `io_failures_poison_the_wal_and_recovery_keeps_acked_records` (failpoint `wal-watermark-sync`) |
| F15 | `damaged_watermark_slot_is_refused_even_when_the_log_looks_intact`, `damaged_watermark_slot_and_truncation_at_a_record_boundary_is_an_error`, `any_damaged_slot_is_corruption` (unit) |
| F16 | `damaged_newest_watermark_slot_and_damaged_tail_is_an_error` |
| F17 | `lost_watermark_file_in_a_current_wal_is_an_error` (deleted and all-zero cases), `states_missing_never_written_and_exact` (unit) |
| F18 | `legacy_wal_without_watermark_falls_back_to_tail_truncation` |
| F19 | `wal_written_by_an_older_converter_is_refused_not_reinterpreted`, `converter_versions_on_replay` (unit) |
| F20 | `crash.rs` `enospc_during_wal_write_...`, `eio_during_wal_write_...` |
| F21 | `crash.rs` `io_errors_during_segment_write_fail_the_flush_before_publication` (restart), `io_errors_during_segment_write_are_retried_in_process` (same-process retry) |
| F22 | `crash.rs` `io_errors_before_manifest_rename_keep_the_previous_manifest` (failpoints `manifest-partial-write`, `manifest-before-sync`, `manifest-before-rename`) |
| F23 | `crash.rs` `io_errors_after_manifest_rename_recover_from_either_manifest` (failpoint `manifest-after-rename`; process restart plus two constructed power-loss fixtures) |
| F24 | `engine.rs` `compaction_refuses_an_input_that_does_not_match_its_checksum` |
| F25 | `engine.rs` `compaction_refuses_a_logs_input_out_of_sort_order_at_a_batch_boundary`, `compaction_refuses_a_metrics_input_out_of_sort_order_at_a_batch_boundary`, `compaction_refuses_a_spans_input_out_of_sort_order_at_a_batch_boundary`; unit `stream_merge::tests::input_out_of_sort_order_is_corruption` (within a batch and at a boundary) |
| F26 | `crash.rs` `missing_manifest_with_flushed_segments_is_refused_and_preserved` (WAL record already reclaimed), `missing_manifest_with_wal_data_is_refused_and_keeps_manifest_tmp`, `fresh_directory_with_lock_file_and_empty_dirs_initializes` |
| F27 | `crash.rs` `missing_first_wal_segment_with_unflushed_records_is_refused` (review's case), `missing_needed_wal_segment_below_manifest_max_seq_is_refused` (two streams; with `MANIFEST.tmp`, a WAL temp file and an orphan segment left in place), control `legitimately_reclaimed_wal_prefix_opens_with_every_row`; `manifest_max_seq_beyond_the_wal_does_not_move_its_start`; `vraxelith-wal` `version_1_watermark_adopts_its_first_segment_and_records_it`, `missing_empty_start_segment_is_recreated_only_if_nothing_was_synced_in_it` |
| F28 | `crash.rs` `wal_reclamation_faults_are_fatal_and_lose_nothing` (failpoints `wal-reclaim-before-unlink`, `wal-reclaim-after-unlink`) |
| F29 | `crash.rs` `wal_reclamation_faults_are_fatal_and_lose_nothing` (failpoint `wal-watermark-sync`); `vraxelith-wal` `stale_and_equal_reclaim_requests_are_no_ops`, `rotation_after_reclaim_keeps_the_recorded_start` |
| F30 | `crash.rs` `cancelled_compaction_cannot_overwrite_a_later_flush`, `cancelled_maintenance_compaction_cannot_overwrite_a_later_flush` (paused before the merge output write: the flush may overlap; ids, manifest, `verify` and rows are checked), `cancelled_compaction_publication_cannot_race_a_later_flush` (paused before the manifest rename: the flush must wait) |
| F31 | `crash.rs` `flush_and_shutdown_waiting_on_a_failed_wal_write_finish_with_errors`; `vraxelith-wal` `parked_commit_waiter_is_woken_by_a_write_failure`, `write_failure_between_check_and_sleep_still_wakes_the_waiter` |
| F32 | `crash.rs` `lost_wal_directory_with_acknowledged_unflushed_rows_is_refused`, `restored_backup_without_wal_opens_with_every_row`, `lost_wal_directory_after_clean_shutdown_is_refused`, `missing_or_zeroed_synced_with_a_required_wal_is_refused`, `interrupted_wal_required_publication_fails_the_open_and_recovers`, `wal_required_is_published_once`, `version_1_manifest_is_adopted_on_first_open`; `compat.rs` `current_build_adopts_a_manifest_format_1_database_written_by_ceb07b3` |
| F33 | `crash.rs` `a_blocking_writer_that_outlives_its_owner_keeps_the_directory_locked` (failpoint `segment-before-sync` paused; runtime shut down; second open from an independent runtime refused; after release, reopen recovers every acknowledged row) |
| F34 | `crash.rs` `owned_work_racing_shutdown_is_awaited_or_refused` (paused admitted flush keeps shutdown waiting; backup, compaction and flush refused once shutdown began; 30 concurrent backup/shutdown races, alternating spawn order) |
| F35 | `crash.rs` `retained_engine_after_runtime_shutdown_cannot_collide_with_an_orphaned_writer` (compaction paused at `compaction-before-write` on runtime A; A shut down; a flush on the retained engine from runtime B is refused; on `806988e` it published segment 4, which the released merge then overwrote, and reopen failed as corrupt); ordinary cancellation: `cancelled_compaction_cannot_overwrite_a_later_flush` and its two variants still pass |
| F36 | `crash.rs` `prepared_unpublished_output_is_invisible_and_a_restart_recovers_every_row` (flush paused at `flush-prepared`, merge at `compaction-prepared`: output on disk, manifest unchanged, readers exact; runtime shut down and engine dropped there, reopen removes the orphan and recovers every row; mutation making prepared flush segments visible before publication fails the reader check) and `an_ambiguous_manifest_store_leaves_potentially_referenced_output_in_place` (`manifest-after-rename` on a flush and a merge publication: output and inputs kept, reopen finds the referenced output and every row; mutation deleting the merge output on a failed store fails it) |
| F37 | `engine.rs` unit tests: `segment_ids_reserved_concurrently_are_disjoint_and_never_wrap` (8 threads; ranges disjoint and gap-free; exhaustion leaves the counter unchanged; start past every live id), `prepared_flush_and_merge_get_disjoint_ids_and_out_of_order_publication_keeps_the_counter` (a merge and a multi-partition flush prepared together, published higher id first; steps driven directly, production overlap not enabled), `exhausted_segment_ids_refuse_the_flush_without_wrapping` (last id `u64::MAX - 1`, counter `u64::MAX`; next flush refused, nothing written, rows survive reopen); `crash.rs` `prepared_unpublished_output_is_invisible_and_a_restart_recovers_every_row` (the abandoned flush's two ids and the merge's id: orphans removed on reopen before any write, live files byte-identical, the rerun reuses the ids, rows exact). Each failed under a mutation: merge counter set to `id + 1`, flush reserving one id, non-atomic reservation, wrapping reservation, orphan removal skipped, allocator ignoring the manifest. Cleanup of a failed preparation: `crash.rs` `io_errors_during_segment_write_fail_the_flush_before_publication` and `..._are_retried_in_process`, `engine.rs` `compaction_refuses_a_*_input_out_of_sort_order_at_a_batch_boundary` (only live files remain after the failure; these previously expected the partial `.tmp` to stay until reopen); they fail with the flush or merge cleanup removed |
| F38 | `memory.rs` unit tests (reserve, oversized and exclusive flushes; a flush within the reserve does not wait while a merge holds the rest; top-up, overshoot counters, abandon; a waiting flush makes a merge abandon); `engine.rs` unit tests `the_maintenance_budget_must_hold_the_flush_reserve_and_a_minimum_merge`, `a_merge_that_cannot_reserve_what_it_needs_abandons_and_retries_smaller`, `an_unfit_merge_group_stays_readable_and_other_groups_keep_merging` (rows genuinely too wide), `a_wide_merge_does_not_disqualify_a_narrow_group_of_the_same_signal` (fails if the hint alone can make a group unfit), `an_oversized_flush_makes_a_running_merge_abandon` (steps driven directly; production overlap not enabled); `tests/engine.rs` `oversized_and_exclusive_flushes_save_every_acknowledged_row`; `crash.rs` `maintenance_memory_is_reserved_before_preparation_and_released_before_publication` (failpoints `flush-before-split`, `compaction-before-write`, `flush-prepared`, `compaction-prepared`), reservation released after a failed flush (`io_errors_during_segment_write_fail_the_flush_before_publication`) and a refused merge (`compaction_refuses_a_*_input_out_of_sort_order_at_a_batch_boundary`), and kept by an orphaned merge worker until it finishes (`retained_engine_after_runtime_shutdown_cannot_collide_with_an_orphaned_writer`). Each failed under a mutation: no flush reservation; flush or merge reservation held past `*-prepared`; the async owner holding the merge reservation with an unaccounted worker; merges ignoring a waiting flush; unfit groups not remembered; no shrink after an abandon |
| F39 | `tests/engine.rs` `compaction_refuses_an_input_enlarged_after_startup` (one input extended by 64 MiB after open: refused on its length, manifest bytes and live inputs unchanged, nothing reserved or left on disk; with the length check removed it fails with a checksum error instead, after reading the enlarged file) |
| F40 | `crash.rs` `a_flush_publishes_while_a_prepared_merge_waits_to_publish` (design 9.1: merge paused at `compaction-prepared`; a due flush publishes within 10 s; then both in the final manifest, `verify`, exact rows with duplicates after reopen, no orphans), `a_prepared_merge_whose_input_retention_removed_is_discarded`, `a_prepared_merge_queued_behind_a_fatal_publication_changes_nothing` (walkthrough B), `a_backup_completes_while_a_prepared_merge_waits_to_publish`; on `9a804f4` all four time out behind the paused merge's manifest lock. `engine.rs` `taking_maintenance_memory_under_the_publication_lock_is_refused`. Mutations caught: no input-liveness recheck, no fatal recheck at merge publication, no R2 assertion |
| F42 | `crash.rs` `interruption_after_an_intermediate_recovery_flush_loses_nothing` (stops at `recovery-after-flush`; the next two opens recover every row exactly once and verify; on the parent the next open recovered 1,440 of 3,360 log rows), `incremental_replay_of_a_multi_segment_backlog_recovers_exact_rows` (backlog in several WAL segments, mixed-validity requests, duplicates, flushed prefix; replay holds at most the largest record; recovery flushes; exact rows, `verify`, second open; on the parent replay held the whole 10 MB backlog) |
| F41 | `crash.rs` `the_background_flush_worker_publishes_while_the_background_merge_is_paused` (design 9.2: only ingest and `run_maintenance`; the spans segment is published within 10 s while the background merge is paused at `compaction-prepared`; then the merge publishes, further ingest with duplicates is flushed, shutdown joins both workers, reopen: manifest, `verify`, no orphans, exact rows; on `47c8940` no spans segment appears within 10 s); `tests/maintenance.rs` (trim holds no slot and does not delay a due flush; a memtable due during a background merge is flushed during it; progress with several tenants due; age deadline with ingest quiet; failed flush retried; idle compaction does not spin; shutdown with workers idle and with a merge in flight; dropping the engine without shutdown releases it, as the workers hold it weakly); `engine.rs` `deferred_background_compaction_waits_for_a_wake`. Mutations caught: compaction worker not waiting, shutdown not waking it, no age deadline, no first-row wake, trim inside the owned round, no stop at shutdown between merges, flush worker holding the engine strongly |

## 8. Concurrency model

| Component | Model |
|---|---|
| **WAL writer** | One OS thread; producers are async and bounded by an in-flight byte semaphore |
| **Engine state** | A `parking_lot::RwLock` over memtables and segment lists (1) |
| **Maintenance** | One flush pass at a time (`flush_slot`: explicit flush, backup, shutdown, the flush worker) and one compaction round at a time (`compaction_slot`). Preparation runs outside the publication lock (the async manifest mutex); each publication, retention and backup copy holds it (2) |
| **Queries** | Take a snapshot and never block ingestion (3) |

1. Held only for in-memory updates (never across I/O).
2. Lock order: a slot, then the publication lock; nothing takes a slot or waits for
   maintenance memory while holding the publication lock (a debug assertion). An
   explicit `flush()` (or `backup()`, `apply_retention()`) proceeds while `compact()`
   prepares a merge or waits to publish it. In the background, `run_maintenance` runs a
   flush worker and a compaction worker on their own tasks (they overlap the same way;
   `shutdown` wakes and joins both; F41). Their I/O runs on Tokio's blocking
   pool. Each operation runs on its own task
   (`Engine::run_owned`), which owns its slot and guards until the operation is complete:
   its blocking workers have finished writing segment files or the manifest, and the
   in-memory state matches what was published. Cancelling the caller (a dropped future,
   an aborted maintenance task) only detaches it. Before, a cancelled `compact()` released
   the lock while its merge worker kept running; a later flush of the same stream took
   the same segment id, and the worker then overwrote the flushed file (RISKS R-38).
3. Memtable batches are `Arc`-shared Arrow arrays; segments are `Arc` handles.

## 9. Memory bounds

| Consumer | Bound | Config |
|---|---|---|
| WAL queue | `max(256 MiB, max_record)` bytes in flight | derived |
| Memtables (hard limit) | Exceeding it -> retryable `RESOURCE_EXHAUSTED`; checked under `ingest_order`, exact under concurrency | `storage.*` |
| Memtables (freeze) | Freeze at `memtable_flush_bytes` or `memtable_max_age` | `storage.*` |
| Query operators | [Local spill policy and shared reservation budget](query.md#4-resource-controls) | `query.memory_limit_bytes`, `query.shared_memory_limit_bytes` |
| Concurrent queries | Semaphore | `query.max_concurrent_queries` |
| Request size | Decoded size limit (gRPC and HTTP, post-decompression) | `server.max_request_bytes` |
| Trace filters | One per segment, loaded lazily, **not evicted** | RISKS R-09 |
| Compaction | `max_input_bytes` of compressed inputs read into memory. Decoded rows bounded by inputs x 64K-row batches (every signal); the compressed inputs are held whole, and trace-id hashes grow with distinct trace ids (R-28) | `storage.compaction_max_input_bytes` |
| Flush and merge preparation | Reservations against one byte budget, taken before allocating: a flush reserves 4 x its memtable's accounted bytes before concatenating and splitting it (from a flush-only reserve, then the shared part; more than the budget runs alone); a merge reserves its compressed inputs and a decoded estimate, tops up at each output batch, before trace-id hashes grow and before the filter is built, and otherwise abandons and retries with halved batch rows (to 4K), then fewer inputs, or is skipped as unfit. Released when preparation ends, by whichever task or worker holds it. Measured allocations can exceed reservations between checkpoints; RSS is not bounded (R-28) | `storage.maintenance_memory_bytes`
