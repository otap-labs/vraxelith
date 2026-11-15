# Storage Engine Design

This document explains the single-node storage engine: the theory it relies
on, the on-disk formats, the concurrency model, and the crash-recovery
protocol, with worked failure scenarios. Code references are to
`crates/vraxelith-wal` and `crates/vraxelith-storage`.

## 1. Background theory

### 1.1 Write-ahead logging

A database must not acknowledge a write until the write would survive a
crash. Writing every change in place durably is expensive (random I/O,
several fsyncs). A **write-ahead log** turns this into one sequential append:
the change is described in a log record, the log is made durable, and the
"real" data structures are updated later, lazily. After a crash, replaying
the log reconstructs any in-memory state that was lost.

Two facts about POSIX/Linux durability drive the details:

1. `write(2)` only copies data to the page cache. Data is durable only after
   `fsync`/`fdatasync` returns successfully on the file **and** — for newly
   created or renamed files — after the **parent directory** has been
   fsynced, because the directory entry is separate metadata.
2. If `fsync` fails, Linux may have already marked the failed pages clean
   and dropped the error; a second `fsync` can then succeed without the data
   ever reaching disk (the PostgreSQL "fsyncgate" discovery, 2018). The only
   safe reaction is to stop trusting in-memory state and recover from what is
   provably on disk.

**Group commit** amortizes the cost of `fsync`: while one fsync is in
progress, new records queue up; the next fsync covers all of them. Latency
per request stays ~1 fsync, throughput scales with batch size.

### 1.2 LSM trees and immutable segments

A log-structured merge tree (O'Neil et al., 1996) buffers writes in memory
(a *memtable*), periodically writes the buffer out as an immutable sorted
run, and merges runs in the background. Its costs are expressed as
amplification:

* **Write amplification** — bytes written to storage per byte ingested.
  Leveled compaction with fan-out T: ≈ T × levels. Size-tiered: ≈ number of
  tiers ≈ log_T(N).
* **Read amplification** — runs consulted per lookup.
* **Space amplification** — stale/duplicate bytes kept before compaction.

Telemetry is unusual: it is append-only (no updates or deletes of
individual rows), mostly time-ordered, and retained for a fixed period.
That makes **time-partitioned immutable segments** (Cassandra TWCS, Druid,
Prometheus blocks) a better fit than a general LSM: compaction only merges
segments within a time partition (bounded write amplification), and
retention drops whole partitions instead of writing tombstones.

### 1.3 Columnar storage

Analytical queries touch few columns and many rows. Storing each column
contiguously lets a query read only the columns it needs (projection
pushdown) and lets encoders exploit per-column regularity: dictionary
encoding for low-cardinality strings (service names, severity), delta
encoding for sorted timestamps, run-length encoding for sorted keys, and a
general-purpose compressor (zstd) on top. Per-chunk min/max statistics
("zone maps") let a scan skip chunks that cannot match a predicate.

## 2. Components and data layout

```text
<data_dir>/
  LOCK                       exclusive flock held by the running engine
  MANIFEST                   checksummed JSON; the set of live segments
  wal/
    00000000000000000001.wal WAL segment, named by its first sequence number
    00000000000000004711.wal
  segments/<tenant>/<signal>/
    0000000000000017.parquet immutable segment
    0000000000000017.tfilter trace-id filter sidecar (spans, logs)
```

```mermaid
flowchart LR
  C[OTLP client] -->|Export| S[Server: auth, decode]
  S -->|convert + validate| E[Engine.ingest]
  E -->|1 record| W[(WAL)]
  E -->|Arrow batch| M[Active memtable per tenant+signal]
  M -->|freeze| F[Frozen memtables]
  F -->|sort, partition, encode| P[(Parquet segments)]
  P -->|publish| MF[(MANIFEST)]
  P -->|merge| K[Compaction]
  Q[Query: DataFusion] --> M
  Q --> F
  Q --> P
```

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

**Why the `ingest_order` lock?** It makes two invariants hold at all times:

* *I1 (per-stream order):* within one stream's memtables, entries appear in
  increasing sequence order. Hence a frozen memtable is a contiguous *prefix*
  of the stream's unflushed records.
* *I2 (no record in limbo):* while the lock is held, every sequence number
  that has been assigned is in some memtable. WAL truncation computes its
  safe point under the same lock, so it can never delete the only copy of a
  record that was assigned but not yet inserted.

The lock covers a channel send and a vector push — no I/O — so it is not a
throughput bottleneck at the rates measured so far (see `BENCHMARKS.md`).

**Visibility.** Memtable entries carry their sequence number; a query
snapshot includes only entries with `seq <= wal.committed_seq()`. Rows become
visible exactly when they become durable, so a query can never observe data
that a crash would take away (no dirty reads).

## 4. Flush (memtable → segment)

```text
flush_memtable(stream, frozen):
  await wal.committed_seq >= frozen.max_seq       # never persist unacked rows
  rows = concat(frozen.batches)
  for (partition, part) in split_by_time(rows, partition_duration):
      part = sort(part, signal.sort_key)
      write part.parquet.tmp; fsync; rename → part.parquet; fsync(dir)
      write part.tfilter.tmp; fsync; rename; fsync(dir)
  manifest' = manifest + segments, flushed_seq[stream] = frozen.max_seq
  write MANIFEST.tmp; fsync; rename → MANIFEST; fsync(dir)     # commit point
  in memory: add segment handles, remove frozen memtable       # atomically
  truncate_wal()
```

The **commit point** is the rename of the manifest. Before it, the new
segment files are orphans that recovery deletes; after it, the segments are
live and replay skips their records.

**WAL truncation** (`truncate_wal`): under `ingest_order`, compute
`floor = min(seq of every entry in every memtable)`; delete WAL files whose
records are all `< floor`. The active WAL file is never deleted.

## 5. Compaction and retention

Segments are grouped by `(stream, partition_start, level)`. When a group has
`min_segments` members (default 4), up to `max_input_bytes` of the oldest are
merged into one segment at `level + 1`: read, concatenate, sort, write, then
publish a manifest that adds the output and removes the inputs in one
rename. This is size-tiered compaction within a time partition, so each row
is rewritten about `log_min_segments(segments per partition)` times.

Retention publishes a manifest without segments whose `max_time` is older than
`now − retention(signal)`.

**Safe reclamation.** Segments removed from the manifest are marked
*obsolete*; their files are deleted when the last `Arc<SegmentHandle>` is
dropped. A running query holds handles from its snapshot, so files it is
reading are never deleted underneath it. If the process dies first, the files
are unreferenced by the manifest and recovery deletes them.

## 6. Recovery

```text
open(data_dir):
  flock(LOCK) or fail                       # one process per directory
  delete MANIFEST.tmp
  manifest = load(MANIFEST) (verify CRC32C) or create empty
  delete files under segments/ not referenced by manifest   # orphans, *.tmp
  check every referenced segment exists with recorded size
  wal.open(min_next_seq = manifest.max_seq + 1):
      scan all WAL files: CRC, length bounds, sequence continuity
      invalid suffix of LAST file → truncate (torn, never acknowledged)
      invalid data elsewhere / gaps → refuse to start (corruption)
  for record in wal (in seq order):
      if record.seq <= manifest.flushed_seq[record.stream]: skip   # already in segments
      else: convert(record) and push into memtable (flushing if memory is high)
  wal.sync()                                # make replayed tail durable before serving
```

**Why per-stream `flushed_seq` rather than one global checkpoint?** Streams
flush independently. With a single checkpoint we would have to keep the
minimum across streams, and replay would re-insert records of streams that
had already flushed — producing duplicates. Invariant I1 makes "all records
of stream s with seq ≤ flushed_seq[s] are in segments" true, so skipping by
per-stream watermark is exact.

## 7. Worked failure scenarios

Each scenario below is exercised by a test (`crates/*/tests`).

| # | Crash point | State on disk | Recovery result | Test |
|---|---|---|---|---|
| F1 | Before WAL fsync completes | Record possibly partially written | Torn tail truncated; request was never acknowledged; client retries | `vraxelith-wal` `arbitrary_truncation_recovers_a_prefix`, `io_failures_poison...` |
| F2 | After WAL fsync, before reply | Record durable | Replayed; client may retry → duplicate rows (at-least-once, see R-04) | `kill9` |
| F3 | During segment write (before rename) | `*.parquet.tmp` | Orphan deleted; records replayed from WAL | `crash.rs` `segment-before-sync` |
| F4 | After segment rename, before manifest rename | Unreferenced `.parquet` | Orphan deleted; records replayed | `crash.rs` `manifest-before-rename` |
| F5 | After manifest rename, before memtable release | New manifest live | Replay skips records ≤ flushed_seq; no duplicates | `crash.rs` `manifest-after-rename` |
| F6 | During compaction before publish | Output orphan, inputs live | Orphan deleted; inputs intact | `crash.rs` `compaction-before-write` |
| F7 | After compaction publish, before input deletion | Inputs unreferenced | Inputs deleted as orphans | `crash.rs` (compaction, `manifest-after-rename`) |
| F8 | `fsync` returns EIO | Unknown | WAL poisoned → engine read-only, readiness fails; restart recovers from disk | `wal_fsync_failure_makes_engine_read_only_and_recovers` |
| F9 | SIGKILL at arbitrary times under concurrent load | Any of the above | All acknowledged traces present exactly once | `vraxelith-server/tests/kill9.rs` |
| F10 | Bit flip in a segment | Corrupt file | Detected by `verify` (CRC + decode) | `corrupt_segment_is_detected_by_verify` |
| F11 | Bit flip in a sealed WAL segment | Corrupt record | Startup refuses with corruption error | `corruption_in_sealed_segment_is_an_error` |

## 8. Concurrency model

* **WAL writer**: one OS thread; producers are async and bounded by an
  in-flight byte semaphore.
* **Engine state**: a `parking_lot::RwLock` over memtables and segment lists,
  held only for in-memory updates (never across I/O).
* **Maintenance**: flush, compaction, retention, and backup are serialized by
  the async manifest mutex; their I/O runs on Tokio's blocking pool.
* **Queries**: take a snapshot (memtable batches are `Arc`-shared Arrow
  arrays, segments are `Arc` handles) and never block ingestion.

## 9. Memory bounds

| Consumer | Bound | Config |
|---|---|---|
| WAL queue | `max(256 MiB, max_record)` bytes in flight | derived |
| Memtables | hard limit → retryable `RESOURCE_EXHAUSTED`; freeze at `memtable_flush_bytes` or `memtable_max_age` | `storage.*` |
| Query operators | per-query `FairSpillPool` | `query.memory_limit_bytes` |
| Concurrent queries | semaphore | `query.max_concurrent_queries` |
| Request size | decoded size limit (gRPC and HTTP, post-decompression) | `server.max_request_bytes` |
| Trace filters | one per segment, loaded lazily, **not evicted** | RISKS R-09 |
| Compaction | `max_input_bytes` of inputs read into memory | `storage.compaction_max_input_bytes` |
