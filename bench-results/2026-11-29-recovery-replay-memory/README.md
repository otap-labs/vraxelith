# Recovery replay memory: whole-backlog staging (before) and incremental replay (after)

Base: `ea0ec9a` (main after #11; #12 not included). Restart-only change; no load benchmark.

## Fixture (`recovery_probe gen`, normal ingest, `wal_sync = always`)

Both sizes use the same request shape and recovery configuration
(`memtable_hard_limit_bytes = 256 MiB`, so the recovery flush threshold is 128 MiB):

- **Logs:** each request is about 2.2 MB encoded: 2,000 rejected records (invalid
  `trace_id` length, 1,000-byte bodies) and 200 accepted rows.
- **Spans:** a second stream, 30 spans per request.
- **Duplicates:** every fifth request is ingested twice.
- **Flushed prefix:** 10 requests per stream are flushed first. The process then
  exits without a final flush.

`recovery_probe inspect` (read-only) reports how much WAL requires replay:

| | Records requiring replay | Encoded bytes requiring replay | Largest record | WAL segments | Already flushed, still in the WAL (skipped) |
|---|---|---|---|---|---|
| Small (20 requests per stream) | 48 | 52.2 MB | 2.19 MB | 2 | 24 records, 26.2 MB |
| Large (400 requests per stream) | 960 | 1,044.7 MB | 2.19 MB | 17 | 24 records, 26.2 MB |

## Startup (`recovery_probe open`)

- Fresh process, on a fresh copy of the fixture.
- Three runs per version, alternating parent and fix.
- Values were identical across runs except time and RSS (ranges shown).

| Backlog | Version | Encoded payload held by replay at once | Peak live heap | Peak RSS | Recovery time | Rows recovered (logs, spans) |
|---|---|---|---|---|---|---|
| Small | parent | 52.2 MB | 56.7 MB | 65.3-65.6 MB | 0.18-0.21 s | 7,200, 1,080 (= expected) |
| Small | fix | 2.19 MB | 13.0 MB | 23.1-23.4 MB | 0.17-0.19 s | 7,200, 1,080 (= expected) |
| Large | parent | 1,044.7 MB | 1,051.1 MB | 1,061.2-1,061.3 MB | 3.08-3.12 s | 98,400, 14,760 (= expected) |
| Large | fix | 2.19 MB | 75.8 MB | 163.5-163.7 MB | 2.55-2.62 s | 98,400, 14,760 (= expected) |

Definitions:
- **Encoded payload held at once:** `RecoveryInfo::replay_peak_payload_bytes`.
  - Parent (`parent-diagnostic.patch`, record-only): the encoded payload bytes
    collected in `pending`. They are all held until the scan ends.
    The patch also adds the `recovery-after-flush` failpoint, used only by the
    parent test run; it compiles to nothing in the probe build.
  - Fix: the largest record, since replay holds one at a time.
- **Peak live heap:** bytes allocated and not yet freed (counting global allocator),
  peak during `Engine::open` above the level before it.
- **Peak RSS:** `VmHWM` of the probe process.

No recovery flush ran in these probes: the accepted rows stay below 128 MiB. The tests
cover recovery flushes.

## Bounded now, and what is not

- **Bounded:** encoded WAL payload held by replay. It is at most the largest replayed
  record, bounded by `max_record_bytes`, independent of the backlog size.
- **Not bounded by this change:**
  - converted rows in memtables (up to half of `memtable_hard_limit_bytes` before a
    recovery flush): most of the fix's 75.8 MB live heap on the large backlog, which
    has 113,160 rows;
  - the WAL reader's buffers (1 MiB plus one record);
  - the flush's own memory;
  - allocator retention (RSS above live heap).

Binaries (sha256 prefixes) are in `sha256.txt`; raw outputs are in `runs/`.
