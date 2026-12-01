# Status

_Last updated: 2026-11-28._ Checkpoint for continuing work in a new session.

## Where things stand

Milestones as in `PLAN.md` (reordered after the 2026-11-14 external
review):

| Milestone | State | Notes |
|---|---|---|
| 0-2 Research, requirements, vertical slice | Complete | |
| 3A Storage correctness | Complete | Done: crash safety, recovery, compaction, retention, WAL synced watermark with conservative recovery (R-02, step 1). Done: schema versions (version contract, reader rule, compatibility fixtures in both directions; migrations deferred by decision, step 4). Done: disk-full/EIO (ENOSPC and EIO at WAL write, segment write with restart and same-process retry, and manifest publication, step 2). Done: fuzzing (10 targets, 4 decoder findings fixed, Parquet reads CRC-gated; 1.035 CPU-days without crashes, Gate 3, step 3). Real power-loss validation is Gate 9 (milestone 6, step 27) |
| 3B OTel correctness | Complete | Done: conformance fixtures, typed values, scope/resource/schema_url, series identity, no-recorded-value, HTTP error bodies (steps 5-9, 11). Done: metric query semantics with reference SQL and fixtures (step 10; exponential-histogram merge query in step 23) |
| 4 Resource safety and performance | Started | Time pruning, trace filters, Parquet pushdown, per-component limits; no global budget |
| 5 Signal usability | Not started | SQL and trace-by-id only |
| 6 Operational release | Partial | TLS, API keys, tenancy, audit log, metrics, backup, verify; no soak, power-loss, runbooks |
| 7 Competitive validation | Not started | In-process harness and internal results only |
| 8+ Expansion | Not started | |

- `PLAN.md` is the authoritative priority order; evidence per capability
  is in `PRODUCTION_READINESS.md`; exact OTLP field coverage is in
  `docs/design/otlp-preservation.md`.
- **Not production-ready.** Open release gates are listed in
  `PRODUCTION_READINESS.md`.

## Verified in this checkpoint

| Check | Result |
|---|---|
| `cargo test --workspace --all-features` | 129 tests pass |
| `cargo clippy --workspace --all-targets` | Clean |
| Benchmarks | Three in-process runs recorded in `BENCHMARKS.md` / `bench-results/` |

The tests include:

- property tests (including WAL truncation and bit flips against the synced
  watermark),
- fault injection at 11 points, plus the `wal-watermark-sync` failpoint,
- OTLP fidelity fixtures through flush, compaction and recovery
  (`vraxelith-storage/tests/fidelity.rs`),
- metric query semantics: the reference SQL of
  `docs/design/metrics-semantics.md` run on fixtures
  (`vraxelith-query/tests/metrics_semantics.rs`),
- schema-version reader-rule tests,
- `google.rpc.Status` bodies for every OTLP/HTTP error,
- a reference-model test across 6 crash/restart cycles,
- a `kill -9` test of the real binary that passed 4 separate runs.

## Bugs found and fixed by testing and review

The third review round found two remaining cases, in bugs 4 and 5 below;
both are fixed.

1. **Relative `data_dir` broke queries on flushed segments** (object store
   needs absolute paths).
   - Fix: canonicalize at open.
   - Regression test: `relative_data_dir_is_queryable`.
   - Found by the benchmark harness.
2. **Failpoint tests leaked into parallel tests.**
   - Fix: isolated into their own test binaries.
3. **Converted batches pinned ~40x their size in memtables.**
   - Arrow builders pre-allocate ~1024 slots and the batches kept those
     buffers: a 10-row OTLP request pinned ~100-340 KB for ~4-5 KB of data.
   - Fix: the converter calls `shrink_to_fit` on every column; accounted
     memory per 10-row request dropped from 175-336 KB to 9-15 KB.
   - Found because the new 3B columns pushed
     `concurrent_ingest_and_snapshots_are_consistent` over its memtable
     budget. Relates to R-28 (not resolved by this).
4. **Watermark fallback could truncate acknowledged data** (R-02).
   - If the newest `SYNCED` slot was invalid, recovery fell back to the
     older slot and truncated an invalid tail. Reproduced: ack 2 records,
     damage the newest slot and the 2nd record -> startup succeeded, 1
     record kept, 30 bytes truncated.
   - The third review found a remaining case: ack 2 records, damage the
     newest slot, truncate the WAL exactly after record one (a record
     boundary) -> the log after the older slot looked valid, so startup
     succeeded and record two was lost.
   - Final fix: any damaged written watermark slot (one or both) fails
     startup with corruption; no damaged slot is ever accepted. Slots are
     44 bytes in one sector-aligned 4 KiB block, so with atomic sector writes
     a damaged slot means corruption. WAL segment format version 2 marks a
     watermark-aware build: a missing or never-written `SYNCED` next to a
     format-2 segment with data is corruption; only all-format-1 WALs fall
     back to tail truncation.
   - Regression tests: `damaged_newest_watermark_slot_and_damaged_tail_is_an_error`,
     `damaged_watermark_slot_is_refused_even_when_the_log_looks_intact`,
     `damaged_watermark_slot_and_truncation_at_a_record_boundary_is_an_error`,
     `lost_watermark_file_in_a_current_wal_is_an_error`,
     `legacy_wal_without_watermark_falls_back_to_tail_truncation`;
     unit test `any_damaged_slot_is_corruption`.
   - Found by the second review; the remaining case by the third review.
5. **Converter-v1 WAL replay could resurrect rejected records** (R-03).
   - Replaying converter-v1 WAL requests with converter v2 could accept
     records v1 rejected (e.g. a no-recorded-value point), changing the
     acknowledged dataset.
   - The third review found a remaining case: `Engine::open` ran the
     mutating `Wal::open` (new format-2 segment, watermark update) before
     the converter check, so a refused start changed the WAL and the old
     build could no longer read it.
   - Final fix: older converter versions are refused with
     `IncompatibleSchema` by a read-only startup preflight (load `MANIFEST`,
     check the table schema version, `check_wal_replayable`) that runs
     before recovery mutates anything. A refused start leaves every file
     name and byte of the data directory unchanged (lock file aside), so the
     previous build can still open it. The in-place schema upgrade is still
     persisted only after every WAL payload decoded.
   - Regression tests: `wal_written_by_an_older_converter_is_refused_not_reinterpreted`
     (asserts the file tree is byte-identical after the refused start),
     `converter_versions_on_replay`,
     `empty_data_directory_with_old_schema_version_is_upgraded`.
   - Found by the second review; the remaining case by the third review.
6. **`verify` could decode a different file from the one it checked.**
   - `Engine::verify` checked a segment's CRC, then reopened the path to
     decode it, so a file replaced in between was decoded unchecked.
   - Fix: open once, check length and CRC32C afresh (not the per-handle
     query cache), decode that same file.
   - Regression tests: `verify_decodes_the_file_it_checked` (failpoint
     between check and decode), `corrupt_segment_is_detected_by_verify`
     (in-place damage after a query's check).
   - Found by review of the step 3 evidence.

## Most important next steps

In `PLAN.md` order:

1. **4, PLAN step 12:** sustained mixed-load baseline done
   (`bench-results/2026-11-21-sustained/`): 50,000 records/s stable only
   with `MALLOC_ARENA_MAX=2`; 100,000 failed because a compaction round
   blocks flushes (R-36); with glibc defaults RSS grows far beyond live
   heap (R-28). At a fixed 25,000 records/s the production server shows
   the same growth (`bench-results/2026-11-22-r28/`). It is free memory
   retained in glibc arenas. In the server (diagnostic build),
   `malloc_trim(0)` after each compaction round that merged cut RSS at end
   of load from 12.6 to 0.56 GB at 25,000 records/s for about 3% CPU
   (`bench-results/2026-11-22-r28-server-trim/`). At 50,000 records/s
   it kept RSS at 3.7-4.3 GB where every untrimmed run hit the 16 GiB
   guard at 304 s, with no repeatable latency change. It adds its own
   duration (up to 0.4-1.1 s) to flushes already waiting on compaction
   (`bench-results/2026-11-22-r28-server-trim-50k/`). Not enabled by
   default yet. R-36 at 50k (`bench-results/2026-11-22-r36-flush-priority/`):
   letting a due flush go between merges and before the trim removed the
   backpressure stalls (0 retries). The longest flush wait is still
   36-44 s, set by single logs merges of 35-42 s. An offline,
   benchmark-only streaming merge on the captured logs merge took 14.6 s
   instead of 33.7 s and 0.41 GB instead of 8.8 GB of live heap, with
   byte-identical output (`bench-results/2026-11-22-stream-merge/`). In the
   server at 50k, with only logs merges switched, the longest wait behind
   an in-progress logs merge fell from 33-35 s to 11-12 s. Peak RSS fell
   from 12 to 5 GB
   (`bench-results/2026-11-22-stream-merge-server/`). Logs compaction now
   streams by default (`7e0ef45`). On a wide fixture it used 1.18 vs 4.6 GB
   of heap. In a 50k smoke with production defaults, the old server hit the
   RSS guard at 333 s and the new one completed, but RSS still grows
   (`bench-results/2026-11-23-logs-stream-merge/`). Trim after compaction
   on top of it: RSS 4-5 GB instead of 14-15 GB at the end of load, and
   0.4 instead of 4.8 GB after idle, for about 2% CPU
   (`bench-results/2026-11-23-trim-streaming-50k/`). Promoted in
   `d35e69e`: on by default on Linux/glibc (`storage.compaction_malloc_trim`
   to disable), running a due flush first. Ordering A/B
   (`bench-results/2026-11-23-trim-order-50k/`): far fewer flushes wait
   behind the trim, at the same memory and CPU. A 10 s fallback trim
   during merging rounds is now on by default
   (`storage.compaction_malloc_trim_fallback`; `"off"` for round-end
   only). At 75k it cut peak RSS from 10.9-11.4 to 4.2-4.4 GB with no
   measured CPU or latency cost
   (`bench-results/2026-11-29-trim-fallback-75k/`). Flush priority between
   merges promoted (`f657e85`). Due flushes no longer wait for additional
   merges (45-75 s per run before, about 1 s after), and the longest flush
   wait fell from 17-19.5 to 10-16 s. A flush still waits for the merge
   already running (R-36)
   (`bench-results/2026-11-24-flush-priority-50k/`).
   Step 13 started: the memtable hard limit is now enforced under
   concurrent ingestion (final check under the ingest-order lock, before
   WAL submission); memtable bytes only (R-28). At 50k it has no
   measurable cost: ingest-order hold time 40.90 vs 40.69 us mean, within
   run-to-run spread (`bench-results/2026-11-24-admission-50k/`). Recovery fixes (R-37): a
   missing `MANIFEST` in an existing database, and a lost WAL segment at or
   after the start of the log (now recorded in `wal/SYNCED`, version 2
   slots), are refused with every file kept instead of silently losing
   acknowledged rows. A lost `wal/` directory is now refused too (manifest
   format 2 records `wal_required`; backups restore without a WAL). Not
   detected: losses before the first start after upgrading, a foreign
   `wal/` (R-37 mitigated).
   Performance work resumed after the recovery fixes:
   - **Admission check:** no measurable cost at 50k
     (`bench-results/2026-11-24-admission-50k/`).
   - **Collector transport:** an OpenTelemetry Collector in front of the
     server delivered every record at 50k over both OTLP/gRPC and
     OTLP/HTTP protobuf, with the same CPU. Export round trip about 21 ms,
     half of it server ingest; no queue wait; end to end dominated by the
     200 ms batch timeout
     (`bench-results/2026-11-24-collector-transport-50k/`).
   - **Collector rate ramp (gRPC):** pre-registered verdicts 50k 1/1,
     75k 1/2 (one marginal miss on the live-segment trend), 100k 0/2;
     75k is not established as sustained capacity. Every record was still
     delivered, but at 100k live segments and memtables grew during the
     load, with one memtable-budget rejection.
     Compaction falls behind first: merges do not scale with rate, and a
     merge holds the manifest lock that flushes need
     (`bench-results/2026-11-24-collector-rate-ramp/`).
   - **Compaction backlog at 75k (30-minute runs):**
     - Work eligible for compaction did not keep growing in the one
       complete 75k run. The second hit the 16 GiB RSS guard during a
       level-3 metrics merge, so the pre-registered answer is not
       established.
     - Flushes wait behind 25-55 s merges that hold the manifest lock.
       Memtables reach the 1 GiB limit at 75k, with rejections and
       Collector retries, and came within 115 MB of it at 50k.
     - Level-3 span and metric merges add 8-11 GB of RSS (R-28).
       Offline, one captured level-3 metrics merge (9.4 MB) peaked at
       10.3 GB of live heap and took 43 s on the production in-memory
       path. The existing streaming merge, called as a diagnostic, used
       359 MB and took 17.4 s, with equivalent output
       (`bench-results/2026-11-25-metrics-merge-offline/`). Production
       still merges metrics in memory.
     - Streaming metrics compaction, diagnostic toggle
       (`bench-results/2026-11-25-stream-metrics-ab/`):
       - Correct on low-duplication data: every documented answer holds
         through compacted segments.
       - In a 75k A/B it removed the metrics merge spike: +0.7 to +1.5 GB
         against +6.0 to +14.5 GB.
       - The server still fails 75k: level-3 spans merges add 7.5-11.1 GB
         (one guard stop per arm), and memtables reach the limit.
       - Promoted: metrics compaction now streams by default, through
         `merge_segment_files`. Spans still merge in memory. R-28 and R-36
         stay open, and the 75k verdict stands.
       - Offline level-3 spans merge (captured, comparable to the guard
         stops, 14.5 MB): in memory 44-46 s and 10.35 GB of heap;
         streaming (probe only) 18 s and 404 MB, with byte-identical
         output (`bench-results/2026-11-25-spans-merge-offline/`). Spans
         still merge in memory.
       - Streaming spans, diagnostic
         (`bench-results/2026-11-26-spans-stream-ab/`):
         - Correct on low-duplication spans.
         - In a 75k A/B, large span merges rose at most 2.3 GB, against
           5.1-14.7 GB in memory, and flush waits behind span merges
           halved. Predeclared Q1 verdict: waits reduced, spike not (one
           merge exceeded the 2.0 GB bound).
         - 75k still not met: memtables reach the limit, and logs merges
           now dominate flush waits.
         - Promoted (2026-11-26): span streaming is the default, so every
           signal now compacts through the streaming merge.
         - Recorded as is: the predeclared 2.0 GB server-RSS criterion
           failed (one merge rose 2.3 GB), and sustained 75k was not met.
         - R-28 and R-36 stay open.
       - Proposed, for review: concurrent flush and compaction preparation
         with one serialized manifest publication path
         (`docs/design/concurrent-flush-compaction.md`). It is motivated by
         the 48-69 s longest flush waits in the all-streaming runs. The
         overlap is not implemented. Its writer-ownership prerequisite is
         implemented, with scheduling still serialized:
         - owned work is either admitted and awaited by shutdown, or
           refused before it starts;
         - blocking writers and obsolete segment handles hold the
           data-directory lock until they finish;
         - an owned operation dropped with its runtime marks the engine
           fatal before releasing its locks, so a retained engine cannot
           publish over an orphaned writer (storage-engine.md F33-F35).
         - Flush and merge are split into preparation (write and sync the
           output) and publication (store the manifest, then swap
           in-memory state), with the manifest lock still held across both
           phases. Prepared output stays invisible until publication; a
           restart before it recovers every row; a failed or ambiguous
           store leaves the output in place (F36).
         - One segment-id allocator, shared by flush and merge
           preparation, reserves every output's id before its files are
           written. Publication never moves `next_segment_id` backward;
           abandoned ids are gaps; a restart reuses an id only after its
           orphans are removed; a preparation that fails in process removes
           its own files; exhaustion is refused without wrapping (F37).
         - Maintenance memory reservations (F38): one byte budget
           (`storage.maintenance_memory_bytes`, 1.5 GiB) with a
           flush-only reserve. A flush reserves before it concatenates and
           splits; oversized flushes take shared memory, and flushes
           larger than the budget run alone; none is skipped. Merges
           account inputs, decoded batches, output batch, writer, hashes
           and filter; they shrink, are deferred, or are marked unfit and
           stay readable while other groups merge. Reservations end with
           preparation, including on errors, and stay with a blocking
           worker until it finishes. Only a group's own evidence makes it
           unfit (not the bytes-per-row hint another merge left), and the
           merge read is held to each input's manifest length (F39).
           Offline, on the saved level-3 metrics fixture with a 200 MiB
           merge share: 16K-row batches
           (`bench-results/2026-11-27-merge-shrink-offline/`).
         - First overlap milestone, explicit calls (F40): `flush_slot`,
           `compaction_slot` and a publication lock. A flush publishes
           while a prepared merge waits (design 9.1; timed out on
           `9a804f4`); retention, fatal publication and backup during a
           paused merge are covered.
         - Two background workers (F41): `run_maintenance` runs a flush
           worker and a compaction worker independently; a background
           flush publishes while the background merge is paused (design
           9.2; timed out on `47c8940`). Age deadlines wake the flush
           worker when ingest goes quiet; idle or deferred compaction
           waits for a wake; the trim runs after the round released its
           slot and memory. Shutdown wakes and joins both workers and
           waits for a merge in progress (merges do not abandon at
           shutdown).
         - 75k concurrency A/B (design 10), A = `d4fc6ad`, B = `f852202`
           (the combined change), ABBA, all four runs complete; results
           2026-11-28 in `cc0b92d`
           ([`bench-results/2026-11-28-concurrency-ab-75k/`](bench-results/2026-11-28-concurrency-ab-75k/README.md)):
           - Question A, did concurrent preparation remove flush waits
             behind merges: **no**. The merge overshoot rule failed: up
             to 289 MB above one output batch on high-fan-in merges.
             Waits themselves fell: longest due-to-publication 2.0 and
             1.9 s against 70.4 and 47.7 s.
           - Question B, was sustained 75k met: **met** in both B runs.
             C1-C6 pass, with 0 rejections, 0 retries and exact delivery
             (the A runs fail C4 and C5).
           - Peak RSS rose to 12.0 and 12.6 GB (A: 6.9 and 5.3 GB). Not
             judged; R-28 stays open.
         - Follow-up 75k A/B, A = `d4fc6ad`, B = `de1afdc` (the same
           change plus early release of finished input batches), ABBA,
           all four runs complete; results 2026-11-28 in `6d55b63`
           ([`bench-results/2026-11-28-concurrency-ab-75k-early-release/`](bench-results/2026-11-28-concurrency-ab-75k-early-release/README.md)).
           The verdicts above for `f852202` stand.
           - Question A: **yes**. The merge overshoot rule passed: no
             checkpoint over by more than its batch (0 of 12,767 and
             13,360). Longest due-to-publication 1.8 s in both B runs
             against 46.8 and 66.2 s.
           - Question B: **met** in both B runs. C1-C6 pass, with 0
             rejections and 0 retries; post-drain row counts matched the
             offered counts for each signal.
           - Peak RSS 10.5 and 11.3 GB (A: 5.0 and 7.1 GB). Not judged;
             R-28 stays open.
           - Reader's guide to both: [`docs/benchmarks.md`](docs/benchmarks.md).

     (`bench-results/2026-11-25-compaction-backlog-75k/`)

   Remaining step 12 methodology: the rate ramp over OTLP/HTTP, longer
   runs to establish compaction equilibrium, cold cache, cardinality churn,
   realistic data.
2. **4, PLAN step 12:** reduce the post-3B ingest regression (R-33).
   Attributed (`bench-results/2026-11-21-r33/`): the throughput loss of
   13-31% is the watermark `fdatasync` on the group-commit path. At 32
   writers, disabling it increased throughput by 14-24% relative to the
   durable build (larger commit groups help explain the narrower gap). The CPU increase is mostly
   conversion at small batches. Next: a change that keeps the
   acknowledgement guarantee, measured on bare metal too, and a cheaper
   per-request conversion.
3. **4, PLAN steps 12-21:** benchmark methodology, global memory budget,
   then flush parallelization (bottleneck above ~250k records/s;
   BENCHMARKS.md) and trace-by-id scaling at 10^3-10^4 segments (ADR-0004
   revisit).
4. Make the repository public once ready (licence: Apache-2.0).

## How to resume

```bash
cd vraxelith && source scripts/env.sh   # repo-local CARGO_HOME, TMPDIR
cargo test --workspace
```

- All build artifacts, caches, and temp files stay inside the repository
  (`target/`, `.cargo-home/`, `.tmp/`, git-ignored).
- Git is local only (no remote configured).
