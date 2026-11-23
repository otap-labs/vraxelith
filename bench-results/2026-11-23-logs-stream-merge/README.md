# Logs compaction streams its inputs: wide-fixture check and 50k smoke

Change under test: `7e0ef45` (`storage: stream logs compaction merges`).
- **Logs.** Compaction merges logs with the streaming k-way merge
  (`crates/vraxelith-storage/src/stream_merge.rs`), called by
  `merge_segment_files` for `Signal::Logs`.
- **Spans and metrics** keep the in-memory merge
  (`merge_segment_files_in_memory`).
- **Unchanged:** picker, manifest publication, WAL, scheduler and allocator
  settings.
- **Same code in both places.** `Engine::merge` and `merge_probe --arm
  production` call the same function. `--arm in-memory` runs the previous
  logs path, as the baseline.

PLAN step 12; R-28 and R-36 stay open.

## Tests (in the regular storage suite)

- **Engine-level regression**
  (`tests/engine.rs::compaction_refuses_a_logs_input_out_of_sort_order_at_a_batch_boundary`).
  - **Setup.** Three logs segments in one partition. The 70,000-row one is
    rewritten so its first 65,536 rows and the rest are each sorted, but
    the rest starts below the first part's last row: the disorder sits
    exactly at the merge batch boundary. Its manifest length and CRC are
    updated, so the checksum check passes.
  - **Outcome.** `compact()` fails with `Corruption("... out of sort order
    at a batch boundary (row 65536)")` naming the segment.
  - **Nothing published.** The `MANIFEST` bytes are unchanged and no output
    segment exists. The three inputs stay live and every row stays readable
    (reference model). The engine stays writable.
  - **Cleanup on reopen.** The failed write's `.parquet.tmp` is removed as
    an orphan; afterwards the inputs are still live and readable.
  - **Discrimination.** The test fails with the order check disabled.
- **Unit tests** (`stream_merge::tests`):
  - **Equal keys with different payloads** across inputs: streaming keeps
    input order, then row order. Both merges keep the same full rows.
  - **Exact duplicate rows**, within an input and across inputs, keep
    their multiplicity through `merge_segment_files`.
  - **Trace filters** contain every trace id.
  - **Checksum mismatch** is reported as corruption.
  - **Order errors** within a batch and at a batch boundary.
- **Fault points.** The streaming path hits the existing
  `compaction-before-write` failpoint, and its output goes through the
  same atomic write with the `segment-*` failpoints. The crash suite
  (`--all-features`), whose compactions include logs, passes: its logs
  compactions now stream.
- **Workspace.** `cargo test --workspace --all-features` passes (115
  tests), as do `cargo clippy --workspace --all-targets --all-features -D
  warnings` and `cargo fmt --check`.

## 1. Wide, low-duplication logs fixture (offline)

The earlier capture was synthetic and highly duplicated: 99% exact
duplicate rows and 53,272 distinct trace ids in 9.1M rows. So a fixture
with the opposite properties was generated:
- **Generator.** `merge_fixture --out .tmp/merge-wide --rows-per-input
  600000` (`crates/vraxelith-bench/src/bin/merge_fixture.rs`;
  [`offline/fixture-capture.json`](offline/fixture-capture.json) lists the
  inputs and their CRCs).
- **Size.** 4 inputs x 600,000 rows, all in one partition hour with random
  timestamps, so the merge interleaves them.
- **Rows.** Every request has its own seed, and every record has a random
  16-byte trace id and 8-byte span id. Each record also carries 8 extra
  random 24-character attributes and a random body.
- **Totals.** 2.4M rows: 462 MiB of Parquet, under the picker's 512 MiB
  `max_input_bytes`, and 2.48 GB decoded.

Three alternating fresh-process runs per arm on a quiet host (1-minute load
below 2), with glibc defaults and the probe's guards (16 GiB RSS, 6 GiB
reserve). Commands are in [`offline/run.sh`](offline/run.sh). Generated
tables: [`offline/analysis.md`](offline/analysis.md).

| Arm (3 runs) | Merge s | Peak live heap | Peak RSS | Output |
|---|---|---|---|---|
| in-memory (previous logs path) | 25.6-27.6 | 4,599 MB | 4.1-4.2 GB | 483,607,022 bytes |
| production (streaming) | 18.9-19.3 | 1,178 MB | 1.17 GB | byte-identical |

- **Checks: every run of both arms passed.**
  - 2,400,000 rows; output length and CRC match; sorted by
    `(service_name, timestamp)`.
  - The full-row multiset equals the inputs' (0 duplicate rows).
  - All 2,400,000 distinct trace ids are present in the 2.7 MB trace
    filter.
  - The Parquet bytes are identical to the in-memory output. This fixture
    has no equal sort keys (random nanosecond timestamps), so ties are
    covered by the unit test instead.
- **Where the streaming merge's 1.18 GB peak goes:**
  - compressed input files, read whole for the CRC check and decoded from
    memory: 485 MB, bounded by `max_input_bytes`;
  - decoded input batches held at once: up to 500 MB. Each 64K-row batch
    of these wide rows is about 65 MB, and an output batch can reference
    about two per input;
  - one output batch: 53 MB;
  - pending trace-id hashes: 19 MB (2.4M distinct);
  - the Parquet writer's row-group buffer: 10 MB;
  - the rest is decoder and encoder internals.
- **What streaming does not bound.** Its memory follows the number of
  inputs, batch rows times row width, and the compressed input size, not
  the total row count. A batch size in bytes rather than rows, or reading
  inputs in ranges instead of whole, would reduce it further; neither is
  done here.
- **Time.** Parquet encoding takes 12.3-12.5 s of 19 s; decode takes 3.1 s.
  The order check costs 0.01 s.

## 2. 50k smoke with production defaults

- **Arms.** One pair: `base` is the server at `32aea26` (before the
  change) and `new` is `7e0ef45`.
- **Defaults.** No diagnostic switches: no trim, no flush priority, glibc
  defaults, engine defaults.
- **Workload.** The separate `loadgen` at a fixed 50,000 records/s for
  480 s, then 120 s idle, with the same signal mix, fixture-checked
  queries and guards as before (stop at 16 GiB server RSS).
- **Files.** Commands in [`smoke/run.sh`](smoke/run.sh), generated tables
  in [`smoke/analysis.md`](smoke/analysis.md).
- **Binaries (sha256).**
  - base `5cdfacb196d17cd06235306d0384c9521d021947105931b5374963fdeea9a1b0`
  - new `b359ba2a1a1b46984b3ae2c57ed4826d433530bee1c59a2cf92f5746b0d43985`
  - loadgen `60eae05cef2ef3e32705accf70c68f85bfaa4d18553f03971e3b546ab87fbb11`

**Guard stop.**
- `base-1` hit the RSS guard at 332.7 s (16.1 GiB) and was killed. It had
  no retries and no query mismatches up to then.
- `new-1` ran the full 480 s and the idle period. Its peak was 15.06 GB,
  under the guard, and its RSS fell to 5.5 GB after idle.

**Common interval, 0-333 s:**

| Run | RSS at 333 s / max | Peak memtable | Acked rec/s | Retries | Server CPU s per M acked | p99 of per-second request max | Max request | Longest ack gap | Live segments at 333 s | Compactions / flushes |
|---|---|---|---|---|---|---|---|---|---|---|
| base-1 | 16.4 / 16.4 GB (guard) | 428 MB | 49,999 | 0 | 23.8 | 140 ms | 985 ms | 898 ms | 23 | 63 / 107 |
| new-1 | 11.7 / 13.1 GB | 338 MB | 50,000 | 0 | 22.0 | 156 ms | 172 ms | 126 ms | 26 | 63 / 108 |

**new-1 over the full run:**
- Accepted 49,992 of 50,000 records/s, with no retries.
- Ingest p99 61.6 ms; trace and window p99 75 and 30 ms.
- Longest acknowledgement gap 178 ms.
- Peak memtable 546 MB.
- Live segments: 42 at most, 35 at the end of load, 18 at the end of idle.
- No query mismatches.

**Reading the smoke.** It is a single pair, so it shows no regression and
a clear memory improvement over the interval both completed. It does not
show the size of the latency difference; only gaps above 100 ms are
logged. RSS still grows through the load with glibc defaults, because the
allocator keeps freed memory (R-28). The new server's peak, 15.06 GB at
480 s, would reach the guard in a longer run. Without trimming or a
process-wide budget, the change slows that growth but does not stop it.

## Conclusion

Logs-only streaming compaction is ready as implemented. In the 50k smoke
with production defaults it did not regress acknowledgement, retries or
query correctness. It used less memory: 11.7 vs 16.4 GB at 333 s, and
the old server was stopped by the guard. On the wide, low-duplication
fixture it produced byte-identical output with all rows, order and
trace-filter membership correct, using about a quarter of the heap and
RSS of the in-memory merge, in 70% of the time.

Still open:
- **R-28.** RSS growth from allocator retention under glibc defaults, the
  compaction memory of spans and metrics, and no process-wide budget.
- **R-36.** A merge still holds the manifest lock while it runs.

Flush-priority promotion and protobuf profiling remain separate tasks.
