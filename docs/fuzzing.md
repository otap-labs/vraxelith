# Fuzzing

Coverage-guided fuzzing of every decoder that reads untrusted bytes: the
on-disk formats and OTLP requests (PLAN step 3, PRODUCTION_READINESS
Gate 3).

## Decoders and targets

| Decoder | Production entry point | Fuzz target | Accepted input must | Malformed input must |
|---|---|---|---|---|
| WAL segment (header, framed records) | `vraxelith_wal::scan_segment` (recovery, replay, startup preflight) | `wal_segment` | Return records in order with contiguous sequence numbers; valid prefix = header + delivered records; end `Clean` exactly at end of file | Return a corruption error, or end `Invalid` at the first bad record |
| WAL watermark (`wal/SYNCED`, two slots) | `vraxelith_wal::watermark::read` | `wal_watermark` | Agree with an independent oracle of the documented slot rules | Return a corruption error (wrong length, any damaged written slot) |
| WAL recovery (watermark + segments) | `Wal::open`, `Wal::replay` | `wal_recovery` | Replay contiguous records; a second open replays the same records and truncates nothing | Return an error |
| WAL payload, then the OTLP request inside, then conversion (the replay chain) | `IngestPayload::decode` | `wal_payload` | Round-trip through `encode`; convert as below | Return a corruption or `IncompatibleSchema` error |
| Manifest (JSON envelope, CRC, body) | `Manifest::load` | `manifest` | Round-trip through `store` and `load` | Return a corruption error |
| Trace filter (`.tfilter`) | `TraceFilter::from_bytes` (what `TraceFilter::load` runs after its CRC check), `may_contain` | `trace_filter` | Answer lookups without panicking | Return an error |
| OTLP logs, traces, metrics | `prost` decode, then `convert_logs` / `convert_spans` / `convert_metrics` (server and replay) | `otlp_logs`, `otlp_traces`, `otlp_metrics` | Accept or reject every log record, span or data point (accepted + rejected = total); produce the signal's schema | Return a decode or conversion error |
| Parquet segment | `segment::read_parquet`: the decoder behind `verify` and compaction, run here without the CRC check that precedes it in production | `segment_parquet` | Decode | Return an error |

The OTLP targets cover network input; all others are on-disk structures.
Not fuzzed: the query path's Parquet reads through DataFusion (a different
reader over the same `parquet` crate), the `LOCK` file (never decoded), the
TOML configuration, and the SQL API's JSON request bodies.

Every target calls the production function; a rejection of malformed input
is the expected outcome, and only documented invariants of accepted input
are asserted (`fuzz/src/lib.rs`). File targets read a mode byte first: with
bit 0 set the harness recomputes the format's checksums (WAL header and
records, watermark slots, manifest envelope), so mutations reach the
structural checks behind them.

## Seeds

`fuzz/seeds/<target>/` holds small valid files produced by the real
writers (`crates/vraxelith-bench/src/bin/fuzz_seeds.rs`): an engine ingests
one request per signal (WAL segment, `SYNCED`), flushes (manifest, Parquet
segments, trace filters), and the same requests are encoded as the server
receives them and as the engine logs them.

## Running

Everything stays inside the repository: a nightly toolchain in
`.cargo-home/rustup`, `cargo-fuzz` in `.cargo-home/bin`, build output in
`target/fuzz`, scratch files in `.tmp`.

```bash
scripts/fuzz.sh setup                  # nightly toolchain + cargo-fuzz
scripts/fuzz.sh seeds                  # regenerate fuzz/seeds
scripts/fuzz.sh build                  # build all targets (AddressSanitizer)
scripts/fuzz.sh run TARGET SECONDS     # one target; corpus fuzz/corpus/TARGET
scripts/fuzz.sh all SECONDS            # every target in turn
scripts/fuzz.sh repro TARGET FILE      # rerun one input
```

libFuzzer options: `-timeout=$FUZZ_TIMEOUT` (default 60 s),
`-rss_limit_mb=2048` (also the malloc limit), `-print_final_stats=1`. Each
run appends a summary line (executions, corpus size, user and system CPU
seconds of the whole process tree) to `.tmp/fuzz-logs/summary.txt`.

Toolchain used: `rustc 1.102.0-nightly (c7d5ba59d 2026-11-20)`,
`cargo-fuzz 0.13.2`, `libfuzzer-sys 0.4`. `fuzz/Cargo.lock` is aligned with
the workspace lockfile, so the fuzzed `parquet`, `arrow`, `prost` and
`xorf` versions are the ones the engine ships (`parquet 59.3.2`).

## Findings

| # | Target | Finding | Root cause | Fix | Regression test |
|---|---|---|---|---|---|
| 1 | `trace_filter` | Panic: index out of bounds in `xorf` lookup (after 4 runs) | `TraceFilter::from_bytes` accepted a descriptor addressing fingerprints beyond the array | Validate segment length, mask, segment count (at least one) and array size | `trace_filter_with_a_descriptor_beyond_its_fingerprints_is_rejected` |
| 2 | `trace_filter` | Same panic, consistent array size but zero segments (after 159,601 runs, with fix 1) | Fix 1 assumed at least one segment | Require at least one whole segment | Same test, second fixture |
| 3 | `segment_parquet` | Panic in `parquet` 59.3.2 (`map_array.rs:102`, "Not all children array length are the same!") | Upstream decoder `unwrap()` on malformed input; compaction turned the panic into a fatal engine error | `read_parquet` reports a decoder panic as `Error::Corruption` | `parquet_decoder_panic_is_reported_as_corruption` |
| 4 | `segment_parquet` | Slow inputs (libFuzzer "slow unit"): a 14-byte file (`cbcb d2cb 6e11`, footer length 6, `PAR1`) takes 9.5 s of CPU to reject without AddressSanitizer (21 s with it); a mutated 10.5 KB segment takes 12.8 s (with it) | Upstream `parquet` 59.3.2 decoding: the footer's Thrift data declares a huge element count that is iterated without consuming input | Not fixed upstream. Every segment read (`verify`, compaction, queries) checks the manifest CRC first, so a file damaged before that check is never decoded; queries cache the check per segment instance, so in-place damage after a query's check is caught by `verify` and compaction, not by later queries (RISKS R-35) | 14-byte input: `tests/fixtures/fuzz/segment_parquet-slow-footer.parquet`; `a_corrupt_footer_is_never_decoded` |
| 5 | `wal_recovery` | Panic: "attempt to add with overflow" in `WatermarkFile::store` (after ~2.5 h) | A `SYNCED` slot with a valid checksum and counter `u64::MAX` was accepted; the next store overflowed (release builds wrapped to 0 and kept the stale slot newest) | The writer cannot reach `u64::MAX`, so such a slot is damaged: recovery refuses it; `store` uses `checked_add` | `exhausted_slot_counter_is_corruption` |
| 6 | `segment_parquet` | Out of memory: a 16 KB file makes decoding request one 8.39 GB allocation (qualifying campaign, after 10 minutes) | Upstream `parquet` 59.3.2: `ByteArrayDecoderPlain::read` (`byte_array.rs:382`, dictionary page of a string column in a map) reserves a size read from the file | Not fixed upstream. As for finding 4: the manifest CRC check before every segment read, with the same per-instance query cache (RISKS R-35) | 16 KB input: `tests/fixtures/fuzz/segment_parquet-oom-dictionary.parquet`; `a_corrupt_segment_fails_the_query` (CRC check before decode) |

Inputs: `crates/vraxelith-storage/tests/fixtures/fuzz/`, and every crash
input is replayed first by later campaigns from `fuzz/seeds/*/regression-*`.
Fixes: findings 1-3 in `39057f6`, finding 5 in `cbe3021`. While triaging
finding 3, compaction was found to decode inputs without checking their
CRCs (RISKS R-34, fixed in `0224f79`).

## Campaigns

Campaigns run from a separate worktree pinned to one commit, so edits on
`main` cannot change the fuzzed code. CPU time is the user plus system time
of each run's whole process tree, as `scripts/fuzz.sh` records it.

### Smoke (2026-11-21, commit `4011c35`, 60 s per target, one process each)

| Target | Executions | Corpus | CPU s (user + sys) | Result |
|---|---|---|---|---|
| wal_segment | 107,187 | 204 | 44.8 | Clean |
| wal_watermark | 31,345 | 149 | 10.4 | Clean |
| wal_recovery | 52,303 | 311 | 26.3 | Clean |
| wal_payload | 872,021 | 1,883 | 61.6 | Clean |
| manifest | 31,502 | 1,140 | 10.8 | Clean |
| trace_filter | 11,344,936 | 35 | 61.8 | Clean |
| otlp_logs | 1,465,754 | 1,303 | 61.6 | Clean |
| otlp_traces | 844,757 | 1,147 | 61.6 | Clean |
| otlp_metrics | 942,034 | 1,417 | 61.6 | Clean |
| segment_parquet | 81,392 | 1,307 | 51.8 | Clean (decoder panics are reported as corruption) |

The I/O-bound targets (WAL, manifest, Parquet) write each input to a file
and use less than one CPU per process.

### Exploration campaign (2026-11-21, commit `4011c35`, not qualifying)

One process per target from 09:23 (planned 3.5 h). Six targets stopped
within 35-78 minutes on libFuzzer timeouts (`-timeout=10`): the inputs run
in 2-39 ms alone, and the stops came in two bursts across independent
processes while the machine ran other builds (load average 16-21 on 16
cores), so they were system stalls, not hangs. Those targets were restarted
at 10:45 with `FUZZ_TIMEOUT=60`, two processes each for the five I/O-bound
targets. At 12:05 `wal_recovery` found finding 5, so this campaign cannot
count for Gate 3; it was stopped at 12:21 after the fix.

| Target | Runs | Executions | Corpus | CPU s |
|---|---|---|---|---|
| wal_segment | 3 | 14,731,316 | 810 | 9,460 |
| wal_watermark | 3 | 18,008,341 | 646 | 6,173 |
| wal_recovery | 3 | 1,044,884 | 968 | 2,117 |
| wal_payload | 1 | 30,414,587 | 4,583 | 9,841 |
| manifest | 3 | 14,991,223 | 18,482 | 7,489 |
| trace_filter | 1 | 899,655,612 | 46 | 9,843 |
| otlp_logs | 1 | 47,812,361 | 2,876 | 9,845 |
| otlp_traces | 2 | 24,754,848 | 3,218 | 7,330 |
| otlp_metrics | 1 | 29,992,734 | 2,925 | 9,841 |
| segment_parquet | 3 | 8,026,425 | 6,672 | 10,943 |
| **Total** | 21 | 1,089,432,331 | | **82,882 (0.96 CPU-days)** |

Results: finding 5 (crash), finding 4 (two slow units), six
stall-induced timeouts (triaged as above). Its corpus seeds the qualifying
campaign.

### Qualifying campaign (Gate 3)

Commit `b655ab7` (fixes for findings 1-3 and 5), started 12:23 with
`FUZZ_TIMEOUT=60`: one process each for the CPU-bound targets and two each
for the I/O-bound ones, 3 h per process (10,800 s). It started from the
exploration corpus. A top-up at 15:25 ran one more 600 s process per gate
target on the same commit and corpus. Commands, from the worktree:

```bash
FUZZ_TIMEOUT=60 scripts/fuzz.sh run TARGET 10800   # per process
FUZZ_TIMEOUT=60 scripts/fuzz.sh run TARGET 600     # top-up, per target
```

Gate targets (3 h runs plus the 600 s top-up):

| Target | Runs | Executions | Corpus | CPU s (user + sys) | Result |
|---|---|---|---|---|---|
| wal_segment | 3 | 21,720,781 | 1,044 | 12,631 | Clean |
| wal_watermark | 3 | 24,243,320 | 706 | 7,676 | Clean |
| wal_recovery | 3 | 1,324,378 | 1,377 | 2,625 | Clean |
| wal_payload | 2 | 35,315,536 | 6,123 | 11,342 | Clean |
| manifest | 3 | 18,823,002 | 28,180 | 9,793 | Clean |
| trace_filter | 2 | 1,181,198,341 | 57 | 11,349 | Clean |
| otlp_logs | 2 | 71,017,176 | 4,728 | 11,350 | Clean |
| otlp_traces | 2 | 56,734,681 | 4,793 | 11,351 | Clean |
| otlp_metrics | 2 | 46,730,486 | 4,234 | 11,343 | Clean |
| **Total** | 22 | 1,457,107,701 | | **89,460 (1.035 CPU-days)** | |

Every run exited 0, the time limit ended it, and it left no crash, timeout
or out-of-memory input. The 3 h runs alone measured 85,199 CPU s
(0.986 CPU-days), short of one CPU-day, so the top-up added 4,261 CPU s.
The I/O-bound targets (WAL, manifest) spend most of their CPU time in the
kernel writing each input to a file, so their user time is lower.

Fifteen libFuzzer "slow unit" reports (wal_segment 4, wal_watermark 4,
wal_recovery 3, manifest 4) are not findings. Each input reruns in
2-27 ms alone (`-runs=3`). The reports came from stalls while 15 processes
shared 10 cores on a WSL2 virtual disk. They are archived outside the
corpus.

Excluded from the gate: `segment_parquet`. It fuzzes the upstream
`parquet` decoder directly, without the CRC check that every production
read now runs first (RISKS R-35). Its two processes stopped on
out-of-memory reports after 552 s and 2,113 s: 327,051 and 1,322,656
executions, 2,166 CPU s in total. Both inputs make `parquet` 59.3.2
request one large allocation (8.39 GB and 5.91 GB) while decoding a
dictionary page (finding 6). The gate counts the production path instead:
a segment that does not match its manifest CRC when it is checked is never
decoded (`crates/vraxelith-query/tests/segment_checks.rs`, compaction and
`verify` tests). `verify` and compaction check each read afresh; queries
check once per segment instance, so in-place damage after that check
reaches the decoder on later queries until `verify` or a restart detects it. Malformed files with a matching CRC remain an upstream residual,
to be reported.

Verdict: Gate 3 met for the WAL (segment, watermark, recovery, payload),
manifest, trace-filter and OTLP decoders. That is at least one CPU-day on
commit `b655ab7` with no crashes. Parquet segments are covered by the CRC
gate, not by the fuzzing campaign.
