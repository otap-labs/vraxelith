# Successful OTLP ingestion: where the server spends CPU, and reusing HTTP request bytes in the WAL

Milestone 4, step 12. Base: `3a869d2` (main after PR #23).

**Outcome: keep the current path. Do not pursue byte reuse now, and do
not evaluate borrowed views.**

The method and criteria below were committed before any measured run
(`0c5bf5f`); results are in section "Results".

- **Where server CPU goes (gRPC, real server, 75k).**
  - Total: 10.6-11.3 s per million accepted records.
  - Background compaction and flush take about 67% of it.
  - The four request stages together take about 26%:
    - Prost decode 9.4%;
    - Arrow conversion 7.5%;
    - WAL payload encode 5.2%, of which Prost re-encoding is 4.8% and
      the envelope copy 0.4%;
    - request free 3.8%.
- **HTTP logs A/B.** Reusing the decompressed bytes saves 4.2% of server
  CPU at both 50 and 500 records per request.
  - It is consistent: every B run is below both A runs of its block.
  - It is below the predeclared 5% bar.
  - Responses, stored rows and replay are identical.
  - WAL records grow when clients send unknown fields or non-canonical
    encodings, up to 7.3x within the request limit.
- **Borrowed views.** Prost decode plus request free is 12.3-13.5% of
  server CPU, under the 20% bar, so they are not evaluated.

## Questions

1. **gRPC profile (real server).** On successful ingestion of logs, spans
   and metrics with normal durability, what is the total server CPU per
   million accepted records? How is it shared between:
   - Prost decoding;
   - Arrow conversion;
   - WAL payload encoding;
   - freeing request objects;
   - everything else, with unattributed CPU shown explicitly?

   WAL queue and disk-sync waits are reported separately, as elapsed
   time.
2. **HTTP logs A/B.** Does reusing the decompressed request bytes inside
   the existing WAL envelope, instead of re-encoding the decoded request,
   save enough CPU to justify the change? Measured at 50 and 500 records
   per request.
3. **Correctness and compatibility.** Does the prototype change what a
   client sees, what is stored, what survives a reopen, or which requests
   fit the WAL record limit?
4. **Borrowed views.** Do they need evaluating? Only if creating and
   freeing Prost objects is material by the rule below.

## Code path (at `3a869d2`)

**gRPC.**
1. tonic decompresses (gzip) and Prost-decodes the request before the
   handler runs.
2. `grpc.rs` `handle` authorizes and moves the message into
   `OtlpRequest`.
3. `AppState::ingest` calls `Engine::ingest`.

**HTTP.**
1. `http.rs` `otlp_ingest` authorizes.
2. `decode_body` decompresses, or copies an identity body into a `Vec`.
3. Prost decodes, then `AppState::ingest` is called. The decompressed
   `Vec` stays alive until the handler returns.

**`Engine::ingest`.**
1. Converts the request (validation and Arrow batch).
2. Runs the early admission check.
3. Builds the WAL payload: `IngestPayload { request: req.encode(), .. }.encode()`.
   - `req.encode()` re-serializes the decoded request with Prost.
   - The envelope then copies those bytes after a header of at most
     77 bytes: version, converter version, tenant of at most 64 bytes,
     and `ingest_ns`.
4. Under `ingest_order`: final admission check, `wal.submit`, memtable
   insert.
5. Waits for the WAL commit (`sync = always`: write, then `fdatasync`,
   then the watermark).
6. Returns. The decoded request is dropped when `Engine::ingest`
   returns, after the commit wait.

**Record size.** In the server, `max_record_bytes` is
`max_request_bytes + 4096`. HTTP's limit applies to the decompressed body,
so original bytes plus the at most 77-byte header always fit.

## Instrumentation (diagnostic build only)

`diag.patch` is applied to `3a869d2` in a disposable build; production
code in this PR is unchanged. Release profile as in production (thin LTO,
`debug = 1`, which keeps line tables so inlined frames resolve).

**Exact thread-CPU timers** (`CLOCK_THREAD_CPUTIME_ID` around synchronous
sections, summed):
- `Engine::ingest`: conversion; WAL request re-encoding (`req.encode()`);
  WAL envelope; dropping the decoded request (timed where it happens
  today, at the end of a successful ingest).
- HTTP handler: `decode_body`; Prost decode.

**Elapsed timers** (histograms with about 19% resolution, plus sums):
- WAL writer:
  - queue wait: record handed to the writer until its batch starts;
  - write per batch;
  - `fdatasync` per batch;
  - whole sync per batch (`fdatasync` plus watermark);
  - per-record commit, from handover until acknowledged.
- `Engine::ingest`: ingest-order wait, ingest-order hold, and the
  caller's commit wait.

**Other diagnostics.**
- Counters: accepted requests, rows and WAL payload bytes per signal.
- Allocations: a sharded counting global allocator, counting calls and
  bytes. It is enabled only with `VRAXELITH_DIAG_ALLOC=1`, in both arms
  alike.
- Window marks:
  - `SIGUSR1` and `SIGUSR2` write a snapshot: process CPU, CPU per
    thread name, timers, counters, allocations, engine stats.
  - With `VRAXELITH_DIAG_PROFILE_HZ` set, they also start and stop a
    pprof sampling profile, written as folded stacks.
  - Every reported number is a difference between the two snapshots.
- Prototype switch:
  - With `VRAXELITH_DIAG_WAL_RAW=1`, OTLP/HTTP **logs** pass their
    decompressed bytes into the WAL envelope in place of `req.encode()`.
  - Everything else is identical: validation, conversion, both admission
    checks, the record-size check, submission, commit wait and the
    response.
  - Same binary in both arms.

## Part 1: gRPC profile on the real server

**Workload.** The established Collector pipeline:
- generator (`loadgen`), then the pinned Collector 0.166.0
  (`collector-grpc.yaml`, copied from
  `2026-11-24-collector-rate-ramp/`: batch 8192, gzip, 10 consumers per
  signal queue), then the diagnostic server over OTLP/gRPC;
- mix of 50% logs, 30% spans, 20% metric points at 75,000 records/s
  offered;
- 300 s load, then 60 s idle; `--final-counts`.

New `loadgen --no-queries` keeps query CPU out of the profile. Server
production defaults: `sync = always`, glibc allocator defaults, the
default trim fallback, `auth = none`.

**Window.** `SIGUSR1` at 60 s into the load and `SIGUSR2` at 240 s
(180 s), with pprof at 99 Hz. Three runs, fresh data directory each.

**Attribution.** Per run, CPU seconds per million records accepted in the
window.

1. **Exact timers:** conversion, WAL re-encode plus envelope, and
   request free.
2. **Profile buckets.** Samples are classified by the first matching
   rule from the leaf upward, in this priority:
   - Prost decode: a `prost`/`opentelemetry_proto` decode or merge frame
     under tonic's decoder;
   - gzip: `flate2` / `miniz_oxide` inflate;
   - conversion: `vraxelith_model::convert`;
   - WAL encode: `OtlpRequest::encode` or `IngestPayload::encode`;
   - request free: `drop_in_place` of an `Export*ServiceRequest` or its
     parts;
   - WAL writer thread;
   - flush;
   - compaction;
   - trim;
   - tonic/h2/hyper transport;
   - other.

   Allocator frames count toward the bucket of their caller. Bucket
   shares of samples are scaled to the process CPU in the window.
3. **Unattributed:** process CPU minus the attributed buckets.
4. **Sample loss:** pprof's `SIGPROF` sampling loses some samples
   (17-30% in R-33). Profile shares are therefore cross-checked against
   the exact timers for conversion, WAL encode and request free, and the
   disagreement is reported.

**Counts.** Accepted rows per signal from the server counters, stored rows
per signal after the idle period (`loadgen --final-counts`), and the
generator's offered rows. All must match.

## Part 2: HTTP logs A/B (current path vs reused bytes)

**Fixture** (`http_replay --write-fixture`, file and sha256 recorded):
- 2,000 distinct OTLP logs requests per size;
- `synth::logs_request` with one resource, 50 or 500 records each;
- timestamps within one hour before generation;
- uncompressed protobuf bodies, identical bytes in both arms.

**Runs.**
- Same diagnostic binary in both arms: A is the current path; B sets
  `VRAXELITH_DIAG_WAL_RAW=1`.
- Order A, B, B, A, A, B, B, A per size (8 runs per size), with sizes
  alternating in blocks.
- Fresh data directory per run.
- Production defaults otherwise, with `VRAXELITH_DIAG_ALLOC=1` in both
  arms.
- Offered 50,000 log records/s, open loop (1,000 requests/s at 50
  records; 100 requests/s at 500), at most 256 in flight.
- 10 s warm-up, then a 60 s window between `SIGUSR1` and `SIGUSR2`. No
  pprof.

**Per run.**
- Server process CPU s per million accepted records, and request-path
  stage CPU from the timers.
- Allocations per accepted record: calls and bytes.
- WAL payload bytes per accepted record.
- Client acknowledgement latency: p50, p99 and max.
- Refusals and errors, which must be 0.

**What justifies pursuing the change** (all must hold at one size or
more):
1. The median server CPU per million accepted records of B is at least
   5% below A's.
2. Every B run is below both adjacent A runs, so the alternation is
   consistent.
3. B's median ack p99 is not above A's median by more than A's own
   run-to-run range.
4. WAL payload bytes per accepted record are not larger on this fixture.
5. Part 3 finds no change in responses, stored rows or replay.

If (1)-(4) hold but part 3 finds a client-visible or compatibility
difference, that difference goes back for a decision before any
production change is proposed.

## Part 3: correctness and compatibility

Both arms, against the diagnostic server, through OTLP/HTTP.

**Per case:** HTTP status, response body (partial success: rejected count
and message), WAL payload bytes, and the exact stored rows. Stored rows
come from SQL over all log columns in a fixed order, hashed and compared.
Rows are checked after the case, and again after a restart (WAL replay,
no flush in between).

**Cases:**
- valid;
- partially valid;
- all invalid;
- malformed protobuf;
- unknown fields at the top level and nested (records, scopes,
  resources);
- non-canonical encodings: explicit default values (Prost omits them
  when re-encoding), and a scalar field encoded twice (the last one
  wins). OTLP log records have no repeated scalar fields, so packed versus
  unpacked encoding does not arise;
- near the record limit, with `max_request_bytes = 65536`:
  - a body of exactly the limit with unknown fields, accepted;
  - one byte over, 413 in both arms;
  - the WAL record size of each.

The A and B results must be identical except for WAL payload size. Any
other difference is reported and brought back for a decision.

## Part 4: borrowed views (conditional)

**Material** means Prost decode plus request free reach at least 20% of
the server process CPU in the part 1 window (median of three runs). If
material, evaluate OTel Arrow's borrowed protobuf views against the same
fixtures. Otherwise record the finding and stop there.

## Results

**Where the numbers come from.** Every number in this section comes from
the real server: the diagnostic build of `3a869d2` (`diag.patch`),
serving real OTLP/gRPC or OTLP/HTTP traffic. None comes from an isolated
probe. The admission probe numbers of PR #23 are in-process stage timings
and are not used here.

### Environment and builds

**Host and toolchain.**
- AMD EPYC 7763, 16 vCPU, 31 GiB, Linux 6.18.58.1 (WSL2), virtual NVMe.
- The machine is shared. Each run waited for load1 < 2; the start and
  end load is in `raw/*/runs.log`.
- `rustc 1.95.0 (59807616e 2026-04-14)`, release profile (thin LTO,
  codegen-units 4, `debug = 1`).

**Binaries** (sha256 prefix):

| Binary | sha256 prefix | What it is |
|---|---|---|
| `vraxelith-diag` | `0cf6d80920ef997d` | `3a869d2` + `diag.patch` |
| `loadgen` | `111069dc845ae3bc` | this branch, with `--no-queries` |
| `http_replay` | `b0e5fa775d95c807` | this branch |
| `otelcol` 0.166.0 | `992df5f4a45c1cda` | release binary |

**Fixtures** (not committed, 18 MB and 177 MB; regenerated with the
command below, so timestamps differ):
- 50 records per request: `368854f3a5fb172e`;
- 500 records per request: `790db30dd3200745`.

**Reproduce:**

```
bench-results/2026-12-05-ingest-profile/build.sh
for n in 1 2 3; do bench-results/2026-12-05-ingest-profile/run-grpc.sh grpc-$n; done
http_replay fixture --out .tmp/prof/fixture-50.bin --records 50
http_replay fixture --out .tmp/prof/fixture-500.bin --records 500
bench-results/2026-12-05-ingest-profile/run-http-all.sh
bench-results/2026-12-05-ingest-profile/run-cases.sh A
bench-results/2026-12-05-ingest-profile/run-cases.sh B
python3 analyze_grpc.py raw/grpc > analysis-grpc.md
python3 analyze_http.py raw/http > analysis-http.md
```

Every run is kept: 3 gRPC, 16 HTTP and 2 case runs, all with clean exits.
Full tables: [`analysis-grpc.md`](analysis-grpc.md) and
[`analysis-http.md`](analysis-http.md).

### Part 1: gRPC profile (real server, Collector pipeline, 75,000 records/s)

**Window.** 180 s per run, about 13.5 M accepted records in about 2,680
requests (about 5,030 records per request).

**Server CPU.** 11.29, 10.85 and 10.58 s per million accepted records.
- Worker threads: 139-148 s.
- WAL writer thread: 3.8-4.0 s.
- pprof covered 97-98% of process CPU.

| Bucket | Median share of server CPU (3 runs) | s / M accepted records | Exact thread CPU s / M |
|---|---|---|---|
| Compaction (background) | 36.5% | 3.96 | - |
| Flush (background) | 29.8% | 3.23 | - |
| **Prost decode** | **9.4%** | 1.02 | - |
| **Arrow conversion** | **7.5%** | 0.82 | 0.85 |
| **WAL payload encode** | **5.2%** | 0.57 | 0.55 (re-encode 0.50-0.58, envelope 0.04) |
| **Request free** | **3.8%** | 0.41 | 0.42 |
| gzip decompress | 2.4% | 0.26 | - |
| WAL writer thread | 1.6% | 0.17 | - |
| gRPC transport (tonic, h2, hyper) | 1.4% | 0.15 | - |
| `malloc_trim` | 1.4% | 0.16 | - |
| tokio runtime | 0.4% | 0.04 | - |
| `Engine::ingest`, rest (admission, lock, insert) | 0.2% | 0.02 | - |
| **Unattributed** | **0.1% of samples** | 0.01 | - |

**Unattributed CPU.** Two parts:
- 0.1% of samples matched no rule;
- 2-3% of process CPU was not sampled at all (pprof saw 97-98%). The
  table spreads it proportionally across buckets.

**Per request** (about 5,000 records), exact thread CPU:
- conversion 4.3-4.7 ms;
- WAL re-encode 2.5-2.9 ms;
- envelope 0.2 ms;
- request free 2.1 ms.

**Elapsed waits, not CPU.** Median of the three runs, with the range of
the runs in brackets. Quantiles are histogram bucket bounds (about 19%).

| Wait | Mean | p99 |
|---|---|---|
| WAL queue wait, per record | 0.16 ms (0.14-0.23) | about 3.1 ms (2.6-3.7) |
| `fdatasync`, per batch | 3.5 ms (3.5-3.8) | about 10.5 ms (8.4-12.6) |
| Whole sync incl. watermark, per batch | 4.7 ms (4.7-5.1) | about 12.6 ms (12.6-14.7) |
| Handover to commit | 5.7 ms (5.7-6.2) | about 14.7 ms (12.6-21.0) |
| Ingest-order wait | about 1 us | - |
| Ingest-order hold | 0.06 ms | - |

About one record per WAL batch at this request rate (about 15 requests/s).

Exact values for every run are in `analysis-grpc.md`.

**Counts.** In every run, each signal's offered = acknowledged by the
Collector = sent by the Collector (acknowledged by the server) = stored
after idle, net of loadgen's fixtures. Logs 11,250,000; spans 6,750,064;
metric points 4,500,000. No retries, refusals or failed requests.

### Part 2: HTTP logs A/B (real server, identical protobuf bytes)

Medians of 4 runs per arm, with min-max.

| | 50 records/request: A | B | B vs A | 500 records/request: A | B | B vs A |
|---|---|---|---|---|---|---|
| Server CPU s / M rows | 22.45 (22.14-22.62) | 21.51 (21.02-21.85) | **-4.2%** | 13.08 (13.06-13.11) | 12.53 (12.50-12.55) | **-4.2%** |
| WAL re-encode s / M rows (exact) | 0.59 | 0 | | 0.59 | 0 | |
| Allocation calls / row | 20.80 | 20.78 | -0.1% | 13.69 | 13.69 | 0.0% |
| Allocated bytes / row | 10,542 | 10,361 | -1.7% | 8,832 | 8,655 | -2.0% |
| WAL payload bytes / row | 180.0 | 180.0 | 0 | 177.1 | 177.1 | 0 |
| Ack p50 ms | 4.87 | 4.49 | -7.9% | 4.82 | 4.61 | -4.3% |
| Ack p99 ms | 17.1 (15.7-17.7) | 17.8 (13.8-19.1) | +3.8% | 16.4 (13.7-23.8) | 17.1 (13.9-18.7) | +4.4% |

Every request returned 200: 70,000 per run at 50 records, 7,000 at 500.

**Request-path stages, current path** (exact thread CPU, share of server
CPU):
- 50 records: Prost decode 9.3%, conversion 11.0%, WAL re-encode 2.6%,
  envelope 0.4%, request free 8.1%.
- 500 records: Prost decode 8.8%, conversion 6.6%, WAL re-encode 4.5%,
  envelope 0.7%, request free 4.2%.

**How the saving compares with the removed stage.**
- At 500 records it matches the removed re-encode: 0.55 vs 0.59 s/M.
- At 50 records it is larger: 0.94 s/M. The extra 0.35 s/M is not
  attributed, and is within A's own 0.48 s/M range.
- One allocation per request is saved (0.02 per row at 50 records); the
  allocated bytes saved equal the re-encoded buffer.

**Predeclared criteria, at both sizes:**
1. CPU at least 5% lower: **not met** (-4.2%).
2. Every B run below its block's A runs: met.
3. Ack p99 within A's range: met.
4. WAL bytes not larger on the fixture: met.

**Decision: not justified by the predeclared bar.**

### Part 3: correctness and compatibility (real server, both arms)

Results are in `raw/cases/`.

**Identical in both arms:**
- status, response body and partial-success count and message;
- accepted rows;
- the exact stored rows (300 rows, sha256 `252efa96...`): live, after a
  crash with WAL replay (7 records), and after a clean shutdown with a
  flush.

**Only the WAL payload size differs:**

| Case | Body | Re-encoded (A) | WAL payload A | WAL payload B |
|---|---|---|---|---|
| valid, partially valid (40 of 50) | 8,974; 8,944 | same | 8,992; 8,962 | same |
| all invalid; malformed (truncated, garbage); one byte over the limit (413) | - | - | none | none |
| unknown fields, top level (also gzip) | 10,123 | 9,115 | 9,133 | 10,141 (+11%) |
| unknown fields at every level | 10,198 | 8,926 | 8,944 | 10,216 (+14%) |
| explicit defaults and a duplicated field (last wins) | 2,149 | 1,942 | 1,960 | 2,167 (+11%) |
| body at the 65,536-byte limit, padded with an unknown field | 65,536 | 8,969 | 8,987 | 65,554 (7.3x) |

**Which requests fit does not change in the server.**
- `max_record_bytes` is `max_request_bytes + 4096`, and the envelope
  header is at most 77 bytes.
- So any body that passes the HTTP limit also fits the WAL record limit
  in both arms; the at-limit case shows this.
- An embedded engine configured with an independent, smaller
  `max_record_bytes` could refuse in B a request that A accepts. That is
  outside the HTTP server and was not prototyped.

**What changes is what the WAL retains.**
- B keeps every byte the client sent: unknown fields, explicit
  defaults, duplicated fields.
- So WAL size, replay I/O and the WAL in-flight budget follow the
  client's encoding instead of the decoded content.
- Replay is unaffected today: Prost ignores the same bytes at replay as
  at ingest.
- Across upgrades, the existing converter-version check refuses replay
  of records written by another converter version. A later build that
  starts reading such fields must bump the version anyway, so retained
  bytes cannot silently change replayed rows.

**For a decision if this is ever proposed:** WAL growth that the client
controls (up to the request limit) is a client-visible operational change
(disk use, recovery time). It is not a response change.

### Part 4: borrowed views

**Not evaluated.** By the predeclared rule (part 1, gRPC), Prost decode
plus request free is 12.3%, 13.3% and 13.5% of server CPU, against a 20%
bar.

For context, small HTTP requests come closer: 17.4% at 50 records per
request, and 12.9% at 500. If small-request OTLP/HTTP becomes the
workload that matters, that is where to look first.

### Limitations

- **Scope of the evidence.**
  - One host, synthetic `synth` data, and a 180 s window early in each
    run. Compaction work grows with run length, so its share is a
    property of this window.
  - The HTTP A/B is logs only, with identity encoding. gzip bodies would
    add equal decompression cost to both arms and dilute the relative
    saving.
- **How it was measured.**
  - The diagnostic build adds timers (a few clock reads per request) and
    a counting allocator (HTTP runs; same in both arms).
  - pprof attribution depends on the frame-matching rules in
    `analyze_grpc.py`. They agree with the exact timers within 7%.
- **What was not tried.**
  - The gRPC path cannot reuse request bytes without a custom tonic
    codec. That was not prototyped; its ceiling is the 4.8% re-encode
    share.

## Recommendation

Keep the current path: decode, convert, then re-encode for the WAL. The
largest ingestion costs on this workload are background compaction and
flush, at about two thirds of server CPU, not request handling.

Byte reuse is a consistent 4.2% saving but below the bar. It would also
make WAL size depend on client encoding. If it is reconsidered, the
decision needs two inputs:
- whether WAL growth from unknown fields is acceptable;
- whether to extend it to gRPC (a custom codec).

Borrowed views are not justified by this profile.
