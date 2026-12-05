# Successful OTLP ingestion: where the server spends CPU, and reusing HTTP request bytes in the WAL

Milestone 4, step 12. Base: `3a869d2` (main after PR #23).

Status: **method and criteria written before any measured run** (this
commit). Results follow in later commits in this directory.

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
