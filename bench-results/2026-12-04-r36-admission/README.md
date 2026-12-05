# R-36 admission: is conversion before the capacity check worth avoiding?

Status: **criteria written before any measurement** (this commit). Results
follow in later commits in this directory.

Base: `a40029d` (main after PR #22). R-36's remaining item reads "admit or
reject before converting" (RISKS.md R-36: "Admission control checks the
memtable limit only after converting a request, so every rejected retry
converts it again").

## 1. One request, receipt to response (code at `a40029d`)

OTLP/HTTP (`crates/vraxelith-server/src/http.rs`):

1. `otlp_ingest` authorizes the `Ingest` role (`authorize`).
2. `decode_body` checks the content type, decompresses `gzip`/`zstd` into a
   `Vec<u8>` capped at `max_request_bytes` (identity: copies the body).
3. Prost decodes `Export*ServiceRequest` (**transport decoding**).
4. `AppState::ingest` (`state.rs`) calls `Engine::ingest` and records
   metrics.

OTLP/gRPC (`grpc.rs`): tonic decompresses and prost-decodes the message
before the handler runs (`max_decoding_message_size`), then `handle`
authorizes and calls the same `AppState::ingest`.

`Engine::ingest` (`crates/vraxelith-storage/src/engine.rs`):

1. `validate_tenant`, `check_writable`.
2. `req.convert(ingest_ns)`: `convert_logs` / `convert_spans` /
   `convert_metrics` (`vraxelith-model/src/convert.rs`) validate every
   record and build one Arrow `RecordBatch` of the accepted ones; invalid
   records are counted with the first error message (**Arrow conversion**,
   validation included).
3. Counters: `ingest_requests` and `rejected_rows` are incremented here,
   so a refused request's invalid rows are counted on every retry
   (engine counter only; the server's `ingest_rejected_rows_total` counts
   successful responses only).
4. Zero accepted rows: return `Ok` (partial success only), no WAL record.
5. `batch_bytes = RecordBatch::get_array_memory_size()`.
6. **Early check** `admit_to_memtables(batch_bytes)`: refuse with
   `ResourceExhausted` if `mem_bytes + batch_bytes > memtable_hard_limit_bytes`
   (also counts `backpressure_rejections` and wakes the flush worker).
   This already skips WAL payload encoding for refused requests.
7. Encode the WAL payload (`IngestPayload`, re-encodes the OTLP request);
   refuse `InvalidArgument` if larger than `max_record_bytes`.
8. Under the `ingest_order` lock: `check_writable`, **final check**
   `admit_to_memtables(batch_bytes)`, `wal.submit`, `insert_mem` (the only
   place `mem_bytes` grows). Release.
9. Wait for the WAL commit (durability policy), count, return `Ok` with
   the WAL sequence.

Responses: `ResourceExhausted` maps to HTTP 503 with `Retry-After: 1` and a
protobuf `google.rpc.Status` body, or gRPC `UNAVAILABLE` (no RetryInfo).
`Ok` maps to 200 / OK with `partial_success` set when any record was
rejected.

### What the server knows before conversion

- Signal, tenant, the decoded prost message (record counts, field
  lengths), the decompressed byte length (HTTP only; gRPC would need
  `encoded_len()`), and the engine's `mem_bytes` and limit.
- Not known: how many records are valid (needs the validation pass), and
  the Arrow bytes of the accepted rows. The admission quantity is
  `get_array_memory_size()` of the built batch: buffer capacities, string
  lengths, attribute maps and nested lists. It is only known exactly once
  the batch exists.

## 2. Workload (fixed before measuring)

Request shapes, built with `vraxelith_model::synth` exactly as the saved
benchmarks do:

| Shape | Logs | Spans | Metrics | Where it comes from |
|---|---|---|---|---|
| `gen500` | 1 resource x 500 records | 62 traces x 8 spans (496) | 1 series x 5 types x 100 points (500) | `sustained.rs` generator; the 2026-11-21 100k stall (retry after 5 ms, up to 2,048 in flight) |
| `col8k` | 17 resources x 500 (8,500) | 1,054 traces x 8 (8,432) | 17 series x 5 types x 100 (8,500) | The established 75k Collector workload: batch processor `send_batch_size: 8192`, gzip, retry 5 s initial / 30 s max, 10 consumers |

`col8k` is an approximation of a Collector batch (merged generator
requests); it is used for cost per request, not to reproduce a run.

Engine: `EngineConfig` production defaults (`sync = always`), background
workers not started, so the memtable fill is fixed by the fixture. Room is
set exactly: filler requests are ingested first and the hard limit is
`filler bytes + room`, checked against `stats().memtable_bytes`.

### Cases (logs unless stated)

| Case | Room | Expected today |
|---|---|---|
| A. fits exactly | = batch bytes of the request | 200, accepted, one WAL record |
| B. exceeds | batch bytes - 1 | 503 / UNAVAILABLE, no WAL record |
| C. small request near the limit | room of case B; a 1-record request | 200, accepted, one WAL record |
| D1. partially valid, fits | `col8k` logs with 90% invalid trace ids; room = accepted batch bytes (far below the full request's) | 200 with partial success (rejected count, first error), one WAL record |
| D2. partially valid, does not fit | the D1 request, room = accepted bytes - 1 | 503, no WAL record, rejected rows not reported |
| E. all invalid | every trace id invalid; room 0 | 200 with partial success, rejected = all, no WAL record |
| H. headroom | default 1 GiB limit, empty memtable | 200, one WAL record (ordinary ingest) |

Each case records the response class, accepted / rejected counts,
whether `wal_committed_seq` advanced, and (once per run) that a reopen
replays exactly the accepted records.

### Timing (separate from the outcome cases)

Per signal and shape, on one thread, thread CPU time
(`CLOCK_THREAD_CPUTIME_ID`) and wall time per request:

- transport: gzip decompression of the wire bytes (as the Collector
  sends), prost decode;
- conversion: `convert_*` alone;
- `Engine::ingest` refused (case B state, repeated against the same
  state);
- `Engine::ingest` accepted with headroom (caller thread; WAL commit wait
  is wall time, not caller CPU).

Warm-up, then at least 30 timed iterations per stage; 5 fresh processes;
report per-process medians and the min-max across processes.

## 3. Decision criteria (fixed before measuring)

**Worthwhile saving.** Implement an early decision only if all hold:

1. **Share.** Conversion is at least 50% of the server CPU spent on a
   refused `col8k` request (transport decoding including gzip, plus
   `Engine::ingest` up to the refusal). Below that, skipping it does not
   halve the cost of a refusal.
2. **Absolute.** At the refusal rate the established client
   configuration can produce during a full stall, the avoidable CPU is at
   least 0.25 core. Rate bound: 10 exporter consumers, each retrying its
   batch no faster than every 5 s, so at most 2 refusals/s. The refusal
   counts in the saved runs on the current design (0 in the 75k concurrent
   A/Bs) are reported alongside.
3. **Exactness.** The early decision gives the same outcome as today for
   cases A-E and H, using only information available before conversion,
   except for the timing race that already exists (a flush can free room
   between any check and the final one).
4. **Ordinary ingest.** No CPU increase per accepted request beyond the
   run-to-run spread of case H.

The `gen500` / 5 ms retry client (2026-11-21) is reported as a stress
bound. It retries far faster than OTLP guidance (exponential backoff,
honor `Retry-After`), so on its own it does not justify a change. If it
shows a large cost, the remedy class is retry pacing, which is
client-visible and would come back for a decision.

**Escalation.** Any option that changes which requests succeed (for
example refusing case C, D1 or E early), how partial success is
reported, or what an acknowledgement means is reported and not
implemented.

## 4. Client-visible behaviors that must hold

1. A request whose accepted rows fit is accepted; the check is
   `mem_bytes + batch_bytes <= limit` (case A).
2. A request whose accepted rows do not fit is refused as retryable
   (HTTP 503 + `Retry-After: 1`, gRPC `UNAVAILABLE`), nothing is
   acknowledged and no WAL record is written (cases B, D2).
3. Capacity is judged on accepted rows only; invalid records are reported
   through partial success when the request is accepted (case D1).
4. A request with no valid records returns OK with partial success and
   no WAL record, whatever the memtable pressure (case E).
5. An acknowledgement means the accepted rows are durable under the WAL
   policy and visible to queries; the final capacity check stays under
   the `ingest_order` lock, so concurrent requests are never admitted
   against the same room.
6. Accepted rows survive a reopen; refused ones are absent.
