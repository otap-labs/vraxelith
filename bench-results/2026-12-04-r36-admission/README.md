# R-36 admission: is conversion before the capacity check worth avoiding?

**Result: keep the current implementation; no production change.**
Sections 1-4 were committed before any measurement (`428c67a`); the
probe and baseline data are in `74da6cf`; results and decision are in
section 5.

- A refused Collector-sized request costs 8.4-12.5 ms of server CPU.
  Conversion is 30% (logs), 37% (spans) and 58% (metrics) of that.
  Transport decoding (gzip plus prost) is most of the rest, and no
  admission order can skip it.
- **Per refused batch, conversion costs 3.5 ms (logs), 4.6 ms (spans)
  and 4.8 ms (metrics)** for Collector-sized requests. Avoidable CPU in
  cores is the refusal rate per second times that cost in seconds. The
  0.25-core threshold is reached at about 52-71 refusals/s.
- **At 2 refusals/s, the modeled sustained retry rate**, skipping
  conversion would save under 0.01 core.
  - The model assumes 10 exporter consumers, each retrying every 5 s.
  - It is not an upper bound; see the clarification under criterion 2.
- **Refusals actually observed in the saved 75k runs.**
  - None in the 8 runs on the current concurrent design.
  - Roughly 4-6/s while memtables sat at the limit in the 4 runs on the
    older serialized design. That would make about 0.03 core of avoidable
    conversion.
- No exact early decision is available. Capacity is charged on the
  accepted rows' Arrow bytes. A request's own size misjudges partially
  valid (D1) and all-invalid (E) requests. The exact lower bounds
  available before building the batch reach 8-36% of the charged bytes,
  and computing them needs a pass over the records.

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

   *Clarification (added 2026-12-05, after the results; the criterion
   above is unchanged).*
   - **The 2/s figure is a model, not a bound.** It is the sustained
     retry rate under the stated assumption: ten consumers, each retrying
     every 5 s.
   - **The pinned Collector does not match that assumption exactly.**
     - It runs one sending queue per signal pipeline. The OTLP exporter
       is instantiated per signal, so there are three queues of 10
       consumers.
     - Its retry intervals are jittered by +-50% (`randomization_factor`
       0.5) and then grow 1.5x per attempt.
     - So the instantaneous rate can exceed 2/s, and the long-stall rate
       falls below the model.
   - **This is a separate question from what the saved runs observed**
     (section 5, "Refusal rates: modeled and observed").
   - **Estimating CPU at your own rate.** Multiply the refusal rate by
     the measured conversion cost per refused batch (section 5).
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

## 5. Results

`admission_probe` at `74da6cf`, five fresh processes, 40 timed
iterations after 5 warm-up iterations per stage, one thread. Full tables:
[`analysis.md`](analysis.md); raw lines: `raw/baseline.jsonl`; run log
with host load: `raw/baseline-runs.log`. AMD EPYC 7763, 16 vCPU, WSL2,
shared host; load 3.5-5.0 during the runs (the tail of a build).

### Outcomes (identical in all five runs)

| Case | Result | Client sees | WAL record | Reopen |
|---|---|---|---|---|
| A. fits exactly (room = 3,636,349 B) | accepted 8,500 | 200 / OK | yes | 5 records, 42,500 rows |
| B. exceeds by 1 byte | `ResourceExhausted` | 503 + `Retry-After: 1` / `UNAVAILABLE` | no | 4 records, 34,000 rows |
| C. 1-record request, room of B | accepted 1 | 200 / OK | yes | 34,001 rows |
| C'. 1-record request, room = its 5,702 B | accepted 1 | 200 / OK | yes | 34,001 rows |
| D1. 850 valid / 7,650 invalid, room = 367,832 B | accepted 850, rejected 7,650 with first error | 200 / OK + partial success | yes | 34,850 rows |
| D2. same, room 1 byte short | `ResourceExhausted` | 503 / `UNAVAILABLE`; invalid rows not reported | no | 34,000 rows |
| E. all 8,500 invalid, room 0 | accepted 0, rejected 8,500 | 200 / OK + partial success | no | 34,000 rows |
| H. headroom (1 GiB) | accepted 8,500 | 200 / OK | yes | - |

The D1 request would charge 3,637,714 bytes if every record were valid,
10 times its accepted 367,832. The refused timing iterations also wrote no
WAL record: 6 shape and signal combinations x 45 calls x 5 processes.

### Where a refused request's CPU goes (thread CPU, median of per-process medians, min-max)

| Shape | Signal | gunzip | prost decode | convert | `Engine::ingest` refused | Refused total | Conversion share |
|---|---|---|---|---|---|---|---|
| col8k | logs | 1,736 us | 4,974 us | 3,497 us | 5,076 us | 11,795 us (11,745-11,833) | 30% (29-32%) |
| col8k | spans | 1,699 us | 4,629 us | 4,604 us | 6,168 us | 12,498 us (11,935-21,610) | 37% (35-43%) |
| col8k | metrics | 333 us | 2,446 us | 4,809 us | 5,609 us | 8,358 us (8,217-8,684) | 58% (56-64%) |
| gen500 | logs | 99 us | 283 us | 203 us | 296 us | 678 us | 30% |
| gen500 | spans | 79 us | 285 us | 254 us | 355 us | 719 us | 35% |
| gen500 | metrics | 30 us | 151 us | 284 us | 351 us | 532 us | 53% |

- **What the columns cover.**
  - `Engine::ingest` refused = conversion, plus the batch size and the
    check, plus dropping the request and the batch (1.3-1.6 ms for col8k
    logs and spans).
  - Not measured: axum and tonic framing, authorization, and the HTTP
    body copy. These are paid on every refusal, so the shares above are
    upper bounds.
- **Ordinary ingest with headroom** (caller thread, includes WAL payload
  encoding): 10.1-13.0 ms per col8k request; 14-19 ms wall including the
  group-commit `fdatasync`.
- **Run-to-run variation.**
  - Across the 30 stage medians (6 combinations x 5 stages), the middle
    three of five processes span 1.4% of the median (at most 7.5%).
  - The full five-process range spans 7.8% (median), and 19 of 30 stages
    stay within 10%.
  - Single-process outliers reach 2x, for example one process with a
    9.6 ms spans decode.
  - Two earlier sessions, with earlier revisions of the probe (a clippy
    idiom, then the added string-bytes bound), gave medians within the
    same ranges. Only their 3-iteration smoke output is kept
    (`raw/smoke-first-revision.jsonl`).

### Criteria

| Criterion | Measured | Verdict |
|---|---|---|
| 1. Conversion >= 50% of a refused col8k request's CPU | logs 30%, spans 37%, metrics 58%; the 50/30/20 mix is 36% | **Not met** (met for metrics only) |
| 2. >= 0.25 core avoidable at the modeled 2 refusals/s | 0.0070 (logs), 0.0092 (spans), 0.0096 (metrics) core | **Not met** (25-36x short). Observed refusals: below |
| 3. Exact early decision for A-E, H | none available (below) | **Not met** |
| 4. No ordinary-ingest cost | not applicable, no change | - |

### Refusal rates: modeled and observed

**Measured conversion cost per refused batch.** Thread CPU, median of
per-process medians (min-max). This is the CPU an early refusal could
avoid; transport decoding is paid regardless.

| Shape | Logs | Spans | Metrics |
|---|---|---|---|
| col8k (about 8,500 records) | 3.50 ms (3.43-3.76) | 4.60 ms (4.33-9.32) | 4.81 ms (4.65-5.57) |
| gen500 (about 500 records) | 0.20 ms (0.20-0.34) | 0.25 ms (0.25-0.26) | 0.28 ms (0.28-0.29) |

Avoidable cores = refusals per second x cost per refused batch in
seconds. For col8k, the 0.25-core threshold is reached at about 71
(logs), 54 (spans) and 52 (metrics) refusals/s.

**Two different rates.**

- **Modeled: 2/s.** This is the criterion's rate: ten consumers, each
  retrying every 5 s. It is a model of a sustained stall, not an upper
  bound.
  - The pinned Collector has three per-signal queues of 10 consumers,
    and its intervals are jittered by +-50%.
  - The same per-consumer assumption over 30 consumers gives 6/s, about
    0.03 core for col8k.
- **Observed: zero on the current design.** The saved 75k runs had no
  refusals:
  - the four concurrent-design runs of the 2026-11-28 A/Bs
    (`cab-b-1`, `cab-b-2`, `rab-b-1`, `rab-b-2`);
  - all four 2026-11-29 trim-fallback runs.
- **Observed: refusals on the older serialized design.** The four
  serialized-design (A) runs of the same A/Bs had refusals.
  - Counts: 83-163 refusals, while memtables sat at the limit for 13-39 s
    (`cab-a-1` 163 in 39 s; `cab-a-2` 83 in 13 s; `rab-a-1` 97 in 16 s;
    `rab-a-2` 161 in 33 s).
  - That is roughly 4-6 refusals/s while at the limit, above the 2/s
    model and consistent with three queues.
  - Rough: refusals near but not at the limit are counted in the
    numerator.
  - At 6.4/s and about 4.1 ms per refusal (50/30/20 mix of signals),
    that would be about 0.03 core.

All of these are 8x or more below the threshold rate. The decision does
not depend on which rate is used.

### Why there is no safe early decision

- **The charge is the accepted rows' Arrow bytes**
  (`get_array_memory_size`). It exists only after the batch is built.
- **A request's own size misjudges some cases.** Wire bytes, record
  counts and an all-valid estimate would refuse D1 (the request would
  charge 10x its accepted rows) and E (no valid rows: 200 today at room
  0). Both are outcome changes.
- **Exact lower bounds are partial.** Before the batch exists, only these
  are exact:
  1. fixed-width columns x accepted rows: 8.4-25.8% of the charged bytes;
  2. the same plus top-level string bytes: 32.9-36.3%.
  Both need a pass over every record to count valid rows and string
  lengths. An exact early refusal could therefore only fire when the free
  room is below about a third of the request. The rest of the refusals
  would still convert, and the pass itself would add cost to every
  accepted request.

### The 2026-11-21 stress client (derived, not measured here)

- **The client.** The in-process `sustained` generator had up to 2,048
  requests in flight, each retrying 5 ms after a refusal.
- **What a refusal costs in process.** There is no transport decoding in
  process. For gen500 with a 50/30/20 mix:
  - a refusal costs about 0.33 ms (`Engine::ingest` refused);
  - conversion is 0.23 ms of that.
- **CPU this client demands.** About 2,048 x s / (5 ms + s) cores, where
  s is the cost of one refusal:
  - about 125 cores today;
  - about 37 with conversion skipped (27-41 per signal).
  Both exceed the 16-core host, so the 9 busy cores would have stayed
  busy.
- **What would help.** Pacing retries, or fewer refusals; not cheaper
  refusals.

### Options that would change client-visible behavior (not implemented)

1. **Refuse before transport decoding or conversion once the memtables
   are full.**
   - Saves the larger part (decoding).
   - Changes outcomes: small requests that still fit (C, C'), partially
     valid requests whose accepted rows fit (D1), and all-invalid
     requests (E) would get 503 instead of 200.
2. **Pace retries.**
   - A larger or load-dependent `Retry-After` on HTTP, and gRPC
     `RetryInfo` (today: `Retry-After: 1`, no RetryInfo).
   - Changes what clients are told.

Neither is warranted by the established workload. Revisit if production
shows refusal CPU. The rate of
`vraxelith_ingest_requests_total{code="unavailable"}`, times the
per-refusal cost above, estimates it.

### Side finding (separate decision)

- `Engine::ingest` increments the engine's `ingest_requests` and
  `rejected_rows` counters before the capacity check.
- So a refused, partially valid request adds its invalid rows again on
  every retry.
- Exported as `vraxelith_engine_ingest_requests`,
  `vraxelith_engine_rejected_rows` and `/admin/stats`. The server's
  `vraxelith_ingest_rejected_rows_total` counts successful responses
  only.
- Not changed here.

### Remaining uncertainty

- **Data.** Synthetic `synth` data. Real attribute-heavy or body-heavy
  records shift both the conversion share and the bounds; the direction
  is not established.
- **Transport and threading.** In-process stage timing: no network
  stack, no axum or tonic overhead, single thread. Concurrent refusals
  may contend on the allocator.
- **Refusal rates.** These depend on client retry policy. Only the
  Collector bound and the saved run counts were used.
