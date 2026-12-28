# In-flight ingest budget: ownership, expansion, overlap and overhead

The parent is `7114fcd` (after #29). Design:
[memory-budget.md section 7.1](../../docs/design/memory-budget.md#71-the-in-flight-ingest-budget-step-4).
The measurements are deterministic fixtures and short in-process runs on
one host (Linux x86-64, 16 vCPU, Rust 1.95.0, release profile), **not** a
capacity benchmark. `run.sh` lists every command. Raw output is in `raw/`.

## Question

Can one server-wide reservation budget bound OTLP requests in flight
across OTLP/HTTP and OTLP/gRPC, and across logs, spans and metrics? It
must refuse retryably under aggregate pressure, write nothing to the WAL
for a refused request, return every byte on every exit path, and avoid
counting Arrow buffers that storage already charges. The cost of ordinary
ingestion must not change.

## Ownership on the parent

Read from the code at `7114fcd`, and from tonic 0.14.9 `codec/decode.rs`
and `server/grpc.rs`:

- **HTTP.** axum's `Bytes` extractor buffers the whole body before the
  handler. `decode_body` decompresses into a `Vec` and copies identity
  bodies. The handler Prost-decodes. `Engine::ingest` converts to Arrow,
  re-encodes for the WAL, inserts into the memtable, and holds the decoded
  request until the WAL commit returns.
- **gRPC.** tonic reads the 5-byte frame header and refuses a message
  above `max_decoding_message_size` (`max_request_bytes`) with
  `OUT_OF_RANGE` before buffering it. Otherwise it reserves the frame
  length in a `BytesMut` and decompresses into a second buffer.
  `ProstCodec` then decodes the message. All of this happens inside
  `map_request_unary`, before the service handler runs, and both buffers
  are dropped when it returns. The handler receives only the decoded
  message.
- **Counted on the parent:** body and decompressed size, per request.
  Nothing bounded the number of requests in flight.

What the candidate covers and what still happens earlier is in the design
note's tables. In short: HTTP is covered from the first body byte. gRPC is
covered from handler entry, so tonic's buffering, decompression and
decode are not.

## Expansion estimate (`raw/probe.jsonl`)

`ingest_budget_probe` uses a counting allocator, one thread, and three
runs with identical allocation figures. `D` is the protobuf size. The
working set is the decoded request, plus the conversion peak, plus the WAL
re-encode and envelope copy (2D).

| Signal, shape | D | Decoded / D | Conversion peak / D | Working set / D | Estimate / D |
|---|---|---|---|---|---|
| Logs, 500 records | 88,871 | 3.23 | 4.29 | 9.52 | 9.5 + 256 KiB = 12.45 |
| Spans, 496 | 68,587 | 6.14 | 6.11 | 14.25 | 13.5 + 256 KiB = 17.32 |
| Metrics, 500 points | 47,922 | 5.07 | 11.03 | 18.10 | 14.5 + 256 KiB = 19.97 |
| Logs, 8,192 (Collector-sized) | 1,448,468 | 3.21 | 3.35 | 8.55 | 9.68 |
| Spans, 8,192 | 1,114,643 | 6.29 | 3.70 | 11.99 | 13.74 |
| Metrics, 8,000 | 762,432 | 5.05 | 5.96 | 13.02 | 14.84 |
| Logs, 100,000 empty records | 200,008 | 120.59 | 67.40 | **189.99** | 10.81 |
| Spans, 100,000 with ids only | 3,000,010 | 12.33 | 7.96 | 22.29 | 13.59 |
| Metrics, 100,000 int gauge points | 2,000,019 | 5.77 | 14.31 | 22.08 | 14.63 |

The estimate covers the realistic shapes. It does not cover adversarial
shapes: near-empty log records are 17.6x above it, while spans and metrics
are about 1.6x above. **Reserved bytes are an estimate, not a bound on
live memory.**

The gRPC charge sizes a request with `encoded_len()` on the decoded
message. On Collector-sized requests that takes 6-8% of the Prost decode
time:

| Request | `encoded_len` | Decode |
|---|---|---|
| Logs | 374-382 µs | 6.0-6.1 ms |
| Spans | 467-477 µs | 8.0-8.1 ms |
| Metrics | 240-332 µs | 3.0-3.1 ms |

## Deterministic overlap: parent baseline (`raw/held.jsonl`)

`ingest_overlap --mode held`, with `max_request_bytes = 256 KiB`:
1. An HTTP logs request (Content-Length 194,439) is held mid-body.
2. A 255,000-byte gRPC metrics request is sent.
3. The HTTP request completes.

The candidate's budget is the minimum allowed, 4,063,232 bytes. The gRPC
request's charge of 3,959,644 bytes fits alone but not beside the held
body.

| | gRPC while HTTP held | HTTP | gRPC retry | WAL records | Peak reserved |
|---|---|---|---|---|---|
| Parent | **OK**: nothing counts the held body | 200 | - | 2 | - |
| Candidate | **UNAVAILABLE**, retryable; no WAL record | 200 | OK | 2 | 3,959,644 |

The tests in `crates/vraxelith-server/tests/ingest_budget.rs` prove the
same, and more:
- both directions, with the gRPC request held at a failpoint and a
  gzip-compressed chunked HTTP request refused with 503 and
  `Retry-After: 1`;
- disconnects, cancellation while the work continues, shutdown, malformed
  input, oversized requests and partial success;
- that a refused request's body is still drained, so a client uploading 8
  MiB receives the 503 instead of a broken pipe. Without the drain this
  fails three times out of three;
- that rows survive reopening.

## Overlap burst (`raw/burst.jsonl`)

32 HTTP clients (gzip logs, 373 KB on the wire, 1.45 MB protobuf) and 32
gRPC clients (gzip spans or metrics, 1.1 MB or 0.76 MB) each send one
request at the same instant. Flushing is held off. A refused client
retries after 10 ms, so every arm stores the same 521,216 rows. The arms
alternate, three rounds. Peak live heap is measured above the pre-burst
baseline.

| Arm | Peak live, MiB (median) | Peak reserved, MiB | Refusals | Wall, s | p99 HTTP / gRPC, ms |
|---|---|---|---|---|---|
| Parent | 210.6, 418.2, 255.0 (**255.0**) | - | 0 | 0.90-0.98 | 854-953 / 814-915 |
| Candidate, default (512 MiB) | 159.6, 262.3, 204.6 (**204.6**) | 118.5, 499.1, 503.1 | 0, 1, 0 | 0.88-1.05 | 882-1,024 / 736-923 |
| Parent, `max_request_bytes` 2 MiB | 155.3, 167.0, 237.4 (167.0) | - | 0 | 0.94-0.98 | 883-939 / 711-883 |
| Candidate, 2 MiB, 29.5 MiB budget | 94.8, 221.5, 93.2 (**94.8**) | 29.5 | 198-239 | 1.82-2.66 | 1,669-2,582 / 1,818-2,614 |

- **The budget binds.** A 29.5 MiB budget held reservations to 29.5 MiB
  and the median peak live heap to 94.8 MiB (parent: 167.0), at about 2x
  the wall time and p99 latency, through hundreds of retries.
- **Live heap is noisy.** It includes the 64 in-process clients' own
  request clones and encode buffers (about 5.5 MB per gRPC call), which
  are the same in every arm.
- **Reserved is not live.** At the default, reservations reached 503 MiB
  while the peak live heap above baseline was 205-262 MiB. Estimates for
  concurrent requests add up even when their peaks do not coincide.
- **The default refused one request in three bursts** of 64 simultaneous
  Collector-sized requests, six times a Collector's default 10 export
  consumers.

## Ordinary ingest (`raw/overhead.jsonl`)

One HTTP client and one gRPC client each send 150 Collector-sized requests
back to back, alternating parent and candidate, three pairs. Server
defaults; flush and compaction run. No refusals in any run.

| Arm | CPU s per M records | HTTP p50 / p99, ms | gRPC p50 / p99, ms | Peak live above baseline, MiB | Peak reserved, MiB |
|---|---|---|---|---|---|
| Parent | 7.85, 6.98, 7.24 | 32.6-36.2 / 61.2-76.6 | 60.3-65.2 / 115.0-122.9 | 566-603 | - |
| Candidate | 6.87, 7.42, 7.13 | 30.8-33.5 / 54.7-87.5 | 53.9-63.5 / 114.2-149.7 | 575-608 | 28.0 |

No measurable difference: the pair-to-pair variation is larger than the
difference between arms. CPU includes the in-process clients. Live heap
is dominated by memtables and maintenance.

`raw/saturated.jsonl` uses 4 clients per transport and 100 requests each,
which saturates the 1 GiB memtable. Both arms see storage refusals: parent
270-280, candidate 377-411. The candidate reserved at most 112 MiB of
512 MiB, so **none of its refusals came from the ingest budget**. CPU per
M records was 16.25-16.65 s (parent) and 15.85-16.29 s (candidate). The
difference in storage refusal counts was not investigated further.

## Findings outside this change

- **Resource and scope attributes are copied into every row by
  conversion** (`ResScopeCols::append`, unchanged here). A request within
  `max_request_bytes` grows by rows x attribute size. An 8 MB resource
  attribute on a 400-point metrics request panics the request's task
  inside Arrow (`byte array offset overflow`, more than 2 GiB of `Utf8`).
  The server keeps running; the charge is released on unwind. The
  estimate does not cover this; only conversion can.
- **Decode expansion of near-empty records** (190x) is bounded only by
  `max_request_bytes`, as before.
- **tonic's limit is `OUT_OF_RANGE`**, not the `RESOURCE_EXHAUSTED`
  `docs/design/otlp.md` stated; corrected here.

## Limits

- One host, in-process clients, three runs per arm, synthetic data.
- Burst live heap varies by up to 2x between rounds.
- gRPC decoding before the handler is not budgeted (design section 7.1).
- No per-tenant share: one tenant can occupy the whole budget.
