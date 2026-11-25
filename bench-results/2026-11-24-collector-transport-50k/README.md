# Collector-to-server transport A/B at 50k: OTLP/gRPC vs OTLP/HTTP protobuf

**Result: the export transport makes no material difference at 50,000
records/s.** Both arms delivered every offered record with no retries,
drops or query mismatches. They also had the same server and Collector CPU
per record. HTTP's export round trip was about 1 ms (5%) shorter. The
end-to-end probe was about 15 ms slower over HTTP, which is unexplained and
smaller than the probe's 50 ms poll interval. Both measures are dominated by
other costs: about 11 ms of server ingest per batch, and the Collector's
200 ms batch timeout.

## Question

With an OpenTelemetry Collector in front of the server, does exporting over
OTLP/gRPC or OTLP/HTTP (protobuf) change delivery, cost or latency at
50,000 records/s?

## Setup

Topology: `loadgen` -> Collector (OTLP/gRPC receiver) -> server. The only
difference between the arms is the Collector's exporter
(`collector-grpc.yaml` vs `collector-http.yaml`; `diff` shows only the
exporter block and its name in the pipelines).

- **Server.** `vraxelith-fd9eadf`, built from `fd9eadf` (same production
  code as `bb9ce57`), sha256 `8d22fb522f39c823`. Production defaults:
  `sync = always`, glibc defaults, streaming logs compaction, flush
  priority, trim after compaction. Auth `none`; the tenant comes from the
  Collector's static `x-tenant-id: bench` header.
- **Collector.** OpenTelemetry Collector v0.166.0, core distribution
  (`otelcol_0.166.0_linux_amd64.tar.gz`, release sha256 `b2feb118...`
  checked; binary sha256 `992df5f4a45c1cda`). Identical in both arms:
  - OTLP/gRPC receiver;
  - batch processor (`send_batch_size` 8192, `timeout` 200 ms);
  - sending queue (10 consumers, capacity 1000 batches);
  - retry on failure (5 s initial, 300 s max elapsed);
  - export timeout 5 s, gzip compression;
  - internal telemetry at level `detailed`, scraped once a second.
- **Generator.** `loadgen` (sha256 `491028506147c173`) with new opt-in
  Collector options in `crates/vraxelith-bench/src/bin/loadgen.rs`:
  - per-signal offered and acknowledged counts;
  - Collector CPU/RSS sampling and an RSS ceiling;
  - Collector and server Prometheus scrapes;
  - a wait for the fixtures to become queryable;
  - probes;
  - final row counts.

  The workload is the sustained mix (50% logs, 30% spans, 20% metric
  points; 500, 496 and 500 records per request; 10% late), 50,000
  records/s offered for 480 s, then 120 s idle (drain, no queries).
  Generator to Collector is always OTLP/gRPC.
- **Queries** go straight to the server, as in earlier runs: trace-by-id
  and a logs time window over the fixtures, back to back. The fixtures are
  sent through the Collector, and queries start once both return them
  (71-75 ms after acknowledgement).
- **Probes.** Every 5 s during load, one log record goes through the
  Collector. Its time is measured from the Collector's acknowledgement
  until a server query returns it (50 ms poll interval).
- **Guards:**
  - start only with 22 GiB available;
  - stop at 16 GiB server RSS, 4 GiB Collector RSS, or below a 6 GiB
    reserve;
  - the server stops below 3 GiB of disk;
  - each run waits for a quiet host (load1 < 2).

  No guard stopped any run.
- **Runs.** grpc-1, http-1, grpc-2, http-2, grpc-3, http-3, in one session
  (22:20-23:21, 2026-11-24). `raw/runs.log` records host load, memory,
  disk and all binary and config hashes per run.

## Results

Full tables: `analysis.md`.

### Delivery (per run, records, fixtures and probes excluded)

| Arm | Signal | Offered | Acknowledged by the Collector | Collector accepted | Collector exported | Server rows |
|---|---|---|---|---|---|---|
| both, every run | logs | 12,000,000 | 12,000,000 | 12,000,000 | 12,000,000 | 12,000,000 |
| both, every run | spans | 7,200,432 | 7,200,432 | 7,200,432 | 7,200,432 | 7,200,432 |
| both, every run | metric points | 4,800,000 | 4,800,000 | 4,800,000 | 4,800,000 | 4,800,000 |

- **No losses:** in every run the Collector refused nothing, and had no
  send or enqueue failures.
- **No retries:** the generator retried nothing, the Collector log has no
  failure or retry lines, and the server answered every request `ok`.
- **Drain:** the Collector's queue was empty, with exported equal to
  accepted, within 1 s after the load ended.
- **Queries:** no query mismatches.
- **All three signals checked:** the final row counts per table equal what
  was acknowledged, plus 200 fixture logs, 32 fixture spans and 91 probes.

### Cost and memory (per run, load phase)

| Measure | gRPC export | HTTP export |
|---|---|---|
| Acknowledged by the Collector | 49,994-49,999 rec/s | 49,996-49,998 rec/s |
| Server CPU | 458-469 s (19.1-19.5 s per M records) | 459-464 s (19.1-19.3 s per M) |
| Collector CPU | 129-132 s (5.4-5.5 s per M) | 130-132 s (5.4-5.5 s per M) |
| Generator CPU | 103-104 s | 102-104 s |
| Peak server RSS | 3,779-4,271 MB | 3,818-5,228 MB |
| Peak Collector RSS | 166-169 MB | 157-169 MB |
| Collector queue, max batches | 2-11 | 2-3 |

Peak server RSS varies from run to run in both arms (R-28: retained heap
grows with merges). The ranges overlap.

### Latency, by measurement endpoint (ms)

| Endpoint | gRPC export | HTTP export |
|---|---|---|
| Generator -> Collector acknowledgement, p50 / p99 (loadgen: scheduled send to the Collector's OTLP/gRPC response) | 1.95-1.99 / 3.49-3.73 | 1.95-1.98 / 3.66-3.83 |
| Collector export round trip, mean (Collector exporter client: batch sent to server response; `rpc_client_call_duration` / `http_client_request_duration`) | 21.4-22.1 | 20.1-21.0 |
| ... p50 / p99 (interpolated in the default buckets 10/25/50 ms: coarse) | 21.4-21.6 / 49.6-49.9 | 19.9-20.2 / 49.5-49.8 |
| Server engine ingest, mean (`vraxelith_ingest_seconds`: after decoding, through WAL commit) | 11.0-11.8 | 11.2-12.1 |
| Collector queue: queue + export (Little's law) / queue wait alone | 21.8-23.6 / -0.3 to +1.8 | 19.0-21.7 / -1.2 to +1.6 |
| End to end, probe p50 / p99 (Collector acknowledgement until a server query returns the record) | 218-227 / 294-309 | 231-243 / 299-308 |
| Trace / window query p99 (direct to the server) | 35.7-42.0 / 23.5-27.9 | 34.7-41.8 / 24.5-26.1 |

Reading:

- **Server acknowledgement vs Collector queue.** About 11 ms of the
  Collector's ~21 ms export round trip is the server's engine ingest:
  conversion, WAL submit and the group-commit `fdatasync`. The rest is
  transport: gzip decompression, protobuf decode, connection and request
  handling, and the Collector's own encoding. The sending queue adds about
  nothing. By Little's law its gauge (which keeps a batch until its export
  completes) accounts for 19-24 ms, the export round trip itself, leaving
  -1 to +2 ms of waiting, within the method's noise. At most 2-11 batches
  were queued, with 10 consumers.
- **End to end** (about 220-240 ms): the Collector's batch processor
  dominates. Batches went out on the 200 ms timeout (mean 3,350 records,
  below the 8,192 size trigger). Then come the export round trip (~21 ms)
  and up to 50 ms of probe polling plus one query.
- **Transport difference:**
  - the HTTP export round trip is 1.2 ms (about 5%) shorter, with ranges
    that do not overlap;
  - server ingest and CPU are unchanged;
  - the probe p50 is 15 ms higher over HTTP. That is unexplained (the
    export is faster), and smaller than the 50 ms poll interval.

  Neither difference matters next to the 200 ms batching delay.

## Limits

- **One rate, local loopback, one host.** Generator, Collector and server
  share 16 vCPUs (WSL2). No network latency or TLS.
- **Collector settings:** batch processor defaults, gzip, 10 consumers. At
  this rate the 200 ms timeout, not the size, triggers batches.
- **Latency resolution:**
  - export percentiles come from the Collector's default histogram buckets,
    while the means are exact;
  - server ingest is a mean only (summary);
  - probe visibility has 50 ms resolution.
- **Next:** a rate ramp and protobuf decode profiling were not started
  (out of scope for this comparison).

## Files

- `collector-grpc.yaml`, `collector-http.yaml`: Collector configurations.
- `run.sh`: one run.
- `analyze.py`: writes `analysis.md`.
- `raw/`, per run: `NAME.json` (loadgen report with timeline, Collector and
  server scrapes, final raw scrapes, probes and final counts), `NAME.log`,
  `NAME-server.log`, `NAME-collector.log`, `NAME-disk.log`; and `runs.log`.
