# Requirements and Workload Profiles

Status: **Phase 1 baseline.** Every performance target in this document is a
**hypothesis** until it is validated by the benchmark suite (see
`BENCHMARKS.md`). Targets are set so they can be falsified, not to advertise.

## 1. Event-size assumptions

Sizes are for OTLP protobuf as received (before our compression). They come
from our synthetic generator and from typical OTel SDK output; real corpora
must replace them (see RISKS R-12).

| Signal | Typical encoded size | Notes |
|---|---|---|
| Log record | 300–1,000 B | Body 80–500 B, 3–10 attributes, resource attributes repeated per batch |
| Span | 400–1,500 B | 5–20 attributes, occasional events/links |
| Metric data point | 60–200 B (number), 200–800 B (histogram) | Attributes dominate for high-cardinality series |

## 2. Workload profiles

| Profile | Events/s (sustained) | Bytes/event | Active series | Attr. cardinality (max distinct values of one key) | Concurrent queries | Retention | Typical query selectivity |
|---|---|---|---|---|---|---|---|
| P1 Embedded / edge | 1k–10k | 500 B | 10k | 10^4 | 1–2 | 1–7 d | trace-by-id (1 trace); last 15 min of one service |
| P2 Medium observability | 50k–200k | 600 B | 500k | 10^6 | 10–30 | 7–30 d | 0.01–1% of rows in range |
| P3 High-ingestion enterprise (single node) | 500k–1M | 600 B | 5M | 10^7 | 50 | 7 d hot, 90 d+ cold | same as P2 |
| P4 High-cardinality | 100k | 800 B | 20M | 10^8 (user/request ids) | 20 | 14 d | needle lookups on a 10^8-cardinality attribute |
| P5 Long retention | 20k | 600 B | 200k | 10^6 | 5 | 1–3 years | aggregations over months; rare needle lookups |
| P6 Mixed ingest/query | 200k | 600 B | 1M | 10^6 | 50 dashboards + ad-hoc | 14 d | 70% dashboard aggregations, 20% trace-by-id, 10% ad-hoc scans |

P3 at 1M events/s × 600 B ≈ 600 MB/s of OTLP ingest, which approaches the
limits of one node's NIC, WAL device, and memory bandwidth. It is the profile
that forces a distributed design (Phase 8).

## 3. Service-level objectives (hypotheses)

Latency SLOs apply on the reference hardware (§6), warm cache, at the
profile's sustained ingest rate.

| SLO | P1 | P2 | P3 | Notes |
|---|---|---|---|---|
| Ingest ack latency p99 (`wal_sync = always`) | ≤ 20 ms | ≤ 30 ms | ≤ 50 ms | Dominated by fsync; group commit amortizes it |
| Trace-by-id p99 (any age within hot retention) | ≤ 50 ms | ≤ 200 ms | ≤ 500 ms | Must not degrade linearly with segment count |
| Time-range filter (1 service, 15 min) p95 | ≤ 100 ms | ≤ 500 ms | ≤ 1 s | |
| Aggregation over 24 h, group by service p95 | ≤ 1 s | ≤ 5 s | ≤ 15 s | |
| Data visible to queries after ack | immediately | immediately | immediately | Read-your-writes on one node |
| Recovery time after crash | ≤ 10 s | ≤ 60 s | ≤ 120 s | Bounded by `memtable_max_age` and WAL size |
| Storage | ≤ 60 B/log, ≤ 80 B/span, ≤ 4 B/number point | same | same | After compaction, zstd-3 |
| CPU | ≤ 1 core per 50k events/s ingest | | | Including conversion, WAL, flush, compaction |
| Memory | ≤ 256 MB | ≤ 4 GB | ≤ 16 GB | Memtables + caches + query pools, all bounded by config |

## 4. Durability and availability requirements

1. **Acknowledgement contract.** A successful OTLP response means the
   accepted records satisfy the configured WAL policy:
   * `wal_sync = "always"` (default): the WAL record has been `fdatasync`ed.
     The data survives process crash, OS crash, and power loss (assuming the
     storage device honours flushes).
   * `wal_sync = "interval"`: written to the OS page cache; survives process
     crash; may lose up to `wal_sync_interval` of data on OS crash/power loss.
2. **No silent drops.** Every record is either stored, or counted as rejected
   in an OTLP partial-success response, or the whole request fails with a
   status the client can act on.
3. **Single-node availability** is bounded by restart time; there is no
   replication before Phase 8. Availability SLO on one node: 99.5% monthly,
   excluding host failures.
4. **Corruption** must be detected (checksums on WAL records, manifest,
   segment files, filters), never silently returned.

## 5. Failure assumptions

| Failure | Assumed behaviour | Our requirement |
|---|---|---|
| Process crash (SIGKILL, panic, OOM) | Page cache survives | No loss of acknowledged data, no duplicates |
| OS crash / power loss | Unsynced page-cache data lost; `fsync` + rename + dir `fsync` are durable | No loss of acknowledged data under `always` |
| Torn write at WAL tail | Partial record at end of last segment | Detected by CRC/length, truncated; never acknowledged |
| `fsync` error | Page state unknown (Linux "fsyncgate") | Stop accepting writes; recover from disk on restart |
| Disk full | `write`/`fsync` returns ENOSPC | Writes fail; acknowledged data remains readable |
| Bit rot in a segment | Silent media corruption | Detected by `verify`/checksums; reported |
| Clock skew / out-of-order timestamps | Clients send old or future timestamps | Accepted and stored; partitioning by event time |

## 6. Reference hardware

Benchmarks are reported on the machine they ran on. The development machine
is the default reference until dedicated hardware is available:

* 16 vCPU x86_64, 31 GiB RAM, WSL2 (Linux 6.18) on an NVMe-backed virtual disk.
  WSL2's virtualized I/O makes fsync latency unrepresentative of bare metal;
  results must be labelled accordingly.

## 7. Functional scope for the single-node milestone

In scope: OTLP/gRPC and OTLP/HTTP (protobuf) ingestion of logs, traces, and
metrics; SQL queries; trace-by-id; retention; compaction; backup/restore;
integrity checks; TLS; API-key authentication with tenant binding;
Prometheus-format operational metrics; structured and audit logging.

Out of scope until later phases: OTLP/HTTP JSON, OTel-Arrow (OTAP), PromQL,
full-text inverted index, object-storage tier, replication, encryption at
rest (delegated to the filesystem/volume for now).
