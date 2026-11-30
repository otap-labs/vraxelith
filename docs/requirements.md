# Requirements and Workload Profiles

Status: **Phase 1 baseline.**

Every performance target in this document is a **hypothesis** until it is
validated by the benchmark suite (see `BENCHMARKS.md`). Targets are set so
they can be falsified, not to advertise.

## Summary

* Six workload profiles (P1-P6) range from 1k events/s at the edge to 1M
  events/s on one node (P3), plus high-cardinality (P4), long-retention (P5)
  and mixed (P6) cases.
* SLOs (hypotheses) are set for P1-P3: ingest ack, trace-by-id, time-range,
  aggregation, recovery, storage, CPU and memory.
* An ack means the data meets the `wal_sync` policy (default `always` =
  `fdatasync`ed). No silent drops, and corruption is always detected.
* The single-node milestone covers OTLP/gRPC and OTLP/HTTP (protobuf)
  ingestion, SQL, retention, compaction, backup, TLS and auth.

## Contents

1. [Event-size assumptions](#1-event-size-assumptions)
2. [Workload profiles](#2-workload-profiles)
3. [Service-level objectives (hypotheses)](#3-service-level-objectives-hypotheses)
4. [Durability and availability requirements](#4-durability-and-availability-requirements)
5. [Failure assumptions](#5-failure-assumptions)
6. [Reference hardware](#6-reference-hardware)
7. [Functional scope for the single-node milestone](#7-functional-scope-for-the-single-node-milestone)

## 1. Event-size assumptions

Sizes are for OTLP protobuf as received (before our compression). They come
from our synthetic generator and from typical OTel SDK output. Real corpora
must replace them (see RISKS R-12).

| Signal | Typical encoded size | Notes |
|---|---|---|
| Log record | 300-1,000 B | Body 80-500 B, 3-10 attributes (1) |
| Span | 400-1,500 B | 5-20 attributes, occasional events/links |
| Metric data point | 60-200 B (number), 200-800 B (histogram) | (2) |

1. Resource attributes are repeated per batch.
2. Attributes dominate for high-cardinality series.

## 2. Workload profiles

### 2.1 Load

| Profile | Events/s (sustained) | Bytes/event | Active series | Attr. cardinality (1) |
|---|---|---|---|---|
| P1 Embedded / edge | 1k-10k | 500 B | 10k | 10^4 |
| P2 Medium observability | 50k-200k | 600 B | 500k | 10^6 |
| P3 High-ingestion enterprise (single node) | 500k-1M | 600 B | 5M | 10^7 |
| P4 High-cardinality | 100k | 800 B | 20M | 10^8 (user/request ids) |
| P5 Long retention | 20k | 600 B | 200k | 10^6 |
| P6 Mixed ingest/query | 200k | 600 B | 1M | 10^6 |

1. Attr. cardinality = max distinct values of one key.

### 2.2 Queries and retention

| Profile | Concurrent queries | Retention | Typical query selectivity |
|---|---|---|---|
| P1 | 1-2 | 1-7 d | trace-by-id (1 trace); last 15 min of one service |
| P2 | 10-30 | 7-30 d | 0.01-1% of rows in range |
| P3 | 50 | 7 d hot, 90 d+ cold | same as P2 |
| P4 | 20 | 14 d | needle lookups on a 10^8-cardinality attribute |
| P5 | 5 | 1-3 years | aggregations over months; rare needle lookups |
| P6 | 50 dashboards + ad-hoc | 14 d | see (1) |

1. P6 query mix: 70% dashboard aggregations, 20% trace-by-id, 10% ad-hoc scans.

### 2.3 Why P3 matters

P3 at 1M events/s x 600 B ~ 600 MB/s of OTLP ingest. That approaches the
limits of one node's:

* NIC,
* WAL device, and
* memory bandwidth.

It is the profile that forces a distributed design (milestone 8+).

## 3. Service-level objectives (hypotheses)

Latency SLOs apply on the reference hardware (Section 6), warm cache, at the
profile's sustained ingest rate.

### 3.1 Latency

| SLO | P1 | P2 | P3 | Notes |
|---|---|---|---|---|
| Ingest ack latency p99 (`wal_sync = always`) | <= 20 ms | <= 30 ms | <= 50 ms | Dominated by fsync; group commit amortizes it |
| Trace-by-id p99 (any age within hot retention) | <= 50 ms | <= 200 ms | <= 500 ms | Must not degrade linearly with segment count |
| Time-range filter (1 service, 15 min) p95 | <= 100 ms | <= 500 ms | <= 1 s | |
| Aggregation over 24 h, group by service p95 | <= 1 s | <= 5 s | <= 15 s | |

### 3.2 Visibility and recovery

| SLO | P1 | P2 | P3 | Notes |
|---|---|---|---|---|
| Data visible to queries after ack | immediately | immediately | immediately | Read-your-writes on one node |
| Recovery time after crash | <= 10 s | <= 60 s | <= 120 s | Bounded by `memtable_max_age` and WAL size |

### 3.3 Resources

| SLO | P1 | P2 | P3 | Notes |
|---|---|---|---|---|
| Storage | see (1) | same | same | After compaction, zstd-3 |
| CPU | <= 1 core per 50k events/s ingest | | | Including conversion, WAL, flush, compaction |
| Memory | <= 256 MB | <= 4 GB | <= 16 GB | Memtables + caches + query pools, all bounded by config |

1. Storage target: <= 60 B/log, <= 80 B/span, <= 4 B/number point.

## 4. Durability and availability requirements

### 4.1 Acknowledgement contract

A successful OTLP response means the accepted records satisfy the configured
WAL policy:

| `wal_sync` | When the ack is sent | Survives | May lose |
|---|---|---|---|
| `"always"` (default) | WAL record has been `fdatasync`ed | Process crash, OS crash, power loss (1) | Nothing acknowledged |
| `"interval"` | Written to the OS page cache | Process crash | Writes not yet synced on OS crash/power loss: a sync starts once `wal_sync_interval` has elapsed, but scheduling and I/O can delay its completion, so the window is not strictly capped at one interval |

1. Assuming the storage device honours flushes.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  req["OTLP request"] --> wal["WAL append"]
  wal --> pol{"wal_sync"}
  pol -->|"always"| sync["fdatasync"] --> ack["Success response"]
  pol -->|"interval"| cache["OS page cache"] --> ack
```

### 4.2 No silent drops

Every record has exactly one of these outcomes:

* it is stored, or
* it is counted as rejected in an OTLP partial-success response, or
* the whole request fails with a status the client can act on.

### 4.3 Single-node availability

* Availability is bounded by restart time.
* There is no replication before milestone 8+.
* Availability SLO on one node: 99.5% monthly, excluding host failures.

### 4.4 Corruption

Corruption must be detected, never silently returned. Checksums cover:

* WAL records,
* the manifest,
* segment files, and
* filters.

## 5. Failure assumptions

| Failure | Assumed behaviour | Our requirement |
|---|---|---|
| Process crash (SIGKILL, panic, OOM) | Page cache survives | No loss of acknowledged data, no duplicates |
| OS crash / power loss | Unsynced page-cache data lost (1) | No loss of acknowledged data under `always` |
| Torn write at WAL tail | Partial record at end of last segment | Detected by CRC/length, truncated; never acknowledged |
| `fsync` error | Page state unknown (Linux "fsyncgate") | Stop accepting writes; recover from disk on restart |
| Disk full | `write`/`fsync` returns ENOSPC | Writes fail; acknowledged data remains readable |
| Bit rot in a segment | Silent media corruption | Detected by `verify`/checksums; reported |
| Clock skew / out-of-order timestamps | Clients send old or future timestamps | Accepted and stored; partitioning by event time |

1. `fsync` + rename + dir `fsync` are durable.

## 6. Reference hardware

Benchmarks are reported on the machine they ran on. The development machine
is the default reference until dedicated hardware is available:

| Component | Value |
|---|---|
| CPU | 16 vCPU x86_64 |
| RAM | 31 GiB |
| OS | WSL2 (Linux 6.18) |
| Disk | NVMe-backed virtual disk |

WSL2's virtualized I/O makes fsync latency unrepresentative of bare metal.
Results must be labelled accordingly.

## 7. Functional scope for the single-node milestone

In scope:

* OTLP/gRPC and OTLP/HTTP (protobuf) ingestion of logs, traces, and metrics
* SQL queries
* trace-by-id
* retention
* compaction
* backup/restore
* integrity checks
* TLS
* API-key authentication with tenant binding
* Prometheus-format operational metrics
* structured and audit logging

Out of scope until later phases:

* OTLP/HTTP JSON (PLAN step 32)
* OTel-Arrow (OTAP) (PLAN step 33)
* OTel profiles signal (PLAN step 34)
* semantic-convention-aware indexing (PLAN step 35)
* PromQL and other non-SQL query languages (PLAN step 36)
* full-text inverted index
* object-storage tier
* replication
* encryption at rest (delegated to the filesystem/volume for now)
