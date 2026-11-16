# Architecture Comparison: Production Observability / Analytics Databases

| Field | Value |
|---|---|
| Phase | 0 (research) |
| Author role | storage-engine engineering |
| Research window | 2026-11-13 -> 2026-11-14 |
| Bibliography | [`references.md`](./references.md) (citations below are `[S<n>]`) |

## TL;DR

- **Default acks are rarely power-loss durable.** Strong acks come from replication or from a
  Kafka log, not from local fsync (Section 1 item 1, Section 4.2).
- **Kafka-as-WAL** is where Grafana's stack converged (Mimir 3.x, Tempo 3.x, new Loki);
  GreptimeDB offers Kafka as a pluggable "remote WAL".
- **Columnar files on object storage** won for logs and traces, but every team still built
  its own side indexes.
- **Trace-ID lookup** converged on a `trace_id -> [min_ts, max_ts]` side index; **text search**
  is moving from blooms to real inverted indexes.
- **Small-part explosion** is the universal failure mode; batching and backpressure are
  table stakes (Section 4.4).
- **Licensing:** reuse code only from Apache-2.0 projects; AGPL projects are design references
  only. All performance numbers are vendor-reported unless labelled (Section 5).

## Contents

- [0. How to read this document](#0-how-to-read-this-document)
- [1. Executive summary](#1-executive-summary-decision-relevant-findings)
- [2. Master comparison table](#2-master-comparison-table)
- [3. Per-system deep dives](#3-per-system-deep-dives)
  - [3.1 ClickHouse MergeTree](#31-clickhouse-mergetree)
  - [3.2 Grafana Loki](#32-grafana-loki)
  - [3.3 Prometheus TSDB](#33-prometheus-tsdb)
  - [3.4 VictoriaMetrics (and VictoriaLogs, VictoriaTraces)](#34-victoriametrics-and-victorialogs-victoriatraces)
  - [3.5 Grafana Mimir](#35-grafana-mimir)
  - [3.6 Grafana Tempo (traces)](#36-grafana-tempo-traces)
  - [3.7 GreptimeDB](#37-greptimedb)
  - [3.8 OpenObserve](#38-openobserve)
  - [3.9 Jaeger and Tempo: trace-storage tradeoffs](#39-jaeger-and-tempo-trace-storage-tradeoffs-brief)
- [4. Cross-cutting patterns](#4-cross-cutting-patterns)
- [5. Benchmark & efficiency claims register](#5-benchmark--efficiency-claims-register)
- [6. Synthesis - implications for our Rust-native OTel database](#6-synthesis---implications-for-our-rust-native-otel-database)
- [7. Unverified items / known gaps](#7-unverified-items--known-gaps-must-resolve-before-relying-on-them)

---

## 0. How to read this document

### 0.1 Evidence labels

| Label | Meaning |
|---|---|
| *(no label, with `[S<n>]`)* | Verified against the cited primary source during the research window (note 1) |
| **[I]** | Our **inference** from verified facts; reasoned, not stated verbatim by the source (note 2) |
| **[U]** | **Unverified**: believed true or commonly stated, not confirmed in this pass (note 3) |
| **Vendor-reported** | Number published by the project/company that builds the system; not reproduced |
| **Independent** | From a party that does not build the system (e.g., a user's engineering blog) (note 4) |

Notes:

1. Primary sources are: official docs, source code, release notes, issue tracker, or the
   vendor's own engineering blog/talk.
2. Example: "fsync only on rotation => not power-loss durable".
3. "Not confirmed against a primary source in this pass." Must be checked before it drives a
   decision.
4. Still not a controlled benchmark unless stated.

> **No independently measured, apples-to-apples benchmark across these systems was found in
> primary sources during this pass.** Every performance number below is vendor-reported unless
> explicitly labelled otherwise. Phase 1 must produce our own measurements (see Section 6.4).

### 0.2 Version snapshot (latest GitHub release, queried 2026-11-14 [S91])

| System | Latest release (tag, date) | Notes |
|---|---|---|
| ClickHouse | v26.9.28.166-stable (2026-11-14) | Text index GA since 26.2 [S4] |
| Grafana Loki | v3.7.10 (2026-11-13) | `dataobj` engine present in `main`, disabled by default [S25] |
| Prometheus | v3.16.0 (2026-11-04/05) | Native histograms stable since 3.8.0 [S36] |
| VictoriaMetrics | v1.156.0 (2026-11-09) | |
| VictoriaLogs | v1.54.0 (2026-11-13) | Separate repo `VictoriaMetrics/VictoriaLogs` |
| VictoriaTraces | v0.13.0 (2026-11-05) | Exists; pre-1.0 |
| Grafana Mimir | mimir-3.2.5 (2026-11-13) | Ingest-storage (Kafka) architecture preferred since 3.0 [S55] |
| Grafana Tempo | v3.1.1 (2026-10-21) | 3.0 (2026-05-28) removed legacy ingesters [S64] |
| GreptimeDB | v1.3.1 (2026-11-13) | |
| OpenObserve | v1.2.0-rc2 (2026-11-12) | Per `/releases/latest`; latest non-rc tag seen: v1.1.2 |
| Jaeger | v2.23.0 (2026-11-05) | |

---

## 1. Executive summary (decision-relevant findings)

1. **Default acknowledgements are rarely power-loss durable.**
   - ClickHouse does not fsync inserted parts by default (`fsync_after_insert=0`) [S7].
   - Prometheus' WAL fsyncs only on segment rotation/close [S34].
   - VictoriaMetrics/VictoriaLogs have *no WAL* and may lose the last few seconds
     (default flush 5 s) [S41][S46][S49].
   - GreptimeDB's local WAL has `sync_write=false` (periodic fsync every 5 s) [S69][S73].
   - OpenObserve ships `ZO_WAL_FSYNC_DISABLED=true` [S82].

   The systems that give strong acks do so by:
   - **replication**: ClickHouse `insert_quorum` [S10], Loki/Mimir classic ingester
     quorum [S20][S56]; or
   - **outsourcing the log to Kafka**: Mimir 3.x, Tempo 3.x, Loki's new
     architecture [S55][S60][S27].
2. **Kafka-as-WAL is the 2025-2026 convergence point for Grafana's stack.**
   - Mimir 3.0 made Kafka-based ingest storage stable and preferred [S55].
   - Tempo 3.0 replaced ingesters with Kafka + block-builders + live-stores [S60][S64].
   - Loki's next-gen architecture writes to Kafka and is being run in some Grafana Cloud
     production cells. There is a stated commitment that single-binary Loki will not require
     Kafka [S27].
   - GreptimeDB offers Kafka as a "remote WAL" behind a pluggable log-store API [S69][S72].
3. **Columnar-on-object-storage won for logs and traces.**
   - Tempo stores everything as Parquet blocks [S60][S62].
   - Loki is replacing row-oriented chunks with a custom columnar container ("data objects",
     `DOBJ`) [S26][S27]. Reason: ~8 MB chunks carried only ~200-300 KB of non-log data that
     could not be read independently.
   - GreptimeDB and OpenObserve write Parquet SSTs to object storage [S70][S80].
   - ClickHouse Cloud's SharedMergeTree is object-storage-native [S11].
4. **Notably, two teams that adopted Parquet still built their own side-indexes, and Loki did
   not adopt Parquet at all.**
   - Tempo explicitly does *not* use Parquet's native bloom filters. It uses its own sharded
     blooms + trace-ID->row-group index [S61][S62].
   - GreptimeDB and OpenObserve put indexes in separate Puffin/tantivy files [S70][S82].
   - Loki built `DOBJ` with metadata in the *header* so one 16 KB read resolves
     layout [S26].
5. **Trace-by-ID lookup has converged on a "trace-ID -> [min_ts, max_ts]" side-table.**
   - ClickHouse's OTel exporter installs `otel_traces_trace_id_ts` (ORDER BY TraceId), fed by
     a materialized view [S13][S14].
   - VictoriaTraces writes a `trace_id_idx_stream` hashed into 1024 partitions holding
     start/end time [S52].
   - OpenObserve builds an hourly `TraceTimeIndexRecord {trace_id, min_ts, max_ts}` [S84].
   - Tempo instead sorts rows by trace ID within a block and uses per-block sharded bloom
     filters + an index [S62][S63].
6. **Text search is moving from bloom-only skipping to real inverted indexes.**
   - ClickHouse deprecated `tokenbf_v1`/`ngrambf_v1` in favour of the GA `text` (inverted)
     index [S3][S4]. The OTel exporter emits text indexes when available [S14].
   - GreptimeDB offers bloom (default) *or* tantivy [S75].
   - Loki's bloom feature remains experimental and is aimed at >75 TB/month tenants [S23].
   - Loki's new index (3.5 TB -> 8 GB scanned in a dev environment, vendor-reported) is still
     being integrated [S27].
7. **Small-part explosion is the universal operational failure mode.**
   - ClickHouse "Too many parts" (throw at 3000 active parts per partition by
     default) [S8][S9].
   - Loki: tiny chunks from high cardinality [S24].
   - VictoriaMetrics stops merging when disk is short [S41].
   - OpenObserve warns partition keys can be a "negative optimization" [S81].

   Server-side batching (ClickHouse async inserts [S6]) and backpressure are table stakes.
8. **Licences split cleanly** [S89][S29][S90][S92]:
   - Apache-2.0: ClickHouse, Prometheus, VictoriaMetrics/Logs/Traces, GreptimeDB, Jaeger.
   - AGPL-3.0: Loki, Mimir, Tempo (AGPL-3.0-only), OpenObserve (AGPL, "or later" per source
     headers).

   Code reuse must come from Apache-2.0 projects only.

---

## 2. Master comparison table

Legend: *ack* = what has happened when the client receives success under **default**
settings.

### 2.1 At a glance

Short summary only; full details and citations are in Section 2.2.

| System | Write path shape | Default ack | Object storage | Tenancy | License |
|---|---|---|---|---|---|
| ClickHouse MergeTree (OSS) | Sorted immutable parts + merges | Part written, no fsync | S3/GCS disks | Not first-class [U] | Apache-2.0 |
| Loki classic (3.x) | Ingesters -> chunks + TSDB index | Ingester quorum | Primary store | `X-Scope-OrgID` | AGPL-3.0-only |
| Loki "data objects" | Kafka -> `dataobj` builder | After Kafka write | Primary store | Per-tenant ToC | AGPL-3.0-only |
| Prometheus TSDB | WAL + head -> 2 h blocks | WAL in page cache | None | None | Apache-2.0 |
| VictoriaMetrics | Memory parts -> disk every 5 s | No WAL | None | Cluster only | Apache-2.0 |
| VictoriaLogs / Traces | Same family, per-day partitions | No WAL | None | [U] | Apache-2.0 |
| Grafana Mimir (3.x) | Kafka -> ingesters -> 2 h blocks | After Kafka | Primary | Tenant header | AGPL-3.0-only |
| Grafana Tempo (3.x) | Kafka -> block-builders (Parquet) | After Kafka | Primary | Per-tenant | AGPL-3.0-only |
| GreptimeDB (Mito) | WAL -> memtable -> Parquet SST | WAL, fsync every 5 s | Via OpenDAL | [U] | Apache-2.0 |
| OpenObserve | WAL + Arrow memtable -> Parquet | WAL fsync disabled | Primary (HA) | Organizations | AGPL-3.0 |
| Jaeger v2 | Collector pipeline -> backend | Backend-defined | Backend-defined | Backend-defined | Apache-2.0 |

### 2.2 Per-system details

#### ClickHouse MergeTree (OSS)

- **Write path:** INSERT -> sort block by ORDER BY -> write immutable *part* (Wide or Compact)
  -> background merges [S1]. Optional server-side batching via async inserts [S6].
- **Durability at ack (default):**
  - Part written to filesystem; **no fsync** (`fsync_after_insert=0`) [S7].
  - Replicated: waits for **one** replica unless `insert_quorum` [S10].
  - Async insert with `wait_for_async_insert=1` acks after flush; `=0` acks from memory
    buffer (may lose) [S6].
- **Index types:**
  - Sparse primary index (1 mark / granule; 8192 rows or 10 MiB) [S1][S19].
  - Partition min/max.
  - Skip indexes: minmax, set, bloom_filter, tokenbf_v1 & ngrambf_v1 (deprecated), **text**
    (inverted, GA 26.2) [S3][S4].
  - Projections; MV lookup tables [S13].
- **On-disk format:** column files + marks (`.mrk2`) per part; per-index
  `skp_idx_*.idx/.mrk2` [S3].
- **Compression:** default LZ4 (self-managed) / ZSTD (Cloud). Chainable codecs: Delta,
  DoubleDelta, Gorilla, T64, GCD, FPC, ALP, PCO (beta), SZ3 (lossy), ZXC, GDeflate,
  LZ4HC [S5].
- **Object storage:** OSS: S3/GCS disks + local cache, TTL moves [S1][S12]. Cloud:
  SharedMergeTree (metadata in Keeper, data in object store) [S11].
- **Multi-tenancy:** no first-class tenant primitive in docs consulted **[U]**.
- **License:** Apache-2.0 [S89]. SharedMergeTree is Cloud-only (absent from OSS
  `src/Storages/MergeTree`) **[I]**.

#### Grafana Loki (classic, 3.x)

- **Write path:** distributor hashes stream -> ingesters (RF via ring, default 3) -> append to
  per-stream chunk in memory -> flush chunks + TSDB index to object store [S20][S25].
- **Durability at ack (default):**
  - Distributor waits for **quorum** of ingesters [S20].
  - Ingester WAL on local disk "guarantees persistence of acknowledged data in the event of a
    process crash"; fsync semantics not documented **[U]**.
  - If disk is full the entry is not written to WAL and the write is not failed [S22].
- **Index types:**
  - Label-only inverted index (TSDB format from Prometheus), incl. per-chunk size/line stats
    used for dynamic sharding [S21].
  - Experimental bloom filters over structured metadata [S23].
- **On-disk format:** row-oriented chunks per stream: compressed blocks of
  `(ts, line, metadata symbols)` [S20].
- **Compression:** chunk codec default `gzip` (options: snappy, lz4*, flate, zstd, none);
  256 KB uncompressed blocks; 1.5 MB target chunk [S25].
- **Object storage:** **primary store** (chunks + index shipped) [S20].
- **Multi-tenancy:** `X-Scope-OrgID` header; tenant in index & chunks [S20].
- **License:** AGPL-3.0-only (some dirs Apache-2.0) [S29].

#### Loki "data objects" (new, in development)

- **Write path:** distributor -> **Kafka** (ack) -> `dataobj` builder consumes partitions,
  builds one object per tenant per 12 h window, uploads, then commits offset; index objects +
  per-tenant ToC [S26][S27].
- **Durability at ack (default):** ack after Kafka write; "RF-1 durability" from
  Kafka [S27].
- **Index types:** streams section, postings in index objects, ToC by time window; column
  min/max stats per page [S26].
- **On-disk format:** custom columnar container `DOBJ`: header-first metadata (protobuf),
  sections, columns -> pages [S26].
- **Compression:** zstd per page (fast for stripes, default for sections); plain/delta/bitmap
  encodings [S26].
- **Object storage:** primary store [S26].
- **Multi-tenancy:** tenant-specific sections; per-tenant ToC [S26].
- **License:** AGPL-3.0-only [S29].

#### Prometheus TSDB

- **Write path:** append -> WAL record + in-memory head series -> chunk cut at ~120 samples /
  chunk range -> full chunks mmapped (`chunks_head`) -> head compacted to 2 h block when it
  spans 1.5x range [S32][S35].
- **Durability at ack (default):**
  - WAL `write()` per batch to page cache; **fsync only at segment rotation (async) and
    close** [S34].
  - => survives process crash, not necessarily OS crash/power loss **[I]**.
  - Single node, no replication [S32].
- **Index types:** per-block index: symbol table, series, **postings** (label pair -> sorted
  series refs), postings offset table [S33].
- **On-disk format:** 2 h blocks (dir: `chunks/`, `index`, `meta.json`, `tombstones`); chunk
  segments <=512 MiB; WAL 128 MiB segments, 32 KiB pages [S32][S33][S34].
- **Compression:**
  - XOR (Gorilla-style value XOR + delta-of-delta ts), XOR2, histogram/floathistogram chunk
    encodings [S33].
  - WAL compression on by default [S32].
  - "1-2 bytes/sample" (project claim) [S32].
- **Object storage:** none natively (remote write/read) [S32].
- **Multi-tenancy:** none.
- **License:** Apache-2.0 [S89].

#### VictoriaMetrics

- **Write path:** vminsert consistent-hashes series (name+labels) -> vmstorage; buffer <=1 s
  -> in-memory parts (searchable) -> disk parts every 5 s -> background
  merges [S41][S42][S46].
- **Durability at ack (default):**
  - **No WAL**; last few seconds lost on unclean shutdown [S41].
  - Parts atomically registered in `parts.json` (no partial parts) [S41].
  - Optional `-replicationFactor=N` at vminsert [S42].
- **Index types:** IndexDB = inverted index (global + per-day) on **mergeset** (LSM-like
  sorted-item store) per partition [S41][S43][S45]; per-part
  `index.bin`/`metaindex.bin` [S41].
- **On-disk format:** monthly partitions; parts of blocks (<=8K samples, one series, sorted
  by TSID) with `timestamps.bin`, `values.bin` [S41].
- **Compression:** floats -> decimal ints; nearest-delta / delta-of-delta / const /
  delta-const, then zstd [S44].
- **Object storage:** none for primary data; backups via vmbackup [S41].
- **Multi-tenancy:** cluster: `accountID[:projectID]`; single-node: none [S42].
- **License:** Apache-2.0 (Enterprise features separate) [S89][S41].

#### VictoriaLogs / VictoriaTraces

- **Write path:** same storage family: per-CPU buffer shards -> in-memory part ~1 s -> disk
  every 5 s; per-day partitions [S49][S50].
- **Durability at ack (default):** no WAL; `-inmemoryDataFlushInterval` 5 s [S49].
- **Index types:**
  - Stream index (per-day indexdb), per-column **bloom filters** per block, sparse timestamp
    index [S48][S49].
  - VictoriaTraces adds `trace_id_idx_stream` (1024 hash partitions, start/end
    time) [S52].
- **On-disk format:** columnar: per-field values in shard files `values.binN` +
  `bloom.binN` [S49].
- **Compression:** custom per-type encodings (e.g., IPv4 in 4 bytes) + block
  compression [S48]; codec name **[U]**.
- **Object storage:** none (local disk; rclone backups) [S47].
- **Multi-tenancy:** **[U]** (not verified this pass).
- **License:** Apache-2.0 [S89].

#### Grafana Mimir (3.x ingest storage)

- **Write path:** distributor shards series -> **Kafka** partitions (ack) -> ingester per
  partition per zone consumes into per-tenant Prometheus TSDB (+WAL) -> 2 h blocks uploaded
  -> compactor (vertical + horizontal, split-and-merge) [S55][S57].
- **Durability at ack (default):** ack after Kafka persists/replicates [S55]. Classic arch:
  ingester quorum + local WAL [S56].
- **Index types:** Prometheus TSDB index; store-gateway keeps **index-header** on disk
  (lazy-loaded); per-tenant bucket index [S57][S58].
- **On-disk format:** Prometheus TSDB blocks (2 h; ~120 samples/chunk typical) [S54].
- **Compression:** Prometheus chunk encodings [I].
- **Object storage:** **primary** (S3, GCS, Azure, Swift) [S54].
- **Multi-tenancy:** tenant header required; per-tenant TSDB [S54].
- **License:** AGPL-3.0-only [S90].

#### Grafana Tempo (3.x)

- **Write path:** distributor shards by trace ID -> **Kafka** (ack) -> live-stores (recent
  queries) + block-builders (Parquet blocks -> object store); backend scheduler/worker
  compacts [S60]. Monolithic: no Kafka [S60].
- **Durability at ack (default):** ack after Kafka [S60]; monolithic ack semantics **[U]**.
- **Index types:**
  - Per-block sharded trace-ID **bloom filters** (FP 0.01, 100 KiB shards) + trace-ID
    -> row-group index.
  - Parquet dictionaries/stats; dedicated attribute columns [S62][S63].
- **On-disk format:** Parquet `data.parquet` (vParquet5 default; nested OTLP schema, one row
  per trace, sorted by trace ID); `meta.json` written last for atomic
  visibility [S61][S62].
- **Compression:** Snappy on all columns; dictionary on strings; delta for times; RLE for
  sparse columns [S61].
- **Object storage:** **primary** (S3, GCS, Azure) [S60].
- **Multi-tenancy:** per-tenant at storage level [S60].
- **License:** AGPL-3.0-only [S92].

#### GreptimeDB (Mito)

- **Write path:** frontend routes rows to Datanode **regions** -> region worker assigns
  sequence -> **WAL append** -> memtable -> flush to Parquet SST + manifest edit
  (`flushed_entry_id`) -> TWCS compaction [S68][S69][S76].
- **Durability at ack (default):**
  - WAL appended before memtable.
  - Local raft-engine `sync_write=false`, `sync_period=5s` => "can lose recently acknowledged
    entries if the host fails" [S69][S73].
  - Kafka WAL: per producer/cluster settings [S69].
  - Object-store WAL (experimental, standalone, nightly docs): ack after object PUT [S74].
- **Index types:** Parquet row-group stats; **Puffin** side files [S70][S75]:
  - inverted index (FST + bitmaps over 1024-row segments);
  - skipping index (bloom, default granularity 10240, FPR 0.01);
  - full-text (bloom default, or tantivy).
- **On-disk format:** Parquet SSTs sorted by (primary key, time index) [S68].
- **Compression:** Parquet encodings (dictionary/RLE noted) [S70]; codec defaults **[U]**.
- **Object storage:** local or object store via OpenDAL; local cache [S70][S76].
- **Multi-tenancy:** **[U]**.
- **License:** Apache-2.0 [S89].

#### OpenObserve

- **Write path:** router -> ingester: parse -> write WAL (hourly buckets) + Arrow memtable ->
  immutable -> local Parquet every 2 s -> merge & upload to object store when >=512 MB or
  >=600 s -> compactor merges [S80].
- **Durability at ack (default):**
  - `ZO_WAL_FSYNC_DISABLED=true` by default [S82].
  - Single copy on ingester until upload; the project explicitly relies on EBS/S3 durability
    rather than replication [S80].
- **Index types** [S80][S81][S82][S84]:
  - time (+ optional key-value/hash) **directory partitioning**;
  - file-list index in SQLite/PostgreSQL;
  - full-text inverted index (tantivy);
  - bloom filters (default fields `trace_id`, `session_id`; FPP 0.01);
  - secondary index;
  - trace time index.
- **On-disk format:** Parquet (default) or **Vortex** (optional `FileFormat`) [S82][S83].
- **Compression:** Parquet/Vortex codecs **[U]**.
- **Object storage:** **primary** in HA mode (S3, GCS, MinIO, Azure) [S80].
- **Multi-tenancy:** organizations (memtable per org/stream_type) [S80].
- **License:** AGPL-3.0 (headers: "or any later version") [S89].

#### Jaeger v2

- **Write path:** OTel-Collector-style pipeline; storage delegated to backend [S87]:
  Cassandra, Elasticsearch, OpenSearch; ClickHouse experimental; Badger, memory; Kafka; gRPC
  remote.
- **Index types:** backend-defined (Cassandra: K/V by trace ID, client-side search;
  OpenSearch: full search) [S88].
- **Durability, on-disk format, compression, object storage, multi-tenancy:** all
  backend-defined.
- **License:** Apache-2.0 [S89].

---

## 3. Per-system deep dives

### 3.1 ClickHouse MergeTree

#### Architecture overview

A MergeTree table is a set of immutable *parts*, each sorted by the table's sorting key
(`ORDER BY`). Inserts create new parts. A background process merges parts within the same
partition into larger ones [S1].

Parts are stored in one of two formats, selected by `min_bytes_for_wide_part` /
`min_rows_for_wide_part` [S1]:

- `Wide`: one file per column.
- `Compact`: all columns in one file.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  ins["INSERT"] --> buf["Async insert buffer<br/>(optional)"]
  ins --> sortb["Sort block by ORDER<br/>BY"]
  buf -->|"flush"| sortb
  sortb --> part["New immutable part<br/>(Wide or Compact)"]
  part --> merge["Background merge<br/>(same partition<br/>only)"]
  merge --> big["Larger part"]
```

#### Granules, marks, sparse primary index

- Each part is logically divided into *granules*, "the smallest indivisible data set that
  ClickHouse reads".
- Granule size is bounded by `index_granularity` (default 8192 rows) and
  `index_granularity_bytes` (default 10 MiB - adaptive granularity) [S1][S19].
- The primary index stores one entry (a *mark*) per granule: the primary-key value of the
  granule's first row. Every column stores the same marks, so a granule can be located in
  each column file [S1].
- Lookups binary-search the marks to select granule ranges, which are then streamed in
  parallel. A single key-range read may read up to `index_granularity * 2` extra
  rows [S1][S2].
- The index must fit in memory [S2].
- Key-column order matters enormously: filtering on a later key column cannot use binary
  search efficiently [S2][S13].

#### Data-skipping indexes

Stored per part, per index as `skp_idx_<name>.idx` + `.mrk2`. `GRANULARITY N` = N granules
per index block [S3].

| Index | Notes |
|---|---|
| `minmax` | Cheapest; best for loosely sorted columns [S3] |
| `set(max_size)` | Stores distinct values per block, or empty if exceeded [S3] |
| `bloom_filter([fpr])` | Default FPR 0.025; works on arrays and on `mapKeys`/`mapValues` [S3] |
| `tokenbf_v1`, `ngrambf_v1` | Now marked **deprecated** in the docs, superseded by `text` [S3] |
| `text` | A true inverted index (token -> row numbers), **GA in 26.2+** (note 1) [S4] |

1. `text` index features [S4]:
   - tokenizers: `splitByNonAlpha`, `ngrams`, `sparseGrams`, `array`, `keyValuePairs`,
     ICU/CJK, ...;
   - dictionary front-coding;
   - posting-list codecs: `bitpacking`, `pfor`.

#### Codecs

- Default `LZ4` self-managed, `ZSTD` in Cloud. Codecs chain (e.g., `CODEC(Delta, ZSTD)`) [S5].
- Specialized codecs [S5]: `Delta`, `DoubleDelta`, `GCD`, `Gorilla`, `T64`, `FPC`, `ALP`,
  `PCO` (pcodec, beta), `SZ3` (lossy).
  - `ALP`: "in most scenarios ... the best codec ClickHouse offers for Float32 and Float64".
- General codecs: `ZXC`, `GDeflate`, `LZ4HC` [S5].
- The OTel exporter schema uses `ZSTD(3)` broadly and `Delta(8)+ZSTD(3)` on
  `Timestamp` [S14].
- The docs caution that delta-encoded timestamps in the ordering key have been shown to slow
  queries [S13].

#### Write path & part lifecycle

Each synchronous INSERT creates >=1 part per partition touched. If parts are created faster
than merges, backpressure applies per partition (counts are active parts) [S8][S9]:

| Setting (default) | Effect |
|---|---|
| `parts_to_delay_insert=1000` | Inserts are delayed |
| `parts_to_throw_insert=3000` (300 before 23.6) | Inserts rejected with "Too many parts" (note 1) |

1. Full message: "Too many parts ... Merges are processing significantly slower than
   inserts".

```mermaid
stateDiagram-v2
  Normal --> Delayed: active parts reach 1000
  Delayed --> Rejected: active parts reach 3000
```

Other lifecycle rules:

- Parts belonging to different partitions are never merged [S1].
- TTL rules can delete rows, move parts `TO DISK/VOLUME`, or `GROUP BY`-aggregate expired
  rows [S1].
- The OTel schema uses `ttl_only_drop_parts = 1` and daily partitions, so expiry is
  whole-part drops [S14].

#### Async inserts

- Server-side buffering per insert shape [S6].
- Flush triggers: 100 MiB, an adaptive 50-200 ms timeout (1000 ms Cloud), or 450
  queries [S6].
- `wait_for_async_insert=1` (default) acks after flush. `=0` is "fire-and-forget" with no
  persistence guarantee [S6].
- Since 26.2, async inserts are deduplicated per user query [S6].

#### Durability semantics

- `fsync_after_insert` defaults to 0 ("Do fsync for every inserted part, so the data is
  durable when the INSERT query is acknowledged") [S7]. => A default ack is *not* power-loss
  durable **[I]**.
- ReplicatedMergeTree replication is asynchronous multi-master. By default an INSERT waits
  for one replica: "if ... the server with this replica ceases to exist, the stored data will
  be lost". `insert_quorum` raises this [S10].
- Inserted blocks are deduplicated by content for safe retries [S10].
- SharedMergeTree inserts are quorum inserts with metadata replicated to a quorum of
  Keepers [S11].

#### Query execution

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  pp["Partition pruning"] --> pk["Primary-index<br/>granule selection"]
  pk --> skip["Skip-index granule<br/>elimination"]
  skip --> scan["Parallel streaming<br/>of surviving<br/>granules"]
```

The pipeline above is from [S1][S2][S3]. Alternate access paths [S13]:

- projections (additional sort orders, at insert and storage cost);
- materialized views into differently-ordered tables.

#### OTel exporter schema & trace-ID lookup

`otel_logs` [S14]:

- `PARTITION BY toDate(Timestamp)`.
- `ORDER BY (toStartOfFiveMinutes(Timestamp), ServiceName, Timestamp)`.
- Attributes as `Map(LowCardinality(String), String)`; `__otel_materialized_k8s.*` columns.
- Either `text` indexes (when supported) or `bloom_filter`/`tokenbf_v1` indexes on TraceId,
  map keys/values, and `lower(Body)`.

`otel_traces` [S14]:

- `ORDER BY (ServiceName, SpanName, toDateTime(Timestamp))`.
- `bloom_filter(0.001)` on TraceId; `minmax` on Duration.

Because TraceId is not a key prefix, a lookup would scan widely. The exporter therefore
creates a side table and a materialized view [S13][S14]:

- `otel_traces_trace_id_ts (TraceId, Start, End) ORDER BY (TraceId, Start)`;
- populated by a materialized view `min(Timestamp), max(Timestamp) GROUP BY TraceId`.

Grafana first resolves `[trace_start, trace_end]` from it, then queries
`otel_traces WHERE TraceId = ? AND Timestamp BETWEEN ...` [S13][S14]:

```mermaid
sequenceDiagram
  participant G as Grafana
  participant L as otel_traces_trace_id_ts
  participant T as otel_traces
  G->>L: look up TraceId
  L-->>G: trace_start, trace_end
  G->>T: WHERE TraceId = ? AND Timestamp BETWEEN start and end
  T-->>G: spans
```

#### Tiering / object storage

- **OSS:** `s3` disks with a local `cache` disk. Tables on S3 are converted to
  "S3BackedMergeTree" internally [S12].
  - Docs warn **not** to configure bucket lifecycle policies ("could lead to broken
    tables") and recommend Cloud for compute/storage separation [S12].
- **Cloud:** SharedMergeTree - leaderless async replication via shared storage + Keeper,
  "hundreds of replicas" without shards [S11].
- SharedMergeTree source is not present in the OSS `src/Storages/MergeTree` directory
  listing (checked 2026-11-14) **[I: Cloud-proprietary]**.

#### Multi-tenancy

No tenant concept in the docs consulted. Deployments typically rely on
databases/RBAC/quotas/row policies **[U]**.

#### Operational pain points / incidents

- "Too many parts" from small or high-partition-cardinality inserts [S8][S9].
- Ordering-key mismatch with access pattern (TraceId) requiring MVs/projections [S13].
- Non-fsynced acks by default [S7]; single-replica ack by default [S10].
- Object-store semantics: open issue reporting that GCS's S3-compatible endpoint silently
  ignores `If-None-Match`, degrading commit CAS to last-writer-wins [S18].
- Independent user report [S17] (**independent**, production report, not a benchmark):
  - Cloudflare moved error-log analytics from Elasticsearch to ClickHouse.
  - Handles 35-45 M HTTP req/s with 500 K-800 K failures/s logged.
  - Kept LZ4 and used DoubleDelta/Gorilla/LowCardinality and bloom skip indexes.

#### Vendor-reported scale

- LogHouse (ClickHouse's internal logging): 431 PiB uncompressed, 1.59 quadrillion rows,
  27 PiB on disk (~16x) [S15].
- Earlier: 20x event volume with <10% of previous CPU after replacing OTel parsing with a
  custom pipeline [S16].

#### License

Apache-2.0 [S89].

#### Lessons for our design

1. Sparse index over sorted granules (marks) is the right default for time-ordered
   telemetry: tiny, memory-resident, range-friendly. Adopt **adaptive granules (rows *and*
   bytes bound)**.
2. Ship skip-index *kinds* as a pluggable trait (minmax, set, bloom, inverted text).
   ClickHouse's own trajectory (bloom-token -> real inverted index) says to design for an
   inverted index from day one, with tokenizers as a first-class concept.
3. Make durability an explicit per-write knob with a documented default. Don't silently ack
   un-fsynced data (contrast with `fsync_after_insert=0`).
4. Provide server-side batching (async-insert analogue) *with* "wait for flush" semantics by
   default, plus `delay`/`throw` backpressure thresholds tied to part counts.
5. TTL as whole-part drops (`ttl_only_drop_parts`) aligned with time partitions is cheap;
   row-level TTL rewrites are not.
6. Trace-ID lookup: build the `trace_id -> (min,max)` side index natively instead of asking
   users for an MV.

---

### 3.2 Grafana Loki

#### Architecture overview

- Microservices compiled into one binary (`-target`) [S20].
- Deployable as single binary, simple-scalable, or microservices [S20].
- Everything - chunks and index - lives in one object store via the "index
  shipper" [S20].

Classic write path [S20][S25]:

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  cl["Client push"] --> dist["Distributor"]
  dist -->|"hash stream via ring"| ing["Ingesters (RF 3<br/>default)"]
  ing -->|"quorum reached"| ack["2xx to client"]
  ing --> wal["Local WAL"]
  ing --> chunk["In-memory per-stream<br/>chunks"]
  chunk -->|"flush chunks + TSDB index"| obj["Object store"]
```

#### Label-only index

- Loki indexes only stream labels; log lines are not indexed [S20][S21].
- The recommended index is **TSDB** (since v2.8), "heavily inspired by the Prometheus TSDB"
  and stored in object storage. BoltDB-shipper is deprecated [S20][S21].
- TSDB also stores chunk size and line counts. This enables dynamic query sharding targeting
  300-600 MB per shard (`tsdb_max_bytes_per_shard`, default 600 MB) [S21].
- The documented example uses 24 h index periods [S21].

#### Chunks

A chunk holds a stream's lines over a time range. Layout [S20]:

1. header (magic, version, encoding);
2. structured-metadata symbol table;
3. compressed blocks, each with CRC;
4. block index (`#entries, mint, maxt, offset, len`).

| Setting | Value [S25] |
|---|---|
| `chunk_block_size` (block cut) | 256 KiB uncompressed |
| Chunk target size | 1.5 MB compressed |
| Flush | after 30 min idle or 2 h max age |
| `chunk_encoding` | default `gzip` |

#### Structured metadata and blooms

- Structured metadata stores high-cardinality per-line key/values without indexing them
  (`allow_structured_metadata=true` default) [S24][S25].
- Bloom-filter query acceleration over structured metadata [S23]:
  - is **experimental**;
  - is not supported in single-binary;
  - is "intended for users who are ingesting more than 75TB of logs a month";
  - requires bloom planner (single instance), builders, and gateways.

#### Write path & durability (classic)

1. Distributor hashes each stream to ingesters via the ring (common ring
   `replication_factor` default 3 [S25]).
2. It waits for a quorum, then returns 2xx [S20].

The ingester WAL "guarantee[s] persistence of acknowledged data in the event of a process
crash". It deliberately trades durability for availability [S22]:

| Condition | Behaviour |
|---|---|
| Corrupted WAL | Start anyway with partial recovery |
| Disk >=90% | Reject writes |
| Disk completely full | "Loki will not fail the incoming write, but neither will it log the entry to the WAL" |

Whether WAL appends are fsynced per write is not stated **[U]**.

#### Query execution

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  fe["Query frontend<br/>(split/shard)"] --> sch["Scheduler"]
  sch --> q["Queriers"]
  q --> ing["Ingesters (recent<br/>in-memory data)"]
  q --> st["Store"]
  q --> mrg["Deduplicate<br/>replicated data +<br/>merge"]
```

Source: [S20].

#### Newer storage engine - "data objects" (verified status as of 2026-11)

**Code and config.**

- Code lives in `pkg/dataobj` on `main` [S26].
- Configuration `-dataobj.enabled` **defaults to false** [S25].
- Several sub-features are flagged "Experimental" in the config reference [S25][S26].

**Format** [S26]:

- `DOBJ` magic.
- Header with protobuf file metadata (dictionary, section types, layout), so "a reader [can]
  resolve every section's layout with one read from offset 0". Readers optimistically read
  the first 16 KB.
- Sections (`logs`, `streams`, `indexpointers`, legacy `pointers`), each with metadata and
  data regions.
- Columns split into pages; zstd per page; plain/delta/bitmap encodings.
- Page-level stats for predicate pushdown.
- Range coalescing and prefetch on read.

**Write path** [S26][S27]:

```mermaid
sequenceDiagram
  participant D as Distributor
  participant K as Kafka
  participant B as dataobj-builder
  participant O as Object store
  D->>K: write records (ack point)
  B->>K: consume partitions
  B->>B: accumulate one object per tenant per 12-hour window
  B->>O: upload data object
  B->>O: build index object, record it in per-tenant ToC
  B->>K: commit offsets (only now)
```

1. Distributors write to Kafka.
2. The `dataobj-builder` consumes partitions and accumulates **one object per tenant per
   12-hour window**.
3. It uploads the object, builds an index object and records it in a per-tenant ToC.
4. Only then does it commit Kafka offsets.

**Rationale stated by the Loki team** [S27]:

- Ingesters on both read and write paths meant heavy queries could slow writes and cause
  500s.
- A typical ~8 MB (uncompressed) chunk contains only ~200-300 KB of timestamps/metadata.
  It could not be read separately because chunks are row-based.
- Hence "fewer larger files" with columnar layout.

**Status:**

- Running in Grafana's internal ops environment and "a few production cells" [S27].
- A "Query Tee" compares old/new engines [S27].
- Single-binary Loki will not require Kafka; distributed Loki will [S27].
- Loki 3.7 release notes include "Write to dataobj partitions based on segmentation
  key" [S28].
- **There is no Loki 4.x release as of 2026-11-14** (latest v3.7.10) [S91].

**Vendor-reported** [S27]:

- New indexing reduced a UUID needle search from 3.5 TB estimated scan (client timeout) to
  8 GB scanned, "in a few seconds", in a dev environment.
- ~30% infrastructure cost reduction in large deployments from the Kafka write path.

#### Multi-tenancy

`X-Scope-OrgID`; data partitioned by tenant in memory and storage [S20].

#### Operational pain points

- Cardinality: default 15 labels per series. High-cardinality labels create many streams, a
  huge index, and "thousands of tiny chunks" [S24][S25].
- Read/write interference on ingesters (motivation for Kafka path) [S27].
- WAL availability-over-durability choices [S22]. Open issue where WAL replay backpressure
  failures are misreported as corruption [S30].
- S3-compatibility drift: open issue where non-AWS S3 (e.g., NetApp ONTAP) rejects newer SDK
  checksum trailers [S31].

#### License

AGPL-3.0-only default. `clients/`, `pkg/logproto/`, `pkg/push`, `pkg/ingester/wal`, etc. are
Apache-2.0 [S29].

#### Lessons for our design

1. Label/stream-only indexing is cheap at ingest but collapses on high-cardinality needle
   queries; Loki itself is retrofitting columnar data + new indexes. Do not adopt a
   label-only design.
2. Put file-format metadata at a fixed offset the reader can fetch in **one request** (Loki
   moved it to the header; Parquet keeps it in the footer). For object storage, fewer/larger
   objects with page-level stats and range coalescing beat many small chunks.
3. Separate read and write paths so heavy queries cannot back-pressure ingestion.
4. Avoid "silent non-durability" modes (Loki skips WAL on full disk without failing the
   write): fail or shed load explicitly, and expose metrics.
5. Per-tenant, per-time-window objects plus a per-tenant table of contents is a simple,
   cacheable catalog design.

---

### 3.3 Prometheus TSDB

#### Architecture

Single-node local TSDB; remote write/read for external storage; "not clustered or
replicated" [S32].

#### Head block, WAL, checkpoints

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  app["Append samples"] --> wal["WAL (128 MiB<br/>segments, 32 KiB<br/>pages)"]
  app --> head["In-memory head"]
  head -->|"cut at 120 samples or 2 h chunk range"| full["Full head chunk"]
  full -->|"since v2.19"| mm["chunks_head/<br/>(memory-mapped)"]
  mm -->|"head spans 1.5x range (3 h)"| blk["Oldest 2 h -><br/>persistent block"]
  blk --> ckpt["WAL truncated +<br/>checkpoint written"]
```

- Samples append to the in-memory *head* and to the WAL (`wal/`, 128 MiB segments, 32 KiB
  pages) [S32][S34].
- A head chunk is cut at 120 samples or when it spans the chunk range (2 h) [S35].
- Since v2.19, full head chunks are flushed to `chunks_head/` and memory-mapped, keeping only
  references in memory [S35].
- When the head spans 1.5x the chunk range (3 h), the oldest 2 h are compacted into a
  persistent block. The WAL is truncated and a checkpoint written [S35].
- Prometheus retains >=3 WAL segments [S32].
- An out-of-order write-behind log (`wbl/`) exists for OOO samples [S32][S39].

#### Durability

- `WL.Log()` writes records to the segment file (page cache) [S34].
- `fsync` is invoked [S34]:
  - when rotating to the next segment, asynchronously ("Don't block further writes by
    fsyncing the last segment");
  - on `Close`.
- `Sync()` is documented in source as "meant to be used only on tests" [S34].
- => Acked samples survive a process crash, but up to a segment's worth may be lost on OS
  crash/power loss **[I]**.
- NFS/non-POSIX filesystems are unsupported [S32].

#### Blocks & compaction

| Item | Detail [S32] |
|---|---|
| Block span | 2 h |
| Block contents | `chunks/` (segments <=512 MiB), `index`, `meta.json`, `tombstones` |
| Compaction target | blocks spanning up to 10% of retention or 31 days |
| Disk headroom | source and output both on disk during compaction |
| Recommendation | retention size <=80-85% of disk |

#### Postings index

The index file has these sections, in order; every section is CRC32-checked [S33]:

1. symbol table (deduped strings);
2. series (label refs + chunk refs);
3. postings lists (monotonic series refs per label pair);
4. postings offset table (partially loaded in memory);
5. TOC.

#### Chunk encodings

| Encoding | Notes [S33] |
|---|---|
| `XOR` | First ts varint, then delta, then delta-of-delta varbit; values XOR'd with previous, 1-77 bits |
| `XOR2` | Joint control-prefix encoding, optional start timestamps |
| `histogram`, `floathistogram`, `histogramST`, `floathistogramST` | Histogram chunk encodings |

- Chunks carry a CRC32C [S33].
- Project docs: "an average of only 1-2 bytes per sample" (project-reported) [S32].

#### Native histograms

Stable (optional) since 3.8.0 (2025-11-28); feature flag no-op since 3.9.0; configured via
`scrape_native_histograms` [S36].

#### Out-of-order ingestion

- `out_of_order_time_window` (default 0) accepts samples >= `TSDB.MaxTime - window` [S37].
- OOO native histograms enabled automatically since 3.4 [S36][S37].

Recent releases fixed several OOO **data-loss** bugs:

| Release | Fix | Ref |
|---|---|---|
| 3.14 (#19016) | Potential data loss on restart when OOO enabled and blocks compacted | [S38] |
| 3.16 (#19737) | Loss of OOO samples when a WAL checkpoint dropped series records the WBL still needed | [S39] |
| 3.16 (#19805) | Missing OOO samples / duplicate chunks after replay | [S40] |
| 3.14 | OOO queries blocking compaction for hours | [S36] |

#### Multi-tenancy / object storage

None natively [S32].

#### License

Apache-2.0 [S89].

#### Lessons for our design

1. Gorilla-style XOR/delta-of-delta remains the baseline for float series. XOR2 and newer
   float codecs (ALP/pcodec in ClickHouse [S5]) suggest benchmarking several.
2. Memory-mapping completed head chunks is a cheap way to bound RSS for many active series.
3. A postings index with a symbol table and partially-loaded offset table is a proven layout
   for label -> series resolution. Reuse the idea (not the code) for resource/attribute ->
   series/part postings.
4. **OOO support bolted onto an in-order engine is a long-tail correctness risk** (multiple
   2026 data-loss fixes). Design for out-of-order arrival from day one (LSM-style sorted
   runs), since OTLP batches from many agents are inherently unordered.
5. Be explicit that "WAL" != "fsync per ack"; offer group-commit fsync.

---

### 3.4 VictoriaMetrics (and VictoriaLogs, VictoriaTraces)

#### Architecture

Single-node binary, or a "shared nothing" cluster [S42]:

| Component | Role |
|---|---|
| `vminsert` | Stateless; consistent hashing over metric name + all labels to vmstorage |
| `vmstorage` | Stateful |
| `vmselect` | Stateless query fan-out |

vminsert re-routes when a storage node is unavailable [S42].

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  w["Writes"] --> vmi["vminsert (stateless)"]
  vmi -->|"hash of name + labels"| s1["vmstorage 1"]
  vmi --> s2["vmstorage N"]
  r["Queries"] --> vms["vmselect (stateless)"]
  vms --> s1
  vms --> s2
```

#### Write path & storage

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  buf["In-memory buffer (up<br/>to 1 s)"] --> mem["In-memory parts<br/>(searchable)"]
  mem -->|"every 5 s"| disk["On-disk parts"]
  disk -->|"atomic registration"| pj["parts.json"]
  disk --> merge["Background merges<br/>(all-or-nothing)"]
```

- Data is buffered in memory <=1 s -> in-memory parts (searchable) -> persisted every
  `-inmemoryDataFlushInterval` (default 5 s) [S41][S46].
- Monthly partitions under `data/small/YYYY_MM/` [S41].
- Each part has `metadata.json`, blocks of <=8K samples per series sorted by TSID,
  `timestamps.bin`, `values.bin`, `index.bin`, `metaindex.bin` [S41].
- Parts are atomically registered in `parts.json`, so "storage never contains partially
  created parts"; merges are all-or-nothing [S41].
- No merge happens if combined size exceeds free disk => part count can grow [S41].

#### Durability

- No WAL by design: "the last few seconds of inserted data may be lost on unclean
  shutdown" [S41].
- The docs link a vendor article arguing WAL usage is "broken" in modern TSDBs; that article
  was not reachable for verification.
- Replication [S42]:
  - `-replicationFactor=N` on vminsert, dedup at vmselect;
  - the vendor recommends replicated persistent disks instead;
  - needs >=2N-1 storage nodes to keep RF with N-1 down.

#### Inverted index (IndexDB) on mergeset

- Series are identified by internal TSID. IndexDB maps metric name/label/value ->
  TSIDs [S41].
- Each partition has its own IndexDB, in two variants chosen by query time range [S41]:
  global, and per-day (with date in key).
- Rows are prefixed by type: 7 main prefixes, e.g., tag->metricIDs, date->metricID,
  date+tag->metricIDs [S43].
- Storage is `lib/mergeset`: an LSM-like table of sorted items with in-memory parts, on-disk
  parts, and merges [S45] (LSM characterization **[I]** from package structure).

#### Compression

Values are converted to decimal (mantissa x 10^exp), then marshaled as one of [S44]:

- nearest-delta (gauges);
- delta-of-delta (counters);
- constant;
- delta-const;

then zstd.

#### Tiering/object storage

- None for primary data; snapshots + vmbackup to object stores [S41].
- Enterprise-only: downsampling, retention filters [S41].

#### Multi-tenancy

Cluster tenants `accountID[:projectID]`; single-node has none [S42].

#### VictoriaLogs

- Columnar: each field's values stored in per-block column data; blocks compressed; small
  blocks merged in background [S48].
- Bloom filters to skip blocks lacking a word/phrase [S48].
- Logs of the same stream physically grouped; sparse timestamp index [S48].
- Described as "inspired by ClickHouse architecture" [S48].
- On disk: per-day partitions with `indexdb/` (stream catalog) and `datadb/` parts containing
  `values.binN` + `bloom.binN` shard pairs [S49].
- Same 5 s flush durability model [S49].
- Vendor-reported [S47][S48]:
  - "up to 30x less RAM and up to 15x less disk space than ... Elasticsearch and Grafana
    Loki";
  - "up to 1000x faster than Grafana Loki" for full-text;
  - "usually compresses logs by 10x or more".

#### VictoriaTraces (exists, v0.13.0)

- OTLP ingest, Jaeger query APIs, no external storage dependency [S50].
- Per-day partitions; cluster mode via `vtstorage` nodes [S50].
- Early design note: VictoriaLogs lacked a trace-ID index, so lookups scanned broadly;
  mitigated with lookbehind windows [S51].
- Current source writes a dedicated **`trace_id_idx_stream`** [S52]:
  - partitioned by `xxhash(traceID) % 1024`;
  - storing `start_time`/`end_time`;
  - queried first to bound the time range.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  id["Trace ID"] -->|"xxhash % 1024"| idx["trace_id_idx_stream<br/>partition"]
  idx -->|"start_time, end_time"| rng["Bounded time range"]
  rng --> spans["Search span data"]
```

- Vendor-reported:
  - "up to 3.7x less RAM and up to 2.6x less CPU than ... Grafana Tempo" [S50];
  - VictoriaLogs 3.27 GiB vs ClickHouse 5.86 GiB for the same trace data in one
    setup [S51].

#### Operational pain points

- Data-loss window on unclean shutdown [S41].
- IndexDB growth under high churn (FAQ referenced) [S41].
- Corrupted parts must be deleted/restored manually [S41].
- Open issue on crash-looping on ENOSPC [S53].

#### License

Apache-2.0 (VM, VictoriaLogs, VictoriaTraces) [S89]; Enterprise features under commercial
terms [S41].

#### Lessons for our design

1. Atomic part publication via a manifest file (`parts.json`) is simple and crash-safe. Copy
   the pattern (manifest swap with fsync of file + directory).
2. Per-day inverted index partitions bound the cost of high series churn; partition the
   series/attribute index by time.
3. Decimal conversion before delta+zstd is an effective float trick for metrics with limited
   precision - benchmark against XOR/ALP.
4. The "no WAL, lose <=5 s" stance is a valid *mode*, not a valid *default* for a general
   telemetry DB; offer it as an explicit low-durability tier.
5. A storage engine for logs (columns + per-block blooms + stream locality) can host traces
   with one extra structure: a trace-ID->time-range index.

---

### 3.5 Grafana Mimir

#### Architecture

Microservices in one binary. Two supported architectures in 3.x [S54][S56]:

- **ingest storage (preferred)**;
- classic (to be deprecated).

#### Write path & durability

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  dist["Distributor"] -->|"shard series, ack after replicated + persisted"| kafka["Kafka partitions"]
  kafka --> z1["Ingester, zone 1"]
  kafka --> z2["Ingester, zone 2"]
  z1 --> tsdb["Per-tenant TSDB +<br/>WAL"]
  z2 --> tsdb
  tsdb -->|"2 h blocks"| obj["Object storage"]
  obj <--> comp["Compactor"]
  obj --> sg["Store-gateway<br/>(index-headers)"]
```

Ingest storage [S55]:

- Distributors shard series across Kafka partitions, "briefly buffering requests".
- A push succeeds "when Kafka brokers confirm that all records are replicated and
  persisted".
- Each ingester consumes one partition (instance ID must end in `-<n>`).
- Multiple zones consume the same partition for read HA.
- Ingesters append to per-tenant TSDB + WAL, and resume from committed consumer-group
  offsets after restart.
- Strong read consistency via `X-Read-Consistency: strong` (propagates partition offsets).

Classic: stateful ingesters with local WAL and quorum writes; heavy queries can disrupt live
writes [S55][S56].

#### Storage & indexing

- Prometheus TSDB blocks (2 h, ~120 samples/chunk typical) per tenant in object storage (S3,
  GCS, Azure, Swift) [S54].
- Compactor [S57]:
  - vertical compaction (dedup blocks from many ingesters into one per tenant per range),
    then horizontal;
  - **split-and-merge** algorithm to avoid unbounded block/index growth for huge tenants;
  - maintains per-tenant bucket index.
- Store-gateways download **index-headers** (subset of block index) to local disk,
  lazy-load them into memory, and shard and replicate blocks across instances [S58].

#### Multi-tenancy

Tenant header required; auth via external proxy; per-tenant TSDB [S54].

#### Incident

July 2025: a memory-reuse bug in a release-candidate Mimir distributor (not in an OSS
release) caused fragments of one Grafana Cloud Metrics customer's label/series data to appear
in other customers' error messages [S59].

#### License

AGPL-3.0-only [S90].

#### Lessons for our design

1. Decoupling ingest from query via a durable log is now mainstream. Design our ingest so a
   log (local WAL first, Kafka/object store later) is the commit point and query nodes tail
   it.
2. Compaction must dedupe replicas and bound index size per output block (split-and-merge).
3. Keep a small, lazily loaded "index header" per immutable file on local disk for
   object-store-resident data.
4. **Multi-tenant buffer reuse is a security boundary** - pooled buffers must be zeroed or
   tenant-scoped (cf. [S59]).

---

### 3.6 Grafana Tempo (traces)

#### Architecture (3.x)

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  dist["Distributor (shard<br/>by trace ID)"] -->|"ack, RF1"| kafka["Kafka"]
  kafka --> live["Live-stores (recent<br/>data)"]
  kafka --> bb["Block-builders"]
  kafka --> mg["Metrics-generators<br/>(optional)"]
  bb -->|"Parquet blocks"| obj["Object storage"]
  be["Backend<br/>scheduler/workers"] -->|"compaction, retention"| obj
```

- Distributor shards traces by trace ID -> Kafka (ack, RF1) [S60].
- Live-stores serve recent data; block-builders build Parquet blocks to object storage;
  optional metrics-generators [S60].
- Backend scheduler/workers do compaction and retention [S60].
- Monolithic mode has no Kafka [S60].
- Tempo 3.0 (2026-05-28) "replaces legacy ingesters", GA'd TraceQL metrics, and requires
  config migration [S64].

#### Block format

Block = `<tenant>/<block-id>/` containing [S62]:

| File | Purpose |
|---|---|
| `meta.json` | Written last; block invisible until it exists (atomic flush) |
| `data.parquet` | Trace data |
| bloom filters | Trace-ID membership |
| index | Maps trace IDs to row groups |

Schema [S61][S62]:

- Heavily nested OTLP (resource -> scope -> spans), **one row per trace, rows sorted by
  trace ID**.
- Intrinsic fields and a few well-known attributes as columns; other attributes in a generic
  `Attrs` key/value column.
- Configurable **dedicated columns** promote hot attributes.
- vParquet5 default since 3.1; vParquet4 supported [S62].
- Nested (vs span-flattened) schema chosen because flattening duplicates resource attributes
  per span, making blocks larger and resource-level search slower [S61]. The docs point to
  the original 2022 Parquet design proposal for details [S65].

#### Compression

| Technique | Applied to [S61] |
|---|---|
| Snappy | All columns |
| Dictionary encoding | Strings (also used to skip pages) |
| Delta | Timestamps/durations |
| RLE | Mostly-zero columns |

#### Trace-by-ID lookup

- Parquet's native bloom filters are **not** used [S61][S63].
- Tempo maintains its own sharded blooms (default FP 0.01, <=100 KiB per shard) and an index
  of trace ID -> row group [S61][S63].
- Row groups target ~250 MB [S61][S63].
- Lookup = per-block bloom test -> index -> read one row group **[I: composed from
  S62/S63]**:

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  id["Trace ID"] --> bloom["Per-block sharded<br/>bloom test"]
  bloom -->|"maybe present"| idx["Trace ID -><br/>row-group index"]
  idx --> rg["Read one row group"]
```

#### TraceQL

Query language over spans/attributes; TraceQL metrics GA in 3.0 [S60][S64].

#### Pain points

- Generic attribute column is slow to search => dedicated columns [S62].
- A vParquet5 bug silently dropped values when duplicate attribute keys mapped to a dedicated
  column [S66].
- Distributor OOM risk when downstream cannot accept writes [S67].

#### License

AGPL-3.0-only; `pkg/tempopb` Apache-2.0 [S92].

#### Lessons for our design

1. For trace-ID lookup at object-storage scale, sort by trace ID within immutable files +
   per-file sharded bloom + small index -> row group. Combine with a global
   trace-ID->time-range index (Section 4.1) to avoid probing every block.
2. Nested resource->scope->span storage avoids duplicating resource attributes. Equivalent in
   a flat columnar engine: dictionary/run-length encode resource columns and sort by resource
   first.
3. Generic `Map` attribute columns are a performance cliff. Support automatic or configured
   promotion of hot attributes to real columns, and test that promotion is lossless
   (cf. [S66]).
4. Write the visibility marker (`meta.json`/manifest) last.

---

### 3.7 GreptimeDB

#### Architecture

| Component | Role [S76] |
|---|---|
| Metasrv | Catalog, region routes |
| Frontend | Protocols, planning, routing |
| Datanode | Regions, WAL, compaction, persistence |
| Flownode (optional) | Continuous materialization |

- Standalone mode runs all in one process [S76].
- The query engine is Apache DataFusion. Cargo pins `datafusion = "=55.1.0"` and
  `[patch.crates-io]` redirects it to a GreptimeTeam fork [S77].

#### Mito engine

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  wal["WAL"] --> mt["Memtables (routed by<br/>time index)"]
  mt --> imm["Immutable memtables"]
  imm -->|"flush"| sst["Parquet SSTs"]
  sst --> man["Manifest (SST<br/>metadata)"]
  sst -->|"TWCS + TTL"| comp["Compaction"]
```

- LSM: WAL -> memtables (routed by time index) -> immutable memtables -> Parquet SSTs [S68].
- The manifest holds SST metadata; default compaction is **TWCS** (time-window) with
  TTL [S68].
- Data model: tags (primary key) + one time index + fields [S68].
- Rows in an SST are sorted by (primary key, time index); append-only tables are sorted by
  time alone [S68].
- **Region** = isolated storage unit; a table has one or more regions [S68].

#### Write path & durability

```mermaid
sequenceDiagram
  participant W as Region worker
  participant L as WAL LogStore
  participant M as Memtable
  participant S as SST and manifest
  W->>W: assign sequence numbers
  W->>L: append (on failure, memtable not touched)
  W->>M: write rows
  W->>W: publish committed sequence
  M->>S: flush SSTs + manifest edit with flushed_entry_id
  S-->>L: entries up to flushed_entry_id become obsolete
```

- Region worker assigns sequence numbers -> WAL append (on failure, memtable not touched) ->
  memtable -> publish committed sequence [S69].
- Flush writes SSTs and a manifest edit with `flushed_entry_id`. WAL entries <= that id
  become obsolete [S69].
- Recovery replays from `flushed_entry_id + 1` [S69].

WAL providers [S69][S72][S73][S74]:

| Provider | Notes |
|---|---|
| Local raft-engine (default) | `sync_write=false`, `sync_period=5s` (note 1) |
| Remote Kafka | Enables region failover/migration without local replay |
| Object store (experimental) | Standalone only; `durable` ack mode acks after object PUT (note 2) |
| Noop | For emergencies |

1. Async writes "can lose recently acknowledged entries if the host fails".
2. Requires conditional create; refuses to start on stores that ignore `If-None-Match`.

#### Indexes

- Parquet row-group statistics for pruning [S70].
- Puffin side files per SST [S70][S75]:

| Index | Details |
|---|---|
| Inverted | Per column: null bitmap, posting bitmaps, **FST** term->bitmap; 1024-row segments by default |
| Skipping | Bloom; default granularity 10240, FPR 0.01 |
| Full-text | `bloom` default backend; `tantivy` optional for `matches()` |

#### Metric engine

- Many small logical (per-metric) tables are mapped onto a shared physical wide table via
  Mito [S71].
- Each physical region group has a data region and a metadata region recording
  logical-table/column mappings [S71].

#### Object storage

Local FS or object stores via OpenDAL. Distributed mode can share object storage and cache
remotely stored data on local disks [S70][S76].

#### Pain points

- Compaction silently lost rows on a table format due to misaligned Parquet statistics
  (fixed) [S78].
- Region-migration rollback edge case making a candidate writable (open) [S79].
- Kafka is an external dependency [S72].

#### License

Apache-2.0 [S89].

#### Lessons for our design

1. The `LogStore` abstraction (local / Kafka / object store / noop) behind one WAL contract
   is the cleanest pluggable-durability design surveyed; adopt it.
2. Manifest-as-recovery-boundary (`flushed_entry_id`) is the right invariant; WAL truncation
   only after the manifest edit is durable.
3. Index side files in a generic container (Iceberg **Puffin**) decouple index evolution
   from the data format.
4. FST + roaring-style bitmaps over fixed row segments give regex-capable term lookup with
   tunable precision.
5. **Statistics are load-bearing for correctness** once used for pruning/compaction
   ([S78]); property-test that pruning never drops matching rows.
6. The metric-engine "logical tables on a physical wide table" is a good answer to
   Prometheus-style "one table per metric name" explosion.

---

### 3.8 OpenObserve

#### Architecture

- Components: Router, Ingester, Compactor, Querier, Scheduler [S80].
- Single-node: SQLite + local disk or object storage [S80].
- HA: Kubernetes, object storage, PostgreSQL metadata incl. **file list** index, NATS
  coordination [S80].
- Query engine: DataFusion 55.1 with Arrow/Parquet 59.3, tantivy 0.27, and a Vortex
  fork [S83].

#### Write path

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  rt["Router"] --> parse["Parse + optional<br/>ingest functions"]
  parse --> norm["Timestamp<br/>normalization"]
  norm --> schema["Schema evolution<br/>(lock)"]
  schema --> alerts["Real-time alerts"]
  alerts --> wal["WAL (hourly buckets)"]
  alerts --> mt["Arrow memtable (per<br/>org/stream_type)"]
  mt -->|"rotate at 512 MB"| imm["Immutable memtable"]
  imm -->|"every 2 s"| pq["Local Parquet"]
  pq -->|"merge + upload"| obj["Object storage"]
  obj --> comp["Compactor merges"]
```

Steps [S80]:

1. Parse.
2. Optional ingest functions.
3. Timestamp normalization.
4. Schema evolution (lock).
5. Real-time alerts.
6. Write **WAL** (hourly buckets) + Arrow memtable (one per org/stream_type).
7. Rotate at 512 MB -> immutable.
8. Every 2 s, dump to local Parquet.
9. Every 2 s, merge small files and upload to object storage when a partition >=512 MB or a
   file is >=600 s old (<=2 GB files).

#### Durability

- WAL fsync disabled by default (`ZO_WAL_FSYNC_DISABLED=true`) [S82].
- The project explicitly accepts a single in-flight copy, citing EBS/S3 durability figures
  and cross-AZ transfer cost, and states "no ongoing data replication to manage" [S80].
- => An ingester disk loss can lose up to ~10 min of unuploaded data **[I]**.

#### Format & indexing

- Parquet by default; `FileFormat::Vortex` supported in source [S82].
- Default time partitioning `org/stream/year/month/day/hour` [S81].
- Optional KeyValue or Hash (8-128 buckets) partition keys, immutable once set [S81].

| Index type | Details [S81][S82][S84] |
|---|---|
| Full-text inverted | tantivy (`.ttv`, puffin metadata) |
| Bloom filters | Default fields `trace_id`, `session_id` when default index fields are enabled; FPP 0.01 |
| Secondary | |
| Trace time index | Hourly (`trace_id`, `min_ts`, `max_ts`) for traces |

#### Query execution

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  lead["Receiving querier =<br/>leader"] --> fl["Resolve file list by<br/>time range"]
  fl --> part["Partition files<br/>across queriers"]
  part -->|"gRPC fan-out"| qs["Queriers"]
  qs --> mrg["Merge results"]
```

- Flow above per [S80]; on-disk Parquet cache by default [S80].
- Federated search across clusters is Enterprise-only [S80].

#### Pain points

- WAL->storage move race causing missed or double-counted PromQL samples (fixed) [S85].
- Data loss for long stream keys on PostgreSQL (fixed) [S86].
- Partition keys "negative optimization" warning [S81].

#### Vendor-reported

- ~31 MB/s (~2.6 TB/day) single-node ingest on Apple M2 [S80][S81].
- "~140x lower storage cost" and "5-10x" ingest efficiency vs Elasticsearch [S80][S81].

#### License

AGPL-3.0 (GitHub SPDX `AGPL-3.0`; source headers grant "version 3 ... or any later
version") [S89][S84]; Enterprise edition exists [S80].

#### Lessons for our design

1. A Rust stack of Arrow memtable -> Parquet -> object storage + DataFusion is proven viable
   end-to-end. Our differentiation must come from durability, indexing, and compaction
   quality, not the stack.
2. The "file list" catalog in an external RDBMS is an operational dependency; prefer a
   self-hosted, object-store-resident manifest/catalog.
3. Hand-off between WAL/memtable and immutable files needs a single, atomic visibility
   protocol (cf. [S85]).
4. Hourly trace time index is another instance of the convergent trace-ID pattern
   (Section 4.1).
5. Keep alternative columnar formats (Vortex) behind a format trait; don't hard-wire Parquet.

---

### 3.9 Jaeger and Tempo: trace-storage tradeoffs (brief)

- Jaeger v2 ships no storage engine of its own [S87]:
  - primary backends: Cassandra, Elasticsearch, OpenSearch;
  - ClickHouse is **experimental**;
  - plus Badger, memory, Kafka, and a gRPC Remote Storage API v2.
- Jaeger recommends OpenSearch over Cassandra [S88]:
  - Cassandra is efficient for trace-ID retrieval, but search is implemented client-side on
    K/V storage, "limited and may produce inconsistent results";
  - Cassandra writes were faster and TTL is native, while OpenSearch needs index rotation.
- Tempo instead owns its storage: object-storage Parquet + Kafka; cheap retention, TraceQL
  search via columns, ID lookup via bloom + index [S60][S62].

**Tradeoff [I]:**

| Storage style | Examples | Optimizes | Cost |
|---|---|---|---|
| K/V store | Cassandra | ID lookup, write rate | Not search |
| Search engine | OpenSearch | Search | High index cost |
| Columnar object storage | Tempo, ClickHouse, VictoriaTraces | Cheap storage + analytical search | Needs explicit trace-ID->location/time index |

---

## 4. Cross-cutting patterns

### 4.1 Trace-ID lookup techniques

| System | Technique | Source |
|---|---|---|
| ClickHouse (OTel exporter) | Side table `TraceId -> (min Start, max End)` ORDER BY TraceId via MV (note 1) | [S13][S14] |
| VictoriaTraces | `trace_id_idx_stream`, 1024 hash partitions, stores start/end (note 2) | [S52] |
| OpenObserve | Hourly trace time index `{trace_id, min_ts, max_ts}`; bloom on `trace_id` by default | [S82][S84] |
| Tempo | Rows sorted by trace ID per block; sharded blooms (FP 1%) + trace-ID -> row-group index | [S62][S63] |
| Loki | Blooms over structured metadata (experimental, >75 TB/mo); new index in progress | [S23][S27] |
| Jaeger + Cassandra | Primary-key lookup by trace ID | [S88] |

1. Then a bounded scan of the main table + `bloom_filter(0.001)` on TraceId.
2. Query the index first, then a bounded search.

**Implication:** a trace-ID index with time bounds is a must-have structure. The remaining
design choice is *global* (sorted side table / LSM) vs *per-file* (bloom + sorted rows), and
the answer from the field is "both":

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  q["Trace-ID query"] --> g["Global: sorted side<br/>table / LSM<br/>trace_id -> time<br/>bounds"]
  g -->|"bounded time range"| f["Per-file: bloom +<br/>rows sorted by trace<br/>ID"]
  f --> r["Matching spans"]
```

### 4.2 Durability spectrum (default ack)

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  m["Memory only"] --> lf["Local file, not<br/>fsynced per ack"]
  lf --> rq["Replicated<br/>in-memory/WAL quorum"]
  rq --> ls["Durable log service"]
  ls --> os["Object store PUT<br/>before ack"]
```

| Weakest -> strongest | Systems |
|---|---|
| Memory only (seconds of loss on crash) | VictoriaMetrics/Logs/Traces (5 s) [S41][S49] |
| | ClickHouse `wait_for_async_insert=0` [S6] |
| Local file, not fsynced per ack | ClickHouse default [S7] |
| | Prometheus WAL [S34] |
| | GreptimeDB raft-engine default [S73] |
| | OpenObserve WAL default [S82] |
| | Loki ingester WAL (fsync **[U]**) [S22] |
| Replicated in-memory/WAL quorum | Loki classic, Mimir classic [S20][S56] |
| | ClickHouse `insert_quorum` [S10] |
| Durable log service | Mimir 3.x, Tempo 3.x microservices, Loki new arch -> Kafka [S55][S60][S27] |
| | GreptimeDB Kafka WAL [S72] |
| Object store PUT before ack | GreptimeDB object-store WAL (experimental, standalone) [S74] |

### 4.3 Index taxonomy observed

| Index kind | Seen in |
|---|---|
| **Sort-key sparse index** | Everyone: ClickHouse marks; VictoriaLogs sparse timestamp index; Parquet row-group stats |
| **Inverted postings for labels/series** | Prometheus/Mimir/Loki TSDB; VictoriaMetrics IndexDB; GreptimeDB FST+bitmap |
| **Per-block probabilistic skipping** | ClickHouse bloom skip indexes; VictoriaLogs per-column blooms; Tempo trace-ID blooms; GreptimeDB/OpenObserve bloom |
| **Full-text inverted** | ClickHouse `text`; GreptimeDB tantivy; OpenObserve tantivy |
| **Secondary access-path tables** | ClickHouse MV/projections; trace-ID side tables |

### 4.4 Recurrent failure modes

1. Part/file count explosion -> merge debt -> backpressure or rejection (ClickHouse, VM, Loki,
   OpenObserve) [S8][S41][S24][S81].
2. Cardinality explosions in label indexes (Loki, Prometheus, VM IndexDB) [S24][S41].
3. Hand-off races between mutable and immutable tiers (OpenObserve [S85]; Prometheus OOO/WBL
   vs checkpoint [S39]).
4. Stats/metadata bugs that silently drop rows (GreptimeDB [S78]; Tempo dedicated
   columns [S66]).
5. Object-store API dialect differences (conditional writes [S18][S74]; checksum
   trailers [S31]; lifecycle policies [S12]).
6. Multi-tenant isolation bugs in pooled memory (Mimir [S59]).

---

## 5. Benchmark & efficiency claims register

| Claim | System | Type | Source |
|---|---|---|---|
| 431 PiB uncompressed -> 27 PiB on disk (~16x), 1.59 quadrillion rows | ClickHouse (LogHouse) | Vendor-reported (internal production) | [S15] |
| 20x event volume with <10% prior CPU | ClickHouse (LogHouse) | Vendor-reported | [S16] |
| 35-45 M HTTP req/s; 500 K-800 K error logs/s into ClickHouse | ClickHouse at Cloudflare | **Independent** user report (not a benchmark) | [S17] |
| UUID search: 3.5 TB estimated -> 8 GB scanned, few seconds (dev env.) | Loki new index | Vendor-reported | [S27] |
| ~30% infra cost reduction from Kafka write path | Loki | Vendor-reported | [S27] |
| 1-2 bytes/sample | Prometheus | Project-reported | [S32] |
| Up to 7x less storage vs Prometheus/Thanos/Cortex; up to 70x vs TimescaleDB | VictoriaMetrics | Vendor-reported | [S41] |
| Up to 30x less RAM, 15x less disk vs Elasticsearch/Loki; up to 1000x faster full-text vs Loki; >=10x compression typical | VictoriaLogs | Vendor-reported | [S47][S48] |
| 3.7x less RAM, 2.6x less CPU vs Tempo | VictoriaTraces | Vendor-reported | [S50] |
| 3.27 GiB (VictoriaLogs) vs 5.86 GiB (ClickHouse) for same trace data | VictoriaLogs/ClickHouse | Vendor-reported (single setup) | [S51] |
| ~31 MB/s single-node ingest (Apple M2); ~140x lower storage cost vs Elasticsearch | OpenObserve | Vendor-reported | [S80][S81] |

---

## 6. Synthesis - implications for our Rust-native OTel database

### 6.1 Positions we recommend taking into Phase 1 ADRs

1. **Durability contract first.**
   - Define ack levels explicitly (e.g., `buffered`, `local_fsync` with group commit,
     `replicated`, `log_service`, `object_store`) per tenant/write.
   - Default to **group-committed local fsync** with a bounded latency budget.
   - Rationale: every surveyed system's default ack is weaker than users assume
     (Section 4.2); our differentiator can be an honest, measured guarantee.
   - Borrow GreptimeDB's `LogStore` abstraction and manifest-boundary recovery
     invariant [S69].
2. **LSM of immutable, sorted, columnar parts** with:
   - adaptive granules (rows + bytes);
   - per-granule marks/sparse primary index;
   - per-part manifest swap for atomic publication (VM `parts.json`, Tempo `meta.json`
     written last) [S1][S41][S62].

   Out-of-order arrival is a first-class case (no separate OOO path), given Prometheus' 2026
   OOO data-loss fixes [S38][S39][S40].
3. **Sort key per signal** **[I]** (derived from the OTel exporter schemas [S14] and
   Mimir/Prometheus [S33][S54]):

   | Signal | Sort key | Extra structure |
   |---|---|---|
   | Logs | `(tenant, service/resource, time)` | |
   | Spans | `(tenant, service, time)` | *plus* a trace-ID index |
   | Metrics | `(tenant, series-id, time)` | postings index for series resolution |
4. **Native trace-ID index** = global sorted `trace_id -> (min_ts, max_ts, part refs)` +
   per-part bloom/sorted-by-trace-ID row groups (Section 4.1).
5. **Pluggable secondary indexes** behind one trait [S3][S4][S70]:
   - minmax, set, bloom (incl. map keys/values), and a real **inverted text index**
     (tokenizers as config);
   - store index payloads in side files in a container like Puffin, so index kinds can
     evolve independently.
6. **File format decision (ADR needed).** Options:

   | Option | Format | Seen in |
   |---|---|---|
   | (a) | Parquet + side indexes | Tempo/Greptime/OpenObserve |
   | (b) | Custom container with header metadata and page-level stats | Loki `DOBJ`, ClickHouse parts |
   | (c) | Vortex-like newer format | OpenObserve experimenting |

   Requirements from the survey:
   - one-request metadata fetch;
   - page-granular stats;
   - independent column reads;
   - cheap append-only build.

   Arrow in memory regardless.
7. **Object storage tier** with immutable parts, local cache, and a self-hosted
   manifest/catalog (no external RDBMS).
   - Probe conditional-write semantics at startup like GreptimeDB [S74].
   - Do not depend on bucket lifecycle policies [S12].
   - Test against non-AWS S3 dialects [S18][S31].
8. **Backpressure on merge debt:**
   - delay/throw thresholds on part counts per partition (ClickHouse defaults
     1000/3000 [S8]);
   - server-side batching with "wait for durable" ack [S6].
9. **Separate read and write paths** (single binary first, but no shared mutable structures
   that let queries stall ingest). This is the explicit motivation for Mimir/Tempo/Loki's
   re-architectures [S55][S60][S27].
10. **Metrics compression:** benchmark XOR/XOR2 [S33], decimal+delta+zstd [S44], and
    ALP/pcodec [S5]; do not pick from vendor claims.
11. **Multi-tenancy as a storage dimension** (tenant in sort key, path, and cache keys) plus
    zero-on-reuse buffer pools [S59].
12. **Licensing** [S89][S29][S90][S92]:
    - reuse code only from Apache-2.0 projects (ClickHouse, Prometheus, VictoriaMetrics
      family, GreptimeDB, Jaeger);
    - AGPL projects (Loki, Mimir, Tempo, OpenObserve) are design references only.

### 6.2 Where the field is still moving (watch list)

- Loki `dataobj` + Kafka architecture (OSS default still off) [S25][S27].
- ClickHouse text index (GA 26.2) adoption in OTel schemas [S4][S14].
- Prometheus XOR2 / start-timestamp encodings [S33].
- Object-store WAL designs (GreptimeDB experimental) [S74].
- Vortex as a Parquet alternative (OpenObserve) [S82][S83].

### 6.3 Open questions for Phase 1

1. Global trace-ID index: separate LSM vs. side-part within each time partition? Cost per
   span?
2. Inverted text index granularity: per granule (ClickHouse) vs per row segment (GreptimeDB
   1024 rows) vs per part?
3. Is Kafka (or a Kafka-compatible log) in scope for v1, or local WAL + object-store WAL
   only?
4. Attribute storage: `Map` columns + promotion (ClickHouse/Tempo) vs dynamic per-key
   columns (Loki `DOBJ` "one column per key") [S26][S62]?

### 6.4 Benchmarks we must run ourselves

- Ingest throughput/CPU and bytes-per-span/log/sample on identical OTLP corpora vs
  ClickHouse (OTel schema [S14]), VictoriaLogs/Traces, GreptimeDB, Tempo.
- Trace-ID lookup latency vs retention size and part count.
- Needle-in-haystack attribute search with bloom vs inverted index.
- Crash-consistency tests (kill -9, power-cut emulation via dm-flakey/LazyFS **[U: tool
  availability]**) for each ack level.

---

## 7. Unverified items / known gaps (must resolve before relying on them)

- Loki ingester WAL fsync behaviour per append **[U]**.
- Tempo monolithic-mode ack semantics **[U]**.
- ClickHouse multi-tenancy primitives (RBAC/quotas/row policies) - not re-verified
  here **[U]**.
- VictoriaLogs/VictoriaTraces tenancy model and exact compression codec **[U]**.
- GreptimeDB tenancy model and Parquet codec defaults **[U]**.
- OpenObserve Parquet/Vortex codec defaults **[U]**.
- The VictoriaMetrics article on WAL ("WAL usage looks broken...") was blocked (HTTP 403) and
  not read.
- GrafanaCON talk date for [S27] not confirmed.
- SharedMergeTree being proprietary is inferred from its absence in the OSS source
  tree **[I]**.
