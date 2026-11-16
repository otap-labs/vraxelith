# Literature Review: Storage, Indexing and Compression for a Rust-native OpenTelemetry Database

Status: Phase 0 (research). Compiled 2026-11-13/14. The bibliography is in
[`references.md`](./references.md); citations below use `[Pn]` labels from that file.

## TL;DR

- About 45 papers on ingest, indexing, compression and tiering, reviewed for an OTel
  database. Every number is author-reported; none has been independently reproduced.
- **Write path:** keep per-record work to append plus counter updates (Loom [P1]). Build
  expensive indexes off the ingest path [P2, P26, P28].
- **Indexing:** sparse, layered and immutable, born with each segment: time index -> chunk
  summaries -> filters/postings -> data (Section 4.2).
- **Compression:** cascaded, per-column lightweight encodings: delta-of-delta, ALP, FSST,
  dictionary, and templates for log bodies (Section 4.3).
- **Cold tier:** about 8-16 MiB scan requests, <=1 MB index blocks, hedged GETs [P2, P38].
- **Durability is a knob:** Loom has none; we need a WAL with group commit and must
  measure its cost (Section 5, item 1).

## Contents

- [How to read this document](#how-to-read-this-document)
- [1. Summary table](#1-summary-table)
- [2. Primary papers](#2-primary-papers): Loom, LogCloud, Monarch, Gorilla, NEXT,
  LSM-tree [P1-P6]
- [3. Related work by theme](#3-related-work-by-theme)
  - [3.1 LSM tuning and key-value separation](#31-lsm-tuning-and-key-value-separation)
  - [3.2 Indexing](#32-indexing-learned-adaptive-bitmap-sparse)
  - [3.3 Filters](#33-filters)
  - [3.4 Compression](#34-compression)
  - [3.5 Log compression and search](#35-log-compression-and-search)
  - [3.6 Analytical serving](#36-analytical-serving-systems-architecture-precedents)
  - [3.7 Object storage](#37-object-storage)
  - [3.8 Observability research](#38-recent-observability-specific-research-2019-2025)
- [4. Thematic synthesis](#4-thematic-synthesis): write path, indexing, compression,
  query, tiering
- [5. Open questions / unverified claims](#5-open-questions--unverified-claims)

## How to read this document

- **Verification.** Each paper's metadata (title, authors, venue, year) was checked
  against the paper itself or an authoritative index: the publisher page, Crossref, the
  arXiv API, or the USENIX, VLDB or CIDR proceedings. The `Verified` column in the
  bibliography says how much of each paper was actually read. "Unverified" marks claims we
  could not check.
- **Numbers.** Every performance number is **author-reported**, meaning measured by the
  paper's own authors on their own hardware and workloads. **We found no independent
  reproduction of any result quoted here.** The Loom artifact-evaluation repository
  contains the authors' own evaluation logs, which is not the same as a third-party
  reproduction.
- **Our inferences** are labelled "(our inference)" or appear only in the "Lesson for our
  design" paragraphs.
- **Target architecture.** The lessons assume the design under consideration, shown below.
  The database is single-node first and must handle logs, traces and metrics.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  otlp["OTLP ingest"] --> wal["WAL"]
  wal --> hot["Hot tier<br/>mutable, in memory"]
  hot --> seg["Immutable compressed<br/>segments on local<br/>disk"]
  seg --> cold["Object-storage<br/>cold tier"]
```

---

## 1. Summary table

The table is split in two to keep cells short: first what each paper is, then what it
contributes to our design.

### 1.1 Papers at a glance

| # | Paper | Venue / year | Theme | Verified |
|---|---|---|---|---|
| P1 | Loom | SOSP 2025 | Ingest + sparse index | yes |
| P2 | LogCloud | PVLDB 18(8) 2025 | Log search on object storage | yes (results partial) |
| P3 | Monarch | PVLDB 13(12) 2020 | Planet-scale in-memory TSDB | yes |
| P4 | Gorilla | PVLDB 8(12) 2015 | In-memory TSDB, compression | yes |
| P5 | NEXT | SIGMOD 2025 (PACMMOD 3(3)) | Secondary indexing in LSMs | partial |
| P6 | LSM-tree | Acta Inf. 33(4) 1996 | Write-optimized storage | partial |
| P7/P8 | Monkey / Dostoevsky | SIGMOD 2017 / 2018 | LSM tuning | yes / partial |
| P9 | WiscKey | FAST 2016 | Key-value separation | yes |
| P10 | Learned indexes | SIGMOD 2018 | Indexing | yes (abstract) |
| P11-13 | Roaring | SPE 2016/2018 | Bitmaps | yes/partial |
| P14 | Database cracking | CIDR 2007 | Adaptive indexing | yes (abstract) |
| P15-18 | Bloom / Xor / Binary fuse / Ribbon | 1970-2022 | Filters | yes/partial |
| P21-23 | Chimp / Elf / ALP | PVLDB 2022, PVLDB 2023, SIGMOD 2024 | Float compression | yes |
| P24 | FSST | PVLDB 13 2020 | String compression | yes |
| P25 | BtrBlocks | SIGMOD 2023 | Columnar format | partial |
| P26-30 | CLP / muSlope / LogGrep / Loghub / LogLite | (1) | Log compression and search | yes/partial |
| P31-37 | Procella / Napa / Scuba / Pinot / Druid / Dremel | 2010-2021 | Analytical serving | yes/partial |
| P38 | Cloud object storage analytics | PVLDB 16(11) 2023 | Object storage I/O | yes |
| P39-47 | Mach, FishStore, Lindorm, Mint, Tracezip, TSM-Bench, ClickHouse, Hindsight | 2019-2025 | Recent observability work | partial |

Notes:

1. P26-30 venues: OSDI 2021, OSDI 2024, EuroSys 2023, ISSRE 2023, VLDB 2025.

### 1.2 Core idea and relevance

| # | Core idea (one line) | Relevance to us |
|---|---|---|
| P1 | Append-only hybrid logs + per-chunk histogram summaries + coarse time index (1) | **Very high**: blueprint for the hot tier and ingest path |
| P2 | Chunked, zstd-compressed FM-index + range-reduced suffix array (2) | **High**: cold-tier substring search |
| P3 | Regional zones, lexicographic target sharding, trigram "field hints" index (3) | **High**: metrics data model, pruning index |
| P4 | Delta-of-delta timestamps plus XOR floats: 1.37 bytes/point | **High**: baseline metric codec |
| P5 | Secondary-index blocks per SST plus an in-RAM global index | Medium: per-segment attribute index |
| P6 | Memory component plus multi-component rolling merges | Foundational |
| P7/P8 | Per-level Bloom FPR allocation; lazy leveling | Medium: filter budget, compaction policy |
| P9 | Keys in LSM, values in a log | Medium: large log bodies |
| P10 | Index as a model of the CDF | Low-medium: time/offset maps |
| P11-13 | Hybrid array/bitmap/run containers | **High**: posting lists |
| P14 | Index as a by-product of queries | Medium: lazy per-segment indexes |
| P15-18 | Static-set filters near the space lower bound | **High**: segment pruning for trace ID / attributes |
| P21-23 | XOR variants; decimal-aware vectorized encoding | **High**: metric values |
| P24 | Static symbol table, random access | **High**: attribute strings, log bodies |
| P25 | Cascaded lightweight encodings for data lakes | High: segment format |
| P26-30 | Template/variable decomposition; schema structurization | **High**: log segments |
| P31-37 | Immutable columnar segments, realtime buffers, caching, MVs | High: architecture precedents |
| P38 | 8-16 MiB requests, hedging, AnyBlob | **High**: cold-tier I/O sizing |
| P39-47 | Ingest-first engines, trace compression, benchmarks | Medium |

Notes:

1. No per-record index work on the write path.
2. Read directly from S3; uses LogGrep templates and variables.
3. Also a distribution value type with exemplars.

### 1.3 Papers by theme

The diagram mirrors the section structure of this review.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  root["Papers reviewed"] --> prim["Section 2: primary<br/>papers<br/>P1-P6"]
  root --> lsm["3.1 LSM tuning, KV<br/>separation<br/>P7-P9"]
  root --> idx["3.2 Indexing<br/>P10-P14, P19, P20"]
  root --> filt["3.3 Filters<br/>P15-P18"]
  root --> comp["3.4 Compression<br/>P21-P25"]
  root --> logs["3.5 Log compression<br/>and search<br/>P26-P30"]
  root --> serv["3.6 Analytical<br/>serving<br/>P31-P37"]
  root --> obj["3.7 Object storage<br/>P38"]
  root --> obs["3.8 Observability<br/>research<br/>P39-P47"]
```

---

## 2. Primary papers

### 2.1 [P1] Loom: Efficient Capture and Querying of High-Frequency Telemetry (SOSP 2025)

**Citation.** Solleza, Li, Sun, Tang, Schwarzkopf, Crotty, Cohen, Tatbul, Zdonik. ACM SOSP
'25, Seoul, Oct 2025, pp. 512-528. DOI
[10.1145/3731569.3764853](https://doi.org/10.1145/3731569.3764853). Author PDF:
https://etos.cs.brown.edu/publications/papers/loom:sosp25.pdf. The paper is CC BY 4.0.

**Artifacts.**

- Prototype: https://github.com/fsolleza/loom. Rust, created 2025-10-08, last push
  2025-10-08, **no license file**. Under default copyright the code cannot be reused; read
  it for ideas only.
- Artifact-evaluation repository:
  https://github.com/fsolleza/mach-sosp-2025-artifact-evaluation. Created 2025-08-01, **no
  top-level license**. Its README says the system was called "Mach" (and "SysX" for
  anonymization) before being renamed Loom, so the AE repo still uses the old name.
- The AE repo contains:
  - `mach-lib/`, `mach-app/`, `influx-app/`, `ingest-scaling/`, `ingest-indexing/`,
    `replay/`, `valkey-workload/`, `rocksdb-workload/`, `file-writer-app/`.
  - Vendored `third-party/FishStore` (MIT) and `third-party/valkey`.
  - OTLP protobuf definitions under `data/pb/opentelemetry/...`.
  - The authors' `evaluation-logs/` and figure-generation scripts. The replay data is
    hosted on Google Drive.
- We could not find any ACM artifact badge information.

**Problem.** High-frequency telemetry (HFT) comes from perf, eBPF, application events and
hardware counters, at **millions of records per second per host**. Engineers need three
things at once:

1. Capture of all data, because rare events matter and sampling misses "unknown unknowns".
2. Interactive queries.
3. Low **probe effect** on the monitored host.

The paper's Figure 1 claims that existing system classes achieve at most two of these:

- **TSDBs** (InfluxDB, ClickHouse) maintain indexes on the write path. The paper's Figure
  2 shows index maintenance CPU growing with rate: about 2% of 16 CPUs at 100k rec/s, 15%
  at 500k, and 23% at 1.4M. Above that, these systems drop data (77% dropped at about 6M
  rec/s).
- **Log-based stores** (FasterLog, FishStore) ingest fast but must scan to answer queries.
  FishStore's "PSF" indexes need the exact predicate in advance and have no time index.
- **Raw files** need custom scripts to query.

**Workload assumptions.** Records are small (48-60 B in the evaluation). Sources are few
(a handful correlated at a time). Analysis is ad hoc and situational over *recent* data.
Queries are time-range scans, data-dependent value ranges (for example, "above p99.99"),
distributive and holistic aggregates, and time-window correlation across sources.

**Architecture: three hybrid logs** (Figures 4-5, Section 3-Section 4).

Loom is a **library** embedded in a monitoring daemon. The authors integrated it with the
OpenTelemetry Collector (Section 5) and also wrote a 2k-LoC Rust daemon for the
benchmarks. The prototype is about 6k LoC of Rust.

All storage consists of three **append-only "hybrid logs"** that span memory and
persistent storage:

1. **Record log.**
   - Holds raw records from all sources, *interleaved*.
   - Each record's address is its physical log offset, so lookup by address is O(1).
   - Records from the same source are linked by **back-pointers** into a per-source
     *record chain*.
   - The log is cut into **fixed-size chunks**: 64 KiB in the paper's example and
     `CHUNK_SZ = 64 * K` in `src/constants.rs`.
2. **Chunk index.**
   - One **chunk summary** per finalized chunk. The summary is built incrementally while
     the chunk fills and appended only when the chunk becomes immutable.
3. **Timestamp index.**
   - A coarse timeline. Entries are written (i) periodically when a source pushes and (ii)
     when a chunk summary is created.
   - Each entry holds a timestamp, a pointer into the other logs, and a back-pointer to
     the previous entry for the same source.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  src["Sources<br/>perf, eBPF, app<br/>events, HW counters"] --> w["Single writer"]
  w -->|"append record"| rl["Record log<br/>64 KiB chunks"]
  w -->|"update counters"| acs["Active chunk summary"]
  acs -->|"chunk finalized"| ci["Chunk index"]
  w -->|"periodic + on new summary"| ti["Timestamp index"]
  ti -.->|"pointers"| ci
  ti -.->|"pointers"| rl
  ci -.->|"pointer to chunk"| rl
```

**How the hybrid log is built** (Section 4.1):

- Each log stages writes into a fixed **64 MiB in-memory block**, with **two blocks per
  log** used alternately (double buffering).
- When a block fills, a **background thread evicts it** to persistent storage while the
  writer switches to the other block.
- The paper reports that writes in the common case "take only a few hundred cycles."
- After finalization there is **no further transformation**: no sorting, compaction or
  merging.

```mermaid
stateDiagram-v2
  [*] --> Active
  Active --> Evicting: block full, writer switches to other block
  Evicting --> Spare: background thread wrote it to storage
  Spare --> Active: other block full
```

What the code shows (our reading of the source, not claims made in the paper):

- `BLOCK_SZ = 64 MiB` and `FILE_SZ = 1 GiB`, so 16 blocks per data file.
- `PARTITIONS = 1`.
- Every entry has a **40-byte header**: `address`, `source`, `last_addr` (the
  back-pointer), `timestamp`, `len` (`ENTRY_HEADER = 8 * 5` in `src/block.rs`).
- Persistence uses `File::write_all` of whole blocks, and `sync_all()` is **commented
  out** (`src/storage2.rs`).
- Dependencies include `io-uring`, `memmap2`, `seqlock`, `crossbeam`, `dashmap` and
  `minstant` (a TSC clock).

**Indexing approach: sparse, chunk-level, histogram-based** (Section 4.2):

- An index is defined per source as `define_index(source_id, index_func, bins)`. In code
  this is
  `IndexSpecification::RangeIndexU64 { func: fn(&[u8]) -> u64, min, max, interval, bins, low_bin, high_bin }`.
- The index is a **histogram** over a user-defined extracted value. Loom automatically
  adds two **outlier bins**, one below and one above the range.
- For each bin with at least one record in the chunk, the summary stores **count, min,
  max, sum and timestamp range**, plus a pointer to the chunk.
- Bins in the same summary can belong to several indexes and sources, because chunks
  interleave sources.
- One histogram serves value-range filters ("any data in bins above X?"), distributive
  aggregates (count/sum/min/max per bin), percentiles (bins treated as a CDF), and exact
  matches (a single "match" bin).
- Bins must be chosen **a priori**. The paper suggests SLOs or historic distributions as
  the basis.
- Changing an index only affects **newly arriving data**. Old data is never re-indexed
  (Section 5.3).

**Why the write path is cheap** (Section 3, Section 4.4, Section 5.4). These four bullets
are the core ideas for us:

- Index maintenance is **amortized per chunk**. Each record only updates in-memory summary
  counters for the active chunk. The index logs receive one append per chunk plus
  occasional timestamp entries.
- **Under-construction summaries are never exposed to readers.** The writer therefore
  needs no locks or atomics per record. Queries instead *scan the active, unindexed
  chunk*, which is cheap because chunks are 64 KiB.
- **Single writer.** On each record the writer timestamps it, appends it to the record
  log, and, if a chunk boundary was crossed, finalizes the previous summary into the chunk
  index and writes a timestamp-index entry. It then publishes all three logs (record log,
  then chunk index, then timestamp index) with **one atomic watermark update**. The
  watermark is updated periodically and on `sync`.
- **Readers** take a *lock-free snapshot*: they copy the in-memory block up to the
  watermark. A version check (seqlock-style) detects if the writer flushed and recycled
  the block during the copy. If so, the reader re-reads from persistent storage. Queries
  never block writes.
- Timestamps are **internal arrival timestamps** from a monotonic clock. This avoids
  sorting out-of-order external timestamps. External event times can be captured as
  indexed min/max values, or queried with an over-approximated window and sorted
  client-side (Section 5.2).

```mermaid
sequenceDiagram
  participant W as Writer
  participant B as In-memory blocks
  participant M as Watermark
  participant R as Reader
  participant D as Persistent storage
  W->>B: append record, update summary counters
  W->>B: on chunk boundary, append summary and timestamp entry
  W->>M: one atomic update (periodic and on sync)
  R->>M: read watermark
  R->>B: copy block up to watermark
  R->>R: version check (seqlock-style)
  alt block was flushed and recycled during copy
    R->>D: re-read from persistent storage
  end
```

**Query model** (Section 4.3, Figure 9).

The API is procedural, not SQL. It has three operators, all **single-threaded with bounded
memory**:

- `raw_scan(source, t_range, func)`: find the newest record in range via the timestamp
  index, then walk the source's back-pointer chain backward.
- `indexed_scan(source, index, t_range, v_range, func)`: timestamp index, then the
  relevant chunk summaries, then only the matching chunks, plus the active chunk.
- `indexed_aggregate(source, index, t_range, method)`:
  - Distributive aggregates come straight from the summaries, scanning only the chunks
    that partially overlap the time range.
  - Percentiles: sum the bin counts to find the bin containing the target rank, then scan
    only the chunks with records in that bin.

How `indexed_scan` narrows the data it reads:

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  q["indexed_scan"] --> ti["Timestamp index<br/>t_range"]
  ti --> cs["Chunk summaries<br/>v_range vs bins"]
  cs --> mc["Matching chunks only"]
  q --> ac["Active, unindexed<br/>chunk<br/>always scanned"]
```

Operators compose. For example: find p99.99, then range-scan above it, then raw-scan other
sources +/-5 s around each outlier. Joins and other memory-heavy operators must run
outside Loom.

**Guarantees** (Section 4.5).

- Queries are linearized at snapshot creation. A query whose time range extends into the
  future may miss late arrivals.
- **No durability for acknowledged records.** A crash loses the active in-memory block,
  described as "on the order of a few hundred milliseconds" of data at 64 MiB. Whole-host
  and daemon failures are out of scope.

**Reported results (author-reported).** Hardware: 2x Xeon Gold 6150 (36 cores), 377 GiB
RAM, Samsung 2 TB NVMe.

- **Ingest.**
  - Up to about 9M rec/s without drops.
  - Redis workload: 865k, then 3.5M, then about 7M rec/s across three phases. RocksDB
    workload: 4.7M to 8M rec/s.
  - InfluxDB 1.7 drops 38.2-92.8% of data across phases (Figure 11; the caption says
    "38-97%", which does not match its own table). FishStore and Loom drop 0%.
  - Loom ingests with **one CPU**, versus 8 index threads for FishStore and 16 ingest
    threads for InfluxDB.
- **Query latency.**
  - 14-97x faster than "InfluxDB-idealized" (data preloaded) and 1.5-10x faster than
    FishStore in Redis phases 1-2.
  - 7-160x faster than InfluxDB-idealized and 8-17x faster than FishStore on the RocksDB
    aggregations.
  - Example: RocksDB p99.99 tail latency took 2.4 s on Loom, 47.6 s on FishStore and 380 s
    on InfluxDB-idealized.
  - Time-window packet dump: 14.2 s on Loom, 30.2 s on FishStore, 104.3 s on
    InfluxDB-idealized.
- **Probe effect** (RocksDB at about 8M rec/s; baseline RocksDB 5.06M ops/s):

  | Telemetry collection | Probe effect |
  |---|---|
  | Raw file | 4.10% |
  | **Loom** | **4.83%** |
  | FishStore, no indexes | 6.58% |
  | FishStore, 3 PSFs | 9.94% |
  | InfluxDB | 14.08% |

- **Ingest microbenchmark** (Figure 15, record sizes 8-1024 B):
  - Loom on 1 CPU beats LMDB, FishStore and RocksDB at 8 B and 64 B, even when RocksDB
    uses 8 ingest threads.
  - FishStore with 3 CPUs matches Loom at 256 B.
  - At 1024 B, RocksDB with 8 CPUs (1.1M rec/s) is marginally ahead, and FishStore leads
    (1.4M rec/s).
  - RocksDB ran **with its WAL disabled**.
  - Co-located probe effect at these settings: RocksDB 29%, FishStore 19%, Loom 2%.
- **Index ablation** (Figure 16):
  - No index: hundreds of seconds, growing with lookback.
  - Timestamp index only: 150-160 s, flat across lookback.
  - Both indexes: under 5 s.
  - For exact-match queries, FishStore's exact index wins at short lookback (2.0 s vs 4.5
    s at 60 s). Loom wins beyond about 120 s.
- **Index size**: 10 minutes at 4.7M rec/s produces a **253 GiB record log, a 3 GiB chunk
  index and a 256 MiB timestamp index**. Memory residency is about 50% of the timestamp
  index, 4% of the chunk index and 0.0004% of the record log.

**Evidence quality.**

- Strong venue (SOSP).
- Ablations and resource accounting are included.
- The source code and the authors' AE harness with raw logs are public.
- Caveats:
  - The baselines are an old InfluxDB (1.7; the AE README checks out `v1.7.10`) and
    research prototypes. There is no comparison against modern columnar or log engines
    (ClickHouse appears only in the motivation figure), and none against Loki or
    VictoriaLogs.
  - RocksDB's WAL was disabled, which makes the durability comparison asymmetric.
  - There is a minor inconsistency in the drop-rate figure caption.
  - No independent reproduction exists.
  - The repository has no license.

**Limitations** (stated by the authors, then our inferences):

- Stated: built for **ad hoc, recent data**. Long-term storage and compression are
  explicitly delegated to other systems. Single node. Finite capacity.
- Inferred:
  - (a) **no compression**: about 253 GiB per 10 minutes means retention of minutes to
    hours;
  - (b) **no crash durability** (`sync_all` disabled);
  - (c) single writer per partition, with `PARTITIONS = 1` in the code;
  - (d) the 40-byte per-record header is about 83% overhead on a 48-byte payload;
  - (e) histogram bins need prior knowledge, and old data is never re-indexed;
  - (f) no string, substring or full-text indexing, and no ID lookup other than an
    exact-match bin;
  - (g) arrival-time ordering rather than event time, which OTel data needs;
  - (h) a UDF-based procedural API, not declarative queries.

**Lesson for our design.** Loom is the best available evidence that the **hot tier must
keep per-record work on the write path to append-plus-counter-update**, and that this
alone can approach raw-file ingest cost.

1. Our hot tier should be an **append-only, chunked buffer**, around 64 KiB-1 MiB chunks
   per stream (to be tuned).
2. Each active chunk should carry an **incrementally maintained summary**:
   - time min/max and row count;
   - min/max/sum/count per numeric field;
   - small fixed-bin or log-linear histograms for latency, duration and status;
   - per-chunk Bloom/xor fingerprints for trace IDs and high-value attributes.

   The summary is published only when the chunk seals.
3. Queries scan the single active chunk per stream and use summaries for the rest.
4. **Single-writer-per-shard with snapshot or epoch readers** (seqlock or `arc-swap`
   style) is the concurrency model to copy. Avoid shared concurrent index structures on
   the ingest path.
5. Layer the indexes: **time index -> chunk summaries -> data**, and keep the upper layers
   memory-resident.
6. **Do not inherit Loom's non-goals.**
   - We need a WAL with group commit, ideally with fsync batched per block-sized flush.
   - We need compression when sealing chunks into segments.
   - We need event-time indexing. The chunk summary can carry both arrival time and
     event-time min/max, as Loom suggests.
   - We need trace-ID and attribute indexes.
7. Adopt Loom's **evaluation methodology**:
   - drop rate under rising load;
   - probe effect on a co-located app;
   - a fixed CPU budget;
   - comparison against a raw-file writer as the lower bound;
   - ablation of each index layer.
8. Because the repository has no license, re-implement from the paper; do not copy code.

### 2.2 [P2] LogCloud: Fast Search of Compressed Logs on Object Storage (PVLDB 2025)

**Citation.** Wang, Wei, Aiken, Zhang, Torring, Jiang, Jiang, Xu. PVLDB 18(8): 2362-2370, 2025.
DOI [10.14778/3742728.3742733](https://doi.org/10.14778/3742728.3742733).

**Artifact.** https://github.com/marsupialtail/rottnest-vldb-repro (MIT). The underlying
Rust library is https://github.com/marsupialtail/rottnest (Apache-2.0).

**Problem.** Two cost extremes exist today:

- Full-text-indexed log systems on always-on servers (Elasticsearch/OpenSearch, Splunk,
  Datadog): fast, but expensive to store and run.
- Unindexed compressed logs on object storage (Loki, Datadog Flex, files on S3): cheap to
  store, but expensive brute-force scans.

**Substring queries** (`*172.18.0.2*`) dominate incident response, according to the
authors' experience. Term dictionaries of URI-like variables grow linearly with data, and
FST- or SSTable-based term dictionaries do not support infix search efficiently.

**Key techniques.**

1. **LogGrep preprocessing** [P28] splits logs into templates and variables, and
   classifies variables into 64 character-class types. An inverted index is built per
   variable type. Templates are small and brute-force searched. If the query matches a
   template, the system falls back to scanning Parquet.
2. **An object-storage-native FM-index** over the term dictionary:
   - The BWT is split into fixed chunks (4M in Algorithm 2), each **zstd-compressed** and
     prefixed with the cumulative rank of every character up to the chunk start.
   - One rank query therefore needs **one chunk GET**, instead of the roughly
     log(alphabet) dependent reads of a wavelet tree. Sequential requests per query drop
     from O(H*|P|) to O(|P|).
   - Character-level rank computation is CPU-heavier, but negligible compared with S3
     latency. The authors report that downloading 512 compressed chunks of 300 KB in
     parallel from S3 is only 5% slower when decompression is included, versus 70% slower
     from NVMe.
3. **A range-reduced full suffix array**:
   - The suffix array stores *term-dictionary chunk numbers* (1 MB chunks), not byte
     offsets.
   - This reduces dynamic range and makes adjacent entries repeat, so zstd compresses it
     well.
   - The rationale: S3 range GETs up to about 1 MB all cost about the same latency, so
     pointing to a 1 MB chunk is as good as pointing to an exact term.
4. **Architecture**:
   - Ingestion writes Parquet to object storage.
   - An indexing service builds index files. The FM-index is built only if the compressed
     term dictionary exceeds 5 MB; otherwise the dictionary is scanned.
   - Posting lists point at **Parquet pages**.
   - An embedded, serverless search client queries all indexes in parallel, and scans the
     newest unindexed data directly.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  ing["Ingestion"] -->|"Parquet"| s3[("Object storage")]
  s3 --> isvc["Indexing service"]
  isvc --> big{"Compressed term dict<br/>over 5 MB?"}
  big -->|"yes"| fm["FM-index +<br/>suffix array"]
  big -->|"no"| scan["Scan the dictionary"]
  fm -->|"index files"| s3
  cli["Search client<br/>embedded, serverless"] -->|"query indexes in parallel"| s3
  cli -->|"scan unindexed tail"| s3
```

One FM-index rank query, step by step:

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  rq["Rank query"] --> get["One GET of a<br/>zstd BWT chunk"]
  get --> pre["Chunk prefix:<br/>cumulative ranks"]
  pre --> cpu["Count chars in chunk<br/>on the CPU"]
  cpu --> res["Rank result"]
```

**Reported results (author-reported, from the abstract and introduction).**

- Interactive search over TB-scale compressed logs on object storage in **under 10 s on a
  single machine**.
- Performance "comparable or better" than OpenSearch UltraWarm, with **<10% of the storage
  footprint** on five public datasets: Loghub HDFS, Thunderbird, Hadoop and Windows, plus
  a 429 GB "Cluster" dataset.
- More than 10x TCO savings across over four orders of magnitude of query load, at a
  12-month horizon.
- Five production ByteDance datasets were also evaluated.
- The results pages (pp. 2367-2369) could not be text-extracted, so the per-query
  latencies are **not quoted here**.

**Evidence quality.** Peer-reviewed short paper (9 pages), with an artifact repository.
The cost model depends on S3 pricing assumptions. Client-side index caching was
deliberately excluded. Not independently reproduced.

**Limitations.**

- Indexing is a batch, asynchronous service, so fresh data must be scanned.
- It depends on a LogGrep-style template extractor.
- Fallback to scanning when a substring hits common templates.
- Top-K queries only were evaluated.
- Structured attribute predicates were not addressed.

**Lesson for our design.**

1. For the **cold tier**, design every index for **"one round-trip per lookup step,"**
   with roughly 1 MB, independently compressed blocks addressed by an offsets table.
2. Pointing at a *block* rather than a *row* is the right granularity, because
   object-store latency dominates up to about 1 MB.
3. Range reduction (storing block IDs instead of offsets) is a cheap trick that applies
   equally to trace-ID -> segment maps.
4. Keep templates and small metadata **always cached locally**; the paper notes this as an
   untested opportunity.
5. Treat infix search on high-cardinality attribute values as a first-class, *optional*
   cold-tier index, not a default. Build it asynchronously after a segment is uploaded,
   and scan the not-yet-indexed tail.

### 2.3 [P3] Monarch: Google's Planet-Scale In-Memory Time Series Database (PVLDB 2020)

**Citation.** Adams et al. (Google). PVLDB 13(12): 3181-3194, 2020. PDF:
https://www.vldb.org/pvldb/vol13/p3181-adams.pdf (the registered DOI is the irregular
`10.14778/3181-3194`). There is no artifact.

**Problem.** Borgmon's per-team, decentralized monitoring did not scale operationally.
Google needed a multi-tenant monitoring service with a schematized data model, global
queries, and availability that does not depend on its own storage dependencies.

**Key techniques.**

- **Regionalized zones** are autonomous; global query and configuration planes sit on top.
- **In-memory storage in "leaves"** isolates the system from failures in persistent
  storage. Data is also written to **recovery logs** on Colossus:
  - writes are **best-effort and unacknowledged**;
  - they fail over across clusters;
  - they are asynchronously replicated and later compacted into a long-term repository.

  Monarch explicitly prefers availability over consistency.
- **Schema**: a *target schema* (where data comes from) plus a *metric schema*.
  - Value types include **distribution** (a histogram with **exemplars** that link to
    traces) and cumulative/delta kinds.
  - **Lexicographic sharding** by target key co-locates all metrics of a target. A write
    message then only goes to up to three leaf replicas.
- **The in-memory store uses only light compression**: timestamp sharing (one timestamp
  sequence shared by about 10 series on average) plus delta and run-length encoding,
  chosen to balance CPU against memory.
- **Collection aggregation** happens at ingest time, using delta buckets and a sliding
  **admission window** that rejects late deltas.
- **Field Hints Index (FHI)**:
  - A multimap from int64 fingerprints of (schema, field, **trigram** excerpt) to the
    children (zones or leaves) that contain them.
  - Regex predicates are turned into trigram set algebra, using RE2's support for this.
  - False positives are acceptable.
  - Fourgrams or full strings can be configured for small alphabets.

How the FHI prunes a regex query (fanout reductions are from the results below):

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  re["Regex predicate"] -->|"RE2"| tri["Trigram set algebra"]
  tri --> root["Root: global query<br/>plane"]
  root -->|"FHI cuts fanout ~80%"| zone["Candidate zones"]
  zone -->|"FHI cuts fanout ~99.5%"| leaf["Candidate leaves<br/>in-memory data"]
```

**Reported results (author-reported).**

- Close to a petabyte of compressed time series in memory, terabytes per second ingested,
  millions of queries per second.
- FHIs are "a few GB or smaller" yet reduce query fanout by about **99.5% at zone level**
  and **80% at root level**.
- Table 2 gives per-zone FHI statistics for zones from small to large. We did not reliably
  extract its column semantics, so we do not quote it.

**Evidence quality.** An industrial experience paper with production metrics. Not
reproducible.

**Limitations.**

- Proprietary.
- Assumes a massive distributed deployment.
- Prioritizes availability over completeness (best-effort logs).
- Index false positives grow with multi-field predicates, because FHI treats each field
  separately.

**Lesson for our design.**

1. **(a)** Model OTel metrics on Monarch's ideas:
   - resource attributes play the role of the *target*, and should be the sort/shard key;
   - **exemplars and histograms** are first-class value types, matching OTel exponential
     histograms with exemplars;
   - delta vs cumulative temporality needs an explicit admission window.
2. **(b)** A **trigram fingerprint index at segment granularity** is a cheap, bounded-size
   way to prune segments for regex label matchers (Prometheus-style `=~`). Store
   per-segment trigram fingerprints, for example in an xor/binary-fuse filter, and
   intersect them before opening data.
3. **(c)** Timestamp sharing across series of the same resource is a cheap compression win
   in the hot tier.
4. **(d)** Monarch's best-effort recovery log is a deliberate trade-off. We should offer
   configurable `fsync` policies rather than hard-coding either extreme.

### 2.4 [P4] Gorilla: A Fast, Scalable, In-Memory Time Series Database (PVLDB 2015)

**Citation.** Pelkonen, Franklin, Teller, Cavallaro, Huang, Meza, Veeraraghavan
(Facebook). PVLDB 8(12): 1816-1827, 2015.
https://www.vldb.org/pvldb/vol8/p1816-teller.pdf.

**Related code.** https://github.com/facebookarchive/beringei (BSD; archived; its fidelity
to the paper was not verified).

**Problem.** Facebook's ODS was HBase-backed and too slow for the 26 hours of recent data
that dominate queries. In Spring 2015 it held more than 2 billion unique series and
received about 12M points/s, over 1 trillion points per day. At 16 bytes per point,
keeping 26 hours in memory was impractical.

**Delta-of-delta timestamps** (Section 4.1.1, verbatim ranges from the paper):

- Blocks are aligned to 2-hour windows. The header stores t[-1]; the first timestamp is
  stored as a 14-bit delta, which spans just over 4 hours.
- For each next timestamp, compute D = (t[n] - t[n-1]) - (t[n-1] - t[n-2]), then encode:

  | Range of D | Prefix | Value bits | Total bits |
  |---|---|---|---|
  | D = 0 | `0` | none | 1 |
  | [-63, 64] | `10` | 7 | 9 |
  | [-255, 256] | `110` | 9 | 12 |
  | [-2047, 2048] | `1110` | 12 | 16 |
  | anything else | `1111` | 32 | 36 |

- The authors chose these ranges by sampling production series.
- **About 96% of timestamps compress to a single bit.**

**XOR float compression** (Section 4.1.2):

- The first value is stored uncompressed.
- Each next value is XORed with the previous value:
  - XOR = 0: write `0` (1 bit).
  - Otherwise write `1`, then:
    - **control `0`**: the meaningful bits fit inside the previous value's
      leading/trailing-zero window, so write only the meaningful bits;
    - **control `1`**: write the leading-zero count in 5 bits, the meaningful-bit length
      in 6 bits, then the meaningful bits.
- Reported distribution: **51%** of values take 1 bit (identical to the previous value);
  **30%** use `10`, averaging **26.6 bits**; **19%** use `11`, averaging **36.9 bits**.
- Integers compress especially well because their trailing-zero alignment is stable.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
  v["Next value"] --> x{"XOR with previous<br/>is 0?"}
  x -->|"yes"| z["Write 0<br/>1 bit"]
  x -->|"no"| win{"Meaningful bits fit<br/>the<br/>previous zero<br/>window?"}
  win -->|"yes"| c0["Write 1, control 0,<br/>meaningful bits"]
  win -->|"no"| c1["Write 1, control 1,<br/>5-bit leading zeros,<br/>6-bit length,<br/>meaningful bits"]
```

**Reported results (author-reported).**

- **1.37 bytes per point on average** (about 11 bits per timestamp+value pair), a **12x
  reduction** from 16 bytes, at 2-hour blocks. Blocks longer than 2 hours show diminishing
  returns (their Figure 6).
- **73x lower query latency** and **14x higher query throughput** than the HBase-backed
  ODS.
- At launch, 26 hours fit in 1.3 TB of RAM across 20 machines.

**Persistence.**

- Each shard has an append-only log that is explicitly **"not a write-ahead log"**: it
  buffers up to 64 kB (1-2 s of data) before flushing, so a crash may lose that buffer.
- Every 2 hours a block file is written, made of 64 kB slabs plus a (series ID, block
  pointer) table. A checkpoint file then marks the block complete, and the corresponding
  logs are deleted.
- Storage is GlusterFS with 3x replication. Two regions are written without consistency
  guarantees.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  pts["Incoming points"] --> slog["Per-shard<br/>append-only log<br/>64 kB buffer, not a<br/>WAL"]
  slog -->|"every 2 hours"| blk["Block file<br/>64 kB slabs +<br/>series ID to block<br/>pointer table"]
  blk --> ck["Checkpoint file<br/>marks block complete"]
  ck --> del["Delete the<br/>corresponding logs"]
```

**Evidence quality.** Production experience with detailed encoding. The algorithm has been
widely re-implemented (Prometheus, InfluxDB TSM and others), though that observation was
not checked in this review.

**Limitations.**

- Doubles only.
- Bit-level, sequential decoding: no random access within a block and no SIMD.
- The compression ratio depends on regular scrape intervals and slowly changing values.
- Later work, Chimp/Elf/ALP [P21-P23], reports substantially better ratios and speeds on
  non-ODS datasets.

**Lesson for our design.**

1. **Delta-of-delta (or delta + bit-packing) timestamps are near-mandatory for metrics.**
   Gorilla's "96% -> 1 bit" depends on fixed scrape intervals, and OTel push metrics may
   jitter more, so we must benchmark on OTLP data.
2. Gorilla XOR is a **sensible baseline for the in-memory hot tier**, because it is
   streaming and cheap per append.
3. Sealed segments should use a **vectorized, block-based float codec** (ALP, or Chimp128
   as a fallback) for decode speed and random skipping. ALP itself makes this argument
   [P23].
4. The open-block/closed-block structure is a precedent for our active-chunk and
   sealed-segment split.
5. Gorilla's "log is not a WAL" stance shows that telemetry systems often trade a second
   or two of durability for throughput. We should make that an explicit, documented knob.

### 2.5 [P5] NEXT: A New Secondary Index Framework for LSM-based Data Storage (SIGMOD 2025)

**Citation.** Shi, Yang, Cong, Li (NTU / A*STAR). Proc. ACM Manag. Data 3(3), Article 193,
June 2025. DOI [10.1145/3725330](https://doi.org/10.1145/3725330). Open access (CC BY 4.0)
per the publisher listing. No artifact found.

**Verification note.** Only the abstract and introduction excerpts were read; the ACM PDF
was blocked by bot protection. Treat everything beyond the following summary as
unverified.

**Problem.** Secondary attributes in LSM key-value stores are currently indexed in one of
two ways, each with drawbacks:

- *Embedded* per-SST filters or zone maps cause read amplification, because many SSTs must
  be probed.
- *Stand-alone* secondary LSM indexes are costly to keep consistent under out-of-place
  updates.

**Key techniques (from the abstract and introduction).**

1. **Secondary-index blocks inside each LSM disk component (SST)**: secondary values are
   sorted and mapped to *data blocks*. Because they are created together with the SST,
   consistency follows the compaction lifecycle.
2. A **global index component in RAM**, built over all secondary-index blocks, which
   steers lookups to the relevant blocks. It acts like internal B+-tree nodes and avoids
   probing unmatched blocks.
3. Two further optimizations for index construction and query processing (not read in
   detail).

The system is implemented on RocksDB.

**Reported results.** The abstract says only that NEXT "outperforms existing methods for
different types of non-key attributes" on static and mixed workloads. **No numbers are
verified.**

**Evidence quality.** Peer-reviewed at SIGMOD, but read only at the abstract level by us.

**Limitations (our inference).** Designed for update-heavy key-value workloads with
out-of-place updates. Telemetry is append-mostly, so part of NEXT's consistency machinery
is unnecessary for us.

**Lesson for our design.** NEXT's two-level structure maps directly onto immutable
segments:

1. Each sealed segment carries a **per-segment secondary index**. For example: for each
   indexed attribute, a sorted dictionary mapping value to row-group or page ranges, or
   posting bitmaps (Roaring).
2. The node keeps a **small in-memory global directory** that routes a value to candidate
   segments. This could be a filter per segment, a value-range summary, or a trigram FHI
   as in Monarch.
3. Because our segments are immutable and created by flush or compaction, consistency
   comes "for free" from the segment lifecycle, exactly as NEXT argues for SSTs.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  q["Attribute lookup"] --> dir["In-memory global<br/>directory<br/>filters, ranges or<br/>trigram FHI"]
  dir -->|"candidate segments"| sidx["Per-segment<br/>secondary index<br/>dictionary or<br/>Roaring postings"]
  sidx --> rg["Row groups or pages"]
```

### 2.6 [P6] The Log-Structured Merge-Tree (Acta Informatica 1996)

**Citation.** O'Neil, Cheng, Gawlick, O'Neil. Acta Informatica 33(4): 351-385, 1996. DOI
[10.1007/s002360050048](https://doi.org/10.1007/s002360050048). Metadata verified via
Crossref; the full text was not re-read for this review.

**Problem.** Maintaining a real-time index under a high insert rate with B-trees costs
random I/O per insert.

**Key technique.** A small **memory-resident component (C0)** absorbs inserts and is
merged into larger **disk-resident components (C1...Ck)** by a **rolling merge** that
writes large sequential runs. Index maintenance is amortized and deferred, at the cost of
lookups that may consult several components.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  ins["Inserts"] --> c0["C0<br/>memory"]
  c0 -->|"rolling merge"| c1["C1<br/>disk"]
  c1 -->|"rolling merge"| ck["... Ck<br/>disk, largest"]
  look["Lookup"] -.-> c0
  look -.-> c1
  look -.-> ck
```

**Reported results.** This is an analytical cost model. We do not quote specific numbers
because we did not re-read them.

**Evidence quality.** Foundational and peer-reviewed. Today's LSMs (LevelDB/RocksDB)
diverge substantially from it.

**Limitations.** Read amplification and the compaction-cost trade-offs analysed later in
Monkey, Dostoevsky and WiscKey [P7-P9].

**Lesson for our design.** Our WAL -> hot tier -> sealed segments -> compaction -> object
storage pipeline *is* an LSM. Its differences from a key-value LSM:

- Telemetry is time-ordered and append-mostly.
- Key collisions are rare (no point updates).
- Most reads are scans or filtered scans.

So we should use **time-partitioned (tiered) compaction** whose main job is fixing
*small-segment fragmentation and sort order*, not resolving overwrites. Loom's result that
even LSM merging is too CPU-hungry for small records [P1] argues for **merge only when it
pays**: few, large, sorted segments for the cold tier.

---

## 3. Related work by theme

### 3.1 LSM tuning and key-value separation

**[P7] Monkey (SIGMOD 2017).** https://doi.org/10.1145/3035918.3064054

- **Problem.** LSMs give every level the same Bloom filter bits per key.
- **Insight.** Worst-case lookup cost is proportional to the *sum* of false-positive rates
  across levels. Monkey therefore sets the FPR **proportional to run size**, so smaller
  levels get lower FPRs. It also offers a closed-form model for co-tuning merge policy,
  buffer size and filter memory.
- **Reported (author-reported).** Asymptotically lower worst-case lookup I/O. On LevelDB,
  lookup latency fell by 50-80% at the tested data sizes, with the gain growing with data
  volume.
- **Evidence.** Peer-reviewed; abstract read.
- **Lesson.** Size per-segment filters (for trace IDs and attributes) **non-uniformly**:
  - Many small hot segments should get *lower* FPRs per key, because they are probed often
    and cheaply.
  - Huge cold segments on object storage can accept higher FPRs per key, *unless* a false
    positive costs an S3 GET. In that case the cost model flips, and Monkey's framework
    should be re-derived with a per-tier I/O cost. That re-derivation is our inference.

**[P8] Dostoevsky (SIGMOD 2018).** https://doi.org/10.1145/3183713.3196927

- **Techniques.**
  - **Lazy leveling**: tiering at all levels except the largest, which uses leveling. It
    improves update cost while keeping point-lookup, long-range and space bounds.
  - **Fluid LSM-tree**: a parameterized design space that covers existing designs.
  - Dostoevsky itself navigates that space adaptively using a closed-form model.
- **Reported.** It "strictly dominates" state-of-the-art LSM KV stores on RocksDB (author
  claim, abstract).
- **Evidence.** Abstract read; page numbers not verified.
- **Lesson.** For time-partitioned telemetry, **tier within a time partition and level
  only at the final, cold compaction**. This is close to what lazy leveling recommends,
  and it keeps write amplification low for append-only data.

**[P9] WiscKey (FAST 2016; TOS 2017).**
https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu

- **Technique.** Store keys and pointers in the LSM and values in a separate value log,
  which reduces write amplification during compaction. It also uses SSD parallelism for
  range queries and needs value-log garbage collection.
- **Reported (author-reported).** 2.5x-111x faster loading than LevelDB, 1.6x-14x faster
  random lookups, and faster than LevelDB and RocksDB on all six YCSB workloads.
- **Evidence.** Peer-reviewed, widely followed up.
- **Lesson.** Large, rarely filtered payloads (log bodies, span events, big attribute
  blobs) can be stored **out of line from the filterable columns** within a segment, as a
  "value column/file" referenced by offset. Compaction can then rewrite the narrow
  index/filter columns without rewriting bodies, provided time-based retention makes
  value-log GC simple (drop whole files).

### 3.2 Indexing: learned, adaptive, bitmap, sparse

**[P10] Learned index structures (SIGMOD 2018).**

- **Idea.** An index is a model of the key CDF: a recursive model index (RMI) predicts the
  position and then searches locally.
- **Reported (author-reported, arXiv abstract).** Up to 70% faster than cache-optimized
  B-trees, with an order of magnitude less memory, on several real datasets.
- **Evidence.** Exploratory paper with an influential line of follow-up work.
- **Limitations.** Retraining under inserts. Gains depend on the distribution.
- **Lesson.** Telemetry timestamps within a sealed segment are nearly monotonic. A
  **piecewise-linear "time -> row offset" model**, essentially a sparse time index with
  interpolation, is a cheap special case worth considering for sealed segments. General
  learned indexes are not a priority.

**[P11-P13] Roaring bitmaps (SPE 2016, 2016, 2018).**

- **Technique.**
  - Split the 32-bit space into 2^16-sized chunks.
  - Each chunk uses an array container (sparse) or a bitmap container (dense).
  - [P12] adds run containers.
  - [P13] is the SIMD C library (CRoaring).
- **Reported (author-reported, abstracts).**
  - [P11]: often about 2x better compression than WAH/Concise, and up to 900x faster
    intersections.
  - [P12]: up to two orders of magnitude faster than RLE schemes while compressing better.
  - [P13] lists adoption in Lucene, Spark, Druid, Pinot and other systems.
- **Artifacts.** CRoaring (Apache-2.0 or MIT) and `roaring-rs` (Apache-2.0).
- **Lesson.** Use Roaring for **posting lists inside segments**: attribute value -> row
  IDs, `service.name` -> rows, `severity` -> rows. It is a mature Rust crate with a
  portable serialization format.

**[P14] Database cracking (CIDR 2007).**

- **Idea.** Index maintenance happens as a *by-product of queries*: each range query
  physically partitions ("cracks") the column, so the index adapts to the workload.
- **Evidence.** Peer-reviewed vision and system paper; abstract read.
- **Lesson.** For high-cardinality attributes we cannot afford to index everything at
  ingest (Loom's lesson). A *lazy, query-driven* per-segment index is attractive:
  - build an inverted index or filter for attribute X on a sealed segment only after
    queries repeatedly filter on X;
  - persist it as a sidecar file, which is safe because segments are immutable.

  This is our inference, combining [P1] and [P14].

**[P19] Small Materialized Aggregates (VLDB 1998) and [P20] Column Imprints (SIGMOD
2013).** Both were verified only secondhand, through Loom's bibliography.

- These are Loom's stated inspirations: per-block min/max/count aggregates and
  cache-line-level bitmap imprints.
- **Lesson.** Chunk summaries are well-established. Loom's contribution is extending them
  with *per-bin* statistics, which makes them useful for percentiles and outliers.

### 3.3 Filters

**[P15] Bloom (CACM 1970).** Approximate membership with tunable FPR. This is the
baseline.

**[P16] Xor filters (JEA 2020).**

- Static filters built by solving a Bloomier-style construction.
- **Reported (author-reported).** Faster than Bloom and cuckoo filters while using less
  memory. Xor+ is smaller still.

**[P17] Binary fuse filters (JEA 2022).**

- **Reported (author-reported).** Within **13%** of the storage lower bound, versus 23%
  for xor and 44% for Bloom. Construction can be more than 2x faster than xor. A slower
  variant reaches within 8% of the bound.

**[P18] Ribbon filter (arXiv 2021).**

- Built by solving a banded linear system over GF(2).
- **Reported.** Space overhead under 10% with configurable FPR, and competitive speed
  especially at higher FPRs. Implemented in RocksDB; that implementation was not
  re-checked here.

**Lesson.** Sealed segments are **static sets**, which is exactly the setting xor, binary
fuse and Ribbon target. Our choices:

- Use **binary fuse filters** (the Rust `xorf` crate is MIT-licensed) for per-segment
  **trace-ID** and **span-ID** membership, and for high-cardinality attribute values.
- Keep blocked Bloom filters only where incremental insertion is needed, that is, in the
  hot tier.
- Following Monkey, size the filters per tier.

### 3.4 Compression

**[P21] Chimp (PVLDB 2022).** https://doi.org/10.14778/3551793.3551852

- **Problem.** Gorilla XOR does not exploit trailing zeros well on diverse, non-monitoring
  float series.
- **Technique.** Different XOR encodings tuned to the observed distributions of leading
  and trailing zeros. **Chimp128** XORs against whichever of the previous 128 values
  yields the most trailing zeros.
- **Reported (author-reported).** On average about **50% of the space** required by
  previous streaming approaches. Ratios competitive with slower general-purpose
  compressors. Up to 48x faster compression than general-purpose algorithms that achieve
  better ratios.
- **Artifact.** Apache-2.0.

**[P22] Elf (PVLDB 2023).** https://doi.org/10.14778/3587136.3587149

- **Technique.** Erase low mantissa bits that are provably recoverable from the decimal
  precision, so XORed values have many trailing zeros. Then apply a dedicated XOR encoder.
  Runs in O(N) time and O(1) space.
- **Reported.** Strong ratio across 22 datasets versus 9 competitors.
- **Note.** ALP [P23] reports Elf as about 47x slower to encode and 215x slower to decode
  than ALP.
- **Artifact.** No license found.

**[P23] ALP (SIGMOD 2024).** https://doi.org/10.1145/3626717

- **Technique.**
  - Most real doubles originate as decimals. ALP encodes them as integers via an enhanced
    PseudoDecimals scheme, then applies FastLanes FFOR bit-packing in vectors of 1024
    values.
  - High-precision "real" doubles use ALP_rd, which dictionary-encodes the left (front)
    bits.
  - Two-stage sampling (row-group, then vector) picks parameters.
  - Scalar code auto-vectorizes.
- **Reported (author-reported, Section 6).**
  - Compression ratio better than Gorilla by about 49%, Patas by 39%, Chimp by 43%,
    Chimp128 by 24% and PDE by 31%.
  - Only zstd is slightly better on average (20.6 bits/value), and ALP is slightly better
    than zstd on time-series data.
  - Decompression about 7x faster than PDE (the second best). Compression about 8x faster
    than Patas (the second best).
  - The repository README states that DuckDB deprecated Chimp128 and Patas in favour of
    ALP (README claim, not verified in DuckDB itself).
- **Artifact.** MIT.

**[P24] FSST (PVLDB 2020).** https://doi.org/10.14778/3407790.3407851

- **Technique.** A static table of up to 255 symbols, each 1-8 bytes, mapped to 1-byte
  codes, with an escape code. Strings are individually decompressible, which allows random
  access and lazy decompression, and comparisons can be pushed down onto compressed
  strings.
- **Reported (author-reported).** Decode around 1-3 GB/s per core, roughly 2x compression
  factor on text, speed similar to or better than LZ4 with better ratios.
- **Artifact.** MIT.

**[P25] BtrBlocks (SIGMOD 2023).** https://doi.org/10.1145/3589263

- **Technique.** An open columnar format for data lakes that cascades lightweight
  encodings (RLE, dictionary, frequency, FOR/bit-packing, FSST for strings, and others),
  selected by sampling. Its goal is that scans over fast networks are not CPU-bound on
  decompression.
- **Results.** We read the abstract only. Specific speed-ups versus Parquet are
  **unverified here**.
- **Artifact.** MIT.

**Lesson for compression.** We want **cascading, per-column, sample-selected lightweight
encodings**, BtrBlocks-style, inside our segments:

| Data | Encoding |
|---|---|
| Timestamps | delta / delta-of-delta + FFOR |
| Metric values | ALP, falling back to Chimp128 or Gorilla |
| Low-cardinality strings (service, span name, severity) | dictionary + RLE |
| High-cardinality strings (attribute values, log bodies) | FSST, optionally with template extraction (Section 3.5) |
| IDs (trace/span) | raw fixed-width, compressed only by sorting or dictionary within a trace |

Use general-purpose zstd only as an optional outer layer for cold objects, where network
bytes dominate. This needs validation with Phase 1 benchmarks on OTLP data.

### 3.5 Log compression and search

**[P26] CLP (OSDI 2021).** https://www.usenix.org/conference/osdi21/presentation/rodrigues

- **Technique.**
  - Each message is parsed into a **log type** (template), **dictionary variables** (IDs
    and identifiers, stored in a two-level dictionary) and **non-dictionary variables**
    (ints and floats encoded directly into 64-bit values).
  - Encoded messages are buffered and stored **column-wise per file** (timestamps, then
    log-type IDs, then variables), then zstd-compressed into **segments**.
  - Segments are grouped into **archives** that share dictionaries. A new archive starts
    when the dictionaries hit a size threshold.
  - Dictionary entries keep lists of **segments containing them**, which acts as a coarse
    segment-level index. Searches match the query against dictionaries first and then
    decompress only the candidate segments.

  ```mermaid
  %%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
  flowchart LR
    msg["Log message"] --> lt["Log type<br/>template"]
    msg --> dv["Dictionary variables"]
    msg --> nv["Non-dictionary<br/>variables<br/>64-bit values"]
    dv --> dict["Two-level dictionary"]
    lt --> cols["Columns per file"]
    dv --> cols
    nv --> cols
    cols -->|"zstd"| seg["Segments"]
    seg --> arc["Archive<br/>shared dictionaries"]
    dict -.->|"segment lists"| seg
  ```

- **Reported (author-reported).**
  - About 2x Gzip's compression ratio, higher than zstd even at its maximum level.
  - Search 8x faster than sequential search tools on compressed data.
  - Search faster than Splunk Enterprise (4.2x) and Elasticsearch (1.3x).
  - Ingestion more than 13x faster than both.
- **Limitation.** Designed for text logs.
- **Artifact.** Apache-2.0.

**[P27] muSlope (OSDI 2024).**

- **Technique.** For semi-structured (JSON) logs: a **merged parse tree** plus a **schema
  map**, so each schema structure is stored once. Records with the same schema are grouped
  into tables stored column-wise. Queries terminate early when no schema matches.
- **Reported (author-reported).** Compression ratios of 21.9:1 to 186.8:1, 2.34x zstd.
  Search 2.47x faster than ClickHouse, 8.09x faster than PostgreSQL and 6.74x faster than
  MongoDB. Uber's semi-structured logs can exceed 10 PB/day.
- **Limitation.** The authors state it is **index-less**, so it can be slower than
  Elasticsearch, and it performs poorly if every record has a different schema.

**[P28] LogGrep (EuroSys 2023).**

- **Technique.** Uses both static patterns (templates) and **runtime patterns** within
  variable vectors. Variables are split into fine-grained "Capsules", each stamped with a
  value summary, so queries skip Capsules that cannot match.
- **Reported (author-reported).** On 21 Alibaba Cloud production log types and 16 public
  datasets, query latency and overall cost are an order of magnitude lower than the state
  of the art. The extended version reports total cost of 36% of CLP, 7% of Elasticsearch
  and 34% of gzip+grep.
- **Artifact.** Apache-2.0.

**[P29] Loghub (ISSRE 2023; arXiv 2020).**

- 19 real-world log datasets: distributed systems, supercomputers, operating systems,
  mobile and server applications.
- **Note.** The **license is research/academic use with attribution**. Check it before
  using Loghub in a public benchmark suite for a commercial product.

**[P30] LogLite (PVLDB 18(11) 2025; arXiv).**

- A streaming, plug-and-play lossless compressor for text and JSON logs with no training
  or predefined rules.
- **Reported (author-reported).** Up to 67.8% average improvement in compression ratio and
  up to 2.7x compression speed versus baselines.
- **Artifact.** No license found.

**Lesson for logs.**

1. The strongest recurring result is that **template/variable decomposition plus columnar
   storage of variables** beats generic compression *and* enables search on compressed
   data.
2. CLP's **segment lists per dictionary entry** are exactly a coarse "value -> segment"
   index, like Loom's chunk index but for strings.
3. For OTel logs, which have a semi-structured body plus attributes:
   - store attributes as columns, as muSlope argues;
   - optionally apply template extraction to `body` strings when sealing a segment,
     *never* on the ingest path (Loom's lesson);
   - keep FSST as the fallback for bodies without stable templates.
4. Use Loghub (license permitting) plus synthetic OTLP data for compression benchmarks.

### 3.6 Analytical serving systems (architecture precedents)

**[P31] Procella (YouTube, PVLDB 2019).**

- **Realtime ingestion.** An ingestion server appends to a **WAL on Colossus** and *in
  parallel* sends rows to data servers' **memory buffers**, which are queryable "in
  seconds or even sub-second" as dirty reads. Buffers are checkpointed best-effort.
  Background **compaction** turns the WAL into columnar files, optionally applying user
  SQL for filtering, aggregation and aging.
- **Format.** Artus: multi-pass adaptive encoding, and the same representation in memory
  and on disk so caches are cheap to fill.
- **Disaggregated storage.** Multiple caches hide its latency: file handles, file
  headers/footers (min/max and other metadata), data, and metadata.
- **Indexing.** Zone maps, bitmaps and Bloom filters.
- **Lesson.** This "two parallel paths" design (durable WAL plus queryable buffer,
  reconciled when the compacted file appears) is our hot-tier blueprint at a larger scale.
  **Header/footer caching** is required for the object-storage tier.

  ```mermaid
  %%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
  flowchart LR
    ing["Ingestion server"] -->|"append"| wal["WAL on Colossus"]
    ing -->|"in parallel"| buf["Data server memory<br/>buffers<br/>queryable, dirty<br/>reads"]
    wal -->|"background compaction"| files["Columnar files<br/>Artus format"]
    files -.->|"replaces"| buf
  ```

**[P32] Napa (Google, PVLDB 2021).**

- An LSM-based warehouse.
- **Materialized views** are maintained under heavy ingest.
- A **Queryable Timestamp** marks the state at which all tables and views are globally
  consistent across data centers, even though compaction and view maintenance are
  asynchronous.
- Clients trade freshness, cost and query performance explicitly.
- **Lesson.** Expose a per-tenant **"queryable watermark"** (the latest time for which all
  tiers and rollups are complete), and make freshness vs cost an explicit configuration.
  Rollups (downsampled metrics, log-pattern counts) can be views maintained at segment
  seal.

**[P33] Scuba (Facebook, PVLDB 2013).**

- In-memory, shared-nothing, leaf/aggregator architecture.
- About 70 TB of compressed data across hundreds of 144 GB servers.
- Ingests millions of rows per second and **expires data at the same rate**.
- Supports **per-row sample rates** (1 in 100 up to 1 in 1,000,000) and compensates for
  them in queries.
- **Lesson.** Storing the *sample rate per record* and correcting aggregates is cheap and
  matches OTel's sampling attributes. Our query layer should support it from day one.

**[P34] Pinot (LinkedIn, SIGMOD 2018) and [P35] Druid (SIGMOD 2014).** Both verified at
abstract and excerpt level only.

- Both use **immutable segments**, with separate **realtime** and **offline/historical**
  paths merged at query time.
- Druid: real-time nodes buffer rows, periodically persist immutable column-oriented
  indexes, merge them into time-span "segments", and **hand them off to deep storage**.
- **Lesson.** The segment lifecycle (buffer -> persist -> merge -> upload -> served by
  historical nodes) is a proven pattern for our hot -> sealed -> object-store tiers.

  ```mermaid
  %%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
  flowchart LR
    buf["Buffer rows<br/>real-time node"] --> per["Persist immutable<br/>column indexes"]
    per --> mrg["Merge into<br/>time-span segments"]
    mrg --> up["Hand off to<br/>deep storage"]
    up --> hist["Served by<br/>historical nodes"]
  ```

**[P36/P37] Dremel (PVLDB 2010) and "A Decade of Dremel" (PVLDB 2020).**

- The retrospective names the principles that became standard: **disaggregated storage and
  compute, in-situ analysis, and columnar storage for semi-structured (nested) data**.
- **Lesson.** Nested columnar encoding (repetition and definition levels) is directly
  relevant to OTLP's nested resource -> scope -> record structure. Flatten the common
  paths into columns and keep the rest as an encoded map column.

### 3.7 Object storage

**[P38] Exploiting Cloud Object Storage for High-Performance Analytics (PVLDB 2023).**

- First-byte latency dominates small requests.
- **8-16 MiB requests are cost-throughput optimal** for OLAP (the paper's "Finding 3").
- **Request hedging** handles tail latency: for a typical 16 MiB request, fewer than 5%
  have first-byte latency above 200 ms.
- The paper analyses how many concurrent requests are needed to reach the available
  bandwidth on 100 Gbit/s instances.
- AnyBlob, a download manager built on io_uring (MPL-2.0), aims to maximize throughput
  while minimizing CPU usage.
- **Reported (author-reported).** Umbra with AnyBlob and **no caching** is comparable to
  cloud warehouses that cache on local SSD.
- **Lesson.**
  - **Cold-tier segment layout should target column chunks of about 8-16 MiB for scans**,
    plus separately fetchable small index and footer blocks of about 1 MB or less
    (LogCloud's latency-bound regime).
  - Use hedged GETs and high concurrency.
  - Use an io_uring-based async fetcher in Rust.
  - MPL-2.0 is file-level copyleft, so check before reusing AnyBlob code.

### 3.8 Recent observability-specific research (2019-2025)

- **[P39] Mach (CIDR 2022).** The predecessor of Loom: a pluggable metrics storage engine.
  Preliminary claims: about 10x write and 3x read throughput versus widely used
  alternatives (author-reported, abstract). [P40] is its VLDB 2024 demo.
- **[P41] FishStore (SIGMOD 2019; secondhand).** A FASTER-log-based ingest store with
  "predicated subset function" (PSF) indexes chaining matching records. Loom shows PSFs
  need the exact predicate in advance and that FishStore has no time index [P1].
- **[P42] Lindorm TSDB (PVLDB 2023; abstract only).** Alibaba's cloud-native distributed
  TSDB for massive active metric counts. Claims better write and query performance than
  two popular open-source TSDBs, plus in-SQL ML functions. Unverified beyond the abstract.
- **[P43] Mint (ASPLOS 2025; abstract excerpts).** Rather than sample-or-drop ("1 or 0"),
  Mint captures *all* requests:
  - it parses traces into **patterns (commonality)** and **parameters (variability)**;
  - it attaches metadata of all traces to patterns via Bloom filters;
  - it keeps only valuable parameters.

  Reported overheads fall to an average of 2.7% for one metric (the metric's name was cut
  off in the excerpt we read; probably storage) and 4.2% for network overhead
  (author-reported, abstract).

  **Lesson:** trace data compresses like logs: span "templates" (service, operation,
  attribute keys) plus variables. Pattern-level storage plus per-pattern trace-ID filters
  is a promising cold-tier trace layout.
- **[P44] Tracezip (arXiv 2025; venue unverified).** A Span Retrieval Tree deduplicates
  redundant span data between services and the backend, implemented inside the
  OpenTelemetry Collector. One summary mentions up to 43% additional gains when combined
  with standard compressors; that figure is **unverified**, and we did not read it in the
  paper.
- **[P45] TSM-Bench (PVLDB 2023; secondhand).** A benchmark of TSDBs for monitoring. Loom
  uses it to justify InfluxDB and ClickHouse as the strongest write-intensive TSDB
  baselines.
- **[P46] ClickHouse (PVLDB 2024; secondhand)** and **[P47] Hindsight (NSDI 2023;
  secondhand)** are cited in Loom. Hindsight implements retroactive sampling of edge-case
  traces.

---

## 4. Thematic synthesis

How the techniques reviewed above map onto our target architecture (details in 4.1-4.5):

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  otlp["OTLP ingest<br/>sharded single<br/>writers<br/>P1, P3"] --> wal["WAL<br/>fsync policy knob<br/>P1, P3, P4, P31"]
  otlp --> hot["Hot tier<br/>chunks + summaries<br/>Gorilla codec, P1,<br/>P4"]
  hot -->|"seal"| warm["Warm: sealed<br/>segments<br/>per-segment indexes,<br/>ALP, FSST<br/>P5, P23-P26"]
  warm -->|"tiered compaction"| warm
  warm -->|"upload"| cold["Cold: object storage<br/>8-16 MiB scans,<br/>hedging<br/>P2, P38"]
  q["Queries"] -.->|"progressive narrowing"| hot
  q -.-> warm
  q -.-> cold
```

### 4.1 Write path

1. **Keep per-record work O(1) and index-free.**
   - Loom's Figure 2 shows TSDB index maintenance growing to about a quarter of a 16-core
     box at 1.4M rec/s.
   - Loom itself sustains about 8-9M small rec/s on one core by appending and updating
     counters [P1].
   - CLP, LogCloud and LogGrep all build their expensive structures (dictionaries,
     FM-indexes, Capsules) *off* the ingest path [P2, P26, P28].
   - **Design rule:** the ingest path does decode OTLP -> append to WAL -> append to the
     active chunk -> update chunk summary counters. Nothing else.
2. **Amortize per chunk.** Seal fixed-size chunks and publish their summaries atomically.
   Scan the active chunk instead of sharing a mutable index with readers [P1].
3. **Single writer per shard; lock-free snapshot readers** [P1]. Gorilla uses a similar
   copy-the-vector trick for scans [P4]. Scale ingest by **sharding** across cores, by
   resource or tenant hash, as in Monarch's lexicographic target sharding [P3]. Do not use
   multiple writers on one log.
4. **Durability is a knob, not a given.**
   - Loom: none.
   - Gorilla: a 64 kB buffered log that "is not a WAL."
   - Monarch: best-effort recovery logs.
   - Procella: a WAL plus best-effort buffer checkpoints.

   Telemetry systems routinely trade seconds of data for throughput. We should offer
   `fsync` per batch, per interval, or none, and **measure the cost**, unlike Loom's
   RocksDB baseline, which disabled the WAL [P1].
5. **Two parallel paths.** Write to the durable WAL *and* the queryable buffer at the same
   time; the compacted segment later replaces both [P31].
6. **Sharing within a resource.** Share timestamp sequences and resource attributes across
   series of the same resource [P3]. OTLP batches already group data by resource.

The resulting ingest path (items 1, 2 and 5):

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
  dec["Decode OTLP"] --> wal["Append to WAL"]
  dec --> chunk["Append to active<br/>chunk"]
  chunk --> sum["Update chunk<br/>summary counters"]
  sum -->|"chunk full"| seal["Seal chunk,<br/>publish summary<br/>atomically"]
  seal --> segm["Compacted segment<br/>later replaces WAL +<br/>buffer"]
```

### 4.2 Indexing

| Layer | Structure | Granularity | Precedent |
|---|---|---|---|
| Global or tenant | Segment catalog (1) | segment | Monarch FHI [P3], NEXT global index [P5] |
| Time | Sparse time -> chunk or row-group map (possibly piecewise-linear) | chunk | Loom timestamp index [P1], learned-index special case [P10] |
| Value summaries | Per-chunk zone maps, plus **per-bin histograms** (2) | chunk | Loom chunk index [P1], SMA/imprints [P19, P20] |
| Membership | Binary fuse / xor filters (3) | segment or row group | [P16-P18], sized per Monkey [P7] |
| Postings | Roaring bitmaps for low/medium-cardinality attributes | row group | [P11-P13], Druid/Pinot [P34, P35] |
| Strings | Dictionary -> segment lists; optional infix index (4) | segment, about 1 MB blocks | CLP [P26], LogCloud [P2], Monarch [P3] |
| Adaptive | Query-driven sidecar indexes on sealed segments | segment | Database cracking [P14] |

Notes:

1. The catalog holds time range, resource summary, and trigram/attribute fingerprints.
2. Histograms keep count/min/max/sum/time range per bin, for latency, duration, status.
3. For trace ID, span ID and high-cardinality attributes.
4. FM-index or trigram index for infix search, cold tier only.

Key principles:

- **Sparse beats dense for telemetry** [P1, P26].
- **Chunk-level summaries with histograms** answer many aggregate queries without touching
  data [P1].
- **Every index is immutable and born with its segment** [P5].
- **Indexes can be built late** [P2, P14].

### 4.3 Compression

- **Metrics.**
  - Hot tier: Gorilla delta-of-delta + XOR, streaming [P4].
  - Sealed segments: ALP (vectorized, about 24-49% better ratios than the XOR family,
    author-reported) [P23], with Chimp128 as an alternative [P21].
  - Elf has a good ratio but is much slower [P22, P23].
- **Strings.**
  - Dictionary + RLE for low cardinality.
  - **FSST** for high-cardinality values and bodies, which keeps random access [P24].
  - **Template extraction** (CLP, LogGrep, muSlope, LogLite) for log bodies, at seal or
    compaction time [P26-P28, P30].
- **Traces.** Treat spans like semi-structured logs: patterns plus variables [P43, P44].
  IDs are incompressible random bytes, so store them fixed-width and rely on filters.
- **Format.** BtrBlocks-style cascading, sample-selected encodings per column chunk [P25].
  Optional zstd outer layer only for network-bound cold reads. Avoid large opaque
  compression blocks that prevent skipping, an argument ALP makes against 256 KB zstd
  blocks [P23].

### 4.4 Query

- **Progressive narrowing**: catalog -> time index -> chunk summaries -> filters/postings
  -> data, with the unsealed tail always scanned [P1, P2, P31].

  ```mermaid
  %%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
  flowchart LR
    cat["Segment catalog"] --> tix["Time index"]
    tix --> cs["Chunk summaries"]
    cs --> fp["Filters / postings"]
    fp --> data["Data"]
    tail["Unsealed tail<br/>always scanned"] --> data
  ```

- **Aggregates from metadata**: per-chunk counts, sums, min/max and histogram bins give
  exact answers for fully covered chunks and bounded scans for partial chunks [P1].
  Percentiles: find the bin via the CDF, then scan only chunks containing that bin [P1].
- **Bounded-resource operators** for on-host or co-located deployment: constant memory,
  single-threaded per query, as in Loom [P1]. A separate full engine (DataFusion-class)
  handles heavy analytics. That is our inference; the engine choice belongs to separate
  research.
- **Sampling-aware aggregation**: store per-record sample rates and compensate in queries
  [P33].
- **Freshness contract**: a queryable watermark per tenant [P32]. Loom's snapshot
  linearization semantics are a concrete reference [P1].

### 4.5 Tiering

- **Hot tier.** Memory chunks with a WAL. Bounded memory via double-buffered blocks [P1].
- **Warm tier.** Sealed, compressed, immutable segments on local NVMe, with per-segment
  indexes [P5, P26].
- **Cold tier.**
  - Object storage, with segments laid out for about 8-16 MiB scan requests and <=1 MB
    index/footer blocks [P2, P38].
  - Locally cached headers/footers, templates and FM-index metadata [P2, P31].
  - Hedged requests and high concurrency [P38].
  - Asynchronous index building after upload, plus a scan of the not-yet-indexed tail
    [P2].
- **Compaction.** Lazy-leveling-like: tier within time partitions and level only on the
  final cold rewrite [P8]. Merge only when it improves sort order or fixes small-file
  fragmentation [P1, P6].
- **Retention.** Drop whole time-partitioned objects, which avoids WiscKey-style GC
  complexity [P9].

---

## 5. Open questions / unverified claims

1. **Loom durability and the ingest-throughput comparison.**
   - Loom does not fsync (`sync_all` is commented out in `storage2.rs`), and its RocksDB
     baseline disables the WAL.
   - *Open:* how much of Loom's ingest advantage survives once we require group-commit
     durability? This must be measured in our Phase 1 benchmarks.
2. **Loom's code license.** Neither `fsolleza/loom` nor the AE repo has a license (checked
   via the GitHub API, 2026-11). Treat the code as all-rights-reserved and re-implement
   from the paper. Contacting the authors is an option.
3. **Loom figure inconsistency.**
   - The intro and Section 6.1 text say InfluxDB drops 38-93%, and the Figure 11 table
     values (38.2-92.8%) agree; the caption says "38-97%".
   - The AE README says InfluxDB "1.7.1" in one place and checks out `v1.7.10` in another.
4. **LogCloud per-query latencies.** We could not extract the results pages (pp.
   2367-2369) of the VLDB PDF. Only the abstract and introduction figures (<10 s, <10%
   storage, >10x TCO) are quoted.
5. **NEXT.** Only the abstract and introduction were read, because the ACM PDF was blocked
   by bot protection. The "two optimization strategies" and all quantitative results are
   **unverified**.
6. **Gorilla on OTLP metrics.** The 1.37 bytes/point and "96% of timestamps in 1 bit"
   figures come from Facebook ODS data with fixed intervals. Their validity for OTLP push
   metrics with jitter is **unverified**.
7. **ALP's DuckDB claim.** That DuckDB deprecated Chimp128 and Patas in favour of ALP
   comes from the ALP repository README and a fork's README; we did not verify it in
   DuckDB's source.
8. **BtrBlocks quantitative results** were not read (abstract only).
9. **Monarch's DOI** as registered at Crossref (`10.14778/3181-3194`) is irregular. Cite
   by URL.
10. **FSST issue number.** Crossref says PVLDB 13(12); the PDF footer says 13(11).
11. **Papers verified only through Loom's bibliography** (their metadata is secondhand):
    - SMA [P19]
    - Column Imprints [P20]
    - FishStore [P41]
    - TSM-Bench [P45]
    - ClickHouse VLDB 2024 [P46]
    - Hindsight [P47]
12. **Venue metadata not verified:**
    - Ribbon filter [P18] (arXiv only);
    - Tracezip [P44] (arXiv only);
    - the extended LogGrep journal version [P28];
    - Loghub's ISSRE 2023 venue (from the repo description) [P29];
    - LogLite's final PVLDB DOI [P30];
    - the SPE volumes and pages for [P11] and [P13].
13. **Loghub license.** "Free for research or academic work" with attribution. Commercial
    or benchmark redistribution terms are unclear and need a legal check before we ship
    benchmarks that bundle it.
14. **Monkey's cost model for object storage.** Whether filter allocation should be
    inverted for object-storage tiers, where a false positive costs an S3 GET, is our
    hypothesis and has not been studied in the cited work.
15. **Missing literature to search in a follow-up pass:**
    - trace-specific storage engines with trace-ID-first layouts (we found none in top
      venues during this pass);
    - quantitative studies of OTel data characteristics (attribute cardinality, span
      sizes);
    - exponential-histogram compression;
    - follow-ups to ALP (for example FastLanes-based formats);
    - VLDB, SIGMOD and CIDR 2026 papers that may have appeared after the indexes we
      searched were crawled.
16. **No independent reproductions** were found for any paper in this review. All
    performance numbers are author-reported.
