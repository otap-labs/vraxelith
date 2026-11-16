# Competitive Analysis, Market Gaps, Licensing, and OTLP Server Obligations

**Phase:** 0 (research) | **Snapshot date:** 2026-11-13/14 |
**Bibliography:** [`references.md`](./references.md)

## TL;DR

- **Landscape (Section 0, Part 1):** both permissive (ClickHouse, VictoriaMetrics, GreptimeDB,
  Quickwit, InfluxDB 3 Core) and AGPL (Loki/Tempo/Mimir, OpenObserve, Parseable) products
  already cover logs, metrics and traces.
- **Best differentiation candidates (Part 2):** faithful OTel data-model semantics (G1) and fast
  trace-by-ID on cheap storage (G2). Object storage (G5), "unified signals", "built in Rust" and
  "SQL + PromQL" are table stakes, not moats.
- **Benchmarks:** there is no independent, maintained OTel-native benchmark across all three
  signals. Every OTel-specific comparison found is vendor-authored ([C20], [C47], [C57]).
- **Licensing (Part 3):** options only; the owner decides. A permissive license alone does not
  differentiate. Any later relicensing needs copyright control (decide CLA vs DCO with the license).
- **Dependencies (Section 3.4):** no candidate crate forces copyleft; obligations are attribution
  and NOTICE files. Pin `ring` >= 0.17.10. Do not copy Loom code (no license) [C94].
- **OTLP (spec 1.11.1):** `tonic` defaults to 4 MiB (spec recommends 64 MiB) and `prost` rejects
  invalid UTF-8 (spec says replace with U+FFFD). Use partial success only for permanent rejections.

## Contents

- [Conventions](#conventions)
- [0. Snapshot of the landscape](#0-snapshot-of-the-landscape-as-of-2026-11-14)
- [Part 1 - Competitive analysis](#part-1---competitive-analysis) (Sections 1.1-1.21, 1.24)
- [Part 2 - Market gaps](#part-2---market-gaps-where-a-rust-native-otel-first-database-could-be-differentiated)
  (G1-G9)
- [Part 3 - Licensing guidance](#part-3---licensing-guidance-options-only-decision-belongs-to-the-owner)
  (Sections 3.1-3.4)
- [OTLP server obligations](#otlp-server-obligations-otlp-spec-1111) (A-E)
- [Open questions](#open-questions--items-to-re-verify-before-decisions)

## Conventions

- `[Cn]` cites an entry in the bibliography. Every factual claim should have a citation. Where it
  doesn't, it carries one of the markers below.
- Evidence markers:

  | Marker | Meaning |
  |---|---|
  | **VR** | Vendor-reported: published by a vendor about its own product, or a vendor-designed benchmark |
  | **IND** | Independently run or third-party measurement |
  | **IND\*** | Third-party, but commissioned or funded by an interested party |
  | **[UNVERIFIED]** | Plausible but not confirmed against a primary source in this pass. Re-check before relying on it |

- **Licenses:** unless stated otherwise, the SPDX identifier GitHub reports for the repository's
  default branch on 2026-11-14 [C117]. When GitHub reports `NOASSERTION`, I read the LICENSE file
  directly.
- **No prices have been estimated.** The few prices quoted come from the vendor's own pricing
  page. All others are omitted on purpose: pricing pages change often and many aren't public.
- **Scope limits:** this is a desk review of public sources. I did **not** run any benchmark
  myself. Sections marked "strengths/weaknesses" are analytical judgments built from the cited
  facts and are labeled as such.

---

## 0. Snapshot of the landscape (as of 2026-11-14)

| Product | Primary signals | Impl. language | Storage substrate | Current license (SPDX) | Latest stable release seen [C117] |
|---|---|---|---|---|---|
| ClickHouse | general OLAP; used for logs/traces/metrics | C++ | MergeTree parts on local disk / object storage; SharedMergeTree in Cloud | Apache-2.0 [C10] | v26.10.4.207-stable (2026-11-13) |
| ClickStack / HyperDX UI | logs, traces, metrics, session replay | TypeScript (UI) | ClickHouse | UI: MIT [C21]; ClickHouse + OTel Collector: Apache-2.0 [C16] | @hyperdx/app 2.45.0 (2026-11-14) |
| Grafana Loki | logs | Go | label index (TSDB) + chunks in object storage; new "dataobj" columnar format | AGPL-3.0 [C117] | v3.7.10 (2026-11-13) |
| Grafana Tempo | traces | Go | Parquet blocks in object storage; Kafka in microservices mode (3.x) | AGPL-3.0 | v3.1.1 (2026-10-21) |
| Grafana Mimir | metrics (Prometheus) | Go | Prometheus TSDB blocks in object storage; Kafka "ingest storage" | AGPL-3.0 | mimir-3.2.5 (2026-11-13) |
| Prometheus | metrics | Go | local TSDB (WAL + 2h blocks) | Apache-2.0 | v3.16.0 (2026-11-05) |
| VictoriaMetrics | metrics | Go | own LSM-like storage on local disk | Apache-2.0 | v1.156.0 (2026-11-09) |
| VictoriaLogs | logs | Go | own columnar per-field storage + bloom filters, local disk | Apache-2.0 | v1.54.0 (2026-11-13) |
| VictoriaTraces | traces | Go (VictoriaLogs storage) | VictoriaLogs `logstorage` | Apache-2.0 | v0.13.0 (2026-11-05) |
| GreptimeDB | metrics, logs, traces | Rust | Mito LSM engine, Parquet SSTs on local/object storage | Apache-2.0 | v1.3.1 (2026-11-13) |
| OpenObserve | logs, metrics, traces, RUM | Rust (+TS UI) | Parquet on object storage (DataFusion) | AGPL-3.0 | v1.1.2 (2026-10-20); 1.2.0-rc2 |
| Quickwit | logs, traces (search) | Rust | tantivy "splits" on object storage + metastore | Apache-2.0 (since 2025-01) | v0.9.3 (2026-10-22) |
| SigNoz | APM: traces, logs, metrics | Go/TS | ClickHouse | MIT + proprietary `ee/` (note 1) | v0.150.0 (2026-11-13) |
| Uptrace | APM: traces, logs, metrics | Go | ClickHouse + PostgreSQL metadata | AGPL-3.0 | v2.1.0-rc.3 (pre-release, 2026-11-12) |
| Elasticsearch | search; logs (logsdb) | Java | Lucene segments | Triple license (note 2) | (not queried) |
| OpenSearch | search; logs | Java | Lucene segments | Apache-2.0 | (not queried) |
| Apache Pinot / StarTree | real-time OLAP | Java | segments on servers; deep store; StarTree tiered storage | Apache-2.0 | release-1.6.0 (2026-10-23) |
| Apache Druid / Imply | real-time OLAP | Java | segments; deep storage | Apache-2.0 | druid-38.0.0 (2026-10-01) |
| InfluxDB 3 (Core) | metrics/events time series | Rust | Parquet on object storage or local disk (FDAP) | MIT OR Apache-2.0 (dual files) [C88] | v3.12.2 (2026-11-02) |
| Parseable | logs, metrics, traces | Rust | Parquet on object storage (DataFusion) | AGPL-3.0 | v3.2.6 (2026-10-26) |
| Axiom | events, logs, traces, metrics (SaaS) | n/a (proprietary) | proprietary columnar formats in object storage | proprietary (SDKs MIT, e.g. axiom-go) | n/a |
| Honeycomb | events/traces (SaaS) | n/a (proprietary) | "Retriever" column store, local disk + S3 | proprietary | n/a |
| Loom (research) | high-frequency host telemetry | Rust | hybrid log + sparse chunk indexes | **no license file** [C94] | prototype |

Notes:

1. SigNoz: MIT outside `ee/` + proprietary `ee/` (GitHub: NOASSERTION).
2. Elasticsearch: AGPL-3.0-only OR SSPL-1.0 OR Elastic-2.0 (x-pack: Elastic-2.0)
   (GitHub: NOASSERTION).

### Landscape by license

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    perm["Permissive<br/>(Apache-2.0 / MIT)"]
    agpl["AGPL-3.0"]
    mixed["Mixed /<br/>source-available"]
    prop["Proprietary SaaS"]
    nolic["No license file"]
    permList["ClickHouse,<br/>ClickStack UI,<br/>Prometheus,<br/>VictoriaMetrics /<br/>Logs / Traces,<br/>GreptimeDB,<br/>Quickwit, InfluxDB 3<br/>Core, OpenSearch,<br/>Pinot, Druid"]
    agplList["Loki, Tempo, Mimir,<br/>OpenObserve,<br/>Parseable, Uptrace"]
    mixedList["Elasticsearch (AGPL<br/>/ SSPL / ELv2),<br/>SigNoz (MIT +<br/>proprietary ee/)"]
    propList["Axiom, Honeycomb"]
    loomNode["Loom (research<br/>prototype)"]
    perm --> permList
    agpl --> agplList
    mixed --> mixedList
    prop --> propList
    nolic --> loomNode
```

### Who builds on whom

Shared engines and forks named in Part 1:

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    ch["ClickHouse"]
    clickstack["ClickStack"]
    signoz["SigNoz"]
    uptrace["Uptrace"]
    vl["VictoriaLogs<br/>logstorage"]
    vt["VictoriaTraces"]
    cortex["Cortex"]
    mimir["Mimir"]
    es["Elasticsearch"]
    os["OpenSearch"]
    tantivy["tantivy"]
    qw["Quickwit"]
    o2["OpenObserve"]
    df["DataFusion + Arrow +<br/>Parquet"]
    greptime["GreptimeDB"]
    influx["InfluxDB 3"]
    parseable["Parseable"]
    clickstack -->|"stores in"| ch
    signoz -->|"stores in"| ch
    uptrace -->|"stores in"| ch
    vt -->|"built on"| vl
    mimir -->|"fork of"| cortex
    os -->|"fork of"| es
    qw -->|"built on"| tantivy
    o2 -->|"uses"| tantivy
    o2 -->|"uses"| df
    greptime -->|"uses"| df
    influx -->|"uses"| df
    parseable -->|"uses"| df
```

---

## Part 1 - Competitive analysis

Each entry follows the same template:

1. Workloads
2. Architecture
3. License (and history)
4. Business model
5. Deployment
6. Strengths / Weaknesses (analysis)
7. Public benchmarks

### 1.1 ClickHouse (and ClickStack / HyperDX)

- **Workloads:** General real-time OLAP. ClickHouse Inc. explicitly markets it for observability
  "wide events", meaning logs, traces, metrics, and session replay stored together [C15].
- **Architecture:** ClickHouse is a columnar DBMS built on the MergeTree family of table engines
  [C11]:
  - Inserts create immutable "parts" sorted by `ORDER BY`. Background merges combine parts.
  - A sparse primary index (one mark per granule, default 8192 rows) and optional data-skipping
    indexes (minmax, bloom_filter, ...) prune granules.
  - Columns are compressed with per-column codecs (e.g., `Delta`, `ZSTD`).
  - Vectorized query execution.
  - The open-source distribution replicates with ReplicatedMergeTree.
  - ClickHouse Cloud uses **SharedMergeTree**, which "powers ClickHouse Cloud" on shared object
    storage [C12][C13]. It is documented only under Cloud features. I found no evidence that it
    ships in the OSS build; treat as Cloud-only (inferred from [C12][C13]).
  - Native inverted "text" indexes for full-text search became **GA on 2026-03-10** [C19]. The
    older implementation was deprecated [C19].
- **ClickStack** (announced 2025-05-29 [C15]) bundles three components (diagram below):
  - an OpenTelemetry Collector for ingestion;
  - ClickHouse for storage/query;
  - the HyperDX UI.
  - The standard OSS deployment also uses MongoDB for app state such as dashboards and alerts
    [C16].
- **OTel schema (ClickHouse exporter):** the OTel Collector's ClickHouse exporter defines the
  de-facto OTel schema.
  - Default traces table: `ORDER BY (ServiceName, SpanName, toDateTime(Timestamp))`.
  - Attributes in `Map(LowCardinality(String), String)`, plus a `bloom_filter` skip index on
    `TraceId` [C22].
  - Trace-by-ID uses a separate `*_trace_id_ts` lookup table ordered by `TraceId` [C23].
  - A JSON-typed variant (`traces_json_table.sql`) also exists.
  - Exporter stability: traces/logs **beta**, metrics **alpha**, profiles **development** [C25].

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    otel["OpenTelemetry<br/>Collector<br/>(ingestion)"] --> ch["ClickHouse<br/>(storage / query)"]
    ui["HyperDX UI"] -->|"queries"| ch
    ui -->|"app state"| mongo["MongoDB<br/>(dashboards, alerts)"]
```

- **License:** ClickHouse is **Apache-2.0** [C10]. HyperDX/ClickStack UI is **MIT** [C21][C16].
  I found no evidence of a license change for ClickHouse.
- **Business model:**
  - ClickHouse Cloud (managed).
  - Managed ClickStack (beta, 2026-02-04) is "priced on infrastructure, not events" [C17].
  - "ClickStack Cloud" (serverless) was announced in private preview on 2026-05-27 [C18].
  - HyperDX was acquired on 2025-03-13 [C14].
- **Deployment:** Self-hosted (single node -> cluster), ClickHouse Cloud, Managed ClickStack. An
  embedded/in-process variant exists via **chDB** (Apache-2.0, "in-process OLAP SQL Engine
  powered by ClickHouse") [C24].
- **Strengths (analysis):**
  - Very mature vectorized engine with broad SQL.
  - Strong compression and broad ecosystem.
  - A permissive license plus a large community.
  - Now a full OTel stack with UI.
  - Full-text index closes a long-standing gap with search engines.
- **Weaknesses (analysis):**
  - The OTel schema is the exporter's, not the database's. The default map schema stringifies
    attribute values (OTel `AnyValue` types for int/double/bool/array/kvlist are lost) [C22].
  - Trace-by-ID needs an auxiliary table/materialized view plus bloom filters [C23].
  - Operating replicated ClickHouse (Keeper, merges, part counts) is non-trivial.
  - The cloud-native storage engine isn't in OSS [C12][C13].
  - C++ codebase (not a weakness per se, but not directly reusable by a Rust project).
- **Benchmarks:**
  - *ClickBench* (maintained by ClickHouse Inc.; dataset/README license **CC BY-NC-SA 4.0**)
    [C96][C97]:
    - 43 queries on a single flat web-analytics table; reproducible by scripts.
    - ClickHouse itself acknowledges that "focusing on a specific subset of workloads may give an
      advantage to the systems that specialize in those workloads" [C96].
    - -> Vendor-maintained, open methodology, accepts third-party PRs. Treat as
      **VR-maintained but reproducible**.
  - *JSONBench* (1B Bluesky events; maintained by ClickHouse Inc.) has been folded into
    ClickBench. The old repo is "no longer maintained" [C98]. JSONBench explicitly excludes
    search, point lookups, and load time [C98].
  - *ClickHouse vs Elasticsearch on OTel logs (up to 50B rows)*: ClickHouse reports **2-6x
    faster** query runtimes and ~16x compression of OTel logs, with scripts published [C20].
    **VR.**

### 1.2 Grafana Loki

- **Workloads:** Log aggregation designed around "index labels, not content".
- **Architecture:**
  - Index files (TSDB, or legacy BoltDB) and compressed **chunks** are both stored in object
    storage via the "index shipper" [C28].
  - Queries select streams by labels, then brute-force filter chunk contents.
  - Loki 3.0 (2024-04) added native OTLP ingestion, structured metadata, and **bloom filters
    (experimental)** [C29][C30]. Bloom filters are still labeled *Experimental* in current docs
    [C30].
  - A new columnar container format, **`dataobj`**, stores logs, stream metadata, and indexes as
    typed columns in object storage [C31]. Its production status was not determined
    [UNVERIFIED].
  - OTLP mapping by default [C32]:
    - A fixed list of ~17 resource attributes become index labels (default limit of 15 index
      labels).
    - Other resource/scope/log attributes are copied into *structured metadata* on every log
      line.
    - Non-string bodies are **stringified**.
- **License:** **AGPL-3.0**. Relicensed from Apache-2.0 on 2021-04-21 along with Grafana and
  Tempo. "Plugins, agents, and certain libraries" remain Apache-2.0 [C26].
- **Business model:** Grafana Cloud (SaaS) and Grafana Enterprise Logs (GEL, self-managed
  commercial; versioning aligned with Loki 3.0) [C29].
- **Deployment:** Monolithic, simple-scalable, or microservices; object storage required for
  scale [C28].
- **Strengths (analysis):**
  - Cheap ingest and storage because there's no full-text index.
  - Native object storage.
  - Huge install base.
  - Tight Grafana integration.
- **Weaknesses (analysis):**
  - Needle-in-haystack queries over high-cardinality fields (trace_id, user_id) depend on brute
    force or experimental blooms [C30].
  - The OTel -> label mapping is lossy and policy-driven [C32].
  - AGPL limits OEM embedding.
- **Benchmarks:**
  - No Grafana-published apples-to-apples benchmark found.
  - Third parties include Loki in comparisons: VictoriaMetrics' 2026-10-29 study (**VR** for
    VictoriaLogs) reports Loki ingested fastest but used ~14x more memory at 40k lines/s [C47].

### 1.3 Grafana Tempo

- **Workloads:** Distributed tracing at scale, with trace-by-ID and TraceQL search.
- **Architecture:**
  - Spans are converted into an **Apache Parquet** schema and flushed to object storage.
    Queries are by trace ID or TraceQL [C33].
  - **Tempo 3.0** (v3.0.0 released 2026-05-28 [C34]) decouples read and write paths. In
    microservices mode, distributors write to a **Kafka-compatible log**, which acts as a
    durable WAL. Separate components then consume it:
    - **block-builders** build Parquet blocks;
    - **live-stores** serve recent data;
    - **metrics-generators** derive metrics.
  - Monolithic mode skips Kafka and pushes in-process [C33].

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    dist["Distributors"] --> kafka["Kafka-compatible log<br/>(durable WAL)"]
    kafka --> bb["block-builders"]
    kafka --> ls["live-stores<br/>(recent data)"]
    kafka --> mg["metrics-generators"]
    bb --> obj["Parquet blocks<br/>in object storage"]
```

*Tempo 3.x microservices mode [C33]. Monolithic mode skips Kafka.*

- **License:** **AGPL-3.0** since the 2021 relicensing [C26].
- **Business model:** Grafana Cloud Traces and Grafana Enterprise Traces [UNVERIFIED product
  name in this pass].
- **Deployment:** Monolithic or microservices (Kafka required in microservices mode for 3.x)
  [C33].
- **Strengths (analysis):**
  - Object-storage-native, columnar (Parquet) with an open format.
  - TraceQL.
  - Mature at very large scale inside Grafana Cloud.
- **Weaknesses (analysis):**
  - Kafka is a hard dependency for scaled-out 3.x deployments [C33].
  - Trace-by-ID on cold data depends on object-storage round trips.
  - AGPL.
- **Benchmarks:** No public cross-vendor benchmark found.

### 1.4 Grafana Mimir

- **Workloads:** Horizontally scalable, multi-tenant, long-term Prometheus metrics.
- **Architecture:**
  - A fork of CNCF Cortex [C27].
  - Uses Prometheus TSDB blocks in object storage, a split-and-merge compactor, and query
    sharding [C27][C37].
  - Since **Mimir 3.0** (released 2025-10-31 [C36]), **ingest storage**, where Kafka sits
    between distributors and ingesters, is "stable and the preferred architecture" [C35].
- **License:** **AGPL-3.0** from launch on 2022-03-31 [C27]. It was created as AGPL partly
  because Grafana didn't want to contribute those features to Apache-2.0 Cortex [C27].
- **Business model:** Grafana Cloud Metrics and Grafana Enterprise Metrics (GEM) [C27].
- **Strengths (analysis):** Proven at extreme scale; PromQL compatibility.
- **Weaknesses (analysis):** Operational complexity (many components plus Kafka); metrics-only;
  AGPL.
- **Benchmarks:**
  - Grafana load-tested **1 billion active series** in one tenant on ~1,500 replicas / ~7,000
    cores / 30 TiB RAM, with a k6 script published [C37]. **VR** (2021 test, published 2022).
  - VictoriaMetrics' `prometheus-benchmark` can target Mimir [C100] (see Section 1.24).

### 1.5 Prometheus

- **Workloads:** Pull-based metrics monitoring and alerting; the de-facto standard.
- **Architecture:**
  - Local TSDB with an in-memory head block plus WAL, persisted as 2-hour blocks that get
    compacted [C38].
  - Single node. Durability and scale-out come from remote write.
  - **Prometheus 3.0** (2024-11-14) added a native **OTLP metrics receiver** at
    `/api/v1/otlp/v1/metrics` and UTF-8 metric/label names, with translation strategies for OTel
    names [C39].
  - Native ingestion of OTel **delta temporality** is still an in-progress epic as of 2026-11. A
    primitive feature-flagged path exists [C40].
- **License:** **Apache-2.0**; CNCF graduated [UNVERIFIED in this pass: CNCF status].
- **Business model:** None (community project). Vendors monetize compatible backends.
- **Strengths (analysis):** Ubiquity, PromQL, and the ecosystem.
- **Weaknesses (analysis):**
  - Not designed for logs/traces.
  - Single node.
  - OTel semantics require translation: name escaping/suffixes and delta support are in flux
    [C39][C40].

### 1.6 VictoriaMetrics / VictoriaLogs / VictoriaTraces

- **Workloads:**

  | Product | Signal | Notes |
  |---|---|---|
  | VictoriaMetrics (VM) | Prometheus-compatible metrics | |
  | VictoriaLogs (VL) | logs | |
  | VictoriaTraces (VT) | traces | First tag v0.1.0 on 2025-07-28 [C117]; OTLP/gRPC in v0.5.0 (2025-11-08) [C46] |

- **Architecture:**
  - Single-node and cluster versions for each [C41][C43][C45].
  - VL indexes all fields automatically and supports full-text search [C44]. It uses per-field
    columnar storage with **bloom filters instead of a full inverted index**. Per
    VictoriaMetrics' own blog, this keeps ingest and storage cheap at the cost of slower
    searches for common words [C47].
  - VT is built on VL's `logstorage` (its changelog tracks VL dependency upgrades) [C46].
  - VT's changelog notes a fix so that a search for a **non-existent trace ID** stops at the
    retention boundary [C46]. This suggests trace-by-ID can degrade to a scan across time
    partitions (inference).
  - Primary storage is local disk; S3 is a reader-tunable "high-latency storage" option per the
    VL flags docs [C43] [partially verified].
- **License:** **Apache-2.0** for VM, VL, and VT [C117]. VM's single-node version was
  open-sourced 2019-05-22 [C42].
- **Business model:** Open-core. "Enterprise releases" with additional features under a
  commercial license, plus enterprise support [C43][C48]. Managed VictoriaMetrics Cloud
  [UNVERIFIED detail].
- **Strengths (analysis):**
  - Very low resource usage claims.
  - Single static binaries.
  - Permissive license.
  - A consistent family across the three signals.
- **Weaknesses (analysis):**
  - Go, not Rust.
  - Logs/traces model is "flat string fields": VL converts nested JSON, numbers, and booleans to
    strings [C44], which is lossy for OTel `AnyValue`.
  - Object storage is not the primary tier.
  - VT is young (0.x).
- **Benchmarks:**
  - VictoriaMetrics' **structured-log ingestion benchmark** (2026-10-29) compares VL vs Loki,
    Elasticsearch, OpenSearch, SigNoz, and ClickStack, with a public repo [C47]. **VR.**
    Reported numbers:
    - ~120k lines/s;
    - 2.5x Elasticsearch's rate with 4.7x less disk;
    - Loki faster at ingest but ~14x more RAM at 40k lines/s.
  - `prometheus-benchmark` (VM-maintained, MIT) [C100].

### 1.7 GreptimeDB

- **Workloads:** "Unified observability database for metrics, logs, and traces" with SQL and
  PromQL, positioned to replace Prometheus + Loki + Elasticsearch [C49].
- **Architecture:**
  - Rust, built on Apache Arrow, DataFusion, and Parquet. The workspace pins
    `datafusion = 55.1.0` and `arrow`/`parquet = 59.2.0`, with a DataFusion git fork [C54].
  - Default storage engine **Mito**: an LSM tree with WAL (local or Kafka "remote WAL"),
    memtables, and Parquet SSTs on local disk, S3, GCS, or Azure, with a tiered local cache
    [C51][C52].
  - Pruning by time range, row-group statistics, and inverted/skipping/full-text indexes [C51].
  - A **Metric engine** multiplexes many small logical Prometheus tables into wide physical
    tables [C52].
  - v1.0 GA was released 2026-04-08/14 [C49][C50]. It made the "flat" SST format the default and
    added **OTLP partial success for trace ingestion** [C50].
- **License:** **Apache-2.0** since 2022-11 [C117].
- **Business model:** GreptimeDB Enterprise and GreptimeCloud [C49] [details of tiers
  UNVERIFIED].
- **Deployment:** Standalone (single binary) or distributed (frontend/datanode/metasrv)
  [UNVERIFIED component names in this pass].
- **Strengths (analysis):**
  - The closest architectural analogue to what this project contemplates: Rust,
    Arrow/DataFusion, object storage, all three signals, and a permissive license.
- **Weaknesses (analysis):**
  - Relational table model. OTel data is mapped into tables; how faithfully nested `AnyValue`
    is preserved was not evaluated here.
  - LSM + WAL complexity.
  - Only reached 1.0 in April 2026.
- **Benchmarks:** GreptimeDB published JSONBench results claiming leadership on cold queries
  (2025-03-18; v0.13.1+) [C53]. **VR**, though run within ClickHouse-maintained JSONBench
  harness scripts [C53][C98].

### 1.8 OpenObserve

- **Workloads:** Logs, metrics, traces, RUM, pipelines, and LLM observability; marketed as a
  Datadog/Splunk/Elasticsearch alternative [C55].
- **Architecture:**
  - Rust single binary.
  - Writes **Parquet** to object storage as the primary tier, with caching [C55].
  - Workspace dependencies [C55]:
    - DataFusion 55.1, arrow/parquet 59.3, object_store;
    - **tantivy** (for full-text);
    - opentelemetry-proto, tonic;
    - a fork of **Vortex**.
  - "Stateless architecture".
  - Per the project's own FAQ, data is immutable except for retention drops [C55].
- **License:** **AGPL-3.0**. Changed from **Apache-2.0** on 2023-11-26 [C56]. An enterprise
  build exists (commercial) [C55].
- **Business model:** OpenObserve Cloud plus Enterprise (self-hosted) [C55] [tiers/prices not
  verified].
- **Strengths (analysis):** Same broad stack choice as this project (Rust + Arrow + DataFusion +
  Parquet + object storage); a single binary; broad features.
- **Weaknesses (analysis):** AGPL; immutability limits GDPR-style deletes [C55]; marketing
  claims are mostly vendor-run.
- **Benchmarks:**
  - "140x lower storage cost" headline [C55]. **VR.**
  - OpenObserve vs Elasticsearch at 1.1 TB (2026-06-03; repo published) [C57][C58]. **VR.**
    Methodology caveats are visible in the vendor's own report [C57][C58]:
    - Elasticsearch **dropped 62% of documents** due to schema/mapping issues.
    - Elasticsearch was moved to a **larger instance** for later phases.
    - Cost ratios include 3x replication on EBS for Elasticsearch vs single-copy S3 for
      OpenObserve.
  - Treat the headline numbers as illustrative, not as an independent comparison.

### 1.9 Quickwit (acquired by Datadog)

- **Workloads:** Cloud-native search engine for logs and traces (Elasticsearch- and
  Jaeger-compatible APIs) [C62][C64].
- **Architecture** [C64]:
  - Rust, built on **tantivy** (Lucene-like library, MIT).
  - Indexers build immutable **splits** (tantivy index plus a "hotcache") and upload them to
    object storage. Metadata goes to a **metastore** (PostgreSQL or a file on object storage).
  - Stateless **searchers** prune splits by time range and read via the hotcache. Per Quickwit's
    docs, the hotcache lets a split open in under 60 ms even on high-latency storage (**VR**).
  - Control plane and janitor.
  - Kafka/Pulsar/Kinesis sources with exactly-once semantics.
  - v0.9.0 (2026-07-25) made Ingest V2 default and added AWS Lambda leaf-search offload and
    Jaeger v2 [C65]. It notes "Parquet metrics and DataFusion work in the source tree is an
    early prototype ... not a supported 0.9.0 feature" [C65].

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart LR
    src["Kafka / Pulsar /<br/>Kinesis<br/>(exactly-once)"] --> idx["Indexers"]
    idx -->|"upload splits"| obj["Object storage<br/>(tantivy index +<br/>hotcache)"]
    idx -->|"metadata"| meta["Metastore<br/>(PostgreSQL or file<br/>on object storage)"]
    search["Stateless searchers"] -->|"prune by time range,<br/>read via hotcache"| obj
```

- **Acquisition (verified):**
  - Datadog announced the acquisition on **2025-01-09** and stated Quickwit would release "a
    major update under the Apache License 2" [C62].
  - The relicensing commit "Relicense to Apache 2.0 (#5645)" landed **2025-01-23** [C63].
  - The prior license was AGPL-3.0 [C66] (secondary source; consistent with the commit).
  - Development continues: 26 of the last 100 commits since 2025-06 on `main` are from
    `@datadoghq.com` author emails [C117] (my own count of API data).
- **License:** **Apache-2.0** (current) [C117]; AGPL-3.0 before 2025-01-23 [C63][C66].
- **Business model:** Pre-acquisition, Quickwit Inc. sold support/cloud [UNVERIFIED].
  Post-acquisition, Datadog positions it for customers needing logs to stay in their own
  environment [C62].
- **Strengths (analysis):**
  - Permissive Rust codebase.
  - Proven object-storage search design (splits + hotcache).
  - Good reference for a "search-index-on-S3" tier.
- **Weaknesses (analysis):**
  - Roadmap is now controlled by Datadog.
  - Search-oriented; analytics and metrics are weak (metrics work is a prototype [C65]).
- **Benchmarks:** Vendor blog posts exist (e.g., vs Elasticsearch/Loki) but weren't reviewed in
  this pass [UNVERIFIED].

### 1.10 SigNoz

- **Workloads:** OTel-native APM (traces, logs, metrics, exceptions, alerts).
- **Architecture:** OTel Collector(s) write to **ClickHouse**. A Go query service and React
  frontend sit on top [C69]. Dashboards support Query Builder, PromQL, or ClickHouse SQL
  [C69][UNVERIFIED wording].
- **License:**
  - **MIT (Expat)** for code outside `ee/` and `cmd/enterprise/`.
  - Code in those directories is under the **SigNoz Enterprise License** (production use
    requires a subscription) [C67][C68].
  - The `ee/` split was introduced 2022-09-14 [C117]. GitHub reports `NOASSERTION` because of
    this mix.
- **Business model:** SigNoz Cloud (usage-based), BYOC, and enterprise self-hosted support
  [pricing not verified from primary source].
- **Strengths (analysis):** Polished OTel-first APM; permissive core.
- **Weaknesses (analysis):** Storage behavior is inherited from ClickHouse, so SigNoz itself
  isn't a storage innovator; also open-core.
- **Benchmarks:** Included as a target in VictoriaMetrics' log benchmark [C47] (**VR** for VL).

### 1.11 Uptrace

- **Workloads:** OTel APM (traces, metrics, logs).
- **Architecture:** Go server. Telemetry goes to **ClickHouse**, metadata to **PostgreSQL**
  (README requires ClickHouse >= 26.3 and PostgreSQL >= 15) [C70].
- **License history (verified from LICENSE file history)** [C71][C117]:

  | From | License | Commit note |
  |---|---|---|
  | 2021-12-22 (initial commit) | **AGPL-3.0** | |
  | 2021-12-24 | **BSL 1.1** | "chore: more permissive license" |
  | 2023-10-13 | **AGPL-3.0** | "chore: re-license under agpl" |

- **Business model:** Hosted cloud plus self-hosted [details UNVERIFIED].
- **Strengths/weaknesses (analysis):** Similar to SigNoz. Thin storage layer over ClickHouse;
  small team.

### 1.12 Elasticsearch

- **Workloads:** Full-text search, logs/SIEM (Elastic Observability/Security), and vector
  search.
- **Architecture:**
  - Lucene inverted indexes plus columnar doc values, sharded and replicated.
  - **logsdb index mode** (GA 2024-12) reduces log storage "by up to 65%" (**VR**) [C75][C118]
    using:
    - index sorting;
    - synthetic `_source` (reconstructing non-stored values on the fly);
    - better codecs.
- **License history (verified):**

  | When | Change | Source |
  |---|---|---|
  | until 2021 | Apache-2.0 | [C72] |
  | **7.11 (2021)** | Source dual **SSPL 1.0 / Elastic License 2.0**; no Apache-2.0 distribution afterward | [C72] |
  | **September 2024** | **AGPLv3** added as a third option; expected before 8.16 GA | [C72][C76] |
  | current default branch | "AGPL-3.0-only, SSPL-1, and Elastic License 2.0" triple license (note 1) | [C73] |

  1. Some files are Apache-2.0-compatible; **x-pack** is Elastic License 2.0 only [C73].
     Released binaries continue under the Elastic License [C72].

- **Business model:** Elastic Cloud (hosted/serverless), subscriptions for self-managed.
- **Strengths (analysis):** Best-in-class text search and relevance; very mature.
- **Weaknesses (analysis):** High storage/RAM cost for logs historically (logsdb mitigates); JVM
  tuning; license complexity.
- **Benchmarks:**
  - Elastic Rally (vendor tool).
  - Trail of Bits study (**IND\***: requested by AWS) using OpenSearch Benchmark's Big5 workload
    found **OpenSearch 2.17.1 1.6x faster than Elasticsearch 8.15.4** on that workload [C79].
    - Category-level results differ: a secondary summary reports Elasticsearch faster on text
      queries [UNVERIFIED against the full report].
    - Read the full report rather than the headline.
  - ClickHouse's OTel-logs comparison (**VR**) [C20]; OpenObserve's (**VR**, flawed - see
    Section 1.8) [C57].

### 1.13 OpenSearch

- **Workloads:** Same as Elasticsearch, plus observability plugins.
- **Architecture:** Lucene-based fork of Elasticsearch (fork point 7.10.2 [UNVERIFIED in this
  pass]).
- **License:** **Apache-2.0** [C78].
- **Governance:** AWS transferred it to the **OpenSearch Software Foundation** under the Linux
  Foundation on **2024-09-16** [C77].
- **Business model:** Vendor-neutral foundation. Commercial offerings come from AWS (Amazon
  OpenSearch Service) and others [C77].
- **Strengths/weaknesses (analysis):** Permissive, foundation-governed. Same storage-cost
  profile as Elasticsearch without logsdb's exact implementation.
- **Benchmarks:** Trail of Bits (**IND\***, AWS-requested) [C79]; OpenSearch Benchmark (project
  tool).

### 1.14 Apache Pinot / StarTree

- **Workloads:** User-facing, low-latency real-time OLAP. StarTree also markets it for
  observability.
- **Architecture:**
  - Controller, broker, server, and minion roles.
  - Data lives in columnar **segments** with rich indexes (inverted, sorted, range, text, JSON,
    star-tree) [C80; index list partially UNVERIFIED].
  - Real-time ingestion from streams.
  - **Deep store** (S3/GCS) in OSS is a backup/segment-store, not a query tier.
  - **StarTree Cloud's tiered storage** lets servers query segments directly in object storage,
    which OSS Pinot doesn't (OSS has only tenant-based tiering) [C81].
- **License:** **Apache-2.0** (ASF) [C117].
- **Business model:** StarTree Cloud (managed Pinot plus proprietary plugins) [C82].
- **Strengths/weaknesses (analysis):**
  - Excellent for high-QPS dashboards over pre-modeled data.
  - Schema-first; operationally heavy (ZooKeeper/Helix [UNVERIFIED]); not OTel-native.
- **Benchmarks:** None reviewed.

### 1.15 Apache Druid / Imply

- **Workloads:** Real-time analytics over event streams.
- **Architecture** [C83]:
  - Time-partitioned immutable **segments** stored in **deep storage** and loaded by historical
    nodes.
  - Separate service groups:

    | Group | Services |
    |---|---|
    | master | coordinator / overlord |
    | query | broker / router |
    | data | historical / middle-manager / indexer |

- **License:** **Apache-2.0** (ASF) [C117].
- **Business model:** Imply (founded by Druid's creators) launched **Imply Lumi**, an
  "observability warehouse", on 2025-09-08. It plugs into existing tools, with Splunk the first
  deep integration [C84].
- **Strengths/weaknesses (analysis):** Proven at scale for aggregations. Heavy multi-service
  deployment; not OTel-native; text search is not its core.
- **Benchmarks:** None reviewed.

### 1.16 InfluxDB 3 (FDAP: Flight, DataFusion, Arrow, Parquet)

- **Workloads:** Time series / events; "recent-data engine" (Core) [C86].
- **Architecture:**
  - Rebuilt in Rust on the **FDAP** stack [C87]:

    | Layer | Component |
    |---|---|
    | Transport | Arrow Flight |
    | SQL engine | **DataFusion** |
    | In-memory | **Arrow** |
    | Persistence | **Parquet** |

  - All persisted state can live on object storage or local disk [C87].
  - Repo pins DataFusion 52.5 (plus an InfluxData fork), arrow/parquet 57.3, and object_store
    0.12 [C88].
  - Core is single-node. **Enterprise** adds compaction for long-range historical queries, HA,
    clustering, and security [C87].
  - Embedded Python "Processing Engine" [C86].
- **License:** InfluxDB 3 **Core: MIT OR Apache-2.0** (dual; LICENSE-MIT and LICENSE-APACHE)
  [C85][C88]. Enterprise is commercial.
- **GA:** **2025-04-15** for Core and Enterprise [C86].
- **Business model:** Open-core (Core OSS -> Enterprise) plus InfluxDB Cloud.
- **Strengths (analysis):**
  - Closest proof that FDAP works for a commercial TSDB.
  - Permissive core.
  - Shows the market accepts an "OSS = single-node, recent data; paid = compaction/HA" split.
- **Weaknesses (analysis):**
  - Metrics/time-series model (line protocol, tables), not OTel logs/traces semantics.
  - Long-range query performance is gated to Enterprise (compaction) [C87].
- **Benchmarks:** InfluxData publishes vendor comparisons [UNVERIFIED in this pass]. TSBS was
  historically used (see Section 1.24).

### 1.17 Parseable

- **Workloads:** Logs first; now logs, metrics, and traces on a "data lake" design [C59].
- **Architecture** [C59]:
  - Rust single binary.
  - "Stateless compute over object storage" with **Parquet**.
  - Uses DataFusion 55.0, arrow 59.2, object_store 0.13, opentelemetry-proto 0.32, tonic 0.14.
- **License history (verified):** **Apache-2.0** at the first LICENSE commit (2021-12-06), then
  **AGPL-3.0** from 2022-05-10 [C60][C117].
- **Business model** [C61] (**vendor list price, 2026-11**):
  - OSS (AGPL).
  - **Parseable Cloud at $0.39 per GB ingested** with 365-day retention, per its pricing page.
  - Enterprise "starts at $15,000/year".
- **Strengths/weaknesses (analysis):** Very similar stack to OpenObserve and this project. Small
  vendor; AGPL.

### 1.18 Axiom

- **Workloads:** Managed event/log/trace/metrics platform.
- **Architecture:** Per Axiom's docs [C89]:
  - Regional edge ingest proxies feed a distributed WAL.
  - Data is stored in **proprietary columnar formats**: "EventDB" for events and "MetricsDB" for
    high-cardinality metrics.
  - Queries run on **ephemeral serverless workers** directly against compressed data in object
    storage.
  - Claims "25-50x compression" (**VR**) [C89].
- **License:** Proprietary service. Client SDKs are open (e.g., `axiom-go` is MIT) [C117].
- **Business model:** SaaS, usage-based [prices not captured].
- **Relevance:** Shows the serverless-query-on-object-storage design is commercially viable;
  nothing reusable.

### 1.19 Honeycomb (Retriever)

- **Workloads:** High-cardinality event/trace analytics (SaaS).
- **Architecture:**
  - **Retriever** is Honeycomb's in-house distributed column store. A writer appends events to
    per-column files in time-bounded segments; a reader aggregates [C90][C91].
  - Older segments live in **S3**, and S3-resident segments are scanned via fan-out to **AWS
    Lambda** (reported ~50 ms median startup) [C91] (conference talk report).
  - In 2024 Honeycomb "virtualized" the storage engine to fix scaling issues tied to its data
    model [C90].
- **License:** Proprietary.
- **Business model:** SaaS priced on **events per month** [C92] (vendor list price, 2026-11):
  - Free tier up to 20M events/month.
  - Pro "starting at $150" per 50M events.
- **Relevance:** Strong prior art for "wide events + columnar + serverless scan of object
  storage".

### 1.20 Loom (SOSP 2025 research prototype)

- **Workloads:** **High-frequency telemetry (HFT)** on a single host, such as eBPF events,
  application logs, and performance counters, at very high rates [C93].
- **Architecture (from the paper abstract)** [C93]:
  - Combines **log-based storage** with **lightweight, sparse, domain-specific indexes**:
    chunk-level time, source, and aggregate summaries.
  - Indexes are built asynchronously so ingest isn't blocked.
  - The authors report **higher ingest throughput and lower query latency** than FishStore and
    InfluxDB, "while consuming substantially fewer host resources and ensuring data
    completeness".
  - Formerly named "Mach" [C95].
- **Code and license:**
  - The prototype repo `fsolleza/loom` (Rust) has **no LICENSE file**; the GitHub API reports
    `license: null` [C94].
  - The artifact-evaluation repo also has no detected license [C95].
  - **Implication:** All rights are reserved by default. **Do not copy code.** Ideas from the
    paper can inform our design; paper text is CC-BY-4.0 per the ACM notice shown in the
    indexed PDF [C93] (verify on the final ACM version).
- **Benchmarks:**
  - Academic, artifact-evaluated (SOSP AE repo published [C95]).
  - Baselines are FishStore and InfluxDB, not ClickHouse/Loki/Tempo. The setup is single-node.
  - Best treated as **IND** (peer-reviewed) evidence for the *design idea*, not for
    OTel-workload performance.

### 1.21 Other notes

- **Cortex** (Apache-2.0, CNCF) is still the upstream that Mimir forked [C27]. It's not analyzed
  separately.
- **chDB** (Apache-2.0) is the only embedded ClickHouse-class engine I found. It's a direct
  competitor for any "embedded mode" claim [C24].

### 1.24 Benchmark suites: who maintains them, and how much weight to give them

| Suite | Maintainer | License | What it measures | Caveats |
|---|---|---|---|---|
| **ClickBench** [C96][C97] | ClickHouse Inc. (accepts external PRs) | CC BY-NC-SA 4.0 | 43 SQL queries, one flat ~100M-row table | note 1 |
| **JSONBench** [C98] | ClickHouse Inc.; now in ClickBench (`/json`) | (as ClickBench) | Analytics over 1B Bluesky JSON events | note 2 |
| **TSBS** [C99] | Timescale (fork of InfluxData's influxdb-comparisons) | MIT | Metrics/IoT generators and queries for many TSDBs | note 3 |
| **prometheus-benchmark** [C100] | VictoriaMetrics | MIT | Remote-write v1 and OTLP ingest, alerting queries, churn | note 4 |
| **OpenSearch Benchmark (Big5)** | OpenSearch project | Apache-2.0 [UNVERIFIED] | Search/log workloads | Used by Trail of Bits [C79]. Project-maintained. |
| **VictoriaLogs structured-log benchmark** [C47] | VictoriaMetrics | public repo | Ingest, disk, RAM, query latency vs 5 systems | note 5 |
| **o2-vs-elasticsearch-benchmark** [C58] | OpenObserve | public repo | Storage/CPU/RAM/ingest/query vs ES | note 6 |
| **Loom SOSP'25 AE** [C95] | Paper authors | none detected | HFT ingest/query vs FishStore, InfluxDB | Peer-reviewed artifact; single node; not OTel. |

Notes:

1. **ClickBench:** cold/hot runs; scripted install on cloud VMs. Highly reproducible and broad
   (dozens of systems). Single-table, analytics-only. Vendor-maintained, so it favors scan-heavy
   columnar engines. The NC license restricts commercial reuse of its materials.
2. **JSONBench:** excludes search, point lookups, and load time. Disallows flattening JSON at
   insert. Not representative of OTel's typed attributes.
3. **TSBS:** last substantive code commit 2023-09-21; later commits are CI/renovate only [C117].
   Synthetic data; Timescale-maintained.
4. **prometheus-benchmark:** remote-write v1 and OTLP host-metrics ingest from real
   node_exporter/hostmetrics data, alerting-query load, configurable churn. Targets VM, Mimir,
   Cortex, etc. Realistic workload with churn. Vendor-maintained by a competitor of the systems
   it targets.
5. **VictoriaLogs benchmark:** compares against Loki/ES/OpenSearch/SigNoz/ClickStack. VR. Repo is
   public, so it can be rerun.
6. **o2-vs-elasticsearch-benchmark:** VR, with self-documented confounders (62% ES drop,
   asymmetric hardware).

**Observation:** I found **no independent, maintained benchmark for OTel-native workloads across
all three signals** that covers:

- OTLP ingest;
- trace-by-ID;
- attribute filtering;
- cross-signal joins.

Every OTel-specific comparison found is vendor-authored ([C20], [C47], [C57]).

---

## Part 2 - Market gaps: where a Rust-native, OTel-first database could be differentiated

**Method:** for each candidate gap I list:

- the evidence that the gap exists;
- the counter-evidence (who already fills it);
- a skeptical verdict.

"Gap" means *technical differentiation is plausible*; it does **not** mean there's demand.
Demand is unvalidated.

### Gaps at a glance

| Gap | Topic | Verdict |
|---|---|---|
| G1 | Faithful OTel data-model semantics as a database contract | Strong candidate |
| G2 | Low-latency trace-by-ID (and log-by-trace-ID) on cheap storage | Strong candidate, must be measured |
| G3 | Embedded / in-process mode with the same engine as the server | Moderate candidate |
| G4 | Very low-overhead, complete-capture ingest | Moderate candidate; research-backed |
| G5 | Cost on object storage | Table stakes, not a differentiator |
| G6 | Native OTAP (OTel-Arrow) ingestion | Speculative, early-mover option |
| G7 | Spec-correct OTLP server behavior | Hygiene; cheap credibility |
| G8 | License positioning | Business, not technical |
| G9 | Credible, open, OTel-native benchmark | Enabler |

### G1. Faithful OTel data-model semantics as a database contract (strong candidate)

- **Evidence of gap:**
  - The most common OTel-on-ClickHouse schema stores attributes as
    `Map(LowCardinality(String), String)`, so typed `AnyValue` (int, double, bool, bytes,
    arrays, kvlists) becomes strings [C22].
  - Loki stringifies non-string log bodies and splits resource attributes between ~17 index
    labels and per-line structured metadata, by configurable policy [C32].
  - VictoriaLogs converts nested JSON, numbers, and booleans into strings [C44].
  - Prometheus needs name translation strategies for OTel metric names and still lacks finished
    native delta-temporality support [C39][C40].
- **Counter-evidence:**
  - The ClickHouse exporter now offers JSON-typed variants (`traces_json_table.sql`), which
    preserve more type information [C25].
  - GreptimeDB, OpenObserve, and Parquet-based systems keep typed columns for known fields.
  - Most users may not notice type loss.
- **Verdict:** Plausible differentiation if the database itself guarantees that the following
  round-trip without loss, *and* that queries respect types:
  - Resource -> Scope -> Record hierarchy
  - Typed `AnyValue`
  - Span events/links
  - Exponential histograms
  - Delta and cumulative temporality
  - Exemplars

  This must be proven with a conformance test suite (OTLP in -> OTLP out byte-equivalence modulo
  ordering). **Risk:** It's a quality attribute, and buyers rarely pay for it directly.

### G2. Low-latency trace-by-ID (and log-by-trace-ID) on cheap storage (strong candidate, must be measured)

- **Evidence of gap:**
  - ClickHouse needs a secondary `*_trace_id_ts` table plus bloom-filter skip indexes
    [C22][C23].
  - Loki's needle-in-haystack acceleration (blooms) is still experimental [C30].
  - VictoriaTraces had to bound searches for non-existent trace IDs to the retention window
    [C46].
  - Tempo resolves IDs against Parquet blocks in object storage [C33].
- **Counter-evidence:** Tempo and ClickHouse are fast enough for many users. I found **no
  public, independent trace-by-ID latency benchmark** across systems, so the size of the gap is
  **unknown**.
- **Verdict:** Building a first-class, trace-ID-keyed index (partitioned so that a miss is
  O(1)-ish and doesn't scan time partitions) is defensible. We would have to publish a
  reproducible benchmark ourselves (see G9).

### G3. Embedded / in-process mode with the same engine as the server (moderate candidate)

- **Evidence:**
  - Almost every product here is a server or SaaS.
  - OTel's own Rust **OTAP Dataflow Engine** advertises itself as "embeddable software" [C4].
    That makes it a pipeline, not a store, so there's a precedent for embeddable OTel components
    in Rust.
- **Counter-evidence:**
  - **chDB** is an embedded ClickHouse engine (Apache-2.0) [C24].
  - DuckDB-class engines exist [UNVERIFIED: not researched here].
  - GreptimeDB and InfluxDB 3 Core run as a single binary, but as servers, not libraries
    [C49][C87].
- **Verdict:** Differentiation requires *OTel-semantic* embedding, not just "embedded SQL":
  - an OTLP-native API;
  - retention;
  - a trace index inside an agent/sidecar/edge device.

  This fits an OEM channel, which is also where license choice matters most (Part 3).

### G4. Very low-overhead, complete-capture ingest (moderate candidate; research-backed)

- **Evidence:**
  - Loom shows that log-structured append plus sparse chunk-level indexes, built
    asynchronously, can beat TSDB-style ingest while querying faster and using fewer host
    resources [C93].
  - VictoriaLogs' bloom-not-inverted-index trade-off points the same way [C47].
- **Counter-evidence:**
  - Loki already ingests cheaply (it was fastest in VictoriaMetrics' test) [C47].
  - Loom is single-node, HFT-focused, not OTel, and its code is unlicensed [C93][C94].
- **Verdict:** A Loom-*inspired* design (ideas, not code) applied to OTLP batches is a credible
  technical angle. Claims must be measured as CPU-seconds and bytes of RAM per million records
  ingested, including OTLP decode, which existing benchmarks rarely isolate.

### G5. Cost on object storage (table stakes, not a differentiator)

- **Evidence that it's crowded:** These all already use object storage as primary or
  near-primary storage:
  - Loki, Tempo, Mimir [C28][C33][C35]
  - Quickwit [C64]
  - OpenObserve [C55]
  - Parseable [C59]
  - GreptimeDB [C51]
  - InfluxDB 3 [C87]
  - ClickHouse Cloud (SharedMergeTree) [C12]
  - Axiom [C89]
  - Honeycomb [C91]
- **Nuance:**
  - In OSS, ClickHouse's cloud-native engine isn't available [C12][C13].
  - Pinot's query-from-S3 tiering is StarTree-only (OSS Pinot treats deep store as a segment
    store/backup) [C81].
  - That leaves room in the *permissively licensed, self-hosted, object-storage-primary* niche.
    But GreptimeDB (Apache-2.0) and Quickwit (Apache-2.0) already occupy it.
- **Verdict:** Required to compete. Not sufficient to win.

### G6. Native OTAP (OTel-Arrow) ingestion (speculative, early-mover option)

- **Evidence:**
  - The OTAP spec is **Draft** [C5].
  - The Collector's `otelarrowreceiver` is **beta** [C6] and has shipped in Collector-contrib
    since v0.104.0 (July 2024) [C4].
  - The Rust OTAP dataflow engine is pre-1.0 (v0.65.0 on 2026-11-09) [C7].
  - OTAP is columnar (Arrow IPC streams, a "star schema" of record batches) and losslessly
    convertible to/from OTLP [C4][C5]. That maps naturally onto an Arrow-based storage engine and
    could avoid row-to-column transposition on ingest.
- **Counter-evidence:** I found no evidence of demand. The spec may change. I didn't verify
  whether any database already accepts OTAP natively (none of the products surveyed advertised
  it) [UNVERIFIED negative].
- **Verdict:** A low-cost option if the ingest layer is Arrow-native anyway. Don't make it the
  headline.

### G7. Spec-correct OTLP server behavior (hygiene; cheap credibility)

- **Evidence:**
  - GreptimeDB only added OTLP **partial success** for traces in v1.0 (April 2026) [C50], which
    suggests partial-success handling isn't universal.
  - The spec says decoders SHOULD replace invalid UTF-8 with U+FFFD [C1]. Rust's `prost`
    instead fails the whole decode for invalid UTF-8 in `string` fields [C8].
  - The spec RECOMMENDS a 64 MiB request limit, while `tonic` defaults to 4 MiB [C1][C9].
- **Verdict:** Not a market differentiator, but a correctness differentiator that's easy to
  demonstrate. See the "OTLP server obligations" section.

### G8. License positioning (business, not technical)

- **Evidence** [C117]:

  | License family | Products |
  |---|---|
  | AGPL-3.0 | Loki, Tempo, Mimir, OpenObserve, Parseable, Uptrace |
  | Source-available or triple-licensed | Elasticsearch |
  | Permissive | ClickHouse, Prometheus, VictoriaMetrics family, GreptimeDB, Quickwit, InfluxDB 3 Core, OpenSearch, Pinot, Druid |

- **Verdict:** A permissive license alone doesn't differentiate (strong permissive incumbents
  exist). An *embeddable* permissive engine with OTel semantics is rarer (G3). See Part 3; this
  is the owner's decision.

### G9. Credible, open, OTel-native benchmark (enabler)

- **Evidence:**
  - Every OTel-specific cross-system comparison found is vendor-run [C20][C47][C57].
  - Generic suites (ClickBench, JSONBench, TSBS) don't exercise OTel semantics, trace-by-ID, or
    OTLP decode cost [C96][C98][C99].
- **Verdict:** Publishing a neutral, reproducible OTel workload would be valuable regardless of
  results. It should cover:
  - OTLP ingest;
  - trace-by-ID;
  - attribute filter;
  - cross-signal correlation;
  - storage bytes;
  - CPU/RAM.

  We must avoid repeating the confounders seen in [C57].

### Explicitly *not* gaps (skeptical notes)

| Claim | Already claimed / shared by | Why it's not a gap |
|---|---|---|
| **"Unified logs, metrics, and traces in one engine"** | GreptimeDB, OpenObserve, Parseable, ClickStack, SigNoz, Uptrace, Axiom [C49][C55][C59][C15][C69][C70][C89] | A feature, not a moat |
| **"Built in Rust"** | GreptimeDB, OpenObserve, Parseable, Quickwit, InfluxDB 3 | Not buyer-facing by itself |
| **"SQL + PromQL"** | GreptimeDB, OpenObserve, Parseable [C49][C55][C61] | Already offered |

---

## Part 3 - Licensing guidance (options only; decision belongs to the owner)

> **This is a business decision for the project owner, ideally with qualified legal counsel.**
> What follows is a structured comparison, not legal advice and not a recommendation.

### 3.1 Candidate licenses for our own code

| License | OSI-approved | Category | Key mechanism (short) |
|---|---|---|---|
| **Apache-2.0** | Yes | Permissive | Explicit patent grant + retaliation; NOTICE propagation |
| **MIT** | Yes | Permissive | Attribution only; no explicit patent grant |
| **AGPL-3.0** | Yes [C107] | Strong copyleft | Network users get source of modified versions |
| **BSL 1.1** | No [C101] | Source-available, delayed open | Production use only via "Additional Use Grant" |
| **ELv2 (Elastic License 2.0)** | No | Source-available | No competing hosted service; no key circumvention [C74] |
| **SSPL 1.0** | No [C104] | Source-available copyleft | Copyleft over the whole "service" stack [C105] |
| **FSL 1.1 (-ALv2 / -MIT)** | No (Fair Source) | Source-available, delayed open | No competing use; -> Apache-2.0 or MIT after **2 years** |

**Details and precedent in this market:**

- **Apache-2.0:** permissive; explicit patent grant and patent-retaliation clause; NOTICE
  propagation.
  - Precedent: ClickHouse, Prometheus, VictoriaMetrics, GreptimeDB, Quickwit (post-2025),
    OpenSearch, Pinot, Druid.
- **MIT:** permissive; attribution only; no explicit patent grant.
  - Precedent: HyperDX UI, SigNoz core; InfluxDB 3 Core is MIT OR Apache-2.0.
- **AGPL-3.0:** OSI-approved [C107]. Strong copyleft; the network-interaction clause requires
  offering source of modified versions to users interacting over a network.
  - Precedent: Loki/Tempo/Mimir (2021/2022) [C26][C27], OpenObserve (2023) [C56], Parseable
    (2022) [C60], Uptrace (2023) [C71]. Elasticsearch added it in 2024 [C72]; Redis added it in
    2025 [C106].
- **BSL 1.1:** self-described "not an Open Source license" [C101].
  - Non-production use allowed. Production use only via a licensor-defined "Additional Use
    Grant".
  - Each version converts to a GPL-compatible "Change License" at the Change Date or by the 4th
    anniversary, whichever is first [C101].
  - Precedent: Uptrace used it 2021-2023 before moving to AGPL [C71].
- **ELv2 (Elastic License 2.0):** not OSI-approved. Permissive-like, with three limits [C74]:
  1. no providing as a hosted/managed service offering a substantial set of features;
  2. no circumventing license keys;
  3. no removing notices.
  - Precedent: Elastic (2021-) [C72][C74].
- **SSPL 1.0:** not OSI-approved. MongoDB withdrew it from OSI review in March 2019 [C104].
  Copyleft extended to the entire "service" stack when offered as a service [C105].
  - Precedent: MongoDB; Elastic 2021-; Redis 2024 -> added AGPL in 2025 [C106].
- **FSL 1.1 (-ALv2 / -MIT):** not OSI-approved (Fair Source). Allows everything except competing
  use. Each version converts to Apache-2.0 or MIT after **2 years**. Designed as a "BSL with a
  fixed grant and a shorter period" [C102][C103].
  - Precedent: Sentry (originator) [C103].

### 3.2 Pros and cons by commercialization channel

Summary matrix (details below):

| License family | Embedded / OEM | Managed service | Enterprise distribution |
|---|---|---|---|
| Apache-2.0 / MIT | Lowest friction; no leverage | No protection | Open-core, permissive core |
| AGPL-3.0 | Dual licensing possible; often banned | Hosts must publish changes | AGPL core + commercial license |
| BSL / FSL / ELv2 / SSPL | Not open source; OEM usually negotiates | Blocks or deters competing hosting | Source-available whole product |

The diagram below illustrates how the options in this section relate to a primary goal. It is a
map of the options, not a recommendation.

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
    goal{"Primary goal?"}
    perm["Apache-2.0 or MIT"]
    agpl["AGPL-3.0 +<br/>commercial license"]
    sa["Source-available:<br/>ELv2 / SSPL / BSL /<br/>FSL"]
    oc["Monetize via<br/>support, add-ons,<br/>or paid enterprise<br/>build (open-core)"]
    cla["Requires CLA or<br/>copyright assignment<br/>(many enterprises<br/>ban AGPL)"]
    conv{"Eventual open<br/>source?"}
    delayed["BSL 1.1 (Change<br/>License by 4th<br/>anniversary)<br/>or FSL 1.1 (2 years)"]
    noconv["ELv2 or SSPL 1.0"]
    goal -->|"lowest friction, OEM adoption"| perm
    goal -->|"dual-licensing revenue"| agpl
    goal -->|"deter competing hosting"| sa
    perm --> oc
    agpl --> cla
    sa --> conv
    conv -->|"yes"| delayed
    conv -->|"no"| noconv
```

#### Embedded / OEM (our engine linked into someone else's product)

- **Apache-2.0 / MIT**
  - Pro: lowest friction; legal teams pre-approve them; Apache's patent grant is valued by OEMs.
  - Con: no leverage to require a commercial license. Monetization must come from support,
    proprietary add-ons, or a paid "enterprise" build.
- **AGPL-3.0**
  - Pro: enables *dual licensing*, where OEMs buy a commercial license to avoid copyleft. This
    requires that we own or control all copyright (CLA or assignment).
  - Con: many enterprises ban AGPL outright. FSL's authors explicitly cite "AGPL outside of
    policy" [C102]. Adoption in the embedded channel is likely to suffer.
- **BSL / FSL / ELv2 / SSPL**
  - Pro: restrict competing use while allowing internal use.
  - Con: not open source, and many procurement teams treat them like proprietary licenses. For
    embedding, an OEM typically still needs a negotiated license.
  - ELv2's restriction targets *hosted services*, so an on-prem OEM embed is generally permitted
    (reading of [C74]; counsel to confirm).

#### Managed service (we sell hosting; risk = a hyperscaler or competitor hosts our code)

- **Apache-2.0 / MIT:** No protection.
  - Elastic's 2021 move from Apache-2.0 to SSPL/ELv2 [C72] was followed the same year by the
    AWS-led OpenSearch fork of the last permissively licensed code [C77].
  - That illustrates both the hosting risk and the fork risk of changing licenses later.
- **AGPL-3.0:** Competitors may host it but must publish modifications. Grafana explicitly said
  AGPL "doesn't 'protect' us to the same degree" as source-available licenses [C26].
- **ELv2 / SSPL / BSL / FSL:** Designed to block or deter competing hosted offerings
  [C74][C105][C101][C102].
  - Expect community and contributor friction: Redis' 2025 reversal to add AGPL cited community
    harm from SSPL [C106].

#### Enterprise distribution (self-managed paid edition)

- **Open-core with a permissive core:** proven pattern.
  - Examples: InfluxDB 3 Core MIT/Apache -> Enterprise [C85][C87]; VictoriaMetrics Enterprise
    [C48]; SigNoz `ee/` [C67][C68].
  - Requires drawing a clear feature line (e.g., HA, compaction, RBAC/SSO, tiering).
- **AGPL core + commercial license** (Grafana GEL/GEM/GET [C26][C27]): proven at Grafana's
  scale. Requires CLA/copyright control.
- **Source-available whole product** (ELv2/BSL/FSL): simplest legally (one codebase), but it
  isn't open source. Time-delayed conversion (BSL/FSL) softens that.

### 3.3 Structural points independent of the license choice

1. **Changing the license later requires copyright control.**
   - All the relicensing events below were carried out by the copyright holder
     [C72][C26][C63][C71][C56][C60]:

     | Copyright holder | Change | Source |
     |---|---|---|
     | Elastic | Apache-2.0 -> SSPL/ELv2 (2021); + AGPL (2024) | [C72] |
     | Grafana | Apache-2.0 -> AGPL-3.0 (2021) | [C26] |
     | Quickwit / Datadog | AGPL-3.0 -> Apache-2.0 (2025-01-23) | [C63] |
     | Uptrace | AGPL -> BSL 1.1 (2021) -> AGPL (2023) | [C71] |
     | OpenObserve | Apache-2.0 -> AGPL-3.0 (2023-11-26) | [C56] |
     | Parseable | Apache-2.0 -> AGPL-3.0 (2022-05-10) | [C60] |

   - If outside contributions are accepted under DCO only, future relicensing or dual-licensing
     becomes hard.
   - The owner should choose **CLA vs DCO** at the same time as the license.
2. **Dependency licenses constrain options only mildly** (all are permissive; see Section 3.4).
   - Apache-2.0 dependencies are compatible with all candidate licenses for *our* code.
   - Apache-2.0 -> GPLv3/AGPLv3 combination is compatible; Apache-2.0 -> GPLv2-only is not (well
     known; not re-verified here).
3. **Split licensing is common:** client SDKs/protocol crates permissive, server copyleft or
   source-available.
   - Grafana: "plugins, agents, and certain libraries will remain Apache-licensed" [C26].
   - A permissive embeddable core with a separately licensed server/cloud layer is another
     variant.
4. **Trademark policy** is a separate lever that works under any license (ELv2 explicitly
   references trademarks [C74]).

### 3.4 Licenses of candidate Rust dependencies

All license strings below are the crates.io `license` field of the **max stable version** on
2026-11-14 [C108]. In SPDX expressions, `/` is the legacy form of `OR`.

#### Core runtime, protocol and storage crates

| Crate | Version checked | crates.io license | Notes / obligations |
|---|---|---|---|
| tokio | 1.54.1 | MIT | Attribution (MIT notice). |
| tonic | 0.14.9 | MIT | See note 1. Default max decode size is 4 MiB (Section OTLP). |
| prost | 0.14.6 | Apache-2.0 | NOTICE/attribution per Apache-2.0 Section 4. Rejects invalid UTF-8 [C8] (note 2). |
| opentelemetry-proto | 0.33.1 | Apache-2.0 | Generated from Apache-2.0 opentelemetry-proto [C2]. |
| arrow | 60.1.0 | Apache-2.0 | Preserve upstream **NOTICE.txt** [C115] (note 3). |
| parquet | 60.1.0 | Apache-2.0 | Same repo/NOTICE as arrow [C115]. |
| datafusion | 55.2.0 | Apache-2.0 | Repo ships **NOTICE.txt** [C116]. |
| object_store | 0.14.2 | MIT/Apache-2.0 (dual) | Choose either. |
| zstd (zstd-rs) | 0.14.4 | BSD-3-Clause | Distribute under the BSD option (note 4). |
| lz4_flex | 0.14.1 | MIT | Pure Rust. |
| crc32c | 0.6.9 | MIT OR Apache-2.0 | - |
| crc32fast | 1.5.5 | MIT OR Apache-2.0 | - |
| roaring | 0.12.0 | MIT OR Apache-2.0 | - |
| xorf | 0.13.0 | MIT | - |
| *(gzip for OTLP)* flate2 | 1.1.11 | MIT OR Apache-2.0 | Default backend `miniz_oxide` 0.9.1 is "MIT OR Zlib OR Apache-2.0". |

#### Networking and TLS crates

| Crate | Version checked | crates.io license | Notes / obligations |
|---|---|---|---|
| axum | 0.8.9 | MIT | - |
| hyper | 1.12.0 | MIT | - |
| rustls | 0.23.46 | Apache-2.0 OR ISC OR MIT | - |
| aws-lc-rs | 1.19.0 | ISC AND (Apache-2.0 OR ISC) | `aws-lc-sys`: compound license, C toolchain (note 5). |
| ring | 0.17.14 | Apache-2.0 AND ISC | **Pin >= 0.17.10** if ring is used (note 6). |

#### General-purpose and dev-only crates

| Crate | Version checked | crates.io license | Notes / obligations |
|---|---|---|---|
| serde | 1.0.229 | MIT OR Apache-2.0 | - |
| toml | 1.2.1+spec-1.1.0 | MIT OR Apache-2.0 | - |
| tracing | 0.1.44 | MIT | - |
| clap | 4.6.7 | MIT OR Apache-2.0 | - |
| bytes | 1.12.1 | MIT | - |
| parking_lot | 0.13.0 | MIT OR Apache-2.0 | - |
| memmap2 | 0.9.12 | MIT OR Apache-2.0 | - |
| thiserror | 2.0.21 | MIT OR Apache-2.0 | - |
| anyhow | 1.0.104 | MIT OR Apache-2.0 | - |
| proptest | 1.12.0 | MIT OR Apache-2.0 | Dev-dependency (not distributed). |
| criterion | 0.8.2 | Apache-2.0 OR MIT | Dev-dependency. crates.io repo now `criterion-rs/criterion.rs`. |
| tempfile | 3.27.0 | MIT OR Apache-2.0 | Usually dev-dependency. |

Notes:

1. **tonic:** crates.io lists the repository as **github.com/grpc/grpc-rust**
   (`hyperium/tonic` now redirects there) [C9][C108]. `tonic-prost` 0.14.9 is also MIT.
2. **prost:** `prost-build` is also Apache-2.0. prost rejects invalid UTF-8 in `string` fields
   [C8].
3. **arrow:** NOTICE.txt must be preserved in distributions (Apache-2.0 Section 4(d)).
4. **zstd:**
   - `zstd-safe` 8.3.0: BSD-3-Clause.
   - **`zstd-sys` 2.1.3+zstd.1.5.7: "BSD-3-Clause AND BSD-2-Clause"**. It vendors upstream
     libzstd and ships both `zstd/LICENSE` (BSD) and `zstd/COPYING` (GPLv2) [C113].
   - Upstream **libzstd is dual-licensed "BSD OR GPLv2"** [C112]. Distribute under the BSD
     option.
   - BSD-3 adds a no-endorsement clause; binary distributions must reproduce the notice.
   - No GPL obligation unless we elect GPLv2.
5. **aws-lc-rs:** **`aws-lc-sys` 0.47.0** declares a compound expression [C108]:
   "ISC AND (Apache-2.0 OR ISC) AND Apache-2.0 AND MIT AND BSD-3-Clause AND
   (Apache-2.0 OR ISC OR MIT) AND (Apache-2.0 OR ISC OR MIT-0)".
   - Multiple notices must be reproduced.
   - It builds C/assembly, so a C toolchain is required [build detail per C114, not
     re-verified].
6. **ring:**
   - **Nuance:** ring <= 0.17.9 shipped a "non-standard" license on crates.io [C108]. Its
     LICENSE text combined [C110]:
     - the **OpenSSL License and original SSLeay license** (BoringSSL/OpenSSL heritage);
     - ISC for new code;
     - MIT for `third_party/fiat`.
   - The pre-OpenSSL-3 OpenSSL license includes an advertising-acknowledgement clause (from the
     license text; not re-quoted here).
   - After BoringSSL switched to Apache-2.0 (merged 2025-02-18), **ring 0.17.10+ (2025-02-20
     onward) is "Apache-2.0 AND ISC"** [C108][C109]. **Pin >= 0.17.10** if ring is used.
   - Maintenance: RUSTSEC-2025-0007 ("ring is unmaintained", Feb 2025) was **withdrawn**; the
     rustls team gained access and "things are more-or-less back to how they were before"
     [C111].

**Summary of obligations:**

- **No copyleft is forced** by any listed crate. The only copyleft *option* is libzstd's GPLv2
  alternative, which we needn't elect [C112][C113].
- Obligations are attribution-type:
  - Reproduce MIT, ISC, and BSD notices in binary distributions.
  - Preserve Apache-2.0 **NOTICE** files from arrow-rs and DataFusion [C115][C116].
  - Mark modified Apache-licensed files (Apache-2.0 Section 4(b)) if we fork any.
  - Honor BSD-3 non-endorsement.
- **Transitive dependencies weren't audited.** Before Phase 1 ships, adopt `cargo-deny` (or
  equivalent) with an allow-list. Generate a third-party-notices file (e.g., `cargo-about`)
  [tool suggestions; not evaluated here].
- **Loom code** has no license and **must not be copied** [C94].

---

## OTLP server obligations (OTLP spec 1.11.1)

**Current versions:**

- OTLP spec page: **1.11.1**. Status is **Stable for traces, metrics, logs** and **Development
  for profiles** [C1].
- opentelemetry-proto: **v1.11.1** (2026-09-29) [C2].
- Rust `opentelemetry-proto` crate: 0.33.1 [C108]. Its mapping to proto v1.11.x wasn't verified.

"MUST/SHOULD/MAY" are quoted from [C1] unless noted.

### Request handling overview

How the obligations in A-C combine for one export request (gRPC and HTTP status shown side by
side):

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
    req["Export request<br/>(gRPC :4317 or HTTP<br/>:4318)"] --> dec["Decompress<br/>(none or gzip)"]
    dec --> size{"Over size limit<br/>after decompression?"}
    size -->|"yes"| tooBig["gRPC:<br/>RESOURCE_EXHAUSTED,<br/>no RetryInfo<br/>HTTP: 413"]
    size -->|"no"| parse{"Decodable?"}
    parse -->|"no"| bad["gRPC:<br/>INVALID_ARGUMENT<br/>HTTP: 400 +<br/>BadRequest"]
    parse -->|"yes"| empty{"Empty request?"}
    empty -->|"yes"| ok0["Success"]
    empty -->|"no"| transient{"Transient failure<br/>or backpressure?"}
    transient -->|"yes"| retry["gRPC: UNAVAILABLE +<br/>RetryInfo<br/>HTTP: 429 or 503 +<br/>Retry-After"]
    transient -->|"no"| items{"Items permanently<br/>rejected?"}
    items -->|"none"| full["Full success<br/>partial_success<br/>unset, HTTP 200"]
    items -->|"some"| partial["Partial success<br/>rejected count +<br/>error_message, HTTP<br/>200"]
```

Partial-success responses must also fit the response size limit (A9):

```mermaid
%%{init: {"htmlLabels": false, "flowchart": {"htmlLabels": false}}}%%
flowchart TD
    resp["Partial-success<br/>response"] --> fits{"Within 4 MiB<br/>(RECOMMENDED limit)?"}
    fits -->|"yes"| send["Send response"]
    fits -->|"no"| trim["SHOULD trim<br/>diagnostics"]
    trim --> fits2{"Fits now?"}
    fits2 -->|"yes"| send
    fits2 -->|"no"| fail["gRPC:<br/>RESOURCE_EXHAUSTED<br/>(non-retryable)<br/>HTTP: 500<br/>data acceptance<br/>unspecified"]
```

### A. Common to both transports

| # | Obligation | Level | Source |
|---|---|---|---|
| A1 | Support compression `none` and **`gzip`** | MUST (all server components) | [C1] |
| A2 | Enforce a request size limit **after decompression** (note A2) | MUST (limit) / RECOMMENDED (64 MiB) | [C1] |
| A3 | Empty request (no telemetry) -> respond **success** | SHOULD | [C1] |
| A4 | Full success: `partial_success` **unset** | MUST | [C1] |
| A5 | Partial success: normal response with `partial_success` set (note A5) | MUST | [C1] |
| A6 | `error_message`: human-readable English explanation | SHOULD | [C1] |
| A7 | Warnings with full acceptance via `partial_success` (note A7) | MAY (with MUSTs on the fields) | [C1] |
| A8 | Clients MUST NOT retry a populated partial success (note A8) | (client MUST, server design implication) | [C1] |
| A9 | Response size limit: 4 MiB RECOMMENDED (note A9) | MUST / SHOULD | [C1] |
| A10 | UTF-8: decoders SHOULD replace invalid UTF-8 with **U+FFFD** rather than reject | SHOULD | [C1] |
| A11 | Empty envelopes (e.g., ResourceSpans with no spans): receivers MAY ignore | MAY | [C1] |
| A12 | Retries can duplicate data -> tolerate or deduplicate (note A12) | design implication | [C1] |

Notes:

- **A2:** 64 MiB RECOMMENDED default; configurable SHOULD.
- **A5:** return the normal `Export*ServiceResponse` with `partial_success` set, and
  `rejected_spans` / `rejected_data_points` / `rejected_log_records` / `rejected_profiles` =
  count rejected (e.g., `ExportLogsPartialSuccess.rejected_log_records`).
- **A7:** allowed via `partial_success` with `rejected_* = 0` and **non-empty** `error_message`.
- **A8:** the server must therefore only use partial success for permanent per-item rejections,
  never for transient overload.
- **A9:** if a partial-success response would exceed the limit, SHOULD trim diagnostics. If it
  still can't fit:
  - gRPC -> `RESOURCE_EXHAUSTED` (non-retryable);
  - HTTP -> **500**.
  - Acceptance of data is then unspecified.
- **A12:** duplicate data is possible on retries (Known Limitations), so ingestion should
  tolerate or deduplicate.

### B. OTLP/gRPC

| # | Obligation | Level | Source |
|---|---|---|---|
| B1 | Unary `Export` RPC per signal (note B1); default port **4317** | - | [C1] |
| B2 | Oversized request -> `RESOURCE_EXHAUSTED` as **non-retryable** (no RetryInfo) | MUST | [C1] |
| B3 | Retryable failure / backpressure -> **`UNAVAILABLE`**, optionally with RetryInfo (note B3) | SHOULD / MAY | [C1][C3] |
| B4 | Non-retryable bad data -> `INVALID_ARGUMENT`, optionally with `google.rpc.BadRequest` | recommended / MAY | [C1][C3] |
| B5 | Client retry classification (table below) | client SHOULD | [C1] |
| B6 | `retry_delay`: long enough for recovery, short enough that clients don't drop data | SHOULD | [C1] |
| B7 | Never return `INTERNAL` for transient storage hiccups (note B7) | design implication | [C1] |

Notes:

- **B1:** services are `LogsService`, `MetricsService`, `TraceService`, `ProfilesService`.
- **B3:** RetryInfo is `google.rpc.RetryInfo{retry_delay}`.
- **B7:** clients won't retry `INTERNAL`. Use `UNAVAILABLE` + `RetryInfo` instead.

**B5 - gRPC client retry classification:**

| Class | Status codes |
|---|---|
| Retryable | `CANCELLED`, `DEADLINE_EXCEEDED`, `ABORTED`, `OUT_OF_RANGE`, `UNAVAILABLE`, `DATA_LOSS` |
| Non-retryable | `UNKNOWN`, `INVALID_ARGUMENT`, `NOT_FOUND`, `ALREADY_EXISTS`, `PERMISSION_DENIED`, `UNAUTHENTICATED`, `FAILED_PRECONDITION`, `UNIMPLEMENTED`, `INTERNAL` |
| Conditional | `RESOURCE_EXHAUSTED`: retryable **only if** the status carries `RetryInfo`; otherwise SHOULD be treated as non-retryable |

### C. OTLP/HTTP

| # | Obligation | Level | Source |
|---|---|---|---|
| C1-1 | `POST` to signal paths (note C1-1); default port **4318**; HTTP/1.1 or HTTP/2 | - | [C1] |
| C1-2 | Protobuf or JSON Content-Type; response uses the **same** Content-Type (note C1-2) | MUST | [C1] |
| C1-3 | Accept both encodings on the same port, multiplexed by Content-Type | SHOULD | [C1] |
| C1-4 | gRPC and HTTP on the same port, multiplexed by Content-Type | MAY | [C1] |
| C1-5 | Support request gzip (A1); MAY gzip the response (note C1-5) | MUST / MAY | [C1] |
| C1-6 | Request body over the limit (after decompression) -> **HTTP 413 Content Too Large** | MUST | [C1] |
| C1-7 | Success and partial success -> **HTTP 200** with `Export*ServiceResponse` body | MUST | [C1] |
| C1-8 | Failures: 4xx/5xx with a protobuf **`google.rpc.Status`** body (note C1-8) | MUST (body type) | [C1] |
| C1-9 | Retryable codes: **429, 502, 503, 504** only. All other 4xx/5xx MUST NOT be retried | client SHOULD / MUST NOT | [C1] |
| C1-10 | Bad/undecodable data -> **400** (with `BadRequest` in details SHOULD) | MUST | [C1] |
| C1-11 | Throttling -> **429** or **503**, optionally with `Retry-After` (note C1-11) | SHOULD / MAY | [C1] |
| C1-12 | JSON mapping deviations the decoder must handle (note C1-12) | MUST (several) | [C1] |
| C1-13 | HTTP/2 or HTTP/1.1; clients SHOULD reuse connections, so support keep-alive | SHOULD (client) | [C1] |

Notes:

- **C1-1:** paths are `/v1/traces`, `/v1/metrics`, `/v1/logs` (profiles:
  `/v1development/profiles`).
- **C1-2:** binary protobuf uses `Content-Type: application/x-protobuf`; JSON uses
  `Content-Type: application/json`. The response MUST use the **same** Content-Type as the
  request.
- **C1-5:** request `Content-Encoding: gzip` must be supported (A1). If the request has
  `Accept-Encoding: gzip`, the server MAY gzip the response.
- **C1-8:** `Status.code` may be omitted; `message` SHOULD be developer-facing; `details` MAY
  carry `BadRequest`/`RetryInfo`.
- **C1-11:** `Retry-After` may be an HTTP-date or seconds.
- **C1-12:** JSON mapping deviations, all of which the decoder must handle:
  - **hex** (not base64) `traceId`/`spanId`;
  - enums as **integers only**;
  - **lowerCamelCase** keys (original snake_case names are invalid);
  - **ignore unknown fields**;
  - 64-bit integers encoded as **decimal strings**, but accept numbers too.

### D. Rust-stack implications (verified against source)

- **`tonic` default max receive size is 4 MiB**
  (`DEFAULT_MAX_RECV_MESSAGE_SIZE = 4 * 1024 * 1024`) [C9]. OTLP RECOMMENDS 64 MiB [C1].
  - Set `max_decoding_message_size` explicitly.
  - Enforce the limit on the *decompressed* size (A2).
- **`prost` rejects invalid UTF-8** in `string` fields with
  `DecodeError("invalid string value: data is not UTF-8 encoded")` and clears the field [C8].
  That fails the whole request, which contradicts A10's SHOULD.
  - Options: generate OTLP types with `bytes` for string fields (prost-build config), or use a
    custom lenient decoder that substitutes U+FFFD.
  - Either way, add property tests with malformed UTF-8 inputs.
- **gzip** support needs an HTTP-layer decompressor (e.g., `flate2`) with a **decompressed-size
  cap** to prevent zip-bomb memory blowups (A2). tonic's gzip feature must also be enabled for
  gRPC.

### E. OTel-Arrow (OTAP) status

- **OTAP** (OpenTelemetry Protocol with Apache Arrow) is a column-oriented equivalent of OTLP
  [C4][C5]:
  - It's designed so OTAP <-> OTLP conversion is **lossless in both directions**.
  - It uses Arrow IPC streams with a multi-record-batch "star schema" per signal (e.g., logs =
    `LOGS`, `LOG_ATTRS`, `RESOURCE_ATTRS`, `SCOPE_ATTRS`).
- **Formal spec status: "Draft"** [C5].
- **Collector components:**
  - `otelarrowreceiver`/`otelarrowexporter` have shipped in Collector-contrib since v0.104.0
    (July 2024) [C4].
  - The receiver also accepts standard OTLP/gRPC. Its stability is **beta** for traces, metrics,
    and logs [C6].
- **Rust:** the **OTAP Dataflow Engine** is under active development, at
  `rust/otap-dataflow/v0.65.0` on 2026-11-09 [C4][C7]. Advertised traits:
  - thread-per-core, zero-copy;
  - DataFusion-based transforms;
  - Parquet exporter;
  - "embeddable".

  Profiles support in OTAP is listed as future work [C4].
- **Implication:** Treat OTAP as an *optional* ingest path behind a feature flag. Track the Draft
  spec; don't let it shape on-disk formats until it stabilizes.

---

## Open questions / items to re-verify before decisions

1. OSS availability of ClickHouse SharedMergeTree: inferred Cloud-only from [C12][C13]. Confirm
   with an explicit statement.
2. Loki `dataobj` maturity: experimental vs GA [C31].
3. Production readiness of VictoriaLogs/VictoriaTraces object-storage tiers [C43].
4. Exact enterprise feature splits (GreptimeDB, VictoriaMetrics, OpenObserve, SigNoz) and current
   SaaS pricing (intentionally not captured).
5. Whether any surveyed database already accepts OTAP natively (negative claim in G6 is
   unverified).
6. The original publication dates for [C76], [C85], [C103].
7. The ACM final version of the Loom paper: re-fetch for exact numbers, since direct PDF fetch
   timed out [C93].
