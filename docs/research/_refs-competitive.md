# Bibliography — Competitive, licensing and OTLP research

Companion to [`competitive-analysis.md`](./competitive-analysis.md). Format:
`[C<n>] Title/Source. Publisher. Date. URL. Accessed 2026-11.`

"n.d." = no publication date shown on the page (living docs, repositories).
Where a date is a release/commit date, it was read from the GitHub API on 2026-11-14 (UTC).
Fetch notes are given where a source could not be retrieved directly.

## OpenTelemetry / OTLP / OTAP

- [C1] OTLP Specification 1.11.1. OpenTelemetry. n.d. (spec version 1.11.1). https://opentelemetry.io/docs/specs/otlp/. Accessed 2026-11.
- [C2] opentelemetry-proto release v1.11.1. open-telemetry/opentelemetry-proto (GitHub). 2026-09-29. https://github.com/open-telemetry/opentelemetry-proto/releases/tag/v1.11.1. Accessed 2026-11.
- [C3] google/rpc/error_details.proto (RetryInfo, BadRequest). googleapis/googleapis (GitHub). n.d. https://github.com/googleapis/googleapis/blob/master/google/rpc/error_details.proto. Accessed 2026-11.
- [C4] OpenTelemetry Protocol with Apache Arrow — README. open-telemetry/otel-arrow (GitHub). n.d. https://github.com/open-telemetry/otel-arrow. Accessed 2026-11.
- [C5] OpenTelemetry Arrow Protocol (OTAP) Formal Specification ("Status: Draft"). open-telemetry/otel-arrow (GitHub). n.d. https://github.com/open-telemetry/otel-arrow/blob/main/docs/otap-spec.md. Accessed 2026-11.
- [C6] Apache Arrow OTLP Receiver (otelarrowreceiver) README — stability table. open-telemetry/opentelemetry-collector-contrib (GitHub). n.d. https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/receiver/otelarrowreceiver/README.md. Accessed 2026-11.
- [C7] otap-dataflow release rust/otap-dataflow/v0.65.0. open-telemetry/otel-arrow (GitHub). 2026-11-09. https://github.com/open-telemetry/otel-arrow/releases/tag/rust/otap-dataflow/v0.65.0. Accessed 2026-11.
- [C8] prost `encoding.rs` (string::merge UTF-8 validation). tokio-rs/prost (GitHub). n.d. https://github.com/tokio-rs/prost/blob/master/prost/src/encoding.rs. Accessed 2026-11.
- [C9] tonic `codec/mod.rs` (DEFAULT_MAX_RECV_MESSAGE_SIZE = 4 MiB). grpc/grpc-rust (GitHub; formerly hyperium/tonic). n.d. https://github.com/grpc/grpc-rust/blob/master/tonic/src/codec/mod.rs. Accessed 2026-11.

## ClickHouse / ClickStack / HyperDX

- [C10] ClickHouse repository (license Apache-2.0). ClickHouse Inc. (GitHub). n.d. https://github.com/ClickHouse/ClickHouse. Accessed 2026-11.
- [C11] MergeTree table engine. ClickHouse Docs. n.d. https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree. Accessed 2026-11.
- [C12] SharedMergeTree table engine. ClickHouse Docs (Cloud features section). n.d. https://clickhouse.com/docs/products/cloud/features/infrastructure/shared-merge-tree. Accessed 2026-11.
- [C13] ClickHouse Cloud boosts performance with SharedMergeTree and Lightweight Updates. ClickHouse Blog (T. Schreiber). 2023-08-17. https://clickhouse.com/blog/clickhouse-cloud-boosts-performance-with-sharedmergetree-and-lightweight-updates. Accessed 2026-11.
- [C14] ClickHouse Acquires HyperDX to Accelerate the Future of Observability. Business Wire. 2025-03-13. https://www.businesswire.com/news/home/20250313954782/en/ClickHouse-Acquires-HyperDX-to-Accelerate-the-Future-of-Observability. Accessed 2026-11.
- [C15] ClickStack: A High-Performance OSS Observability Stack on ClickHouse. ClickHouse Blog (M. Shi). 2025-05-29. https://clickhouse.com/blog/clickstack-a-high-performance-oss-observability-stack-on-clickhouse. Accessed 2026-11.
- [C16] ClickStack product page (FAQ on licenses/components). ClickHouse. n.d. https://clickhouse.com/clickstack. Accessed 2026-11.
- [C17] Introducing Managed ClickStack and redefining the economics of observability. ClickHouse Blog. 2026-02-04. https://clickhouse.com/blog/introducing-managed-clickstack-beta. Accessed 2026-11.
- [C18] Open House observability announcements: MCP server, AI Notebooks, and ClickStack Cloud. ClickHouse Blog. 2026-05-27. https://clickhouse.com/blog/observability-mcp-server-ai-notebooks. Accessed 2026-11.
- [C19] Announcing General Availability of ClickHouse Full-text Search. ClickHouse Blog (M. Peignon). 2026-03-10. https://clickhouse.com/blog/full-text-search-ga-release. Accessed 2026-11.
- [C20] Do you still need Elasticsearch for log analytics? ClickHouse says no. ClickHouse Blog. 2026 (page metadata 2026-05-22). https://clickhouse.com/blog/elasticsearch-log-analytics-clickhouse. Accessed 2026-11.
- [C21] HyperDX repository (license MIT). hyperdxio/hyperdx (GitHub). n.d. https://github.com/hyperdxio/hyperdx. Accessed 2026-11.
- [C22] clickhouseexporter `traces_table.sql`. open-telemetry/opentelemetry-collector-contrib (GitHub). n.d. https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/exporter/clickhouseexporter/internal/sqltemplates/traces_table.sql. Accessed 2026-11.
- [C23] clickhouseexporter `traces_id_ts_lookup_table.sql`. open-telemetry/opentelemetry-collector-contrib (GitHub). n.d. https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/exporter/clickhouseexporter/internal/sqltemplates/traces_id_ts_lookup_table.sql. Accessed 2026-11.
- [C24] chDB — in-process OLAP SQL engine powered by ClickHouse (license Apache-2.0). chdb-io/chdb (GitHub). n.d. https://github.com/chdb-io/chdb. Accessed 2026-11.
- [C25] clickhouseexporter `traces_json_table.sql` and README stability table. open-telemetry/opentelemetry-collector-contrib (GitHub). n.d. https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/clickhouseexporter. Accessed 2026-11.

## Grafana Loki / Tempo / Mimir, Prometheus

- [C26] Grafana, Loki, and Tempo will be relicensed to AGPLv3. Grafana Labs Blog (R. Dutt). 2021-04-21. https://grafana.com/blog/grafana-loki-tempo-relicensing-to-agplv3/. Accessed 2026-11.
- [C27] Announcing Grafana Mimir. Grafana Labs Blog (T. Wilkie). 2022-03-31. https://grafana.com/blog/announcing-grafana-mimir/. Accessed 2026-11.
- [C28] Loki architecture. Grafana Loki documentation. n.d. https://grafana.com/docs/loki/latest/get-started/architecture/. Accessed 2026-11.
- [C29] Loki 3.0 release: Bloom filters, native OpenTelemetry support, and more! Grafana Labs Blog. 2024-04-10. https://grafana.com/blog/grafana-loki-3-0-release-all-the-new-features/. Accessed 2026-11.
- [C30] Manage bloom filter building and querying (Experimental). Grafana Loki documentation. n.d. https://grafana.com/docs/loki/latest/operations/query-acceleration-blooms/. Accessed 2026-11.
- [C31] DataObj Package Documentation (`pkg/dataobj/README.md`). grafana/loki (GitHub). n.d. https://github.com/grafana/loki/blob/main/pkg/dataobj/README.md. Accessed 2026-11.
- [C32] Ingesting logs to Loki using OpenTelemetry Collector. Grafana Loki documentation. n.d. https://grafana.com/docs/loki/latest/send-data/otel/. Accessed 2026-11.
- [C33] About the Tempo architecture (Tempo 3.0). Grafana Tempo documentation. n.d. https://grafana.com/docs/tempo/latest/reference-tempo-architecture/about-tempo-architecture/. Accessed 2026-11.
- [C34] Tempo release v3.0.0. grafana/tempo (GitHub). 2026-05-28. https://github.com/grafana/tempo/releases/tag/v3.0.0. Accessed 2026-11.
- [C35] About ingest storage architecture. Grafana Mimir documentation. n.d. https://grafana.com/docs/mimir/latest/get-started/about-grafana-mimir-architecture/about-ingest-storage-architecture/. Accessed 2026-11.
- [C36] Mimir release mimir-3.0.0. grafana/mimir (GitHub). 2025-10-31. https://github.com/grafana/mimir/releases/tag/mimir-3.0.0. Accessed 2026-11.
- [C37] How we scaled our new Prometheus TSDB Grafana Mimir to 1 billion active series. Grafana Labs Blog (M. Pracucci). 2022-04-09. https://grafana.com/blog/how-we-scaled-our-new-prometheus-tsdb-grafana-mimir-to-1-billion-active-series/. Accessed 2026-11.
- [C38] Storage. Prometheus documentation. n.d. https://prometheus.io/docs/prometheus/latest/storage/. Accessed 2026-11.
- [C39] Announcing Prometheus 3.0. Prometheus Blog. 2024-11-14. https://prometheus.io/blog/2024/11/14/prometheus-3-0/. Accessed 2026-11.
- [C40] Epic: Delta Temporality support in prometheus (#17649). prometheus/prometheus (GitHub). Opened 2025-12-04. https://github.com/prometheus/prometheus/issues/17649. Accessed 2026-11.

## VictoriaMetrics / VictoriaLogs / VictoriaTraces

- [C41] VictoriaMetrics single-node documentation. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/. Accessed 2026-11.
- [C42] VictoriaMetrics repository and LICENSE history (Apache-2.0; "open-sourcing single-node version" 2019-05-22). VictoriaMetrics (GitHub). n.d. https://github.com/VictoriaMetrics/VictoriaMetrics. Accessed 2026-11.
- [C43] VictoriaLogs documentation. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victorialogs/. Accessed 2026-11.
- [C44] VictoriaLogs: Key Concepts. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victorialogs/keyconcepts/. Accessed 2026-11.
- [C45] VictoriaTraces documentation. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victoriatraces/. Accessed 2026-11.
- [C46] VictoriaTraces CHANGELOG: Year 2025. VictoriaMetrics. 2025 (latest entry 2025-11-19). https://docs.victoriametrics.com/victoriatraces/changelog/changelog_2025/. Accessed 2026-11.
- [C47] VictoriaLogs vs Loki, Elasticsearch, OpenSearch, SigNoz and ClickStack on structured log ingestion. VictoriaMetrics Blog (C. Le). 2026-10-29. https://victoriametrics.com/blog/structured-log-ingestion-benchmark/. Accessed 2026-11.
- [C48] VictoriaMetrics Enterprise. VictoriaMetrics. n.d. https://victoriametrics.com/products/enterprise/. Accessed 2026-11.

## GreptimeDB, OpenObserve, Parseable, Quickwit, SigNoz, Uptrace

- [C49] GreptimeDB v1.0 GA Is Here. Greptime Blog (J. Feng). 2026-04-14. https://greptime.com/blogs/2026-04-14-greptimedb-v1-ga-release. Accessed 2026-11.
- [C50] GreptimeDB v1.0.0 release notes. GreptimeDB Documentation. 2026-04-08. https://docs.greptime.com/release-notes/release-1-0-0/. Accessed 2026-11.
- [C51] Storage Engine (Mito). GreptimeDB Documentation (contributor guide). n.d. https://docs.greptime.com/contributor-guide/datanode/storage-engine/. Accessed 2026-11.
- [C52] GreptimeDB Table Engines. GreptimeDB Documentation. n.d. https://docs.greptime.com/reference/about-greptimedb-engines/. Accessed 2026-11.
- [C53] GreptimeDB Takes on the Billion-JSON-Document Challenge. Greptime Blog (N. Sun). 2025-03-18. https://greptime.com/blogs/2025-03-18-jsonbench-greptimedb-performance. Accessed 2026-11.
- [C54] GreptimeDB repository (license Apache-2.0; `Cargo.toml`). GreptimeTeam (GitHub). n.d. https://github.com/GreptimeTeam/greptimedb. Accessed 2026-11.
- [C55] OpenObserve repository (license AGPL-3.0; README; `Cargo.toml`). openobserve (GitHub). n.d. https://github.com/openobserve/openobserve. Accessed 2026-11.
- [C56] OpenObserve commit "change license" (Apache-2.0 → AGPL-3.0). openobserve (GitHub). 2023-11-26. https://github.com/openobserve/openobserve/commit/9913bdeb1e. Accessed 2026-11.
- [C57] OpenObserve vs Elasticsearch: Performance Benchmarking at 1.1 TB Scale. OpenObserve Blog (S. Kumari). 2026-06-03. https://openobserve.ai/blog/elasticsearch-openobserve-benchmarking/. Accessed 2026-11.
- [C58] o2-vs-elasticsearch-benchmark repository. openobserve (GitHub). 2026. https://github.com/openobserve/o2-vs-elasticsearch-benchmark. Accessed 2026-11.
- [C59] Parseable repository (license AGPL-3.0; README; `Cargo.toml`). parseablehq (GitHub). n.d. https://github.com/parseablehq/parseable. Accessed 2026-11.
- [C60] Parseable commit "Update license and fix Dockerfile (#105)" (Apache-2.0 → AGPL-3.0). parseablehq (GitHub). 2022-05-10. https://github.com/parseablehq/parseable/commit/0821793f54. Accessed 2026-11.
- [C61] Parseable Pricing. Parseable. n.d. https://www.parseable.com/pricing. Accessed 2026-11.
- [C62] Datadog acquires Quickwit. Datadog Blog. 2025-01-09. https://www.datadoghq.com/blog/datadog-acquires-quickwit/. Accessed 2026-11.
- [C63] Quickwit commit "Relicense to Apache 2.0 (#5645)". quickwit-oss/quickwit (GitHub). 2025-01-23. https://github.com/quickwit-oss/quickwit/commit/3bb2781604a50bab891c57812eedd42a0a32e712. Accessed 2026-11.
- [C64] Quickwit Architecture (v0.9.0 docs). Quickwit. n.d. https://quickwit.io/docs/overview/architecture. Accessed 2026-11.
- [C65] Quickwit release v0.9.0. quickwit-oss/quickwit (GitHub). 2026-07-25. https://github.com/quickwit-oss/quickwit/releases/tag/v0.9.0. Accessed 2026-11.
- [C66] Datadog Acquires Quickwit (secondary commentary on AGPL→Apache change). Chinstrap Community (H. Meeker). 2025-02-11. https://chinstrap.community/datadog-acquires-quickwit/. Accessed 2026-11.
- [C67] SigNoz LICENSE (MIT Expat outside `ee/` and `cmd/enterprise/`). SigNoz (GitHub). n.d. https://github.com/SigNoz/signoz/blob/main/LICENSE. Accessed 2026-11.
- [C68] SigNoz Enterprise license (`ee/LICENSE`). SigNoz (GitHub). n.d. https://github.com/SigNoz/signoz/blob/main/ee/LICENSE. Accessed 2026-11.
- [C69] SigNoz architecture. SigNoz Docs. n.d. https://signoz.io/docs/architecture/. Accessed 2026-11.
- [C70] Uptrace repository and README (ClickHouse + PostgreSQL). uptrace (GitHub). n.d. https://github.com/uptrace/uptrace. Accessed 2026-11.
- [C71] Uptrace commit "chore: re-license under agpl" (BSL 1.1 → AGPL-3.0). uptrace (GitHub). 2023-10-13. https://github.com/uptrace/uptrace/commit/896e2011ea. Accessed 2026-11.

## Elasticsearch / OpenSearch

- [C72] FAQ on Software Licensing. Elastic. n.d. https://www.elastic.co/pricing/faq/licensing. Accessed 2026-11.
- [C73] Elasticsearch LICENSE.txt (AGPL-3.0-only / SSPL-1.0 / ELv2 triple license; x-pack ELv2 only). elastic/elasticsearch (GitHub). n.d. https://github.com/elastic/elasticsearch/blob/main/LICENSE.txt. Accessed 2026-11.
- [C74] Elastic License 2.0 (text). Elastic. n.d. https://www.elastic.co/licensing/elastic-license. Accessed 2026-11.
- [C75] Elastic Announces Elasticsearch Logsdb Index Mode to Reduce Log Data Storage Footprint by Up to 65%. Elastic Investor Relations / Business Wire. 2024-12-13. https://ir.elastic.co/News--Events/news/news-details/2024/Elastic-Announces-Elasticsearch-Logsdb-Index-Mode-to-Reduce-Log-Data-Storage-Footprint-by-Up-to-65/default.aspx. Accessed 2026-11.
- [C76] Elasticsearch is open source again. Elastic Blog. n.d. (2024; exact date not verified). https://www.elastic.co/blog/elasticsearch-is-open-source-again. Accessed 2026-11.
- [C77] Linux Foundation Announces OpenSearch Software Foundation. The Linux Foundation. 2024-09-16. https://www.linuxfoundation.org/press/linux-foundation-announces-opensearch-software-foundation-to-foster-open-collaboration-in-search-and-analytics. Accessed 2026-11.
- [C78] OpenSearch repository (license Apache-2.0). opensearch-project (GitHub). n.d. https://github.com/opensearch-project/OpenSearch. Accessed 2026-11.
- [C79] Benchmarking OpenSearch and Elasticsearch. Trail of Bits Blog (E. Downing). 2025-03-06. https://blog.trailofbits.com/2025/03/06/benchmarking-opensearch-and-elasticsearch/. Accessed 2026-11.

## Pinot / StarTree, Druid / Imply, InfluxDB 3

- [C80] Architecture. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/basics/architecture. Accessed 2026-11.
- [C81] Tiered storage for Apache Pinot in StarTree Cloud — Architecture. StarTree Docs. n.d. (page metadata 2026-01-27). https://docs.startree.ai/corecapabilities/manage-data/set-up-tiered-storage/architecture. Accessed 2026-11.
- [C82] StarTree Cloud Architecture. StarTree Docs. n.d. https://docs.startree.ai/getstarted/deployment/components_deployed. Accessed 2026-11.
- [C83] Architecture. Apache Druid documentation. n.d. https://druid.apache.org/docs/latest/design/architecture/. Accessed 2026-11.
- [C84] Imply Launches Imply Lumi: The Industry's First Observability Warehouse. Business Wire. 2025-09-08. https://www.businesswire.com/news/home/20250908960771/en/Imply-Launches-Imply-Lumi-The-Industrys-First-Observability-Warehouse. Accessed 2026-11.
- [C85] InfluxDB 3 Open Source Now in Public Alpha Under MIT/Apache 2 License. InfluxData Blog (P. Dix). n.d. (page shows "updated 2025-11-20"; original publication date not verified). https://www.influxdata.com/blog/influxdb3-open-source-public-alpha/. Accessed 2026-11.
- [C86] InfluxData Announces General Availability of InfluxDB 3 Core and InfluxDB 3 Enterprise. InfluxData. 2025-04-15. https://www.influxdata.com/blog/influxdata-announces-influxdb-3-OSS-GA/. Accessed 2026-11.
- [C87] InfluxDB 3 Core & Enterprise GA: The Next Generation Time Series Platform (FDAP architecture). InfluxData Blog (P. Dix). Page shows "updated 2026-09-30". https://www.influxdata.com/blog/influxdb-3-oss-ga/. Accessed 2026-11.
- [C88] InfluxDB repository (LICENSE-APACHE, LICENSE-MIT; `Cargo.toml`). influxdata (GitHub). n.d. https://github.com/influxdata/influxdb. Accessed 2026-11.

## Axiom, Honeycomb, Loom

- [C89] Architecture. Axiom Docs. n.d. https://axiom.co/docs/platform-overview/architecture. Accessed 2026-11.
- [C90] Virtualizing Our Storage Engine. Honeycomb Blog (H. Edmands). 2024-05-28. https://www.honeycomb.io/blog/virtualizing-storage-engine. Accessed 2026-11.
- [C91] How Honeycomb Used Serverless to Speed up Their Servers: Jessica Kerr at QCon San Francisco 2022. InfoQ. 2022-10. https://www.infoq.com/news/2022/10/honeycomb-serverless/. Accessed 2026-11.
- [C92] Honeycomb Pricing. Honeycomb. n.d. https://www.honeycomb.io/pricing. Accessed 2026-11.
- [C93] F. Solleza, S. Li, W. Sun, R. Tang, M. Schwarzkopf, A. Crotty, D. Cohen, N. Tatbul, S. Zdonik. "Loom: Efficient Capture and Querying of High-Frequency Telemetry." SOSP '25, ACM. 2025-10. https://etos.cs.brown.edu/publications/papers/loom:sosp25.pdf (DOI https://doi.org/10.1145/3731569.3764853). Accessed 2026-11. Fetch note: direct PDF fetch timed out and DOI returned HTTP 403 to our client; abstract/author list verified via search-engine index of the PDF.
- [C94] Loom prototype repository (no LICENSE file; GitHub API license = null). fsolleza/loom (GitHub). Last push 2025-10-08. https://github.com/fsolleza/loom. Accessed 2026-11.
- [C95] Loom artifact evaluation repository ("Mach" = former name). fsolleza/mach-sosp-2025-artifact-evaluation (GitHub). Last push 2025-09-06. https://github.com/fsolleza/mach-sosp-2025-artifact-evaluation. Accessed 2026-11.

## Benchmarks

- [C96] ClickBench: a Benchmark For Analytical Databases (README; results site https://benchmark.clickhouse.com/). ClickHouse (GitHub). n.d. https://github.com/ClickHouse/ClickBench. Accessed 2026-11.
- [C97] ClickBench LICENSE (CC BY-NC-SA 4.0). ClickHouse (GitHub). n.d. https://github.com/ClickHouse/ClickBench/blob/main/LICENSE. Accessed 2026-11.
- [C98] JSONBench: a Benchmark For Data Analytics On JSON (README: "now a part of ClickBench … no longer maintained"; results at https://benchmark.clickhouse.com/json/). ClickHouse (GitHub). n.d. https://github.com/ClickHouse/JSONBench. Accessed 2026-11.
- [C99] Time Series Benchmark Suite (TSBS). timescale (GitHub). n.d. https://github.com/timescale/tsbs. Accessed 2026-11.
- [C100] prometheus-benchmark. VictoriaMetrics (GitHub). n.d. https://github.com/VictoriaMetrics/prometheus-benchmark. Accessed 2026-11.

## Licensing (own-code options)

- [C101] Business Source License 1.1. MariaDB. n.d. https://mariadb.com/bsl11/. Accessed 2026-11.
- [C102] FSL — Functional Source License. Sentry / fsl.software. n.d. https://fsl.software/. Accessed 2026-11.
- [C103] Introducing the Functional Source License: Freedom without Free-riding. Sentry Blog. n.d. (original date not verified). https://blog.sentry.io/introducing-the-functional-source-license-freedom-without-free-riding/. Accessed 2026-11.
- [C104] March 2019 License-Review Summary (SSPL withdrawn from review). Open Source Initiative. 2019-04-01. https://opensource.org/blog/licensereview032019. Accessed 2026-11.
- [C105] Server Side Public License (text). MongoDB. n.d. https://www.mongodb.com/legal/licensing/server-side-public-license. Accessed 2026-11.
- [C106] Redis is now available under the AGPLv3 open source license. Redis Blog (R. Trollope). 2025-05-01. https://redis.io/blog/agplv3/. Accessed 2026-11.
- [C107] GNU Affero General Public License version 3. Open Source Initiative. n.d. https://opensource.org/license/agpl-v3. Accessed 2026-11.

## Rust dependency licensing

- [C108] crates.io API crate metadata (license field of max stable version) for: tokio, tonic, tonic-prost, prost, prost-build, opentelemetry-proto, arrow, parquet, datafusion, object_store, zstd, zstd-safe, zstd-sys, lz4_flex, crc32c, crc32fast, roaring, xorf, serde, toml, tracing, axum, hyper, rustls, aws-lc-rs, aws-lc-sys, ring, clap, proptest, criterion, tempfile, bytes, parking_lot, memmap2, thiserror, anyhow, flate2, miniz_oxide. crates.io. Queried 2026-11-14. https://crates.io/api/v1/crates/<name> (human pages: https://crates.io/crates/<name>). Accessed 2026-11.
- [C109] ring LICENSE (current). briansmith/ring (GitHub). n.d. https://github.com/briansmith/ring/blob/main/LICENSE. Accessed 2026-11.
- [C110] ring LICENSE as of commit 6f41595 (pre-2025; OpenSSL + SSLeay + ISC + MIT). briansmith/ring (GitHub). n.d. https://github.com/briansmith/ring/blob/6f4159567deb1a3d7b15108556360f97a2b57124/LICENSE. Accessed 2026-11.
- [C111] RUSTSEC-2025-0007: ring is unmaintained (withdrawn). RustSec Advisory Database. 2025-02-21 (modified 2025-03-06). https://rustsec.org/advisories/RUSTSEC-2025-0007. Accessed 2026-11.
- [C112] Zstandard README ("dual-licensed under BSD OR GPLv2") and LICENSE/COPYING. facebook/zstd (GitHub). n.d. https://github.com/facebook/zstd. Accessed 2026-11.
- [C113] zstd-sys `Cargo.toml` (license = "BSD-3-Clause AND BSD-2-Clause"; bundles zstd/LICENSE and zstd/COPYING). gyscos/zstd-rs (GitHub). n.d. https://github.com/gyscos/zstd-rs/blob/main/zstd-safe/zstd-sys/Cargo.toml. Accessed 2026-11.
- [C114] aws-lc-rs repository. aws (GitHub). n.d. https://github.com/aws/aws-lc-rs. Accessed 2026-11.
- [C115] arrow-rs repository (Apache-2.0; NOTICE.txt). apache (GitHub). n.d. https://github.com/apache/arrow-rs. Accessed 2026-11.
- [C116] DataFusion repository (Apache-2.0; NOTICE.txt). apache (GitHub). n.d. https://github.com/apache/datafusion. Accessed 2026-11.

## Repository metadata snapshot

- [C117] GitHub REST API repository/release metadata (license SPDX, latest releases, LICENSE-file commit histories) for all repositories named in competitive-analysis.md §0. GitHub. Queried 2026-11-14 (UTC). https://docs.github.com/en/rest/repos/repos. Accessed 2026-11.

## Addenda

- [C118] Live log and prosper: Elasticsearch newly specialized logsdb index mode. Elasticsearch Labs (M. Settle, G. Kobar, A. Siddiqi). 2024-12-11. https://www.elastic.co/search-labs/blog/elasticsearch-logsdb-index-mode. Accessed 2026-11.
