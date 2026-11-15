# References

Consolidated bibliography. Each entry was fetched or cross-checked by the research pass;
entries marked partial were verified from abstract/metadata only.

| Prefix | Covers | Cited from |
|---|---|---|
| [P] | Papers | literature-review.md |
| [S] | Production systems | architecture-comparison.md |
| [E] | Storage-engine sources | storage-engine-tradeoffs.md |
| [C] | Competitive/licensing/OTLP | competitive-analysis.md |

## Contents

- [Part P - Research papers](#part-p---research-papers) ([P1]-[P47])
- [Part S - Production systems](#part-s---production-systems) ([S1]-[S92])
- [Part E - Storage-engine sources](#part-e---storage-engine-sources) ([E1]-[E127])
- [Part C - Competitive, licensing and OTLP](#part-c---competitive-licensing-and-otlp) ([C1]-[C118])

## Part P - Research papers

<!-- from _refs-papers.md -->

Bibliography for `literature-review.md`. Compiled 2026-11-13/14.

How to read the `Verified` field:

- **yes**: we retrieved the paper itself (publisher or author PDF, or the official abstract
  page) and checked the title, authors, venue and year against it. Every number quoted in
  the review was read from that source.
- **partial**: we checked the metadata against at least one authoritative source, such as
  Crossref, an ACM DL/USENIX/VLDB landing page or the arXiv API, but read only the abstract
  or excerpts. In a few cases, noted inline, the citation comes only secondhand from another
  paper's bibliography. Treat any claim about content beyond the abstract as unverified.

Artifact licenses were checked with the GitHub REST API (`license.spdx_id`) or by reading the
repository's LICENSE file, in November 2026. "none found" means the repository has no license
file that GitHub detects. Under default copyright, all rights are then reserved, so the code
must not be copied into this project.

### Primary papers

- [P1] Franco Solleza, Shihang Li, William Sun, Richard Tang, Malte Schwarzkopf, Andrew Crotty, David Cohen, Nesime Tatbul, Stan Zdonik. "Loom: Efficient Capture and Querying of High-Frequency Telemetry." ACM SOSP '25 (31st Symposium on Operating Systems Principles), Seoul, Oct 13-16, 2025, pp. 512-528. https://doi.org/10.1145/3731569.3764853 (author PDF: https://etos.cs.brown.edu/publications/papers/loom:sosp25.pdf; paper licensed CC BY 4.0). (Artifact: https://github.com/fsolleza/loom, License: none found; artifact-evaluation repo https://github.com/fsolleza/mach-sosp-2025-artifact-evaluation, License: none found, apart from vendored third-party code such as FishStore (MIT) and Valkey). Verified: yes
- [P2] Ziheng Wang, Junyu Wei, Alex Aiken, Guangyan Zhang, Jacob O. Torring, Rain Jiang, Chenyu Jiang, Wei Xu. "LogCloud: Fast Search of Compressed Logs on Object Storage." PVLDB 18(8): 2362-2370, 2025. https://doi.org/10.14778/3742728.3742733 (PDF: https://www.vldb.org/pvldb/vol18/p2362-wang.pdf). (Artifact: https://github.com/marsupialtail/rottnest-vldb-repro, License: MIT; underlying library https://github.com/marsupialtail/rottnest, License: Apache-2.0). Verified: yes (metadata and design sections). Results pages 2367-2369 could not be text-extracted, so only the result figures stated in the abstract and introduction are quoted.
- [P3] Colin Adams, Luis Alonso, Benjamin Atkin, John Banning, Sumeer Bhola, Rick Buskens, Ming Chen, Xi Chen, Yoo Chung, Qin Jia, Nick Sakharov, George Talbot, Adam Tart, Nick Taylor. "Monarch: Google's Planet-Scale In-Memory Time Series Database." PVLDB 13(12): 3181-3194, 2020. https://www.vldb.org/pvldb/vol13/p3181-adams.pdf (the DOI registered at Crossref, and printed in the paper, is the irregular `10.14778/3181-3194`). (Artifact: none found; proprietary). Verified: yes
- [P4] Tuomas Pelkonen, Scott Franklin, Justin Teller, Paul Cavallaro, Qi Huang, Justin Meza, Kaushik Veeraraghavan. "Gorilla: A Fast, Scalable, In-Memory Time Series Database." PVLDB 8(12): 1816-1827, 2015. https://www.vldb.org/pvldb/vol8/p1816-teller.pdf. (Artifact: none for the paper itself. The related open-source engine https://github.com/facebookarchive/beringei uses a BSD License per its LICENSE file and is archived. We did not verify that Beringei matches the paper's implementation.) Verified: yes. The DOI was not verified.
- [P5] Jiachen Shi, Jingyi Yang, Gao Cong, Xiaoli Li. "NEXT: A New Secondary Index Framework for LSM-based Data Storage." Proc. ACM Manag. Data 3(3) (SIGMOD 2025), Article 193, June 2025. https://doi.org/10.1145/3725330. (Artifact: none found). Verified: partial. Abstract and introduction excerpts only; the ACM PDF was blocked by bot protection.
- [P6] Patrick O'Neil, Edward Cheng, Dieter Gawlick, Elizabeth O'Neil. "The Log-Structured Merge-Tree (LSM-Tree)." Acta Informatica 33(4): 351-385, 1996. https://doi.org/10.1007/s002360050048. (Artifact: n/a). Verified: partial. Metadata comes from Crossref, and the content description is limited to the paper's well-known core mechanism.

### LSM-tree design and tuning

- [P7] Niv Dayan, Manos Athanassoulis, Stratos Idreos. "Monkey: Optimal Navigable Key-Value Store." SIGMOD 2017, pp. 79-94. https://doi.org/10.1145/3035918.3064054. (Artifact: none found). Verified: yes (abstract)
- [P8] Niv Dayan, Stratos Idreos. "Dostoevsky: Better Space-Time Trade-Offs for LSM-Tree Based Key-Value Stores via Adaptive Removal of Superfluous Merging." SIGMOD 2018. https://doi.org/10.1145/3183713.3196927. (Artifact: none found). Verified: partial (abstract and introduction excerpt; page numbers not verified)
- [P9] Lanyue Lu, Thanumalayan Sankaranarayana Pillai, Andrea C. Arpaci-Dusseau, Remzi H. Arpaci-Dusseau. "WiscKey: Separating Keys from Values in SSD-Conscious Storage." USENIX FAST '16, pp. 133ff, 2016. https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu. Journal version: ACM Transactions on Storage 13(1), 2017 (adds author Hariharan Gopalakrishnan), https://doi.org/10.1145/3033273. (Artifact: none found). Verified: yes (FAST PDF read)

### Indexing, filters, bitmaps

- [P10] Tim Kraska, Alex Beutel, Ed H. Chi, Jeffrey Dean, Neoklis Polyzotis. "The Case for Learned Index Structures." SIGMOD 2018. https://doi.org/10.1145/3183713.3196909 (preprint arXiv:1712.01208). (Artifact: none from the paper. The later RMI implementation https://github.com/learnedsystems/RMI is MIT-licensed and is not the paper's original code.) Verified: yes (abstract)
- [P11] Samy Chambi, Daniel Lemire, Owen Kaser, Robert Godin. "Better bitmap performance with Roaring bitmaps." Software: Practice and Experience, 2016 (arXiv:1402.6407). https://arxiv.org/abs/1402.6407. (Artifact: https://github.com/RoaringBitmap/CRoaring, License: Apache-2.0 or MIT, dual; Rust port https://github.com/RoaringBitmap/roaring-rs, License: Apache-2.0 per GitHub). Verified: partial (arXiv abstract; journal volume and pages not verified)
- [P12] Daniel Lemire, Gregory Ssi-Yan-Kai, Owen Kaser. "Consistently faster and smaller compressed bitmaps with Roaring." Software: Practice and Experience 46(11): 1547-1569, 2016. https://doi.org/10.1002/spe.2402 (arXiv:1603.06549). (Artifact: as P11). Verified: yes (Crossref and arXiv abstract)
- [P13] Daniel Lemire, Owen Kaser, Nathan Kurz, Luca Deri, Chris O'Hara, Francois Saint-Jacques, Gregory Ssi-Yan-Kai. "Roaring Bitmaps: Implementation of an Optimized Software Library." Software: Practice and Experience, 2018 (arXiv:1709.07821). https://arxiv.org/abs/1709.07821. (Artifact: https://github.com/RoaringBitmap/CRoaring, License: Apache-2.0 or MIT). Verified: partial (arXiv abstract; journal metadata not verified)
- [P14] Stratos Idreos, Martin L. Kersten, Stefan Manegold. "Database Cracking." CIDR 2007, pp. 68-78. https://stratos.seas.harvard.edu/publications/database-cracking. (Artifact: none found). Verified: yes (abstract)
- [P15] Burton H. Bloom. "Space/Time Trade-offs in Hash Coding with Allowable Errors." Communications of the ACM 13(7): 422-426, 1970. https://doi.org/10.1145/362686.362692. (Artifact: n/a). Verified: partial (Crossref metadata)
- [P16] Thomas Mueller Graf, Daniel Lemire. "Xor Filters: Faster and Smaller Than Bloom and Cuckoo Filters." ACM Journal of Experimental Algorithmics 25, 2020. https://doi.org/10.1145/3376122 (arXiv:1912.08258). (Artifact: https://github.com/FastFilter/xor_singleheader, License: Apache-2.0; Rust crate https://github.com/ayazhafiz/xorf, License: MIT). Verified: yes (Crossref and arXiv abstract)
- [P17] Thomas Mueller Graf, Daniel Lemire. "Binary Fuse Filters: Fast and Smaller Than Xor Filters." ACM Journal of Experimental Algorithmics 27, 2022. https://doi.org/10.1145/3510449 (arXiv:2201.01174). (Artifact: as P16). Verified: yes (Crossref and arXiv abstract)
- [P18] Peter C. Dillinger, Stefan Walzer. "Ribbon filter: practically smaller than Bloom and Xor." arXiv:2103.02515, 2021. https://arxiv.org/abs/2103.02515. (Artifact: implemented in RocksDB; the license was not re-checked in this review). Verified: partial (arXiv abstract; peer-reviewed venue, if any, not verified)
- [P19] Guido Moerkotte. "Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing." VLDB 1998, pp. 476-487. (No URL verified.) (Artifact: n/a). Verified: partial (secondhand only, from Loom's bibliography [P1])
- [P20] Lefteris Sidirourgos, Martin L. Kersten. "Column Imprints: A Secondary Index Structure." SIGMOD 2013, pp. 893-904. (No URL verified.) (Artifact: n/a). Verified: partial (secondhand only, from Loom's bibliography [P1])

### Compression

- [P21] Panagiotis Liakos, Katia Papakonstantinopoulou, Yannis Kotidis. "Chimp: Efficient Lossless Floating Point Compression for Time Series Databases." PVLDB 15(11): 3058-3070, 2022. https://doi.org/10.14778/3551793.3551852 (PDF: https://www.vldb.org/pvldb/vol15/p3058-liakos.pdf). (Artifact: https://github.com/panagiotisl/chimp, License: Apache-2.0). Verified: yes
- [P22] Ruiyuan Li, Zheng Li, Yi Wu, Chao Chen, Yu Zheng. "Elf: Erasing-based Lossless Floating-Point Compression." PVLDB 16(7): 1763-1776, 2023. https://doi.org/10.14778/3587136.3587149 (PDF: https://www.vldb.org/pvldb/vol16/p1763-li.pdf). (Artifact: https://github.com/Spatio-Temporal-Lab/elf, License: none found). Verified: yes
- [P23] Azim Afroozeh, Leonardo X. Kuffo, Peter Boncz. "ALP: Adaptive Lossless floating-Point Compression." Proc. ACM Manag. Data 1(4) (SIGMOD 2024), Dec 2023. https://doi.org/10.1145/3626717 (author PDF: https://ir.cwi.nl/pub/33334/33334.pdf). (Artifact: https://github.com/cwida/ALP, License: MIT). Verified: yes
- [P24] Peter Boncz, Thomas Neumann, Viktor Leis. "FSST: Fast Random Access String Compression." PVLDB 13: 2649-2661, 2020 (Crossref lists issue 12; the PDF footer says 13(11)). https://doi.org/10.14778/3407790.3407851 (PDF: https://www.vldb.org/pvldb/vol13/p2649-boncz.pdf). (Artifact: https://github.com/cwida/fsst, License: MIT). Verified: yes
- [P25] Maximilian Kuschewski, David Sauerwein, Adnan Alhomssi, Viktor Leis. "BtrBlocks: Efficient Columnar Compression for Data Lakes." Proc. ACM Manag. Data 1(2) (SIGMOD 2023), Article 118, June 2023. https://doi.org/10.1145/3589263. (Artifact: https://github.com/maxi-k/btrblocks, License: MIT). Verified: partial (abstract only)

### Log storage and search

- [P26] Kirk Rodrigues, Yu Luo, Ding Yuan. "CLP: Efficient and Scalable Search on Compressed Text Logs." USENIX OSDI '21, pp. 183-198, 2021. https://www.usenix.org/conference/osdi21/presentation/rodrigues. (Artifact: https://github.com/y-scope/clp, License: Apache-2.0). Verified: yes
- [P27] Rui Wang, Devin Gibson, Kirk Rodrigues, Yu Luo, Yun Zhang, Kaibo Wang, Yupeng Fu, Ting Chen, Ding Yuan. "muSlope: High Compression and Fast Search on Semi-Structured Logs." USENIX OSDI '24, pp. 529-544, 2024. https://www.usenix.org/conference/osdi24/presentation/wang-rui. (Artifact: none verified. We did not confirm whether it ships inside y-scope/clp.) Verified: yes
- [P28] Junyu Wei, Guangyan Zhang, Junchao Chen, Yang Wang, Weimin Zheng, Tingtao Sun, Jiesheng Wu, Jiangwei Jiang. "LogGrep: Fast and Cheap Cloud Log Storage by Exploiting both Static and Runtime Patterns." EuroSys '23, pp. 452-468 (pages per Loom's bibliography). https://doi.org/10.1145/3552326.3567484. Extended journal version: "Exploiting Data-pattern-aware Vertical Partitioning to Achieve Fast and Low-cost Cloud Log Storage," https://doi.org/10.1145/3643641 (venue not verified). (Artifact: https://github.com/THUBear-wjy/LogGrep, License: Apache-2.0; zstd variant https://github.com/THUBear-wjy/LogGrep-zstd, License: Apache-2.0). Verified: partial (abstract and extended-version abstract)
- [P29] Jieming Zhu, Shilin He, Pinjia He, Jinyang Liu, Michael R. Lyu. "Loghub: A Large Collection of System Log Datasets for AI-driven Log Analytics." IEEE ISSRE 2023 (venue per the repository description; arXiv v1 2020). https://arxiv.org/abs/2008.06448. (Artifact: https://github.com/logpai/loghub, License: custom "LICENSE OF LOGHUB", free for research or academic use with attribution; commercial terms unclear). Verified: partial (arXiv abstract; ISSRE metadata not verified)
- [P30] Benzhao Tang, Shiyu Yang, Zhitao Shen, Wenjie Zhang, Xuemin Lin, Zhihong Tian. "LogLite: Lightweight Plug-and-Play Streaming Log Compression." PVLDB 18(11), 2025 ("accepted by VLDB 2025" per arXiv; final DOI not verified). https://arxiv.org/abs/2507.10337. (Artifact: https://github.com/benzhaotang/LogLite, License: none found). Verified: partial (arXiv abstract)

### Analytical and monitoring systems

- [P31] Biswapesh Chattopadhyay et al. (Google). "Procella: Unifying serving and analytical data at YouTube." PVLDB 12(12): 2022-2034, 2019. https://doi.org/10.14778/3352063.3352121. (Artifact: none; proprietary). Verified: yes
- [P32] Ankur Agiwal, Kevin Lai, Gokul Nath Babu Manoharan, Indrajit Roy, Jagan Sankaranarayanan, Hao Zhang, Tao Zou, et al. (Google). "Napa: Powering Scalable Data Warehousing with Robust Query Performance at Google." PVLDB 14(12): 2986-2998, 2021 (Crossref gives 2986-2997). https://doi.org/10.14778/3476311.3476377. (Artifact: none; proprietary). Verified: yes (excerpts)
- [P33] Lior Abraham, John Allen, Oleksandr Barykin, Vinayak Borkar, Bhuwan Chopra, Ciprian Gerea, Daniel Merl, Josh Metzler, David Reiss, Subbu Subramanian, Janet L. Wiener, Okay Zed. "Scuba: Diving into Data at Facebook." PVLDB 6(11), 2013. https://www.vldb.org/pvldb/vol6/p1057-wiener.pdf. (Artifact: none; proprietary). Verified: yes (excerpts; the DOI was not verified)
- [P34] Jean-Francois Im, Kishore Gopalakrishna, Subbu Subramaniam, Mayank Shrivastava, Adwait Tumbde, Xiaotian Jiang, Jennifer Dai, Seunghyun Lee, Neha Pawar, Jialiang Li, Ravi Aringunram. "Pinot: Realtime OLAP for 530 Million Users." SIGMOD 2018, pp. 583-594. https://doi.org/10.1145/3183713.3190661. (Artifact: Apache Pinot; the license was not re-checked here). Verified: partial (Crossref, abstract and introduction excerpt)
- [P35] Fangjin Yang, Eric Tschetter, Xavier Leaute, Nelson Ray, Gian Merlino, Deep Ganguli. "Druid: A Real-time Analytical Data Store." SIGMOD 2014, pp. 157-168. https://doi.org/10.1145/2588555.2595631. (Artifact: Apache Druid; the license was not re-checked here). Verified: partial (Crossref and author-copy excerpts)
- [P36] Sergey Melnik, Andrey Gubarev, Jing Jing Long, Geoffrey Romer, Shiva Shivakumar, Matt Tolton, Theo Vassilakis. "Dremel: Interactive Analysis of Web-Scale Datasets." PVLDB 3(1-2): 330-339, 2010. https://doi.org/10.14778/1920841.1920886. (Artifact: none; proprietary). Verified: partial (Crossref metadata only)
- [P37] Sergey Melnik, Andrey Gubarev, Jing Jing Long, Geoffrey Romer, Shiva Shivakumar, Matt Tolton, Theo Vassilakis, Hossein Ahmadi, Dan Delorey, Slava Min, Mosha Pasumansky, Jeff Shute. "Dremel: A Decade of Interactive SQL Analysis at Web Scale." PVLDB 13(12): 3461-3472, 2020. https://doi.org/10.14778/3415478.3415568. (Artifact: none; proprietary). Verified: yes (abstract)

### Object storage, cloud-native telemetry, recent work (2023-2026)

- [P38] Dominik Durner, Viktor Leis, Thomas Neumann. "Exploiting Cloud Object Storage for High-Performance Analytics." PVLDB 16(11): 2769-2782, 2023. https://doi.org/10.14778/3611479.3611486. (Artifact: https://github.com/durner/AnyBlob, License: MPL-2.0). Verified: yes
- [P39] Franco Solleza, Andrew Crotty, Suman Karumuri, Nesime Tatbul, Stan Zdonik. "Mach: A Pluggable Metrics Storage Engine for the Age of Observability." CIDR 2022. https://www.vldb.org/cidrdb/2022/mach-a-pluggable-metrics-storage-engine-for-the-age-of-observability.html. (Artifact: none found). Verified: partial (abstract)
- [P40] Franco Solleza et al. "Mach: Firefighting Time-Critical Issues in Complex Systems Using High-Frequency Telemetry" (demo). PVLDB 17(12), 2024, pp. 4425-4428 (pages per Loom's bibliography). (Artifact: https://github.com/fsolleza/mach-vldb, License: none found). Verified: partial (listed on N. Tatbul's publications page and in [P1]'s references)
- [P41] Dong Xie, Badrish Chandramouli, Yinan Li, Donald Kossmann. "FishStore: Faster Ingestion with Subset Hashing." SIGMOD 2019, pp. 1711-1728. (No URL verified.) (Artifact: https://github.com/microsoft/FishStore, License: MIT per its LICENSE file). Verified: partial (secondhand only, from Loom's bibliography [P1])
- [P42] Chunhui Shen, Qianyu Ouyang, Feibo Li, et al. (Alibaba). "Lindorm TSDB: A Cloud-Native Time-Series Database for Large-Scale Monitoring Systems." PVLDB 16(12), 2023. https://doi.org/10.14778/3611540.3611559. (Artifact: none; proprietary). Verified: partial (abstract via secondary indexes; issue number not verified)
- [P43] Haiyu Huang, Cheng Chen, Kunyi Chen, Pengfei Chen, Guangba Yu, Zilong He, Yilun Wang, Huxing Zhang, Qi Zhou. "Mint: Cost-Efficient Tracing with All Requests Collection via Commonality and Variability Analysis." ASPLOS '25, 2025. https://doi.org/10.1145/3669940.3707287 (arXiv:2411.04605). (Artifact: none verified). Verified: partial (abstract excerpts)
- [P44] Zhuangbin Chen, Junsong Pu, Zibin Zheng. "Tracezip: Efficient Distributed Tracing via Trace Compression." arXiv:2502.06318, 2025. https://arxiv.org/abs/2502.06318. (Artifact: none verified). Verified: partial (arXiv abstract; peer-reviewed venue not verified)
- [P45] Abdelouahab Khelifati, Mourad Khayati, Anton Dignos, Djellel Difallah, Philippe Cudre-Mauroux. "TSM-Bench: Benchmarking Time Series Database Systems for Monitoring Applications." PVLDB 16, 2023, pp. 3363-3376. (No URL verified.) (Artifact: a fork exists at https://github.com/fsolleza/TSM-Bench; the upstream repository was not verified). Verified: partial (secondhand only, from Loom's bibliography [P1])
- [P46] Robert Schulze, Tom Schreiber, Ilya Yatsishin, Ryadh Dahimene, Alexey Milovidov. "ClickHouse: Lightning Fast Analytics for Everyone." PVLDB 17(12), 2024, pp. 3731-3744. (No URL verified.) (Artifact: ClickHouse; the license was not re-checked here). Verified: partial (secondhand only, from Loom's bibliography [P1])
- [P47] Lei Zhang, Zhiqiang Xie, Vaastav Anand, Ymir Vigfusson, Jonathan Mace. "The Benefit of Hindsight: Tracing Edge-Cases in Distributed Systems." USENIX NSDI '23, pp. 321-339. (No URL verified.) (Artifact: none verified). Verified: partial (secondhand only, from Loom's bibliography [P1])

## Part S - Production systems

<!-- from _refs-systems-a.md -->

Bibliography for `architecture-comparison.md`.

- Every URL below was fetched (HTTP 200 or GitHub API success) between 2026-11-13 and
  2026-11-14 unless noted.
- "Date" is the publication date when the source states one; "n.d." means the page carries
  no reliable date (living documentation - content reflects the version current at access
  time).
- GitHub `main`/`master` links point to moving branches; the facts quoted were read at access
  time.

### ClickHouse

- [S1] MergeTree table engine. ClickHouse Docs. n.d. https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree. Accessed 2026-11.
- [S2] A practical introduction to primary indexes in ClickHouse. ClickHouse Docs. n.d. https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes. Accessed 2026-11.
- [S3] Understanding ClickHouse data skipping indexes. ClickHouse Docs. n.d. https://clickhouse.com/docs/optimize/skipping-indexes. Accessed 2026-11.
- [S4] Full-text Search with Text Indexes. ClickHouse Docs. n.d. https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/textindexes. Accessed 2026-11.
- [S5] CODEC (column compression codecs). ClickHouse Docs. n.d. https://clickhouse.com/docs/reference/statements/create/table/codec. Accessed 2026-11.
- [S6] Asynchronous inserts (async_insert). ClickHouse Docs. n.d. https://clickhouse.com/docs/optimize/asynchronous-inserts. Accessed 2026-11.
- [S7] fsync_* MergeTree table settings (fsync_after_insert, fsync_part_directory). ClickHouse Docs (autogenerated from source). n.d. https://clickhouse.com/docs/reference/settings/merge-tree-settings/fsync. Accessed 2026-11.
- [S8] parts_to_* MergeTree table settings (parts_to_delay_insert, parts_to_throw_insert). ClickHouse Docs. n.d. https://clickhouse.com/docs/reference/settings/merge-tree-settings/parts-to. Accessed 2026-11.
- [S9] Resolving the "Too many parts" exception in ClickHouse. ClickHouse Knowledge Base. n.d. https://clickhouse.com/docs/resources/support-center/knowledge-base/troubleshooting/exception-too-many-parts. Accessed 2026-11.
- [S10] Data replication (ReplicatedMergeTree). ClickHouse Docs. n.d. https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication. Accessed 2026-11.
- [S11] SharedMergeTree table engine. ClickHouse Cloud Docs. n.d. https://clickhouse.com/docs/products/cloud/features/infrastructure/shared-merge-tree. Accessed 2026-11.
- [S12] Separation of storage and compute (self-managed S3 disks). ClickHouse Docs. n.d. https://clickhouse.com/docs/guides/oss/deployment-and-scaling/separation-storage-compute. Accessed 2026-11.
- [S13] Observability: schema design (incl. trace-id lookup materialized view, projections). ClickHouse Docs. n.d. https://clickhouse.com/docs/guides/use-cases/observability/build-your-own/schema-design. Accessed 2026-11.
- [S14] OpenTelemetry Collector Contrib - clickhouseexporter SQL templates (logs_table.sql, traces_table.sql, traces_id_ts_lookup_table.sql, traces_id_ts_lookup_mv.sql). open-telemetry/opentelemetry-collector-contrib (GitHub, main). n.d. https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/clickhouseexporter/internal/sqltemplates. Accessed 2026-11.
- [S15] A Quadrillion Rows across three Clouds: scaling LogHouse (S. Veletskiy). ClickHouse Blog. 2026-06-30. https://clickhouse.com/blog/a-quadrillion-rows-across-the-three-cloud-scaling-loghouse. Accessed 2026-11.
- [S16] Scaling our Observability platform beyond 100 Petabytes by embracing wide events and replacing OTel (R. Crispin, D. McDiarmid). ClickHouse Blog. 2025-06-19. https://clickhouse.com/blog/scaling-observability-beyond-100pb-wide-events-replacing-otel. Accessed 2026-11.
- [S17] Log analytics using ClickHouse (M. Singh, P. Chhetri; adapted Monitorama 2022 talk). Cloudflare Blog. 2022-09-02. https://blog.cloudflare.com/log-analytics-using-clickhouse/. Accessed 2026-11.
- [S18] Issue #115266: "GCS: the If-None-Match commit CAS is silently ignored ... concurrent Iceberg/Delta/s3 commits degrade to last-writer-wins". ClickHouse/ClickHouse (GitHub). 2026-08-18 (open at access). https://github.com/ClickHouse/ClickHouse/issues/115266. Accessed 2026-11.
- [S19] MergeTreeSettings.cpp (defaults: index_granularity=8192, index_granularity_bytes=10*1024*1024). ClickHouse/ClickHouse (GitHub, master). n.d. https://github.com/ClickHouse/ClickHouse/blob/master/src/Storages/MergeTree/MergeTreeSettings.cpp. Accessed 2026-11.

### Grafana Loki

- [S20] Loki architecture (storage, chunk/block format, write path, read path, multi-tenancy). Grafana Loki Docs. n.d. https://grafana.com/docs/loki/latest/get-started/architecture/. Accessed 2026-11.
- [S21] Single Store TSDB (tsdb). Grafana Loki Docs. n.d. https://grafana.com/docs/loki/latest/operations/storage/tsdb/. Accessed 2026-11.
- [S22] Write Ahead Log. Grafana Loki Docs. n.d. https://grafana.com/docs/loki/latest/operations/storage/wal/. Accessed 2026-11.
- [S23] Manage bloom filter building and querying (Experimental). Grafana Loki Docs. n.d. https://grafana.com/docs/loki/latest/operations/bloom-filters/. Accessed 2026-11.
- [S24] Cardinality. Grafana Loki Docs. n.d. https://grafana.com/docs/loki/latest/get-started/labels/cardinality/. Accessed 2026-11.
- [S25] Loki configuration reference (source of the published "Configure" page; chunk_encoding, chunk_target_size, dataobj.*, replication_factor defaults). grafana/loki (GitHub, main) docs/sources/shared/configuration.md. n.d. https://github.com/grafana/loki/blob/main/docs/sources/shared/configuration.md. Accessed 2026-11.
- [S26] DataObj Package Documentation (pkg/dataobj/README.md). grafana/loki (GitHub, main). n.d. https://github.com/grafana/loki/blob/main/pkg/dataobj/README.md. Accessed 2026-11.
- [S27] Inside Loki's new architecture for faster logging at petabyte scale (P. Taneli, T. Whitney, B. Clive, J. Nochlin; GrafanaCON talk page with transcript). Grafana Labs. 2026 (exact date unverified). https://grafana.com/events/grafanacon/agenda/loki-petabyte-scale-logging-architecture/. Accessed 2026-11.
- [S28] Loki v3.7 release notes. Grafana Loki Docs. 2026 (3.7.0 dated 2026-03-26 in changelog). https://grafana.com/docs/loki/latest/release-notes/v3-7/. Accessed 2026-11.
- [S29] LICENSING.md (AGPL-3.0-only default; Apache-2.0 subdirectories). grafana/loki (GitHub, main). n.d. https://github.com/grafana/loki/blob/main/LICENSING.md. Accessed 2026-11.
- [S30] Issue #23758: "WAL replay backpressure failures are reported as WAL corruption". grafana/loki (GitHub). 2026-08-05 (open at access). https://github.com/grafana/loki/issues/23758. Accessed 2026-11.
- [S31] Issue #21926: "PutObject fails with 400 InvalidArgument on non-AWS S3 (NetApp ONTAP, others) ... x-amz-content-sha256 PAYLOAD-TRAILER not supported". grafana/loki (GitHub). 2026-05-15 (open at access). https://github.com/grafana/loki/issues/21926. Accessed 2026-11.

### Prometheus TSDB

- [S32] Storage (local storage, on-disk layout, compaction, operational aspects). Prometheus Docs (v3.16). n.d. https://prometheus.io/docs/prometheus/latest/storage/. Accessed 2026-11.
- [S33] TSDB format documentation (index.md, chunks.md, head_chunks.md, wal.md). prometheus/prometheus (GitHub, main). n.d. https://github.com/prometheus/prometheus/tree/main/tsdb/docs/format. Accessed 2026-11.
- [S34] tsdb/wlog/wlog.go (segment size 128 MiB, page size 32 KiB, fsync only on segment rotation/close; Sync() "meant to be used only on tests"). prometheus/prometheus (GitHub, main). n.d. https://github.com/prometheus/prometheus/blob/main/tsdb/wlog/wlog.go. Accessed 2026-11.
- [S35] Prometheus TSDB (Part 1): The Head Block (G. Vernekar). ganeshvernekar.com. 2020-09-19. https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/. Accessed 2026-11.
- [S36] Prometheus CHANGELOG.md (3.8.0 native histograms stable; 3.9.0 feature flag no-op; 3.14-3.16 out-of-order data-loss fixes). prometheus/prometheus (GitHub, main). n.d. https://github.com/prometheus/prometheus/blob/main/CHANGELOG.md. Accessed 2026-11.
- [S37] Configuration - `out_of_order_time_window` (TSDB section). Prometheus Docs. n.d. https://prometheus.io/docs/prometheus/latest/configuration/configuration/. Accessed 2026-11.
- [S38] PR #19016 "Segregate stale and OOO blocks" (CHANGELOG 3.14.0: "Fix potential data loss on restart when out-of-order ingestion is enabled and blocks are compacted"). prometheus/prometheus (GitHub). 2026-06-24. https://github.com/prometheus/prometheus/pull/19016. Accessed 2026-11.
- [S39] PR #19737 "tsdb: keep series records that the WBL still needs during WAL checkpoints" (CHANGELOG 3.16.0: loss of OOO samples). prometheus/prometheus (GitHub). 2026-09-18. https://github.com/prometheus/prometheus/pull/19737. Accessed 2026-11.
- [S40] PR #19805 "tsdb: preserve mapped chunks across replayed series references". prometheus/prometheus (GitHub). 2026-09-22. https://github.com/prometheus/prometheus/pull/19805. Accessed 2026-11.

### VictoriaMetrics / VictoriaLogs / VictoriaTraces

- [S41] VictoriaMetrics single-node docs (Storage, IndexDB, Retention, Downsampling, Troubleshooting). VictoriaMetrics Docs. n.d. https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/. Accessed 2026-11.
- [S42] VictoriaMetrics cluster version (architecture, replication and data safety, multitenancy). VictoriaMetrics Docs. n.d. https://docs.victoriametrics.com/victoriametrics/cluster-victoriametrics/. Accessed 2026-11.
- [S43] How vmstorage's IndexDB Works. VictoriaMetrics Blog. n.d. (unverified). https://victoriametrics.com/blog/vmstorage-how-indexdb-works/. Accessed 2026-11.
- [S44] lib/encoding/encoding.go (MarshalType: ZSTDNearestDelta2, DeltaConst, Const, ZSTDNearestDelta, ...). VictoriaMetrics/VictoriaMetrics (GitHub, master). n.d. https://github.com/VictoriaMetrics/VictoriaMetrics/blob/master/lib/encoding/encoding.go. Accessed 2026-11.
- [S45] lib/mergeset (table.go, part.go, inmemory_part.go, merge.go). VictoriaMetrics/VictoriaMetrics (GitHub, master). n.d. https://github.com/VictoriaMetrics/VictoriaMetrics/tree/master/lib/mergeset. Accessed 2026-11.
- [S46] app/vmstorage/main.go (`-inmemoryDataFlushInterval` default 5s). VictoriaMetrics/VictoriaMetrics (GitHub, master). n.d. https://github.com/VictoriaMetrics/VictoriaMetrics/blob/master/app/vmstorage/main.go. Accessed 2026-11.
- [S47] VictoriaLogs docs (README: features, retention, storage). VictoriaMetrics Docs. n.d. https://docs.victoriametrics.com/victorialogs/. Accessed 2026-11.
- [S48] VictoriaLogs FAQ ("How does VictoriaLogs work?", comparisons). VictoriaMetrics Docs. n.d. https://docs.victoriametrics.com/victorialogs/faq/. Accessed 2026-11.
- [S49] How VictoriaLogs Stores Your Logs in a Columnar Layout (P. Le). VictoriaMetrics Blog. 2026-06-26. https://victoriametrics.com/blog/victorialogs-internals-columnar-storage-on-disk/. Accessed 2026-11.
- [S50] VictoriaTraces docs (README). VictoriaMetrics Docs. n.d. https://docs.victoriametrics.com/victoriatraces/. Accessed 2026-11.
- [S51] Developer's Note: Research on Distributed Tracing, Comparing With Tempo and ClickHouse (Zhu Jiekun). VictoriaMetrics Blog. 2025-06-09. https://victoriametrics.com/blog/dev-note-distributed-tracing-with-victorialogs/. Accessed 2026-11.
- [S52] VictoriaTraces trace-ID index source: lib/protoparser/opentelemetry/pb/internal_fields.go (trace_id_idx_stream, TraceIDIndexPartitionCount=1024) and app/vtselect/traces/query/query.go (findTraceIDTimeSplitTimeRange). VictoriaMetrics/VictoriaTraces (GitHub, master). n.d. https://github.com/VictoriaMetrics/VictoriaTraces/blob/master/app/vtselect/traces/query/query.go. Accessed 2026-11.
- [S53] Issue #11306: "VMStorage: Gracefully handle No space left on device errors without crash looping without manual intervention". VictoriaMetrics/VictoriaMetrics (GitHub). 2026-07-27 (open at access). https://github.com/VictoriaMetrics/VictoriaMetrics/issues/11306. Accessed 2026-11.

### Grafana Mimir and Tempo

- [S54] Grafana Mimir architecture (supported architectures, long-term storage). Grafana Mimir Docs. n.d. https://grafana.com/docs/mimir/latest/get-started/about-grafana-mimir-architecture/. Accessed 2026-11.
- [S55] About ingest storage architecture. Grafana Mimir Docs. n.d. https://grafana.com/docs/mimir/latest/get-started/about-grafana-mimir-architecture/about-ingest-storage-architecture/. Accessed 2026-11.
- [S56] About classic architecture. Grafana Mimir Docs. n.d. https://grafana.com/docs/mimir/latest/get-started/about-grafana-mimir-architecture/about-classic-architecture/. Accessed 2026-11.
- [S57] Compactor (split-and-merge, vertical/horizontal compaction, bucket index). Grafana Mimir Docs. n.d. https://grafana.com/docs/mimir/latest/references/architecture/components/compactor/. Accessed 2026-11.
- [S58] Store-gateway (index-header, lazy loading, blocks sharding). Grafana Mimir Docs. n.d. https://grafana.com/docs/mimir/latest/references/architecture/components/store-gateway/. Accessed 2026-11.
- [S59] Grafana Cloud security update: Grafana Cloud Metrics memory corruption issue resolved (J. McManus). Grafana Labs Blog. 2025-08-03. https://grafana.com/blog/grafana-cloud-metrics-memory-corruption-issue-resolved/. Accessed 2026-11.
- [S60] Tempo architecture. Grafana Tempo Docs. n.d. https://grafana.com/docs/tempo/latest/introduction/architecture/. Accessed 2026-11.
- [S61] Apache Parquet schema (vParquet5/vParquet4; compression and encoding; bloom filters). Grafana Tempo Docs (source: grafana/tempo docs/sources/tempo/operations/schema.md). n.d. https://grafana.com/docs/tempo/latest/operations/schema/. Accessed 2026-11.
- [S62] Block format (meta.json, data.parquet, bloom filters, index; vParquet5 default as of Tempo 3.1). grafana/tempo (GitHub, main) docs/sources/tempo/reference-tempo-architecture/block-format.md. 2026-08-25 (versionDate in front matter). https://github.com/grafana/tempo/blob/main/docs/sources/tempo/reference-tempo-architecture/block-format.md. Accessed 2026-11.
- [S63] Tempo configuration reference (bloom_filter_false_positive=0.01, bloom_filter_shard_size_bytes=100KiB, parquet_row_group_size_bytes=250MB, version=vParquet5). Grafana Tempo Docs. n.d. https://grafana.com/docs/tempo/latest/configuration/. Accessed 2026-11.
- [S64] Tempo v3.0.0 release notes. grafana/tempo (GitHub Releases). 2026-05-28. https://github.com/grafana/tempo/releases/tag/v3.0.0. Accessed 2026-11.
- [S65] Parquet design proposal (2022-04). grafana/tempo (GitHub). 2022-04. https://github.com/grafana/tempo/blob/main/docs/design-proposals/2022-04%20Parquet.md. Accessed 2026-11 (existence verified; content not re-read in this pass).
- [S66] Issue #7625: "vParquet5: duplicate attribute key mapped to a dedicated column silently drops all but the last value". grafana/tempo (GitHub). 2026-07-17 (closed). https://github.com/grafana/tempo/issues/7625. Accessed 2026-11.
- [S67] Issue #6045: "Distributor OOM potential if it can't write traffic to the next layer". grafana/tempo (GitHub). 2025-12-09 (closed). https://github.com/grafana/tempo/issues/6045. Accessed 2026-11.

### GreptimeDB

- [S68] Storage Engine (Mito; LSM; regions; SST layout). GreptimeDB Docs (contributor guide). n.d. https://docs.greptime.com/contributor-guide/datanode/storage-engine. Accessed 2026-11.
- [S69] Write-Ahead Logging (write/recovery cycle; sync_write). GreptimeDB Docs (contributor guide). n.d. https://docs.greptime.com/contributor-guide/datanode/wal. Accessed 2026-11.
- [S70] Data Persistence and Indexing (Parquet SST, Puffin index files, inverted index FST+bitmaps, OpenDAL). GreptimeDB Docs (contributor guide). n.d. https://docs.greptime.com/contributor-guide/datanode/data-persistence-indexing. Accessed 2026-11.
- [S71] Metric Engine (logical vs physical tables). GreptimeDB Docs (contributor guide). n.d. https://docs.greptime.com/contributor-guide/datanode/metric-engine. Accessed 2026-11.
- [S72] GreptimeDB WAL Overview (local raft-engine, remote Kafka, object store, noop). GreptimeDB Docs. n.d. https://docs.greptime.com/user-guide/deployments-administration/wal/overview. Accessed 2026-11.
- [S73] Local WAL configuration (sync_write=false, sync_period=5s). GreptimeDB Docs. n.d. https://docs.greptime.com/user-guide/deployments-administration/wal/local-wal. Accessed 2026-11.
- [S74] Object Store WAL (experimental, standalone only). GreptimeDB Docs - nightly only (404 on the released docs path at access time). n.d. https://docs.greptime.com/nightly/user-guide/deployments-administration/wal/object-store-wal. Accessed 2026-11.
- [S75] Data Index (inverted, skipping/bloom, full-text with bloom or tantivy backend). GreptimeDB Docs. n.d. https://docs.greptime.com/user-guide/manage-data/data-index. Accessed 2026-11.
- [S76] Architecture (Metasrv, Frontend, Datanode, Flownode; write and query paths). GreptimeDB Docs. n.d. https://docs.greptime.com/user-guide/concepts/architecture. Accessed 2026-11.
- [S77] Cargo.toml (datafusion, arrow/parquet 59.x, raft-engine, rskafka, fst). GreptimeTeam/greptimedb (GitHub, main). n.d. https://github.com/GreptimeTeam/greptimedb/blob/main/Cargo.toml. Accessed 2026-11.
- [S78] Issue #9128: "SWCS compaction silently loses rows on flat-format JSON2 tables due to misaligned Parquet statistics". GreptimeTeam/greptimedb (GitHub). 2026-09-11 (closed). https://github.com/GreptimeTeam/greptimedb/issues/9128. Accessed 2026-11.
- [S79] Issue #10075: "A timed-out catchup can make the candidate writable after migration rollback". GreptimeTeam/greptimedb (GitHub). 2026-10-31 (open at access). https://github.com/GreptimeTeam/greptimedb/issues/10075. Accessed 2026-11.

### OpenObserve

- [S80] OpenObserve Architecture and Deployment Modes (ingester flow, durability stance, querier fan-out). OpenObserve Docs. n.d. https://openobserve.ai/docs/architecture/. Accessed 2026-11.
- [S81] Performance (full-text vs bloom vs secondary index; partitioning). OpenObserve Docs. n.d. https://openobserve.ai/docs/enterprise-setup/performance/. Accessed 2026-11.
- [S82] src/config/src/config.rs (ZO_WAL_FSYNC_DISABLED default true; FileFormat Parquet|Vortex; DEFAULT_BLOOM_FILTER_FPP=0.01; default bloom fields trace_id, session_id; ZO_ENABLE_INVERTED_INDEX). openobserve/openobserve (GitHub, main). n.d. https://github.com/openobserve/openobserve/blob/main/src/config/src/config.rs. Accessed 2026-11.
- [S83] Cargo.toml (datafusion 55.1.0, parquet/arrow 59.3.0, tantivy 0.27, vortex fork). openobserve/openobserve (GitHub, main). n.d. https://github.com/openobserve/openobserve/blob/main/Cargo.toml. Accessed 2026-11.
- [S84] src/core/src/traces/time_index.rs (TraceTimeIndexRecord: trace_id, min_ts, max_ts, hourly). openobserve/openobserve (GitHub, main). n.d. https://github.com/openobserve/openobserve/blob/main/src/core/src/traces/time_index.rs. Accessed 2026-11.
- [S85] Issue #16613: "PromQL: a query that overlaps a move of samples from the WAL to storage can miss them or count them twice ...". openobserve/openobserve (GitHub). 2026-11-09 (closed). https://github.com/openobserve/openobserve/issues/16613. Accessed 2026-11.
- [S86] Issue #15678: "Streams whose org/type/stream key exceeds 256 characters lose data on PostgreSQL". openobserve/openobserve (GitHub). 2026-10-23 (closed). https://github.com/openobserve/openobserve/issues/15678. Accessed 2026-11.

### Jaeger

- [S87] Storage Backends (v2.23). Jaeger Docs. 2026-11-06 (last modified). https://www.jaegertracing.io/docs/latest/storage/. Accessed 2026-11.
- [S88] FAQ - "What is the recommended storage backend?" (v2.23). Jaeger Docs. n.d. https://www.jaegertracing.io/docs/2.23/faq/. Accessed 2026-11.

### Licensing and release metadata

- [S89] GitHub REST API repository metadata (`license.spdx_id`) for ClickHouse/ClickHouse, grafana/loki, prometheus/prometheus, VictoriaMetrics/VictoriaMetrics, VictoriaMetrics/VictoriaLogs, VictoriaMetrics/VictoriaTraces, grafana/mimir, grafana/tempo, GreptimeTeam/greptimedb, openobserve/openobserve, jaegertracing/jaeger. GitHub. Queried 2026-11-14. https://api.github.com/repos/{owner}/{repo}. Accessed 2026-11.
- [S90] LICENSING.md (AGPL-3.0-only default; vendor/ and operations/ under upstream licenses). grafana/mimir (GitHub, main). n.d. https://github.com/grafana/mimir/blob/main/LICENSING.md. Accessed 2026-11.
- [S91] GitHub REST API latest-release metadata (`/releases/latest`) for the repositories in [S89]. GitHub. Queried 2026-11-14. https://api.github.com/repos/{owner}/{repo}/releases/latest. Accessed 2026-11.
- [S92] LICENSING.md (AGPL-3.0-only default; operations/ and pkg/tempopb Apache-2.0). grafana/tempo (GitHub, main). n.d. https://github.com/grafana/tempo/blob/main/LICENSING.md. Accessed 2026-11.

## Part E - Storage-engine sources

<!-- from _refs-systems-b.md -->

Bibliography for `storage-engine-tradeoffs.md`.

- Every URL below was fetched (HTTP 200, or for ACM DOIs resolved via the Crossref API
  because `dl.acm.org` returns 403 to scripted clients) between 2026-11-13 and 2026-11-14.
- "Date" is the publication date stated by the source; "n.d." marks living documentation
  whose content reflects the version current at access time (e.g., DataFusion docs.rs =
  55.2.0, parquet crate = 60.1.0, Quickwit docs = 0.9.0, Lucene `main` = 10.4 codec).
- GitHub wiki/`main`/`master` links are moving targets; quoted facts were read at access
  time.
- `github.com/facebook/rocksdb/wiki/*` currently redirects to `github.com/meta/rocksdb/wiki/*`.

### Theory: LSM, access methods, column stores, execution

- [E1] O'Neil, Cheng, Gawlick, O'Neil. The Log-Structured Merge-Tree (LSM-Tree). Acta Informatica 33(4). 1996-06. https://doi.org/10.1007/s002360050048 (PDF: https://www.cs.umb.edu/~poneil/lsmtree.pdf). Accessed 2026-11.
- [E2] Athanassoulis, Kester, Maas, Stoica, Idreos, Ailamaki, Callaghan. Designing Access Methods: The RUM Conjecture. EDBT 2016. OpenProceedings. 2016. https://openproceedings.org/2016/conf/edbt/paper-12.pdf. Accessed 2026-11.
- [E3] Dayan, Idreos. Dostoevsky: Better Space-Time Trade-Offs for LSM-Tree Based Key-Value Stores via Adaptive Removal of Superfluous Merging. SIGMOD 2018. ACM. 2018-05. https://doi.org/10.1145/3183713.3196927 (author PDF: https://nivdayan.github.io/dostoevsky.pdf). Accessed 2026-11.
- [E4] Dayan, Athanassoulis, Idreos. Monkey: Optimal Navigable Key-Value Store. SIGMOD 2017. ACM. 2017-05. https://doi.org/10.1145/3035918.3064054 (author PDF: https://nivdayan.github.io/monkeykeyvaluestore.pdf). Accessed 2026-11.
- [E5] Dong, Callaghan, Galanis, Borthakur, Savor, Stumm. Optimizing Space Amplification in RocksDB. CIDR 2017. 2017. https://www.cidrdb.org/cidr2017/papers/p82-dong-cidr17.pdf. Accessed 2026-11.
- [E6] Dong, Kryczka, Jin, Stumm. RocksDB: Evolution of Development Priorities in a Key-value Store Serving Large-scale Applications. ACM Transactions on Storage. 2021-10. https://doi.org/10.1145/3483840. Accessed 2026-11 (metadata only via Crossref).
- [E7] Lu, Pillai, Arpaci-Dusseau, Arpaci-Dusseau. WiscKey: Separating Keys from Values in SSD-conscious Storage. USENIX FAST 2016. 2016. https://www.usenix.org/conference/fast16/technical-sessions/presentation/lu. Accessed 2026-11.
- [E8] Stonebraker et al. C-Store: A Column-oriented DBMS. VLDB 2005. 2005. https://www.vldb.org/archives/website/2005/program/paper/thu/p553-stonebraker.pdf. Accessed 2026-11.
- [E9] Abadi, Madden, Hachem. Column-stores vs. row-stores: how different are they really? SIGMOD 2008. ACM. 2008-06. https://doi.org/10.1145/1376616.1376712. Accessed 2026-11 (metadata via Crossref).
- [E10] Ailamaki, DeWitt, Hill, Skounakis. Weaving Relations for Cache Performance (PAX). VLDB 2001. 2001. https://www.vldb.org/conf/2001/P169.pdf. Accessed 2026-11.
- [E11] Boncz, Zukowski, Nes. MonetDB/X100: Hyper-Pipelining Query Execution. CIDR 2005. 2005. https://www.cidrdb.org/cidr2005/papers/P19.pdf. Accessed 2026-11.
- [E12] Kersten, Leis, Kemper, Neumann, Pavlo, Boncz. Everything You Always Wanted to Know About Compiled and Vectorized Queries But Were Afraid to Ask. PVLDB 11(13). 2018. https://www.vldb.org/pvldb/vol11/p2209-kersten.pdf. Accessed 2026-11.
- [E13] Idreos, Kersten, Manegold. Database Cracking. CIDR 2007. 2007. https://www.cidrdb.org/cidr2007/papers/cidr07p07.pdf. Accessed 2026-11.

### Filters, bitmaps, integer/float/string compression

- [E14] Bloom. Space/time trade-offs in hash coding with allowable errors. Communications of the ACM 13(7). 1970-07. https://doi.org/10.1145/362686.362692. Accessed 2026-11.
- [E15] Graf, Lemire. Xor Filters: Faster and Smaller Than Bloom and Cuckoo Filters. ACM Journal of Experimental Algorithmics. 2020-03. https://doi.org/10.1145/3376122 (arXiv: https://arxiv.org/abs/1912.08258). Accessed 2026-11.
- [E16] Graf, Lemire. Binary Fuse Filters: Fast and Smaller Than Xor Filters. ACM Journal of Experimental Algorithmics. 2022-03. https://doi.org/10.1145/3510449 (arXiv: https://arxiv.org/abs/2201.01174). Accessed 2026-11.
- [E17] Chambi, Lemire, Kaser, Godin. Better bitmap performance with Roaring bitmaps. Software: Practice and Experience. 2015-04 (online). https://doi.org/10.1002/spe.2325 (arXiv: https://arxiv.org/abs/1402.6407). Accessed 2026-11.
- [E18] Colantonio, Di Pietro. Concise: Compressed 'n' Composable Integer Set. Information Processing Letters. 2010-07. https://doi.org/10.1016/j.ipl.2010.05.018. Accessed 2026-11.
- [E19] Lemire, Boytsov. Decoding billions of integers per second through vectorization. Software: Practice and Experience. 2013-05 (online). https://doi.org/10.1002/spe.2203. Accessed 2026-11 (metadata via Crossref).
- [E20] Pelkonen, Franklin, Teller, Cavallaro, Huang, Meza, Veeraraghavan. Gorilla: A Fast, Scalable, In-Memory Time Series Database. PVLDB 8(12). 2015. http://www.vldb.org/pvldb/vol8/p1816-teller.pdf. Accessed 2026-11.
- [E21] Boncz, Neumann, Leis. FSST: Fast Random Access String Compression. PVLDB 13(11). 2020. https://www.vldb.org/pvldb/vol13/p2649-boncz.pdf. Accessed 2026-11.
- [E22] Afroozeh, Kuffo, Boncz. ALP: Adaptive Lossless floating-Point Compression. Proceedings of the ACM on Management of Data (SIGMOD). 2023-12. https://doi.org/10.1145/3626717. Accessed 2026-11 (metadata via Crossref).
- [E23] Procopiuc, Agarwal, Arge, Vitter. Bkd-Tree: A Dynamic Scalable kd-Tree. SSTD 2003, LNCS. Springer. 2003. https://doi.org/10.1007/978-3-540-45072-6_4. Accessed 2026-11 (metadata via Crossref).
- [E24] Collet, Kucherawy (eds.). RFC 8878: Zstandard Compression and the 'application/zstd' Media Type. IETF. 2021-02. https://www.rfc-editor.org/rfc/rfc8878. Accessed 2026-11.
- [E25] Zstandard README (benchmarks, small-data/dictionary section). facebook/zstd, GitHub. n.d. https://github.com/facebook/zstd/blob/dev/README.md. Accessed 2026-11.
- [E26] zstd(1) manual (levels 1-19, `--ultra` to 22, `--fast`, `--long`). facebook/zstd, GitHub. n.d. https://github.com/facebook/zstd/blob/dev/programs/zstd.1.md. Accessed 2026-11.
- [E27] LZ4 README. lz4/lz4, GitHub. n.d. https://github.com/lz4/lz4. Accessed 2026-11.
- [E28] Satran et al. RFC 3720: Internet Small Computer Systems Interface (iSCSI) - defines CRC32C (Castagnoli, generator 0x11EDC6F41). IETF. 2004-04. https://www.rfc-editor.org/rfc/rfc3720. Accessed 2026-11.

### Durability, file systems, WAL semantics

- [E29] fsync(2), fdatasync(2) - Linux manual page. man7.org. n.d. https://man7.org/linux/man-pages/man2/fsync.2.html. Accessed 2026-11.
- [E30] open(2) - Linux manual page (O_DIRECT, O_SYNC/O_DSYNC, STATX_DIOALIGN). man7.org. n.d. https://man7.org/linux/man-pages/man2/open.2.html. Accessed 2026-11.
- [E31] rename(2) - Linux manual page (atomic replace, RENAME_NOREPLACE/EXCHANGE). man7.org. n.d. https://man7.org/linux/man-pages/man2/rename.2.html. Accessed 2026-11.
- [E32] pwritev2(2) / readv(2) - Linux manual page (RWF_ATOMIC since Linux 6.11). man7.org. n.d. https://man7.org/linux/man-pages/man2/pwritev2.2.html. Accessed 2026-11.
- [E33] sync_file_range(2) - Linux manual page. man7.org. n.d. https://man7.org/linux/man-pages/man2/sync_file_range.2.html. Accessed 2026-11.
- [E34] Fsync Errors ("fsyncgate 2018"). PostgreSQL Wiki. n.d. https://wiki.postgresql.org/wiki/Fsync_Errors. Accessed 2026-11.
- [E35] Corbet. PostgreSQL's fsync() surprise. LWN.net. 2018-04-18. https://lwn.net/Articles/752063/. Accessed 2026-11.
- [E36] Rebello, Patel, Alagappan, Arpaci-Dusseau, Arpaci-Dusseau. Can Applications Recover from fsync Failures? USENIX ATC 2020. 2020-07. https://www.usenix.org/conference/atc20/presentation/rebello. Accessed 2026-11.
- [E37] Pillai, Chidambaram, Alagappan, Al-Kiswany, Arpaci-Dusseau, Arpaci-Dusseau. All File Systems Are Not Created Equal: On the Complexity of Crafting Crash-Consistent Applications. USENIX OSDI 2014. 2014-10. https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai. Accessed 2026-11.
- [E38] Corbet. ext4 and data loss. LWN.net. 2009-03-11. https://lwn.net/Articles/322823/. Accessed 2026-11.
- [E39] ext4 General Information (mount option auto_da_alloc). Linux kernel documentation. n.d. https://www.kernel.org/doc/html/latest/admin-guide/ext4.html. Accessed 2026-11.
- [E40] Reliability and the Write-Ahead Log: Reliability (sector tearing, full page writes, CRC-32C per WAL record). PostgreSQL Documentation (current). n.d. https://www.postgresql.org/docs/current/wal-reliability.html. Accessed 2026-11.
- [E41] Server Configuration: Write Ahead Log (wal_sync_method, full_page_writes, commit_delay/commit_siblings). PostgreSQL Documentation (current). n.d. https://www.postgresql.org/docs/current/runtime-config-wal.html. Accessed 2026-11.

### RocksDB

- [E42] Write Ahead Log File Format. RocksDB Wiki. Last edited 2020-10-19. https://github.com/facebook/rocksdb/wiki/Write-Ahead-Log-File-Format. Accessed 2026-11.
- [E43] WAL Recovery Modes. RocksDB Wiki. Last edited 2020-01-29. https://github.com/facebook/rocksdb/wiki/WAL-Recovery-Modes. Accessed 2026-11.
- [E44] Leveled Compaction. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/Leveled-Compaction. Accessed 2026-11.
- [E45] Universal Compaction. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/Universal-Compaction. Accessed 2026-11.
- [E46] FIFO compaction style. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/FIFO-compaction-style. Accessed 2026-11.
- [E47] Write Stalls. RocksDB Wiki. Last edited 2021-10-18. https://github.com/facebook/rocksdb/wiki/Write-Stalls. Accessed 2026-11.
- [E48] BlobDB. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/BlobDB. Accessed 2026-11.
- [E49] Pipelined Write. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/Pipelined-Write. Accessed 2026-11.

### Cassandra and ScyllaDB

- [E50] Storage Engine (commit log, memtables, SSTables, commitlog_sync). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/architecture/storage-engine.html. Accessed 2026-11.
- [E51] Time Window Compaction Strategy (TWCS). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/twcs.html. Accessed 2026-11.
- [E52] Unified Compaction Strategy (UCS). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/ucs.html. Accessed 2026-11.
- [E53] Tombstones (zombies, gc_grace_seconds). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/tombstones.html. Accessed 2026-11.
- [E54] cassandra.yaml file configuration (tombstone_warn_threshold, tombstone_failure_threshold). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html. Accessed 2026-11.
- [E55] Compaction Strategies (STCS, LCS, ICS, TWCS). ScyllaDB Open Source Docs. n.d. https://opensource.docs.scylladb.com/stable/architecture/compaction/compaction-strategies.html. Accessed 2026-11.
- [E56] Shared-nothing Design. Seastar. n.d. https://seastar.io/shared-nothing/. Accessed 2026-11.
- [E57] Workload Prioritization (service levels). ScyllaDB Docs (manual, branch 2026.3 at access). n.d. https://docs.scylladb.com/manual/stable/features/workload-prioritization.html. Accessed 2026-11.

### Lucene, Elasticsearch, Tantivy, Quickwit

- [E58] Lucene 10.4 codec package documentation (file extensions .tim/.tip/.doc/.dvd/.kdd/.kdi/.kdm; version history incl. 10.3 terms-index trie, 10.4 block size 256). apache/lucene `main`, GitHub. n.d. https://github.com/apache/lucene/blob/main/lucene/core/src/java/org/apache/lucene/codecs/lucene104/package-info.java. Accessed 2026-11.
- [E59] Translog (index.translog.durability, sync_interval). Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-translog.html. Accessed 2026-11.
- [E60] Near real-time search (refresh). Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/near-real-time.html. Accessed 2026-11.
- [E61] doc_values. Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/doc-values.html. Accessed 2026-11.
- [E62] Merge settings. Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-merge.html. Accessed 2026-11.
- [E63] Logs data streams (logsdb index mode). Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/logs-data-stream.html. Accessed 2026-11.
- [E64] Architecture. Quickwit Docs 0.9.0. n.d. https://quickwit.io/docs/overview/architecture. Accessed 2026-11.
- [E65] Indexing (splits, merge policy, checkpoints). Quickwit Docs 0.9.0. n.d. https://quickwit.io/docs/overview/concepts/indexing. Accessed 2026-11.
- [E66] Francois (Quickwit). Quickwit 101 - Architecture of a distributed search engine on object storage. Quickwit Blog. 2023-10-01. https://quickwit.io/blog/quickwit-101. Accessed 2026-11.
- [E67] Massot. Quickwit joins Datadog. Quickwit Blog. 2025-01-09. https://quickwit.io/blog/quickwit-joins-datadog. Accessed 2026-11.
- [E68] Masurel. S3 Express speculations. Quickwit Blog. 2023-12-06. https://quickwit.io/blog/s3-express-speculations. Accessed 2026-11.
- [E69] Tantivy ARCHITECTURE.md. quickwit-oss/tantivy `main`, GitHub. n.d. https://github.com/quickwit-oss/tantivy/blob/main/ARCHITECTURE.md. Accessed 2026-11.

### Parquet, Arrow, DataFusion

- [E70] File Format. Apache Parquet Documentation. Last modified 2026-11-07. https://parquet.apache.org/docs/file-format/. Accessed 2026-11.
- [E71] Configurations (row group 512 MB-1 GB, page 8 KB recommendations). Apache Parquet Documentation. n.d. https://parquet.apache.org/docs/file-format/configurations/. Accessed 2026-11.
- [E72] Parquet Page Index: Layout to Support Page Skipping (ColumnIndex/OffsetIndex). apache/parquet-format, GitHub. n.d. https://github.com/apache/parquet-format/blob/master/PageIndex.md. Accessed 2026-11.
- [E73] Parquet Bloom Filter (split block Bloom filter, XXH64). apache/parquet-format, GitHub. n.d. https://github.com/apache/parquet-format/blob/master/BloomFilter.md. Accessed 2026-11.
- [E74] Parquet encoding definitions (RLE/bit-packing hybrid, RLE_DICTIONARY, DELTA_BINARY_PACKED, DELTA_BYTE_ARRAY, BYTE_STREAM_SPLIT, ALP). apache/parquet-format, GitHub. n.d. https://github.com/apache/parquet-format/blob/master/Encodings.md. Accessed 2026-11.
- [E75] Variant Shredding. apache/parquet-format, GitHub. n.d. https://github.com/apache/parquet-format/blob/master/VariantShredding.md. Accessed 2026-11.
- [E76] Arrow Columnar Format. Apache Arrow Documentation. n.d. https://arrow.apache.org/docs/format/Columnar.html. Accessed 2026-11.
- [E77] Lamb, Shen, Heres, Chakraborty, Kabak, Hsieh, Sun. Apache Arrow DataFusion: A Fast, Embeddable, Modular Analytic Query Engine. SIGMOD Companion 2024. ACM. 2024-06. https://doi.org/10.1145/3626246.3653368. Accessed 2026-11 (metadata via Crossref).
- [E78] Trait TableProvider (datafusion 55.2.0). docs.rs. n.d. https://docs.rs/datafusion/latest/datafusion/catalog/trait.TableProvider.html. Accessed 2026-11.
- [E79] Enum TableProviderFilterPushDown (Exact / Inexact / Unsupported). docs.rs (datafusion 55.2.0). n.d. https://docs.rs/datafusion/latest/datafusion/logical_expr/enum.TableProviderFilterPushDown.html. Accessed 2026-11.
- [E80] Trait MemoryPool (memory management overview/design). docs.rs (datafusion 55.2.0). n.d. https://docs.rs/datafusion/latest/datafusion/execution/memory_pool/trait.MemoryPool.html. Accessed 2026-11.
- [E81] Module memory_pool (GreedyMemoryPool, FairSpillPool, TrackConsumersPool, MemoryConsumer, MemoryReservation). docs.rs (datafusion 55.2.0). n.d. https://docs.rs/datafusion/latest/datafusion/execution/memory_pool/index.html. Accessed 2026-11.
- [E82] Trait ExecutionPlan (execute -> SendableRecordBatchStream; cancellation section; filter-pushdown hooks). docs.rs (datafusion 55.2.0). n.d. https://docs.rs/datafusion/latest/datafusion/physical_plan/trait.ExecutionPlan.html. Accessed 2026-11.
- [E83] Van Eeckhoudt. Using Rust async for Query Execution and Cancelling Long-Running Queries. Apache DataFusion Blog. 2025-06-30. https://datafusion.apache.org/blog/2025/06/30/cancellation/. Accessed 2026-11.
- [E84] Hao. Parquet Pruning in DataFusion: Read Only What Matters. Apache DataFusion Blog. 2025-03-20. https://datafusion.apache.org/blog/2025/03/20/parquet-pruning. Accessed 2026-11.
- [E85] Hao. Efficient Filter Pushdown in Parquet. Apache DataFusion Blog. 2025-03-21. https://datafusion.apache.org/blog/2025/03/21/parquet-pushdown. Accessed 2026-11.
- [E86] Lamb. Using External Indexes, Metadata Stores, Catalogs and Caches to Accelerate Queries on Apache Parquet. Apache DataFusion Blog. 2025-08-15. https://datafusion.apache.org/blog/2025/08/15/external-parquet-indexes. Accessed 2026-11.
- [E87] Garcia Badaracco, Lamb. Dynamic Filters: Passing Information Between Operators During Execution for 25x Faster Queries. Apache DataFusion Blog. 2025-09-10. https://datafusion.apache.org/blog/2025/09/10/dynamic-filters. Accessed 2026-11.
- [E88] Struct RowFilter (parquet 60.1.0, arrow_reader). docs.rs. n.d. https://docs.rs/parquet/latest/parquet/arrow/arrow_reader/struct.RowFilter.html. Accessed 2026-11.

### Apache Pinot and Apache Druid

- [E89] Im, Gopalakrishna, Subramaniam, Shrivastava, Tumbde, et al. Pinot: Realtime OLAP for 530 Million Users. SIGMOD 2018. ACM. 2018-05. https://doi.org/10.1145/3183713.3190661. Accessed 2026-11 (metadata via Crossref).
- [E90] Star-Tree Index. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/star-tree-index (old path /basics/indexing/star-tree-index redirects). Accessed 2026-11.
- [E91] Inverted Index (bitmap and sorted). Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/inverted-index. Accessed 2026-11.
- [E92] Range Index. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/range-index. Accessed 2026-11.
- [E93] Text search support (Lucene-based text index). Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/text-search-support. Accessed 2026-11.
- [E94] JSON Index. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/json-index. Accessed 2026-11.
- [E95] Stream Ingestion with Upsert. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/ingestion/upsert-dedup/upsert. Accessed 2026-11.
- [E96] Yang, Tschetter, Leaute, Ray, Merlino, Ganguli. Druid: A Real-time Analytical Data Store. SIGMOD 2014. ACM. 2014-06. https://doi.org/10.1145/2588555.2595631. Accessed 2026-11 (metadata via Crossref).
- [E97] Segments. Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/design/segments. Accessed 2026-11.
- [E98] Data rollup. Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/ingestion/rollup. Accessed 2026-11.
- [E99] Deep storage. Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/design/deep-storage. Accessed 2026-11.
- [E100] Ingestion spec reference (indexSpec.bitmap roaring|concise; dimensionCompression). Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/ingestion/ingestion-spec. Accessed 2026-11.

### Object storage and object-storage-native systems

- [E101] Amazon S3 now delivers strong read-after-write consistency automatically for all applications. AWS What's New. 2020-12 (page metadata 2020-12-02 UTC). https://aws.amazon.com/about-aws/whats-new/2020/12/amazon-s3-now-delivers-strong-read-after-write-consistency-automatically-for-all-applications/. Accessed 2026-11.
- [E102] What is Amazon S3? - Amazon S3 data consistency model. Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel. Accessed 2026-11.
- [E103] Amazon S3 now supports conditional writes (If-None-Match). AWS What's New. 2024-08-20. https://aws.amazon.com/about-aws/whats-new/2024/08/amazon-s3-conditional-writes/. Accessed 2026-11.
- [E104] Amazon S3 adds new functionality for conditional writes (If-Match on ETag). AWS What's New. 2024-11-25. https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes/. Accessed 2026-11.
- [E105] Add preconditions to S3 operations with conditional requests / conditional writes (412, 409 semantics). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html. Accessed 2026-11.
- [E106] Best practices design patterns: optimizing Amazon S3 performance (3,500 PUT / 5,500 GET per prefix per second). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html. Accessed 2026-11.
- [E107] Performance design patterns for Amazon S3 (timeouts/retries; "tens of milliseconds" median for <512 KB requests). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html. Accessed 2026-11.
- [E108] Amazon S3 pricing (and AWS Price List API, AmazonS3 us-east-1 offer file, publicationDate 2026-11-09). AWS. n.d. https://aws.amazon.com/s3/pricing/ ; https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json. Accessed 2026-11.
- [E109] Amazon S3 Express One Zone (product page). AWS. n.d. https://aws.amazon.com/s3/storage-classes/express-one-zone/. Accessed 2026-11.
- [E110] S3 Express One Zone / directory buckets - high performance (99.95% availability design, single-AZ). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-bucket-high-performance.html. Accessed 2026-11.
- [E111] Appending data to objects in directory buckets (x-amz-write-offset-bytes; 10,000-part limit). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-buckets-objects-append.html. Accessed 2026-11.
- [E112] SlateDB README. slatedb/slatedb `main`, GitHub. n.d. https://github.com/slatedb/slatedb/blob/main/README.md. Accessed 2026-11.
- [E113] SlateDB Design: Overview. slatedb.io. n.d. https://slatedb.io/docs/design/overview/. Accessed 2026-11.
- [E114] SlateDB Design: Writes. slatedb.io. n.d. https://slatedb.io/docs/design/writes/. Accessed 2026-11.
- [E115] SlateDB RFC 0001: Manifest (writer epochs, fencing, CAS on S3). slatedb/slatedb `main`, GitHub. n.d. https://github.com/slatedb/slatedb/blob/main/rfcs/0001-manifest.md. Accessed 2026-11.
- [E116] The lakebase architecture (safekeepers, pageserver, object storage). Neon Docs. n.d. https://neon.tech/docs/introduction/architecture-overview. Accessed 2026-11.
- [E117] Artoul. Kafka Is Dead, Long Live Kafka. WarpStream Blog. 2023-07-25. https://www.warpstream.com/blog/kafka-is-dead-long-live-kafka. Accessed 2026-11.
- [E118] Architecture. turbopuffer Docs. n.d. https://turbopuffer.com/docs/architecture. Accessed 2026-11.
- [E119] Colm (author as displayed on page; AWS). Workload isolation using shuffle-sharding. Amazon Builders' Library (now AWS Builder Center). n.d. https://builder.aws.com/content/3F06NpJ8YeoIGP8VHTw4n81pFn8/workload-isolation-using-shuffle-sharding (redirect from https://aws.amazon.com/builders-library/workload-isolation-using-shuffle-sharding/). Accessed 2026-11.
- [E120] object_store crate documentation. docs.rs. n.d. https://docs.rs/object_store/latest/object_store/. Accessed 2026-11.

### Metrics storage and OpenTelemetry correlation

- [E121] Storage (local TSDB: 2-hour blocks, WAL 128 MB segments). Prometheus Documentation (latest). n.d. https://prometheus.io/docs/prometheus/latest/storage/. Accessed 2026-11.
- [E122] Chunks Disk Format (XOR chunk: delta-of-delta timestamps, XOR values, CRC32 Castagnoli checksum). prometheus/prometheus `main`, GitHub. n.d. https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/chunks.md. Accessed 2026-11.
- [E123] InfluxDB README (InfluxDB 3: Rust, Apache Arrow, DataFusion, Parquet on object storage). influxdata/influxdb `main`, GitHub. n.d. https://github.com/influxdata/influxdb/blob/main/README.md. Accessed 2026-11.
- [E124] Logs Data Model (TraceId, SpanId, TraceFlags fields). OpenTelemetry Specification 1.62.0. n.d. https://opentelemetry.io/docs/specs/otel/logs/data-model/. Accessed 2026-11.
- [E125] Metrics Data Model (exemplars with trace_id/span_id; delta vs cumulative temporality). OpenTelemetry Specification. n.d. https://opentelemetry.io/docs/specs/otel/metrics/data-model/. Accessed 2026-11.
- [E126] Trace Context (W3C Recommendation; 16-byte trace-id, 8-byte parent-id). W3C. n.d. https://www.w3.org/TR/trace-context/. Accessed 2026-11.
- [E127] roaring-rs (Rust Roaring bitmap implementation). RoaringBitmap/roaring-rs, GitHub. n.d. https://github.com/RoaringBitmap/roaring-rs. Accessed 2026-11 (existence only).

## Part C - Competitive, licensing and OTLP

<!-- from _refs-competitive.md -->

Companion to [`competitive-analysis.md`](./competitive-analysis.md). Format:
`[C<n>] Title/Source. Publisher. Date. URL. Accessed 2026-11.`

- "n.d." = no publication date shown on the page (living docs, repositories).
- Where a date is a release/commit date, it was read from the GitHub API on 2026-11-14 (UTC).
- Fetch notes are given where a source could not be retrieved directly.

### OpenTelemetry / OTLP / OTAP

- [C1] OTLP Specification 1.11.1. OpenTelemetry. n.d. (spec version 1.11.1). https://opentelemetry.io/docs/specs/otlp/. Accessed 2026-11.
- [C2] opentelemetry-proto release v1.11.1. open-telemetry/opentelemetry-proto (GitHub). 2026-09-29. https://github.com/open-telemetry/opentelemetry-proto/releases/tag/v1.11.1. Accessed 2026-11.
- [C3] google/rpc/error_details.proto (RetryInfo, BadRequest). googleapis/googleapis (GitHub). n.d. https://github.com/googleapis/googleapis/blob/master/google/rpc/error_details.proto. Accessed 2026-11.
- [C4] OpenTelemetry Protocol with Apache Arrow - README. open-telemetry/otel-arrow (GitHub). n.d. https://github.com/open-telemetry/otel-arrow. Accessed 2026-11.
- [C5] OpenTelemetry Arrow Protocol (OTAP) Formal Specification ("Status: Draft"). open-telemetry/otel-arrow (GitHub). n.d. https://github.com/open-telemetry/otel-arrow/blob/main/docs/otap-spec.md. Accessed 2026-11.
- [C6] Apache Arrow OTLP Receiver (otelarrowreceiver) README - stability table. open-telemetry/opentelemetry-collector-contrib (GitHub). n.d. https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/main/receiver/otelarrowreceiver/README.md. Accessed 2026-11.
- [C7] otap-dataflow release rust/otap-dataflow/v0.65.0. open-telemetry/otel-arrow (GitHub). 2026-11-09. https://github.com/open-telemetry/otel-arrow/releases/tag/rust/otap-dataflow/v0.65.0. Accessed 2026-11.
- [C8] prost `encoding.rs` (string::merge UTF-8 validation). tokio-rs/prost (GitHub). n.d. https://github.com/tokio-rs/prost/blob/master/prost/src/encoding.rs. Accessed 2026-11.
- [C9] tonic `codec/mod.rs` (DEFAULT_MAX_RECV_MESSAGE_SIZE = 4 MiB). grpc/grpc-rust (GitHub; formerly hyperium/tonic). n.d. https://github.com/grpc/grpc-rust/blob/master/tonic/src/codec/mod.rs. Accessed 2026-11.

### ClickHouse / ClickStack / HyperDX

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
- [C24] chDB - in-process OLAP SQL engine powered by ClickHouse (license Apache-2.0). chdb-io/chdb (GitHub). n.d. https://github.com/chdb-io/chdb. Accessed 2026-11.
- [C25] clickhouseexporter `traces_json_table.sql` and README stability table. open-telemetry/opentelemetry-collector-contrib (GitHub). n.d. https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/exporter/clickhouseexporter. Accessed 2026-11.

### Grafana Loki / Tempo / Mimir, Prometheus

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

### VictoriaMetrics / VictoriaLogs / VictoriaTraces

- [C41] VictoriaMetrics single-node documentation. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/. Accessed 2026-11.
- [C42] VictoriaMetrics repository and LICENSE history (Apache-2.0; "open-sourcing single-node version" 2019-05-22). VictoriaMetrics (GitHub). n.d. https://github.com/VictoriaMetrics/VictoriaMetrics. Accessed 2026-11.
- [C43] VictoriaLogs documentation. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victorialogs/. Accessed 2026-11.
- [C44] VictoriaLogs: Key Concepts. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victorialogs/keyconcepts/. Accessed 2026-11.
- [C45] VictoriaTraces documentation. VictoriaMetrics. n.d. https://docs.victoriametrics.com/victoriatraces/. Accessed 2026-11.
- [C46] VictoriaTraces CHANGELOG: Year 2025. VictoriaMetrics. 2025 (latest entry 2025-11-19). https://docs.victoriametrics.com/victoriatraces/changelog/changelog_2025/. Accessed 2026-11.
- [C47] VictoriaLogs vs Loki, Elasticsearch, OpenSearch, SigNoz and ClickStack on structured log ingestion. VictoriaMetrics Blog (C. Le). 2026-10-29. https://victoriametrics.com/blog/structured-log-ingestion-benchmark/. Accessed 2026-11.
- [C48] VictoriaMetrics Enterprise. VictoriaMetrics. n.d. https://victoriametrics.com/products/enterprise/. Accessed 2026-11.

### GreptimeDB, OpenObserve, Parseable, Quickwit, SigNoz, Uptrace

- [C49] GreptimeDB v1.0 GA Is Here. Greptime Blog (J. Feng). 2026-04-14. https://greptime.com/blogs/2026-04-14-greptimedb-v1-ga-release. Accessed 2026-11.
- [C50] GreptimeDB v1.0.0 release notes. GreptimeDB Documentation. 2026-04-08. https://docs.greptime.com/release-notes/release-1-0-0/. Accessed 2026-11.
- [C51] Storage Engine (Mito). GreptimeDB Documentation (contributor guide). n.d. https://docs.greptime.com/contributor-guide/datanode/storage-engine/. Accessed 2026-11.
- [C52] GreptimeDB Table Engines. GreptimeDB Documentation. n.d. https://docs.greptime.com/reference/about-greptimedb-engines/. Accessed 2026-11.
- [C53] GreptimeDB Takes on the Billion-JSON-Document Challenge. Greptime Blog (N. Sun). 2025-03-18. https://greptime.com/blogs/2025-03-18-jsonbench-greptimedb-performance. Accessed 2026-11.
- [C54] GreptimeDB repository (license Apache-2.0; `Cargo.toml`). GreptimeTeam (GitHub). n.d. https://github.com/GreptimeTeam/greptimedb. Accessed 2026-11.
- [C55] OpenObserve repository (license AGPL-3.0; README; `Cargo.toml`). openobserve (GitHub). n.d. https://github.com/openobserve/openobserve. Accessed 2026-11.
- [C56] OpenObserve commit "change license" (Apache-2.0 -> AGPL-3.0). openobserve (GitHub). 2023-11-26. https://github.com/openobserve/openobserve/commit/9913bdeb1e. Accessed 2026-11.
- [C57] OpenObserve vs Elasticsearch: Performance Benchmarking at 1.1 TB Scale. OpenObserve Blog (S. Kumari). 2026-06-03. https://openobserve.ai/blog/elasticsearch-openobserve-benchmarking/. Accessed 2026-11.
- [C58] o2-vs-elasticsearch-benchmark repository. openobserve (GitHub). 2026. https://github.com/openobserve/o2-vs-elasticsearch-benchmark. Accessed 2026-11.
- [C59] Parseable repository (license AGPL-3.0; README; `Cargo.toml`). parseablehq (GitHub). n.d. https://github.com/parseablehq/parseable. Accessed 2026-11.
- [C60] Parseable commit "Update license and fix Dockerfile (#105)" (Apache-2.0 -> AGPL-3.0). parseablehq (GitHub). 2022-05-10. https://github.com/parseablehq/parseable/commit/0821793f54. Accessed 2026-11.
- [C61] Parseable Pricing. Parseable. n.d. https://www.parseable.com/pricing. Accessed 2026-11.
- [C62] Datadog acquires Quickwit. Datadog Blog. 2025-01-09. https://www.datadoghq.com/blog/datadog-acquires-quickwit/. Accessed 2026-11.
- [C63] Quickwit commit "Relicense to Apache 2.0 (#5645)". quickwit-oss/quickwit (GitHub). 2025-01-23. https://github.com/quickwit-oss/quickwit/commit/3bb2781604a50bab891c57812eedd42a0a32e712. Accessed 2026-11.
- [C64] Quickwit Architecture (v0.9.0 docs). Quickwit. n.d. https://quickwit.io/docs/overview/architecture. Accessed 2026-11.
- [C65] Quickwit release v0.9.0. quickwit-oss/quickwit (GitHub). 2026-07-25. https://github.com/quickwit-oss/quickwit/releases/tag/v0.9.0. Accessed 2026-11.
- [C66] Datadog Acquires Quickwit (secondary commentary on AGPL->Apache change). Chinstrap Community (H. Meeker). 2025-02-11. https://chinstrap.community/datadog-acquires-quickwit/. Accessed 2026-11.
- [C67] SigNoz LICENSE (MIT Expat outside `ee/` and `cmd/enterprise/`). SigNoz (GitHub). n.d. https://github.com/SigNoz/signoz/blob/main/LICENSE. Accessed 2026-11.
- [C68] SigNoz Enterprise license (`ee/LICENSE`). SigNoz (GitHub). n.d. https://github.com/SigNoz/signoz/blob/main/ee/LICENSE. Accessed 2026-11.
- [C69] SigNoz architecture. SigNoz Docs. n.d. https://signoz.io/docs/architecture/. Accessed 2026-11.
- [C70] Uptrace repository and README (ClickHouse + PostgreSQL). uptrace (GitHub). n.d. https://github.com/uptrace/uptrace. Accessed 2026-11.
- [C71] Uptrace commit "chore: re-license under agpl" (BSL 1.1 -> AGPL-3.0). uptrace (GitHub). 2023-10-13. https://github.com/uptrace/uptrace/commit/896e2011ea. Accessed 2026-11.

### Elasticsearch / OpenSearch

- [C72] FAQ on Software Licensing. Elastic. n.d. https://www.elastic.co/pricing/faq/licensing. Accessed 2026-11.
- [C73] Elasticsearch LICENSE.txt (AGPL-3.0-only / SSPL-1.0 / ELv2 triple license; x-pack ELv2 only). elastic/elasticsearch (GitHub). n.d. https://github.com/elastic/elasticsearch/blob/main/LICENSE.txt. Accessed 2026-11.
- [C74] Elastic License 2.0 (text). Elastic. n.d. https://www.elastic.co/licensing/elastic-license. Accessed 2026-11.
- [C75] Elastic Announces Elasticsearch Logsdb Index Mode to Reduce Log Data Storage Footprint by Up to 65%. Elastic Investor Relations / Business Wire. 2024-12-13. https://ir.elastic.co/News--Events/news/news-details/2024/Elastic-Announces-Elasticsearch-Logsdb-Index-Mode-to-Reduce-Log-Data-Storage-Footprint-by-Up-to-65/default.aspx. Accessed 2026-11.
- [C76] Elasticsearch is open source again. Elastic Blog. n.d. (2024; exact date not verified). https://www.elastic.co/blog/elasticsearch-is-open-source-again. Accessed 2026-11.
- [C77] Linux Foundation Announces OpenSearch Software Foundation. The Linux Foundation. 2024-09-16. https://www.linuxfoundation.org/press/linux-foundation-announces-opensearch-software-foundation-to-foster-open-collaboration-in-search-and-analytics. Accessed 2026-11.
- [C78] OpenSearch repository (license Apache-2.0). opensearch-project (GitHub). n.d. https://github.com/opensearch-project/OpenSearch. Accessed 2026-11.
- [C79] Benchmarking OpenSearch and Elasticsearch. Trail of Bits Blog (E. Downing). 2025-03-06. https://blog.trailofbits.com/2025/03/06/benchmarking-opensearch-and-elasticsearch/. Accessed 2026-11.

### Pinot / StarTree, Druid / Imply, InfluxDB 3

- [C80] Architecture. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/basics/architecture. Accessed 2026-11.
- [C81] Tiered storage for Apache Pinot in StarTree Cloud - Architecture. StarTree Docs. n.d. (page metadata 2026-01-27). https://docs.startree.ai/corecapabilities/manage-data/set-up-tiered-storage/architecture. Accessed 2026-11.
- [C82] StarTree Cloud Architecture. StarTree Docs. n.d. https://docs.startree.ai/getstarted/deployment/components_deployed. Accessed 2026-11.
- [C83] Architecture. Apache Druid documentation. n.d. https://druid.apache.org/docs/latest/design/architecture/. Accessed 2026-11.
- [C84] Imply Launches Imply Lumi: The Industry's First Observability Warehouse. Business Wire. 2025-09-08. https://www.businesswire.com/news/home/20250908960771/en/Imply-Launches-Imply-Lumi-The-Industrys-First-Observability-Warehouse. Accessed 2026-11.
- [C85] InfluxDB 3 Open Source Now in Public Alpha Under MIT/Apache 2 License. InfluxData Blog (P. Dix). n.d. (page shows "updated 2025-11-20"; original publication date not verified). https://www.influxdata.com/blog/influxdb3-open-source-public-alpha/. Accessed 2026-11.
- [C86] InfluxData Announces General Availability of InfluxDB 3 Core and InfluxDB 3 Enterprise. InfluxData. 2025-04-15. https://www.influxdata.com/blog/influxdata-announces-influxdb-3-OSS-GA/. Accessed 2026-11.
- [C87] InfluxDB 3 Core & Enterprise GA: The Next Generation Time Series Platform (FDAP architecture). InfluxData Blog (P. Dix). Page shows "updated 2026-09-30". https://www.influxdata.com/blog/influxdb-3-oss-ga/. Accessed 2026-11.
- [C88] InfluxDB repository (LICENSE-APACHE, LICENSE-MIT; `Cargo.toml`). influxdata (GitHub). n.d. https://github.com/influxdata/influxdb. Accessed 2026-11.

### Axiom, Honeycomb, Loom

- [C89] Architecture. Axiom Docs. n.d. https://axiom.co/docs/platform-overview/architecture. Accessed 2026-11.
- [C90] Virtualizing Our Storage Engine. Honeycomb Blog (H. Edmands). 2024-05-28. https://www.honeycomb.io/blog/virtualizing-storage-engine. Accessed 2026-11.
- [C91] How Honeycomb Used Serverless to Speed up Their Servers: Jessica Kerr at QCon San Francisco 2022. InfoQ. 2022-10. https://www.infoq.com/news/2022/10/honeycomb-serverless/. Accessed 2026-11.
- [C92] Honeycomb Pricing. Honeycomb. n.d. https://www.honeycomb.io/pricing. Accessed 2026-11.
- [C93] F. Solleza, S. Li, W. Sun, R. Tang, M. Schwarzkopf, A. Crotty, D. Cohen, N. Tatbul, S. Zdonik. "Loom: Efficient Capture and Querying of High-Frequency Telemetry." SOSP '25, ACM. 2025-10. https://etos.cs.brown.edu/publications/papers/loom:sosp25.pdf (DOI https://doi.org/10.1145/3731569.3764853). Accessed 2026-11. Fetch note: direct PDF fetch timed out and DOI returned HTTP 403 to our client; abstract/author list verified via search-engine index of the PDF.
- [C94] Loom prototype repository (no LICENSE file; GitHub API license = null). fsolleza/loom (GitHub). Last push 2025-10-08. https://github.com/fsolleza/loom. Accessed 2026-11.
- [C95] Loom artifact evaluation repository ("Mach" = former name). fsolleza/mach-sosp-2025-artifact-evaluation (GitHub). Last push 2025-09-06. https://github.com/fsolleza/mach-sosp-2025-artifact-evaluation. Accessed 2026-11.

### Benchmarks

- [C96] ClickBench: a Benchmark For Analytical Databases (README; results site https://benchmark.clickhouse.com/). ClickHouse (GitHub). n.d. https://github.com/ClickHouse/ClickBench. Accessed 2026-11.
- [C97] ClickBench LICENSE (CC BY-NC-SA 4.0). ClickHouse (GitHub). n.d. https://github.com/ClickHouse/ClickBench/blob/main/LICENSE. Accessed 2026-11.
- [C98] JSONBench: a Benchmark For Data Analytics On JSON (README: "now a part of ClickBench ... no longer maintained"; results at https://benchmark.clickhouse.com/json/). ClickHouse (GitHub). n.d. https://github.com/ClickHouse/JSONBench. Accessed 2026-11.
- [C99] Time Series Benchmark Suite (TSBS). timescale (GitHub). n.d. https://github.com/timescale/tsbs. Accessed 2026-11.
- [C100] prometheus-benchmark. VictoriaMetrics (GitHub). n.d. https://github.com/VictoriaMetrics/prometheus-benchmark. Accessed 2026-11.

### Licensing (own-code options)

- [C101] Business Source License 1.1. MariaDB. n.d. https://mariadb.com/bsl11/. Accessed 2026-11.
- [C102] FSL - Functional Source License. Sentry / fsl.software. n.d. https://fsl.software/. Accessed 2026-11.
- [C103] Introducing the Functional Source License: Freedom without Free-riding. Sentry Blog. n.d. (original date not verified). https://blog.sentry.io/introducing-the-functional-source-license-freedom-without-free-riding/. Accessed 2026-11.
- [C104] March 2019 License-Review Summary (SSPL withdrawn from review). Open Source Initiative. 2019-04-01. https://opensource.org/blog/licensereview032019. Accessed 2026-11.
- [C105] Server Side Public License (text). MongoDB. n.d. https://www.mongodb.com/legal/licensing/server-side-public-license. Accessed 2026-11.
- [C106] Redis is now available under the AGPLv3 open source license. Redis Blog (R. Trollope). 2025-05-01. https://redis.io/blog/agplv3/. Accessed 2026-11.
- [C107] GNU Affero General Public License version 3. Open Source Initiative. n.d. https://opensource.org/license/agpl-v3. Accessed 2026-11.

### Rust dependency licensing

- [C108] crates.io API crate metadata (license field of max stable version) for: tokio, tonic, tonic-prost, prost, prost-build, opentelemetry-proto, arrow, parquet, datafusion, object_store, zstd, zstd-safe, zstd-sys, lz4_flex, crc32c, crc32fast, roaring, xorf, serde, toml, tracing, axum, hyper, rustls, aws-lc-rs, aws-lc-sys, ring, clap, proptest, criterion, tempfile, bytes, parking_lot, memmap2, thiserror, anyhow, flate2, miniz_oxide. crates.io. Queried 2026-11-14. https://crates.io/api/v1/crates/<name> (human pages: https://crates.io/crates/<name>). Accessed 2026-11.
- [C109] ring LICENSE (current). briansmith/ring (GitHub). n.d. https://github.com/briansmith/ring/blob/main/LICENSE. Accessed 2026-11.
- [C110] ring LICENSE as of commit 6f41595 (pre-2025; OpenSSL + SSLeay + ISC + MIT). briansmith/ring (GitHub). n.d. https://github.com/briansmith/ring/blob/6f4159567deb1a3d7b15108556360f97a2b57124/LICENSE. Accessed 2026-11.
- [C111] RUSTSEC-2025-0007: ring is unmaintained (withdrawn). RustSec Advisory Database. 2025-02-21 (modified 2025-03-06). https://rustsec.org/advisories/RUSTSEC-2025-0007. Accessed 2026-11.
- [C112] Zstandard README ("dual-licensed under BSD OR GPLv2") and LICENSE/COPYING. facebook/zstd (GitHub). n.d. https://github.com/facebook/zstd. Accessed 2026-11.
- [C113] zstd-sys `Cargo.toml` (license = "BSD-3-Clause AND BSD-2-Clause"; bundles zstd/LICENSE and zstd/COPYING). gyscos/zstd-rs (GitHub). n.d. https://github.com/gyscos/zstd-rs/blob/main/zstd-safe/zstd-sys/Cargo.toml. Accessed 2026-11.
- [C114] aws-lc-rs repository. aws (GitHub). n.d. https://github.com/aws/aws-lc-rs. Accessed 2026-11.
- [C115] arrow-rs repository (Apache-2.0; NOTICE.txt). apache (GitHub). n.d. https://github.com/apache/arrow-rs. Accessed 2026-11.
- [C116] DataFusion repository (Apache-2.0; NOTICE.txt). apache (GitHub). n.d. https://github.com/apache/datafusion. Accessed 2026-11.

### Repository metadata snapshot

- [C117] GitHub REST API repository/release metadata (license SPDX, latest releases, LICENSE-file commit histories) for all repositories named in competitive-analysis.md Section 0. GitHub. Queried 2026-11-14 (UTC). https://docs.github.com/en/rest/repos/repos. Accessed 2026-11.

### Addenda

- [C118] Live log and prosper: Elasticsearch newly specialized logsdb index mode. Elasticsearch Labs (M. Settle, G. Kobar, A. Siddiqi). 2024-12-11. https://www.elastic.co/search-labs/blog/elasticsearch-logsdb-index-mode. Accessed 2026-11.
