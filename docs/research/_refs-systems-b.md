# References — Storage-engine tradeoffs (Systems B, Phase 0)

Bibliography for `storage-engine-tradeoffs.md`. Every URL below was fetched (HTTP 200, or for ACM DOIs resolved via the Crossref API because `dl.acm.org` returns 403 to scripted clients) between 2026-11-13 and 2026-11-14. "Date" is the publication date stated by the source; "n.d." marks living documentation whose content reflects the version current at access time (e.g., DataFusion docs.rs = 55.2.0, parquet crate = 60.1.0, Quickwit docs = 0.9.0, Lucene `main` = 10.4 codec). GitHub wiki/`main`/`master` links are moving targets; quoted facts were read at access time. `github.com/facebook/rocksdb/wiki/*` currently redirects to `github.com/meta/rocksdb/wiki/*`.

## Theory: LSM, access methods, column stores, execution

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

## Filters, bitmaps, integer/float/string compression

- [E14] Bloom. Space/time trade-offs in hash coding with allowable errors. Communications of the ACM 13(7). 1970-07. https://doi.org/10.1145/362686.362692. Accessed 2026-11.
- [E15] Graf, Lemire. Xor Filters: Faster and Smaller Than Bloom and Cuckoo Filters. ACM Journal of Experimental Algorithmics. 2020-03. https://doi.org/10.1145/3376122 (arXiv: https://arxiv.org/abs/1912.08258). Accessed 2026-11.
- [E16] Graf, Lemire. Binary Fuse Filters: Fast and Smaller Than Xor Filters. ACM Journal of Experimental Algorithmics. 2022-03. https://doi.org/10.1145/3510449 (arXiv: https://arxiv.org/abs/2201.01174). Accessed 2026-11.
- [E17] Chambi, Lemire, Kaser, Godin. Better bitmap performance with Roaring bitmaps. Software: Practice and Experience. 2015-04 (online). https://doi.org/10.1002/spe.2325 (arXiv: https://arxiv.org/abs/1402.6407). Accessed 2026-11.
- [E18] Colantonio, Di Pietro. Concise: Compressed 'n' Composable Integer Set. Information Processing Letters. 2010-07. https://doi.org/10.1016/j.ipl.2010.05.018. Accessed 2026-11.
- [E19] Lemire, Boytsov. Decoding billions of integers per second through vectorization. Software: Practice and Experience. 2013-05 (online). https://doi.org/10.1002/spe.2203. Accessed 2026-11 (metadata via Crossref).
- [E20] Pelkonen, Franklin, Teller, Cavallaro, Huang, Meza, Veeraraghavan. Gorilla: A Fast, Scalable, In-Memory Time Series Database. PVLDB 8(12). 2015. http://www.vldb.org/pvldb/vol8/p1816-teller.pdf. Accessed 2026-11.
- [E21] Boncz, Neumann, Leis. FSST: Fast Random Access String Compression. PVLDB 13(11). 2020. https://www.vldb.org/pvldb/vol13/p2649-boncz.pdf. Accessed 2026-11.
- [E22] Afroozeh, Kuffó, Boncz. ALP: Adaptive Lossless floating-Point Compression. Proceedings of the ACM on Management of Data (SIGMOD). 2023-12. https://doi.org/10.1145/3626717. Accessed 2026-11 (metadata via Crossref).
- [E23] Procopiuc, Agarwal, Arge, Vitter. Bkd-Tree: A Dynamic Scalable kd-Tree. SSTD 2003, LNCS. Springer. 2003. https://doi.org/10.1007/978-3-540-45072-6_4. Accessed 2026-11 (metadata via Crossref).
- [E24] Collet, Kucherawy (eds.). RFC 8878: Zstandard Compression and the 'application/zstd' Media Type. IETF. 2021-02. https://www.rfc-editor.org/rfc/rfc8878. Accessed 2026-11.
- [E25] Zstandard README (benchmarks, small-data/dictionary section). facebook/zstd, GitHub. n.d. https://github.com/facebook/zstd/blob/dev/README.md. Accessed 2026-11.
- [E26] zstd(1) manual (levels 1–19, `--ultra` to 22, `--fast`, `--long`). facebook/zstd, GitHub. n.d. https://github.com/facebook/zstd/blob/dev/programs/zstd.1.md. Accessed 2026-11.
- [E27] LZ4 README. lz4/lz4, GitHub. n.d. https://github.com/lz4/lz4. Accessed 2026-11.
- [E28] Satran et al. RFC 3720: Internet Small Computer Systems Interface (iSCSI) — defines CRC32C (Castagnoli, generator 0x11EDC6F41). IETF. 2004-04. https://www.rfc-editor.org/rfc/rfc3720. Accessed 2026-11.

## Durability, file systems, WAL semantics

- [E29] fsync(2), fdatasync(2) — Linux manual page. man7.org. n.d. https://man7.org/linux/man-pages/man2/fsync.2.html. Accessed 2026-11.
- [E30] open(2) — Linux manual page (O_DIRECT, O_SYNC/O_DSYNC, STATX_DIOALIGN). man7.org. n.d. https://man7.org/linux/man-pages/man2/open.2.html. Accessed 2026-11.
- [E31] rename(2) — Linux manual page (atomic replace, RENAME_NOREPLACE/EXCHANGE). man7.org. n.d. https://man7.org/linux/man-pages/man2/rename.2.html. Accessed 2026-11.
- [E32] pwritev2(2) / readv(2) — Linux manual page (RWF_ATOMIC since Linux 6.11). man7.org. n.d. https://man7.org/linux/man-pages/man2/pwritev2.2.html. Accessed 2026-11.
- [E33] sync_file_range(2) — Linux manual page. man7.org. n.d. https://man7.org/linux/man-pages/man2/sync_file_range.2.html. Accessed 2026-11.
- [E34] Fsync Errors ("fsyncgate 2018"). PostgreSQL Wiki. n.d. https://wiki.postgresql.org/wiki/Fsync_Errors. Accessed 2026-11.
- [E35] Corbet. PostgreSQL's fsync() surprise. LWN.net. 2018-04-18. https://lwn.net/Articles/752063/. Accessed 2026-11.
- [E36] Rebello, Patel, Alagappan, Arpaci-Dusseau, Arpaci-Dusseau. Can Applications Recover from fsync Failures? USENIX ATC 2020. 2020-07. https://www.usenix.org/conference/atc20/presentation/rebello. Accessed 2026-11.
- [E37] Pillai, Chidambaram, Alagappan, Al-Kiswany, Arpaci-Dusseau, Arpaci-Dusseau. All File Systems Are Not Created Equal: On the Complexity of Crafting Crash-Consistent Applications. USENIX OSDI 2014. 2014-10. https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai. Accessed 2026-11.
- [E38] Corbet. ext4 and data loss. LWN.net. 2009-03-11. https://lwn.net/Articles/322823/. Accessed 2026-11.
- [E39] ext4 General Information (mount option auto_da_alloc). Linux kernel documentation. n.d. https://www.kernel.org/doc/html/latest/admin-guide/ext4.html. Accessed 2026-11.
- [E40] Reliability and the Write-Ahead Log: Reliability (sector tearing, full page writes, CRC-32C per WAL record). PostgreSQL Documentation (current). n.d. https://www.postgresql.org/docs/current/wal-reliability.html. Accessed 2026-11.
- [E41] Server Configuration: Write Ahead Log (wal_sync_method, full_page_writes, commit_delay/commit_siblings). PostgreSQL Documentation (current). n.d. https://www.postgresql.org/docs/current/runtime-config-wal.html. Accessed 2026-11.

## RocksDB

- [E42] Write Ahead Log File Format. RocksDB Wiki. Last edited 2020-10-19. https://github.com/facebook/rocksdb/wiki/Write-Ahead-Log-File-Format. Accessed 2026-11.
- [E43] WAL Recovery Modes. RocksDB Wiki. Last edited 2020-01-29. https://github.com/facebook/rocksdb/wiki/WAL-Recovery-Modes. Accessed 2026-11.
- [E44] Leveled Compaction. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/Leveled-Compaction. Accessed 2026-11.
- [E45] Universal Compaction. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/Universal-Compaction. Accessed 2026-11.
- [E46] FIFO compaction style. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/FIFO-compaction-style. Accessed 2026-11.
- [E47] Write Stalls. RocksDB Wiki. Last edited 2021-10-18. https://github.com/facebook/rocksdb/wiki/Write-Stalls. Accessed 2026-11.
- [E48] BlobDB. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/BlobDB. Accessed 2026-11.
- [E49] Pipelined Write. RocksDB Wiki. n.d. https://github.com/facebook/rocksdb/wiki/Pipelined-Write. Accessed 2026-11.

## Cassandra and ScyllaDB

- [E50] Storage Engine (commit log, memtables, SSTables, commitlog_sync). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/architecture/storage-engine.html. Accessed 2026-11.
- [E51] Time Window Compaction Strategy (TWCS). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/twcs.html. Accessed 2026-11.
- [E52] Unified Compaction Strategy (UCS). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/ucs.html. Accessed 2026-11.
- [E53] Tombstones (zombies, gc_grace_seconds). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/operating/compaction/tombstones.html. Accessed 2026-11.
- [E54] cassandra.yaml file configuration (tombstone_warn_threshold, tombstone_failure_threshold). Apache Cassandra Documentation (latest). n.d. https://cassandra.apache.org/doc/latest/cassandra/managing/configuration/cass_yaml_file.html. Accessed 2026-11.
- [E55] Compaction Strategies (STCS, LCS, ICS, TWCS). ScyllaDB Open Source Docs. n.d. https://opensource.docs.scylladb.com/stable/architecture/compaction/compaction-strategies.html. Accessed 2026-11.
- [E56] Shared-nothing Design. Seastar. n.d. https://seastar.io/shared-nothing/. Accessed 2026-11.
- [E57] Workload Prioritization (service levels). ScyllaDB Docs (manual, branch 2026.3 at access). n.d. https://docs.scylladb.com/manual/stable/features/workload-prioritization.html. Accessed 2026-11.

## Lucene, Elasticsearch, Tantivy, Quickwit

- [E58] Lucene 10.4 codec package documentation (file extensions .tim/.tip/.doc/.dvd/.kdd/.kdi/.kdm; version history incl. 10.3 terms-index trie, 10.4 block size 256). apache/lucene `main`, GitHub. n.d. https://github.com/apache/lucene/blob/main/lucene/core/src/java/org/apache/lucene/codecs/lucene104/package-info.java. Accessed 2026-11.
- [E59] Translog (index.translog.durability, sync_interval). Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-translog.html. Accessed 2026-11.
- [E60] Near real-time search (refresh). Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/near-real-time.html. Accessed 2026-11.
- [E61] doc_values. Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/doc-values.html. Accessed 2026-11.
- [E62] Merge settings. Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/index-modules-merge.html. Accessed 2026-11.
- [E63] Logs data streams (logsdb index mode). Elasticsearch Reference (current). n.d. https://www.elastic.co/guide/en/elasticsearch/reference/current/logs-data-stream.html. Accessed 2026-11.
- [E64] Architecture. Quickwit Docs 0.9.0. n.d. https://quickwit.io/docs/overview/architecture. Accessed 2026-11.
- [E65] Indexing (splits, merge policy, checkpoints). Quickwit Docs 0.9.0. n.d. https://quickwit.io/docs/overview/concepts/indexing. Accessed 2026-11.
- [E66] François (Quickwit). Quickwit 101 — Architecture of a distributed search engine on object storage. Quickwit Blog. 2023-10-01. https://quickwit.io/blog/quickwit-101. Accessed 2026-11.
- [E67] Massot. Quickwit joins Datadog. Quickwit Blog. 2025-01-09. https://quickwit.io/blog/quickwit-joins-datadog. Accessed 2026-11.
- [E68] Masurel. S3 Express speculations. Quickwit Blog. 2023-12-06. https://quickwit.io/blog/s3-express-speculations. Accessed 2026-11.
- [E69] Tantivy ARCHITECTURE.md. quickwit-oss/tantivy `main`, GitHub. n.d. https://github.com/quickwit-oss/tantivy/blob/main/ARCHITECTURE.md. Accessed 2026-11.

## Parquet, Arrow, DataFusion

- [E70] File Format. Apache Parquet Documentation. Last modified 2026-11-07. https://parquet.apache.org/docs/file-format/. Accessed 2026-11.
- [E71] Configurations (row group 512 MB–1 GB, page 8 KB recommendations). Apache Parquet Documentation. n.d. https://parquet.apache.org/docs/file-format/configurations/. Accessed 2026-11.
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
- [E82] Trait ExecutionPlan (execute → SendableRecordBatchStream; cancellation section; filter-pushdown hooks). docs.rs (datafusion 55.2.0). n.d. https://docs.rs/datafusion/latest/datafusion/physical_plan/trait.ExecutionPlan.html. Accessed 2026-11.
- [E83] Van Eeckhoudt. Using Rust async for Query Execution and Cancelling Long-Running Queries. Apache DataFusion Blog. 2025-06-30. https://datafusion.apache.org/blog/2025/06/30/cancellation/. Accessed 2026-11.
- [E84] Hao. Parquet Pruning in DataFusion: Read Only What Matters. Apache DataFusion Blog. 2025-03-20. https://datafusion.apache.org/blog/2025/03/20/parquet-pruning. Accessed 2026-11.
- [E85] Hao. Efficient Filter Pushdown in Parquet. Apache DataFusion Blog. 2025-03-21. https://datafusion.apache.org/blog/2025/03/21/parquet-pushdown. Accessed 2026-11.
- [E86] Lamb. Using External Indexes, Metadata Stores, Catalogs and Caches to Accelerate Queries on Apache Parquet. Apache DataFusion Blog. 2025-08-15. https://datafusion.apache.org/blog/2025/08/15/external-parquet-indexes. Accessed 2026-11.
- [E87] Garcia Badaracco, Lamb. Dynamic Filters: Passing Information Between Operators During Execution for 25x Faster Queries. Apache DataFusion Blog. 2025-09-10. https://datafusion.apache.org/blog/2025/09/10/dynamic-filters. Accessed 2026-11.
- [E88] Struct RowFilter (parquet 60.1.0, arrow_reader). docs.rs. n.d. https://docs.rs/parquet/latest/parquet/arrow/arrow_reader/struct.RowFilter.html. Accessed 2026-11.

## Apache Pinot and Apache Druid

- [E89] Im, Gopalakrishna, Subramaniam, Shrivastava, Tumbde, et al. Pinot: Realtime OLAP for 530 Million Users. SIGMOD 2018. ACM. 2018-05. https://doi.org/10.1145/3183713.3190661. Accessed 2026-11 (metadata via Crossref).
- [E90] Star-Tree Index. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/star-tree-index (old path /basics/indexing/star-tree-index redirects). Accessed 2026-11.
- [E91] Inverted Index (bitmap and sorted). Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/inverted-index. Accessed 2026-11.
- [E92] Range Index. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/range-index. Accessed 2026-11.
- [E93] Text search support (Lucene-based text index). Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/text-search-support. Accessed 2026-11.
- [E94] JSON Index. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/indexing/json-index. Accessed 2026-11.
- [E95] Stream Ingestion with Upsert. Apache Pinot Docs. n.d. https://docs.pinot.apache.org/build-with-pinot/ingestion/upsert-dedup/upsert. Accessed 2026-11.
- [E96] Yang, Tschetter, Léauté, Ray, Merlino, Ganguli. Druid: A Real-time Analytical Data Store. SIGMOD 2014. ACM. 2014-06. https://doi.org/10.1145/2588555.2595631. Accessed 2026-11 (metadata via Crossref).
- [E97] Segments. Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/design/segments. Accessed 2026-11.
- [E98] Data rollup. Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/ingestion/rollup. Accessed 2026-11.
- [E99] Deep storage. Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/design/deep-storage. Accessed 2026-11.
- [E100] Ingestion spec reference (indexSpec.bitmap roaring|concise; dimensionCompression). Apache Druid Documentation (latest). n.d. https://druid.apache.org/docs/latest/ingestion/ingestion-spec. Accessed 2026-11.

## Object storage and object-storage-native systems

- [E101] Amazon S3 now delivers strong read-after-write consistency automatically for all applications. AWS What's New. 2020-12 (page metadata 2020-12-02 UTC). https://aws.amazon.com/about-aws/whats-new/2020/12/amazon-s3-now-delivers-strong-read-after-write-consistency-automatically-for-all-applications/. Accessed 2026-11.
- [E102] What is Amazon S3? — Amazon S3 data consistency model. Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html#ConsistencyModel. Accessed 2026-11.
- [E103] Amazon S3 now supports conditional writes (If-None-Match). AWS What's New. 2024-08-20. https://aws.amazon.com/about-aws/whats-new/2024/08/amazon-s3-conditional-writes/. Accessed 2026-11.
- [E104] Amazon S3 adds new functionality for conditional writes (If-Match on ETag). AWS What's New. 2024-11-25. https://aws.amazon.com/about-aws/whats-new/2024/11/amazon-s3-functionality-conditional-writes/. Accessed 2026-11.
- [E105] Add preconditions to S3 operations with conditional requests / conditional writes (412, 409 semantics). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-writes.html. Accessed 2026-11.
- [E106] Best practices design patterns: optimizing Amazon S3 performance (3,500 PUT / 5,500 GET per prefix per second). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance.html. Accessed 2026-11.
- [E107] Performance design patterns for Amazon S3 (timeouts/retries; "tens of milliseconds" median for <512 KB requests). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/optimizing-performance-design-patterns.html. Accessed 2026-11.
- [E108] Amazon S3 pricing (and AWS Price List API, AmazonS3 us-east-1 offer file, publicationDate 2026-11-09). AWS. n.d. https://aws.amazon.com/s3/pricing/ ; https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonS3/current/us-east-1/index.json. Accessed 2026-11.
- [E109] Amazon S3 Express One Zone (product page). AWS. n.d. https://aws.amazon.com/s3/storage-classes/express-one-zone/. Accessed 2026-11.
- [E110] S3 Express One Zone / directory buckets — high performance (99.95% availability design, single-AZ). Amazon S3 User Guide. n.d. https://docs.aws.amazon.com/AmazonS3/latest/userguide/directory-bucket-high-performance.html. Accessed 2026-11.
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

## Metrics storage and OpenTelemetry correlation

- [E121] Storage (local TSDB: 2-hour blocks, WAL 128 MB segments). Prometheus Documentation (latest). n.d. https://prometheus.io/docs/prometheus/latest/storage/. Accessed 2026-11.
- [E122] Chunks Disk Format (XOR chunk: delta-of-delta timestamps, XOR values, CRC32 Castagnoli checksum). prometheus/prometheus `main`, GitHub. n.d. https://github.com/prometheus/prometheus/blob/main/tsdb/docs/format/chunks.md. Accessed 2026-11.
- [E123] InfluxDB README (InfluxDB 3: Rust, Apache Arrow, DataFusion, Parquet on object storage). influxdata/influxdb `main`, GitHub. n.d. https://github.com/influxdata/influxdb/blob/main/README.md. Accessed 2026-11.
- [E124] Logs Data Model (TraceId, SpanId, TraceFlags fields). OpenTelemetry Specification 1.62.0. n.d. https://opentelemetry.io/docs/specs/otel/logs/data-model/. Accessed 2026-11.
- [E125] Metrics Data Model (exemplars with trace_id/span_id; delta vs cumulative temporality). OpenTelemetry Specification. n.d. https://opentelemetry.io/docs/specs/otel/metrics/data-model/. Accessed 2026-11.
- [E126] Trace Context (W3C Recommendation; 16-byte trace-id, 8-byte parent-id). W3C. n.d. https://www.w3.org/TR/trace-context/. Accessed 2026-11.
- [E127] roaring-rs (Rust Roaring bitmap implementation). RoaringBitmap/roaring-rs, GitHub. n.d. https://github.com/RoaringBitmap/roaring-rs. Accessed 2026-11 (existence only).
