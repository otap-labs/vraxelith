# Storage-engine tradeoffs for a Rust-native OpenTelemetry database

Phase 0 research. Scope: storage-engine design questions, answered from primary sources on Apache Pinot, Apache Druid, RocksDB, Cassandra, ScyllaDB, Lucene/Elasticsearch, Quickwit/Tantivy, Parquet, Arrow, DataFusion, and object-storage-native systems (S3, S3 Express One Zone, SlateDB, Neon, WarpStream, turbopuffer). ClickHouse, Loki, Prometheus TSDB, VictoriaMetrics/Mimir, GreptimeDB and OpenObserve are covered in `architecture-comparison.md` and `_refs-systems-a.md`. This document mentions them only where a comparison is needed.

Citations `[E<n>]` point to `_refs-systems-b.md`.

**Evidence labels.**
- A sentence with a citation states what that source said when we read it (2026-11).
- **(analysis)** marks our own reasoning, derivations, or worked examples. These are not claims from the cited source.
- **(vendor-reported)** marks performance or cost numbers that a vendor published about its own product. Nobody has reproduced them independently.
- **(unverified)** marks claims we believe are plausible but could not confirm in a primary source during this phase.

Workload model used throughout **(analysis)**:
- OTel logs, spans, and metric points are append-mostly.
- Timestamps are mostly ordered. Lateness is bounded but not zero.
- Updates are rare. The main deletes are retention and some privacy/GDPR deletes.
- Attribute cardinality is very high. `trace_id` and `span_id` are random 16-byte and 8-byte identifiers [E126], and pod/user/request IDs are similar.
- Queries come in three shapes:
  1. Time-range scan and aggregate.
  2. Needle lookups by trace ID or a rare attribute value.
  3. Full-text or regex search over log bodies.

---

## 0. Decision-relevant summary

1. **Do not build a general-purpose LSM. Build time-partitioned immutable columnar segments.** Telemetry needs no point updates, so leveling's O(T·L) write amplification buys nothing. Retention can drop whole files, which TWCS and FIFO show clearly [E46][E51]. Small merges happen only inside the active time window.
2. **Correct WAL durability is harder than it looks.**
   - On Linux, an `fsync` error may be reported only once. Pages may already be marked clean, so a retried `fsync` can falsely succeed [E34][E35][E36].
   - The only safe response to an `fsync`/`fdatasync` error on the WAL is to stop trusting the in-memory state. Crash, or fence the shard, and recover from the last durable state. PostgreSQL's fix was to PANIC [E34].
   - A newly created file, or a `rename`, is not durable until the parent directory is fsynced [E29].
   - `O_DIRECT` alone does not guarantee durability [E30], and `sync_file_range` is not a durability primitive [E33].
3. **Object storage is now a viable source of truth for metadata.**
   - S3 has had strong read-after-write consistency for PUT/DELETE/LIST since December 2020 [E101][E102].
   - S3 supports `If-None-Match: *` (August 2024) and `If-Match` on ETag (November 2024) [E103][E104][E105].
   - Together these allow a manifest updated by compare-and-swap with writer-epoch fencing, as SlateDB does [E115], with no external metastore needed for single-writer-per-shard designs.
   - Request pricing dominates for small objects. At $0.005 per 1,000 PUTs [E108], 64 KiB objects cost about 3.5× more in PUTs than one month of storing that same GB **(analysis)**.
4. **DataFusion is a strong fit as the execution layer.** We would plug in through:
   - `TableProvider::scan(projection, filters, limit)` and `supports_filters_pushdown` returning `Exact`/`Inexact`/`Unsupported` [E78][E79].
   - Custom `ExecutionPlan` nodes that return `SendableRecordBatchStream` [E82].
   - A shared `MemoryPool`, which DataFusion explicitly describes as a way to control memory in multi-tenant systems [E80]. It only tracks "large" consumers, so we must reserve headroom.
   - Cooperative cancellation through the Tokio budget, built into source operators since DataFusion 49.0.0 [E83].

---

## 1. Row vs column vs hybrid storage for telemetry

### Evidence
- **Column stores** read only the referenced columns. They compress better because each column holds values of one type and similar distribution. Their execution can work on compressed data [E8][E9]. Abadi et al. attribute these advantages to execution techniques: late materialization, block iteration, and compression-aware operators. In their study, a row store emulating columns with "vertical partitioning" does not recover them [E9]. **(This is the paper's widely cited conclusion. We confirmed its metadata via Crossref but did not re-read the full text in this pass.)**
- **PAX** keeps a row-group page layout but stores each attribute contiguously inside the page ("minipages"). This gives columnar cache behavior while keeping all attributes of a row on the same page [E10]. Parquet's row group → column chunk → page hierarchy [E70] applies the same row-group-of-columns idea at file scale **(analysis)**.
- **Lucene, Elasticsearch, Quickwit/Tantivy, and Pinot are hybrids.**
  - Lucene and Elasticsearch have three structures:
    - An inverted index for search.
    - `doc_values`, a columnar on-disk structure "built at document index time" for sorting and aggregations [E61].
    - A stored-fields row store.
  - Quickwit names the same three structures: inverted index, columnar "fast fields", and a row-oriented "doc store" [E64]. Tantivy's fast-field columns use bitpacking [E69].
  - Elasticsearch now offers `logsdb`. Elastic reports that it reduced log storage "by up to 60%" with a 10–20% indexing cost (vendor-reported). Elasticsearch also offers a "fully columnar" `logsdb_columnar` mode [E63].
- **Druid segments** are columnar. Timestamp and metric columns are LZ4-compressed arrays. Dimension columns have a dictionary, an encoded value list, and per-value bitmaps [E97].
- **Arrow** is the in-memory columnar standard. It promises O(1) random access (except for run-end encoded arrays), relocatability without pointer swizzling (true zero-copy), and recommends 64-byte alignment and padding for SIMD [E76]. Arrow also defines Dictionary-encoded, Run-End-Encoded, and "view" (Utf8View/BinaryView) layouts [E76].

### Analysis
**Write path.** Telemetry arrives as row-shaped OTLP records. Writing every record straight into a columnar file means one buffer per column, and the cost of sealing grows with the number of columns. OTel attributes are open-ended maps, so the column set is unbounded. That is why systems with a hot tier keep a row-ish (or Arrow-batch) buffer and transpose it at flush time:
- Pinot has mutable consuming segments.
- Druid has in-memory incremental indexes.
- Elasticsearch has an indexing buffer plus refresh [E60].

**Read path.** The dominant queries project a few columns over many rows (time, service, severity, duration, plus 1–3 attribute filters), so columnar wins. Pure row storage stays useful for two things:
- Returning whole records, i.e., "show me this log line / span with all attributes".
- Very wide, sparse attribute maps where most keys appear in fewer than 1% of rows.

**Sparse dynamic attributes** need a hybrid.
- Frequent keys become real columns.
- The long tail goes into a per-row encoded map, either a binary blob or a Parquet Variant. Parquet's Variant shredding exists for exactly this: frequently occurring fields are "shredded" into typed columns that get statistics for data skipping, and the remainder stays in a binary `value` column [E75].
- Shredding decisions can be made per segment, so different time windows may shred different keys.

### Implication for our design
- Buffer ingest as Arrow `RecordBatch`es, row-group sized, in a per-shard memtable backed by the WAL.
- Seal into columnar immutable segments with a PAX-style layout: row groups → column chunks → pages.
- Promote high-frequency attribute keys to dedicated columns per segment. Keep the long tail in a shredded-variant-like map column. Keep an optional row-oriented "doc store" block for whole-record retrieval, as Quickwit and Lucene do [E64].
- Use Arrow view types for string columns at query time so we do not copy dictionary-decoded strings [E76].

---

## 2. Append-only logs vs LSM vs immutable sorted segments: amplification

### Definitions
Notation:
- `N` = live data size.
- `T` = size ratio between adjacent levels.
- `L ≈ ⌈log_T(N / M_buf)⌉` = number of levels, where `M_buf` is the flushed run size.
- `B` = entries per page/block.

Amplification metrics:
- **Write amplification (WA)** = bytes written to storage ÷ bytes ingested.
- **Read amplification (RA)** = I/Os (or bytes) per lookup ÷ the ideal.
- **Space amplification (SA)** = bytes on storage ÷ live logical bytes.

The RUM conjecture states that when an access method sets upper bounds on two of the read, update, and memory overheads, the third has a hard lower bound [E2].

### Evidence (LSM)
- The LSM-tree was introduced to batch and defer index updates through cascaded, merge-sorted components [E1].
- **Dostoevsky [E3] cost model:**
  - Update cost is O(T·L/B) I/O with leveling and O(L/B) with tiering.
  - Zero-result point lookups cost O(L·e^(−M/N)) with leveling and O(T·L·e^(−M/N)) with tiering, given Bloom filters using M bits over N entries. Monkey's non-uniform per-level FPR allocation removes the factor L [E4].
  - Space amplification is O(1/T) with leveling and O(T) with tiering. The worst case is when every entry at the smaller levels is an update to an entry at the largest level [E3].
  - Their "Lazy Leveling" tiers every level except the largest, which is leveled.
- **RocksDB leveled compaction:**
  - RocksDB's own retrospective on its development priorities is in [E6] (metadata confirmed only).
  - Level targets are `Target(L_{n+1}) = Target(L_n) × max_bytes_for_level_multiplier`. With `level_compaction_dynamic_level_bytes`, targets are computed backward from the actual size of the last level [E44].
  - Dong et al. show that with T = 10 and the last level full, the worst-case SA is 1.111…. The upper levels together hold about 11.1% of the last level's size. Dynamic level sizing keeps SA below 1.111 [E5].
- **RocksDB universal (tiered) compaction:**
  - It targets "lower write amplification, trading off read amplification and space amplification" [E45].
  - It estimates `size_amp = (size(R1)+…+size(R_{n−1})) / size(R_n)` and runs a full compaction when this exceeds `max_size_amplification_percent / 100` [E45].
- **RocksDB FIFO compaction:**
  - All files stay in L0. The oldest file is deleted when the total exceeds `max_table_files_size`, or when its TTL expires.
  - "Write amplification of data is always 1 (in addition to WAL write amplification)." The documentation says it is suited for event-log data [E46].
- **Write stalls:** RocksDB slows or stops writes in three cases [E47]:
  - Too many immutable memtables, relative to `max_write_buffer_number`.
  - Too many L0 files, at `level0_slowdown_writes_trigger` / `level0_stop_writes_trigger`.
  - Too many pending compaction bytes, at the soft/hard limits.

  A stall triggered by one column family stalls the whole database [E47].
- **Key-value separation** (WiscKey [E7]; RocksDB BlobDB [E48]) moves large values out of the tree so compaction rewrites only pointers. The cost is garbage-collection space amplification. BlobDB folds GC into compaction, tuned by `blob_garbage_collection_age_cutoff` (default 0.25) [E48].
- **ScyllaDB compaction strategies [E55]:**
  - STCS: by default, merge when about four similarly sized SSTables exist.
  - LCS: fixed 160 MB SSTables per level.
  - ICS (Enterprise only): fixes STCS's "2x temporary space amplification" by splitting runs into ~1 GB fragments.
  - TWCS: time series.
- **Cassandra UCS** generalizes tiered and leveled compaction into one parameterized strategy with sharded, parallel compactions. It is now "recommended for most workloads … or time-series" [E52].

### Evidence (immutable segments)
- **Lucene, Elasticsearch, and Tantivy** write immutable segments and merge smaller ones into larger ones in the background. Elasticsearch "auto-throttles" merges against search load [E62]. A Tantivy commit writes one segment per indexing thread, then atomically updates `meta.json`. Deletes go into immutable "alive bitset" files [E69].
- **Quickwit:**
  - An indexer emits a split when `split_num_docs_target` documents have accumulated or `commit_timeout_secs` has elapsed, whichever comes first.
  - Immature splits are merged `merge_factor` at a time, never more than `max_merge_factor`, until they are mature [E65].
- **TWCS:**
  - Inside the current window, flushed SSTables are compacted with STCS.
  - "Once the major compaction for a time window is completed, no further compaction of the data will ever occur."
  - Fully expired SSTables are dropped whole [E51].

### Worked formulas (analysis, consistent with [E3][E5][E45][E46])
| Design | WA (excl. WAL) | Point/needle RA (runs probed) | SA |
|---|---|---|---|
| Leveled LSM, ratio T | ≈ 1 + L·T/2 on average (each entry is rewritten about T/2 times per level, ~T in the worst case) → O(T·L) | ≈ 1 + L·p (p = per-run Bloom false-positive rate) | ≈ 1 + 1/(T−1) (1.11 at T = 10) [E5] |
| Tiered LSM / universal | ≈ 1 + L → O(L) | ≈ 1 + T·L·p | up to O(T); transient 2× during a full merge [E3][E55] |
| FIFO / drop-file | 1 [E46] | all files overlapping the time range (no key ordering across files) | 1 + (bytes awaiting TTL) |
| Time-partitioned segments + merge factor F | 1 + ⌈log_F(S_target/S_seal)⌉ | (#segments in the window after merge) × p for needles; time-range pruning is exact | ≤ 1 + W/R for retention granularity W and retention R, plus transient merge space |

Add 1 to WA in every row for the WAL write. Add 1 more if WAL segments are later uploaded raw to object storage.

**Example (analysis).**
- Seal every 10 s at about 8 MiB, merge factor F = 10, target segment size 1 GiB → ⌈log_10(128)⌉ = 3 merge rounds. With the WAL, WA ≈ 1 (WAL) + 1 (seal) + 3 = 5.
- Leveled RocksDB holding 1 TiB with 256 MiB L1 and T = 10 has L ≈ 4 (log_10 4096 ≈ 3.6). Average-case WA ≈ 1 + 1 + 4·5 = 22, or ~40 in the worst case. This model ignores L0→L1 effects, compression, and dynamic levels.
- Retention: R = 30 d, W = 1 d → at most 3.3% space overhead from retention granularity.

### Implication for our design
- Use a **time-partitioned immutable-segment design** (TWCS/FIFO-style), not a leveled LSM:
  - Partition by `(tenant, signal, time_window)`.
  - Seal small segments from the memtable.
  - Merge them only within the active (and grace) window, with a merge factor of about 8–10. Stop merging once the window closes.
- This bounds WA to about 4–6 **(analysis)**. Retention is a metadata operation.
- Late or out-of-order data is a real hazard. It is what breaks TWCS: mixing old and new data in one memtable "comingles" windows [E51]. Route records to a per-window memtable by event time, cap the number of open windows, and send records later than a grace bound to a separate "late" partition.
- Copy RocksDB's backpressure concepts [E47] with tenant-scoped triggers, so one tenant's backlog cannot stall the whole node as RocksDB's DB-wide stall does. The three triggers:
  - Immutable-memtable count.
  - Unsealed-segment count.
  - Pending-merge bytes.
- Large blobs (log bodies over a few KiB, span events) may justify key-value-separated "blob pages" that merges do not rewrite [E7][E48]. Decide this after measuring body sizes.

---

## 3. Indexing: sparse, inverted, bitmap, filters, zone maps, adaptive

### Evidence
- **Zone maps / min-max statistics:**
  - Parquet stores row-group statistics. Its optional Page Index adds a `ColumnIndex` (per-page min/max/null counts, for skipping pages) and an `OffsetIndex` (page locations by row index, so skipped rows can be aligned across columns) [E72].
  - DataFusion prunes Parquet with row-group stats, Bloom filters, and page-level stats [E84]. It also supports late materialization: filter columns are evaluated first, and only the surviving rows of other columns are decoded [E85]. The parquet crate's `RowFilter` provides this [E88].
  - Quickwit keeps the min/max timestamp of each split in the metastore to prune splits [E64].
- **Bloom-family filters:**
  - The Bloom filter [E14]. With optimal k, the false-positive rate is p ≈ 0.6185^(m/n), which is about 0.82% at 10 bits per key. Dostoevsky notes that industry uses about 10 bits per entry [E3].
  - The information-theoretic minimum is log2(1/ε) bits per key. Bloom filters are within 44% of that bound, xor filters within 23%, and binary fuse filters within 13% (8% with slightly slower queries). Binary fuse construction is more than 2× faster than xor [E15][E16].
  - Xor and binary fuse filters are **static**: they are built once over a known key set. That suits immutable segments.
  - Parquet specifies a split-block Bloom filter: 256-bit blocks of eight 32-bit words, hashed with XXH64 and seed 0, following Putze et al. [E73].
- **Inverted indexes:**
  - Lucene stores a term dictionary (`.tim`) with a terms index (`.tip`), postings (`.doc`), doc values (`.dvd/.dvm`), and BKD points (`.kdd/.kdi/.kdm`) [E58].
  - The terms index was historically an FST. In Lucene 10.3 it "changed to be specialized trie instead of FST". In Lucene 10.4 the postings block size rose from 128 to 256, giving 256 and 8,192 postings between skip pointers [E58].
  - Tantivy maps Term → TermOrdinal with an FST (`fst` crate) and TermOrdinal → TermInfo through a term-info store [E69].
  - BKD trees, which Lucene uses for numeric and geo points, come from Procopiuc et al. [E23].
- **Bitmap indexes:**
  - Druid keeps one bitmap per distinct dimension value. It notes that the uncompressed bitmap section is "the product of data size and column cardinality". High-cardinality columns produce very sparse bitmaps that compress well (Roaring) [E97]. Druid offers `roaring` (the default) or `concise` [E100].
  - Roaring uses packed arrays and bitmaps instead of RLE. It is "often" about 2× smaller and up to 900× faster for intersections than WAH and Concise [E17][E18].
  - Pinot's bitmap inverted index maps each value to a bitmap of doc IDs and requires dictionary IDs. A sorted column instead gets a "sorted inverted index", which is effectively a run per value [E91].
- **Other Pinot indexes:**
  - Range index: for range predicates on high-cardinality metric columns, "where an inverted index would be too large" [E92].
  - JSON index: flattens JSON with `maxLevels`, include/exclude paths, and array unnesting. Unnesting M×N arrays multiplies rows [E94].
  - Text index: Lucene-based, recommended over the experimental native text index [E93].
  - Star-tree index: pre-aggregates over a configured dimension split order. Leaves hold at most T records, and "star nodes" aggregate away a dimension. It suits known aggregation patterns and is a poor fit for ad-hoc queries or very high-cardinality dimensions [E90].
- **Adaptive indexing:** database cracking builds indexes incrementally as a side effect of queries, reorganizing the touched column pieces on each query [E13].
- **External indexes for Parquet:** DataFusion documents keeping indexes outside or inside Parquet files [E86]. A `ParquetAccessPlan` names which row groups and rows to scan.

### Analysis: index choice by attribute cardinality

| Column class | Examples | Index | Why |
|---|---|---|---|
| Sort key, low/medium cardinality | tenant, service.name, severity | **Sparse primary index** (sort order + per-granule min/max) | Equality and range become contiguous ranges; almost free |
| Low/medium cardinality attribute (≲10⁵ distinct per segment) | http.method, k8s.namespace, status_code | **Dictionary + Roaring bitmap per value** | Fast AND/OR across predicates; size ~O(rows) for single-valued columns |
| Very high cardinality, equality only | trace_id, span_id, request_id, user_id | **Per-segment binary fuse filter** + optional **sorted secondary run** (trace-ID → segment/row-group) | Bitmaps degenerate to one entry per value. Filters need ~1.13·log2(1/ε) bits/key [E16] |
| High-cardinality numeric range | duration, bytes | **Page-level zone maps**, optionally a Pinot-style range index | Inverted index is too large [E92] |
| Tokenized text | log body | **Term dictionary (FST/trie) + block postings**, optionally n-gram | Lucene/Tantivy design [E58][E69] |
| Nested/JSON | arbitrary attributes | Shredded columns for hot keys + a **key=value** inverted index over the tail | Pinot JSON index pattern [E94]; Variant shredding [E75] |

Worked numbers for needle lookups by `trace_id` **(analysis)**:
- At ε = 1%, a binary fuse filter needs ≈ 1.13 × 6.64 ≈ 7.5 bits per key, against ≈ 9.6 for Bloom.
- For 10⁸ spans per day (~10⁷ distinct traces at ~10 spans/trace), per-segment filters total ≈ 9.4 MB/day. That is small enough to keep the filters for many days in RAM or on the cache tier.
- A needle query over D days with s segments per day probes D·s filters and fetches about 1 + ε·D·s segments.

### Implication for our design
- Each sealed segment carries:
  - A sort order. For logs: `(tenant, service, severity?, ts)`. For traces: `(tenant, trace_id)` or `(tenant, service, ts)`, still to be benchmarked.
  - Page-level zone maps.
  - Binary fuse filters for designated high-cardinality equality columns. These are static, so they fit immutable segments.
  - Roaring bitmaps for dictionary-encoded low/medium-cardinality columns. Rust has `roaring-rs` [E127].
  - Optional term-dictionary + postings indexes for tokenized log bodies.
- Put a compact, cacheable per-segment index footer, the "hotcache" pattern [E64], in the manifest-adjacent tier.
- **Adaptive indexing:** record which predicates the query log uses, and build missing per-attribute indexes during the next merge of that window. This applies cracking's "index what is queried" principle [E13] at segment-merge granularity rather than per query.
- Star-tree-like pre-aggregation is an optional per-tenant feature for known dashboards [E90]. It is not a default.

---

## 4. Compression algorithms and encodings for telemetry columns

### Evidence
- **Parquet encodings [E74]:**
  - `RLE_DICTIONARY`, which replaces the deprecated `PLAIN_DICTIONARY`.
  - The RLE/bit-packing hybrid.
  - `DELTA_BINARY_PACKED` for INT32/INT64, in miniblocks with per-miniblock bit width.
  - `DELTA_LENGTH_BYTE_ARRAY` and `DELTA_BYTE_ARRAY` (front-coded strings).
  - `BYTE_STREAM_SPLIT`.
  - `ALP = 10` for FLOAT/DOUBLE.
- **Parquet sizing:** the Parquet project recommends large row groups (512 MB–1 GB, an HDFS-era rationale) and 8 KB data pages [E71]. For object-storage reads with page-level pruning, our pages and row groups will likely be sized differently **(analysis)**.
- **Druid** compresses dimension and metric columns with LZ4 by default (lzf/zstd optional). It also supports front-coded string dictionaries [E100].
- **Gorilla** combines delta-of-delta timestamps with XOR-ed floats, giving an average of 1.37 bytes per point, a 12× reduction from 16 bytes [E20]. Prometheus' XOR chunk uses the same structure: first ts as varint, then a delta, then delta-of-delta (`ts_n_dod`) and XOR-ed values, plus a CRC32-Castagnoli checksum per chunk [E122].
- **ALP** (SIGMOD 2024) targets lossless floating-point compression [E22] and is now a Parquet encoding [E74].
- **FSST** uses a static symbol table of up to 255 symbols, each up to 8 bytes. The authors report compression and decompression speed "similar to or better than" LZ4 with "significantly better" ratios, plus random access to individual strings [E21]. These are author-reported benchmark results.
- **SIMD integer decoding** (bit-packing/FOR families) reaches "billions of integers per second" [E19].
- **zstd:**
  - Levels 1–19 by default (default 3), `--ultra` up to 22, negative `--fast` levels, and long-distance matching (`--long`) [E26].
  - Silesia benchmark from the zstd README (vendor-reported, i7-9700K): zstd 1.5.7 level 1 = ratio 2.896, 510 MB/s compress, 1,550 MB/s decompress. LZ4 1.10.0 = ratio 2.101, 675 MB/s compress, 3,850 MB/s decompress [E25].
  - zstd supports trained dictionaries for "small data" [E25]. The format is specified in RFC 8878 [E24].
- **LZ4** claims more than 500 MB/s per core for compression and multiple GB/s per core for decompression. LZ4_HC trades compression speed for ratio at the same decompression speed (vendor-reported) [E27].

### Analysis: per-column choices
| Column | Encoding stack | Notes |
|---|---|---|
| `timestamp` (ns), sorted within segment | delta → delta-of-delta → bit-pack (Gorilla-style) or Parquet `DELTA_BINARY_PACKED` | Regular scrape intervals give near-zero DoD. Logs have jitter, so plain delta+bitpack may beat DoD. Choose per page. |
| `trace_id` (16 B), `span_id` (8 B) | **raw fixed-width**, no general-purpose codec | Random IDs [E126] have ~0 redundancy, so compression only wastes CPU. If sorted by trace_id, store a page-level prefix (FOR on the high 64 bits) to shrink zone maps. |
| `service.name`, `severity`, `k8s.*`, span `name`, `status` | dictionary (per segment) → RLE/bit-pack on codes | Low cardinality and long runs after sorting. |
| `duration`, counters, histogram bucket counts | delta or FOR + bit-pack; zstd-1 on cold data | Integer-friendly. |
| float gauges | Gorilla XOR (hot/series) or ALP (columnar/cold) [E20][E22] | ALP is in the Parquet spec, so interoperability improves. |
| log body / long strings | FSST (random access, filter on compressed) or zstd with a trained dictionary per tenant/service | FSST keeps per-row random access [E21]. zstd dictionaries help small records [E25]. |
| attribute maps (tail) | key dictionary + value dictionary/FSST; whole page zstd | |

Hot vs cold codec **(analysis)**:
- On hot or just-sealed segments, which are short-lived and repeatedly merged, use LZ4 or zstd level 1 (or negative levels). Decode speed matters most there.
- On final merged segments destined for object storage, use zstd at levels 3–9 per column chunk. These bytes are read rarely and stored long, and every byte also costs network.
- Never apply general-purpose compression on top of already-random ID columns.

### Implication for our design
- Make the encoding decision per page using cheap statistics (distinct count, sortedness, bit width), the way Parquet writers choose dictionary vs fallback.
- Implement a small set of fast encodings natively in Rust: dictionary, RLE/bit-pack, delta, delta-of-delta, XOR/ALP, FSST, raw-fixed. Layer zstd/LZ4 on top per page.
- Evaluate whether staying Parquet-compatible (DataFusion's Parquet reader plus external indexes [E86]) beats a custom format. The trade is giving up FSST/DoD (not Parquet encodings) against tool interoperability. Proposed ADR: *custom segment format with an optional Parquet export path*, revisited after benchmarks.

---

## 5. WAL design: framing, checksums, group commit, fsync semantics, torn writes

### Evidence
- **RocksDB/LevelDB WAL framing [E42]:**
  - The file is a sequence of 32 KiB blocks.
  - Each record has a 7-byte header: CRC32C (4 B) over type + payload, length (2 B), and type (1 B: FULL / FIRST / MIDDLE / LAST).
  - The "recyclable" format adds a 4-byte log number so that stale records in a reused file are detected.
  - Benefits listed: resynchronizing at the next block boundary after corruption, and easy splitting. Downside: no packing of tiny records [E42].
- **WAL recovery modes [E43]:**
  - `kTolerateCorruptedTailRecords`: a torn tail is ignored. The documentation admits it "cannot differentiate between corruption at the tail of the log and incomplete write".
  - `kAbsoluteConsistency`: any error is corruption.
  - `kPointInTimeRecovery` (default since 6.6): stop at the first error, and use replicas to replay past it.
  - `kSkipAnyCorruptedRecords`: for disaster recovery.
- **Group commit:**
  - RocksDB batches concurrent writers behind a "write batch group leader" who writes the WAL and memtable for the whole group. Pipelined writes let the next group write the WAL while the previous group updates the memtable. RocksDB reports +20–30% throughput in db_bench on tmpfs/ramfs (vendor-reported) [E49].
  - PostgreSQL exposes `commit_delay` and `commit_siblings` to widen groups at the cost of latency [E41].
- **CRC32C:**
  - PostgreSQL protects every WAL record with CRC-32C [E40].
  - Prometheus chunks use CRC32 Castagnoli [E122].
  - CRC32C (generator 0x11EDC6F41) is defined for iSCSI in RFC 3720 [E28].
- **fsync and fdatasync semantics [E29]:**
  - `fsync` flushes data and metadata.
  - `fdatasync` skips metadata "unless that metadata is needed in order to allow a subsequent data retrieval", such as file size.
  - `fsync` "does not necessarily ensure that the entry in the directory containing the file has also reached disk. For that an explicit fsync() on a file descriptor for the directory is also needed."
  - Since Linux 4.13, write-back errors are reported to all file descriptors that might have written the data. Most local file systems report to all descriptors open at the time the error was recorded [E29].
- **fsyncgate (2018) [E34][E35]:**
  - PostgreSQL assumed that a successful `fsync` means all data written since the last successful `fsync` is durable. In fact, after a write-back I/O error, Linux file systems typically mark the affected pages clean and may discard them. A retried `fsync` can then return success even though data was lost [E35].
  - On Linux 4.13/4.15, `fsync` reported only errors that occurred after `open()`. A process that opened the file later, like PostgreSQL's checkpointer, could miss them.
  - From 4.14 and ≥4.16, the first error is reported to someone even across close/reopen. But it is reported only once ("retrying fsync() is not OK"), and buffers are still discarded [E34].
  - PostgreSQL now PANICs on `fsync` failure, backpatched to 9.4. MySQL/InnoDB and WiredTiger/MongoDB made similar changes [E34].
  - Kernel developers advised that direct I/O is the real long-term fix [E35].
- **Rebello et al. (ATC 2020)** studied ext4, XFS, and Btrfs. Pages are "always marked clean" after a failure, and error reporting varies by file system. None of the strategies used by PostgreSQL, LMDB, LevelDB, SQLite, or Redis were sufficient, and the possible outcomes include data loss and corruption [E36].
- **Pillai et al. (OSDI 2014)** found that crash-consistency protocols depend on file-system "persistence properties", which vary widely across six Linux file systems. They found 60 vulnerabilities across 11 applications [E37].
- **Rename:**
  - `rename(2)` atomically replaces `newpath` so there is "no point at which another process … will find it missing" [E31]. That is a visibility guarantee, not a durability one.
  - The 2009 ext4 incident: delayed allocation plus rename-without-fsync left "zero-length" files [E38]. ext4's `auto_da_alloc` heuristic now forces data blocks out before such a rename commits in `data=ordered` mode [E39]. Other file systems and modes do not promise this.
  - `RENAME_NOREPLACE` and `RENAME_EXCHANGE` add atomic create-if-absent and swap [E31].
- **O_DIRECT [E30]:**
  - "does not give the guarantees of the O_SYNC flag that data and necessary metadata are transferred". An `fsync`/`fdatasync` (or O_DSYNC) is still required.
  - Alignment constraints vary by file system and kernel. They can be queried with `statx(STATX_DIOALIGN)` since Linux 6.1. Misaligned I/O may fail with EINVAL or silently fall back to buffered I/O.
- **Torn writes:**
  - PostgreSQL documents that an 8 KiB write spans 16 × 512-byte sectors and can be partially written on power loss. Its defense is full-page images in the WAL [E40].
  - Linux 6.11 added `RWF_ATOMIC` for `pwritev2`: torn-write-protected writes whose length is a power of two within `[stx_atomic_write_unit_min, stx_atomic_write_unit_max]`, at naturally aligned offsets [E32].
- **`sync_file_range`** "is extremely dangerous and should not be used in portable programs". It writes no metadata and gives no crash guarantee for non-overwrites [E33].
- **Volatile caches:** drive and controller write-back caches without power-loss protection can lose acknowledged writes. Consumer SATA drives and many SSDs have volatile caches [E40].
- **Acknowledgment policies in other systems:**
  - Cassandra `commitlog_sync`: `batch` waits for fsync before acknowledging. `periodic` (the default) acknowledges immediately and syncs every `commitlog_sync_period`, default 10,000 ms [E50].
  - Elasticsearch `index.translog.durability`: `request` (the default) fsyncs and commits the translog on primary and replicas before acknowledging. `async` syncs every `sync_interval` (default 5 s, minimum 100 ms) [E59].

### Analysis: recommended WAL protocol
1. **Segmented, preallocated WAL files**, one stream per shard (per core or per tenant group). Name them by monotonically increasing sequence number.
2. **Record framing.** Each frame is `[len u32][crc32c u32][type u8][lsn u64][payload]`.
   - The CRC covers `type|lsn|payload`, and `len` is also verified. The LSN lets stale data in a recycled file be detected, as with RocksDB's recyclable format [E42].
   - Use 32 KiB block alignment (LevelDB style) so a torn block costs at most one block and resync is simple.
3. **Group commit.**
   - A single WAL-writer task collects pending appends, issues one `write`/`pwritev`, then one `fdatasync`, and completes all waiting futures.
   - Max durable commit rate ≈ 1 / t_fsync. Throughput ≈ (bytes per group) / (t_write + t_fsync).
   - Add a bounded "linger" (e.g., ≤ 1 ms) only when queue depth exceeds a threshold, following PostgreSQL's `commit_siblings` idea [E41].
4. **Durability levels exposed to clients**, as in Elasticsearch and Cassandra [E50][E59]:
   - `local_fsync`: acknowledge after the group's `fdatasync`.
   - `periodic`: acknowledge on the memtable write and fsync every X ms. Must be documented as lossy.
   - `remote`: acknowledge after an object-store PUT (§7) or a replica quorum (§9).
5. **fsync-failure policy (fsyncgate):**
   - On any `fdatasync`/`fsync` error, never retry and continue.
   - Mark the shard *failed*, stop acknowledging, and crash or restart the shard.
   - Recover only from data proven durable: WAL bytes up to the last successful sync, plus sealed segments recorded in the manifest.
   - Never close and reopen a WAL fd before syncing it. Keep the fd that wrote the data, and sync through that fd [E34].
6. **Creating files and making them visible.** For a new WAL segment, sealed segment, or manifest:
   1. Write to a temp name.
   2. `fsync` the file.
   3. `rename` to the final name (`RENAME_NOREPLACE` where available).
   4. `fsync` the directory.

   A manifest edit is not visible to recovery until step 4 completes [E29][E31][E37].
7. **Use `fdatasync` on the hot path.** Preallocate WAL files with `fallocate` and zero-fill so that size and extent metadata do not change on append. That lets `fdatasync` skip metadata journaling. **(unverified across file systems — benchmark on ext4 and XFS; some file systems still commit metadata for unwritten→written extent conversion.)**
8. **Recovery.**
   - Scan segments in order and stop at the first bad CRC or short frame.
   - Treat this as a torn tail only if it is in the *last* segment and everything after it is zero or garbage within the last unsynced region. Otherwise report corruption. RocksDB admits the tail heuristic cannot tell these apart [E43], so we record the last-synced LSN in a small sidecar or the manifest. Anything before that LSN that fails CRC is real corruption.
9. **O_DIRECT is optional, not a substitute.** It avoids double caching and gives precise per-I/O error reporting [E35]. It still needs `fdatasync`/O_DSYNC, alignment discovered via `STATX_DIOALIGN` [E30], and our own buffering. `RWF_ATOMIC` (Linux ≥ 6.11) can remove torn-page concerns for manifest/footer blocks where supported [E32], with a CRC-based fallback.
10. **Hardware assumption.** Document that we rely on storage with power-loss protection or honest FLUSH/FUA. Test with fault injection (dm-flakey / dm-log-writes / ALICE-style tracing [E37]) **(analysis; tools not separately verified here)**.

### Implication for our design
- The WAL is a small, heavily tested Rust crate with the properties listed above. Its correctness tests must cover:
  - Crash at every syscall boundary.
  - `fsync` returning EIO, where we must not continue.
  - Torn final block.
  - A file recycled with stale content.
  - Missing directory fsync.
- Acknowledgment semantics are part of the public API and must be named and documented.

---

## 6. Segment creation, sealing, merging/compaction; time partitioning and retention

### Evidence
- **Elasticsearch/Lucene:**
  - A *refresh* writes and opens a new segment for search without a full commit. By default this happens roughly once per second ("within 1 second") [E60].
  - A *flush* is a Lucene commit plus a new translog generation [E59].
  - Merges are auto-throttled [E62].
- **Quickwit:**
  - Splits are created on a size or time trigger, then merged by merge factor [E65].
  - An indexer uploads a split, marks it `Staged` in the metastore, and marks it `Published` when the upload finishes [E66].
  - The source checkpoint is updated atomically with publication, giving exactly-once ingestion from Kafka and similar sources [E65].
  - The Janitor handles GC, delete tasks, and retention [E64].
- **Druid:**
  - Segments cover a `segmentGranularity` interval. Recommended size is 300–700 MB, with about 5 million rows as "a good starting point" [E97].
  - Segment IDs encode datasource, interval, version, and partition number [E97].
  - Segments live in deep storage (S3, GCS, Azure, HDFS) and can be queried directly from deep storage, depending on load rules [E99].
  - Rollup merges rows with identical dimensions and truncated timestamps at ingest [E98].
- **Pinot upserts:**
  - A primary-key → location map lives in **heap memory**. `metadataTTL` limits its size, and snapshotting of `validDocIds` is needed to recover it.
  - The input stream must be partitioned by primary key.
  - Out-of-order records are skipped in partial-upsert mode [E95].
- **Cassandra deletes:**
  - Deletes write tombstones that must outlive `gc_grace_seconds`, or deleted data can come back as "zombies" through repair [E53].
  - Reads materialize the tombstones they scan; queries fail at `tombstone_failure_threshold` (default 100,000) [E54].
  - TWCS drops fully expired SSTables whole, which is far more reliable than STCS/LCS for TTL data [E51].
  - ScyllaDB notes that tombstone compaction in partially expired windows adds write amplification [E55].
- **RocksDB FIFO** drops whole files by size or TTL [E46].
- **Tantivy** handles deletes with immutable per-commit "alive bitset" files [E69].

### Analysis
- **Seal triggers:** whichever comes first of rows, bytes, or age (`commit_timeout`), as in Quickwit [E65]. Expected visibility latency is about seal age plus the time to publish to the manifest.
- **Read-your-writes before sealing:** query memtables directly, as Elasticsearch near-real-time search makes refreshed data visible without a commit [E60]. A refresh-like snapshot of the memtable lets DataFusion scan it as an Arrow `MemTable`-style partition.
- **Merge policy:** merge within `(tenant, signal, window)` only, by merge factor F and up to a target size. After the window closes plus a grace period, do one final "optimize" merge that re-sorts, builds indexes, and applies final codecs. Then freeze, as TWCS does.
- **Retention:** delete whole partitions (manifest edit + object DELETE). Per-tenant retention requires per-tenant partitions, or shared segments that are partitioned by tenant *within* the window, with a rewrite when retention differs.
- **Selective deletes** (GDPR, PII redaction): write per-segment delete vectors (alive bitsets or Roaring) referenced from the manifest, and apply them on read. Physically purge on the next merge, or with a targeted rewrite when there is a compliance deadline. Never use tombstones with a grace period: we do not do anti-entropy repair of individual rows, so zombie risk can be avoided by design.
- **Upsert-like needs** (span updates, late span attributes) are rare in OTel. If needed, follow Pinot's pattern of a bounded-TTL key map [E95], scoped to the active window only.

### Implication for our design
- Segment lifecycle: `Open (memtable) → Sealed (local, WAL-covered) → Uploaded (object store, If-None-Match) → Published (manifest CAS) → Merged/Obsolete → GC'd`.
- Retention is O(#partitions) metadata work.
- Deletes are delete vectors plus purge-on-merge.

---

## 7. Object storage: consistency, conditional writes, cost, latency, caching

### Evidence
- **Consistency [E101][E102]:**
  - S3 provides strong read-after-write consistency for PUT and DELETE of objects, including overwrites, and for LIST after a successful write. It has done so since December 2020, at no extra cost.
  - "Updates to a single key are atomic": a concurrent reader sees the old or the new object, never partial data [E102].
  - Concurrent PUTs use last-writer-wins by timestamp.
  - "There is no way to make atomic updates across keys."
  - Bucket configuration changes are eventually consistent [E102].
- **Conditional writes:**
  - `If-None-Match: *` on PutObject and CompleteMultipartUpload became available on 2024-08-20, in general-purpose and directory buckets [E103].
  - `If-Match: <ETag>` became available on 2024-11-25 [E104].
  - On a failed condition S3 returns `412 Precondition Failed`. It can return `409 Conflict` for concurrent conditional operations, and the client should retry [E105]. CopyObject also supports `If-None-Match` [E105].
- **Request rates:** at least 3,500 PUT/COPY/POST/DELETE and 5,500 GET/HEAD requests per second *per partitioned prefix*. Scaling is gradual, with `503 Slow Down` responses in the meantime [E106].
- **Latency guidance:** for requests under 512 KB, "median latencies are often in the tens of milliseconds range". AWS recommends retrying GET/PUT after 2 s, tracking slow requests, and retrying them aggressively on a new connection [E107].
- **Pricing**, us-east-1, from the AWS Price List API with publicationDate 2026-11-09 [E108]:
  - S3 Standard: $0.005 per 1,000 PUT/COPY/POST/LIST. $0.0004 per 1,000 GET and others ($0.004 per 10,000). Storage $0.023/GB-month for the first 50 TB.
  - S3 Express One Zone: $0.00113 per 1,000 PUT-class. $0.00003 per 1,000 GET-class. $0.11/GB-month. Plus $0.0032/GB upload and $0.0006/GB retrieval.
  - The size thresholds above which the Express per-GB charges apply were **not verified** in this pass.
- **S3 Express One Zone:**
  - Single-AZ directory buckets with "consistent single-digit millisecond" access, "up to 10x faster" and "request costs up to 80% lower" than Standard (vendor-reported) [E109].
  - Designed for 99.95% availability within one AZ. Data is not stored redundantly across AZs [E110].
  - Supports appends to existing objects via `x-amz-write-offset-bytes`, up to 10,000 parts per object [E111].
  - Quickwit beta-tested it and speculated about the sources of the latency improvement. That post is speculation by its own label [E68].
- **Systems built on object storage:**
  - **SlateDB:**
    - An embedded LSM that writes its WAL, SSTs, and manifest to object storage through the Rust `object_store` crate [E112][E120].
    - It batches writes to reduce PUT costs and exposes `await_durable()` for when a write is durable in object storage [E112][E114].
    - The manifest is the source of truth. RocksDB's MANIFEST rationale applies: you cannot reconstruct state by listing files [E113].
    - Its manifest RFC uses writer epochs and CAS so that every SST is written exactly once and "zombie writers" are fenced. It discusses CAS emulation for S3, which predates S3 conditional writes [E115].
  - **Neon:**
    - Keeps object storage off the critical path. Compute streams WAL to *safekeepers*, and a commit is acknowledged once a quorum of safekeepers has the WAL.
    - Pageservers materialize pages. Object storage holds long-term immutable history [E116].
  - **WarpStream:**
    - Streams data to S3 directly instead of replicating between AZs. Claims it is 5–10× cheaper than Kafka in the cloud, because inter-zone networking "can be over 80%" of Kafka's infrastructure cost (vendor-reported) [E117].
    - Site metadata lists Confluent as parent organization [E117].
  - **turbopuffer:**
    - One prefix per namespace on object storage, with a WAL where every write adds a new file.
    - A namespace can write "1 WAL entry per second", and concurrent writes are batched into it.
    - Writes are durable in object storage when acknowledged. They report write p50 = 165 ms for 500 kB, cold query p50 = 874 ms, and warm NVMe-cached p50 = 14 ms (vendor-reported).
    - Indexing is asynchronous and unindexed WAL data is still searched exhaustively. Strong consistency is the default, with eventual consistency as an option [E118].
  - **Quickwit:**
    - Quickwit announced on 2025-01-09 that it was joining Datadog and would release a new version under Apache-2.0 [E67].
    - Stores splits on object storage with a per-split "hotcache" so a searcher opens a split in about 60 ms on S3 (vendor-reported) [E64].
    - Searchers are stateless and placed by rendezvous hashing for cache affinity [E64].
  - **Druid** uses deep storage, with historicals as a cache tier [E99].

### Cost and latency analysis
- **PUT cost per GB ingested** = (1 GiB ÷ object size) × $0.000005:
  - 64 KiB objects → 16,384 PUTs → **$0.082/GB**, 3.5× one month of Standard storage ($0.023).
  - 8 MiB objects → 128 PUTs → $0.00064/GB.
  - 64 MiB objects → 16 PUTs → $0.00008/GB.
- **Per-writer flush cadence.**
  - One PUT per second for 30 days = 2.592 M PUTs = **$12.96 per month per writer stream** on Standard.
  - 1,000 tenant streams each flushing every second ≈ $13k/month in PUTs alone. Share objects across tenants, or lengthen flush intervals.
  - On Express the same rate costs $2.93/month per stream in PUTs, plus per-GB upload charges and higher storage cost.
- **Query fetch.**
  - A cold query must fetch the manifest, then the segment footers/indexes, then the data pages: at least 3 dependent round trips at "tens of ms" each [E107], so ~100 ms or more before any data arrives (analysis).
  - The hotcache pattern [E64] (index metadata cached locally, keyed by immutable segment ID) collapses the first two round trips.
  - Parallel byte-range GETs (8–16 MiB) give throughput. GET costs ($0.0004 per 1,000) are minor next to latency.
- **Durability placement options for acknowledged writes:**
  - (a) Local WAL + `fdatasync`. Lowest latency. Not AZ-durable.
  - (b) Replicated WAL quorum in other AZs (Neon safekeepers). Low latency and AZ-durable, but pays cross-AZ traffic [E116][E117].
  - (c) Object-store WAL (SlateDB, turbopuffer, WarpStream). Latency ≈ a PUT (100+ ms Standard, single-digit ms Express [E109]). Cost is driven by batch cadence.
  - (d) S3 Express append [E111] as a lower-latency WAL. It is single-AZ, so it is not region-durable [E110].

### Implication for our design
- **Manifest-as-truth on object storage:**
  - Segments use immutable, content-addressed or ULID names written with `If-None-Match: *`, so they are never overwritten.
  - The manifest is updated by `If-Match` CAS on its ETag, or by writing `manifest/<epoch>-<seq>` with `If-None-Match`. Writer epochs fence zombies, as in SlateDB [E115].
  - Never LIST to discover state.
  - Handle 409 by retrying and 412 by reloading and re-validating [E105].
- **Ingest durability is tiered:** a local WAL by default, with an optional replicated or object-store WAL for AZ durability. Uploaded objects should be about 8–64 MiB. Use multi-tenant shared objects for small tenants.
- **Caching:** add a local NVMe cache of footers, indexes, and hot pages, keyed by immutable segment ID so it never needs invalidation. Route queries by rendezvous hashing [E64].
- Prefix layout must spread request load across prefixes, given the 3,500/5,500 req/s per-prefix guidance [E106].

---

## 8. Multi-tenant isolation, noisy neighbors; query execution, pushdown, vectorization

### Evidence
- **Shuffle sharding:** assigning each customer a random subset of workers shrinks the blast radius. With 8 workers there are 28 possible 2-worker shards [E119].
- **Seastar**, the framework ScyllaDB is built on (the ScyllaDB repository links Seastar as its framework documentation), argues for shared-nothing per-core design to avoid cross-core locking and coordination [E56]. ScyllaDB "service levels" let administrators prioritize workloads [E57].
- **RocksDB**'s write stalls are DB-wide even when only one column family triggers them [E47]. This is an isolation anti-pattern for multi-tenant use.
- **DataFusion memory accounting:**
  - A `MemoryPool` "can be shared by concurrently executing plans, which can be used to control memory usage in a multi-tenant system" [E80].
  - Only operators whose memory grows with input (sort, group-by, join) reserve memory. Batches flowing between operators and `DataSourceExec` are *not* tracked, so DataFusion recommends reserving about 10% headroom [E80].
  - When `try_grow` fails, an operator must spill (aggregates and sorts do) or return an error (e.g., CrossJoin) [E80].
  - Pools [E81]:
    - `GreedyMemoryPool`: first-come first-served.
    - `FairSpillPool`: each spillable reservation gets `(pool_size − unspillable) / num_spillable`.
    - `TrackConsumersPool`: reports the top consumers when allocation fails.
- **DataFusion execution:**
  - Volcano-style pull over async streams: `ExecutionPlan::execute(partition, ctx)` returns a `SendableRecordBatchStream` [E82][E83].
  - Cancellation = dropping the stream. Operators must yield regularly [E82].
  - DataFusion 49.0.0 integrated the Tokio task budget into built-in sources, added an `EnsureCooperative` optimizer rule that wraps non-cooperative custom sources in `CooperativeExec`, and added a `coop` utility module [E83].
- **DataFusion pushdown:**
  - `TableProvider::scan(state, projection, filters, limit)`. Projection is a list of column indices [E78].
  - Per filter, `supports_filters_pushdown` returns:
    - `Exact`: the provider guarantees filtering, so DataFusion drops its own filter.
    - `Inexact`: the provider may return extra rows, so DataFusion re-applies the filter.
    - `Unsupported` [E79].
  - `ExecutionPlan` has `gather_filters_for_pushdown` and `handle_child_pushdown_result` hooks for physical filter pushdown [E82].
  - Dynamic filters push runtime information (e.g., the current TopK threshold or hash-join build-side bounds) into scans; the DataFusion blog reports up to 25× speedups (project-reported) [E87].
- **Vectorization:**
  - MonetDB/X100 showed that vector-at-a-time execution recovers the IPC lost in tuple-at-a-time engines [E11].
  - Kersten et al. compare a vectorized engine with a data-centric compiled engine on the same substrate [E12]. Our reading is that neither dominates across all queries. **(unverified detail: we could not re-extract the per-query conclusions from the PDF in this pass.)**
  - DataFusion is vectorized over Arrow batches [E77].

### Analysis: isolation layers for our design
1. **Admission:** per-tenant token buckets on ingest bytes/s and query concurrency. Excess load is rejected early with 429-style responses rather than queued unboundedly.
2. **Ingest isolation:** per-tenant (or tenant-group) memtables and WAL streams, with backpressure triggers scoped to the tenant. This avoids RocksDB's DB-wide stall [E47].
3. **Placement:** shuffle-shard tenants across ingest and query nodes [E119], with rendezvous hashing for cache affinity [E64].
4. **Query memory:** one DataFusion `RuntimeEnv` per node with a top-level pool. Wrap it in a per-tenant pool (a custom `MemoryPool` that enforces a tenant quota and then delegates to a `FairSpillPool`), with `TrackConsumersPool` for diagnostics [E81]. Size the pool at ~90% of the memory budget [E80].
5. **Query CPU:** a dedicated Tokio runtime (or thread pool) for query execution, separate from ingest and I/O, with per-tenant concurrency caps. Custom scan operators participate in Tokio cooperative budgeting [E83].
6. **Scan limits:** a per-query cap on bytes scanned and segments touched, enforced in our `TableProvider` before execution using manifest statistics.

### Implication for our design (DataFusion integration points)
- **`TableProvider` per (tenant, signal):**
  - `scan()` prunes segments using manifest time ranges, zone maps, filters, and bitmaps, then returns a custom `SegmentScanExec`.
  - `supports_filters_pushdown` returns `Exact` for predicates fully answered by an index (e.g., tenant/time/sort-key ranges, bitmap equality) and `Inexact` for filter-based pruning (Bloom/fuse) [E79].
- **`SegmentScanExec`:**
  - Implements `ExecutionPlan` with partitioning by segment group.
  - Implements the filter-pushdown hooks so dynamic filters (e.g., TopK on timestamp for "latest N logs") reach the scan [E82][E87].
  - Yields cooperatively [E83].
- **If segments are Parquet-compatible:** reuse DataFusion's Parquet source with `ParquetAccessPlan` built from our external indexes [E86] and `RowFilter` late materialization [E85][E88].
- **Cancellation tests:** dropping a query stream must stop I/O and CPU within a bounded time, as tracked by DataFusion's cancellation benchmark [E82].

---

## 9. Metrics-specific storage, trace/log correlation, distributed consistency

### Evidence
- **Series-oriented storage:**
  - Gorilla stores per-series blocks with delta-of-delta timestamps and XOR values, at 1.37 B/point [E20].
  - Prometheus writes 2-hour blocks, a WAL in 128 MB segments, and XOR chunks with per-chunk CRC32C [E121][E122].
- **Columnar metrics:** InfluxDB 3 is "powered by Apache Arrow, DataFusion, and Parquet" with object-storage persistence [E123].
- **Pre-aggregation:** Druid rollup [E98] and Pinot star-tree [E90] trade raw fidelity for aggregate speed.
- **OTel correlation fields:**
  - OTel log records carry optional `TraceId`, `SpanId`, and `TraceFlags` [E124].
  - Metric exemplars carry `trace_id` and `span_id` [E125].
  - OTel metrics support both delta and cumulative temporality [E125].
  - W3C trace-id is 16 bytes [E126].
- **Distributed consistency patterns:**
  - Quickwit: split publication and source checkpoint are committed atomically in the metastore, giving exactly-once ingestion [E65].
  - Druid: immutable segments per interval whose IDs carry a version. Re-indexing allocates a new version ID for the interval's new segments [E97]. Queries see the newest complete version, which acts as interval-level MVCC **(analysis of the mechanism; "overshadowing" semantics not quoted here)**.
  - Neon: WAL quorum on safekeepers defines commit [E116].
  - SlateDB: manifest CAS plus writer-epoch fencing [E115].
  - Pinot: upsert correctness requires the stream to be partitioned by primary key [E95].

### Analysis
**Series vs columnar for metrics.**
- Series-oriented chunks are excellent for "few series, long range" reads, and they compress 1–2 B/point for regular scrapes.
- They degrade under:
  - High churn (short-lived series, e.g., pod-scoped labels). Per-series overheads dominate.
  - Wide queries across many series. Many small chunks must be opened.
- A columnar segment sorted by `(metric_name, series_key_hash, ts)` gets per-series contiguity and DoD/XOR-friendly runs *inside* a columnar layout. It also keeps vectorized cross-series aggregation and a uniform engine (DataFusion) across logs, traces, and metrics.
- Exponential histograms map to nested columns (scale, zero_count, positive/negative offset + bucket arrays).
- **Recommendation:** columnar segments with series-sorted layout plus Gorilla/ALP encodings. Separately, keep an inverted index from labels to series IDs (low/medium cardinality labels) and a series-ID → segment/row-range map.

**Trace/log correlation.**
- Store `trace_id` as `FixedSizeBinary(16)` and `span_id` as `FixedSizeBinary(8)` in all three signals.
- Build per-segment binary fuse filters on `trace_id` for logs and spans.
- For traces, optionally keep a trace-sorted copy or index (trace_id → (segment, row range)) produced at window close, so "get whole trace" costs 1–2 segment reads instead of a scatter over every segment in the window.
- Exemplars give metrics → trace links for free if stored as a nested column.

**Distributed consistency.**
- Telemetry tolerates eventual *visibility*, but not ambiguous *durability*.
- Recommended model:
  - Single writer per shard, enforced by epoch fencing.
  - Immutable segments.
  - Manifest CAS as the linearization point.
  - Snapshot reads: a query pins a manifest version, so GC must respect pinned versions.
  - Exactly-once from external sources (Kafka) via checkpoints stored in the same manifest commit [E65].
- For direct OTLP pushes, idempotency is best-effort. Use client batch IDs where available, and dedup within the active window.

### Implication for our design
- One storage engine and one execution engine for all three signals, with signal-specific sort keys and encodings.
- A cross-signal trace-ID index is a first-class feature.
- Manifest CAS with epoch fencing is the consistency backbone.

---

## 10. Per-system summaries

| System | Storage unit & layout | Write durability | Compaction / lifecycle | Indexes | Key lesson for us |
|---|---|---|---|---|---|
| **Apache Pinot** [E89]–[E95] | Immutable columnar segments; mutable consuming segments for real-time | Stream-sourced (offsets) | Segment replacement; upsert via heap PK map + validDocIds | Sorted, bitmap inverted, range, Lucene text, JSON, Bloom, star-tree | Per-column index menu; star-tree for known aggregates; upsert memory cost is real [E95] |
| **Apache Druid** [E96]–[E100] | Time-chunked, versioned columnar segments (300–700 MB) | Stream/batch tasks; deep storage is the durable copy | Re-index/compaction per interval; drop rules | Dictionary + Roaring/Concise bitmaps per dimension value | Time-chunk + version = simple MVCC; bitmaps for dimensions; rollup option |
| **RocksDB** [E42]–[E49] | LSM: memtable → SST levels | WAL, 32 KiB blocks, CRC32C, group commit, pipelined writes | Leveled / Universal / FIFO; BlobDB KV-separation | Per-SST Bloom filters, block index | WAL format and recovery modes are worth copying; FIFO shows WA=1 for logs; avoid DB-wide stalls |
| **Cassandra** [E50]–[E54] | Commitlog + memtable + immutable SSTables | `periodic` (default, 10 s) vs `batch` fsync | STCS/LCS/TWCS/UCS; tombstones + gc_grace | Partition index, Bloom | TWCS = drop expired windows whole; tombstones are a trap for telemetry |
| **ScyllaDB** [E55]–[E57] | Same model, shared-nothing per core (Seastar) | Same family | STCS/LCS/ICS/TWCS | Same family | Shared-nothing cores; workload prioritization; ICS avoids 2× transient SA |
| **Lucene / Elasticsearch** [E58]–[E63] | Immutable segments: terms dict (FST→trie since 10.3), postings, doc values, BKD points, stored fields | Translog; `request` (default) or `async` 5 s | Refresh (~1 s) / flush / auto-throttled merges | Inverted + BKD + doc values | Hybrid row/column/inverted; logsdb shows sorting + columnar wins for logs (vendor-reported) |
| **Quickwit / Tantivy** [E64]–[E69] | Splits (Tantivy index + hotcache) on object storage | Source checkpoints with exactly-once publish via metastore | Merge by `merge_factor`; Janitor retention | FST term dict, postings, fast fields (bitpacked), doc store | Hotcache + stateless searchers + rendezvous hashing; Staged→Published lifecycle |
| **Apache Parquet** [E70]–[E75] | Row groups → column chunks → pages; footer metadata | n/a (file format) | n/a | Row-group stats, Page Index, SBBF Bloom; Variant shredding | Interop target; ALP/BYTE_STREAM_SPLIT now in spec; page index enables page skipping |
| **Apache Arrow** [E76] | In-memory columnar; validity bitmaps; 64-B alignment | n/a | n/a | n/a | Memtable and execution format; view types for strings |
| **Apache DataFusion** [E77]–[E88] | Execution engine over Arrow | n/a | n/a | Parquet pruning, late materialization, dynamic filters | TableProvider/ExecutionPlan/MemoryPool/coop cancellation are our integration points |
| **S3 / S3 Express** [E101]–[E111] | Objects; Express directory buckets single-AZ | Strong RAW consistency; If-None-Match / If-Match | n/a | n/a | Manifest CAS feasible; request cost and latency dictate object size and caching |
| **SlateDB** [E112]–[E115] | LSM on object storage (WAL SSTs, SSTs, manifest) | Batched object-store WAL; `await_durable` | Compaction in object store | Bloom, block cache, local SST cache | Epoch fencing + CAS manifest; batching to cut PUT cost |
| **Neon** [E116] | Pageserver layers + object-storage history | WAL quorum on safekeepers | Async upload to object storage | n/a | Keep object store off the commit path when latency matters |
| **WarpStream** [E117] | Kafka protocol over S3, stateless agents | Ack after S3 write | n/a | n/a | Cross-AZ traffic cost can dominate; S3-native trades latency for cost (vendor-reported) |
| **turbopuffer** [E118] | Per-namespace prefix; WAL files + async index on S3; NVMe cache | Ack after durable S3 write; ≤1 WAL entry/s per namespace | Async indexing | Search indexes (not studied here) | Unindexed tail searched exhaustively; cold vs warm latency gap (vendor-reported) |

---

## 11. Open questions and unverified items

1. **(unverified)** Whether `fallocate` + zero-filled preallocation lets `fdatasync` avoid journal commits on ext4 and XFS in all cases. Needs benchmark and fault-injection testing.
2. **(unverified)** The thresholds at which S3 Express per-GB upload and retrieval charges apply. Also S3 Standard first-byte latency distributions for 1–16 MiB ranges in our target regions. Measure.
3. **(unverified)** Real-world compression ratios of FSST vs zstd-with-dictionary on OTel log bodies. Benchmark on real corpora (vendor/author numbers only so far [E21][E25]).
4. Custom segment format vs Parquet-with-external-indexes. Decide via ADR after a prototype comparison on read latency, compression, and engineering cost.
5. Trace segment sort order: `trace_id`-sorted vs time-sorted with a trace-ID index. Benchmark trace-assembly latency against time-range scan cost.
6. WAL placement default: local NVMe + fsync vs replicated quorum vs S3 Express append. Depends on the deployment target and its AZ-durability SLA.
