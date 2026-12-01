//! Immutable segment files.
//!
//! A segment is a Parquet file holding rows of one stream (tenant, signal)
//! from one time partition, sorted by the signal's sort key (see
//! [`Signal::sort_columns`]). Segments that contain trace ids also get a
//! sidecar *trace filter*: a binary fuse filter (Graf & Lemire, 2022) over the
//! 64-bit xxh3 hashes of the distinct trace ids, so trace-by-id lookups can
//! skip segments without opening their Parquet footer.
//!
//! Both files are written to a temporary name, fsynced, then renamed into
//! place, and the containing directory is fsynced, before the manifest that
//! references them is published.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::{AsArray, RecordBatch, UInt32Array};
use arrow::compute::{
    SortColumn, SortOptions, concat_batches, lexsort_to_indices, take_record_batch,
};
use arrow::datatypes::TimestampNanosecondType;
use parquet::arrow::ArrowSchemaConverter;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::SortingColumn;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use vraxelith_model::Signal;
use vraxelith_model::schema::col;
use xorf::{BinaryFuse8, BinaryFuse8Ref, DmaSerializable, Filter, FilterRef};

use crate::error::{Error, Result};
use crate::manifest::sync_dir;

/// Tunables for segment encoding.
#[derive(Debug, Clone)]
pub struct SegmentOptions {
    pub zstd_level: i32,
    pub max_row_group_rows: usize,
    pub data_page_rows: usize,
    /// Write Parquet split-block bloom filters for id columns.
    pub parquet_bloom_filters: bool,
}

impl Default for SegmentOptions {
    fn default() -> Self {
        Self {
            zstd_level: 3,
            max_row_group_rows: 64 * 1024,
            data_page_rows: 8 * 1024,
            parquet_bloom_filters: true,
        }
    }
}

pub fn trace_id_hash(hex_trace_id: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(hex_trace_id.as_bytes())
}

/// Sort a batch by the signal's sort key.
pub fn sort_batch(signal: Signal, batch: &RecordBatch) -> Result<RecordBatch> {
    if batch.num_rows() <= 1 {
        return Ok(batch.clone());
    }
    let cols: Vec<SortColumn> = signal
        .sort_columns()
        .iter()
        .map(|name| {
            let values = batch
                .column_by_name(name)
                .ok_or_else(|| Error::InvalidArgument(format!("missing sort column {name}")))?
                .clone();
            Ok(SortColumn {
                values,
                options: Some(SortOptions {
                    descending: false,
                    nulls_first: true,
                }),
            })
        })
        .collect::<Result<_>>()?;
    let idx = lexsort_to_indices(&cols, None)?;
    Ok(take_record_batch(batch, &idx)?)
}

/// Split a batch into time partitions of `partition_ns` nanoseconds.
pub fn split_by_partition(
    signal: Signal,
    batch: &RecordBatch,
    partition_ns: i64,
) -> Result<BTreeMap<i64, RecordBatch>> {
    let ts = batch
        .column_by_name(signal.time_column())
        .ok_or_else(|| Error::InvalidArgument("missing time column".into()))?
        .as_primitive::<TimestampNanosecondType>();
    let mut groups: BTreeMap<i64, Vec<u32>> = BTreeMap::new();
    for (i, t) in ts.values().iter().enumerate() {
        groups
            .entry(t.div_euclid(partition_ns) * partition_ns)
            .or_default()
            .push(i as u32);
    }
    if groups.len() == 1 {
        let (k, _) = groups.pop_first().expect("one group");
        return Ok(BTreeMap::from([(k, batch.clone())]));
    }
    groups
        .into_iter()
        .map(|(k, rows)| Ok((k, take_record_batch(batch, &UInt32Array::from(rows))?)))
        .collect()
}

pub fn time_bounds(signal: Signal, batch: &RecordBatch) -> Option<(i64, i64)> {
    let ts = batch
        .column_by_name(signal.time_column())?
        .as_primitive::<TimestampNanosecondType>();
    let min = arrow::compute::min(ts)?;
    let max = arrow::compute::max(ts)?;
    Some((min, max))
}

/// Parquet key-value metadata key holding the table schema version
/// (`vraxelith_model::SCHEMA_VERSION`), for external readers and `verify`.
pub const SCHEMA_VERSION_KEY: &str = "vraxelith.schema_version";

/// The Parquet writer settings used for segments (ADR-0003).
pub fn parquet_writer_props(
    signal: Signal,
    opts: &SegmentOptions,
    schema: &arrow::datatypes::Schema,
) -> Result<WriterProperties> {
    let sorting = sorting_columns(signal, schema)?;
    let mut b = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(opts.zstd_level)?))
        .set_max_row_group_row_count(Some(opts.max_row_group_rows))
        .set_data_page_row_count_limit(opts.data_page_rows)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_sorting_columns(Some(sorting))
        .set_created_by(format!("vraxelith {}", env!("CARGO_PKG_VERSION")))
        .set_key_value_metadata(Some(vec![parquet::file::metadata::KeyValue::new(
            SCHEMA_VERSION_KEY.to_string(),
            vraxelith_model::SCHEMA_VERSION.to_string(),
        )]));
    if opts.parquet_bloom_filters {
        for c in [col::TRACE_ID, col::SPAN_ID] {
            if schema.index_of(c).is_ok() {
                b = b.set_column_bloom_filter_enabled(ColumnPath::from(c), true);
            }
        }
    }
    Ok(b.build())
}

/// The signal's sort key (`Signal::sort_columns`, ascending, nulls first, as
/// `sort_batch` and the streaming merge order rows) as Parquet sorting
/// columns. `SortingColumn::column_idx` is a leaf-column index in the
/// Parquet schema, which `ArrowWriter` derives from `schema` with the same
/// converter (`coerce_types` off, the writer default). Nested fields before
/// a key (attribute maps, lists) add leaves, so a top-level Arrow position
/// would name a different column.
fn sorting_columns(
    signal: Signal,
    schema: &arrow::datatypes::Schema,
) -> Result<Vec<SortingColumn>> {
    let leaves = ArrowSchemaConverter::new().convert(schema)?;
    signal
        .sort_columns()
        .iter()
        .map(|name| {
            let idx = leaves
                .columns()
                .iter()
                .position(|c| c.path().parts() == [*name])
                .ok_or_else(|| {
                    Error::InvalidArgument(format!(
                        "sort column {name} is not a top-level leaf of the {signal} schema"
                    ))
                })?;
            Ok(SortingColumn {
                column_idx: idx as i32,
                descending: false,
                nulls_first: true,
            })
        })
        .collect()
}

/// `Write` adapter that tracks CRC32C and length of everything written.
struct CrcWriter<W: Write> {
    inner: W,
    crc: u32,
    len: u64,
}

impl<W: Write> Write for CrcWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        // Fault injection: fail this write after pushing everything written
        // so far to the file, leaving a partial temporary file (a short
        // write). `N*off->return(enospc)` lets N writes through first.
        #[cfg(feature = "failpoints")]
        fail::fail_point!("segment-partial-write", |msg: Option<String>| {
            self.inner.flush()?;
            Err(crate::injected_io_error("injected partial write", msg))
        });
        let n = self.inner.write(buf)?;
        self.crc = crc32c::crc32c_append(self.crc, &buf[..n]);
        self.len += n as u64;
        Ok(n)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

pub struct WrittenFile {
    pub bytes: u64,
    pub crc32c: u32,
}

fn tmp_path(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".tmp");
    PathBuf::from(s)
}

/// Write `data` produced by `f` to `path` atomically and durably.
fn write_atomic(
    path: &Path,
    f: impl FnOnce(&mut CrcWriter<BufWriter<File>>) -> Result<()>,
) -> Result<WrittenFile> {
    let tmp = tmp_path(path);
    let file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&tmp)
        .map_err(|e| Error::io(&tmp, e))?;
    let mut w = CrcWriter {
        inner: BufWriter::with_capacity(1 << 20, file),
        crc: 0,
        len: 0,
    };
    f(&mut w)?;
    w.flush().map_err(|e| Error::io(&tmp, e))?;
    let (crc, len) = (w.crc, w.len);
    let file = w
        .inner
        .into_inner()
        .map_err(|e| Error::io(&tmp, e.into_error()))?;
    crate::failpoint!("segment-before-sync");
    file.sync_all().map_err(|e| Error::io(&tmp, e))?;
    drop(file);
    fs::rename(&tmp, path).map_err(|e| Error::io(path, e))?;
    if let Some(dir) = path.parent() {
        sync_dir(dir)?;
    }
    Ok(WrittenFile {
        bytes: len,
        crc32c: crc,
    })
}

/// Write `bytes` to `path` with the same durable publication as segments:
/// CRC32C, temp file, fsync, rename, parent-directory fsync.
pub fn write_bytes_atomic(path: &Path, bytes: &[u8]) -> Result<WrittenFile> {
    write_atomic(path, |w| w.write_all(bytes).map_err(|e| Error::io(path, e)))
}

/// Durable publication with a caller-supplied encoder streaming into the
/// file, as [`write_parquet`] does. Used by the format benchmark.
pub fn write_atomic_with(
    path: &Path,
    f: impl FnOnce(&mut (dyn Write + Send)) -> Result<()>,
) -> Result<WrittenFile> {
    write_atomic(path, |w| f(w))
}

/// Write a sorted batch as a Parquet segment at `path`.
pub fn write_parquet(
    signal: Signal,
    batch: &RecordBatch,
    path: &Path,
    opts: &SegmentOptions,
) -> Result<WrittenFile> {
    let props = parquet_writer_props(signal, opts, batch.schema_ref())?;
    write_atomic(path, |w| {
        let mut aw = ArrowWriter::try_new(w, batch.schema(), Some(props))?;
        aw.write(batch)?;
        aw.close()?;
        Ok(())
    })
}

const FILTER_MAGIC: &[u8; 8] = b"VRXTFLT1";

/// Build the trace-id filter for a batch, if it has any non-null trace ids.
pub fn build_trace_filter(batch: &RecordBatch) -> Result<Option<Vec<u8>>> {
    let Some(col) = batch.column_by_name(col::TRACE_ID) else {
        return Ok(None);
    };
    let ids = col.as_string::<i32>();
    let mut hashes: Vec<u64> = ids.iter().flatten().map(trace_id_hash).collect();
    hashes.sort_unstable();
    hashes.dedup();
    if hashes.is_empty() {
        return Ok(None);
    }
    trace_filter_from_hashes(&hashes).map(Some)
}

/// Trace-filter file bytes for distinct trace-id hashes (`trace_id_hash`),
/// sorted ascending.
pub(crate) fn trace_filter_from_hashes(hashes: &[u64]) -> Result<Vec<u8>> {
    let f = BinaryFuse8::try_from(hashes)
        .map_err(|e| Error::InvalidArgument(format!("building trace filter: {e}")))?;
    let mut out = Vec::with_capacity(8 + 4 + BinaryFuse8::DESCRIPTOR_LEN + f.fingerprints.len());
    out.extend_from_slice(FILTER_MAGIC);
    out.extend_from_slice(&(BinaryFuse8::DESCRIPTOR_LEN as u32).to_le_bytes());
    let mut desc = vec![0u8; BinaryFuse8::DESCRIPTOR_LEN];
    f.dma_copy_descriptor_to(&mut desc);
    out.extend_from_slice(&desc);
    out.extend_from_slice(f.dma_fingerprints());
    Ok(out)
}

pub fn write_trace_filter(bytes: &[u8], path: &Path) -> Result<WrittenFile> {
    write_bytes_atomic(path, bytes)
}

/// A loaded trace-id filter.
#[derive(Debug)]
pub struct TraceFilter {
    bytes: Vec<u8>,
    desc_len: usize,
}

impl TraceFilter {
    pub fn load(path: &Path, expected_crc: Option<u32>) -> Result<Self> {
        let bytes = fs::read(path).map_err(|e| Error::io(path, e))?;
        if let Some(crc) = expected_crc
            && crc32c::crc32c(&bytes) != crc
        {
            return Err(Error::Corruption(format!(
                "trace filter checksum mismatch: {}",
                path.display()
            )));
        }
        Self::from_bytes(bytes).map_err(|m| Error::Corruption(format!("{}: {m}", path.display())))
    }

    pub fn from_bytes(bytes: Vec<u8>) -> std::result::Result<Self, &'static str> {
        if bytes.len() < 12 || &bytes[..8] != FILTER_MAGIC {
            return Err("bad trace filter header");
        }
        let desc_len = u32::from_le_bytes(bytes[8..12].try_into().expect("4 bytes")) as usize;
        if desc_len != BinaryFuse8::DESCRIPTOR_LEN || bytes.len() < 12 + desc_len {
            return Err("bad trace filter descriptor");
        }
        // Lookups index the fingerprints with positions derived from the
        // descriptor (seed u64, segment_length, segment_length_mask,
        // segment_count_length, all u32 LE). The writer always produces a
        // power-of-two segment length, its mask, a whole number (at least one)
        // of segments and exactly two extra segments of fingerprints;
        // anything else could index out of bounds.
        let d = &bytes[12..12 + desc_len];
        let u = |at: usize| u32::from_le_bytes(d[at..at + 4].try_into().expect("4 bytes"));
        let (len, mask, count_len) = (u(8), u(12), u(16));
        let fingerprints = (bytes.len() - 12 - desc_len) as u64;
        let consistent = len.is_power_of_two()
            && mask == len - 1
            && count_len >= len
            && count_len % len == 0
            && u64::from(count_len) + 2 * u64::from(len) == fingerprints
            && fingerprints <= u64::from(u32::MAX);
        if !consistent {
            return Err("trace filter descriptor does not match its fingerprints");
        }
        Ok(Self { bytes, desc_len })
    }

    pub fn may_contain(&self, hex_trace_id: &str) -> bool {
        let f = BinaryFuse8Ref::from_dma(
            &self.bytes[12..12 + self.desc_len],
            &self.bytes[12 + self.desc_len..],
        );
        f.contains(&trace_id_hash(hex_trace_id))
    }

    pub fn size_bytes(&self) -> usize {
        self.bytes.len()
    }
}

/// Decode a whole segment without checking its CRC32C (tests and fuzzing;
/// production reads check the manifest CRC first).
///
/// The Parquet decoder can panic on some malformed files instead of
/// returning an error (found by fuzzing, PLAN step 3); such a panic is
/// reported as corruption of this file.
pub fn read_parquet(path: &Path) -> Result<Vec<RecordBatch>> {
    let file = File::open(path).map_err(|e| Error::io(path, e))?;
    decode_parquet(path, file)
}

/// Decode a segment from an already-open file, such as one checked by
/// [`verify_open_file`]. Decoding the checked `File` rather than reopening
/// the path guarantees that the check covered these bytes.
pub fn read_parquet_from(file: File, path: &Path) -> Result<Vec<RecordBatch>> {
    decode_parquet(path, file)
}

/// Read a whole segment after checking it against the CRC32C recorded in the
/// manifest, reading the file once. Used by compaction, which would otherwise
/// rewrite undetected corruption into a new segment with a valid checksum.
pub fn read_parquet_verified(path: &Path, expected_crc: u32) -> Result<Vec<RecordBatch>> {
    let bytes = bytes::Bytes::from(fs::read(path).map_err(|e| Error::io(path, e))?);
    if crc32c::crc32c(&bytes) != expected_crc {
        return Err(Error::Corruption(format!(
            "checksum mismatch in {}",
            path.display()
        )));
    }
    decode_parquet(path, bytes)
}

fn decode_parquet<R: parquet::file::reader::ChunkReader + 'static>(
    path: &Path,
    input: R,
) -> Result<Vec<RecordBatch>> {
    let decode = || -> Result<Vec<RecordBatch>> {
        let reader = ParquetRecordBatchReaderBuilder::try_new(input)?
            .with_batch_size(64 * 1024)
            .build()?;
        reader
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(Into::into)
    };
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(decode)).unwrap_or_else(|p| {
        let msg = p
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| p.downcast_ref::<&str>().copied())
            .unwrap_or("unknown panic");
        Err(Error::Corruption(format!(
            "{}: Parquet decoder panicked: {msg}",
            path.display()
        )))
    })
}

/// Check an already-open segment file against its manifest length and
/// CRC32C, reading it through `file` with positioned reads (the descriptor's
/// offset is not used, so the same `File` can serve reads afterwards).
pub fn verify_open_file(
    file: &File,
    path: &Path,
    expected_len: u64,
    expected_crc: u32,
) -> Result<()> {
    use std::os::unix::fs::FileExt;
    let mut buf = vec![0u8; 1 << 20];
    let mut crc = 0u32;
    let mut len = 0u64;
    loop {
        let n = file
            .read_at(&mut buf, len)
            .map_err(|e| Error::io(path, e))?;
        if n == 0 {
            break;
        }
        crc = crc32c::crc32c_append(crc, &buf[..n]);
        len += n as u64;
        if len > expected_len {
            break;
        }
    }
    if len != expected_len {
        return Err(Error::Corruption(format!(
            "{} has {}{len} bytes, manifest says {expected_len}",
            path.display(),
            if len > expected_len { "more than " } else { "" }
        )));
    }
    if crc != expected_crc {
        return Err(Error::Corruption(format!(
            "checksum mismatch in {}",
            path.display()
        )));
    }
    Ok(())
}

pub fn concat(signal: Signal, batches: &[RecordBatch]) -> Result<RecordBatch> {
    Ok(concat_batches(&signal.schema(), batches)?)
}

pub fn batch_bytes(b: &RecordBatch) -> usize {
    b.get_array_memory_size()
}

pub type SharedBatch = Arc<RecordBatch>;

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Array;
    use vraxelith_model::{convert_spans, synth};

    #[test]
    fn trace_filter_has_no_false_negatives() {
        let (req, ids) = synth::traces_request(1, 500, 3, 1_000, 1_000_000);
        let b = convert_spans(&req, 0).unwrap().batch;
        let bytes = build_trace_filter(&b).unwrap().unwrap();
        let f = TraceFilter::from_bytes(bytes).unwrap();
        for id in &ids {
            assert!(f.may_contain(&vraxelith_model::hex_lower(id)));
        }
        let fp = (0..10_000)
            .filter(|i| f.may_contain(&format!("{i:032x}")))
            .count();
        assert!(fp < 100, "false positive count {fp}");
    }

    /// Fuzzer findings (PLAN step 3, `trace_filter` target): well-framed
    /// filters whose descriptor addresses fingerprints beyond the array were
    /// accepted, and the first lookup panicked (index out of bounds). The
    /// second has a consistent array size but no whole segment.
    #[test]
    fn trace_filter_with_a_descriptor_beyond_its_fingerprints_is_rejected() {
        let found: [&[u8]; 2] = [
            include_bytes!("../tests/fixtures/fuzz/trace_filter-descriptor-out-of-range.tfilter"),
            include_bytes!("../tests/fixtures/fuzz/trace_filter-zero-segments.tfilter"),
        ];
        for f in found {
            assert!(TraceFilter::from_bytes(f.to_vec()).is_err());
        }

        // A real filter with each descriptor field corrupted.
        let (req, _) = synth::traces_request(3, 50, 2, 1_000, 1_000_000);
        let b = convert_spans(&req, 0).unwrap().batch;
        let good = build_trace_filter(&b).unwrap().unwrap();
        assert!(TraceFilter::from_bytes(good.clone()).is_ok());
        let field = |at: usize, v: u32| {
            let mut x = good.clone();
            x[12 + at..12 + at + 4].copy_from_slice(&v.to_le_bytes());
            x
        };
        for (at, v) in [(8, 3), (8, 1 << 30), (12, 0), (16, u32::MAX), (16, 4)] {
            assert!(
                TraceFilter::from_bytes(field(at, v)).is_err(),
                "offset {at} value {v}"
            );
        }
        // Truncated or extended fingerprint arrays.
        assert!(TraceFilter::from_bytes(good[..good.len() - 1].to_vec()).is_err());
        let mut longer = good.clone();
        longer.push(0);
        assert!(TraceFilter::from_bytes(longer).is_err());
    }

    /// Fuzzer finding (PLAN step 3, `segment_parquet` target): a corrupt
    /// segment made the Parquet decoder panic ("Not all children array length
    /// are the same!" in parquet 59.3.2). Compaction reads segments without a
    /// CRC check and turned the panic into a fatal engine error; the decoder
    /// panic must surface as corruption instead.
    #[test]
    fn parquet_decoder_panic_is_reported_as_corruption() {
        let found =
            include_bytes!("../tests/fixtures/fuzz/segment_parquet-map-child-lengths.parquet");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("0000000000000001.parquet");
        std::fs::write(&path, found).unwrap();
        match read_parquet(&path) {
            Err(Error::Corruption(m)) => assert!(m.contains("0000000000000001.parquet"), "{m}"),
            other => panic!("expected a corruption error, got {other:?}"),
        }
    }

    #[test]
    fn sort_and_partition() {
        let (req, _) = synth::traces_request(2, 100, 2, 0, 10_000);
        let b = convert_spans(&req, 0).unwrap().batch;
        let parts = split_by_partition(Signal::Traces, &b, 2_500).unwrap();
        assert!(parts.len() > 1);
        assert_eq!(
            parts.values().map(|p| p.num_rows()).sum::<usize>(),
            b.num_rows()
        );
        for (start, p) in &parts {
            let (lo, hi) = time_bounds(Signal::Traces, p).unwrap();
            assert!(lo >= *start && hi < start + 2_500);
            let s = sort_batch(Signal::Traces, p).unwrap();
            let t = s.column_by_name("trace_id").unwrap().as_string::<i32>();
            assert!((1..t.len()).all(|i| t.value(i - 1) <= t.value(i)));
        }
    }
}
