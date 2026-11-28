//! Streaming compaction merge, used for every signal.
//!
//! Segment files are sorted by their signal's sort key, so a merge can stream
//! them instead of decoding, concatenating and sorting everything at once
//! (`merge_segment_files_in_memory`): a k-way merge over batches of each input,
//! writing Parquet row groups as they fill. Memory then scales with the number
//! of inputs times the batch size, not with the total row count.
//!
//! Guarantees, the same as the in-memory merge where they apply:
//!
//! - every input is read once and checked against its manifest CRC32C before
//!   it is decoded (as `segment::read_parquet_verified`), and a Parquet
//!   decoder panic is reported as corruption of that input;
//! - the merge relies on each input being sorted, and checks that as it
//!   consumes each file: every row's key must be >= the previous row's,
//!   within a batch and across batch boundaries (equal keys are valid). An
//!   input out of order fails the merge as corruption of that input, before
//!   the output is published;
//! - the sort key and its semantics are the signal's (`Signal::sort_columns`,
//!   ascending, nulls first), compared through `arrow::row::RowConverter`;
//! - the output uses the segment Parquet writer settings
//!   (`segment::parquet_writer_props`) and durable publication
//!   (`segment::write_atomic_with`);
//! - the trace filter is built from deduplicated 64-bit trace-id hashes
//!   (`segment::trace_filter_from_hashes`); no trace-id strings or rows are
//!   kept for it.
//!
//! Rows with equal sort keys keep input order (the order the picker passes the
//! inputs in), then row order within the input: the merge is stable. The
//! in-memory merge sorts with an unstable sort, so its order within equal keys
//! is unspecified; the rows are the same. Nothing depends on the order of rows
//! with equal keys.

use std::path::{Path, PathBuf};
use std::time::Instant;

use arrow::array::{AsArray, RecordBatch};
use arrow::compute::SortOptions;
use arrow::datatypes::TimestampNanosecondType;
use arrow::row::{OwnedRow, RowConverter, Rows, SortField};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder};
use serde::Serialize;
use vraxelith_model::Signal;
use vraxelith_model::schema::col;

use crate::error::{Error, Result};
use crate::manifest::{SegmentMeta, StreamKey};
use crate::memory::{FILTER_BYTES_PER_TRACE, MergeMemory, Part, merge_decoded_estimate};
use crate::segment::{self, SegmentOptions};

/// Rows per decoded input batch and per output batch (one Parquet row group
/// at the default `max_row_group_rows`).
pub const BATCH_ROWS: usize = 64 * 1024;
/// Sort and deduplicate the pending trace-id hashes once this many collect.
const HASH_COMPACT_AT: usize = 1 << 22;

/// Where the streaming merge spends time and memory.
#[derive(Serialize, Default, Debug, Clone)]
pub struct StreamStats {
    pub crc_read_s: f64,
    pub decode_s: f64,
    pub key_convert_s: f64,
    /// Checking each input's sort order as it is consumed.
    pub order_check_s: f64,
    pub select_s: f64,
    pub interleave_s: f64,
    pub parquet_write_s: f64,
    pub parquet_close_s: f64,
    pub filter_hash_s: f64,
    pub filter_build_write_s: f64,
    pub input_batches: u64,
    pub output_batches: u64,
    pub rows: u64,
    /// Bytes of the input files held (read once for the CRC check, then
    /// decoded from memory, as production does).
    pub input_file_bytes_held: u64,
    /// Largest Arrow memory of the decoded input batches held at once.
    pub max_held_input_arrow_bytes: u64,
    /// Most decoded input batches held at once (current and finished).
    pub max_held_input_batches: u64,
    /// Largest Arrow memory of one output batch.
    pub max_output_batch_arrow_bytes: u64,
    /// Largest in-progress (unflushed row group) size of the Parquet writer.
    pub max_writer_in_progress_bytes: u64,
    /// Largest number of pending trace-id hashes (8 bytes each).
    pub max_pending_hashes: u64,
    pub distinct_trace_ids: u64,
}

struct Cursor {
    reader: ParquetRecordBatchReader,
    path: PathBuf,
    /// Index into `held` of the current batch.
    slot: usize,
    keys: Option<Rows>,
    pos: usize,
    len: usize,
    /// Key of the last row of the previous batch, and rows consumed before
    /// the current batch (for the input order check).
    last_key: Option<OwnedRow>,
    rows_before: u64,
}

/// Check that a newly decoded batch of an input continues its sort order:
/// keys non-decreasing within the batch and from the previous batch's last
/// row. Updates the cursor's last key and row offset.
fn check_input_order(c: &mut Cursor, keys: &Rows) -> Result<()> {
    let n = keys.num_rows();
    if n == 0 {
        return Ok(());
    }
    if let Some(last) = &c.last_key
        && last.row() > keys.row(0)
    {
        return Err(Error::Corruption(format!(
            "{}: rows out of sort order at a batch boundary (row {})",
            c.path.display(),
            c.rows_before
        )));
    }
    for i in 1..n {
        if keys.row(i - 1) > keys.row(i) {
            return Err(Error::Corruption(format!(
                "{}: rows out of sort order (row {})",
                c.path.display(),
                c.rows_before + i as u64
            )));
        }
    }
    c.last_key = Some(keys.row(n - 1).owned());
    c.rows_before += n as u64;
    Ok(())
}

fn timed<T>(acc: &mut f64, f: impl FnOnce() -> T) -> T {
    let t = Instant::now();
    let r = f();
    *acc += t.elapsed().as_secs_f64();
    r
}

pub fn sort_converter(signal: Signal) -> Result<RowConverter> {
    let schema = signal.schema();
    let fields = signal
        .sort_columns()
        .iter()
        .map(|c| {
            let f = schema
                .field_with_name(c)
                .map_err(|e| Error::InvalidArgument(e.to_string()))?;
            Ok(SortField::new_with_options(
                f.data_type().clone(),
                SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(RowConverter::new(fields)?)
}

pub fn sort_keys(conv: &RowConverter, signal: Signal, b: &RecordBatch) -> Result<Rows> {
    let arrays = signal
        .sort_columns()
        .iter()
        .map(|c| {
            b.column_by_name(c)
                .cloned()
                .ok_or_else(|| Error::InvalidArgument(format!("missing sort column {c}")))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(conv.convert_columns(&arrays)?)
}

/// Next batch of a reader; a decoder panic is corruption of that input.
fn next_batch(reader: &mut ParquetRecordBatchReader, path: &Path) -> Result<Option<RecordBatch>> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| reader.next())) {
        Ok(Some(r)) => Ok(Some(r?)),
        Ok(None) => Ok(None),
        Err(_) => Err(Error::Corruption(format!(
            "{}: Parquet decoder panicked",
            path.display()
        ))),
    }
}

/// An input read whole and checked, with its footer's row count and
/// uncompressed size (parsed only after the CRC check).
struct Opened {
    reader: ParquetRecordBatchReader,
    file_bytes: u64,
    rows: u64,
    uncompressed_bytes: u64,
}

/// Read an input whole and check it. With `expected_len` (the manifest's
/// `file_bytes`), a file of any other length is corruption, found before
/// it is read, and at most `expected_len + 1` bytes are ever read (a file
/// growing meanwhile is caught too), so the read stays within what the
/// merge reserved for it.
fn open_verified(
    path: &Path,
    crc: u32,
    expected_len: Option<u64>,
    batch_rows: usize,
) -> Result<Opened> {
    let io = |e| Error::Io {
        path: path.to_path_buf(),
        source: e,
    };
    let data = match expected_len {
        None => std::fs::read(path).map_err(io)?,
        Some(want) => {
            use std::io::Read;
            let len_error = |len: u64| {
                Error::Corruption(format!(
                    "segment {} has {len} bytes, manifest says {want}",
                    path.display()
                ))
            };
            let f = std::fs::File::open(path).map_err(io)?;
            let len = f.metadata().map_err(io)?.len();
            if len != want {
                return Err(len_error(len));
            }
            let mut data = Vec::with_capacity(want as usize);
            f.take(want + 1).read_to_end(&mut data).map_err(io)?;
            if data.len() as u64 != want {
                return Err(len_error(data.len() as u64));
            }
            data
        }
    };
    let bytes = bytes::Bytes::from(data);
    if crc32c::crc32c(&bytes) != crc {
        return Err(Error::Corruption(format!(
            "checksum mismatch in {}",
            path.display()
        )));
    }
    let file_bytes = bytes.len() as u64;
    let (reader, rows, uncompressed_bytes) =
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            ParquetRecordBatchReaderBuilder::try_new(bytes).and_then(|b| {
                let md = b.metadata();
                let rows = md.file_metadata().num_rows().max(0) as u64;
                let unc: i64 = md.row_groups().iter().map(|g| g.total_byte_size()).sum();
                Ok((
                    b.with_batch_size(batch_rows).build()?,
                    rows,
                    unc.max(0) as u64,
                ))
            })
        }))
        .map_err(|_| {
            Error::Corruption(format!("{}: Parquet decoder panicked", path.display()))
        })??;
    Ok(Opened {
        reader,
        file_bytes,
        rows,
        uncompressed_bytes,
    })
}

fn compact_hashes(h: &mut Vec<u64>) {
    h.sort_unstable();
    h.dedup();
}

/// Streaming merge of sorted, CRC-checked input segments into one segment
/// at `dir/rel_dir/{id:016}.parquet` (and `.tfilter`), with the same
/// metadata `merge_segment_files` returns.
#[allow(clippy::too_many_arguments)]
pub fn merge_streaming(
    dir: &Path,
    rel_dir: &str,
    id: u64,
    signal: Signal,
    partition_start: i64,
    inputs: &[(PathBuf, u32)],
    opts: &SegmentOptions,
    level: u32,
    min_seq: u64,
    max_seq: u64,
    batch_rows: usize,
    st: &mut StreamStats,
) -> Result<SegmentMeta> {
    merge_streaming_with(
        dir,
        rel_dir,
        id,
        signal,
        partition_start,
        inputs,
        opts,
        level,
        min_seq,
        max_seq,
        batch_rows,
        st,
        None,
        None,
    )
}

/// `merge_streaming`, with its memory counted against a maintenance memory
/// reservation (`mem`). The compressed inputs are counted by the caller
/// before this reads them. After every input's CRC is checked, the
/// footers give the decoded estimate; each output batch is a checkpoint
/// (measured decoded batches, output batch, writer, sort keys, indices);
/// trace-id hashes are reserved before their vector grows, and the trace
/// filter before it is built. A failed reservation abandons the merge with
/// `Error::ResourceExhausted` and `mem.abandoned` set. With `input_lens`
/// (the manifest's `file_bytes`, one per input), every read is held to that
/// length (`open_verified`).
#[allow(clippy::too_many_arguments)]
pub(crate) fn merge_streaming_with(
    dir: &Path,
    rel_dir: &str,
    id: u64,
    signal: Signal,
    partition_start: i64,
    inputs: &[(PathBuf, u32)],
    opts: &SegmentOptions,
    level: u32,
    min_seq: u64,
    max_seq: u64,
    batch_rows: usize,
    st: &mut StreamStats,
    mut mem: Option<&mut MergeMemory>,
    input_lens: Option<&[u64]>,
) -> Result<SegmentMeta> {
    let schema = signal.schema();
    let conv = sort_converter(signal)?;
    let has_trace_ids = schema.index_of(col::TRACE_ID).is_ok();
    let time_col = signal.time_column();

    // Every input is read and CRC-checked before any footer is parsed or
    // anything is decoded.
    let mut opened = Vec::with_capacity(inputs.len());
    for (i, (p, crc)) in inputs.iter().enumerate() {
        let len = input_lens.map(|l| l[i]);
        let o = timed(&mut st.crc_read_s, || {
            open_verified(p, *crc, len, batch_rows)
        })?;
        st.input_file_bytes_held += o.file_bytes;
        opened.push(o);
    }
    if let Some(m) = mem.as_deref_mut() {
        // This merge's own sizes; the signal-wide hint is not used here.
        let footer_bpr = opened
            .iter()
            .map(|o| o.uncompressed_bytes / o.rows.max(1))
            .max()
            .unwrap_or(0);
        m.footer_bytes_per_row = footer_bpr;
        let rows: Vec<u64> = opened.iter().map(|o| o.rows).collect();
        let bpr = footer_bpr.max(m.bytes_per_row_floor);
        m.set(
            Part::Decoded,
            merge_decoded_estimate(&rows, batch_rows, bpr),
        )?;
    }

    let mut held: Vec<RecordBatch> = Vec::new();
    let mut cursors: Vec<Cursor> = Vec::with_capacity(inputs.len());
    for (o, (p, _)) in opened.into_iter().zip(inputs) {
        let mut reader = o.reader;
        let first = timed(&mut st.decode_s, || next_batch(&mut reader, p))?;
        let mut c = Cursor {
            reader,
            path: p.clone(),
            slot: 0,
            keys: None,
            pos: 0,
            len: 0,
            last_key: None,
            rows_before: 0,
        };
        if let Some(b) = first {
            st.input_batches += 1;
            let keys = timed(&mut st.key_convert_s, || sort_keys(&conv, signal, &b))?;
            timed(&mut st.order_check_s, || check_input_order(&mut c, &keys))?;
            c.keys = Some(keys);
            c.len = b.num_rows();
            c.slot = held.len();
            held.push(b);
        }
        cursors.push(c);
    }
    st.max_held_input_batches = held.len() as u64;

    let mut hashes: Vec<u64> = Vec::new();
    let (mut min_time, mut max_time) = (i64::MAX, i64::MIN);
    let mut rows = 0u64;
    // Output bytes and rows since bytes per row was last measured: it is
    // measured over at least `batch_rows` rows, so the small batches
    // written when an input batch finishes do not inflate it.
    let (mut window_bytes, mut window_rows) = (0u64, 0u64);
    let rel = format!("{rel_dir}/{id:016}.parquet");
    let path = dir.join(&rel);
    let props = segment::parquet_writer_props(signal, opts, &schema)?;
    let t_all = Instant::now();
    let mut other = 0.0f64; // time attributed to named steps inside the loop
    crate::failpoint!("compaction-before-write");
    let written = segment::write_atomic_with(&path, |w| {
        let mut aw = ArrowWriter::try_new(w, schema.clone(), Some(props))?;
        let mut idx: Vec<(usize, usize)> = Vec::with_capacity(batch_rows);
        let mut emit = |held: &mut Vec<RecordBatch>,
                        cursors: &mut [Cursor],
                        idx: &mut Vec<(usize, usize)>,
                        st: &mut StreamStats,
                        other: &mut f64|
         -> Result<()> {
            if idx.is_empty() {
                return Ok(());
            }
            let held_bytes: u64 = held.iter().map(|b| b.get_array_memory_size() as u64).sum();
            st.max_held_input_arrow_bytes = st.max_held_input_arrow_bytes.max(held_bytes);
            st.max_held_input_batches = st.max_held_input_batches.max(held.len() as u64);
            let t = Instant::now();
            let refs: Vec<&RecordBatch> = held.iter().collect();
            let out = arrow::compute::interleave_record_batch(&refs, idx)?;
            let dt = t.elapsed().as_secs_f64();
            st.interleave_s += dt;
            *other += dt;
            let out_bytes = out.get_array_memory_size() as u64;
            st.max_output_batch_arrow_bytes = st.max_output_batch_arrow_bytes.max(out_bytes);
            let ts = out
                .column_by_name(time_col)
                .ok_or_else(|| Error::InvalidArgument("missing time column".into()))?
                .as_primitive::<TimestampNanosecondType>();
            if let (Some(a), Some(b)) = (arrow::compute::min(ts), arrow::compute::max(ts)) {
                min_time = min_time.min(a);
                max_time = max_time.max(b);
            }
            if has_trace_ids {
                let t = Instant::now();
                if let Some(c) = out.column_by_name(col::TRACE_ID) {
                    // Reserve before the vector grows (exact: 8 bytes each).
                    let need = hashes.len() + c.len();
                    if need > hashes.capacity() {
                        let cap = need.max(hashes.capacity() * 2);
                        if let Some(m) = mem.as_deref_mut() {
                            m.set(Part::Hashes, cap as u64 * 8)?;
                        }
                        hashes.reserve_exact(cap - hashes.len());
                    }
                    hashes.extend(
                        c.as_string::<i32>()
                            .iter()
                            .flatten()
                            .map(segment::trace_id_hash),
                    );
                }
                if hashes.len() >= HASH_COMPACT_AT {
                    compact_hashes(&mut hashes);
                }
                st.max_pending_hashes = st.max_pending_hashes.max(hashes.len() as u64);
                let dt = t.elapsed().as_secs_f64();
                st.filter_hash_s += dt;
                *other += dt;
            }
            rows += out.num_rows() as u64;
            st.output_batches += 1;
            let t = Instant::now();
            aw.write(&out)?;
            let dt = t.elapsed().as_secs_f64();
            st.parquet_write_s += dt;
            *other += dt;
            st.max_writer_in_progress_bytes = st
                .max_writer_in_progress_bytes
                .max(aw.in_progress_size() as u64);
            if let Some(m) = mem.as_deref_mut() {
                // Checkpoint (and abandon point): what the decoded part
                // holds now.
                let keys: u64 = cursors
                    .iter()
                    .filter_map(|c| c.keys.as_ref())
                    .map(|k| k.size() as u64)
                    .sum();
                let decoded = held_bytes
                    + out_bytes
                    + aw.in_progress_size() as u64
                    + keys
                    + (idx.capacity() * std::mem::size_of::<(usize, usize)>()) as u64;
                m.checkpoint(decoded, out_bytes)?;
                window_bytes += out_bytes;
                window_rows += out.num_rows() as u64;
                if window_rows >= batch_rows as u64 {
                    m.note_output(window_bytes, window_rows);
                    (window_bytes, window_rows) = (0, 0);
                }
            }
            drop(out);
            idx.clear();
            // Keep only each cursor's current batch.
            let mut kept = Vec::with_capacity(cursors.len());
            for c in cursors.iter_mut().filter(|c| c.keys.is_some()) {
                let b = held[c.slot].clone();
                c.slot = kept.len();
                kept.push(b);
            }
            *held = kept;
            Ok(())
        };
        loop {
            // Smallest current key; strict comparison keeps ties in input
            // order (stable merge).
            let mut best: Option<usize> = None;
            for (i, c) in cursors.iter().enumerate() {
                let Some(k) = &c.keys else { continue };
                match best {
                    None => best = Some(i),
                    Some(b) => {
                        let bc = &cursors[b];
                        if k.row(c.pos) < bc.keys.as_ref().expect("current").row(bc.pos) {
                            best = Some(i);
                        }
                    }
                }
            }
            let Some(b) = best else { break };
            let c = &mut cursors[b];
            idx.push((c.slot, c.pos));
            c.pos += 1;
            if c.pos == c.len {
                // The batch is finished: write out the pending rows (some
                // point into it) so it is dropped before its replacement is
                // decoded. Held batches then never exceed one per input.
                cursors[b].keys = None;
                emit(&mut held, &mut cursors, &mut idx, st, &mut other)?;
                let c = &mut cursors[b];
                let t = Instant::now();
                let next = next_batch(&mut c.reader, &c.path)?;
                let dt = t.elapsed().as_secs_f64();
                st.decode_s += dt;
                other += dt;
                if let Some(nb) = next {
                    st.input_batches += 1;
                    let t = Instant::now();
                    let keys = sort_keys(&conv, signal, &nb)?;
                    let dt = t.elapsed().as_secs_f64();
                    st.key_convert_s += dt;
                    other += dt;
                    let t = Instant::now();
                    check_input_order(c, &keys)?;
                    let dt = t.elapsed().as_secs_f64();
                    st.order_check_s += dt;
                    other += dt;
                    c.keys = Some(keys);
                    c.len = nb.num_rows();
                    c.pos = 0;
                    c.slot = held.len();
                    held.push(nb);
                    st.max_held_input_batches = st.max_held_input_batches.max(held.len() as u64);
                }
            }
            if idx.len() == batch_rows {
                emit(&mut held, &mut cursors, &mut idx, st, &mut other)?;
            }
        }
        emit(&mut held, &mut cursors, &mut idx, st, &mut other)?;
        drop(held);
        let t = Instant::now();
        aw.close()?;
        let dt = t.elapsed().as_secs_f64();
        st.parquet_close_s += dt;
        other += dt;
        Ok(())
    })?;
    // Selection = loop time not spent in the named steps (includes the
    // close's file sync and rename, which `parquet_close_s` excludes).
    st.select_s = (t_all.elapsed().as_secs_f64() - other).max(0.0);
    st.rows = rows;
    if let Some(m) = mem.as_deref_mut()
        && m.measured_bytes_per_row == 0
    {
        // Less than one window in all: the whole output.
        m.note_output(window_bytes, window_rows);
    }

    let t = Instant::now();
    compact_hashes(&mut hashes);
    st.distinct_trace_ids = hashes.len() as u64;
    let (trace_filter_path, trace_filter_crc32c) = if hashes.is_empty() {
        (None, None)
    } else {
        if let Some(m) = mem {
            m.set(Part::Filter, hashes.len() as u64 * FILTER_BYTES_PER_TRACE)?;
        }
        let bytes = segment::trace_filter_from_hashes(&hashes)?;
        drop(hashes);
        let frel = format!("{rel_dir}/{id:016}.tfilter");
        let w = segment::write_trace_filter(&bytes, &dir.join(&frel))?;
        (Some(frel), Some(w.crc32c))
    };
    st.filter_build_write_s += t.elapsed().as_secs_f64();
    if rows == 0 {
        (min_time, max_time) = (0, 0);
    }
    Ok(SegmentMeta {
        id,
        stream: StreamKey::new(String::new(), signal),
        partition_start,
        min_time,
        max_time,
        rows,
        file_bytes: written.bytes,
        file_crc32c: written.crc32c,
        path: rel,
        trace_filter_path,
        trace_filter_crc32c,
        level,
        created_ms: 0,
        min_seq,
        max_seq,
        schema_version: vraxelith_model::SCHEMA_VERSION,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::{MergePhase, merge_segment_files, merge_segment_files_in_memory};
    use arrow::array::Array;
    use vraxelith_model::{convert_logs, convert_metrics, convert_spans, synth};

    const BASE: u64 = 1_700_000_000_000_000_000;

    fn scratch() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        for sub in ["in", "a", "b"] {
            std::fs::create_dir_all(d.path().join(sub)).unwrap();
        }
        d
    }

    fn logs(seed: u64, rows: usize, base: u64, span_ns: u64) -> RecordBatch {
        convert_logs(&synth::logs_request(seed, 1, rows, base, span_ns), 0)
            .unwrap()
            .batch
    }

    fn service(b: &RecordBatch) -> String {
        b.column_by_name("service_name")
            .unwrap()
            .as_string::<i32>()
            .value(0)
            .to_string()
    }

    fn bodies(b: &RecordBatch) -> Vec<String> {
        b.column_by_name("body")
            .unwrap()
            .as_string::<i32>()
            .iter()
            .map(|v| v.unwrap_or("").to_string())
            .collect()
    }

    fn read_all(path: &Path) -> RecordBatch {
        let bs = segment::read_parquet(path).unwrap();
        arrow::compute::concat_batches(&Signal::Logs.schema(), &bs).unwrap()
    }

    /// Sorted encodings of every full row (all columns): equal multisets mean
    /// the same rows and values with the same multiplicities.
    fn multiset(b: &RecordBatch) -> Vec<Vec<u8>> {
        let full = RowConverter::new(
            b.schema()
                .fields()
                .iter()
                .map(|f| SortField::new(f.data_type().clone()))
                .collect(),
        )
        .unwrap();
        let mut v: Vec<Vec<u8>> = full
            .convert_columns(b.columns())
            .unwrap()
            .iter()
            .map(|r| r.as_ref().to_vec())
            .collect();
        v.sort();
        v
    }

    fn assert_sorted(b: &RecordBatch) {
        let conv = sort_converter(Signal::Logs).unwrap();
        let k = sort_keys(&conv, Signal::Logs, b).unwrap();
        assert!((1..b.num_rows()).all(|i| k.row(i - 1) <= k.row(i)));
    }

    fn assert_filter_has_all_ids(dir: &Path, meta: &SegmentMeta) {
        let f = segment::TraceFilter::load(
            &dir.join(meta.trace_filter_path.as_ref().unwrap()),
            meta.trace_filter_crc32c,
        )
        .unwrap();
        let out = read_all(&dir.join(&meta.path));
        let ids = out.column_by_name("trace_id").unwrap().as_string::<i32>();
        assert!(ids.null_count() < ids.len());
        assert!(ids.iter().flatten().all(|id| f.may_contain(id)));
    }

    /// Write each batch, sorted, as an input segment.
    fn write_inputs(dir: &Path, parts: &[RecordBatch]) -> Vec<(PathBuf, u32)> {
        parts
            .iter()
            .enumerate()
            .map(|(i, part)| {
                let sorted = segment::sort_batch(Signal::Logs, part).unwrap();
                let p = dir.join(format!("in/{i}.parquet"));
                let w =
                    segment::write_parquet(Signal::Logs, &sorted, &p, &SegmentOptions::default())
                        .unwrap();
                (p, w.crc32c)
            })
            .collect()
    }

    fn concat(parts: &[RecordBatch]) -> RecordBatch {
        arrow::compute::concat_batches(&Signal::Logs.schema(), parts).unwrap()
    }

    fn stream(dir: &Path, inputs: &[(PathBuf, u32)], batch_rows: usize) -> Result<SegmentMeta> {
        merge_streaming(
            dir,
            "a",
            1,
            Signal::Logs,
            0,
            inputs,
            &SegmentOptions::default(),
            1,
            0,
            0,
            batch_rows,
            &mut StreamStats::default(),
        )
    }

    fn in_memory(dir: &Path, inputs: &[(PathBuf, u32)]) -> SegmentMeta {
        merge_segment_files_in_memory(
            dir,
            "b",
            1,
            Signal::Logs,
            0,
            inputs,
            &SegmentOptions::default(),
            1,
            0,
            0,
            &mut |_: MergePhase<'_>| {},
        )
        .unwrap()
    }

    /// Equal sort keys with different payloads, split across inputs: both
    /// merges keep every row; the streaming merge orders them by input, then
    /// by row within the input (the in-memory merge's order is unspecified).
    #[test]
    fn equal_keys_with_different_payloads_keep_every_row_in_input_order() {
        let d = scratch();
        // span_ns = 1: every row of the request has the same timestamp and
        // service, so the request is one group of equal keys.
        let tie = logs(7, 6, BASE, 1);
        assert_eq!(
            bodies(&tie)
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            6,
            "the tied rows have different payloads"
        );
        // Rows of the same service before and after the tied timestamp.
        let around = (8..)
            .map(|seed| logs(seed, 6, BASE - 5, 10))
            .find(|b| service(b) == service(&tie))
            .unwrap();
        let inputs = write_inputs(
            d.path(),
            &[
                concat(&[tie.slice(0, 3), around.slice(0, 3)]),
                concat(&[tie.slice(3, 3), around.slice(3, 3)]),
            ],
        );
        // Expected order: the inputs in order, then a stable sort by key.
        let all = concat(&inputs.iter().map(|(p, _)| read_all(p)).collect::<Vec<_>>());
        let conv = sort_converter(Signal::Logs).unwrap();
        let keys = sort_keys(&conv, Signal::Logs, &all).unwrap();
        let mut order: Vec<usize> = (0..all.num_rows()).collect();
        order.sort_by(|x, y| keys.row(*x).cmp(&keys.row(*y)));
        let want: Vec<String> = order.iter().map(|i| bodies(&all)[*i].clone()).collect();

        let ms = stream(d.path(), &inputs, 4).unwrap();
        let mp = in_memory(d.path(), &inputs);
        let s_out = read_all(&d.path().join(&ms.path));
        let p_out = read_all(&d.path().join(&mp.path));
        assert_eq!(ms.rows, 12);
        assert_eq!(bodies(&s_out), want, "streaming merge is stable");
        assert_eq!(
            multiset(&s_out),
            multiset(&all),
            "streaming keeps every row"
        );
        assert_eq!(
            multiset(&p_out),
            multiset(&all),
            "in-memory keeps every row"
        );
        for (out, meta) in [(&s_out, &ms), (&p_out, &mp)] {
            assert_sorted(out);
            assert_filter_has_all_ids(d.path(), meta);
        }
    }

    /// Exact duplicate rows, within one input and across inputs, keep their
    /// multiplicity, through `merge_segment_files` (the engine's entry point)
    /// as well as with small batches.
    #[test]
    fn duplicate_rows_keep_their_multiplicity() {
        let d = scratch();
        let a = logs(1, 40, BASE, 1_000_000);
        let b = logs(2, 40, BASE, 1_000_000);
        // `a` twice in the first input; its first ten rows again in the second.
        let inputs = write_inputs(
            d.path(),
            &[
                concat(&[a.clone(), a.clone()]),
                concat(&[b.clone(), a.slice(0, 10)]),
            ],
        );
        let all = concat(&[a.clone(), a.clone(), b, a.slice(0, 10)]);
        let ms = stream(d.path(), &inputs, 7).unwrap();
        let me = merge_segment_files(
            d.path(),
            "b",
            1,
            Signal::Logs,
            0,
            &inputs,
            &SegmentOptions::default(),
            1,
            0,
            0,
            &mut |_: MergePhase<'_>| {},
        )
        .unwrap();
        for meta in [&ms, &me] {
            let out = read_all(&d.path().join(&meta.path));
            assert_eq!(out.num_rows(), 130);
            assert_eq!(multiset(&out), multiset(&all));
            assert_sorted(&out);
            assert_filter_has_all_ids(d.path(), meta);
        }
        assert!(me.created_ms > 0);
    }

    /// Inputs whose batches finish together (round-robin rows of one sorted
    /// batch, with exact duplicates and equal-key groups across batch
    /// boundaries): each finished batch is released before its replacement
    /// is decoded, so at most one batch per input is held, and every row,
    /// its multiplicity and the stable order survive the boundaries.
    #[test]
    fn finished_input_batches_are_released_before_their_replacements_load() {
        const K: usize = 4;
        const B: usize = 8;
        let d = scratch();
        // One service and 120 rows over 10 ns: groups of equal keys with
        // different payloads; the first 40 rows again as exact duplicates.
        let a = logs(3, 120, BASE, 10);
        let all = segment::sort_batch(Signal::Logs, &concat(&[a.clone(), a.slice(0, 40)])).unwrap();
        let parts: Vec<RecordBatch> = (0..K)
            .map(|j| {
                let take = arrow::array::UInt32Array::from_iter_values(
                    (j..all.num_rows()).step_by(K).map(|i| i as u32),
                );
                arrow::compute::take_record_batch(&all, &take).unwrap()
            })
            .collect();
        let inputs = write_inputs(d.path(), &parts);
        let read: Vec<RecordBatch> = inputs.iter().map(|(p, _)| read_all(p)).collect();
        let conv = sort_converter(Signal::Logs).unwrap();
        assert!(
            read.iter().all(|b| {
                let k = sort_keys(&conv, Signal::Logs, b).unwrap();
                (B..b.num_rows())
                    .step_by(B)
                    .any(|i| k.row(i - 1) == k.row(i))
            }),
            "every input has an equal-key group across a batch boundary"
        );
        // Expected: the inputs in order, then a stable sort by key.
        let cat = concat(&read);
        let keys = sort_keys(&conv, Signal::Logs, &cat).unwrap();
        let mut order: Vec<usize> = (0..cat.num_rows()).collect();
        order.sort_by(|x, y| keys.row(*x).cmp(&keys.row(*y)));
        let full = RowConverter::new(
            cat.schema()
                .fields()
                .iter()
                .map(|f| SortField::new(f.data_type().clone()))
                .collect(),
        )
        .unwrap();
        let enc = |b: &RecordBatch| -> Vec<Vec<u8>> {
            full.convert_columns(b.columns())
                .unwrap()
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect()
        };
        let cat_rows = enc(&cat);
        let want: Vec<Vec<u8>> = order.iter().map(|&i| cat_rows[i].clone()).collect();

        let mut st = StreamStats::default();
        let meta = merge_streaming(
            d.path(),
            "a",
            1,
            Signal::Logs,
            0,
            &inputs,
            &SegmentOptions::default(),
            1,
            0,
            0,
            B,
            &mut st,
        )
        .unwrap();
        assert_eq!(st.input_batches, (all.num_rows() / B) as u64);
        assert!(
            st.max_held_input_batches <= K as u64,
            "held {} input batches for {K} inputs",
            st.max_held_input_batches
        );
        let out = read_all(&d.path().join(&meta.path));
        assert_eq!((meta.rows, out.num_rows()), (160, 160));
        assert_eq!(enc(&out), want, "every row, in stable order");
        assert_eq!(multiset(&out), multiset(&all), "duplicates kept");
        assert_eq!(
            multiset(&out).windows(2).filter(|w| w[0] == w[1]).count(),
            40
        );
        assert_sorted(&out);
        assert_filter_has_all_ids(d.path(), &meta);
    }

    fn metrics(seed: u64) -> RecordBatch {
        convert_metrics(&synth::metrics_request(seed, 3, 40, BASE, 1_000_000_000), 0)
            .unwrap()
            .batch
    }

    fn read_metrics(path: &Path) -> RecordBatch {
        let bs = segment::read_parquet(path).unwrap();
        arrow::compute::concat_batches(&Signal::Metrics.schema(), &bs).unwrap()
    }

    fn concat_metrics(parts: &[RecordBatch]) -> RecordBatch {
        arrow::compute::concat_batches(&Signal::Metrics.schema(), parts).unwrap()
    }

    /// Metrics through `merge_segment_files` (the engine's entry point):
    /// points with the same sort key `(metric_name, series_id, timestamp)`
    /// and different values sit in different inputs, and exact duplicates
    /// repeat within and across inputs. The merge streams, keeps every row
    /// with its multiplicity, orders ties by input then row (stable), and
    /// the same holds with batches small enough to split tie groups.
    #[test]
    fn metrics_equal_keys_and_duplicates_keep_every_row_through_merge_segment_files() {
        let d = scratch();
        let a = metrics(0);
        let conv = sort_converter(Signal::Metrics).unwrap();
        let keys = |b: &RecordBatch| -> Vec<Vec<u8>> {
            sort_keys(&conv, Signal::Metrics, b)
                .unwrap()
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect()
        };
        // Another request with the same series and timestamps (the same
        // resource), whose gauge values and histogram buckets differ.
        let b = (1..).map(metrics).find(|b| keys(b) == keys(&a)).unwrap();
        assert_ne!(multiset(&a), multiset(&b), "same keys, different values");
        let opts = SegmentOptions::default();
        let parts = [
            concat_metrics(&[a.clone(), a.slice(0, 30)]),
            b.clone(),
            concat_metrics(&[a.slice(0, 60), b.slice(100, 20)]),
        ];
        let inputs: Vec<(PathBuf, u32)> = parts
            .iter()
            .enumerate()
            .map(|(i, part)| {
                let sorted = segment::sort_batch(Signal::Metrics, part).unwrap();
                let p = d.path().join(format!("in/{i}.parquet"));
                let w = segment::write_parquet(Signal::Metrics, &sorted, &p, &opts).unwrap();
                (p, w.crc32c)
            })
            .collect();
        let all = concat_metrics(
            &inputs
                .iter()
                .map(|(p, _)| read_metrics(p))
                .collect::<Vec<_>>(),
        );
        // Expected order: the inputs in order, then a stable sort by key.
        let all_keys = sort_keys(&conv, Signal::Metrics, &all).unwrap();
        let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
        order.sort_by(|x, y| all_keys.row(*x as usize).cmp(&all_keys.row(*y as usize)));
        let want = arrow::compute::take_record_batch(&all, &arrow::array::UInt32Array::from(order))
            .unwrap();

        let mut streamed = false;
        let me = merge_segment_files(
            d.path(),
            "b",
            1,
            Signal::Metrics,
            0,
            &inputs,
            &opts,
            1,
            0,
            0,
            &mut |p: MergePhase<'_>| streamed |= matches!(p, MergePhase::Streamed(_)),
        )
        .unwrap();
        assert!(streamed, "metrics merges stream");
        let mut small = merge_streaming(
            d.path(),
            "a",
            1,
            Signal::Metrics,
            0,
            &inputs,
            &opts,
            1,
            0,
            0,
            7,
            &mut StreamStats::default(),
        )
        .unwrap();
        small.created_ms = me.created_ms;
        for meta in [&me, &small] {
            let out = read_metrics(&d.path().join(&meta.path));
            assert_eq!(meta.rows, all.num_rows() as u64);
            assert_eq!(out.num_rows(), all.num_rows());
            assert_eq!(multiset(&out), multiset(&all), "every row and duplicate");
            assert_eq!(
                multiset(&out).windows(2).filter(|w| w[0] == w[1]).count(),
                multiset(&all).windows(2).filter(|w| w[0] == w[1]).count()
            );
            assert_eq!(out, want, "sorted; ties in input order");
            assert!(meta.trace_filter_path.is_none());
        }
        // The equal-key groups really hold different values.
        let out = read_metrics(&d.path().join(&me.path));
        let k = keys(&out);
        let full = multiset_rows(&out);
        assert!(
            (1..out.num_rows()).any(|i| k[i] == k[i - 1] && full[i] != full[i - 1]),
            "some equal-key rows differ"
        );
    }

    /// Spans through `merge_segment_files` (the engine's entry point). Every
    /// trace is split across inputs; the second input holds, for every span
    /// of the first, a span with the same sort key `(trace_id, start_time)`
    /// but a different span id, attributes, events and links; exact
    /// duplicates repeat within and across inputs. The merge streams, keeps
    /// every row with its multiplicity, orders ties by input then row, and
    /// writes a trace filter containing every input trace id; looking a
    /// trace up (filter, then scan) returns exactly its input spans, events
    /// and links. The same holds with batches small enough to split ties.
    #[test]
    fn spans_split_traces_equal_keys_and_duplicates_through_merge_segment_files() {
        use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
        use opentelemetry_proto::tonic::trace::v1::span;
        let d = scratch();
        let (base, ids) = synth::traces_request(11, 6, 4, BASE, 1_000_000_000);
        // Same trace ids and start times, different payloads.
        let mut variant = base.clone();
        let mut n = 0u8;
        for rs in &mut variant.resource_spans {
            for ss in &mut rs.scope_spans {
                for sp in &mut ss.spans {
                    n = n.wrapping_add(1);
                    sp.span_id = vec![0xee, n, 0, 0, 0, 0, 0, 1];
                    sp.attributes.push(KeyValue {
                        key: "variant".into(),
                        value: Some(AnyValue {
                            value: Some(any_value::Value::IntValue(i64::from(n))),
                        }),
                        ..Default::default()
                    });
                    sp.events.push(span::Event {
                        time_unix_nano: sp.start_time_unix_nano + 5,
                        name: format!("variant-{n}"),
                        ..Default::default()
                    });
                    sp.links.push(span::Link {
                        trace_id: vec![n; 16],
                        span_id: vec![n; 8],
                        ..Default::default()
                    });
                }
            }
        }
        let a = convert_spans(&base, 0).unwrap().batch;
        let b = convert_spans(&variant, 0).unwrap().batch;
        let schema = Signal::Traces.schema();
        let cat = |p: &[RecordBatch]| arrow::compute::concat_batches(&schema, p).unwrap();
        let opts = SegmentOptions::default();
        let parts = [cat(&[a.clone(), a.slice(0, 5)]), b.clone(), a.clone()];
        let inputs: Vec<(PathBuf, u32)> = parts
            .iter()
            .enumerate()
            .map(|(i, part)| {
                let sorted = segment::sort_batch(Signal::Traces, part).unwrap();
                let p = d.path().join(format!("in/{i}.parquet"));
                let w = segment::write_parquet(Signal::Traces, &sorted, &p, &opts).unwrap();
                (p, w.crc32c)
            })
            .collect();
        let read = |p: &Path| cat(&segment::read_parquet(p).unwrap());
        let all = cat(&inputs.iter().map(|(p, _)| read(p)).collect::<Vec<_>>());
        let conv = sort_converter(Signal::Traces).unwrap();
        let keys = sort_keys(&conv, Signal::Traces, &all).unwrap();
        let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
        order.sort_by(|x, y| keys.row(*x as usize).cmp(&keys.row(*y as usize)));
        let want = arrow::compute::take_record_batch(&all, &arrow::array::UInt32Array::from(order))
            .unwrap();
        // Rows of one trace: full-row encodings, events, links.
        let trace = |batch: &RecordBatch, id: &str| -> (Vec<Vec<u8>>, usize, usize) {
            let col = batch.column_by_name("trace_id").unwrap().as_string::<i32>();
            let mask: arrow::array::BooleanArray =
                col.iter().map(|v| Some(v == Some(id))).collect();
            let sel = arrow::compute::filter_record_batch(batch, &mask).unwrap();
            let len = |name: &str| {
                let l = sel.column_by_name(name).unwrap().as_list::<i32>();
                (0..l.len()).map(|i| l.value_length(i) as usize).sum()
            };
            (multiset(&sel), len("events"), len("links"))
        };

        let mut streamed = false;
        let me = merge_segment_files(
            d.path(),
            "b",
            1,
            Signal::Traces,
            0,
            &inputs,
            &opts,
            1,
            0,
            0,
            &mut |p: MergePhase<'_>| streamed |= matches!(p, MergePhase::Streamed(_)),
        )
        .unwrap();
        assert!(streamed, "spans merges stream");
        let small = merge_streaming(
            d.path(),
            "a",
            1,
            Signal::Traces,
            0,
            &inputs,
            &opts,
            1,
            0,
            0,
            3,
            &mut StreamStats::default(),
        )
        .unwrap();
        for meta in [&me, &small] {
            let out = read(&d.path().join(&meta.path));
            assert_eq!(meta.rows, all.num_rows() as u64);
            assert_eq!(multiset(&out), multiset(&all), "every row and duplicate");
            assert_eq!(out, want, "sorted; ties in input order");
            let f = segment::TraceFilter::load(
                &d.path().join(meta.trace_filter_path.as_ref().unwrap()),
                meta.trace_filter_crc32c,
            )
            .unwrap();
            let in_ids = all.column_by_name("trace_id").unwrap().as_string::<i32>();
            assert!(in_ids.iter().flatten().all(|id| f.may_contain(id)));
            for raw in &ids {
                let id: String = raw.iter().map(|b| format!("{b:02x}")).collect();
                assert!(f.may_contain(&id));
                let (got, ev, ln) = trace(&out, &id);
                let (exp, ev_in, ln_in) = trace(&all, &id);
                // 4 spans in each of the three inputs, plus any duplicated.
                assert!(exp.len() >= 12, "{id}: split across all inputs");
                assert_eq!(got, exp, "the trace's spans, events and links");
                assert_eq!((ev, ln), (ev_in, ln_in));
                assert!(ev >= 4 && ln >= 4, "variant spans carry events and links");
            }
        }
        // Equal-key groups really hold different spans.
        let out = read(&d.path().join(&me.path));
        let k = sort_keys(&conv, Signal::Traces, &out).unwrap();
        let full = multiset_rows(&out);
        assert!((1..out.num_rows()).any(|i| k.row(i) == k.row(i - 1) && full[i] != full[i - 1]));
    }

    /// Full-row encodings in row order (not sorted).
    fn multiset_rows(b: &RecordBatch) -> Vec<Vec<u8>> {
        let full = RowConverter::new(
            b.schema()
                .fields()
                .iter()
                .map(|f| SortField::new(f.data_type().clone()))
                .collect(),
        )
        .unwrap();
        full.convert_columns(b.columns())
            .unwrap()
            .iter()
            .map(|r| r.as_ref().to_vec())
            .collect()
    }

    /// A corrupt input is refused before decoding, as in the in-memory merge.
    #[test]
    fn input_checksum_mismatch_is_corruption() {
        let d = scratch();
        let inputs = write_inputs(d.path(), &[logs(1, 5, BASE, 100)]);
        let bad = [(inputs[0].0.clone(), inputs[0].1 ^ 1)];
        assert!(matches!(
            stream(d.path(), &bad, 4),
            Err(Error::Corruption(_))
        ));
        assert!(!d.path().join("a/0000000000000001.parquet").exists());
    }

    /// Inputs with a valid CRC but rows out of sort order, at a batch
    /// boundary and within a batch: the merge fails as corruption naming the
    /// input, nothing is published at the output path, and the inputs are
    /// unchanged.
    #[test]
    fn input_out_of_sort_order_is_corruption() {
        for boundary in [true, false] {
            let d = scratch();
            let sorted =
                segment::sort_batch(Signal::Logs, &logs(3, 8, BASE, 1_000_000_000)).unwrap();
            let bad = if boundary {
                // Each 4-row batch is sorted; the second starts below the
                // first's last row.
                concat(&[sorted.slice(4, 4), sorted.slice(0, 4)])
            } else {
                let idx = arrow::array::UInt32Array::from(vec![0, 2, 1, 3, 4, 5, 6, 7]);
                arrow::compute::take_record_batch(&sorted, &idx).unwrap()
            };
            let good = segment::sort_batch(Signal::Logs, &logs(4, 8, BASE, 1_000_000_000)).unwrap();
            let opts = SegmentOptions::default();
            let mut inputs = Vec::new();
            for (i, b) in [good, bad].iter().enumerate() {
                // Written as is (not re-sorted), with a valid CRC.
                let p = d.path().join(format!("in/{i}.parquet"));
                let w = segment::write_parquet(Signal::Logs, b, &p, &opts).unwrap();
                inputs.push((p, w.crc32c));
            }
            match stream(d.path(), &inputs, 4) {
                Err(Error::Corruption(m)) => {
                    assert!(m.contains("out of sort order"), "{m}");
                    assert_eq!(m.contains("batch boundary"), boundary, "{m}");
                    assert!(m.contains("1.parquet"), "names the bad input: {m}");
                }
                other => panic!("expected corruption, got {:?}", other.map(|m| m.rows)),
            }
            assert!(!d.path().join("a/0000000000000001.parquet").exists());
            assert!(!d.path().join("a/0000000000000001.tfilter").exists());
            for (p, crc) in &inputs {
                assert_eq!(crc32c::crc32c(&std::fs::read(p).unwrap()), *crc);
            }
        }
    }
}
