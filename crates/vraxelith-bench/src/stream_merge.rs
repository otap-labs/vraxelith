//! Benchmark-only streaming compaction merge (PLAN step 12, R-28/R-36).
//!
//! The production merge (`vraxelith_storage::merge_segment_files`) decodes
//! every input whole, concatenates, sorts the concatenation and writes it.
//! Segment files are already sorted by the signal's sort key, so a merge can
//! instead stream them: a k-way merge over batches of each input, writing
//! Parquet row groups as they fill. This module does that, with the same
//! guarantees as production where they apply:
//!
//! - every input is read once and checked against its manifest CRC32C before
//!   it is decoded (as `segment::read_parquet_verified`), and a Parquet
//!   decoder panic is reported as corruption of that input;
//! - the merge relies on each input being sorted, so it checks that as it
//!   consumes each file: every row's key must be >= the previous row's,
//!   within a batch and across batch boundaries (equal keys are valid). An
//!   input out of order is reported as corruption of that input, before
//!   the output is published;
//! - the sort key and its semantics are production's
//!   (`Signal::sort_columns`, ascending, nulls first), compared through
//!   `arrow::row::RowConverter`;
//! - the output uses production's Parquet writer settings
//!   (`segment::parquet_writer_props`) and durable publication
//!   (`segment::write_atomic_with`);
//! - the trace filter has production's file format and hash
//!   (`segment::trace_id_hash`), built from deduplicated 64-bit hashes; no
//!   trace-id strings or rows are kept for it.
//!
//! Ties (equal sort keys) are resolved by input order, then by row order
//! within the input: the merge is stable. Production sorts with an
//! unstable sort, so the relative order of rows with equal keys may differ
//! between the two; the rows are the same.
//!
//! Not production code: nothing in the engine calls this.

#![allow(dead_code)]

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
use vraxelith_storage::{Error, Result, SegmentMeta, SegmentOptions, StreamKey, segment};
use xorf::{BinaryFuse8, DmaSerializable};

/// Production's trace-filter header (`segment.rs`, `FILTER_MAGIC`).
const FILTER_MAGIC: &[u8; 8] = b"VRXTFLT1";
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

fn open_verified(
    path: &Path,
    crc: u32,
    batch_rows: usize,
) -> Result<(ParquetRecordBatchReader, u64)> {
    let bytes = bytes::Bytes::from(std::fs::read(path).map_err(|e| Error::Io {
        path: path.to_path_buf(),
        source: e,
    })?);
    if crc32c::crc32c(&bytes) != crc {
        return Err(Error::Corruption(format!(
            "checksum mismatch in {}",
            path.display()
        )));
    }
    let n = bytes.len() as u64;
    let reader = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        ParquetRecordBatchReaderBuilder::try_new(bytes)
            .and_then(|b| b.with_batch_size(batch_rows).build())
    }))
    .map_err(|_| Error::Corruption(format!("{}: Parquet decoder panicked", path.display())))??;
    Ok((reader, n))
}

/// Production's trace-filter file bytes for a set of distinct hashes.
pub fn trace_filter_bytes(hashes: &[u64]) -> Result<Vec<u8>> {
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
    let schema = signal.schema();
    let conv = sort_converter(signal)?;
    let has_trace_ids = schema.index_of(col::TRACE_ID).is_ok();
    let time_col = signal.time_column();

    let mut held: Vec<RecordBatch> = Vec::new();
    let mut cursors: Vec<Cursor> = Vec::with_capacity(inputs.len());
    for (p, crc) in inputs {
        let (mut reader, n) = timed(&mut st.crc_read_s, || open_verified(p, *crc, batch_rows))?;
        st.input_file_bytes_held += n;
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

    let mut hashes: Vec<u64> = Vec::new();
    let (mut min_time, mut max_time) = (i64::MAX, i64::MIN);
    let mut rows = 0u64;
    let rel = format!("{rel_dir}/{id:016}.parquet");
    let path = dir.join(&rel);
    let props = segment::parquet_writer_props(signal, opts, &schema)?;
    let t_all = Instant::now();
    let mut other = 0.0f64; // time attributed to named steps inside the loop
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
            let t = Instant::now();
            let refs: Vec<&RecordBatch> = held.iter().collect();
            let out = arrow::compute::interleave_record_batch(&refs, idx)?;
            let dt = t.elapsed().as_secs_f64();
            st.interleave_s += dt;
            *other += dt;
            st.max_output_batch_arrow_bytes = st
                .max_output_batch_arrow_bytes
                .max(out.get_array_memory_size() as u64);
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
                let t = Instant::now();
                let next = next_batch(&mut c.reader, &c.path)?;
                let dt = t.elapsed().as_secs_f64();
                st.decode_s += dt;
                other += dt;
                match next {
                    Some(nb) => {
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
                    }
                    None => c.keys = None,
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

    let t = Instant::now();
    compact_hashes(&mut hashes);
    st.distinct_trace_ids = hashes.len() as u64;
    let (trace_filter_path, trace_filter_crc32c) = if hashes.is_empty() {
        (None, None)
    } else {
        let bytes = trace_filter_bytes(&hashes)?;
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
    use arrow::array::Array;
    use vraxelith_model::{convert_logs, synth};
    use vraxelith_storage::{MergePhase, merge_segment_files};

    const BASE: u64 = 1_700_000_000_000_000_000;

    fn scratch(name: &str) -> PathBuf {
        let d = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/stream-merge-tests")
            .join(name);
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(d.join("in")).unwrap();
        std::fs::create_dir_all(d.join("a")).unwrap();
        std::fs::create_dir_all(d.join("b")).unwrap();
        d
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

    /// Equal sort keys with different payloads across and within inputs:
    /// both merges keep every row; the streaming merge orders ties by input,
    /// then by row within the input; production's order is unspecified.
    #[test]
    fn ties_keep_every_row_and_streaming_is_stable() {
        let d = scratch("ties");
        // All rows of a request share one service; span_ns = 1 gives every
        // row the same timestamp, so the whole request is one tie group.
        let tie = convert_logs(&synth::logs_request(7, 1, 6, BASE, 1), 0)
            .unwrap()
            .batch;
        let svc = tie
            .column_by_name("service_name")
            .unwrap()
            .as_string::<i32>()
            .value(0)
            .to_string();
        // Rows of the same service (another seed) before and after the tie
        // timestamp.
        let around = (8..)
            .map(|seed| {
                convert_logs(&synth::logs_request(seed, 1, 6, BASE - 5, 10), 0)
                    .unwrap()
                    .batch
            })
            .find(|b| {
                b.column_by_name("service_name")
                    .unwrap()
                    .as_string::<i32>()
                    .value(0)
                    == svc
            })
            .unwrap();
        assert_eq!(
            around
                .column_by_name("service_name")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            svc
        );
        let a =
            arrow::compute::concat_batches(&tie.schema(), &[tie.slice(0, 3), around.slice(0, 3)])
                .unwrap();
        let b =
            arrow::compute::concat_batches(&tie.schema(), &[tie.slice(3, 3), around.slice(3, 3)])
                .unwrap();
        let mut inputs = Vec::new();
        let mut expected_order = Vec::new();
        for (i, part) in [a, b].iter().enumerate() {
            let sorted = segment::sort_batch(Signal::Logs, part).unwrap();
            let p = d.join(format!("in/{i}.parquet"));
            let w = segment::write_parquet(Signal::Logs, &sorted, &p, &SegmentOptions::default())
                .unwrap();
            inputs.push((p.clone(), w.crc32c));
            expected_order.push(read_all(&p));
        }
        // Expected stable order: inputs in order, then a stable sort by key.
        let all = arrow::compute::concat_batches(&tie.schema(), &expected_order).unwrap();
        let conv = sort_converter(Signal::Logs).unwrap();
        let keys = sort_keys(&conv, Signal::Logs, &all).unwrap();
        let mut order: Vec<usize> = (0..all.num_rows()).collect();
        order.sort_by(|x, y| keys.row(*x).cmp(&keys.row(*y)));
        let want: Vec<String> = order.iter().map(|i| bodies(&all)[*i].clone()).collect();

        let opts = SegmentOptions::default();
        let mut st = StreamStats::default();
        let ms = merge_streaming(
            &d,
            "a",
            1,
            Signal::Logs,
            0,
            &inputs,
            &opts,
            1,
            0,
            0,
            4,
            &mut st,
        )
        .unwrap();
        let mp = merge_segment_files(
            &d,
            "b",
            1,
            Signal::Logs,
            0,
            &inputs,
            &opts,
            1,
            0,
            0,
            &mut |_: MergePhase<'_>| {},
        )
        .unwrap();
        let s_out = read_all(&d.join(&ms.path));
        let p_out = read_all(&d.join(&mp.path));
        assert_eq!(ms.rows, 12);
        assert_eq!(bodies(&s_out), want, "streaming merge is stable");
        // Same full rows (every column, multiplicity counted) in both
        // outputs and the inputs.
        let full = RowConverter::new(
            Signal::Logs
                .schema()
                .fields()
                .iter()
                .map(|f| SortField::new(f.data_type().clone()))
                .collect(),
        )
        .unwrap();
        let multiset = |b: &RecordBatch| {
            let mut v: Vec<Vec<u8>> = full
                .convert_columns(b.columns())
                .unwrap()
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect();
            v.sort();
            v
        };
        assert_eq!(
            multiset(&s_out),
            multiset(&all),
            "streaming keeps every row"
        );
        assert_eq!(
            multiset(&p_out),
            multiset(&all),
            "production keeps every row"
        );
        eprintln!(
            "tie fixture: production output order equals the stable (input) order: {}",
            bodies(&p_out) == want
        );
        eprintln!(
            "  stable order:     {:?}",
            want.iter()
                .map(|b| &b[..b.len().min(40)])
                .collect::<Vec<_>>()
        );
        eprintln!(
            "  production order: {:?}",
            bodies(&p_out)
                .iter()
                .map(|b| &b[..b.len().min(40)])
                .collect::<Vec<_>>()
        );
        let tie_bodies: std::collections::BTreeSet<String> = bodies(&tie).into_iter().collect();
        assert_eq!(tie_bodies.len(), 6, "tie rows have differing payloads");
        // Both outputs sorted by key.
        for out in [&s_out, &p_out] {
            let k = sort_keys(&conv, Signal::Logs, out).unwrap();
            assert!((1..out.num_rows()).all(|i| k.row(i - 1) <= k.row(i)));
        }
        // Trace filters (production format) contain every trace id.
        for meta in [&ms, &mp] {
            let f = vraxelith_storage::TraceFilter::load(
                &d.join(meta.trace_filter_path.as_ref().unwrap()),
                meta.trace_filter_crc32c,
            )
            .unwrap();
            let out = read_all(&d.join(&meta.path));
            let ids = out.column_by_name("trace_id").unwrap().as_string::<i32>();
            assert!(ids.null_count() < ids.len());
            assert!(ids.iter().flatten().all(|id| f.may_contain(id)));
        }
        let _ = std::fs::remove_dir_all(&d);
    }

    /// A corrupt input is refused before decoding, as in production.
    #[test]
    fn input_checksum_mismatch_is_corruption() {
        let d = scratch("crc");
        let b = convert_logs(&synth::logs_request(1, 1, 5, BASE, 100), 0)
            .unwrap()
            .batch;
        let p = d.join("in/0.parquet");
        let w = segment::write_parquet(
            Signal::Logs,
            &segment::sort_batch(Signal::Logs, &b).unwrap(),
            &p,
            &SegmentOptions::default(),
        )
        .unwrap();
        let mut st = StreamStats::default();
        let r = merge_streaming(
            &d,
            "a",
            1,
            Signal::Logs,
            0,
            &[(p, w.crc32c ^ 1)],
            &SegmentOptions::default(),
            1,
            0,
            0,
            4,
            &mut st,
        );
        assert!(matches!(r, Err(Error::Corruption(_))));
        let _ = std::fs::remove_dir_all(&d);
    }

    /// Inputs with a valid CRC but rows out of sort order, at a batch
    /// boundary and within a batch: the merge fails as corruption, nothing
    /// is published at the output path, and the inputs are unchanged.
    #[test]
    fn input_out_of_sort_order_is_corruption() {
        for (case, boundary) in [("boundary", true), ("within", false)] {
            let d = scratch(&format!("order-{case}"));
            let opts = SegmentOptions::default();
            let sorted = segment::sort_batch(
                Signal::Logs,
                &convert_logs(&synth::logs_request(3, 1, 8, BASE, 1_000_000_000), 0)
                    .unwrap()
                    .batch,
            )
            .unwrap();
            let bad = if boundary {
                // Each 4-row batch is sorted; the second starts below the
                // first's last row.
                arrow::compute::concat_batches(
                    &sorted.schema(),
                    &[sorted.slice(4, 4), sorted.slice(0, 4)],
                )
                .unwrap()
            } else {
                let idx = arrow::array::UInt32Array::from(vec![0, 2, 1, 3, 4, 5, 6, 7]);
                arrow::compute::take_record_batch(&sorted, &idx).unwrap()
            };
            let good = segment::sort_batch(
                Signal::Logs,
                &convert_logs(&synth::logs_request(4, 1, 8, BASE, 1_000_000_000), 0)
                    .unwrap()
                    .batch,
            )
            .unwrap();
            let mut inputs = Vec::new();
            for (i, b) in [good, bad].iter().enumerate() {
                let p = d.join(format!("in/{i}.parquet"));
                let w = segment::write_parquet(Signal::Logs, b, &p, &opts).unwrap();
                inputs.push((p, w.crc32c));
            }
            let mut st = StreamStats::default();
            let r = merge_streaming(
                &d,
                "a",
                1,
                Signal::Logs,
                0,
                &inputs,
                &opts,
                1,
                0,
                0,
                4,
                &mut st,
            );
            match r {
                Err(Error::Corruption(m)) => {
                    assert!(m.contains("out of sort order"), "{case}: {m}");
                    assert_eq!(m.contains("batch boundary"), boundary, "{case}: {m}");
                    assert!(m.contains("1.parquet"), "names the bad input: {m}");
                }
                other => panic!(
                    "{case}: expected corruption, got {:?}",
                    other.map(|m| m.rows)
                ),
            }
            assert!(
                !d.join("a/0000000000000001.parquet").exists(),
                "nothing published"
            );
            assert!(
                !d.join("a/0000000000000001.tfilter").exists(),
                "no filter published"
            );
            for (p, crc) in &inputs {
                assert_eq!(
                    crc32c::crc32c(&std::fs::read(p).unwrap()),
                    *crc,
                    "input unchanged"
                );
            }
            let _ = std::fs::remove_dir_all(&d);
        }
    }
}
