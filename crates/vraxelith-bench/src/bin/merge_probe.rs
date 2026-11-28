//! Isolated compaction merge probe (PLAN step 12).
//!
//! Replays one compaction merge on captured input segments, with no
//! ingestion, queries or maintenance running. Three arms (`--arm`):
//!
//! - `production` (default): the engine's own merge function
//!   (`vraxelith_storage::merge_segment_files`, which `Engine::merge` runs
//!   on a blocking thread). Every signal streams its inputs
//!   (`vraxelith_storage::stream_merge`);
//! - `in-memory`: `vraxelith_storage::merge_segment_files_in_memory`, the
//!   merge every signal used before streaming (reference);
//! - `stream-diag`: `vraxelith_storage::stream_merge::merge_streaming`
//!   called directly for the captured signal (keyed by
//!   `Signal::sort_columns`), the same merge production runs;
//! - `engine`: the inputs registered in a fresh data directory (hard links,
//!   one compaction group) and merged by `Engine::compact`, with the
//!   engine's maintenance memory budget (`--maintenance-memory-bytes`,
//!   `--max-input-bytes`): admission, batch shrinking and accounting as in
//!   the server. The reported time is the `compact()` call. Captures
//!   without trace filters only (metrics).
//!
//! In the in-memory merge, the phase callbacks (`MergePhase`) delimit the
//! measured phases:
//!
//! 1. decode: read and CRC-check every input, decode it to Arrow;
//! 2. concat: concatenate the decoded batches (and release them);
//! 3. sort: sort the concatenated batch by the signal's sort key;
//! 4. write: write the Parquet segment;
//! 5. filter: build and write the trace filter.
//!
//! The streaming merge interleaves these steps; it reports cumulative time
//! per step and the largest buffers it held instead (`stream_stats`).
//!
//! For spans it also checks, from the inputs: the written trace filter
//! reports every input trace id present; and for the traces whose spans are
//! split across the most input files, a lookup (filter, then scan of the
//! output) returns exactly the inputs' spans of that trace, compared as
//! full rows including events and links.
//!
//! Afterwards (not measured) it checks the output, streaming through it: length
//! and CRC; row count; the declared sort order; every trace id present in
//! the trace filter; the multiset of full rows (every column, duplicates
//! counted) equal to the inputs'; how many rows share a sort key (ties) and
//! whether their payloads differ; and, with `--reference`, byte equality
//! with a reference output, or else whether the two files differ only in the
//! order of rows with equal sort keys.
//!
//! Inputs come from a capture directory: the input segment files plus
//! `capture.json` with their manifest entries (written by a diagnostic hook
//! in `Engine::merge`).

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use arrow::array::RecordBatch;
use arrow::row::{RowConverter, SortField};
use clap::Parser;
use serde::Serialize;
use vraxelith_model::Signal;
use vraxelith_storage::{
    EngineConfig, MergePhase, merge_segment_files, merge_segment_files_in_memory, segment,
    stream_merge,
};

/// The system allocator (glibc defaults) with live and peak byte counters.
struct Counting;
static LIVE: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);

fn grow(n: i64) {
    let now = LIVE.fetch_add(n, Relaxed) + n;
    PEAK.fetch_max(now, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            grow(l.size() as i64);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(l) };
        if !p.is_null() {
            grow(l.size() as i64);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size() as i64, Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, n) };
        if !q.is_null() {
            grow(n as i64 - l.size() as i64);
        }
        q
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

#[derive(Parser, Debug, Clone, Serialize)]
struct Args {
    /// Capture directory (input segments and capture.json).
    #[arg(long)]
    capture: PathBuf,
    /// Output JSON.
    #[arg(long)]
    out: PathBuf,
    /// Scratch directory for the merged segment (must not exist).
    #[arg(long)]
    scratch: PathBuf,
    /// Safety stop: process RSS ceiling (GiB).
    #[arg(long, default_value_t = 16.0)]
    rss_limit_gib: f64,
    /// Safety stop: host MemAvailable and cgroup headroom reserve (GiB).
    #[arg(long, default_value_t = 6.0)]
    reserve_gib: f64,
    /// Optional reference output (for example from the previous merge path)
    /// that the new output must equal byte for byte.
    #[arg(long)]
    reference: Option<PathBuf>,
    /// Merge implementation: production (`merge_segment_files`),
    /// in-memory (`merge_segment_files_in_memory`) or stream-diag
    /// (`stream_merge::merge_streaming` called directly; diagnostic).
    #[arg(long, default_value = "production")]
    arm: String,
    /// `engine` arm: `EngineConfig::maintenance_memory_bytes` (default: the
    /// engine default).
    #[arg(long)]
    maintenance_memory_bytes: Option<u64>,
    /// `engine` arm: `compaction.max_input_bytes` (default: the engine
    /// default).
    #[arg(long)]
    max_input_bytes: Option<u64>,
}

#[derive(serde::Deserialize, Serialize, Clone)]
struct Input {
    file: String,
    id: u64,
    level: u32,
    rows: u64,
    file_bytes: u64,
    crc32c: u32,
    #[serde(default)]
    partition_start: i64,
    #[serde(default)]
    min_time: i64,
    #[serde(default)]
    max_time: i64,
    #[serde(default)]
    min_seq: u64,
    #[serde(default)]
    max_seq: u64,
    #[serde(default)]
    schema_version: u32,
}

#[derive(serde::Deserialize)]
struct Capture {
    stream: String,
    signal: String,
    bytes_in: u64,
    output_level: u32,
    inputs: Vec<Input>,
    /// Spans: trace ids to look up besides the most split ones (written by
    /// `merge_fixture --signal spans`).
    #[serde(default)]
    lookup_trace_ids: Vec<String>,
}

#[derive(Serialize, Default)]
struct Checks {
    output_path: String,
    output_crc32c: u32,
    length_and_crc_match: bool,
    decoded_rows: u64,
    rows_equal_input: bool,
    sorted_by: Vec<String>,
    sort_order_holds: bool,
    /// Every trace id in the output is reported present by the written
    /// trace filter (no false negatives). Filter bytes are not compared:
    /// xorf fills unused fingerprint slots with random values.
    trace_ids_checked: u64,
    distinct_trace_ids: u64,
    trace_filter_has_all_ids: Option<bool>,
    trace_filter_bytes: Option<u64>,
    /// Sorted multiset of 128-bit hashes of every full row (all columns,
    /// `RowConverter` encoding), output vs inputs: equal means the same rows
    /// and values with the same multiplicities.
    full_rows_equal_inputs: bool,
    /// Rows whose full row hash also occurs elsewhere (exact duplicates),
    /// in the output.
    duplicate_rows: u64,
    /// Groups of consecutive output rows with equal sort keys (size >= 2).
    tie_groups: u64,
    rows_in_tie_groups: u64,
    /// Tie groups whose rows are not all identical: their order is visible
    /// in the file bytes.
    tie_groups_with_differing_rows: u64,
    /// Tie groups whose rows straddle a 64K-row boundary of the output (one
    /// streaming output batch, and one Parquet row group).
    tie_groups_across_output_batches: u64,
    reference: Option<String>,
    reference_crc32c: Option<u32>,
    identical_to_reference: Option<bool>,
    /// When not identical: row-by-row comparison with the reference.
    reference_rows: Option<u64>,
    sort_keys_equal_to_reference_row_by_row: Option<bool>,
    rows_at_different_positions_than_reference: Option<u64>,
}

/// Spans only: trace-id checks against the inputs.
#[derive(Serialize, Default)]
struct TraceChecks {
    input_trace_ids: u64,
    input_distinct_trace_ids: u64,
    trace_filter_has_all_input_ids: bool,
    /// Distinct trace ids with spans in more than one input file.
    traces_split_across_inputs: u64,
    lookups: Vec<TraceLookup>,
}

/// A trace looked up in the merged output (filter, then scan).
#[derive(Serialize)]
struct TraceLookup {
    trace_id: String,
    input_files: usize,
    spans_in_inputs: u64,
    filter_may_contain: bool,
    spans_returned: u64,
    /// Full rows (every column, events and links included) returned equal
    /// the inputs' rows of this trace, as a multiset.
    rows_equal_inputs: bool,
    events_returned: u64,
    links_returned: u64,
    events_in_inputs: u64,
    links_in_inputs: u64,
}

/// Rows of `trace_id` in a batch: (full-row hashes, events, links).
fn trace_rows(
    conv: &RowConverter,
    b: &RecordBatch,
    trace_id: &str,
) -> anyhow::Result<(Vec<u128>, u64, u64)> {
    use arrow::array::{Array, AsArray};
    let ids = b.column_by_name("trace_id").unwrap().as_string::<i32>();
    let mask: arrow::array::BooleanArray = ids.iter().map(|v| Some(v == Some(trace_id))).collect();
    let sel = arrow::compute::filter_record_batch(b, &mask)?;
    let list_len = |name: &str| -> u64 {
        let l = sel.column_by_name(name).unwrap().as_list::<i32>();
        (0..l.len()).map(|i| l.value_length(i) as u64).sum()
    };
    Ok((
        row_hashes(conv, &sel)?,
        list_len("events"),
        list_len("links"),
    ))
}

/// Spans: every input trace id against the written filter, and lookups of
/// the traces split across the most input files.
fn check_traces(
    out_path: &std::path::Path,
    meta: &vraxelith_storage::SegmentMeta,
    inputs: &[(PathBuf, u32)],
    extra_ids: &[String],
) -> anyhow::Result<TraceChecks> {
    use arrow::array::AsArray;
    use std::collections::HashMap;
    let fp = out_path.parent().unwrap().join(
        std::path::Path::new(meta.trace_filter_path.as_ref().context("no trace filter")?)
            .file_name()
            .unwrap(),
    );
    let filter = vraxelith_storage::TraceFilter::load(&fp, meta.trace_filter_crc32c)?;
    let mut t = TraceChecks {
        trace_filter_has_all_input_ids: true,
        ..Default::default()
    };
    // trace id -> (bitmask of input files, spans)
    let mut seen: HashMap<String, (u64, u64)> = HashMap::new();
    for (i, (p, crc)) in inputs.iter().enumerate() {
        for_each_batch(p, Some(*crc), |b| {
            for id in b
                .column_by_name("trace_id")
                .unwrap()
                .as_string::<i32>()
                .iter()
                .flatten()
            {
                t.input_trace_ids += 1;
                let e = seen.entry(id.to_string()).or_insert((0, 0));
                e.0 |= 1 << i;
                e.1 += 1;
            }
            Ok(())
        })?;
    }
    t.input_distinct_trace_ids = seen.len() as u64;
    for id in seen.keys() {
        if !filter.may_contain(id) {
            t.trace_filter_has_all_input_ids = false;
        }
    }
    let mut split: Vec<(&String, u32, u64)> = seen
        .iter()
        .filter(|(_, (m, _))| m.count_ones() > 1)
        .map(|(id, (m, n))| (id, m.count_ones(), *n))
        .collect();
    t.traces_split_across_inputs = split.len() as u64;
    split.sort_by(|a, b| (b.1, b.2, b.0).cmp(&(a.1, a.2, a.0)));
    let mut picks: Vec<(String, u32, u64)> = split
        .into_iter()
        .take(3)
        .map(|(id, f, n)| (id.clone(), f, n))
        .collect();
    for id in extra_ids {
        let (m, n) = seen.get(id).copied().unwrap_or((0, 0));
        anyhow::ensure!(n > 0, "lookup trace id {id} is not in the inputs");
        picks.push((id.clone(), m.count_ones(), n));
    }
    let conv = full_row_converter(Signal::Traces)?;
    for (id, files, spans) in picks {
        let id = &id;
        let (mut want, mut ev_in, mut ln_in) = (Vec::new(), 0, 0);
        for (p, crc) in inputs {
            for_each_batch(p, Some(*crc), |b| {
                let (h, e, l) = trace_rows(&conv, b, id)?;
                want.extend(h);
                ev_in += e;
                ln_in += l;
                Ok(())
            })?;
        }
        let may = filter.may_contain(id);
        let (mut got, mut ev, mut ln) = (Vec::new(), 0, 0);
        if may {
            for_each_batch(out_path, Some(meta.file_crc32c), |b| {
                let (h, e, l) = trace_rows(&conv, b, id)?;
                got.extend(h);
                ev += e;
                ln += l;
                Ok(())
            })?;
        }
        want.sort_unstable();
        got.sort_unstable();
        t.lookups.push(TraceLookup {
            trace_id: id.clone(),
            input_files: files as usize,
            spans_in_inputs: spans,
            filter_may_contain: may,
            spans_returned: got.len() as u64,
            rows_equal_inputs: got == want,
            events_returned: ev,
            links_returned: ln,
            events_in_inputs: ev_in,
            links_in_inputs: ln_in,
        });
    }
    Ok(t)
}

#[derive(Serialize)]
struct Phase {
    name: &'static str,
    seconds: f64,
    /// Arrow memory of what the phase produced (`get_array_memory_size`).
    arrow_bytes_out: u64,
    live_heap_mb_start: f64,
    live_heap_mb_end: f64,
    /// Highest live heap during the phase.
    live_heap_mb_peak: f64,
    rss_mb_end: f64,
}

#[derive(Serialize)]
struct Report {
    args: Args,
    git_commit: String,
    allocator: String,
    stream: String,
    signal: String,
    output_level: u32,
    inputs: Vec<Input>,
    input_rows: u64,
    input_file_bytes: u64,
    output_rows: u64,
    output_file_bytes: u64,
    decoded_batches: usize,
    merge_function: &'static str,
    arm: String,
    /// Rows of each Parquet row group of the output.
    output_row_group_rows: Vec<i64>,
    /// `engine` arm: `EngineStats` after the merge.
    engine_stats: Option<serde_json::Value>,
    stream_stats: Option<stream_merge::StreamStats>,
    phases: Vec<Phase>,
    checks: Checks,
    trace_checks: Option<TraceChecks>,
    total_seconds: f64,
    peak_live_heap_mb: f64,
    peak_rss_mb: f64,
    headroom_before_start: serde_json::Value,
    safety_stop: Option<String>,
}

fn mb(b: i64) -> f64 {
    b as f64 / 1e6
}

fn rss_mb() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<f64>().ok())
        })
        .map(|kb| kb / 1024.0)
        .unwrap_or(0.0)
}

fn mem_available_gib() -> f64 {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("MemAvailable:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|v| v.parse::<f64>().ok())
        })
        .map(|kb| kb * 1024.0 / GIB)
        .unwrap_or(f64::INFINITY)
}

/// Smallest `memory.max - memory.current` over this process's cgroup (v2)
/// and its ancestors (GiB); infinite when no limit is set.
fn cgroup_headroom_gib() -> f64 {
    let Ok(cg) = std::fs::read_to_string("/proc/self/cgroup") else {
        return f64::INFINITY;
    };
    let Some(path) = cg.lines().find_map(|l| l.strip_prefix("0::")) else {
        return f64::INFINITY;
    };
    let mut dir = PathBuf::from("/sys/fs/cgroup").join(path.trim_start_matches('/'));
    let mut best = f64::INFINITY;
    loop {
        let read = |f: &str| std::fs::read_to_string(dir.join(f)).ok();
        if let (Some(max), Some(cur)) = (read("memory.max"), read("memory.current"))
            && let (Ok(max), Ok(cur)) = (max.trim().parse::<f64>(), cur.trim().parse::<f64>())
        {
            best = best.min((max - cur) / GIB);
        }
        if dir == std::path::Path::new("/sys/fs/cgroup") || !dir.pop() {
            break;
        }
    }
    best
}

fn arrow_bytes(b: &[RecordBatch]) -> u64 {
    b.iter().map(|b| b.get_array_memory_size() as u64).sum()
}

/// Closes the current phase at each merge callback and starts the next.
struct PhaseClock {
    phases: Vec<Phase>,
    t: Instant,
    start_live: i64,
}

impl PhaseClock {
    fn start() -> Self {
        let live = LIVE.load(Relaxed);
        PEAK.store(live, Relaxed);
        PhaseClock {
            phases: Vec::new(),
            t: Instant::now(),
            start_live: live,
        }
    }

    fn close(&mut self, name: &'static str, arrow_bytes_out: u64) {
        let p = Phase {
            name,
            seconds: self.t.elapsed().as_secs_f64(),
            arrow_bytes_out,
            live_heap_mb_start: mb(self.start_live),
            live_heap_mb_end: mb(LIVE.load(Relaxed)),
            live_heap_mb_peak: mb(PEAK.load(Relaxed)),
            rss_mb_end: rss_mb(),
        };
        eprintln!(
            "{name}: {:.2} s, arrow out {:.0} MB, live heap {:.0} -> {:.0} MB (peak {:.0} MB), RSS {:.0} MB",
            p.seconds,
            p.arrow_bytes_out as f64 / 1e6,
            p.live_heap_mb_start,
            p.live_heap_mb_end,
            p.live_heap_mb_peak,
            p.rss_mb_end
        );
        self.phases.push(p);
        self.start_live = LIVE.load(Relaxed);
        PEAK.store(self.start_live, Relaxed);
        self.t = Instant::now();
    }
}

/// CRC-check a Parquet file and stream its batches (64K rows).
fn for_each_batch(
    path: &std::path::Path,
    crc: Option<u32>,
    mut f: impl FnMut(&RecordBatch) -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    let bytes = bytes::Bytes::from(std::fs::read(path)?);
    if let Some(crc) = crc {
        anyhow::ensure!(
            crc32c::crc32c(&bytes) == crc,
            "checksum mismatch in {}",
            path.display()
        );
    }
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes)?
        .with_batch_size(64 * 1024)
        .build()?;
    for b in reader {
        f(&b?)?;
    }
    Ok(())
}

/// Encoder of whole rows (every column) for value comparison.
fn full_row_converter(signal: Signal) -> anyhow::Result<RowConverter> {
    let fields = signal
        .schema()
        .fields()
        .iter()
        .map(|f| SortField::new(f.data_type().clone()))
        .collect();
    Ok(RowConverter::new(fields)?)
}

fn row_hashes(conv: &RowConverter, b: &RecordBatch) -> anyhow::Result<Vec<u128>> {
    let rows = conv.convert_columns(b.columns())?;
    Ok(rows
        .iter()
        .map(|r| xxhash_rust::xxh3::xxh3_128(r.as_ref()))
        .collect())
}

/// Sorted multiset of full-row hashes of the inputs.
fn input_row_multiset(signal: Signal, inputs: &[(PathBuf, u32)]) -> anyhow::Result<Vec<u128>> {
    let conv = full_row_converter(signal)?;
    let mut all = Vec::new();
    for (p, crc) in inputs {
        for_each_batch(p, Some(*crc), |b| {
            all.extend(row_hashes(&conv, b)?);
            Ok(())
        })?;
    }
    all.sort_unstable();
    Ok(all)
}

/// Check the merged file, streaming through it: length and CRC, row count,
/// the sort order `segment::sort_batch` declares (the signal's sort columns,
/// ascending, nulls first), trace-filter membership, full-row multiset
/// against the inputs, and ties.
fn check_output(
    signal: Signal,
    path: &std::path::Path,
    meta: &vraxelith_storage::SegmentMeta,
    input_rows: u64,
    inputs: &[(PathBuf, u32)],
) -> anyhow::Result<Checks> {
    let file = std::fs::File::open(path)?;
    let length_and_crc_match =
        segment::verify_open_file(&file, path, meta.file_bytes, meta.file_crc32c).is_ok();
    let cols = signal.sort_columns();
    let filter = match (&meta.trace_filter_path, meta.trace_filter_crc32c) {
        (Some(p), crc) => {
            let fp = path
                .parent()
                .unwrap()
                .join(std::path::Path::new(p).file_name().unwrap());
            Some(vraxelith_storage::TraceFilter::load(&fp, crc)?)
        }
        _ => None,
    };
    let key_conv = stream_merge::sort_converter(signal)?;
    let row_conv = full_row_converter(signal)?;
    let mut decoded_rows = 0u64;
    let mut trace_ids_checked = 0u64;
    let mut trace_hashes: Vec<u64> = Vec::new();
    let mut filter_ok = true;
    let mut sorted = true;
    let mut prev: Option<Vec<u8>> = None;
    let mut out_hashes: Vec<u128> = Vec::new();
    let (mut tie_groups, mut rows_in_ties, mut differing) = (0u64, 0u64, 0u64);
    let mut across = 0u64;
    let mut group: Vec<u128> = Vec::new();
    let mut group_start = 0u64;
    let mut row = 0u64;
    let mut close_group = |g: &mut Vec<u128>, start: u64| {
        if g.len() >= 2 {
            tie_groups += 1;
            rows_in_ties += g.len() as u64;
            if g.iter().any(|h| *h != g[0]) {
                differing += 1;
            }
            let end = start + g.len() as u64 - 1;
            if start / 65_536 != end / 65_536 {
                across += 1;
            }
        }
        g.clear();
    };
    for_each_batch(path, Some(meta.file_crc32c), |b| {
        decoded_rows += b.num_rows() as u64;
        if let Some(f) = &filter
            && let Some(col) = b.column_by_name("trace_id")
        {
            use arrow::array::AsArray;
            for id in col.as_string::<i32>().iter().flatten() {
                trace_ids_checked += 1;
                trace_hashes.push(segment::trace_id_hash(id));
                if !f.may_contain(id) {
                    filter_ok = false;
                }
            }
        }
        let keys = stream_merge::sort_keys(&key_conv, signal, b)?;
        let hashes = row_hashes(&row_conv, b)?;
        for (r, h) in keys.iter().zip(&hashes) {
            match &prev {
                Some(p) if p.as_slice() > r.as_ref() => sorted = false,
                Some(p) if p.as_slice() == r.as_ref() => {}
                _ => {
                    close_group(&mut group, group_start);
                    group_start = row;
                }
            }
            group.push(*h);
            prev = Some(r.as_ref().to_vec());
            row += 1;
        }
        out_hashes.extend(hashes);
        Ok(())
    })?;
    close_group(&mut group, group_start);
    trace_hashes.sort_unstable();
    trace_hashes.dedup();
    out_hashes.sort_unstable();
    let duplicate_rows = out_hashes.len() as u64 - {
        let mut d = out_hashes.clone();
        d.dedup();
        d.len() as u64
    };
    let in_hashes = input_row_multiset(signal, inputs)?;
    Ok(Checks {
        output_path: path.display().to_string(),
        output_crc32c: meta.file_crc32c,
        length_and_crc_match,
        decoded_rows,
        rows_equal_input: decoded_rows == input_rows && meta.rows == input_rows,
        sorted_by: cols.iter().map(|c| c.to_string()).collect(),
        sort_order_holds: sorted,
        trace_ids_checked,
        distinct_trace_ids: trace_hashes.len() as u64,
        trace_filter_has_all_ids: filter.as_ref().map(|_| filter_ok),
        trace_filter_bytes: filter.as_ref().map(|f| f.size_bytes() as u64),
        full_rows_equal_inputs: in_hashes == out_hashes,
        duplicate_rows,
        tie_groups,
        rows_in_tie_groups: rows_in_ties,
        tie_groups_with_differing_rows: differing,
        tie_groups_across_output_batches: across,
        ..Default::default()
    })
}

/// Row-by-row comparison of two sorted segment files: whether the sort keys
/// agree at every position, and how many positions hold different rows.
fn compare_with_reference(
    signal: Signal,
    out: &std::path::Path,
    reference: &std::path::Path,
) -> anyhow::Result<(u64, bool, u64)> {
    let key_conv = stream_merge::sort_converter(signal)?;
    let row_conv = full_row_converter(signal)?;
    let collect = |p: &std::path::Path| -> anyhow::Result<(Vec<u64>, Vec<u128>)> {
        let (mut k, mut h) = (Vec::new(), Vec::new());
        for_each_batch(p, None, |b| {
            let keys = stream_merge::sort_keys(&key_conv, signal, b)?;
            k.extend(keys.iter().map(|r| xxhash_rust::xxh3::xxh3_64(r.as_ref())));
            h.extend(row_hashes(&row_conv, b)?);
            Ok(())
        })?;
        Ok((k, h))
    };
    let (ka, ha) = collect(out)?;
    let (kb, hb) = collect(reference)?;
    anyhow::ensure!(ha.len() == hb.len(), "row counts differ from the reference");
    let moved = ha.iter().zip(&hb).filter(|(a, b)| a != b).count() as u64;
    Ok((ha.len() as u64, ka == kb, moved))
}

/// `--arm stream-diag`: the streaming k-way merge for any signal, with the
/// same arguments and phase report as `merge_segment_files` gives for logs.
#[allow(clippy::too_many_arguments)]
fn stream_diag(
    dir: &std::path::Path,
    rel_dir: &str,
    id: u64,
    signal: Signal,
    partition_start: i64,
    inputs: &[(PathBuf, u32)],
    opts: &segment::SegmentOptions,
    level: u32,
    min_seq: u64,
    max_seq: u64,
    observe: &mut dyn FnMut(MergePhase<'_>),
) -> vraxelith_storage::Result<vraxelith_storage::SegmentMeta> {
    let mut stats = stream_merge::StreamStats::default();
    let meta = stream_merge::merge_streaming(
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
        stream_merge::BATCH_ROWS,
        &mut stats,
    )?;
    observe(MergePhase::Streamed(&stats));
    Ok(meta)
}

/// `engine` arm: register the captured inputs in a fresh data directory
/// (`--scratch`) as one compaction group and run `Engine::compact`. Returns
/// the output's metadata, `EngineStats` after the merge, and how long
/// `compact()` took.
fn engine_merge(
    args: &Args,
    cap: &Capture,
    signal: Signal,
) -> anyhow::Result<(vraxelith_storage::SegmentMeta, serde_json::Value, Duration)> {
    use vraxelith_storage::{Engine, Manifest, SegmentMeta, StreamKey};
    let tenant = cap.stream.split('/').next().unwrap_or("bench").to_string();
    let key = StreamKey::new(tenant.clone(), signal);
    let rel_dir = format!("segments/{tenant}/{}", signal.table_name());
    std::fs::create_dir_all(args.scratch.join(&rel_dir))?;
    let mut m = Manifest::new();
    for i in &cap.inputs {
        let rel = format!("{rel_dir}/{:016}.parquet", i.id);
        let dst = args.scratch.join(&rel);
        let src = args.capture.join(&i.file);
        if std::fs::hard_link(&src, &dst).is_err() {
            std::fs::copy(&src, &dst)?;
        }
        m.stream_mut(&key).segments.push(SegmentMeta {
            id: i.id,
            stream: key.clone(),
            partition_start: i.partition_start,
            min_time: i.min_time,
            max_time: i.max_time,
            rows: i.rows,
            file_bytes: i.file_bytes,
            file_crc32c: i.crc32c,
            path: rel,
            trace_filter_path: None,
            trace_filter_crc32c: None,
            level: i.level,
            created_ms: 0,
            min_seq: i.min_seq,
            max_seq: i.max_seq,
            schema_version: i.schema_version,
        });
    }
    m.next_segment_id = cap.inputs.iter().map(|i| i.id).max().unwrap_or(0) + 1;
    m.store(&args.scratch)?;
    let mut cfg = EngineConfig::new(&args.scratch);
    cfg.compaction.min_segments = cap.inputs.len();
    if let Some(b) = args.max_input_bytes {
        cfg.compaction.max_input_bytes = b;
    }
    if let Some(b) = args.maintenance_memory_bytes {
        cfg.maintenance_memory_bytes = b;
    }
    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let (engine, _) = rt.block_on(Engine::open(cfg))?;
    let started = Instant::now();
    let merges = rt.block_on(engine.compact())?;
    let elapsed = started.elapsed();
    anyhow::ensure!(merges == 1, "expected one merge, got {merges}");
    let stats = serde_json::to_value(engine.stats())?;
    eprintln!(
        "engine compact {:.2} s; stats {stats}",
        elapsed.as_secs_f64()
    );
    let out = Manifest::load(&args.scratch)?
        .context("manifest")?
        .all_segments()
        .find(|s| s.stream == key)
        .cloned()
        .context("merged segment")?;
    anyhow::ensure!(
        Manifest::load(&args.scratch)?
            .unwrap()
            .all_segments()
            .count()
            == 1,
        "the engine merged only part of the group"
    );
    rt.block_on(engine.shutdown())?;
    Ok((out, stats, elapsed))
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    anyhow::ensure!(
        !args.scratch.exists(),
        "--scratch {} must not exist",
        args.scratch.display()
    );
    let pre = serde_json::json!({
        "mem_available_gib": mem_available_gib(),
        "cgroup_headroom_gib": Some(cgroup_headroom_gib()).filter(|h| h.is_finite()),
    });
    eprintln!("headroom before start: {pre}");
    anyhow::ensure!(
        mem_available_gib() >= args.rss_limit_gib + args.reserve_gib
            && cgroup_headroom_gib() >= args.rss_limit_gib + args.reserve_gib,
        "not enough memory headroom to start: need {} GiB: {pre}",
        args.rss_limit_gib + args.reserve_gib
    );
    let cap: Capture = serde_json::from_slice(
        &std::fs::read(args.capture.join("capture.json")).context("capture.json")?,
    )?;
    let signal = match cap.signal.as_str() {
        "logs" => Signal::Logs,
        "spans" => Signal::Traces,
        "metrics" => Signal::Metrics,
        s => anyhow::bail!("unknown signal {s}"),
    };
    let opts = EngineConfig::new(&args.scratch).segment;
    std::fs::create_dir_all(&args.scratch)?;

    // Safety stops: sampled every 100 ms; on a breach, write what is known
    // and exit at once.
    let stop: Arc<Mutex<Option<String>>> = Arc::default();
    let done = Arc::new(AtomicBool::new(false));
    let peak_rss = Arc::new(Mutex::new(0.0f64));
    let phases: Arc<Mutex<Vec<Phase>>> = Arc::default();
    {
        let (stop, done, peak_rss) = (stop.clone(), done.clone(), peak_rss.clone());
        let (limit, reserve, out) = (args.rss_limit_gib, args.reserve_gib, args.out.clone());
        std::thread::spawn(move || {
            while !done.load(Relaxed) {
                let rss = rss_mb();
                {
                    let mut p = peak_rss.lock().unwrap();
                    *p = p.max(rss);
                }
                let reason = if rss * 1e6 / GIB > limit {
                    Some(format!(
                        "process RSS {:.1} GiB above the {limit} GiB ceiling",
                        rss * 1e6 / GIB
                    ))
                } else if mem_available_gib() < reserve {
                    Some(format!("host MemAvailable below the {reserve} GiB reserve"))
                } else if cgroup_headroom_gib() < reserve {
                    Some(format!("cgroup headroom below the {reserve} GiB reserve"))
                } else {
                    None
                };
                if let Some(r) = reason {
                    eprintln!("SAFETY STOP: {r}");
                    *stop.lock().unwrap() = Some(r.clone());
                    let _ = std::fs::write(
                        &out,
                        serde_json::to_string_pretty(&serde_json::json!({"safety_stop": r}))
                            .unwrap_or_default(),
                    );
                    std::process::exit(3);
                }
                std::thread::sleep(Duration::from_millis(100));
            }
        });
    }

    let t0 = Instant::now();
    let paths: Vec<(PathBuf, u32)> = cap
        .inputs
        .iter()
        .map(|i| (args.capture.join(&i.file), i.crc32c))
        .collect();
    let rel_dir = "merged";
    std::fs::create_dir_all(args.scratch.join(rel_dir))?;
    let mut clock = PhaseClock::start();
    let mut n_batches = 0;
    let mut stream_stats = None;
    let mut engine_stats = None;
    let mut engine_elapsed = None;
    let engine_arm = args.arm == "engine";
    let merge = match args.arm.as_str() {
        "engine" => merge_segment_files,
        "production" => merge_segment_files,
        "in-memory" => merge_segment_files_in_memory,
        "stream-diag" => stream_diag,
        a => anyhow::bail!("unknown --arm {a}"),
    };
    let meta = if engine_arm {
        let (meta, stats, elapsed) = engine_merge(&args, &cap, signal)?;
        engine_elapsed = Some(elapsed);
        engine_stats = Some(stats);
        clock.close("engine_compact", 0);
        meta
    } else {
        merge(
            &args.scratch,
            rel_dir,
            1,
            signal,
            0,
            &paths,
            &opts,
            cap.output_level,
            0,
            0,
            &mut |phase| match phase {
                MergePhase::Decoded(b) => {
                    n_batches = b.len();
                    clock.close("decode", arrow_bytes(b));
                }
                MergePhase::Concatenated(b) => {
                    clock.close("concat", b.get_array_memory_size() as u64)
                }
                MergePhase::Sorted(b) => clock.close("sort", b.get_array_memory_size() as u64),
                MergePhase::Written(_) => clock.close("write", 0),
                MergePhase::Filtered => clock.close("filter", 0),
                MergePhase::Streamed(st) => {
                    n_batches = st.input_batches as usize;
                    clock.close("stream_merge", 0);
                    eprintln!("stream stats: {st:?}");
                    stream_stats = Some(st.clone());
                }
            },
        )?
    };
    let total = engine_elapsed.unwrap_or_else(|| t0.elapsed()).as_secs_f64();
    phases
        .lock()
        .unwrap()
        .extend(std::mem::take(&mut clock.phases));
    let peak_live = phases
        .lock()
        .unwrap()
        .iter()
        .map(|p| p.live_heap_mb_peak)
        .fold(0.0, f64::max);
    let peak_rss_merge = *peak_rss.lock().unwrap();
    eprintln!("merge {total:.2} s, peak live heap {peak_live:.0} MB");

    // Checks (not measured).
    let input_rows: u64 = cap.inputs.iter().map(|i| i.rows).sum();
    let out_path = args.scratch.join(&meta.path);
    let mut checks = check_output(signal, &out_path, &meta, input_rows, &paths)?;
    if let Some(r) = &args.reference {
        let a = std::fs::read(&out_path)?;
        let b = std::fs::read(r)?;
        checks.reference = Some(r.display().to_string());
        checks.reference_crc32c = Some(crc32c::crc32c(&b));
        checks.identical_to_reference = Some(a == b);
        if a != b {
            let (n, keys_equal, moved) = compare_with_reference(signal, &out_path, r)?;
            checks.reference_rows = Some(n);
            checks.sort_keys_equal_to_reference_row_by_row = Some(keys_equal);
            checks.rows_at_different_positions_than_reference = Some(moved);
        }
    }
    eprintln!(
        "checks: length+crc {} rows {} (equal {}) sorted {} full rows equal inputs {} ties {} groups ({} rows, {} differing) filter has all {:?} ({} ids, {} distinct) identical to reference {:?} keys equal {:?} moved {:?}",
        checks.length_and_crc_match,
        checks.decoded_rows,
        checks.rows_equal_input,
        checks.sort_order_holds,
        checks.full_rows_equal_inputs,
        checks.tie_groups,
        checks.rows_in_tie_groups,
        checks.tie_groups_with_differing_rows,
        checks.trace_filter_has_all_ids,
        checks.trace_ids_checked,
        checks.distinct_trace_ids,
        checks.identical_to_reference,
        checks.sort_keys_equal_to_reference_row_by_row,
        checks.rows_at_different_positions_than_reference,
    );
    let trace_checks = if signal == Signal::Traces {
        let t = check_traces(&out_path, &meta, &paths, &cap.lookup_trace_ids)?;
        eprintln!(
            "trace checks: {} input ids ({} distinct) all in filter {}; {} traces split across inputs; lookups {:?}",
            t.input_trace_ids,
            t.input_distinct_trace_ids,
            t.trace_filter_has_all_input_ids,
            t.traces_split_across_inputs,
            t.lookups
                .iter()
                .map(|l| (
                    l.input_files,
                    l.spans_returned,
                    l.rows_equal_inputs,
                    l.events_returned,
                    l.links_returned
                ))
                .collect::<Vec<_>>()
        );
        Some(t)
    } else {
        None
    };
    let written_bytes = meta.file_bytes;
    let output_rows = meta.rows;
    done.store(true, Relaxed);
    let phases = std::mem::take(&mut *phases.lock().unwrap());
    let report = Report {
        git_commit: std::process::Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default(),
        allocator: std::env::var("MALLOC_ARENA_MAX")
            .map(|v| format!("glibc, MALLOC_ARENA_MAX={v}"))
            .unwrap_or_else(|_| "glibc defaults".into()),
        stream: cap.stream,
        signal: cap.signal,
        output_level: cap.output_level,
        input_rows: cap.inputs.iter().map(|i| i.rows).sum(),
        input_file_bytes: cap.bytes_in,
        inputs: cap.inputs,
        output_rows,
        output_file_bytes: written_bytes,
        decoded_batches: n_batches,
        output_row_group_rows: {
            let f = std::fs::File::open(&out_path)?;
            parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f)?
                .metadata()
                .row_groups()
                .iter()
                .map(|g| g.num_rows())
                .collect()
        },
        engine_stats,
        merge_function: match args.arm.as_str() {
            "engine" => "vraxelith_storage::Engine::compact (budgeted Engine::merge)",
            "in-memory" => "vraxelith_storage::merge_segment_files_in_memory",
            "stream-diag" => "vraxelith_storage::stream_merge::merge_streaming (diagnostic)",
            _ => "vraxelith_storage::merge_segment_files",
        },
        arm: args.arm.clone(),
        stream_stats,
        checks,
        trace_checks,
        peak_live_heap_mb: peak_live,
        peak_rss_mb: peak_rss_merge,
        phases,
        total_seconds: total,
        headroom_before_start: pre,
        safety_stop: stop.lock().unwrap().clone(),
        args: args.clone(),
    };
    std::fs::write(&args.out, serde_json::to_string_pretty(&report)?)?;
    eprintln!("total {total:.2} s; wrote {}", args.out.display());
    Ok(())
}
