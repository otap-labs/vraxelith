//! Isolated compaction merge probe (PLAN step 12).
//!
//! Replays one compaction merge on captured input segments, with no
//! ingestion, queries or maintenance running, by calling the engine's own
//! merge function (`vraxelith_storage::merge_segment_files`, which
//! `Engine::merge` runs on a blocking thread). Its phase callbacks
//! (`MergePhase`) delimit the measured phases:
//!
//! 1. decode: read and CRC-check every input, decode it to Arrow;
//! 2. concat: concatenate the decoded batches (and release them);
//! 3. sort: sort the concatenated batch by the signal's sort key;
//! 4. write: write the Parquet segment;
//! 5. filter: build and write the trace filter.
//!
//! Afterwards (not measured) it checks the output: length and CRC, a full
//! decode with the input row count, the declared sort order, and optionally
//! byte equality with a reference output (`--reference`).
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
use arrow::compute::SortOptions;
use arrow::row::{RowConverter, SortField};
use clap::Parser;
use serde::Serialize;
use vraxelith_model::Signal;
use vraxelith_storage::{EngineConfig, MergePhase, merge_segment_files, segment};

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
}

#[derive(serde::Deserialize, Serialize, Clone)]
struct Input {
    file: String,
    id: u64,
    level: u32,
    rows: u64,
    file_bytes: u64,
    crc32c: u32,
}

#[derive(serde::Deserialize)]
struct Capture {
    stream: String,
    signal: String,
    bytes_in: u64,
    output_level: u32,
    inputs: Vec<Input>,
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
    trace_filter_has_all_ids: Option<bool>,
    reference: Option<String>,
    reference_crc32c: Option<u32>,
    identical_to_reference: Option<bool>,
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
    phases: Vec<Phase>,
    checks: Checks,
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

/// Check the merged file: length and CRC, full decode, row count, and the
/// sort order `segment::sort_batch` declares (the signal's sort columns,
/// ascending, nulls first).
fn check_output(
    signal: Signal,
    path: &std::path::Path,
    meta: &vraxelith_storage::SegmentMeta,
    input_rows: u64,
) -> anyhow::Result<Checks> {
    let file = std::fs::File::open(path)?;
    let length_and_crc_match =
        segment::verify_open_file(&file, path, meta.file_bytes, meta.file_crc32c).is_ok();
    let batches = segment::read_parquet_verified(path, meta.file_crc32c)?;
    let decoded_rows: u64 = batches.iter().map(|b| b.num_rows() as u64).sum();
    let cols = signal.sort_columns();
    let schema = signal.schema();
    let fields = cols
        .iter()
        .map(|c| {
            let f = schema.field_with_name(c)?;
            Ok(SortField::new_with_options(
                f.data_type().clone(),
                SortOptions {
                    descending: false,
                    nulls_first: true,
                },
            ))
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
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
    let mut trace_ids_checked = 0u64;
    let mut filter_ok = true;
    if let Some(f) = &filter {
        for b in &batches {
            if let Some(col) = b.column_by_name("trace_id") {
                use arrow::array::AsArray;
                for id in col.as_string::<i32>().iter().flatten() {
                    trace_ids_checked += 1;
                    if !f.may_contain(id) {
                        filter_ok = false;
                    }
                }
            }
        }
    }
    let conv = RowConverter::new(fields)?;
    let mut prev: Option<Vec<u8>> = None;
    let mut sorted = true;
    for b in &batches {
        let arrays = cols
            .iter()
            .map(|c| b.column_by_name(c).cloned().context("sort column"))
            .collect::<anyhow::Result<Vec<_>>>()?;
        let rows = conv.convert_columns(&arrays)?;
        for r in rows.iter() {
            if let Some(p) = &prev
                && p.as_slice() > r.as_ref()
            {
                sorted = false;
            }
            prev = Some(r.as_ref().to_vec());
        }
    }
    Ok(Checks {
        output_path: path.display().to_string(),
        output_crc32c: meta.file_crc32c,
        length_and_crc_match,
        decoded_rows,
        rows_equal_input: decoded_rows == input_rows && meta.rows == input_rows,
        sorted_by: cols.iter().map(|c| c.to_string()).collect(),
        sort_order_holds: sorted,
        trace_ids_checked,
        trace_filter_has_all_ids: filter.as_ref().map(|_| filter_ok),
        ..Default::default()
    })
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
    let meta = merge_segment_files(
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
            MergePhase::Concatenated(b) => clock.close("concat", b.get_array_memory_size() as u64),
            MergePhase::Sorted(b) => clock.close("sort", b.get_array_memory_size() as u64),
            MergePhase::Written(_) => clock.close("write", 0),
            MergePhase::Filtered => clock.close("filter", 0),
        },
    )?;
    let total = t0.elapsed().as_secs_f64();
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
    let mut checks = check_output(signal, &out_path, &meta, input_rows)?;
    if let Some(r) = &args.reference {
        let a = std::fs::read(&out_path)?;
        let b = std::fs::read(r)?;
        checks.reference = Some(r.display().to_string());
        checks.reference_crc32c = Some(crc32c::crc32c(&b));
        checks.identical_to_reference = Some(a == b);
    }
    eprintln!(
        "checks: length+crc {} rows {} (equal {}) sorted {} filter has all {} trace ids {:?} identical to reference {:?}",
        checks.length_and_crc_match,
        checks.decoded_rows,
        checks.rows_equal_input,
        checks.sort_order_holds,
        checks.trace_ids_checked,
        checks.trace_filter_has_all_ids,
        checks.identical_to_reference
    );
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
        merge_function: "vraxelith_storage::merge_segment_files",
        checks,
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
