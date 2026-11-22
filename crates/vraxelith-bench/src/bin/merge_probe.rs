//! Isolated compaction merge probe (PLAN step 12).
//!
//! Replays one compaction merge on captured input segments, with no
//! ingestion, queries or maintenance running, and measures each phase the
//! engine's merge goes through, in the engine's order and with the same
//! values alive (`Engine::merge` and `write_segment` in
//! `vraxelith-storage/src/engine.rs`):
//!
//! 1. decode: read and CRC-check every input, decode it to Arrow
//!    (`segment::read_parquet_verified`);
//! 2. concat: `segment::concat` of all decoded batches;
//! 3. sort: `segment::sort_batch` of the concatenated batch;
//! 4. write: `segment::write_parquet` of the sorted batch;
//! 5. filter: `segment::build_trace_filter` and its file.
//!
//! The engine keeps the decoded batches and the concatenated batch alive
//! until the merge's blocking task returns, so the probe does too.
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
use clap::Parser;
use serde::Serialize;
use vraxelith_model::Signal;
use vraxelith_storage::{EngineConfig, segment};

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
    phases: Vec<Phase>,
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

/// Run `f` as one measured phase.
fn phase<T>(
    phases: &Mutex<Vec<Phase>>,
    name: &'static str,
    f: impl FnOnce() -> anyhow::Result<T>,
    out_bytes: impl FnOnce(&T) -> u64,
) -> anyhow::Result<T> {
    let start = LIVE.load(Relaxed);
    PEAK.store(start, Relaxed);
    let t = Instant::now();
    let v = f()?;
    let seconds = t.elapsed().as_secs_f64();
    let p = Phase {
        name,
        seconds,
        arrow_bytes_out: out_bytes(&v),
        live_heap_mb_start: mb(start),
        live_heap_mb_end: mb(LIVE.load(Relaxed)),
        live_heap_mb_peak: mb(PEAK.load(Relaxed)),
        rss_mb_end: rss_mb(),
    };
    eprintln!(
        "{name}: {seconds:.2} s, arrow out {:.0} MB, live heap {:.0} -> {:.0} MB (peak {:.0} MB), RSS {:.0} MB",
        p.arrow_bytes_out as f64 / 1e6,
        p.live_heap_mb_start,
        p.live_heap_mb_end,
        p.live_heap_mb_peak,
        p.rss_mb_end
    );
    phases.lock().unwrap().push(p);
    Ok(v)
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
    // 1. Decode (kept alive until the end, as in Engine::merge).
    let batches = phase(
        &phases,
        "decode",
        || {
            let mut batches = Vec::new();
            for i in &cap.inputs {
                batches.extend(segment::read_parquet_verified(
                    &args.capture.join(&i.file),
                    i.crc32c,
                )?);
            }
            Ok(batches)
        },
        |b: &Vec<RecordBatch>| arrow_bytes(b),
    )?;
    // 2. Concat (kept alive until the end).
    let all = phase(
        &phases,
        "concat",
        || Ok(segment::concat(signal, &batches)?),
        |b: &RecordBatch| b.get_array_memory_size() as u64,
    )?;
    // 3-5. write_segment: sort, write Parquet, build and write the filter.
    let sorted = phase(
        &phases,
        "sort",
        || Ok(segment::sort_batch(signal, &all)?),
        |b: &RecordBatch| b.get_array_memory_size() as u64,
    )?;
    let written = phase(
        &phases,
        "write",
        || {
            Ok(segment::write_parquet(
                signal,
                &sorted,
                &args.scratch.join("merged.parquet"),
                &opts,
            )?)
        },
        |_| 0,
    )?;
    phase(
        &phases,
        "filter",
        || {
            if let Some(bytes) = segment::build_trace_filter(&sorted)? {
                segment::write_trace_filter(&bytes, &args.scratch.join("merged.tfilter"))?;
            }
            Ok(())
        },
        |_| 0,
    )?;
    let total = t0.elapsed().as_secs_f64();
    let output_rows = sorted.num_rows() as u64;
    let n_batches = batches.len();
    drop(sorted);
    drop(all);
    drop(batches);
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
        output_file_bytes: written.bytes,
        decoded_batches: n_batches,
        peak_live_heap_mb: phases
            .iter()
            .map(|p| p.live_heap_mb_peak)
            .fold(0.0, f64::max),
        peak_rss_mb: *peak_rss.lock().unwrap(),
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
