//! Sustained mixed-load benchmark (PLAN step 12).
//!
//! Question: what ingest rate can the durable engine sustain while it is
//! queried and background flush and compaction keep up?
//!
//! - One engine (`sync=always`, synced watermark, default configuration
//!   as the server uses it) and the server's maintenance scheduler
//!   (`run_maintenance`, 1 s tick).
//! - Logs, spans and metrics ingested concurrently at a fixed offered rate
//!   (open loop): a dedicated generator thread dispatches each request at
//!   its scheduled time, whatever happened to earlier requests. Retries of
//!   retryable rejections happen inside the request's own task, so they
//!   cannot slow the generator. The generator's own lag (dispatch time minus
//!   scheduled time) and requests it could not send (in-flight cap) are
//!   recorded separately.
//! - The offered rate rises in steps; after each step the run continues at
//!   the next rate on the same engine. A final drain phase offers nothing.
//! - Two queries run back to back throughout: trace-id lookup
//!   (`QueryEngine::trace`) and a service/time-window count on logs. Both
//!   are checked against fixture records ingested at the start of each step.
//!
//! Output: JSON with the configuration, one summary per step and a timeline
//! sampled every `--sample-ms`.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int64Type;
use clap::Parser;
use serde::Serialize;
use vraxelith_model::{hex_lower, synth};
use vraxelith_query::{QueryConfig, QueryEngine};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest, SyncPolicy};

#[path = "../memstats.rs"]
mod memstats;

const SEC: u64 = 1_000_000_000;

/// Live heap bytes: the system allocator (glibc, as in production) wrapped
/// with a counter, so the timeline can tell live data from memory the
/// allocator keeps after it is freed (RSS minus live heap).
struct Counting;
static HEAP_LIVE: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

unsafe impl std::alloc::GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: std::alloc::Layout) -> *mut u8 {
        let p = unsafe { std::alloc::System.alloc(l) };
        if !p.is_null() {
            HEAP_LIVE.fetch_add(l.size() as i64, Relaxed);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: std::alloc::Layout) -> *mut u8 {
        let p = unsafe { std::alloc::System.alloc_zeroed(l) };
        if !p.is_null() {
            HEAP_LIVE.fetch_add(l.size() as i64, Relaxed);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: std::alloc::Layout) {
        unsafe { std::alloc::System.dealloc(p, l) };
        HEAP_LIVE.fetch_sub(l.size() as i64, Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: std::alloc::Layout, n: usize) -> *mut u8 {
        let q = unsafe { std::alloc::System.realloc(p, l, n) };
        if !q.is_null() {
            HEAP_LIVE.fetch_add(n as i64 - l.size() as i64, Relaxed);
        }
        q
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;
const TENANT: &str = "bench";

#[derive(Parser, Debug, Clone, Serialize)]
struct Args {
    /// Database directory (must not exist).
    #[arg(long)]
    dir: PathBuf,
    #[arg(long)]
    out: PathBuf,
    /// Offered total rates in records/s, one step each, in order.
    #[arg(
        long,
        value_delimiter = ',',
        default_value = "25000,50000,100000,150000,200000,250000,300000,400000"
    )]
    rates: Vec<u64>,
    /// Length of each rate step.
    #[arg(long, default_value_t = 240)]
    step_seconds: u64,
    /// Offered-nothing phase after the last step, to watch the backlog drain.
    #[arg(long, default_value_t = 90)]
    drain_seconds: u64,
    /// Stop after this many consecutive failing steps (then drain).
    #[arg(long, default_value_t = 1)]
    stop_after_failures: usize,
    /// Share of records per signal (logs, spans, metrics).
    #[arg(long, default_value_t = 0.5)]
    logs_share: f64,
    #[arg(long, default_value_t = 0.3)]
    spans_share: f64,
    #[arg(long, default_value_t = 0.2)]
    metrics_share: f64,
    /// Fraction of requests whose timestamps fall 5-55 minutes in the past;
    /// the rest fall in the last minute.
    #[arg(long, default_value_t = 0.1)]
    late_fraction: f64,
    /// Distinct pre-generated requests per signal per step (cycled).
    #[arg(long, default_value_t = 64)]
    pool: usize,
    /// Requests in flight at which the generator stops sending (overload).
    #[arg(long, default_value_t = 2048)]
    max_inflight: u64,
    #[arg(long, default_value_t = 1000)]
    sample_ms: u64,
    /// Pause between query pairs.
    #[arg(long, default_value_t = 250)]
    query_pause_ms: u64,
    /// Abort when free disk space falls below this many GB.
    #[arg(long, default_value_t = 8)]
    min_free_gb: u64,
    /// Safety stop: process RSS ceiling (GiB).
    #[arg(long, default_value_t = 16.0)]
    rss_limit_gib: f64,
    /// Safety stop: minimum host MemAvailable and cgroup memory headroom
    /// (GiB) to keep in reserve on this shared host.
    #[arg(long, default_value_t = 6.0)]
    reserve_gib: f64,
    /// Classify resident memory from /proc/self/smaps every this many
    /// seconds (0: never).
    #[arg(long, default_value_t = 5)]
    smaps_every_s: u64,
    /// Stop queries too during the drain, so it is fully idle.
    #[arg(long)]
    idle_without_queries: bool,
    /// Diagnostic: call glibc `malloc_trim(0)` from a harness thread every
    /// this many seconds (0: never). Not a production setting.
    #[arg(long, default_value_t = 0)]
    malloc_trim_every_s: u64,
}

/// Records per request: logs 500 (one resource), spans 496 (62 traces of 8
/// spans), metrics 500 (one series, 5 point types, 100 points 1 s apart).
const LOGS_PER_REQ: u64 = 500;
const TRACES_PER_REQ: usize = 62;
const SPANS_PER_TRACE: usize = 8;
const SPANS_PER_REQ: u64 = (TRACES_PER_REQ * SPANS_PER_TRACE) as u64;
const METRIC_POINTS: usize = 100;
const METRICS_PER_REQ: u64 = 5 * METRIC_POINTS as u64;

const FIXTURE_TRACES: usize = 4;
const FIXTURE_LOGS: usize = 200;

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
}

fn cpu_seconds() -> f64 {
    // SAFETY: getrusage only writes into the provided, properly sized struct.
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    tv(u.ru_utime) + tv(u.ru_stime)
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

const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

/// Host `MemAvailable` (GiB).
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
    let mut dir = std::path::PathBuf::from("/sys/fs/cgroup").join(path.trim_start_matches('/'));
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

fn free_gb(p: &std::path::Path) -> u64 {
    // SAFETY: statvfs only writes into the provided struct; the path is a
    // NUL-terminated copy.
    let c = std::ffi::CString::new(p.as_os_str().as_encoded_bytes()).unwrap();
    let mut s: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c.as_ptr(), &mut s) } != 0 {
        return u64::MAX;
    }
    s.f_bavail as u64 * s.f_frsize as u64 / 1_000_000_000
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize)]
#[serde(rename_all = "lowercase")]
enum Sig {
    Logs,
    Spans,
    Metrics,
}

impl Sig {
    const ALL: [Sig; 3] = [Sig::Logs, Sig::Spans, Sig::Metrics];
    fn per_req(self) -> u64 {
        match self {
            Sig::Logs => LOGS_PER_REQ,
            Sig::Spans => SPANS_PER_REQ,
            Sig::Metrics => METRICS_PER_REQ,
        }
    }
}

/// Requests for one step, timestamped around the step's start.
fn gen_pool(args: &Args, step: usize, start_ns: u64) -> Vec<Vec<OtlpRequest>> {
    let mut rng = synth::Rng::new(0x5eed + step as u64);
    let mut out = Vec::new();
    for sig in Sig::ALL {
        let mut v = Vec::with_capacity(args.pool);
        for i in 0..args.pool {
            let seed = ((step as u64) << 32) | ((sig as u64) << 24) | i as u64;
            let late = (rng.below(1_000_000) as f64) < args.late_fraction * 1e6;
            // Current: the minute before the step starts plus the step
            // itself; late: 5-55 minutes earlier.
            let base = if late {
                start_ns - (5 * 60 + rng.below(50 * 60)) * SEC
            } else {
                start_ns - 60 * SEC + rng.below(args.step_seconds.max(1)) * SEC
            };
            v.push(match sig {
                Sig::Logs => OtlpRequest::Logs(synth::logs_request(
                    seed,
                    1,
                    LOGS_PER_REQ as usize,
                    base,
                    60 * SEC,
                )),
                Sig::Spans => OtlpRequest::Traces(
                    synth::traces_request(seed, TRACES_PER_REQ, SPANS_PER_TRACE, base, 60 * SEC).0,
                ),
                Sig::Metrics => {
                    OtlpRequest::Metrics(synth::metrics_request(seed, 1, METRIC_POINTS, base, SEC))
                }
            });
        }
        out.push(v);
    }
    out
}

/// One diagnostic `malloc_trim(0)` call.
#[derive(Serialize)]
struct TrimEvent {
    t_s: f64,
    ms: f64,
    released: bool,
    rss_before_mb: f64,
    rss_after_mb: f64,
}

/// Fixture records with known identities, ingested at a step's start.
#[derive(Clone, Serialize)]
struct Fixture {
    step: usize,
    trace_ids: Vec<String>,
    service: String,
    from_ns: u64,
    to_ns: u64,
    expected_spans_per_trace: u64,
    expected_logs: u64,
}

fn fixture_requests(step: usize, now: u64) -> (Fixture, OtlpRequest, OtlpRequest) {
    let base = now - 10 * SEC;
    let span = 10 * SEC;
    let (traces, ids) = synth::traces_request(
        0xF1_0000_0000 + step as u64,
        FIXTURE_TRACES,
        SPANS_PER_TRACE,
        base,
        span,
    );
    let service = format!("fixture-{step}");
    let mut logs = synth::logs_request(0xF2_0000_0000 + step as u64, 1, FIXTURE_LOGS, base, span);
    for rl in &mut logs.resource_logs {
        if let Some(r) = rl.resource.as_mut() {
            for kv in &mut r.attributes {
                if kv.key == "service.name" {
                    *kv = synth::kv_str("service.name", service.clone());
                }
            }
        }
    }
    (
        Fixture {
            step,
            trace_ids: ids.iter().map(|t| hex_lower(t)).collect(),
            service,
            from_ns: base,
            to_ns: base + span,
            expected_spans_per_trace: SPANS_PER_TRACE as u64,
            expected_logs: FIXTURE_LOGS as u64,
        },
        OtlpRequest::Traces(traces),
        OtlpRequest::Logs(logs),
    )
}

/// Shared counters. Per-step lists are indexed by step.
#[derive(Default)]
struct Counters {
    sent_requests: AtomicU64,
    sent_records: AtomicU64,
    acked_records: AtomicU64,
    inflight: AtomicU64,
    retries: AtomicU64,
    not_sent_requests: AtomicU64,
    failed_requests: AtomicU64,
    gen_lag_max_us: AtomicU64,
    query_mismatches: AtomicU64,
    /// Highest acknowledgement latency (from the scheduled send time) and
    /// query latency completed since the last sample (us).
    ack_max_us: AtomicU64,
    query_max_us: AtomicU64,
}

#[derive(Default)]
struct StepLog {
    /// Request latency from the scheduled send time to acknowledgement (ms).
    request_ms: Vec<f64>,
    /// Generator lag at dispatch (ms).
    gen_lag_ms: Vec<f64>,
    trace_ms: Vec<f64>,
    window_ms: Vec<f64>,
    acked_records_in_step: u64,
    mismatches: Vec<String>,
}

#[derive(Serialize, Clone)]
struct Sample {
    t_s: f64,
    step: i64,
    offered_records_per_s: u64,
    sent_records: u64,
    acked_records: u64,
    inflight_requests: u64,
    retries: u64,
    not_sent_requests: u64,
    gen_lag_max_ms: f64,
    ack_ms_max: f64,
    query_ms_max: f64,
    memtable_bytes: u64,
    heap_live_mb: f64,
    flushes: u64,
    flushed_rows: u64,
    compactions: u64,
    segments: u64,
    segment_bytes: u64,
    wal_segments: u64,
    backpressure_rejections: u64,
    rss_mb: f64,
    rss_anon_mb: f64,
    /// glibc allocator totals (`mallinfo2`).
    malloc: memstats::Mallinfo,
    /// Resident memory by mapping kind, every `smaps_every_s`.
    smaps: Option<memstats::Smaps>,
    cpu_seconds: f64,
    free_gb: u64,
    mem_available_gib: f64,
    cgroup_headroom_gib: Option<f64>,
}

#[derive(Serialize)]
struct StepResult {
    step: i64,
    offered_records_per_s: u64,
    start_s: f64,
    end_s: f64,
    sent_records_per_s: f64,
    acked_records_per_s: f64,
    acked_fraction_of_offered: f64,
    retries: u64,
    not_sent_requests: u64,
    failed_requests: u64,
    inflight_at_end: u64,
    generator_lag_ms_p99: f64,
    generator_lag_ms_max: f64,
    request_ms_p50: f64,
    request_ms_p99: f64,
    request_ms_max: f64,
    trace_query_ms_p50: f64,
    trace_query_ms_p99: f64,
    trace_queries: usize,
    window_query_ms_p50: f64,
    window_query_ms_p99: f64,
    window_queries: usize,
    query_mismatches: Vec<String>,
    rss_mb_max: f64,
    rss_mb_end: f64,
    heap_live_mb_max: f64,
    heap_live_mb_end: f64,
    memtable_mb_start: f64,
    memtable_mb_end: f64,
    memtable_mb_max: f64,
    /// Least-squares slope of memtable bytes over the last two thirds of the
    /// step (MB/s).
    memtable_mb_per_s_late: f64,
    flushes: u64,
    compactions: u64,
    segments_start: u64,
    segments_end: u64,
    segments_late_growth: i64,
    cpu_seconds_per_million_acked: f64,
    /// Set when a safety stop ended the step early.
    safety_stop: Option<String>,
    verdict: Verdict,
}

#[derive(Serialize, Default)]
struct Verdict {
    generator_kept_up: bool,
    acknowledged_offered: bool,
    no_backpressure: bool,
    memtable_not_growing: bool,
    compaction_keeping_up: bool,
    queries_correct: bool,
    stable: bool,
}

#[derive(Serialize)]
struct Report {
    args: Args,
    git_commit: String,
    workload: serde_json::Value,
    criteria: serde_json::Value,
    fixtures: Vec<Fixture>,
    headroom_before_start: serde_json::Value,
    safety_stop: Option<String>,
    steps: Vec<StepResult>,
    timeline: Vec<Sample>,
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

fn slope(points: &[(f64, f64)]) -> f64 {
    let n = points.len() as f64;
    if n < 3.0 {
        return 0.0;
    }
    let mx = points.iter().map(|p| p.0).sum::<f64>() / n;
    let my = points.iter().map(|p| p.1).sum::<f64>() / n;
    let num: f64 = points.iter().map(|p| (p.0 - mx) * (p.1 - my)).sum();
    let den: f64 = points.iter().map(|p| (p.0 - mx).powi(2)).sum();
    if den == 0.0 { 0.0 } else { num / den }
}

fn count(b: &[RecordBatch]) -> i64 {
    b.first()
        .map(|b| b.column(0).as_primitive::<Int64Type>().value(0))
        .unwrap_or(0)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    anyhow::ensure!(
        !args.dir.exists(),
        "--dir {} must not exist",
        args.dir.display()
    );
    let shares = args.logs_share + args.spans_share + args.metrics_share;
    anyhow::ensure!(
        (shares - 1.0).abs() < 1e-9,
        "signal shares must add up to 1"
    );

    let pre = serde_json::json!({
        "mem_available_gib": mem_available_gib(),
        "cgroup_headroom_gib": Some(cgroup_headroom_gib()).filter(|h| h.is_finite()),
        "free_disk_gb": free_gb(std::path::Path::new(".")),
    });
    eprintln!("headroom before start: {pre}");
    anyhow::ensure!(
        mem_available_gib() >= args.rss_limit_gib + args.reserve_gib
            && cgroup_headroom_gib() >= args.rss_limit_gib + args.reserve_gib,
        "not enough memory headroom to start: need {} GiB (RSS ceiling + reserve): {pre}",
        args.rss_limit_gib + args.reserve_gib
    );
    let mut cfg = EngineConfig::new(&args.dir);
    cfg.wal_sync = SyncPolicy::Always;
    let mem_limit = cfg.memtable_hard_limit_bytes;
    let flush_bytes = cfg.memtable_flush_bytes;
    let min_segments = cfg.compaction.min_segments;
    let (engine, _) = Engine::open(cfg.clone()).await?;
    let maint = tokio::spawn(engine.clone().run_maintenance(Duration::from_secs(1)));
    let q = Arc::new(QueryEngine::new(engine.clone(), QueryConfig::default()));

    let t0 = Instant::now();
    let c = Arc::new(Counters::default());
    let n_steps = args.rates.len();
    let logs: Arc<Vec<Mutex<StepLog>>> = Arc::new(
        (0..=n_steps)
            .map(|_| Mutex::new(StepLog::default()))
            .collect(),
    );
    let current_step = Arc::new(AtomicU64::new(0));
    let offered = Arc::new(AtomicU64::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let fixtures: Arc<Mutex<Vec<Fixture>>> = Arc::default();

    // Sampler (own thread: keeps sampling if the runtime is saturated).
    let timeline: Arc<Mutex<Vec<Sample>>> = Arc::default();
    let abort: Arc<Mutex<Option<String>>> = Arc::default();
    let aborted = Arc::new(AtomicBool::new(false));
    let sampler = {
        let (abort, aborted) = (abort.clone(), aborted.clone());
        let (rss_limit, reserve) = (args.rss_limit_gib, args.reserve_gib);
        let smaps_every = args.smaps_every_s;
        let (engine, c, stop, step, offered, timeline) = (
            engine.clone(),
            c.clone(),
            stop.clone(),
            current_step.clone(),
            offered.clone(),
            timeline.clone(),
        );
        let every = Duration::from_millis(args.sample_ms.max(10));
        let dir = args.dir.clone();
        std::thread::Builder::new()
            .name("bench-sampler".into())
            .spawn(move || {
                let mut last_smaps: Option<Instant> = None;
                while !stop.load(Relaxed) {
                    let st = engine.stats();
                    let take_smaps = smaps_every > 0
                        && last_smaps.is_none_or(|t| t.elapsed().as_secs() >= smaps_every);
                    if take_smaps {
                        last_smaps = Some(Instant::now());
                    }
                    let pm = memstats::proc_mem(None);
                    let sample = Sample {
                        t_s: t0.elapsed().as_secs_f64(),
                        step: step.load(Relaxed) as i64,
                        offered_records_per_s: offered.load(Relaxed),
                        sent_records: c.sent_records.load(Relaxed),
                        acked_records: c.acked_records.load(Relaxed),
                        inflight_requests: c.inflight.load(Relaxed),
                        retries: c.retries.load(Relaxed),
                        not_sent_requests: c.not_sent_requests.load(Relaxed),
                        gen_lag_max_ms: c.gen_lag_max_us.swap(0, Relaxed) as f64 / 1e3,
                        ack_ms_max: c.ack_max_us.swap(0, Relaxed) as f64 / 1e3,
                        query_ms_max: c.query_max_us.swap(0, Relaxed) as f64 / 1e3,
                        memtable_bytes: st.memtable_bytes,
                        heap_live_mb: HEAP_LIVE.load(Relaxed) as f64 / 1e6,
                        flushes: st.flushes,
                        flushed_rows: st.flushed_rows,
                        compactions: st.compactions,
                        segments: st.segments,
                        segment_bytes: st.segment_bytes,
                        wal_segments: st.wal_segments,
                        backpressure_rejections: st.backpressure_rejections,
                        rss_mb: rss_mb(),
                        rss_anon_mb: pm.rss_anon_mb,
                        malloc: memstats::mallinfo(),
                        smaps: take_smaps.then(|| memstats::smaps(None)),
                        cpu_seconds: cpu_seconds(),
                        free_gb: free_gb(&dir),
                        mem_available_gib: mem_available_gib(),
                        cgroup_headroom_gib: Some(cgroup_headroom_gib()).filter(|h| h.is_finite()),
                    };
                    let rss_gib = sample.rss_mb * 1e6 / GIB;
                    let reason = if rss_gib > rss_limit {
                        Some(format!(
                            "process RSS {rss_gib:.1} GiB above the {rss_limit} GiB ceiling"
                        ))
                    } else if sample.mem_available_gib < reserve {
                        Some(format!(
                            "host MemAvailable {:.1} GiB below the {reserve} GiB reserve",
                            sample.mem_available_gib
                        ))
                    } else if sample.cgroup_headroom_gib.is_some_and(|h| h < reserve) {
                        Some(format!("cgroup headroom below the {reserve} GiB reserve"))
                    } else {
                        None
                    };
                    if let Some(r) = reason {
                        let mut a = abort.lock().unwrap();
                        if a.is_none() {
                            eprintln!("SAFETY STOP at {:.1} s: {r}", sample.t_s);
                            *a = Some(format!("{r} (t = {:.1} s)", sample.t_s));
                        }
                        aborted.store(true, Relaxed);
                    }
                    timeline.lock().unwrap().push(sample);
                    std::thread::sleep(every);
                }
            })?
    };

    // Diagnostic only: periodic malloc_trim(0), timed, with RSS around it.
    let trimmer = (args.malloc_trim_every_s > 0).then(|| {
        let stop = stop.clone();
        let every = Duration::from_secs(args.malloc_trim_every_s);
        std::thread::Builder::new()
            .name("bench-trim".into())
            .spawn(move || {
                let mut events = Vec::new();
                let mut next = Instant::now() + every;
                while !stop.load(Relaxed) {
                    if Instant::now() < next {
                        std::thread::sleep(Duration::from_millis(100));
                        continue;
                    }
                    next += every;
                    let rss_before_mb = rss_mb();
                    let start = Instant::now();
                    // SAFETY: malloc_trim only takes a pad size.
                    let released = unsafe { libc::malloc_trim(0) } != 0;
                    let ms = start.elapsed().as_secs_f64() * 1e3;
                    events.push(TrimEvent {
                        t_s: t0.elapsed().as_secs_f64(),
                        ms,
                        released,
                        rss_before_mb,
                        rss_after_mb: rss_mb(),
                    });
                }
                events
            })
            .expect("spawn trimmer")
    });

    // Query loop: trace lookup, then service/time count, over all fixtures.
    let idle = Arc::new(AtomicBool::new(false));
    let querier = {
        let idle = idle.clone();
        let (q, fixtures, logs, step, stop, c) = (
            q.clone(),
            fixtures.clone(),
            logs.clone(),
            current_step.clone(),
            stop.clone(),
            c.clone(),
        );
        let pause = Duration::from_millis(args.query_pause_ms);
        tokio::spawn(async move {
            let mut i = 0usize;
            while !stop.load(Relaxed) {
                if idle.load(Relaxed) {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                let fx = {
                    let f = fixtures.lock().unwrap();
                    if f.is_empty() {
                        None
                    } else {
                        Some(f[i % f.len()].clone())
                    }
                };
                let Some(fx) = fx else {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                };
                let s = step.load(Relaxed) as usize;
                let tid = &fx.trace_ids[i % fx.trace_ids.len()];
                let t = Instant::now();
                let r = q.trace(TENANT, tid).await;
                let ms = t.elapsed().as_secs_f64() * 1e3;
                let got = r
                    .as_ref()
                    .map(|b| b.iter().map(|b| b.num_rows() as u64).sum::<u64>());
                let mut err = None;
                if got.as_ref().ok() != Some(&fx.expected_spans_per_trace) {
                    err = Some(format!(
                        "trace {tid} (fixture {}): {got:?}, expected {}",
                        fx.step, fx.expected_spans_per_trace
                    ));
                }
                let sql = format!(
                    "SELECT count(*) FROM logs WHERE service_name = '{}' AND timestamp >= to_timestamp_nanos({}) AND timestamp < to_timestamp_nanos({})",
                    fx.service, fx.from_ns, fx.to_ns
                );
                let t = Instant::now();
                let r = q.sql(TENANT, &sql).await;
                let ms2 = t.elapsed().as_secs_f64() * 1e3;
                c.query_max_us
                    .fetch_max((ms.max(ms2) * 1e3) as u64, Relaxed);
                let got2 = r.as_ref().map(|b| count(b) as u64);
                if got2.as_ref().ok() != Some(&fx.expected_logs) {
                    err = Some(format!(
                        "{} window (fixture {}): {got2:?}, expected {}",
                        fx.service, fx.step, fx.expected_logs
                    ));
                }
                {
                    let mut l = logs[s.min(logs.len() - 1)].lock().unwrap();
                    l.trace_ms.push(ms);
                    l.window_ms.push(ms2);
                    if let Some(e) = err {
                        c.query_mismatches.fetch_add(1, Relaxed);
                        l.mismatches.push(e);
                    }
                }
                i += 1;
                let until = Instant::now() + pause;
                while !stop.load(Relaxed) && Instant::now() < until {
                    tokio::time::sleep(pause.min(Duration::from_millis(100))).await;
                }
            }
        })
    };

    let rt = tokio::runtime::Handle::current();
    let mut steps = Vec::new();
    let mut failures = 0;
    let mut next_pool = {
        let args = args.clone();
        let start = now_ns();
        std::thread::spawn(move || gen_pool(&args, 0, start))
    };
    let mut ran = 0;
    for (step, &rate) in args.rates.iter().enumerate() {
        anyhow::ensure!(
            free_gb(&args.dir) >= args.min_free_gb,
            "free disk below {} GB; stopping",
            args.min_free_gb
        );
        let pool = Arc::new(next_pool.join().expect("pool thread"));
        // Prepare the next step's requests while this step runs.
        next_pool = {
            let args = args.clone();
            let start = now_ns() + args.step_seconds * SEC;
            std::thread::spawn(move || gen_pool(&args, step + 1, start))
        };
        current_step.store(step as u64, Relaxed);
        // Fixtures first, acknowledged before their queries start.
        let (fx, traces, flogs) = fixture_requests(step, now_ns());
        for r in [traces, flogs] {
            loop {
                match engine.ingest(TENANT, r.clone()).await {
                    Ok(_) => break,
                    Err(e) if e.is_retryable() => {
                        tokio::time::sleep(Duration::from_millis(5)).await
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        }
        fixtures.lock().unwrap().push(fx);

        offered.store(rate, Relaxed);
        let start_s = t0.elapsed().as_secs_f64();
        let sent0 = c.sent_records.load(Relaxed);
        let retries0 = c.retries.load(Relaxed);
        let notsent0 = c.not_sent_requests.load(Relaxed);
        let failed0 = c.failed_requests.load(Relaxed);
        let cpu0 = cpu_seconds();
        // Generator: dedicated thread, fixed schedule per signal.
        let generator = {
            let (c, logs, pool, rt, engine, aborted) = (
                c.clone(),
                logs.clone(),
                pool.clone(),
                rt.clone(),
                engine.clone(),
                aborted.clone(),
            );
            let shares = [args.logs_share, args.spans_share, args.metrics_share];
            let (dur, max_inflight) = (Duration::from_secs(args.step_seconds), args.max_inflight);
            std::thread::Builder::new()
                .name("bench-generator".into())
                .spawn(move || {
                    let start = Instant::now();
                    let intervals: Vec<f64> = Sig::ALL
                        .iter()
                        .zip(shares)
                        .map(|(s, sh)| {
                            let rps = rate as f64 * sh / s.per_req() as f64;
                            if rps > 0.0 { 1.0 / rps } else { f64::INFINITY }
                        })
                        .collect();
                    let mut next = [0u64; 3];
                    loop {
                        let el = start.elapsed();
                        if el >= dur || aborted.load(Relaxed) {
                            break;
                        }
                        for (k, sig) in Sig::ALL.iter().enumerate() {
                            loop {
                                let due = Duration::from_secs_f64(intervals[k] * next[k] as f64);
                                if due > el || due >= dur {
                                    break;
                                }
                                let scheduled = start + due;
                                let lag = Instant::now().saturating_duration_since(scheduled);
                                next[k] += 1;
                                if c.inflight.load(Relaxed) >= max_inflight {
                                    c.not_sent_requests.fetch_add(1, Relaxed);
                                    continue;
                                }
                                c.gen_lag_max_us.fetch_max(lag.as_micros() as u64, Relaxed);
                                logs[step]
                                    .lock()
                                    .unwrap()
                                    .gen_lag_ms
                                    .push(lag.as_secs_f64() * 1e3);
                                let reqs = &pool[k];
                                let req = reqs[(next[k] as usize) % reqs.len()].clone();
                                let records = sig.per_req();
                                c.sent_requests.fetch_add(1, Relaxed);
                                c.sent_records.fetch_add(records, Relaxed);
                                c.inflight.fetch_add(1, Relaxed);
                                let (c, logs, engine) = (c.clone(), logs.clone(), engine.clone());
                                rt.spawn(async move {
                                    let mut ok = false;
                                    loop {
                                        match engine.ingest(TENANT, req.clone()).await {
                                            Ok(_) => {
                                                ok = true;
                                                break;
                                            }
                                            Err(e) if e.is_retryable() => {
                                                c.retries.fetch_add(1, Relaxed);
                                                tokio::time::sleep(Duration::from_millis(5)).await;
                                            }
                                            Err(_) => break,
                                        }
                                    }
                                    let ms = scheduled.elapsed().as_secs_f64() * 1e3;
                                    c.inflight.fetch_sub(1, Relaxed);
                                    if ok {
                                        c.ack_max_us.fetch_max((ms * 1e3) as u64, Relaxed);
                                        c.acked_records.fetch_add(records, Relaxed);
                                        let mut l = logs[step].lock().unwrap();
                                        l.request_ms.push(ms);
                                        if scheduled.elapsed() <= dur.saturating_sub(due) {
                                            l.acked_records_in_step += records;
                                        }
                                    } else {
                                        c.failed_requests.fetch_add(1, Relaxed);
                                    }
                                });
                            }
                        }
                        std::thread::sleep(Duration::from_micros(200));
                    }
                })?
        };
        while !generator.is_finished() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        generator.join().expect("generator");
        let end_s = t0.elapsed().as_secs_f64();
        let cpu = cpu_seconds() - cpu0;
        ran = step + 1;

        // Summarize from the timeline and the step log.
        tokio::time::sleep(Duration::from_millis(args.sample_ms + 50)).await;
        let res = summarize_step(
            &args,
            step,
            rate,
            start_s,
            end_s,
            &c,
            [sent0, retries0, notsent0, failed0],
            cpu,
            &logs[step],
            &sampler_snapshot(&engine, &c),
        );
        let mut res = res;
        apply_timeline(
            &mut res,
            &timeline.lock().unwrap(),
            flush_bytes,
            min_segments,
            args.step_seconds,
        );
        eprintln!(
            "step {step}: offered {rate}/s sent {:.0}/s acked {:.0}/s retries {} not_sent {} req p99 {:.1} ms trace p99 {:.1} ms window p99 {:.1} ms memtable {:.0}->{:.0} MB ({:+.2} MB/s late) segments {}->{} stable={}",
            res.sent_records_per_s,
            res.acked_records_per_s,
            res.retries,
            res.not_sent_requests,
            res.request_ms_p99,
            res.trace_query_ms_p99,
            res.window_query_ms_p99,
            res.memtable_mb_start,
            res.memtable_mb_end,
            res.memtable_mb_per_s_late,
            res.segments_start,
            res.segments_end,
            res.verdict.stable
        );
        if let Some(r) = abort.lock().unwrap().clone() {
            res.safety_stop = Some(r);
            res.verdict.stable = false;
        }
        let stable = res.verdict.stable;
        let stop_now = res.safety_stop.is_some();
        steps.push(res);
        failures = if stable { 0 } else { failures + 1 };
        if stop_now || failures >= args.stop_after_failures {
            break;
        }
    }
    drop(next_pool);

    // Drain: offer nothing, keep querying, watch the backlog.
    offered.store(0, Relaxed);
    current_step.store(ran as u64, Relaxed);
    let drain_start = t0.elapsed().as_secs_f64();
    if args.idle_without_queries {
        idle.store(true, Relaxed);
    }
    // After a safety stop, end at once instead of draining.
    let until = Instant::now() + Duration::from_secs(args.drain_seconds);
    while Instant::now() < until && !aborted.load(Relaxed) {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let drain_end = t0.elapsed().as_secs_f64();
    stop.store(true, Relaxed);
    querier.await?;
    sampler.join().expect("sampler");
    let trims = trimmer.map(|t| t.join().expect("trimmer"));
    let timeline = std::mem::take(&mut *timeline.lock().unwrap());
    let drain = {
        let l = logs[ran].lock().unwrap();
        let mut tq = l.trace_ms.clone();
        let mut wq = l.window_ms.clone();
        serde_json::json!({
            "start_s": drain_start,
            "end_s": drain_end,
            "trace_query_ms_p99": pct(&mut tq, 0.99),
            "window_query_ms_p99": pct(&mut wq, 0.99),
            "query_mismatches": l.mismatches,
        })
    };
    eprintln!("drain: {drain}");
    maint.abort();

    // Per-step timeline statistics need the full timeline.
    for s in &mut steps {
        apply_timeline(s, &timeline, flush_bytes, min_segments, args.step_seconds);
    }
    let report = Report {
        git_commit: std::process::Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default(),
        workload: serde_json::json!({
            "tenant": TENANT,
            "records_per_request": {"logs": LOGS_PER_REQ, "spans": SPANS_PER_REQ, "metrics": METRICS_PER_REQ},
            "shape": {
                "logs": "1 resource, 500 records, timestamps over 60 s",
                "spans": "62 traces x 8 spans, start times over 60 s",
                "metrics": "1 series x 5 point types (gauge, sum, histogram, exp. histogram, summary) x 100 points 1 s apart",
            },
            "timestamps": "1 - late_fraction of requests: the minute before the step plus the step; late_fraction: 5-55 minutes before the step",
            "engine": format!("EngineConfig defaults (sync=always, synced watermark, partition 1 h, memtable flush {} MiB per stream, hard limit {} MiB, compaction min_segments {}), run_maintenance(1 s)", flush_bytes >> 20, mem_limit >> 20, min_segments),
            "queries": "back to back with query_pause_ms between pairs: QueryEngine::trace(fixture trace id) expecting 8 spans; SELECT count(*) FROM logs WHERE service_name = fixture AND timestamp in [from, to) expecting 200",
            "harness_overhead": "each send clones a pooled request (the clone runs on the engine's runtime); every allocation updates one shared live-heap counter",
            "allocator": std::env::var("MALLOC_ARENA_MAX").map(|v| format!("glibc, MALLOC_ARENA_MAX={v}")).unwrap_or_else(|_| "glibc defaults".into()),
            "drain": drain,
            "malloc_trim": trims.map(|t| serde_json::json!({
                "every_s": args.malloc_trim_every_s,
                "calls": t.len(),
                "total_ms": t.iter().map(|x| x.ms).sum::<f64>(),
                "max_ms": t.iter().map(|x| x.ms).fold(0.0, f64::max),
                "events": t,
            })),
        }),
        criteria: serde_json::json!({
            "generator_kept_up": "no request skipped for the in-flight cap, and generator lag p99 <= 50 ms",
            "acknowledged_offered": "records acknowledged within the step >= 98% of offered, and in-flight requests at step end <= 1 s of offered requests",
            "no_backpressure": "no retryable rejection during the step",
            "memtable_not_growing": "not (memtable bytes at step end > 2 x 3 streams x flush threshold (384 MiB) and memtable slope over the last two thirds of the step x step length >= one flush threshold (64 MiB))",
            "compaction_keeping_up": "live segments grow by at most 2 x min_segments x 3 streams over the last two thirds of the step",
            "queries_correct": "every fixture query returned the expected count",
            "stable": "all of the above",
            "safety_stop": format!("the run ends at once (no drain) if process RSS exceeds {} GiB, or host MemAvailable or cgroup headroom falls below {} GiB; a run starts only with at least {} GiB of both", args.rss_limit_gib, args.reserve_gib, args.rss_limit_gib + args.reserve_gib),
        }),
        fixtures: fixtures.lock().unwrap().clone(),
        headroom_before_start: pre.clone(),
        safety_stop: abort.lock().unwrap().clone(),
        args: args.clone(),
        steps,
        timeline,
    };
    std::fs::write(&args.out, serde_json::to_string_pretty(&report)?)?;
    eprintln!("wrote {}", args.out.display());
    Ok(())
}

fn sampler_snapshot(engine: &Engine, c: &Counters) -> (u64, u64) {
    (engine.stats().memtable_bytes, c.inflight.load(Relaxed))
}

#[allow(clippy::too_many_arguments)]
fn summarize_step(
    args: &Args,
    step: usize,
    rate: u64,
    start_s: f64,
    end_s: f64,
    c: &Counters,
    before: [u64; 4],
    cpu: f64,
    log: &Mutex<StepLog>,
    now: &(u64, u64),
) -> StepResult {
    let secs = end_s - start_s;
    let [sent0, retries0, notsent0, failed0] = before;
    let mut l = log.lock().unwrap();
    let acked_in_step = l.acked_records_in_step;
    let sent = c.sent_records.load(Relaxed) - sent0;
    let retries = c.retries.load(Relaxed) - retries0;
    let not_sent = c.not_sent_requests.load(Relaxed) - notsent0;
    let failed = c.failed_requests.load(Relaxed) - failed0;
    let mut req = l.request_ms.clone();
    let mut lag = l.gen_lag_ms.clone();
    let mut tq = l.trace_ms.clone();
    let mut wq = l.window_ms.clone();
    let lag_p99 = pct(&mut lag, 0.99);
    let lag_max = lag.last().copied().unwrap_or(0.0);
    let offered_req_per_s: f64 = [args.logs_share, args.spans_share, args.metrics_share]
        .iter()
        .zip(Sig::ALL)
        .map(|(sh, s)| rate as f64 * sh / s.per_req() as f64)
        .sum();
    let inflight_end = now.1;
    let mismatches = std::mem::take(&mut l.mismatches);
    let acked_frac = acked_in_step as f64 / (rate as f64 * secs).max(1.0);
    StepResult {
        step: step as i64,
        offered_records_per_s: rate,
        start_s,
        end_s,
        sent_records_per_s: sent as f64 / secs,
        acked_records_per_s: acked_in_step as f64 / secs,
        acked_fraction_of_offered: acked_frac,
        retries,
        not_sent_requests: not_sent,
        failed_requests: failed,
        inflight_at_end: inflight_end,
        generator_lag_ms_p99: lag_p99,
        generator_lag_ms_max: lag_max,
        request_ms_p50: pct(&mut req, 0.50),
        request_ms_p99: pct(&mut req, 0.99),
        request_ms_max: req.last().copied().unwrap_or(0.0),
        trace_query_ms_p50: pct(&mut tq, 0.50),
        trace_query_ms_p99: pct(&mut tq, 0.99),
        trace_queries: tq.len(),
        window_query_ms_p50: pct(&mut wq, 0.50),
        window_query_ms_p99: pct(&mut wq, 0.99),
        window_queries: wq.len(),
        query_mismatches: mismatches.clone(),
        rss_mb_max: 0.0,
        rss_mb_end: 0.0,
        heap_live_mb_max: 0.0,
        heap_live_mb_end: 0.0,
        memtable_mb_start: 0.0,
        memtable_mb_end: now.0 as f64 / 1e6,
        memtable_mb_max: 0.0,
        memtable_mb_per_s_late: 0.0,
        flushes: 0,
        compactions: 0,
        segments_start: 0,
        segments_end: 0,
        segments_late_growth: 0,
        cpu_seconds_per_million_acked: cpu / (acked_in_step as f64 / 1e6).max(1e-9),
        safety_stop: None,
        verdict: Verdict {
            generator_kept_up: not_sent == 0 && lag_p99 <= 50.0,
            acknowledged_offered: acked_frac >= 0.98
                && (inflight_end as f64) <= offered_req_per_s.max(1.0),
            no_backpressure: retries == 0,
            queries_correct: mismatches.is_empty(),
            // Filled in from the timeline below.
            memtable_not_growing: true,
            compaction_keeping_up: true,
            stable: false,
        },
    }
}

/// Timeline-derived fields; called again with the full timeline at the end.
fn apply_timeline(
    s: &mut StepResult,
    tl: &[Sample],
    flush_bytes: usize,
    min_segments: usize,
    step_seconds: u64,
) {
    let pts: Vec<&Sample> = tl
        .iter()
        .filter(|x| x.t_s >= s.start_s && x.t_s <= s.end_s)
        .collect();
    if pts.is_empty() {
        return;
    }
    let first = pts[0];
    let last = pts[pts.len() - 1];
    s.rss_mb_max = pts.iter().map(|x| x.rss_mb).fold(0.0, f64::max);
    s.rss_mb_end = last.rss_mb;
    s.heap_live_mb_max = pts.iter().map(|x| x.heap_live_mb).fold(0.0, f64::max);
    s.heap_live_mb_end = last.heap_live_mb;
    s.memtable_mb_start = first.memtable_bytes as f64 / 1e6;
    s.memtable_mb_end = last.memtable_bytes as f64 / 1e6;
    s.memtable_mb_max = pts.iter().map(|x| x.memtable_bytes).max().unwrap_or(0) as f64 / 1e6;
    s.flushes = last.flushes - first.flushes;
    s.compactions = last.compactions - first.compactions;
    s.segments_start = first.segments;
    s.segments_end = last.segments;
    let cut = s.start_s + (s.end_s - s.start_s) / 3.0;
    let late: Vec<&&Sample> = pts.iter().filter(|x| x.t_s >= cut).collect();
    let mem: Vec<(f64, f64)> = late
        .iter()
        .map(|x| (x.t_s, x.memtable_bytes as f64 / 1e6))
        .collect();
    s.memtable_mb_per_s_late = slope(&mem);
    s.segments_late_growth = late
        .last()
        .map(|x| x.segments as i64 - late[0].segments as i64)
        .unwrap_or(0);
    // Backlog: above the working size the flush thresholds allow (an active
    // and a flushing memtable for each of the 3 streams) and still rising.
    let working = 2.0 * 3.0 * flush_bytes as f64;
    s.verdict.memtable_not_growing = !(s.memtable_mb_end * 1e6 > working
        && s.memtable_mb_per_s_late * step_seconds as f64 * 1e6 >= flush_bytes as f64);
    s.verdict.compaction_keeping_up = s.segments_late_growth <= (2 * min_segments * 3) as i64;
    let v = &mut s.verdict;
    v.stable = v.generator_kept_up
        && v.acknowledged_offered
        && v.no_backpressure
        && v.memtable_not_growing
        && v.compaction_keeping_up
        && v.queries_correct
        && s.safety_stop.is_none();
}
