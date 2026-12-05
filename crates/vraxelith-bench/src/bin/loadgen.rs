//! Load generator for the sustained mixed-load workload against a running
//! server (PLAN step 12, R-28): the same requests, signal mix, timestamps,
//! fixtures and queries as `sustained`, sent from a separate process at a
//! fixed offered rate over OTLP/gRPC, with queries over the HTTP API.
//!
//! It samples the server's and its own memory and CPU separately from
//! `/proc` (RSS, anonymous resident memory, resident memory by mapping
//! kind), polls the server's `/admin/stats` for engine counters, and keeps
//! the same memory guards: it refuses to start without headroom, and on a
//! breach it stops sending and terminates the server.
//!
//! Differences from the in-process harness are part of the comparison:
//! requests are protobuf-encoded here and decoded by the server's gRPC
//! stack instead of being handed over as decoded structs, acknowledgements
//! travel over HTTP/2, and queries return JSON over HTTP.
//!
//! With an OpenTelemetry Collector between the generator and the server
//! (`--grpc` is then the Collector's OTLP receiver), acknowledgements come
//! from the Collector. Options for that setup, all off by default:
//! `--collector-pid` (CPU/RSS sampling and a safety ceiling),
//! `--collector-metrics` / `--server-metrics` (Prometheus scrapes per
//! sample, plus a final raw scrape), `--fixture-wait-s` (wait until the
//! fixtures are queryable before queries start), `--probe-every-s` (one
//! log record every N s; time from its acknowledgement until the server
//! returns it) and `--final-counts` (row counts per table after the idle
//! period). Offered and acknowledged records are also kept per signal.

#[path = "../memstats.rs"]
mod memstats;

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use serde::Serialize;
use tonic::transport::Channel;
use vraxelith_model::{hex_lower, synth};
use vraxelith_storage::OtlpRequest;

const SEC: u64 = 1_000_000_000;
const TENANT: &str = "bench";
const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

// Same request shapes and fixtures as `sustained`.
const LOGS_PER_REQ: u64 = 500;
const TRACES_PER_REQ: usize = 62;
const SPANS_PER_TRACE: usize = 8;
const SPANS_PER_REQ: u64 = (TRACES_PER_REQ * SPANS_PER_TRACE) as u64;
const METRIC_POINTS: usize = 100;
const METRICS_PER_REQ: u64 = 5 * METRIC_POINTS as u64;
const FIXTURE_TRACES: usize = 4;
const FIXTURE_LOGS: usize = 200;

#[derive(Parser, Debug, Clone, Serialize)]
struct Args {
    /// OTLP/gRPC endpoint, e.g. http://127.0.0.1:4317.
    #[arg(long)]
    grpc: String,
    /// HTTP API base, e.g. http://127.0.0.1:4318.
    #[arg(long)]
    http: String,
    /// Server process id (for /proc sampling and the safety stop).
    #[arg(long)]
    server_pid: u32,
    #[arg(long)]
    out: std::path::PathBuf,
    /// Offered rate, records/s.
    #[arg(long, default_value_t = 25_000)]
    rate: u64,
    /// Load period (ingest and queries).
    #[arg(long, default_value_t = 480)]
    load_seconds: u64,
    /// Idle period after the load: nothing is sent or queried.
    #[arg(long, default_value_t = 120)]
    idle_seconds: u64,
    #[arg(long, default_value_t = 0.5)]
    logs_share: f64,
    #[arg(long, default_value_t = 0.3)]
    spans_share: f64,
    #[arg(long, default_value_t = 0.2)]
    metrics_share: f64,
    #[arg(long, default_value_t = 0.1)]
    late_fraction: f64,
    #[arg(long, default_value_t = 64)]
    pool: usize,
    #[arg(long, default_value_t = 2048)]
    max_inflight: u64,
    #[arg(long, default_value_t = 1000)]
    sample_ms: u64,
    #[arg(long, default_value_t = 250)]
    query_pause_ms: u64,
    /// Send no queries (ingestion-only profiles); fixtures are still written.
    #[arg(long, default_value_t = false)]
    no_queries: bool,
    #[arg(long, default_value_t = 5)]
    smaps_every_s: u64,
    /// Safety stop: server RSS ceiling (GiB).
    #[arg(long, default_value_t = 16.0)]
    rss_limit_gib: f64,
    /// Safety stop: host MemAvailable reserve (GiB).
    #[arg(long, default_value_t = 6.0)]
    reserve_gib: f64,
    /// Collector process id between the generator and the server.
    #[arg(long)]
    collector_pid: Option<u32>,
    /// Safety stop: Collector RSS ceiling (GiB).
    #[arg(long, default_value_t = 4.0)]
    collector_rss_limit_gib: f64,
    /// Collector internal Prometheus metrics URL, scraped once per sample.
    #[arg(long)]
    collector_metrics: Option<String>,
    /// Server Prometheus metrics URL (`.../metrics`), scraped once per sample.
    #[arg(long)]
    server_metrics: Option<String>,
    /// Wait up to this long for the fixtures to become queryable before
    /// queries start (0: assume they are visible when acknowledged).
    #[arg(long, default_value_t = 0)]
    fixture_wait_s: u64,
    /// During load, send one probe log record every N seconds and time it
    /// from acknowledgement until a query returns it (0: off).
    #[arg(long, default_value_t = 0)]
    probe_every_s: u64,
    /// After the idle period, count each table's rows on the server.
    #[arg(long, default_value_t = false)]
    final_counts: bool,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64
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

/// The `sustained` pool for step 0 (identical seeds and timestamps).
fn gen_pool(args: &Args, start_ns: u64) -> Vec<Vec<OtlpRequest>> {
    let step = 0u64;
    let mut rng = synth::Rng::new(0x5eed + step);
    let mut out = Vec::new();
    for sig in 0..3u64 {
        let mut v = Vec::with_capacity(args.pool);
        for i in 0..args.pool {
            let seed = (step << 32) | (sig << 24) | i as u64;
            let late = (rng.below(1_000_000) as f64) < args.late_fraction * 1e6;
            let base = if late {
                start_ns - (5 * 60 + rng.below(50 * 60)) * SEC
            } else {
                start_ns - 60 * SEC + rng.below(args.load_seconds.max(1)) * SEC
            };
            v.push(match sig {
                0 => OtlpRequest::Logs(synth::logs_request(
                    seed,
                    1,
                    LOGS_PER_REQ as usize,
                    base,
                    60 * SEC,
                )),
                1 => OtlpRequest::Traces(
                    synth::traces_request(seed, TRACES_PER_REQ, SPANS_PER_TRACE, base, 60 * SEC).0,
                ),
                _ => {
                    OtlpRequest::Metrics(synth::metrics_request(seed, 1, METRIC_POINTS, base, SEC))
                }
            });
        }
        out.push(v);
    }
    out
}

#[derive(Clone, Serialize)]
struct Fixture {
    trace_ids: Vec<String>,
    service: String,
    from_ns: u64,
    to_ns: u64,
}

fn fixture_requests(now: u64) -> (Fixture, OtlpRequest, OtlpRequest) {
    let step = 0u64;
    let base = now - 10 * SEC;
    let span = 10 * SEC;
    let (traces, ids) = synth::traces_request(
        0xF1_0000_0000 + step,
        FIXTURE_TRACES,
        SPANS_PER_TRACE,
        base,
        span,
    );
    let service = format!("fixture-{step}");
    let mut logs = synth::logs_request(0xF2_0000_0000 + step, 1, FIXTURE_LOGS, base, span);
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
            trace_ids: ids.iter().map(|t| hex_lower(t)).collect(),
            service,
            from_ns: base,
            to_ns: base + span,
        },
        OtlpRequest::Traces(traces),
        OtlpRequest::Logs(logs),
    )
}

#[derive(Clone)]
struct Clients {
    logs: LogsServiceClient<Channel>,
    traces: TraceServiceClient<Channel>,
    metrics: MetricsServiceClient<Channel>,
}

enum SendError {
    Retryable,
    Fatal(String),
}

impl Clients {
    async fn send(&mut self, r: OtlpRequest) -> Result<(), SendError> {
        fn req<T>(m: T) -> tonic::Request<T> {
            let mut r = tonic::Request::new(m);
            r.metadata_mut()
                .insert("x-tenant-id", TENANT.parse().expect("ascii"));
            r
        }
        let res = match r {
            OtlpRequest::Logs(m) => self.logs.export(req(m)).await.map(|_| ()),
            OtlpRequest::Traces(m) => self.traces.export(req(m)).await.map(|_| ()),
            OtlpRequest::Metrics(m) => self.metrics.export(req(m)).await.map(|_| ()),
        };
        res.map_err(|s| match s.code() {
            tonic::Code::Unavailable | tonic::Code::ResourceExhausted => SendError::Retryable,
            _ => SendError::Fatal(s.to_string()),
        })
    }
}

#[derive(Default)]
struct Counters {
    sent_records: AtomicU64,
    acked_records: AtomicU64,
    /// Per signal (logs, spans, metric points): scheduled, and acknowledged.
    offered_by_signal: [AtomicU64; 3],
    acked_by_signal: [AtomicU64; 3],
    inflight: AtomicU64,
    retries: AtomicU64,
    not_sent_requests: AtomicU64,
    failed_requests: AtomicU64,
    gen_lag_max_us: AtomicU64,
    ack_max_us: AtomicU64,
    query_max_us: AtomicU64,
    /// Microseconds since t0 of the latest acknowledgement (0: none yet).
    last_ack_us: AtomicU64,
}

/// Log acknowledgement gaps (no request acknowledged at all) above this.
const ACK_GAP_LOG_US: u64 = 100_000;

/// A period with no acknowledgement, ending at `end_s` on the timeline.
#[derive(Serialize, Clone)]
struct AckGap {
    end_s: f64,
    ms: f64,
}

#[derive(Default)]
struct Log {
    request_ms: Vec<f64>,
    ack_gaps: Vec<AckGap>,
    gen_lag_ms: Vec<f64>,
    trace_ms: Vec<f64>,
    window_ms: Vec<f64>,
    mismatches: Vec<String>,
    first_error: Option<String>,
}

#[derive(Serialize, Clone, Default)]
struct EngineCounters {
    memtable_bytes: u64,
    flushes: u64,
    compactions: u64,
    segments: u64,
    ingested_rows: u64,
}

#[derive(Serialize, Clone)]
struct Sample {
    t_s: f64,
    phase: &'static str,
    offered_records_per_s: u64,
    sent_records: u64,
    acked_records: u64,
    inflight_requests: u64,
    retries: u64,
    not_sent_requests: u64,
    gen_lag_max_ms: f64,
    ack_ms_max: f64,
    query_ms_max: f64,
    server: memstats::ProcMem,
    server_cpu_seconds: f64,
    server_smaps: Option<memstats::Smaps>,
    engine: EngineCounters,
    generator: memstats::ProcMem,
    generator_cpu_seconds: f64,
    mem_available_gib: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    collector: Option<memstats::ProcMem>,
    #[serde(skip_serializing_if = "Option::is_none")]
    collector_cpu_seconds: Option<f64>,
    /// Latest scrapes (series -> value; histogram buckets omitted).
    #[serde(skip_serializing_if = "Option::is_none")]
    collector_metrics: Option<std::collections::BTreeMap<String, f64>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_metrics: Option<std::collections::BTreeMap<String, f64>>,
}

#[derive(Serialize)]
struct Phase {
    name: &'static str,
    start_s: f64,
    end_s: f64,
    offered_records_per_s: u64,
    acked_records_per_s: f64,
    retries: u64,
    not_sent_requests: u64,
    failed_requests: u64,
    generator_lag_ms_p99: f64,
    request_ms_p50: f64,
    request_ms_p99: f64,
    request_ms_max: f64,
    trace_query_ms_p50: f64,
    trace_query_ms_p99: f64,
    window_query_ms_p50: f64,
    window_query_ms_p99: f64,
    queries: usize,
    query_mismatches: Vec<String>,
    server_cpu_seconds: f64,
    server_cpu_seconds_per_million_acked: f64,
    generator_cpu_seconds: f64,
    generator_cpu_seconds_per_million_acked: f64,
    server_rss_mb_start: f64,
    server_rss_mb_end: f64,
    server_rss_mb_max: f64,
    generator_rss_mb_max: f64,
    /// Logs, spans, metric points.
    offered_records_by_signal: [u64; 3],
    acked_records_by_signal: [u64; 3],
    #[serde(skip_serializing_if = "Option::is_none")]
    collector_cpu_seconds: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    collector_rss_mb_max: Option<f64>,
}

/// One end-to-end probe: a single log record sent through `--grpc`.
#[derive(Serialize, Clone)]
struct Probe {
    t_s: f64,
    /// Until acknowledged by `--grpc`.
    ack_ms: f64,
    /// From that acknowledgement until a server query returned the record
    /// (`None`: not seen within 60 s). Resolution: the 50 ms poll interval
    /// plus one query.
    visible_after_ack_ms: Option<f64>,
}

#[derive(Serialize)]
struct Report {
    args: Args,
    git_commit: String,
    server_allocator: String,
    headroom_before_start: serde_json::Value,
    safety_stop: Option<String>,
    first_error: Option<String>,
    fixture: Fixture,
    /// CLOCK_MONOTONIC seconds at t0, to align with server-side events.
    t0_monotonic_s: f64,
    /// Every acknowledgement gap above 100 ms (load and idle).
    ack_gaps: Vec<AckGap>,
    phases: Vec<Phase>,
    timeline: Vec<Sample>,
    /// Time from the fixtures' acknowledgement until both fixture queries
    /// returned them (with `--fixture-wait-s`).
    #[serde(skip_serializing_if = "Option::is_none")]
    fixture_visible_ms: Option<f64>,
    probes: Vec<Probe>,
    /// Rows per table after the idle period (`--final-counts`); logs and
    /// spans include the fixtures and probes.
    #[serde(skip_serializing_if = "Option::is_none")]
    final_table_counts: Option<std::collections::BTreeMap<String, u64>>,
    /// Raw final scrapes (with histogram buckets), after the idle period.
    #[serde(skip_serializing_if = "Option::is_none")]
    collector_metrics_final: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    server_metrics_final: Option<String>,
}

/// Prometheus text -> series -> value, without histogram buckets.
fn parse_prometheus(text: &str) -> std::collections::BTreeMap<String, f64> {
    text.lines()
        .filter(|l| !l.starts_with('#') && !l.trim().is_empty())
        .filter_map(|l| {
            let (k, v) = l.rsplit_once(' ')?;
            let name = k.split('{').next()?;
            if name.ends_with("_bucket") {
                return None;
            }
            Some((k.to_string(), v.parse::<f64>().ok()?))
        })
        .collect()
}

async fn scrape(http: &reqwest::Client, url: &str) -> Option<String> {
    http.get(url).send().await.ok()?.text().await.ok()
}

async fn count_rows(http: &reqwest::Client, base: &str, sql: &str) -> Option<u64> {
    http.post(format!("{base}/api/v1/query"))
        .header("x-tenant-id", TENANT)
        .json(&serde_json::json!({ "sql": sql }))
        .send()
        .await
        .ok()?
        .json::<serde_json::Value>()
        .await
        .ok()?
        .get("rows")?
        .get(0)?
        .get("n")?
        .as_u64()
}

fn monotonic_s() -> f64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: clock_gettime writes into the provided timespec.
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    ts.tv_sec as f64 + ts.tv_nsec as f64 / 1e9
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_by(|a, b| a.total_cmp(b));
    v[((v.len() as f64 - 1.0) * p).round() as usize]
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let pre = serde_json::json!({ "mem_available_gib": mem_available_gib() });
    eprintln!("headroom before start: {pre}");
    anyhow::ensure!(
        mem_available_gib() >= args.rss_limit_gib + args.reserve_gib,
        "not enough memory headroom to start: {pre}"
    );
    let server_env =
        std::fs::read(format!("/proc/{}/environ", args.server_pid)).unwrap_or_default();
    let server_allocator = server_env
        .split(|b| *b == 0)
        .find_map(|kv| {
            std::str::from_utf8(kv)
                .ok()?
                .strip_prefix("MALLOC_ARENA_MAX=")
        })
        .map(|v| format!("glibc, MALLOC_ARENA_MAX={v}"))
        .unwrap_or_else(|| "glibc defaults".into());

    let channel = Channel::from_shared(args.grpc.clone())?.connect().await?;
    let clients = Clients {
        logs: LogsServiceClient::new(channel.clone()),
        traces: TraceServiceClient::new(channel.clone()),
        metrics: MetricsServiceClient::new(channel),
    };
    let http = reqwest::Client::new();

    let t0 = Instant::now();
    let t0_monotonic_s = monotonic_s();
    let c = Arc::new(Counters::default());
    let log = Arc::new(Mutex::new(Log::default()));
    let stop = Arc::new(AtomicBool::new(false));
    let idle = Arc::new(AtomicBool::new(false));
    let aborted = Arc::new(AtomicBool::new(false));
    let abort_reason: Arc<Mutex<Option<String>>> = Arc::default();
    let offered = Arc::new(AtomicU64::new(0));
    let engine_counters: Arc<Mutex<EngineCounters>> = Arc::default();
    let timeline: Arc<Mutex<Vec<Sample>>> = Arc::default();

    // Engine counters from /admin/stats, once a second.
    {
        let (http, base, ec, stop) = (
            http.clone(),
            args.http.clone(),
            engine_counters.clone(),
            stop.clone(),
        );
        tokio::spawn(async move {
            while !stop.load(Relaxed) {
                if let Ok(r) = http
                    .get(format!("{base}/admin/stats"))
                    .header("x-tenant-id", TENANT)
                    .send()
                    .await
                    && let Ok(v) = r.json::<serde_json::Value>().await
                {
                    let g = |k: &str| v.get(k).and_then(|x| x.as_u64()).unwrap_or(0);
                    *ec.lock().unwrap() = EngineCounters {
                        memtable_bytes: g("memtable_bytes"),
                        flushes: g("flushes"),
                        compactions: g("compactions"),
                        segments: g("segments"),
                        ingested_rows: g("ingested_rows"),
                    };
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    // Collector and server Prometheus scrapes, once a second.
    type Scrape = Arc<Mutex<Option<std::collections::BTreeMap<String, f64>>>>;
    let collector_scrape: Scrape = Arc::default();
    let server_scrape: Scrape = Arc::default();
    for (url, slot) in [
        (args.collector_metrics.clone(), collector_scrape.clone()),
        (args.server_metrics.clone(), server_scrape.clone()),
    ] {
        let Some(url) = url else { continue };
        let (http, stop) = (http.clone(), stop.clone());
        tokio::spawn(async move {
            while !stop.load(Relaxed) {
                if let Some(t) = scrape(&http, &url).await {
                    *slot.lock().unwrap() = Some(parse_prometheus(&t));
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
    }

    // Sampler and safety stop (own thread).
    let sampler = {
        let (c, stop, idle, aborted, reason, offered, ec, timeline) = (
            c.clone(),
            stop.clone(),
            idle.clone(),
            aborted.clone(),
            abort_reason.clone(),
            offered.clone(),
            engine_counters.clone(),
            timeline.clone(),
        );
        let pid = args.server_pid;
        let (cpid, climit) = (args.collector_pid, args.collector_rss_limit_gib);
        let (cscrape, sscrape) = (collector_scrape.clone(), server_scrape.clone());
        let every = Duration::from_millis(args.sample_ms);
        let (limit, reserve, smaps_every) =
            (args.rss_limit_gib, args.reserve_gib, args.smaps_every_s);
        std::thread::spawn(move || {
            let mut last_smaps: Option<Instant> = None;
            while !stop.load(Relaxed) {
                let take = smaps_every > 0
                    && last_smaps.is_none_or(|t| t.elapsed().as_secs() >= smaps_every);
                if take {
                    last_smaps = Some(Instant::now());
                }
                let server = memstats::proc_mem(Some(pid));
                let s = Sample {
                    t_s: t0.elapsed().as_secs_f64(),
                    phase: if idle.load(Relaxed) { "idle" } else { "load" },
                    offered_records_per_s: offered.load(Relaxed),
                    sent_records: c.sent_records.load(Relaxed),
                    acked_records: c.acked_records.load(Relaxed),
                    inflight_requests: c.inflight.load(Relaxed),
                    retries: c.retries.load(Relaxed),
                    not_sent_requests: c.not_sent_requests.load(Relaxed),
                    gen_lag_max_ms: c.gen_lag_max_us.swap(0, Relaxed) as f64 / 1e3,
                    ack_ms_max: c.ack_max_us.swap(0, Relaxed) as f64 / 1e3,
                    query_ms_max: c.query_max_us.swap(0, Relaxed) as f64 / 1e3,
                    server,
                    server_cpu_seconds: memstats::cpu_seconds_of(pid),
                    server_smaps: take.then(|| memstats::smaps(Some(pid))),
                    engine: ec.lock().unwrap().clone(),
                    generator: memstats::proc_mem(None),
                    generator_cpu_seconds: memstats::cpu_seconds_of(std::process::id()),
                    mem_available_gib: mem_available_gib(),
                    collector: cpid.map(|p| memstats::proc_mem(Some(p))),
                    collector_cpu_seconds: cpid.map(memstats::cpu_seconds_of),
                    collector_metrics: cscrape.lock().unwrap().clone(),
                    server_metrics: sscrape.lock().unwrap().clone(),
                };
                let collector_rss_gib = s
                    .collector
                    .map_or(0.0, |m| m.rss_mb * 1024.0 * 1024.0 / GIB);
                let breach = if server.rss_mb * 1024.0 * 1024.0 / GIB > limit {
                    Some(format!(
                        "server RSS {:.1} GiB above the {limit} GiB ceiling",
                        server.rss_mb / 1024.0
                    ))
                } else if collector_rss_gib > climit {
                    Some(format!(
                        "Collector RSS {collector_rss_gib:.1} GiB above the {climit} GiB ceiling"
                    ))
                } else if s.mem_available_gib < reserve {
                    Some(format!(
                        "host MemAvailable {:.1} GiB below the {reserve} GiB reserve",
                        s.mem_available_gib
                    ))
                } else {
                    None
                };
                if let Some(r) = breach
                    && !aborted.swap(true, Relaxed)
                {
                    eprintln!("SAFETY STOP at {:.1} s: {r}; terminating the server", s.t_s);
                    *reason.lock().unwrap() = Some(format!("{r} (t = {:.1} s)", s.t_s));
                    // SAFETY: kill only sends a signal to the given pid.
                    unsafe { libc::kill(pid as i32, libc::SIGKILL) };
                    if let Some(cp) = cpid {
                        // SAFETY: as above.
                        unsafe { libc::kill(cp as i32, libc::SIGKILL) };
                    }
                }
                timeline.lock().unwrap().push(s);
                std::thread::sleep(every);
            }
        })
    };

    // Fixtures, acknowledged before queries start.
    let (fixture, ft, fl) = fixture_requests(now_ns());
    for r in [ft, fl] {
        let mut cl = clients.clone();
        loop {
            match cl.send(r.clone()).await {
                Ok(()) => break,
                Err(SendError::Retryable) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(SendError::Fatal(e)) => anyhow::bail!("fixture: {e}"),
            }
        }
    }
    let window_sql = format!(
        "SELECT count(*) AS n FROM logs WHERE service_name = '{}' AND timestamp >= to_timestamp_nanos({}) AND timestamp < to_timestamp_nanos({})",
        fixture.service, fixture.from_ns, fixture.to_ns
    );
    let mut fixture_visible_ms = None;
    if args.fixture_wait_s > 0 {
        let t = Instant::now();
        let deadline = t + Duration::from_secs(args.fixture_wait_s);
        loop {
            let mut traces_ok = true;
            for tid in &fixture.trace_ids {
                let n = async {
                    http.get(format!("{}/api/v1/traces/{tid}", args.http))
                        .header("x-tenant-id", TENANT)
                        .send()
                        .await
                        .ok()?
                        .json::<serde_json::Value>()
                        .await
                        .ok()?
                        .get("row_count")?
                        .as_u64()
                }
                .await;
                traces_ok &= n == Some(SPANS_PER_TRACE as u64);
            }
            let logs_ok =
                count_rows(&http, &args.http, &window_sql).await == Some(FIXTURE_LOGS as u64);
            if traces_ok && logs_ok {
                fixture_visible_ms = Some(t.elapsed().as_secs_f64() * 1e3);
                break;
            }
            anyhow::ensure!(
                Instant::now() < deadline,
                "fixtures not queryable after {} s",
                args.fixture_wait_s
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        eprintln!(
            "fixtures queryable {:.0} ms after acknowledgement",
            fixture_visible_ms.unwrap_or(0.0)
        );
    }

    // Probes: one log record every N s during load.
    let probes: Arc<Mutex<Vec<Probe>>> = Arc::default();
    let prober = (args.probe_every_s > 0).then(|| {
        let (http, base, stop, idle, probes, clients) = (
            http.clone(),
            args.http.clone(),
            stop.clone(),
            idle.clone(),
            probes.clone(),
            clients.clone(),
        );
        let every = Duration::from_secs(args.probe_every_s);
        tokio::spawn(async move {
            let mut i = 0u64;
            tokio::time::sleep(every).await;
            while !stop.load(Relaxed) && !idle.load(Relaxed) {
                let service = format!("probe-{i}");
                let mut req = synth::logs_request(0xF3_0000_0000 + i, 1, 1, now_ns() - SEC, SEC);
                for rl in &mut req.resource_logs {
                    if let Some(r) = rl.resource.as_mut() {
                        for kv in &mut r.attributes {
                            if kv.key == "service.name" {
                                *kv = synth::kv_str("service.name", service.clone());
                            }
                        }
                    }
                }
                let t_s = t0.elapsed().as_secs_f64();
                let sent = Instant::now();
                let mut cl = clients.clone();
                let acked = loop {
                    match cl.send(OtlpRequest::Logs(req.clone())).await {
                        Ok(()) => break true,
                        Err(SendError::Retryable) => {
                            tokio::time::sleep(Duration::from_millis(5)).await
                        }
                        Err(SendError::Fatal(_)) => break false,
                    }
                };
                if acked {
                    let ack_ms = sent.elapsed().as_secs_f64() * 1e3;
                    let acked_at = Instant::now();
                    let sql =
                        format!("SELECT count(*) AS n FROM logs WHERE service_name = '{service}'");
                    let mut visible = None;
                    while acked_at.elapsed() < Duration::from_secs(60) {
                        if count_rows(&http, &base, &sql).await == Some(1) {
                            visible = Some(acked_at.elapsed().as_secs_f64() * 1e3);
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    probes.lock().unwrap().push(Probe {
                        t_s,
                        ack_ms,
                        visible_after_ack_ms: visible,
                    });
                }
                i += 1;
                tokio::time::sleep(every).await;
            }
        })
    });

    // Queries, back to back, as in `sustained`.
    let querier = {
        let (http, base, fx, stop, idle, log, c) = (
            http.clone(),
            args.http.clone(),
            fixture.clone(),
            stop.clone(),
            idle.clone(),
            log.clone(),
            c.clone(),
        );
        let pause = Duration::from_millis(args.query_pause_ms);
        let no_queries = args.no_queries;
        tokio::spawn(async move {
            let mut i = 0usize;
            while !stop.load(Relaxed) {
                if idle.load(Relaxed) || no_queries {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                let tid = &fx.trace_ids[i % fx.trace_ids.len()];
                let t = Instant::now();
                let r = http
                    .get(format!("{base}/api/v1/traces/{tid}"))
                    .header("x-tenant-id", TENANT)
                    .send()
                    .await;
                let got = match r {
                    Ok(r) => r
                        .json::<serde_json::Value>()
                        .await
                        .ok()
                        .and_then(|v| v.get("row_count")?.as_u64()),
                    Err(_) => None,
                };
                let ms = t.elapsed().as_secs_f64() * 1e3;
                let sql = format!(
                    "SELECT count(*) AS n FROM logs WHERE service_name = '{}' AND timestamp >= to_timestamp_nanos({}) AND timestamp < to_timestamp_nanos({})",
                    fx.service, fx.from_ns, fx.to_ns
                );
                let t = Instant::now();
                let r = http
                    .post(format!("{base}/api/v1/query"))
                    .header("x-tenant-id", TENANT)
                    .json(&serde_json::json!({ "sql": sql }))
                    .send()
                    .await;
                let got2 = match r {
                    Ok(r) => r
                        .json::<serde_json::Value>()
                        .await
                        .ok()
                        .and_then(|v| v.get("rows")?.get(0)?.get("n")?.as_u64()),
                    Err(_) => None,
                };
                let ms2 = t.elapsed().as_secs_f64() * 1e3;
                c.query_max_us
                    .fetch_max((ms.max(ms2) * 1e3) as u64, Relaxed);
                {
                    let mut l = log.lock().unwrap();
                    l.trace_ms.push(ms);
                    l.window_ms.push(ms2);
                    if got != Some(SPANS_PER_TRACE as u64) {
                        l.mismatches.push(format!("trace {tid}: {got:?}"));
                    }
                    if got2 != Some(FIXTURE_LOGS as u64) {
                        l.mismatches.push(format!("window: {got2:?}"));
                    }
                }
                i += 1;
                tokio::time::sleep(pause).await;
            }
        })
    };

    // Load: open-loop generator on its own thread.
    let pool = Arc::new(gen_pool(&args, now_ns()));
    offered.store(args.rate, Relaxed);
    let load_start = t0.elapsed().as_secs_f64();
    let srv_cpu0 = memstats::cpu_seconds_of(args.server_pid);
    let gen_cpu0 = memstats::cpu_seconds_of(std::process::id());
    let col_cpu0 = args.collector_pid.map(memstats::cpu_seconds_of);
    let acked0 = c.acked_records.load(Relaxed);
    let generator = {
        let (c, log, pool, clients, aborted) = (
            c.clone(),
            log.clone(),
            pool.clone(),
            clients.clone(),
            aborted.clone(),
        );
        let rt = tokio::runtime::Handle::current();
        let shares = [args.logs_share, args.spans_share, args.metrics_share];
        let per_req = [LOGS_PER_REQ, SPANS_PER_REQ, METRICS_PER_REQ];
        let (rate, dur, max_inflight) = (
            args.rate,
            Duration::from_secs(args.load_seconds),
            args.max_inflight,
        );
        std::thread::spawn(move || {
            let start = Instant::now();
            let intervals: Vec<f64> = (0..3)
                .map(|k| {
                    let rps = rate as f64 * shares[k] / per_req[k] as f64;
                    if rps > 0.0 { 1.0 / rps } else { f64::INFINITY }
                })
                .collect();
            let mut next = [0u64; 3];
            loop {
                let el = start.elapsed();
                if el >= dur || aborted.load(Relaxed) {
                    break;
                }
                for k in 0..3 {
                    loop {
                        let due = Duration::from_secs_f64(intervals[k] * next[k] as f64);
                        if due > el || due >= dur {
                            break;
                        }
                        let scheduled = start + due;
                        let lag = Instant::now().saturating_duration_since(scheduled);
                        next[k] += 1;
                        c.offered_by_signal[k].fetch_add(per_req[k], Relaxed);
                        if c.inflight.load(Relaxed) >= max_inflight {
                            c.not_sent_requests.fetch_add(1, Relaxed);
                            continue;
                        }
                        c.gen_lag_max_us.fetch_max(lag.as_micros() as u64, Relaxed);
                        log.lock().unwrap().gen_lag_ms.push(lag.as_secs_f64() * 1e3);
                        let reqs = &pool[k];
                        let req = reqs[(next[k] as usize) % reqs.len()].clone();
                        let records = per_req[k];
                        c.sent_records.fetch_add(records, Relaxed);
                        c.inflight.fetch_add(1, Relaxed);
                        let (c, log, mut cl) = (c.clone(), log.clone(), clients.clone());
                        rt.spawn(async move {
                            let mut ok = false;
                            loop {
                                match cl.send(req.clone()).await {
                                    Ok(()) => {
                                        ok = true;
                                        break;
                                    }
                                    Err(SendError::Retryable) => {
                                        c.retries.fetch_add(1, Relaxed);
                                        tokio::time::sleep(Duration::from_millis(5)).await;
                                    }
                                    Err(SendError::Fatal(e)) => {
                                        let mut l = log.lock().unwrap();
                                        l.first_error.get_or_insert(e);
                                        break;
                                    }
                                }
                            }
                            let ms = scheduled.elapsed().as_secs_f64() * 1e3;
                            c.inflight.fetch_sub(1, Relaxed);
                            if ok {
                                c.ack_max_us.fetch_max((ms * 1e3) as u64, Relaxed);
                                c.acked_records.fetch_add(records, Relaxed);
                                c.acked_by_signal[k].fetch_add(records, Relaxed);
                                let now_us = t0.elapsed().as_micros() as u64;
                                let prev_us = c.last_ack_us.swap(now_us, Relaxed);
                                let mut l = log.lock().unwrap();
                                l.request_ms.push(ms);
                                if prev_us > 0 && now_us > prev_us + ACK_GAP_LOG_US {
                                    l.ack_gaps.push(AckGap {
                                        end_s: now_us as f64 / 1e6,
                                        ms: (now_us - prev_us) as f64 / 1e3,
                                    });
                                }
                            } else {
                                c.failed_requests.fetch_add(1, Relaxed);
                            }
                        });
                    }
                }
                std::thread::sleep(Duration::from_micros(200));
            }
        })
    };
    while !generator.is_finished() {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    generator.join().expect("generator");
    // Let in-flight requests finish (bounded) before the idle period.
    let drain_until = Instant::now() + Duration::from_secs(30);
    while c.inflight.load(Relaxed) > 0 && Instant::now() < drain_until && !aborted.load(Relaxed) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let load_end = t0.elapsed().as_secs_f64();
    let srv_cpu1 = memstats::cpu_seconds_of(args.server_pid);
    let gen_cpu1 = memstats::cpu_seconds_of(std::process::id());
    let col_cpu1 = args.collector_pid.map(memstats::cpu_seconds_of);
    let acked = c.acked_records.load(Relaxed) - acked0;

    // Idle: nothing sent or queried.
    offered.store(0, Relaxed);
    idle.store(true, Relaxed);
    let idle_start = t0.elapsed().as_secs_f64();
    let idle_cpu0 = memstats::cpu_seconds_of(args.server_pid);
    let until = Instant::now() + Duration::from_secs(args.idle_seconds);
    while Instant::now() < until && !aborted.load(Relaxed) {
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let idle_end = t0.elapsed().as_secs_f64();
    let idle_cpu1 = memstats::cpu_seconds_of(args.server_pid);
    let final_table_counts = if args.final_counts {
        let mut m = std::collections::BTreeMap::new();
        for t in ["logs", "spans", "metrics"] {
            if let Some(n) =
                count_rows(&http, &args.http, &format!("SELECT count(*) AS n FROM {t}")).await
            {
                m.insert(t.to_string(), n);
            }
        }
        Some(m)
    } else {
        None
    };
    let collector_metrics_final = match &args.collector_metrics {
        Some(u) => scrape(&http, u).await,
        None => None,
    };
    let server_metrics_final = match &args.server_metrics {
        Some(u) => scrape(&http, u).await,
        None => None,
    };
    stop.store(true, Relaxed);
    let _ = querier.await;
    if let Some(p) = prober {
        let _ = p.await;
    }
    sampler.join().expect("sampler");
    let timeline = std::mem::take(&mut *timeline.lock().unwrap());

    let in_phase = |a: f64, b: f64| -> Vec<&Sample> {
        timeline
            .iter()
            .filter(|s| s.t_s >= a && s.t_s <= b)
            .collect()
    };
    let mut l = std::mem::take(&mut *log.lock().unwrap());
    let secs = load_end - load_start;
    let lp = in_phase(load_start, load_end);
    let ip = in_phase(idle_start, idle_end);
    let phase_rss = |v: &[&Sample]| {
        (
            v.first().map(|s| s.server.rss_mb).unwrap_or(0.0),
            v.last().map(|s| s.server.rss_mb).unwrap_or(0.0),
            v.iter().map(|s| s.server.rss_mb).fold(0.0, f64::max),
            v.iter().map(|s| s.generator.rss_mb).fold(0.0, f64::max),
        )
    };
    let (ls, le, lm, lg) = phase_rss(&lp);
    let (is, ie, im, ig) = phase_rss(&ip);
    let collector_rss_max = |v: &[&Sample]| {
        args.collector_pid.map(|_| {
            v.iter()
                .filter_map(|s| s.collector.map(|m| m.rss_mb))
                .fold(0.0, f64::max)
        })
    };
    let by = |a: &[AtomicU64; 3]| [a[0].load(Relaxed), a[1].load(Relaxed), a[2].load(Relaxed)];
    let load = Phase {
        name: "load",
        start_s: load_start,
        end_s: load_end,
        offered_records_per_s: args.rate,
        acked_records_per_s: acked as f64 / secs,
        retries: c.retries.load(Relaxed),
        not_sent_requests: c.not_sent_requests.load(Relaxed),
        failed_requests: c.failed_requests.load(Relaxed),
        generator_lag_ms_p99: pct(&mut l.gen_lag_ms, 0.99),
        request_ms_p50: pct(&mut l.request_ms, 0.50),
        request_ms_p99: pct(&mut l.request_ms, 0.99),
        request_ms_max: l.request_ms.last().copied().unwrap_or(0.0),
        trace_query_ms_p50: pct(&mut l.trace_ms, 0.50),
        trace_query_ms_p99: pct(&mut l.trace_ms, 0.99),
        window_query_ms_p50: pct(&mut l.window_ms, 0.50),
        window_query_ms_p99: pct(&mut l.window_ms, 0.99),
        queries: l.trace_ms.len(),
        query_mismatches: l.mismatches.clone(),
        server_cpu_seconds: srv_cpu1 - srv_cpu0,
        server_cpu_seconds_per_million_acked: (srv_cpu1 - srv_cpu0)
            / (acked as f64 / 1e6).max(1e-9),
        generator_cpu_seconds: gen_cpu1 - gen_cpu0,
        generator_cpu_seconds_per_million_acked: (gen_cpu1 - gen_cpu0)
            / (acked as f64 / 1e6).max(1e-9),
        server_rss_mb_start: ls,
        server_rss_mb_end: le,
        server_rss_mb_max: lm,
        generator_rss_mb_max: lg,
        offered_records_by_signal: by(&c.offered_by_signal),
        acked_records_by_signal: by(&c.acked_by_signal),
        collector_cpu_seconds: col_cpu0.zip(col_cpu1).map(|(a, b)| b - a),
        collector_rss_mb_max: collector_rss_max(&lp),
    };
    let idle_phase = Phase {
        name: "idle",
        start_s: idle_start,
        end_s: idle_end,
        offered_records_per_s: 0,
        acked_records_per_s: 0.0,
        retries: 0,
        not_sent_requests: 0,
        failed_requests: 0,
        generator_lag_ms_p99: 0.0,
        request_ms_p50: 0.0,
        request_ms_p99: 0.0,
        request_ms_max: 0.0,
        trace_query_ms_p50: 0.0,
        trace_query_ms_p99: 0.0,
        window_query_ms_p50: 0.0,
        window_query_ms_p99: 0.0,
        queries: 0,
        query_mismatches: Vec::new(),
        server_cpu_seconds: idle_cpu1 - idle_cpu0,
        server_cpu_seconds_per_million_acked: 0.0,
        generator_cpu_seconds: 0.0,
        generator_cpu_seconds_per_million_acked: 0.0,
        server_rss_mb_start: is,
        server_rss_mb_end: ie,
        server_rss_mb_max: im,
        generator_rss_mb_max: ig,
        offered_records_by_signal: [0; 3],
        acked_records_by_signal: [0; 3],
        collector_cpu_seconds: None,
        collector_rss_mb_max: collector_rss_max(&ip),
    };
    eprintln!(
        "load: offered {}/s acked {:.0}/s retries {} not_sent {} req p99 {:.1} ms trace p99 {:.1} ms window p99 {:.1} ms server CPU {:.1} s/M acked, generator {:.1} s/M; server RSS {:.0} -> {:.0} MB (max {:.0}); idle end {:.0} MB; mismatches {}",
        load.offered_records_per_s,
        load.acked_records_per_s,
        load.retries,
        load.not_sent_requests,
        load.request_ms_p99,
        load.trace_query_ms_p99,
        load.window_query_ms_p99,
        load.server_cpu_seconds_per_million_acked,
        load.generator_cpu_seconds_per_million_acked,
        ls,
        le,
        lm,
        ie,
        load.query_mismatches.len()
    );
    let report = Report {
        git_commit: std::process::Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default(),
        server_allocator,
        headroom_before_start: pre,
        safety_stop: abort_reason.lock().unwrap().clone(),
        first_error: l.first_error.take(),
        fixture,
        t0_monotonic_s,
        ack_gaps: std::mem::take(&mut l.ack_gaps),
        phases: vec![load, idle_phase],
        timeline,
        args: args.clone(),
        fixture_visible_ms,
        probes: std::mem::take(&mut *probes.lock().unwrap()),
        final_table_counts,
        collector_metrics_final,
        server_metrics_final,
    };
    std::fs::write(&args.out, serde_json::to_string_pretty(&report)?)?;
    eprintln!("wrote {}", args.out.display());
    Ok(())
}
