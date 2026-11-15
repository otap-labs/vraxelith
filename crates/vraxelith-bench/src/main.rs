//! Vraxelith benchmark harness.
//!
//! Runs the storage engine and query layer in-process (no network) against
//! deterministic synthetic OTLP data and reports measured numbers only.
//! Results are written as JSON (raw) and printed as a summary on stderr.
//!
//! Example:
//! ```text
//! cargo run --release -p vraxelith-bench -- --dir /path/on/target/disk --out bench-results/run.json
//! ```

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Int64Type;
use clap::Parser;
use prost::Message;
use serde::Serialize;
use vraxelith_model::{Signal, hex_lower, synth};
use vraxelith_query::{QueryConfig, QueryEngine};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest, SyncPolicy};

#[derive(Parser, Debug, Clone, Serialize)]
struct Args {
    /// Directory for the database (must not exist). Put it on the disk you want to measure.
    #[arg(long)]
    dir: PathBuf,
    /// Number of traces to ingest (each `spans_per_trace` spans).
    #[arg(long, default_value_t = 100_000)]
    traces: usize,
    #[arg(long, default_value_t = 8)]
    spans_per_trace: usize,
    /// Number of log records to ingest.
    #[arg(long, default_value_t = 1_000_000)]
    logs: usize,
    /// Metric series per metric type (5 types).
    #[arg(long, default_value_t = 2_000)]
    metric_series: usize,
    /// Points per metric series.
    #[arg(long, default_value_t = 60)]
    metric_points: usize,
    /// Approximate records per OTLP request.
    #[arg(long, default_value_t = 500)]
    batch: usize,
    /// Concurrent ingest tasks.
    #[arg(long, default_value_t = 8)]
    concurrency: usize,
    /// WAL sync policy: always | interval
    #[arg(long, default_value = "always")]
    sync: String,
    /// Event timestamps are spread over this many hours.
    #[arg(long, default_value_t = 6)]
    hours: u64,
    /// Runs per query benchmark (some benchmarks cap this lower).
    #[arg(long, default_value_t = 200)]
    queries: usize,
    #[arg(long)]
    out: Option<PathBuf>,
}

#[derive(Serialize, Default)]
struct Report {
    args: Option<Args>,
    environment: Environment,
    ingest: Vec<IngestResult>,
    recovery: Option<RecoveryResult>,
    storage: Option<StorageResult>,
    queries: Vec<QueryResult>,
}

#[derive(Serialize, Default)]
struct Environment {
    cpus: usize,
    kernel: String,
    cpu_model: String,
    mem_total_kb: u64,
    git_commit: String,
    profile: &'static str,
}

#[derive(Serialize)]
struct IngestResult {
    signal: String,
    records: u64,
    requests: u64,
    otlp_bytes: u64,
    wall_seconds: f64,
    records_per_second: f64,
    otlp_mb_per_second: f64,
    cpu_seconds: f64,
    cpu_seconds_per_million_records: f64,
    request_latency_ms_p50: f64,
    request_latency_ms_p99: f64,
}

#[derive(Serialize)]
struct StorageResult {
    flush_seconds: f64,
    compaction_seconds: f64,
    compaction_merges: usize,
    segments: u64,
    segment_bytes: u64,
    trace_filter_bytes: u64,
    bytes_per_span: f64,
    bytes_per_log: f64,
    bytes_per_metric_point: f64,
    otlp_bytes_total: u64,
    compression_ratio_vs_otlp: f64,
    wal_payload_bytes_written: u64,
    segment_bytes_written_flush: u64,
    segment_bytes_written_compaction: u64,
    write_amplification_vs_otlp: f64,
    peak_rss_mb: f64,
}

#[derive(Serialize)]
struct QueryResult {
    name: String,
    sql_example: String,
    runs: usize,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    rows_last: u64,
}

#[derive(Serialize)]
struct RecoveryResult {
    memtable_bytes_at_crash: u64,
    wal_records_replayed: u64,
    wal_records_skipped: u64,
    open_seconds: f64,
}

fn cpu_seconds() -> f64 {
    // SAFETY: getrusage only writes into the provided, properly sized struct.
    let mut u: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut u) };
    let tv = |t: libc::timeval| t.tv_sec as f64 + t.tv_usec as f64 / 1e6;
    tv(u.ru_utime) + tv(u.ru_stime)
}

fn peak_rss_mb() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .map(str::to_string)
        })
        .and_then(|l| {
            l.split_whitespace()
                .nth(1)
                .and_then(|v| v.parse::<f64>().ok())
        })
        .map(|kb| kb / 1024.0)
        .unwrap_or(0.0)
}

fn dir_bytes(p: &Path, ext: Option<&str>) -> u64 {
    let Ok(rd) = std::fs::read_dir(p) else {
        return 0;
    };
    let mut total = 0;
    for e in rd.flatten() {
        let path = e.path();
        if path.is_dir() {
            total += dir_bytes(&path, ext);
        } else if ext.is_none_or(|x| path.extension().is_some_and(|e| e == x)) {
            total += e.metadata().map(|m| m.len()).unwrap_or(0);
        }
    }
    total
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    sorted[((sorted.len() as f64 - 1.0) * p).round() as usize]
}

fn environment() -> Environment {
    let read = |p: &str| std::fs::read_to_string(p).unwrap_or_default();
    let field = |text: &str, key: &str| {
        text.lines()
            .find(|l| l.starts_with(key))
            .and_then(|l| l.split(':').nth(1))
            .unwrap_or("")
            .trim()
            .to_string()
    };
    let meminfo = read("/proc/meminfo");
    Environment {
        cpus: std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(0),
        kernel: read("/proc/sys/kernel/osrelease").trim().to_string(),
        cpu_model: field(&read("/proc/cpuinfo"), "model name"),
        mem_total_kb: field(&meminfo, "MemTotal")
            .split_whitespace()
            .next()
            .and_then(|v| v.parse().ok())
            .unwrap_or(0),
        git_commit: std::process::Command::new("git")
            .args(["rev-parse", "--short", "HEAD"])
            .output()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
            .unwrap_or_default(),
        profile: if cfg!(debug_assertions) {
            "debug"
        } else {
            "release"
        },
    }
}

const BASE_NS: u64 = 1_700_000_000_000_000_000;
const HOUR_NS: u64 = 3_600_000_000_000;

/// Pre-generate requests so data generation is excluded from ingest timing.
fn gen_requests(args: &Args, signal: Signal) -> (Vec<OtlpRequest>, Vec<[u8; 16]>, u64) {
    let span_ns = args.hours * HOUR_NS;
    let mut reqs = Vec::new();
    let mut ids = Vec::new();
    let mut records = 0u64;
    match signal {
        Signal::Traces => {
            let per_req = (args.batch / args.spans_per_trace).max(1);
            let n_req = args.traces.div_ceil(per_req);
            for i in 0..n_req {
                let base = BASE_NS + (i as u64 * span_ns) / n_req as u64;
                let (r, t) = synth::traces_request(
                    i as u64,
                    per_req,
                    args.spans_per_trace,
                    base,
                    span_ns / n_req as u64 + 1,
                );
                ids.extend(t);
                records += (per_req * args.spans_per_trace) as u64;
                reqs.push(OtlpRequest::Traces(r));
            }
        }
        Signal::Logs => {
            let n_req = args.logs.div_ceil(args.batch);
            for i in 0..n_req {
                let base = BASE_NS + (i as u64 * span_ns) / n_req as u64;
                reqs.push(OtlpRequest::Logs(synth::logs_request(
                    i as u64,
                    1,
                    args.batch,
                    base,
                    span_ns / n_req as u64 + 1,
                )));
                records += args.batch as u64;
            }
        }
        Signal::Metrics => {
            let series_per_req = (args.batch / (5 * args.metric_points).max(1)).max(1);
            let n_req = args.metric_series.div_ceil(series_per_req);
            let step = span_ns / args.metric_points.max(1) as u64;
            for i in 0..n_req {
                reqs.push(OtlpRequest::Metrics(synth::metrics_request(
                    i as u64,
                    series_per_req,
                    args.metric_points,
                    BASE_NS,
                    step,
                )));
                records += (5 * series_per_req * args.metric_points) as u64;
            }
        }
    }
    (reqs, ids, records)
}

fn encoded_len(r: &OtlpRequest) -> u64 {
    (match r {
        OtlpRequest::Logs(r) => r.encoded_len(),
        OtlpRequest::Traces(r) => r.encoded_len(),
        OtlpRequest::Metrics(r) => r.encoded_len(),
    }) as u64
}

async fn ingest(
    engine: &Arc<Engine>,
    args: &Args,
    signal: Signal,
) -> anyhow::Result<(IngestResult, Vec<[u8; 16]>)> {
    let (reqs, ids, records) = gen_requests(args, signal);
    let otlp_bytes: u64 = reqs.iter().map(encoded_len).sum();
    let n_req = reqs.len() as u64;
    let queue = Arc::new(Mutex::new(reqs));
    let cpu0 = cpu_seconds();
    let t0 = Instant::now();
    let mut tasks = Vec::new();
    for _ in 0..args.concurrency {
        let q = queue.clone();
        let e = engine.clone();
        tasks.push(tokio::spawn(async move {
            let mut lat = Vec::new();
            loop {
                let Some(r) = q.lock().expect("queue lock").pop() else {
                    break;
                };
                let t = Instant::now();
                loop {
                    match e.ingest("bench", r.clone()).await {
                        Ok(_) => break,
                        Err(err) if err.is_retryable() => {
                            tokio::time::sleep(Duration::from_millis(5)).await
                        }
                        Err(err) => return Err(anyhow::anyhow!(err)),
                    }
                }
                lat.push(t.elapsed().as_secs_f64() * 1000.0);
            }
            Ok::<_, anyhow::Error>(lat)
        }));
    }
    let mut lat = Vec::new();
    for t in tasks {
        lat.extend(t.await??);
    }
    let wall = t0.elapsed().as_secs_f64();
    let cpu = cpu_seconds() - cpu0;
    lat.sort_by(|a, b| a.total_cmp(b));
    Ok((
        IngestResult {
            signal: signal.to_string(),
            records,
            requests: n_req,
            otlp_bytes,
            wall_seconds: wall,
            records_per_second: records as f64 / wall,
            otlp_mb_per_second: otlp_bytes as f64 / wall / 1e6,
            cpu_seconds: cpu,
            cpu_seconds_per_million_records: cpu / (records as f64 / 1e6),
            request_latency_ms_p50: pct(&lat, 0.50),
            request_latency_ms_p99: pct(&lat, 0.99),
        },
        ids,
    ))
}

fn rows(b: &[RecordBatch]) -> u64 {
    b.iter().map(|b| b.num_rows() as u64).sum()
}

async fn time_queries(
    q: &QueryEngine,
    name: &str,
    runs: usize,
    mut make_sql: impl FnMut(usize) -> String,
) -> anyhow::Result<QueryResult> {
    let mut lat = Vec::with_capacity(runs);
    let mut rows_last = 0;
    let mut example = String::new();
    for i in 0..runs {
        let sql = make_sql(i);
        let t = Instant::now();
        let r = q
            .sql("bench", &sql)
            .await
            .with_context(|| format!("query {name}: {sql}"))?;
        lat.push(t.elapsed().as_secs_f64() * 1000.0);
        rows_last = rows(&r);
        if i == 0 {
            example = sql;
        }
    }
    lat.sort_by(|a, b| a.total_cmp(b));
    Ok(QueryResult {
        name: name.into(),
        sql_example: example,
        runs,
        p50_ms: pct(&lat, 0.50),
        p95_ms: pct(&lat, 0.95),
        p99_ms: pct(&lat, 0.99),
        max_ms: lat.last().copied().unwrap_or(0.0),
        rows_last,
    })
}

fn engine_config(args: &Args) -> EngineConfig {
    let mut c = EngineConfig::new(&args.dir);
    c.wal_sync = match args.sync.as_str() {
        "interval" => SyncPolicy::Interval(Duration::from_millis(100)),
        _ => SyncPolicy::Always,
    };
    c
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    anyhow::ensure!(
        !args.dir.exists(),
        "--dir {} must not exist",
        args.dir.display()
    );
    anyhow::ensure!(
        matches!(args.sync.as_str(), "always" | "interval"),
        "--sync must be always or interval"
    );
    let mut report = Report {
        args: Some(args.clone()),
        environment: environment(),
        ..Default::default()
    };
    eprintln!(
        "environment: {}",
        serde_json::to_string(&report.environment)?
    );

    let (engine, _) = Engine::open(engine_config(&args)).await?;
    let maint = tokio::spawn(engine.clone().run_maintenance(Duration::from_millis(200)));

    let mut trace_ids = Vec::new();
    for signal in [Signal::Traces, Signal::Logs, Signal::Metrics] {
        let (r, ids) = ingest(&engine, &args, signal).await?;
        eprintln!(
            "ingest {}: {} records in {:.2}s = {:.0}/s, {:.1} CPU-s per M records, request p50 {:.1} ms p99 {:.1} ms",
            r.signal,
            r.records,
            r.wall_seconds,
            r.records_per_second,
            r.cpu_seconds_per_million_records,
            r.request_latency_ms_p50,
            r.request_latency_ms_p99
        );
        if signal == Signal::Traces {
            trace_ids = ids;
        }
        report.ingest.push(r);
    }
    let wal_payload_bytes: u64 = engine.stats().ingest_bytes;

    // Crash with unflushed data (drop without shutdown) and measure reopen.
    maint.abort();
    let _ = maint.await;
    let memtable_bytes = engine.stats().memtable_bytes;
    let flushed_before_crash = engine.stats().flushed_bytes;
    let compacted_before_crash = engine.stats().compaction_bytes_out;
    drop(engine);
    let t = Instant::now();
    let (engine, info) = Engine::open(engine_config(&args)).await?;
    report.recovery = Some(RecoveryResult {
        memtable_bytes_at_crash: memtable_bytes,
        wal_records_replayed: info.wal_records_replayed,
        wal_records_skipped: info.wal_records_skipped,
        open_seconds: t.elapsed().as_secs_f64(),
    });
    eprintln!(
        "recovery: replayed {} WAL records in {:.2}s",
        info.wal_records_replayed,
        t.elapsed().as_secs_f64()
    );

    // Flush and compact fully.
    let t = Instant::now();
    engine.flush(true).await?;
    let flush_seconds = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let mut merges = 0;
    loop {
        let n = engine.compact().await?;
        if n == 0 {
            break;
        }
        merges += n;
    }
    let compaction_seconds = t.elapsed().as_secs_f64();
    let st = engine.stats();
    let flushed = flushed_before_crash + st.flushed_bytes;
    let compacted = compacted_before_crash + st.compaction_bytes_out;
    let seg_dir = args.dir.join("segments/bench");
    let per = |sig: Signal| dir_bytes(&seg_dir.join(sig.table_name()), Some("parquet"));
    let rec = |sig: Signal| {
        report
            .ingest
            .iter()
            .find(|r| r.signal == sig.to_string())
            .map_or(1, |r| r.records)
    };
    let otlp_total: u64 = report.ingest.iter().map(|r| r.otlp_bytes).sum();
    let storage = StorageResult {
        flush_seconds,
        compaction_seconds,
        compaction_merges: merges,
        segments: st.segments,
        segment_bytes: st.segment_bytes,
        trace_filter_bytes: dir_bytes(&seg_dir, Some("tfilter")),
        bytes_per_span: per(Signal::Traces) as f64 / rec(Signal::Traces) as f64,
        bytes_per_log: per(Signal::Logs) as f64 / rec(Signal::Logs) as f64,
        bytes_per_metric_point: per(Signal::Metrics) as f64 / rec(Signal::Metrics) as f64,
        otlp_bytes_total: otlp_total,
        compression_ratio_vs_otlp: otlp_total as f64 / st.segment_bytes.max(1) as f64,
        wal_payload_bytes_written: wal_payload_bytes,
        segment_bytes_written_flush: flushed,
        segment_bytes_written_compaction: compacted,
        write_amplification_vs_otlp: (wal_payload_bytes + flushed + compacted) as f64
            / otlp_total.max(1) as f64,
        peak_rss_mb: peak_rss_mb(),
    };
    eprintln!("storage: {}", serde_json::to_string(&storage)?);
    report.storage = Some(storage);

    // Queries. The first run of each benchmark also warms filters and the OS cache.
    let q = QueryEngine::new(
        engine.clone(),
        QueryConfig {
            max_result_rows: 10_000_000,
            ..Default::default()
        },
    );
    let n = args.queries;
    let span_ns = args.hours * HOUR_NS;
    let ids = trace_ids;
    report.queries.push(
        time_queries(&q, "trace_by_id", n, |i| {
            let id = hex_lower(&ids[(i * 7919) % ids.len()]);
            format!("SELECT * FROM spans WHERE trace_id = '{id}' ORDER BY start_time")
        })
        .await?,
    );
    report.queries.push(
        time_queries(&q, "logs_15min_one_service_count", n.min(50), |i| {
            let lo = BASE_NS + (i as u64 * 900_000_000_000) % span_ns;
            format!(
                "SELECT count(*) FROM logs WHERE service_name = 'checkout' AND timestamp >= to_timestamp_nanos({lo}) AND timestamp < to_timestamp_nanos({})",
                lo + 900_000_000_000
            )
        })
        .await?,
    );
    report.queries.push(
        time_queries(&q, "logs_errors_by_service_all_time", n.min(20), |_| {
            "SELECT service_name, count(*) AS n FROM logs WHERE severity_number >= 17 GROUP BY service_name ORDER BY n DESC"
                .into()
        })
        .await?,
    );
    report.queries.push(
        time_queries(&q, "spans_p99_duration_by_service_1h", n.min(20), |i| {
            let lo = BASE_NS + (i as u64 % args.hours.max(1)) * HOUR_NS;
            format!(
                "SELECT service_name, approx_percentile_cont(duration_ns, 0.99) AS p99 FROM spans WHERE start_time >= to_timestamp_nanos({lo}) AND start_time < to_timestamp_nanos({}) GROUP BY service_name",
                lo + HOUR_NS
            )
        })
        .await?,
    );
    report.queries.push(
        time_queries(&q, "logs_needle_user_id_all_time", n.min(20), |i| {
            format!(
                "SELECT count(*) FROM logs WHERE attributes['user.id'] = 'u{}'",
                (i * 104_729) % 100_000
            )
        })
        .await?,
    );
    report.queries.push(
        time_queries(&q, "metrics_one_metric_by_series", n.min(50), |_| {
            "SELECT series_id, max(value_double) FROM metrics WHERE metric_name = 'system.cpu.utilization' AND attributes['shard'] = '0' GROUP BY series_id".into()
        })
        .await?,
    );
    for r in &report.queries {
        eprintln!(
            "query {}: p50 {:.2} ms, p95 {:.2} ms, p99 {:.2} ms (rows {})",
            r.name, r.p50_ms, r.p95_ms, r.p99_ms, r.rows_last
        );
    }
    let total = q.sql("bench", "SELECT count(*) FROM spans").await?;
    let spans = total[0].column(0).as_primitive::<Int64Type>().value(0) as u64;
    anyhow::ensure!(
        spans == rec(Signal::Traces),
        "span count mismatch: {spans} vs {}",
        rec(Signal::Traces)
    );

    engine.shutdown().await?;
    let json = serde_json::to_string_pretty(&report)?;
    match &args.out {
        Some(out) => {
            if let Some(p) = out.parent() {
                std::fs::create_dir_all(p)?;
            }
            std::fs::write(out, &json)?;
            eprintln!("wrote {}", out.display());
        }
        None => println!("{json}"),
    }
    Ok(())
}
