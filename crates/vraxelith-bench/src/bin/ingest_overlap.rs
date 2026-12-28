//! The in-flight ingest budget under load (bench-results/2026-12-27-ingest-budget):
//! the server runs in this process under a counting allocator, driven over
//! OTLP/HTTP (gzip) and OTLP/gRPC with Collector-sized requests.
//!
//! - `overhead`: a few clients send requests one after another, as in
//!   ordinary ingestion; reports CPU per million records, latency, refusals
//!   and peak live heap.
//! - `burst`: many clients send one request each at the same instant, with
//!   flushing held off; reports the peak live heap of the burst above the
//!   pre-burst baseline, the memtable bytes it leaves, and refusals.
//! - `held`: the deterministic overlap of `tests/ingest_budget.rs` against
//!   a server with `max_request_bytes = 256 KiB`: an HTTP request is held
//!   mid-body while a 255,000-byte gRPC metrics request is sent; reports the
//!   gRPC outcome while held and after the HTTP request completes.
//!
//! The clients share the process, so live heap includes their request
//! buffers; they do identical work in every arm. The parent build reports no
//! `ingest_memory` stats.

#[path = "../memstats.rs"]
mod memstats;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

use clap::{Parser, ValueEnum};
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use prost::Message;
use tonic::codec::CompressionEncoding;
use vraxelith_model::synth;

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

const BASE: u64 = 1_700_000_000_000_000_000;
const SEC: u64 = 1_000_000_000;
const MIB: f64 = 1024.0 * 1024.0;

#[derive(Clone, Copy, ValueEnum, Debug)]
enum Mode {
    Overhead,
    Burst,
    Held,
}

#[derive(Parser)]
struct Args {
    #[arg(long, value_enum)]
    mode: Mode,
    /// HTTP clients (gzip logs) and as many gRPC clients (spans, metrics).
    #[arg(long, default_value_t = 4)]
    clients: usize,
    /// Requests per client (overhead mode).
    #[arg(long, default_value_t = 100)]
    requests: usize,
    /// `server.ingest_memory_limit_bytes` (candidate only; default: unset).
    #[arg(long)]
    limit: Option<u64>,
    /// `server.max_request_bytes` (default: unset, 32 MiB).
    #[arg(long)]
    max_request: Option<u64>,
    #[arg(long)]
    label: String,
}

#[derive(Default)]
struct Tally {
    ok: AtomicU64,
    refused: AtomicU64,
    records: AtomicU64,
    lat_us: parking_lot::Mutex<Vec<(bool, u64)>>,
}

fn pct(v: &mut [u64], p: f64) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.sort_unstable();
    v[((v.len() as f64 - 1.0) * p).round() as usize] as f64 / 1000.0
}

#[tokio::main(flavor = "multi_thread", worker_threads = 8)]
async fn main() -> anyhow::Result<()> {
    let a = Args::parse();
    if let Mode::Held = a.mode {
        return held(&a).await;
    }
    let dir = tempfile::tempdir()?;
    let storage = match a.mode {
        Mode::Overhead => String::new(),
        // Hold flushing off for the burst, so the delta is in-flight memory
        // plus the memtable rows the burst adds.
        Mode::Held => unreachable!(),
        Mode::Burst => "memtable_hard_limit_bytes = 4294967296\n\
                        memtable_flush_bytes = 536870912\n\
                        maintenance_memory_bytes = 3221225472\n\
                        memtable_max_age = \"1h\"\n"
            .into(),
    };
    let mut limit = a
        .limit
        .map(|l| format!("ingest_memory_limit_bytes = {l}\n"))
        .unwrap_or_default();
    if let Some(m) = a.max_request {
        limit.push_str(&format!("max_request_bytes = {m}\n"));
    }
    let cfg = vraxelith_server::Config::from_toml(&format!(
        "data_dir = \"{}\"\n[server]\ngrpc_addr = \"127.0.0.1:0\"\nhttp_addr = \"127.0.0.1:0\"\n\
         {limit}[auth]\nmode = \"none\"\n[storage]\n{storage}",
        dir.path().join("data").display()
    ))?;
    let s = vraxelith_server::start(cfg).await?;
    let http_base = format!("http://{}", s.http_addr);
    let grpc = format!("http://{}", s.grpc_addr);

    // Collector-sized batches (about 8,192 records).
    let logs = synth::logs_request(1, 1, 8192, BASE, 60 * SEC);
    let logs_gz = {
        use std::io::Write;
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        e.write_all(&logs.encode_to_vec())?;
        bytes::Bytes::from(e.finish()?)
    };
    let spans = synth::traces_request(2, 1024, 8, BASE, 60 * SEC).0;
    let metrics = synth::metrics_request(3, 16, 100, BASE, SEC);
    let n_logs = 8192u64;
    let n_spans = 8192u64;
    let n_points = vraxelith_model::convert_metrics(&metrics, 0)?
        .batch
        .num_rows() as u64;

    let tally = Arc::new(Tally::default());
    let http = reqwest::Client::new();
    let per_client = match a.mode {
        Mode::Overhead => a.requests,
        _ => 1,
    };
    let start = Arc::new(tokio::sync::Barrier::new(2 * a.clients + 1));
    let mut tasks = Vec::new();
    for _ in 0..a.clients {
        let (http, base, body, t, b) = (
            http.clone(),
            http_base.clone(),
            logs_gz.clone(),
            tally.clone(),
            start.clone(),
        );
        tasks.push(tokio::spawn(async move {
            b.wait().await;
            for _ in 0..per_client {
                let t0 = Instant::now();
                loop {
                    let r = http
                        .post(format!("{base}/v1/logs"))
                        .header("content-type", "application/x-protobuf")
                        .header("content-encoding", "gzip")
                        .body(body.clone())
                        .send()
                        .await
                        .unwrap();
                    let status = r.status().as_u16();
                    let _ = r.bytes().await;
                    if status != 503 {
                        t.lat_us
                            .lock()
                            .push((true, t0.elapsed().as_micros() as u64));
                    }
                    match status {
                        200 => {
                            t.ok.fetch_add(1, Relaxed);
                            t.records.fetch_add(n_logs, Relaxed);
                            break;
                        }
                        // Retry after a refusal, so every arm stores the same rows.
                        503 => {
                            t.refused.fetch_add(1, Relaxed);
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        other => panic!("HTTP {other}"),
                    }
                }
            }
        }));
    }
    for i in 0..a.clients {
        let (addr, sp, me, t, b) = (
            grpc.clone(),
            spans.clone(),
            metrics.clone(),
            tally.clone(),
            start.clone(),
        );
        tasks.push(tokio::spawn(async move {
            let ch = tonic::transport::Endpoint::from_shared(addr)
                .unwrap()
                .connect()
                .await
                .unwrap();
            let mut tc =
                TraceServiceClient::new(ch.clone()).send_compressed(CompressionEncoding::Gzip);
            let mut mc = MetricsServiceClient::new(ch).send_compressed(CompressionEncoding::Gzip);
            b.wait().await;
            for k in 0..per_client {
                let t0 = Instant::now();
                loop {
                    let (r, n) = if (i + k) % 2 == 0 {
                        (tc.export(sp.clone()).await.map(|_| ()), n_spans)
                    } else {
                        (mc.export(me.clone()).await.map(|_| ()), n_points)
                    };
                    if r.is_ok() {
                        t.lat_us
                            .lock()
                            .push((false, t0.elapsed().as_micros() as u64));
                    }
                    match r {
                        Ok(()) => {
                            t.ok.fetch_add(1, Relaxed);
                            t.records.fetch_add(n, Relaxed);
                            break;
                        }
                        Err(e) if e.code() == tonic::Code::Unavailable => {
                            t.refused.fetch_add(1, Relaxed);
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                        Err(e) => panic!("gRPC {e:?}"),
                    }
                }
            }
        }));
    }

    // Baseline: server running, requests built, clients connected.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let base_live = LIVE.load(Relaxed);
    PEAK.store(base_live, Relaxed);
    let pid = std::process::id();
    let cpu0 = memstats::cpu_seconds_of(pid);
    let t0 = Instant::now();
    start.wait().await;
    for t in tasks {
        t.await?;
    }
    let wall = t0.elapsed().as_secs_f64();
    let cpu = memstats::cpu_seconds_of(pid) - cpu0;
    let peak = PEAK.load(Relaxed) - base_live;
    let stats: serde_json::Value = http
        .get(format!("{http_base}/admin/stats"))
        .send()
        .await?
        .json()
        .await?;
    s.shutdown().await?;

    let (mut h, mut g): (Vec<u64>, Vec<u64>) = (Vec::new(), Vec::new());
    for (is_http, us) in tally.lat_us.lock().iter() {
        if *is_http { h.push(*us) } else { g.push(*us) }
    }
    let records = tally.records.load(Relaxed);
    let im = &stats["ingest_memory"];
    println!(
        "{}",
        serde_json::json!({
            "label": a.label,
            "mode": format!("{:?}", a.mode),
            "clients_per_transport": a.clients,
            "requests_ok": tally.ok.load(Relaxed),
            "requests_refused": tally.refused.load(Relaxed),
            "records": records,
            "wall_s": (wall * 1000.0).round() / 1000.0,
            "cpu_s_per_m_records": if records > 0 { (cpu / records as f64 * 1e6 * 100.0).round() / 100.0 } else { 0.0 },
            "http_ms_p50": pct(&mut h, 0.5), "http_ms_p99": pct(&mut h, 0.99),
            "grpc_ms_p50": pct(&mut g, 0.5), "grpc_ms_p99": pct(&mut g, 0.99),
            "peak_live_above_baseline_mib": (peak as f64 / MIB * 10.0).round() / 10.0,
            "memtable_charged_mib": (stats["memtable_charged_bytes"].as_f64().unwrap_or(0.0) / MIB * 10.0).round() / 10.0,
            "ingest_limit_mib": im["limit_bytes"].as_f64().map(|v| v / MIB),
            "ingest_reserved_peak_mib": im["peak_bytes"].as_f64().map(|v| (v / MIB * 10.0).round() / 10.0),
            "ingest_reserved_after": im["reserved_bytes"].as_u64(),
        })
    );
    Ok(())
}

/// A metrics request padded to exactly `target` protobuf bytes.
fn metrics_of_size(
    seed: u64,
    target: usize,
) -> opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
    let mut req = synth::metrics_request(seed, 4, 100, BASE, SEC);
    let mut pad = target - req.encoded_len();
    loop {
        let mut r = req.clone();
        // One data point's attribute: conversion copies resource and scope
        // attributes into every row, but a point's only into its own.
        point_attributes(&mut r).push(KeyValue {
            key: "pad".into(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue("x".repeat(pad))),
            }),
            ..Default::default()
        });
        match r.encoded_len().cmp(&target) {
            std::cmp::Ordering::Equal => {
                req = r;
                return req;
            }
            std::cmp::Ordering::Greater => pad -= r.encoded_len() - target,
            std::cmp::Ordering::Less => pad += target - r.encoded_len(),
        }
    }
}

async fn held(a: &Args) -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let dir = tempfile::tempdir()?;
    let limit = a
        .limit
        .map(|l| format!("ingest_memory_limit_bytes = {l}\n"))
        .unwrap_or_default();
    let cfg = vraxelith_server::Config::from_toml(&format!(
        "data_dir = \"{}\"\n[server]\ngrpc_addr = \"127.0.0.1:0\"\nhttp_addr = \"127.0.0.1:0\"\n\
         max_request_bytes = 262144\n{limit}[auth]\nmode = \"none\"\n",
        dir.path().join("data").display()
    ))?;
    let s = vraxelith_server::start(cfg).await?;
    let logs = synth::logs_request(1, 1, 1100, BASE, 1).encode_to_vec();
    let metrics = metrics_of_size(2, 255_000);

    let mut tcp = tokio::net::TcpStream::connect(s.http_addr).await?;
    tcp.write_all(
        format!(
            "POST /v1/logs HTTP/1.1\r\nHost: b\r\nContent-Type: application/x-protobuf\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            logs.len()
        )
        .as_bytes(),
    )
    .await?;
    tcp.write_all(&logs[..1000]).await?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut mc = MetricsServiceClient::connect(format!("http://{}", s.grpc_addr)).await?;
    let while_held = match mc.export(metrics.clone()).await {
        Ok(_) => "OK".to_string(),
        Err(e) => format!("{:?}", e.code()),
    };
    tcp.write_all(&logs[1000..]).await?;
    let mut out = Vec::new();
    tcp.read_to_end(&mut out).await?;
    let http_status = String::from_utf8_lossy(&out[9..12]).to_string();
    let retry = if while_held == "OK" {
        "not needed".to_string()
    } else {
        match mc.export(metrics).await {
            Ok(_) => "OK".to_string(),
            Err(e) => format!("{:?}", e.code()),
        }
    };
    let stats: serde_json::Value = reqwest::get(format!("http://{}/admin/stats", s.http_addr))
        .await?
        .json()
        .await?;
    let wal = stats["wal_committed_seq"].clone();
    s.shutdown().await?;
    println!(
        "{}",
        serde_json::json!({
            "label": a.label,
            "mode": "Held",
            "http_body_bytes": logs.len(),
            "grpc_protobuf_bytes": 255_000,
            "grpc_while_http_held": while_held,
            "http_status": http_status,
            "grpc_retry": retry,
            "wal_committed_seq": wal,
            "ingest_memory": stats["ingest_memory"],
        })
    );
    Ok(())
}

/// The attributes of the first data point of the first metric.
fn point_attributes(
    r: &mut opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest,
) -> &mut Vec<opentelemetry_proto::tonic::common::v1::KeyValue> {
    use opentelemetry_proto::tonic::metrics::v1::metric::Data;
    match r.resource_metrics[0].scope_metrics[0].metrics[0]
        .data
        .as_mut()
        .unwrap()
    {
        Data::Gauge(g) => &mut g.data_points[0].attributes,
        Data::Sum(s) => &mut s.data_points[0].attributes,
        Data::Histogram(h) => &mut h.data_points[0].attributes,
        Data::ExponentialHistogram(h) => &mut h.data_points[0].attributes,
        Data::Summary(s) => &mut s.data_points[0].attributes,
    }
}
