//! The server-wide in-flight ingest budget across OTLP/HTTP and OTLP/gRPC
//! (docs/design/memory-budget.md, section 7 step 4).
//!
//! Every test takes the `fail` scenario lock: `ingest-transport-reserved`
//! is process-global, so no test in this binary runs beside one that holds
//! a request there.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::common::v1::{AnyValue, KeyValue, any_value};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tonic::Code;
use vraxelith_model::{Signal, synth};
use vraxelith_server::ingest_budget::{IngestBudget, max_charge, working_set};
use vraxelith_server::{Config, ServerHandle};

const BASE: u64 = 1_700_000_000_000_000_000;
/// Small enough to make the budget small, large enough for real requests.
const MAX_REQUEST: u64 = 256 << 10;

#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

/// The smallest budget allowed for `MAX_REQUEST`: one maximum-size metrics
/// request fits alone, nothing fits beside it.
fn limit() -> u64 {
    max_charge(MAX_REQUEST)
}

fn config(dir: &Path, extra: &str) -> Config {
    Config::from_toml(&format!(
        r#"
data_dir = "{}"
[server]
grpc_addr = "127.0.0.1:0"
http_addr = "127.0.0.1:0"
max_request_bytes = {MAX_REQUEST}
ingest_memory_limit_bytes = {}
shutdown_grace = "1s"
[auth]
mode = "none"
{extra}
"#,
        dir.join("data").display(),
        limit(),
    ))
    .unwrap()
}

async fn until(what: &str, mut ok: impl FnMut() -> bool) {
    let t = std::time::Instant::now();
    while !ok() {
        assert!(t.elapsed() < Duration::from_secs(10), "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

fn reserved(b: &IngestBudget) -> u64 {
    b.stats().reserved_bytes
}

/// A metrics request padded (with one data point attribute) to exactly
/// `target` protobuf bytes.
fn metrics_of_size(seed: u64, target: usize) -> ExportMetricsServiceRequest {
    let mut req = synth::metrics_request(seed, 4, 100, BASE, 1_000_000_000);
    assert!(req.encoded_len() < target);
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
                break;
            }
            std::cmp::Ordering::Greater => pad -= r.encoded_len() - target,
            std::cmp::Ordering::Less => pad += target - r.encoded_len(),
        }
    }
    req
}

fn rows_of_metrics(r: &ExportMetricsServiceRequest) -> i64 {
    vraxelith_model::convert_metrics(r, 0)
        .unwrap()
        .batch
        .num_rows() as i64
}

fn gzip(b: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    e.write_all(b).unwrap();
    e.finish().unwrap()
}

async fn count(base: &str, table: &str) -> i64 {
    let v: serde_json::Value = reqwest::Client::new()
        .post(format!("{base}/api/v1/query"))
        .json(&serde_json::json!({ "sql": format!("SELECT count(*) AS n FROM {table}") }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    v["rows"][0]["n"].as_i64().unwrap_or(0)
}

struct Resp {
    status: u16,
    /// Status line and headers, lowercased.
    head: String,
    body: Vec<u8>,
}

/// An OTLP/HTTP/1.1 request written by hand, so the test controls exactly
/// when each body byte arrives, and whether the length is declared.
struct RawPost {
    s: tokio::net::TcpStream,
    chunked: bool,
}

impl RawPost {
    /// `body_len: None` sends `Transfer-Encoding: chunked`.
    async fn start(addr: SocketAddr, path: &str, body_len: Option<usize>, gzip: bool) -> Self {
        let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
        let framing = match body_len {
            Some(n) => format!("Content-Length: {n}"),
            None => "Transfer-Encoding: chunked".into(),
        };
        let enc = if gzip {
            "Content-Encoding: gzip\r\n"
        } else {
            ""
        };
        let head = format!(
            "POST {path} HTTP/1.1\r\nHost: test\r\nContent-Type: application/x-protobuf\r\n\
             {enc}{framing}\r\nConnection: close\r\n\r\n"
        );
        s.write_all(head.as_bytes()).await.unwrap();
        Self {
            s,
            chunked: body_len.is_none(),
        }
    }

    async fn send(&mut self, b: &[u8]) {
        if self.chunked {
            for c in b.chunks(500) {
                let frame = [format!("{:x}\r\n", c.len()).as_bytes(), c, b"\r\n"].concat();
                self.s.write_all(&frame).await.unwrap();
            }
        } else {
            self.s.write_all(b).await.unwrap();
        }
    }

    /// Send `b`, end the body, and return the response.
    async fn complete(mut self, b: &[u8]) -> Resp {
        self.send(b).await;
        if self.chunked {
            self.s.write_all(b"0\r\n\r\n").await.unwrap();
        }
        self.finish().await
    }

    async fn finish(mut self) -> Resp {
        let mut out = Vec::new();
        self.s.read_to_end(&mut out).await.unwrap();
        let split = out.windows(4).position(|w| w == b"\r\n\r\n").unwrap();
        Resp {
            status: std::str::from_utf8(&out[9..12]).unwrap().parse().unwrap(),
            head: String::from_utf8_lossy(&out[..split]).to_ascii_lowercase(),
            body: out[split + 4..].to_vec(),
        }
    }
}

/// Configure `ingest-transport-reserved` to hold the first request that
/// reaches it (with its full reservation) until `release` is set; later
/// requests pass.
fn hold_first() -> (Arc<AtomicBool>, Arc<AtomicBool>) {
    let reached = Arc::new(AtomicBool::new(false));
    let release = Arc::new(AtomicBool::new(false));
    let hits = Arc::new(AtomicUsize::new(0));
    let (r, rel) = (reached.clone(), release.clone());
    fail::cfg_callback("ingest-transport-reserved", move || {
        if hits.fetch_add(1, SeqCst) == 0 {
            r.store(true, SeqCst);
            let t = std::time::Instant::now();
            while !rel.load(SeqCst) && t.elapsed() < Duration::from_secs(20) {
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    })
    .unwrap();
    (reached, release)
}

async fn reopen_counts(dir: &Path) -> (i64, i64) {
    let s = vraxelith_server::start(config(dir, "")).await.unwrap();
    let base = format!("http://{}", s.http_addr);
    let counts = (count(&base, "logs").await, count(&base, "metrics").await);
    s.shutdown().await.unwrap();
    counts
}

/// HTTP holds part of the budget while its body arrives; a gRPC request that
/// fits the budget alone, but not beside it, is refused as retryable and
/// writes nothing. Once the HTTP request completes, the identical gRPC retry
/// succeeds, and both requests' rows survive a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_in_flight_refuses_grpc_then_the_identical_retry_succeeds() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let s: ServerHandle = vraxelith_server::start(config(d.path(), "")).await.unwrap();
    let budget = s.ingest_budget().clone();

    let logs = synth::logs_request(1, 1, 1100, BASE, 1).encode_to_vec();
    let metrics = metrics_of_size(2, 255_000);
    let grpc_charge = working_set(Signal::Metrics, 255_000);
    assert!(grpc_charge <= limit(), "fits alone");
    assert!(
        grpc_charge + logs.len() as u64 > limit(),
        "not beside the body"
    );

    // Deterministic point: the server has reserved the declared length and
    // waits for the rest of the body.
    let mut http = RawPost::start(s.http_addr, "/v1/logs", Some(logs.len()), false).await;
    http.send(&logs[..1000]).await;
    until("HTTP body reserved", || {
        reserved(&budget) == logs.len() as u64
    })
    .await;

    let mut client = MetricsServiceClient::connect(format!("http://{}", s.grpc_addr))
        .await
        .unwrap();
    let e = client.export(metrics.clone()).await.unwrap_err();
    assert_eq!(e.code(), Code::Unavailable, "{e:?}");
    assert!(
        e.message().contains("ingest memory budget"),
        "{}",
        e.message()
    );
    let st = budget.stats();
    assert_eq!((st.refusals_grpc, st.refusals_http), (1, 0));
    assert_eq!(
        st.reserved_bytes,
        logs.len() as u64,
        "refusal reserved nothing"
    );
    assert_eq!(s.engine().stats().wal_committed_seq, 0, "no WAL record");

    let r = http.complete(&logs[1000..]).await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    until("HTTP charge released", || reserved(&budget) == 0).await;

    let ok = client.export(metrics.clone()).await.unwrap().into_inner();
    assert!(ok.partial_success.is_none());
    let st = budget.stats();
    assert_eq!((st.reserved_bytes, st.requests_in_flight), (0, 0));
    assert!(st.peak_bytes >= grpc_charge && st.peak_bytes <= limit());

    let m = reqwest::Client::new()
        .get(format!("http://{}/metrics", s.http_addr))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(m.contains("vraxelith_ingest_memory_refusals_total{transport=\"grpc\"} 1"));
    assert!(m.contains(&format!("vraxelith_ingest_memory_limit_bytes {}", limit())));

    s.shutdown().await.unwrap();
    assert_eq!(budget.stats().reserved_bytes, 0);
    assert_eq!(
        reopen_counts(d.path()).await,
        (1100, rows_of_metrics(&metrics))
    );
    scenario.teardown();
}

/// The reverse: a gRPC request holds its working set; a gzip-compressed,
/// chunked (no `Content-Length`) HTTP request that fits alone is refused
/// with 503, `Retry-After: 1` and `UNAVAILABLE`, and writes nothing. After
/// the gRPC request finishes, the identical HTTP retry succeeds, and both
/// survive a reopen.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_in_flight_refuses_compressed_chunked_http_then_the_retry_succeeds() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let s = vraxelith_server::start(config(d.path(), "")).await.unwrap();
    let budget = s.ingest_budget().clone();
    let (reached, release) = hold_first();

    let metrics = metrics_of_size(3, 255_000);
    let grpc_charge = working_set(Signal::Metrics, 255_000);
    let client = MetricsServiceClient::connect(format!("http://{}", s.grpc_addr))
        .await
        .unwrap();
    let held = {
        let (mut c, m) = (client, metrics.clone());
        tokio::spawn(async move { c.export(m).await })
    };
    until("gRPC request held", || reached.load(SeqCst)).await;
    assert_eq!(reserved(&budget), grpc_charge, "the full working set");

    let logs = synth::logs_request(4, 1, 100, BASE, 1).encode_to_vec();
    assert!(working_set(Signal::Logs, logs.len() as u64) <= limit());
    let compressed = gzip(&logs);
    let post = || async {
        RawPost::start(s.http_addr, "/v1/logs", None, true)
            .await
            .complete(&compressed)
            .await
    };
    let r = post().await;
    assert_eq!(r.status, 503);
    assert!(r.head.contains("\r\nretry-after: 1"), "{}", r.head);
    let st = RpcStatus::decode(r.body.as_slice()).unwrap();
    assert_eq!(st.code, 14);
    assert!(
        st.message.contains("ingest memory budget"),
        "{}",
        st.message
    );
    let stats = budget.stats();
    assert_eq!((stats.refusals_http, stats.refusals_grpc), (1, 0));
    assert_eq!(
        stats.reserved_bytes, grpc_charge,
        "the refusal returned its bytes"
    );
    assert_eq!(s.engine().stats().wal_committed_seq, 0, "no WAL record");

    release.store(true, SeqCst);
    held.await.unwrap().unwrap();
    until("gRPC charge released", || reserved(&budget) == 0).await;

    let r = post().await;
    assert_eq!(r.status, 200, "{}", String::from_utf8_lossy(&r.body));
    assert_eq!(reserved(&budget), 0);
    fail::remove("ingest-transport-reserved");

    s.shutdown().await.unwrap();
    assert_eq!(
        reopen_counts(d.path()).await,
        (100, rows_of_metrics(&metrics))
    );
    scenario.teardown();
}

/// Cancellation releases what the request held; work that continues after
/// its caller has gone keeps its charge until that work ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancellation_releases_and_continuing_work_keeps_its_charge() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let s = vraxelith_server::start(config(d.path(), "")).await.unwrap();
    let budget = s.ingest_budget().clone();

    // HTTP: the client disconnects mid-body; the handler's read fails and
    // its future ends, returning the reservation.
    let mut http = RawPost::start(s.http_addr, "/v1/logs", Some(100_000), false).await;
    http.send(&[0u8; 10]).await;
    until("HTTP body reserved", || reserved(&budget) == 100_000).await;
    drop(http);
    until("disconnect released", || {
        let st = budget.stats();
        st.reserved_bytes == 0 && st.requests_in_flight == 0
    })
    .await;

    // gRPC: the handler is held with its working set when the client
    // cancels. The work is still running, so the charge stays until it
    // ends, whether or not it gets to commit.
    let (reached, release) = hold_first();
    let req = synth::logs_request(5, 1, 50, BASE, 1);
    let charge = working_set(Signal::Logs, req.encoded_len() as u64);
    let mut client = LogsServiceClient::connect(format!("http://{}", s.grpc_addr))
        .await
        .unwrap();
    let call = {
        let r = req.clone();
        tokio::spawn(async move { client.export(r).await })
    };
    until("gRPC request held", || reached.load(SeqCst)).await;
    call.abort();
    assert!(call.await.unwrap_err().is_cancelled());
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(reserved(&budget), charge, "held while the work runs");
    release.store(true, SeqCst);
    until("cancelled work released", || {
        let st = budget.stats();
        st.reserved_bytes == 0 && st.requests_in_flight == 0
    })
    .await;
    fail::remove("ingest-transport-reserved");

    // Whether the abandoned request reached the WAL before its future was
    // dropped depends on where hyper noticed the reset (an existing
    // at-least-once property); either way it is whole.
    s.shutdown().await.unwrap();
    let (logs, _) = reopen_counts(d.path()).await;
    assert!(logs == 0 || logs == 50, "all of it or none of it: {logs}");
    scenario.teardown();
}

/// A request still reading its body when shutdown's grace ends is cut off
/// with its connection, and its reservation is returned.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_returns_reservations_of_cut_off_requests() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let s = vraxelith_server::start(config(d.path(), "")).await.unwrap();
    let budget = s.ingest_budget().clone();
    let mut http = RawPost::start(s.http_addr, "/v1/logs", Some(50_000), false).await;
    http.send(&[0u8; 10]).await;
    until("HTTP body reserved", || reserved(&budget) == 50_000).await;
    s.shutdown().await.unwrap();
    let st = budget.stats();
    assert_eq!((st.reserved_bytes, st.requests_in_flight), (0, 0));
    drop(http);
    scenario.teardown();
}

/// Malformed input returns its reservation; permanently oversized requests
/// are refused as before (413 / `RESOURCE_EXHAUSTED`), never as budget
/// pressure; partial success is unchanged for admitted requests.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_oversized_and_partial_requests() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let s = vraxelith_server::start(config(d.path(), "")).await.unwrap();
    let budget = s.ingest_budget().clone();
    let base = format!("http://{}", s.http_addr);
    let http = reqwest::Client::new();
    let post = |body: Vec<u8>, enc: Option<&'static str>| {
        let mut r = http
            .post(format!("{base}/v1/logs"))
            .header("content-type", "application/x-protobuf")
            .body(body);
        if let Some(e) = enc {
            r = r.header("content-encoding", e);
        }
        r.send()
    };

    // Malformed protobuf: reserved up to its working set, then released.
    let r = post(vec![0xff; 4000], None).await.unwrap();
    assert_eq!(r.status(), 400);
    assert_eq!(reserved(&budget), 0);
    assert!(budget.stats().peak_bytes >= working_set(Signal::Logs, 4000));

    // Above max_request_bytes: on the wire, after decompression, chunked,
    // and over gRPC (tonic refuses the frame header with OUT_OF_RANGE before
    // buffering it). Permanent classes, not budget refusals.
    let big = vec![0u8; MAX_REQUEST as usize + 1];
    assert_eq!(post(big.clone(), None).await.unwrap().status(), 413);
    assert_eq!(post(gzip(&big), Some("gzip")).await.unwrap().status(), 413);
    let r = RawPost::start(s.http_addr, "/v1/logs", None, false)
        .await
        .complete(&big)
        .await;
    assert_eq!(r.status, 413);
    let mut logs = LogsServiceClient::connect(format!("http://{}", s.grpc_addr))
        .await
        .unwrap();
    let mut huge = synth::logs_request(6, 1, 1, BASE, 1);
    huge.resource_logs[0].scope_logs[0].log_records[0].body = Some(AnyValue {
        value: Some(any_value::Value::StringValue(
            "x".repeat(MAX_REQUEST as usize),
        )),
    });
    let e = logs.export(huge).await.unwrap_err();
    assert_eq!(e.code(), Code::OutOfRange, "{e:?}");
    let st = budget.stats();
    assert_eq!(
        (st.refusals_http, st.refusals_grpc, st.reserved_bytes),
        (0, 0, 0)
    );

    // Partial success, both transports: one record with a bad trace id.
    let mut partial = synth::logs_request(7, 1, 3, BASE, 1);
    partial.resource_logs[0].scope_logs[0]
        .log_records
        .push(LogRecord {
            trace_id: vec![1; 7],
            ..Default::default()
        });
    let r = post(partial.encode_to_vec(), None).await.unwrap();
    assert_eq!(r.status(), 200);
    let o = ExportLogsServiceResponse::decode(r.bytes().await.unwrap()).unwrap();
    assert_eq!(o.partial_success.unwrap().rejected_log_records, 1);
    let o = logs.export(partial).await.unwrap().into_inner();
    assert_eq!(o.partial_success.unwrap().rejected_log_records, 1);
    let st = budget.stats();
    assert_eq!((st.reserved_bytes, st.requests_in_flight), (0, 0));
    assert_eq!(count(&base, "logs").await, 6);
    s.shutdown().await.unwrap();
    scenario.teardown();
}

/// A budget that cannot admit one maximum-size request alone is refused
/// at startup, so a budget refusal is always temporary.
#[tokio::test]
async fn a_budget_below_one_maximum_request_is_refused_at_startup() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path(), "");
    cfg.server.ingest_memory_limit_bytes = Some(limit() - 1);
    let e = vraxelith_server::start(cfg).await.err().unwrap();
    assert!(e.to_string().contains("ingest_memory_limit_bytes"), "{e:#}");
    let mut cfg = config(d.path(), "");
    cfg.server.ingest_memory_limit_bytes = None;
    assert_eq!(cfg.ingest_memory_limit(), 512 << 20);
    cfg.server.max_request_bytes = 64 << 20;
    assert_eq!(cfg.ingest_memory_limit(), max_charge(64 << 20));
    scenario.teardown();
}

/// A refusal decided before the body is read (budget full at the declared
/// length) still reaches a client that starts uploading only afterwards:
/// the server reads and discards the body instead of closing the connection
/// under it, which would turn a retryable 503 into a broken pipe. The body
/// is larger than the socket buffers, so a closed connection fails the
/// client's writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn early_refusals_reach_clients_that_are_still_uploading() {
    const MAX: u64 = 8 << 20;
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path(), "");
    cfg.server.max_request_bytes = MAX as usize;
    cfg.server.ingest_memory_limit_bytes = Some(max_charge(MAX));
    let s = vraxelith_server::start(cfg).await.unwrap();
    let budget = s.ingest_budget().clone();
    let (reached, release) = hold_first();
    let grpc_bytes = MAX as usize - (64 << 10);
    let metrics = metrics_of_size(8, grpc_bytes);
    let mut client = MetricsServiceClient::connect(format!("http://{}", s.grpc_addr))
        .await
        .unwrap();
    let held = tokio::spawn(async move { client.export(metrics).await });
    until("gRPC request held", || reached.load(SeqCst)).await;

    let body = vec![0u8; MAX as usize - 1000];
    assert!(working_set(Signal::Metrics, grpc_bytes as u64) + body.len() as u64 > max_charge(MAX));
    let http = RawPost::start(s.http_addr, "/v1/logs", Some(body.len()), false).await;
    // The refusal is decided from the headers alone; only then does the
    // client send its body.
    until("refused at the declared length", || {
        budget.stats().refusals_http == 1
    })
    .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let r = http.complete(&body).await;
    assert_eq!(r.status, 503, "{}", r.head);
    assert!(r.head.contains("\r\nretry-after: 1"), "{}", r.head);
    assert_eq!(RpcStatus::decode(r.body.as_slice()).unwrap().code, 14);
    assert_eq!(
        budget.stats().reserved_bytes,
        working_set(Signal::Metrics, grpc_bytes as u64)
    );

    release.store(true, SeqCst);
    held.await.unwrap().unwrap();
    fail::remove("ingest-transport-reserved");
    s.shutdown().await.unwrap();
    scenario.teardown();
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
