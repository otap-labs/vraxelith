//! Expansion factors behind the in-flight ingest budget
//! (docs/design/memory-budget.md, section 7 step 4).
//!
//! For each signal and request shape, measures with a counting global
//! allocator, relative to the protobuf size `D` (`encoded_len`):
//! - the Prost-decoded request: live bytes held after decoding (`P`) and
//!   the peak during decoding;
//! - Arrow conversion: the peak above the decoded request while converting,
//!   and the live bytes the batch holds afterwards (`A`), next to
//!   `get_array_memory_size`;
//! - the WAL re-encode (`req.encode()`, `D`);
//! - the working set while one request is in flight: `P + peak(convert) + 2D`
//!   (re-encode plus envelope copy), as a multiple of `D`;
//! - the gzip size of the body, as a client would send it;
//! - the time of Prost decoding and of `encoded_len` on the decoded request
//!   (the size the gRPC handler charges by).
//!
//! Single-threaded and deterministic; prints JSON lines. Run:
//! `cargo run --release -p vraxelith-bench --bin ingest_budget_probe`.

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric::Data,
};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use prost::Message;
use vraxelith_model::{convert_logs, convert_metrics, convert_spans, synth};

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

/// Live bytes now, and the peak since the last mark is reset to now.
fn mark() -> i64 {
    let now = LIVE.load(Relaxed);
    PEAK.store(now, Relaxed);
    now
}

fn measure<R: Message + Default>(
    signal: &str,
    shape: &str,
    records: usize,
    req: R,
    convert: impl Fn(&R) -> (usize, u64),
) {
    let body = req.encode_to_vec();
    drop(req);
    let d = body.len() as f64;
    let gz = {
        let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        e.write_all(&body).unwrap();
        e.finish().unwrap().len()
    };

    let before = mark();
    let decoded = R::decode(body.as_slice()).unwrap();
    let p_live = LIVE.load(Relaxed) - before;
    let p_peak = PEAK.load(Relaxed) - before;

    let before = mark();
    let (arrow_reported, rejected) = convert(&decoded);
    // `convert` drops the batch before returning; its peak is the conversion
    // peak, the live delta at return is any leak (expected 0).
    let a_peak = PEAK.load(Relaxed) - before;
    let a_leak = LIVE.load(Relaxed) - before;

    let before = mark();
    let reencoded = decoded.encode_to_vec();
    let e_live = LIVE.load(Relaxed) - before;
    drop(reencoded);
    drop(decoded);

    let working_set = p_live + a_peak + 2 * body.len() as i64;

    // Cost of the gRPC charge's size walk against the decode it follows
    // (median of 31 runs each).
    let median = |f: &mut dyn FnMut()| {
        let mut t: Vec<u128> = (0..31)
            .map(|_| {
                let s = std::time::Instant::now();
                f();
                s.elapsed().as_nanos()
            })
            .collect();
        t.sort_unstable();
        t[15] as f64 / 1000.0
    };
    let held = R::decode(body.as_slice()).unwrap();
    let decode_us = median(&mut || drop(std::hint::black_box(R::decode(body.as_slice()).unwrap())));
    let encoded_len_us = median(&mut || {
        std::hint::black_box(held.encoded_len());
    });
    println!(
        "{}",
        serde_json::json!({
            "signal": signal,
            "shape": shape,
            "records": records,
            "rejected": rejected,
            "protobuf_bytes": body.len(),
            "gzip_bytes": gz,
            "decoded_live_bytes": p_live,
            "decode_peak_bytes": p_peak,
            "convert_peak_bytes": a_peak,
            "convert_leak_bytes": a_leak,
            "arrow_reported_bytes": arrow_reported,
            "reencode_bytes": e_live,
            "decoded_over_d": (p_live as f64 / d * 100.0).round() / 100.0,
            "convert_peak_over_d": (a_peak as f64 / d * 100.0).round() / 100.0,
            "arrow_reported_over_d": (arrow_reported as f64 / d * 100.0).round() / 100.0,
            "working_set_over_d": (working_set as f64 / d * 100.0).round() / 100.0,
            "decode_us": decode_us,
            "encoded_len_us": encoded_len_us,
        })
    );
}

fn logs(req: &ExportLogsServiceRequest) -> (usize, u64) {
    let c = convert_logs(req, 1).unwrap();
    (c.batch.get_array_memory_size(), c.rejected)
}
fn spans(req: &ExportTraceServiceRequest) -> (usize, u64) {
    let c = convert_spans(req, 1).unwrap();
    (c.batch.get_array_memory_size(), c.rejected)
}
fn metrics(req: &ExportMetricsServiceRequest) -> (usize, u64) {
    let c = convert_metrics(req, 1).unwrap();
    (c.batch.get_array_memory_size(), c.rejected)
}

fn empty_logs(n: usize) -> ExportLogsServiceRequest {
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            scope_logs: vec![ScopeLogs {
                log_records: vec![LogRecord::default(); n],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn empty_spans(n: usize) -> ExportTraceServiceRequest {
    // Valid ids, everything else empty: each span is accepted.
    let span = Span {
        trace_id: vec![1; 16],
        span_id: vec![2; 8],
        ..Default::default()
    };
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![span; n],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn empty_points(n: usize) -> ExportMetricsServiceRequest {
    let point = NumberDataPoint {
        time_unix_nano: BASE,
        value: Some(opentelemetry_proto::tonic::metrics::v1::number_data_point::Value::AsInt(0)),
        ..Default::default()
    };
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "m".into(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: vec![point; n],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}

fn main() {
    // Workload shapes of loadgen/sustained (500, 496 and 500 records), and
    // Collector-sized batches of about 8,192 records.
    for (shape, per, traces, series) in [("workload", 500, 62, 1), ("collector", 8192, 1024, 16)] {
        measure(
            "logs",
            shape,
            per,
            synth::logs_request(7, 1, per, BASE, 60 * SEC),
            logs,
        );
        measure(
            "spans",
            shape,
            traces * 8,
            synth::traces_request(7, traces, 8, BASE, 60 * SEC).0,
            spans,
        );
        measure(
            "metrics",
            shape,
            series * 500,
            synth::metrics_request(7, series, 100, BASE, SEC),
            metrics,
        );
    }
    // Adversarial: near-empty records, the most decoded bytes per wire byte.
    let n = 100_000;
    measure("logs", "empty-records", n, empty_logs(n), logs);
    measure("spans", "ids-only", n, empty_spans(n), spans);
    measure("metrics", "int-gauge-points", n, empty_points(n), metrics);
}
