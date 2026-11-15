//! Deterministic synthetic OTLP data, used by tests, the reference-model
//! checker, and the benchmark harness. Not used on production paths.

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, InstrumentationScope, KeyValue, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary,
    SummaryDataPoint, exponential_histogram_data_point::Buckets, metric::Data, number_data_point,
    summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, span};

/// SplitMix64: tiny, deterministic, good enough for synthetic data.
#[derive(Debug, Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Rng(seed ^ 0x9E37_79B9_7F4A_7C15)
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        if n == 0 { 0 } else { self.next_u64() % n }
    }
    pub fn bytes<const N: usize>(&mut self) -> [u8; N] {
        let mut out = [0u8; N];
        for chunk in out.chunks_mut(8) {
            let v = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&v[..chunk.len()]);
        }
        if out.iter().all(|&b| b == 0) {
            out[0] = 1;
        }
        out
    }
}

pub fn kv_str(k: &str, v: impl Into<String>) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(AnyValue {
            value: Some(Value::StringValue(v.into())),
        }),
        ..Default::default()
    }
}

pub fn kv_int(k: &str, v: i64) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(AnyValue {
            value: Some(Value::IntValue(v)),
        }),
        ..Default::default()
    }
}

pub const SERVICES: [&str; 8] = [
    "checkout",
    "cart",
    "payment",
    "frontend",
    "inventory",
    "shipping",
    "auth",
    "recommendation",
];
const LEVELS: [(i32, &str); 4] = [(5, "DEBUG"), (9, "INFO"), (13, "WARN"), (17, "ERROR")];
const ROUTES: [&str; 6] = [
    "/api/cart",
    "/api/checkout",
    "/api/items",
    "/health",
    "/login",
    "/api/pay",
];

fn resource(service: &str, instance: u64) -> Resource {
    Resource {
        attributes: vec![
            kv_str("service.name", service),
            kv_str("service.instance.id", format!("{service}-{instance}")),
            kv_str("host.name", format!("node-{}", instance % 16)),
            kv_str("deployment.environment", "prod"),
        ],
        ..Default::default()
    }
}

fn scope() -> Option<InstrumentationScope> {
    Some(InstrumentationScope {
        name: "synth".into(),
        version: "1.0.0".into(),
        ..Default::default()
    })
}

/// `resources` resources, each with `per_resource` log records spread across
/// `[base_ns, base_ns + span_ns)`.
pub fn logs_request(
    seed: u64,
    resources: usize,
    per_resource: usize,
    base_ns: u64,
    span_ns: u64,
) -> ExportLogsServiceRequest {
    let mut rng = Rng::new(seed);
    let mut out = ExportLogsServiceRequest::default();
    for r in 0..resources {
        let svc = SERVICES[(seed as usize + r) % SERVICES.len()];
        let mut records = Vec::with_capacity(per_resource);
        for _ in 0..per_resource {
            let (sev, text) = LEVELS[rng.below(LEVELS.len() as u64) as usize];
            let route = ROUTES[rng.below(ROUTES.len() as u64) as usize];
            let user = rng.below(100_000);
            let correlated = rng.below(4) != 0;
            records.push(LogRecord {
                time_unix_nano: base_ns + rng.below(span_ns.max(1)),
                observed_time_unix_nano: base_ns + span_ns,
                severity_number: sev,
                severity_text: text.into(),
                body: Some(AnyValue {
                    value: Some(Value::StringValue(format!(
                        "handled request {route} for user {user} in {} ms",
                        rng.below(500)
                    ))),
                }),
                attributes: vec![
                    kv_str("http.route", route),
                    kv_int(
                        "http.status_code",
                        [200, 200, 200, 404, 500][rng.below(5) as usize],
                    ),
                    kv_str("user.id", format!("u{user}")),
                ],
                trace_id: if correlated {
                    rng.bytes::<16>().to_vec()
                } else {
                    vec![]
                },
                span_id: if correlated {
                    rng.bytes::<8>().to_vec()
                } else {
                    vec![]
                },
                ..Default::default()
            });
        }
        out.resource_logs.push(ResourceLogs {
            resource: Some(resource(svc, r as u64)),
            scope_logs: vec![ScopeLogs {
                scope: scope(),
                log_records: records,
                ..Default::default()
            }],
            ..Default::default()
        });
    }
    out
}

/// `traces` traces of `spans_per_trace` spans each. Returns the request and the trace ids.
pub fn traces_request(
    seed: u64,
    traces: usize,
    spans_per_trace: usize,
    base_ns: u64,
    span_ns: u64,
) -> (ExportTraceServiceRequest, Vec<[u8; 16]>) {
    let mut rng = Rng::new(seed);
    let mut ids = Vec::with_capacity(traces);
    let mut by_service: Vec<Vec<Span>> = vec![Vec::new(); SERVICES.len()];
    for _ in 0..traces {
        let trace_id = rng.bytes::<16>();
        ids.push(trace_id);
        let start = base_ns + rng.below(span_ns.max(1));
        let mut parent: Vec<u8> = vec![];
        for s in 0..spans_per_trace {
            let span_id = rng.bytes::<8>();
            let svc = rng.below(SERVICES.len() as u64) as usize;
            let st = start + s as u64 * 1_000;
            let error = rng.below(20) == 0;
            by_service[svc].push(Span {
                trace_id: trace_id.to_vec(),
                span_id: span_id.to_vec(),
                parent_span_id: parent.clone(),
                name: format!(
                    "{} {}",
                    ["GET", "POST"][rng.below(2) as usize],
                    ROUTES[rng.below(6) as usize]
                ),
                kind: 1 + rng.below(5) as i32,
                start_time_unix_nano: st,
                end_time_unix_nano: st + 1_000 + rng.below(5_000_000),
                attributes: vec![
                    kv_str("http.method", "GET"),
                    kv_int("http.status_code", if error { 500 } else { 200 }),
                ],
                events: if s == 0 {
                    vec![span::Event {
                        time_unix_nano: st + 10,
                        name: "exception".into(),
                        attributes: vec![kv_str("exception.type", "Timeout")],
                        ..Default::default()
                    }]
                } else {
                    vec![]
                },
                links: if s == 1 {
                    vec![span::Link {
                        trace_id: rng.bytes::<16>().to_vec(),
                        span_id: rng.bytes::<8>().to_vec(),
                        ..Default::default()
                    }]
                } else {
                    vec![]
                },
                status: Some(Status {
                    code: if error { 2 } else { 1 },
                    message: if error { "boom".into() } else { String::new() },
                }),
                ..Default::default()
            });
            parent = span_id.to_vec();
        }
    }
    let mut req = ExportTraceServiceRequest::default();
    for (i, spans) in by_service.into_iter().enumerate() {
        if spans.is_empty() {
            continue;
        }
        req.resource_spans.push(ResourceSpans {
            resource: Some(resource(SERVICES[i], i as u64)),
            scope_spans: vec![ScopeSpans {
                scope: scope(),
                spans,
                ..Default::default()
            }],
            ..Default::default()
        });
    }
    (req, ids)
}

/// One request with `series` series for each metric type, `points` points per series.
pub fn metrics_request(
    seed: u64,
    series: usize,
    points: usize,
    base_ns: u64,
    step_ns: u64,
) -> ExportMetricsServiceRequest {
    let mut rng = Rng::new(seed);
    let attrs = |i: usize| {
        vec![
            kv_str("http.route", ROUTES[i % ROUTES.len()]),
            kv_int("shard", i as i64),
        ]
    };
    let mut gauge = Vec::new();
    let mut sum = Vec::new();
    let mut hist = Vec::new();
    let mut exp = Vec::new();
    let mut summ = Vec::new();
    for s in 0..series {
        for p in 0..points {
            let t = base_ns + p as u64 * step_ns;
            gauge.push(NumberDataPoint {
                attributes: attrs(s),
                time_unix_nano: t,
                value: Some(number_data_point::Value::AsDouble(
                    (rng.below(10_000) as f64) / 100.0,
                )),
                ..Default::default()
            });
            sum.push(NumberDataPoint {
                attributes: attrs(s),
                start_time_unix_nano: base_ns,
                time_unix_nano: t,
                value: Some(number_data_point::Value::AsInt((p as i64 + 1) * 10)),
                ..Default::default()
            });
            let counts = vec![rng.below(10), rng.below(10), rng.below(10)];
            hist.push(HistogramDataPoint {
                attributes: attrs(s),
                start_time_unix_nano: t.saturating_sub(step_ns),
                time_unix_nano: t,
                count: counts.iter().sum(),
                sum: Some(12.5),
                bucket_counts: counts,
                explicit_bounds: vec![10.0, 100.0],
                min: Some(0.5),
                max: Some(250.0),
                ..Default::default()
            });
            exp.push(ExponentialHistogramDataPoint {
                attributes: attrs(s),
                start_time_unix_nano: base_ns,
                time_unix_nano: t,
                count: 6,
                sum: Some(3.0),
                scale: 2,
                zero_count: 1,
                positive: Some(Buckets {
                    offset: -1,
                    bucket_counts: vec![2, 3],
                }),
                negative: None,
                ..Default::default()
            });
            summ.push(SummaryDataPoint {
                attributes: attrs(s),
                time_unix_nano: t,
                count: 10,
                sum: 55.0,
                quantile_values: vec![
                    ValueAtQuantile {
                        quantile: 0.5,
                        value: 5.0,
                    },
                    ValueAtQuantile {
                        quantile: 0.99,
                        value: 9.9,
                    },
                ],
                ..Default::default()
            });
        }
    }
    let metric = |name: &str, unit: &str, data: Data| Metric {
        name: name.into(),
        unit: unit.into(),
        data: Some(data),
        ..Default::default()
    };
    let cumulative = AggregationTemporality::Cumulative as i32;
    let delta = AggregationTemporality::Delta as i32;
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(resource(SERVICES[seed as usize % SERVICES.len()], 0)),
            scope_metrics: vec![ScopeMetrics {
                scope: scope(),
                metrics: vec![
                    metric(
                        "system.cpu.utilization",
                        "1",
                        Data::Gauge(Gauge { data_points: gauge }),
                    ),
                    metric(
                        "http.server.requests",
                        "{request}",
                        Data::Sum(Sum {
                            data_points: sum,
                            aggregation_temporality: cumulative,
                            is_monotonic: true,
                        }),
                    ),
                    metric(
                        "http.server.duration",
                        "ms",
                        Data::Histogram(Histogram {
                            data_points: hist,
                            aggregation_temporality: delta,
                        }),
                    ),
                    metric(
                        "rpc.latency",
                        "ms",
                        Data::ExponentialHistogram(ExponentialHistogram {
                            data_points: exp,
                            aggregation_temporality: cumulative,
                        }),
                    ),
                    metric(
                        "legacy.latency",
                        "ms",
                        Data::Summary(Summary { data_points: summ }),
                    ),
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
}
