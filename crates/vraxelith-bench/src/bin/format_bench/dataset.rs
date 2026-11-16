//! Deterministic dataset for the segment format benchmark ("format dataset v1").
//!
//! Requests are built as OTLP protobuf structs and converted with the
//! production converters, so the Arrow schema and every value encoding
//! (typed attribute maps, OTLP/JSON for nested values, hex ids) are exactly
//! what the engine stores. All data falls in one hour-aligned partition.
//!
//! Shared world: 40 services x 10 instances = 400 resources with 10
//! attributes each, 6 instrumentation scopes, 250 HTTP routes, 500 code
//! functions. Selections use a cubic skew so a few values dominate, as in
//! production traffic.
//!
//! * Logs: requests of 500 records from one resource. Severity is 15% DEBUG,
//!   70% INFO, 10% WARN, 4% ERROR, 1% FATAL. Bodies come from 300 templates
//!   with high-cardinality parameters; 8% are structured kvlist bodies and a
//!   quarter of ERROR/FATAL bodies are ~1 KB stack traces. 4-10 attributes,
//!   including `user.id` (1M possible values), a random `session.id` (50%),
//!   an array attribute (30%) and a nested kvlist attribute (20%). 70% carry
//!   trace and span ids.
//! * Spans: traces of 5-60 spans (skewed small) across services, written as
//!   requests of 500 spans per resource. HTTP, database, messaging and
//!   internal spans carry their semantic-convention attributes, including
//!   high-cardinality `url.path`, `db.query.text` and `client.address`.
//!   4% have an exception event with a stack trace, 8% have log events,
//!   2% have a link; 3% are errors. Internal spans sometimes have array or
//!   kvlist attributes.
//! * Metrics: 60 metrics (24 monotonic counters, 3 delta sums, 3
//!   up-down counters, 20 gauges, 8 explicit-bucket histograms with 15
//!   buckets, 1 exponential histogram, 1 summary), each on 5-100 resources
//!   with 1-8 attribute combinations. Points every 15 s with per-series
//!   jitter; gauges are random walks, counters accumulate random
//!   increments, 5% of histogram points carry an exemplar.

use std::collections::HashSet;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::UInt64Type;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge,
    Histogram, HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum,
    Summary, SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric::Data,
    number_data_point, summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, Status, span};
use serde_json::{Value as Json, json};
use vraxelith_model::convert::{convert_logs, convert_metrics, convert_spans};
use vraxelith_model::synth::Rng;
use vraxelith_model::{Signal, schema::col};
use vraxelith_storage::segment;

/// 2026-01-01T00:00:00Z; all data lies in `[BASE_NS, BASE_NS + WINDOW_NS)`.
pub const BASE_NS: u64 = 1_767_225_600_000_000_000;
pub const WINDOW_NS: u64 = 3_600_000_000_000;
const STEP_NS: u64 = 15_000_000_000;

const DOMAINS: [&str; 8] = [
    "checkout",
    "cart",
    "payment",
    "catalog",
    "search",
    "shipping",
    "identity",
    "notification",
];
const ROLES: [&str; 5] = ["api", "worker", "gateway", "proxy", "scheduler"];
const NOUNS: [&str; 25] = [
    "orders",
    "carts",
    "payments",
    "users",
    "products",
    "reviews",
    "sessions",
    "invoices",
    "shipments",
    "coupons",
    "addresses",
    "wishlists",
    "returns",
    "refunds",
    "tickets",
    "messages",
    "notifications",
    "subscriptions",
    "plans",
    "accounts",
    "tokens",
    "reports",
    "exports",
    "imports",
    "webhooks",
];
const ROUTE_SUFFIX: [&str; 10] = [
    "",
    "/{id}",
    "/{id}/items",
    "/search",
    "/{id}/status",
    "/batch",
    "/{id}/history",
    "/export",
    "/{id}/events",
    "/count",
];
const VERBS: [&str; 15] = [
    "handled",
    "rejected",
    "retried",
    "cached",
    "loaded",
    "saved",
    "deleted",
    "validated",
    "published",
    "consumed",
    "scheduled",
    "expired",
    "throttled",
    "synced",
    "indexed",
];
const METHODS: [&str; 20] = [
    "get", "list", "create", "update", "delete", "find", "validate", "apply", "process", "load",
    "save", "sync", "publish", "consume", "render", "parse", "encode", "decode", "lookup", "retry",
];
const HTTP_METHODS: [&str; 4] = ["GET", "POST", "PUT", "DELETE"];
const NAMESPACES: [&str; 8] = [
    "shop",
    "payments",
    "platform",
    "search",
    "logistics",
    "auth",
    "comms",
    "data",
];
const REGIONS: [&str; 4] = ["us-east-1", "us-west-2", "eu-west-1", "ap-southeast-1"];
const LANGS: [&str; 5] = ["java", "go", "python", "nodejs", "dotnet"];
const EXCEPTIONS: [&str; 20] = [
    "java.lang.IllegalStateException",
    "java.lang.NullPointerException",
    "java.io.IOException",
    "java.util.concurrent.TimeoutException",
    "java.net.SocketTimeoutException",
    "java.sql.SQLTransientConnectionException",
    "ValueError",
    "KeyError",
    "TimeoutError",
    "ConnectionResetError",
    "context.DeadlineExceeded",
    "io.EOF",
    "net.OpError",
    "System.InvalidOperationException",
    "System.TimeoutException",
    "TypeError",
    "RangeError",
    "grpc.Unavailable",
    "grpc.ResourceExhausted",
    "redis.ConnectionError",
];
const DB_SYSTEMS: [&str; 4] = ["postgresql", "mysql", "redis", "mongodb"];
const DB_OPS: [&str; 4] = ["SELECT", "INSERT", "UPDATE", "DELETE"];
const USER_AGENTS: u64 = 50;

pub fn skew(rng: &mut Rng, n: usize) -> usize {
    let u = rng.below(1 << 20) as f64 / (1u64 << 20) as f64;
    ((u * u * u) * n as f64) as usize
}

fn s(v: impl Into<String>) -> AnyValue {
    AnyValue {
        value: Some(Value::StringValue(v.into())),
    }
}
fn i(v: i64) -> AnyValue {
    AnyValue {
        value: Some(Value::IntValue(v)),
    }
}
fn b(v: bool) -> AnyValue {
    AnyValue {
        value: Some(Value::BoolValue(v)),
    }
}
fn d(v: f64) -> AnyValue {
    AnyValue {
        value: Some(Value::DoubleValue(v)),
    }
}
fn arr(values: Vec<AnyValue>) -> AnyValue {
    AnyValue {
        value: Some(Value::ArrayValue(ArrayValue { values })),
    }
}
fn kvl(values: Vec<KeyValue>) -> AnyValue {
    AnyValue {
        value: Some(Value::KvlistValue(KeyValueList { values })),
    }
}
fn kv(k: &str, v: AnyValue) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(v),
        ..Default::default()
    }
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub struct Res {
    pub svc: usize,
    pub resource: Resource,
}

pub struct World {
    pub services: Vec<String>,
    pub resources: Vec<Res>,
    pub scopes: Vec<InstrumentationScope>,
    pub routes: Vec<String>,
    pub funcs: Vec<String>,
}

impl World {
    pub fn new(rng: &mut Rng) -> Self {
        let services: Vec<String> = (0..40)
            .map(|k| format!("{}-{}", DOMAINS[k % 8], ROLES[k / 8]))
            .collect();
        let mut resources = Vec::new();
        for (svc, name) in services.iter().enumerate() {
            for inst in 0..10u64 {
                let h = rng.below(150);
                resources.push(Res {
                    svc,
                    resource: Resource {
                        attributes: vec![
                            kv("service.name", s(name.clone())),
                            kv(
                                "service.version",
                                s(format!("{}.{}.{}", 1 + svc % 3, svc % 7, inst % 4)),
                            ),
                            kv("service.instance.id", s(hex(&rng.bytes::<16>()))),
                            kv("host.name", s(format!("ip-10-0-{}-{}", h / 256, h % 256))),
                            kv("k8s.namespace.name", s(NAMESPACES[svc % 8])),
                            kv(
                                "k8s.pod.name",
                                s(format!("{name}-{:05x}", rng.below(1 << 20))),
                            ),
                            kv("cloud.region", s(REGIONS[inst as usize % 4])),
                            kv("deployment.environment.name", s("production")),
                            kv("telemetry.sdk.language", s(LANGS[svc % 5])),
                            kv("telemetry.sdk.version", s(format!("1.{}.0", 30 + svc % 9))),
                        ],
                        ..Default::default()
                    },
                });
            }
        }
        let scope = |name: &str, version: &str, attrs: Vec<KeyValue>| InstrumentationScope {
            name: name.into(),
            version: version.into(),
            attributes: attrs,
            ..Default::default()
        };
        let scopes = vec![
            scope("io.opentelemetry.http", "1.38.0", vec![]),
            scope("io.opentelemetry.jdbc", "1.38.0", vec![]),
            scope("opentelemetry.instrumentation.flask", "0.48b0", vec![]),
            scope("go.opentelemetry.io/contrib/net/http", "0.53.0", vec![]),
            scope("app.custom", "2.1.0", vec![kv("team", s("payments"))]),
            scope("io.opentelemetry.kafka", "1.38.0", vec![]),
        ];
        let routes = (0..250)
            .map(|k| {
                format!(
                    "/api/v{}/{}{}",
                    1 + usize::from(k % 3 == 0),
                    NOUNS[k % 25],
                    ROUTE_SUFFIX[k / 25]
                )
            })
            .collect();
        let funcs = (0..500)
            .map(|k| {
                let n = NOUNS[k % 25];
                format!(
                    "com.example.{}.{}{}Service.{}",
                    DOMAINS[k % 8],
                    n[..1].to_uppercase(),
                    &n[1..],
                    METHODS[(k / 25) % 20]
                )
            })
            .collect();
        World {
            services,
            resources,
            scopes,
            routes,
            funcs,
        }
    }

    fn stack(&self, rng: &mut Rng) -> String {
        let mut out = format!(
            "{}: {} failed\n",
            EXCEPTIONS[skew(rng, EXCEPTIONS.len())],
            METHODS[rng.below(20) as usize]
        );
        for _ in 0..12 {
            let f = &self.funcs[skew(rng, self.funcs.len())];
            let class = &f[..f.rfind('.').unwrap_or(0)];
            let file = &class[class.rfind('.').map_or(0, |p| p + 1)..];
            out.push_str(&format!("\tat {f}({file}.java:{})\n", 10 + rng.below(900)));
        }
        out
    }

    fn url_path(&self, rng: &mut Rng, route: &str) -> String {
        route.replace("{id}", &rng.below(1_000_000).to_string())
    }
}

/// Values queries look up, chosen from the generated data.
#[derive(Default, Debug, Clone)]
pub struct Probes {
    pub service: String,
    pub trace_id: String,
    pub user_id: String,
    pub route: String,
    pub metric: String,
    pub series_id: u64,
}

pub struct Dataset {
    pub signal: Signal,
    pub batch: RecordBatch,
    pub probes: Probes,
    pub stats: Json,
}

fn sorted(signal: Signal, batches: Vec<RecordBatch>) -> RecordBatch {
    let b = segment::concat(signal, &batches).expect("concat");
    segment::sort_batch(signal, &b).expect("sort")
}

fn distinct_str(batch: &RecordBatch, name: &str) -> usize {
    let a = batch
        .column_by_name(name)
        .expect("column")
        .as_string::<i32>();
    a.iter().flatten().collect::<HashSet<_>>().len()
}

pub fn logs(rows: usize, w: &World, seed: u64) -> Dataset {
    let mut rng = Rng::new(seed ^ 0x10);
    let per_req = 500;
    let n_req = rows.div_ceil(per_req);
    let mut batches = Vec::with_capacity(n_req);
    let mut probes = Probes {
        service: w.services[0].clone(),
        route: w.routes[0].clone(),
        ..Default::default()
    };
    let (mut nested, mut done) = (0u64, 0usize);
    for q in 0..n_req {
        let res = &w.resources[skew(&mut rng, w.resources.len())];
        let slice0 = BASE_NS + (WINDOW_NS as u128 * q as u128 / n_req as u128) as u64;
        let slice_len = WINDOW_NS / n_req as u64;
        let n = per_req.min(rows - done);
        let mut by_scope: [Vec<LogRecord>; 2] = [Vec::new(), Vec::new()];
        for _ in 0..n {
            let ts = slice0 + rng.below(slice_len);
            let (sev, text) = match rng.below(100) {
                0..15 => (5, "DEBUG"),
                15..85 => (9, "INFO"),
                85..95 => (13, "WARN"),
                95..99 => (17, "ERROR"),
                _ => (21, "FATAL"),
            };
            let route = &w.routes[skew(&mut rng, w.routes.len())];
            let user = rng.below(1_000_000);
            let verb = VERBS[skew(&mut rng, VERBS.len())];
            let obj = NOUNS[rng.below(20) as usize];
            let ms = rng.below(5000);
            let mut has_nested = false;
            let body = if sev >= 17 && rng.below(4) == 0 {
                s(w.stack(&mut rng))
            } else if rng.below(100) < 8 {
                has_nested = true;
                kvl(vec![
                    kv("event", s(format!("{obj}.{verb}"))),
                    kv("user_id", i(user as i64)),
                    kv(
                        "detail",
                        kvl(vec![
                            kv("retry", b(rng.below(5) == 0)),
                            kv("elapsed_ms", d(ms as f64 + rng.below(1000) as f64 / 1000.0)),
                            kv(
                                "items",
                                arr(vec![
                                    s(NOUNS[rng.below(25) as usize]),
                                    i(rng.below(100) as i64),
                                ]),
                            ),
                        ]),
                    ),
                ])
            } else if sev >= 13 {
                s(format!(
                    "failed to {verb} {obj}: upstream timeout after {ms}ms (attempt {})",
                    1 + rng.below(3)
                ))
            } else {
                s(format!(
                    "{verb} {obj} request user={user} id={:x} took {ms}ms",
                    rng.next_u64()
                ))
            };
            let status = match rng.below(100) {
                0..80 => 200,
                80..88 => 201,
                88..92 => 204,
                92..96 => 404,
                96..98 => 400,
                98 => 500,
                _ => 503,
            };
            let mut attrs = vec![
                kv("http.route", s(route.clone())),
                kv("http.response.status_code", i(status)),
                kv("user.id", s(format!("u{user}"))),
                kv("thread.id", i(rng.below(64) as i64)),
            ];
            if rng.below(2) == 0 {
                attrs.push(kv("session.id", s(hex(&rng.bytes::<8>()))));
            }
            if rng.below(3) == 0 {
                attrs.push(kv(
                    "code.function",
                    s(w.funcs[skew(&mut rng, w.funcs.len())].clone()),
                ));
            }
            if rng.below(10) == 0 {
                attrs.push(kv("retry", b(rng.below(2) == 0)));
            }
            if rng.below(2) == 0 {
                attrs.push(kv(
                    "latency_ms",
                    d(ms as f64 + rng.below(1000) as f64 / 1000.0),
                ));
            }
            if rng.below(10) < 3 {
                has_nested = true;
                let n = 1 + rng.below(4);
                attrs.push(kv(
                    "tags",
                    arr((0..n).map(|_| s(NOUNS[skew(&mut rng, 25)])).collect()),
                ));
            }
            if rng.below(5) == 0 {
                has_nested = true;
                attrs.push(kv(
                    "ctx",
                    kvl(vec![
                        kv("tenant", s(format!("t{}", rng.below(200)))),
                        kv(
                            "flags",
                            arr(vec![b(rng.below(2) == 0), b(rng.below(2) == 0)]),
                        ),
                        kv(
                            "limits",
                            kvl(vec![kv("rps", i(100 * (1 + rng.below(20) as i64)))]),
                        ),
                    ]),
                ));
            }
            nested += u64::from(has_nested);
            let correlated = rng.below(10) < 7;
            let trace_id = if correlated {
                rng.bytes::<16>().to_vec()
            } else {
                vec![]
            };
            if done == rows / 2 {
                probes.user_id = format!("u{user}");
            }
            if correlated && probes.trace_id.is_empty() && done >= rows / 3 {
                probes.trace_id = hex(&trace_id);
            }
            by_scope[rng.below(2) as usize].push(LogRecord {
                time_unix_nano: ts,
                observed_time_unix_nano: ts + rng.below(2_000_000_000),
                severity_number: sev,
                severity_text: text.into(),
                body: Some(body),
                attributes: attrs,
                span_id: if correlated {
                    rng.bytes::<8>().to_vec()
                } else {
                    vec![]
                },
                trace_id,
                flags: u32::from(correlated),
                ..Default::default()
            });
            done += 1;
        }
        let [a, c] = by_scope;
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(res.resource.clone()),
                scope_logs: [(a, res.svc % 6), (c, (res.svc + 1) % 6)]
                    .into_iter()
                    .filter(|(v, _)| !v.is_empty())
                    .map(|(log_records, sc)| ScopeLogs {
                        scope: Some(w.scopes[sc].clone()),
                        log_records,
                        ..Default::default()
                    })
                    .collect(),
                ..Default::default()
            }],
        };
        batches.push(convert_logs(&req, 0).expect("convert logs").batch);
    }
    let batch = sorted(Signal::Logs, batches);
    let stats = json!({
        "rows": batch.num_rows(),
        "arrow_bytes": segment::batch_bytes(&batch),
        "rows_with_nested_values": nested,
        "distinct_service_name": distinct_str(&batch, col::SERVICE_NAME),
        "distinct_trace_id": distinct_str(&batch, col::TRACE_ID),
        "distinct_body": distinct_str(&batch, "body"),
    });
    Dataset {
        signal: Signal::Logs,
        batch,
        probes,
        stats,
    }
}

pub fn spans(rows: usize, w: &World, seed: u64) -> Dataset {
    let mut rng = Rng::new(seed ^ 0x20);
    let mut buckets: Vec<Vec<Span>> = vec![Vec::new(); w.resources.len()];
    let mut batches = Vec::new();
    let mut probes = Probes {
        service: w.services[0].clone(),
        route: w.routes[0].clone(),
        ..Default::default()
    };
    let (mut total, mut nested, mut traces) = (0usize, 0u64, 0u64);
    let flush = |r: usize, spans: Vec<Span>, batches: &mut Vec<RecordBatch>| {
        let res = &w.resources[r];
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(res.resource.clone()),
                scope_spans: vec![ScopeSpans {
                    scope: Some(w.scopes[res.svc % 6].clone()),
                    spans,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        batches.push(convert_spans(&req, 0).expect("convert spans").batch);
    };
    while total < rows {
        let n = (5 + skew(&mut rng, 56)).min(rows - total).max(1);
        let trace_id = rng.bytes::<16>();
        traces += 1;
        if probes.trace_id.is_empty() && total >= rows / 2 {
            probes.trace_id = hex(&trace_id);
        }
        let start = BASE_NS
            + (WINDOW_NS as u128 * total as u128 / rows as u128) as u64
            + rng.below(1_000_000_000);
        let start = start.min(BASE_NS + WINDOW_NS - 10_000_000_000);
        let mut ids: Vec<[u8; 8]> = Vec::with_capacity(n);
        let mut res_of: Vec<usize> = Vec::with_capacity(n);
        for k in 0..n {
            let span_id = rng.bytes::<8>();
            let parent = (k > 0).then(|| rng.below(k as u64) as usize);
            let r = match parent {
                Some(p) if rng.below(2) == 0 => res_of[p],
                _ => skew(&mut rng, w.resources.len()),
            };
            let st = start + k as u64 * rng.below(2_000_000);
            let dur = (1 + rng.below(1000)) * 10u64.pow(rng.below(4) as u32) * 1000;
            let route = w.routes[skew(&mut rng, w.routes.len())].clone();
            let cat = if k == 0 { 0 } else { rng.below(100) };
            let mut has_nested = false;
            let (name, kind, attrs) = match cat {
                0..45 => {
                    let m = HTTP_METHODS[skew(&mut rng, 4)];
                    let code = match rng.below(100) {
                        0..90 => 200,
                        90..96 => 404,
                        96..98 => 400,
                        _ => 503,
                    };
                    (
                        format!("{m} {route}"),
                        if k == 0 || rng.below(2) == 0 { 2 } else { 3 },
                        vec![
                            kv("http.request.method", s(m)),
                            kv("http.route", s(route.clone())),
                            kv("url.path", s(w.url_path(&mut rng, &route))),
                            kv("http.response.status_code", i(code)),
                            kv(
                                "user_agent.original",
                                s(format!("Mozilla/5.0 client/{}", rng.below(USER_AGENTS))),
                            ),
                            kv(
                                "client.address",
                                s(format!(
                                    "10.{}.{}.{}",
                                    rng.below(256),
                                    rng.below(256),
                                    rng.below(256)
                                )),
                            ),
                            kv("server.port", i(8080)),
                            kv(
                                "network.protocol.version",
                                s(if rng.below(3) == 0 { "2" } else { "1.1" }),
                            ),
                        ],
                    )
                }
                45..70 => {
                    let sys = DB_SYSTEMS[skew(&mut rng, 4)];
                    let op = DB_OPS[skew(&mut rng, 4)];
                    let ns = NAMESPACES[rng.below(8) as usize];
                    let table = NOUNS[skew(&mut rng, 25)];
                    (
                        format!("{op} {ns}.{table}"),
                        3,
                        vec![
                            kv("db.system.name", s(sys)),
                            kv("db.namespace", s(ns)),
                            kv("db.operation.name", s(op)),
                            kv(
                                "db.query.text",
                                s(format!(
                                    "{op} * FROM {table} WHERE id = {} AND tenant_id = {}",
                                    rng.below(10_000_000),
                                    rng.below(500)
                                )),
                            ),
                            kv(
                                "server.address",
                                s(format!("{sys}-{}.{ns}.svc", rng.below(4))),
                            ),
                            kv("db.response.returned_rows", i(rng.below(1000) as i64)),
                        ],
                    )
                }
                70..80 => {
                    let topic = format!(
                        "{}.{}",
                        NOUNS[rng.below(25) as usize],
                        ["events", "commands"][rng.below(2) as usize]
                    );
                    let publish = rng.below(2) == 0;
                    (
                        format!("{} {topic}", if publish { "publish" } else { "process" }),
                        if publish { 4 } else { 5 },
                        vec![
                            kv(
                                "messaging.system",
                                s(if rng.below(3) == 0 {
                                    "rabbitmq"
                                } else {
                                    "kafka"
                                }),
                            ),
                            kv("messaging.destination.name", s(topic)),
                            kv("messaging.message.id", s(hex(&rng.bytes::<8>()))),
                            kv("messaging.batch.message_count", i(1 + rng.below(50) as i64)),
                        ],
                    )
                }
                _ => {
                    let f = w.funcs[skew(&mut rng, w.funcs.len())].clone();
                    let mut a = vec![
                        kv("code.function", s(f.clone())),
                        kv("thread.id", i(rng.below(64) as i64)),
                    ];
                    if rng.below(10) < 4 {
                        has_nested = true;
                        let n = 1 + rng.below(6);
                        a.push(kv(
                            "app.items",
                            arr((0..n).map(|_| i(rng.below(100_000) as i64)).collect()),
                        ));
                    }
                    if rng.below(100) < 15 {
                        has_nested = true;
                        a.push(kv(
                            "app.request.headers",
                            kvl(vec![
                                kv("content-type", s("application/json")),
                                kv("x-request-id", s(hex(&rng.bytes::<8>()))),
                                kv("accept-encoding", arr(vec![s("gzip"), s("br")])),
                            ]),
                        ));
                    }
                    (f, 1, a)
                }
            };
            nested += u64::from(has_nested);
            let mut events = Vec::new();
            if rng.below(100) < 4 {
                events.push(span::Event {
                    time_unix_nano: st + dur / 2,
                    name: "exception".into(),
                    attributes: vec![
                        kv(
                            "exception.type",
                            s(EXCEPTIONS[skew(&mut rng, EXCEPTIONS.len())]),
                        ),
                        kv(
                            "exception.message",
                            s(format!(
                                "{} {} failed",
                                VERBS[rng.below(15) as usize],
                                NOUNS[rng.below(25) as usize]
                            )),
                        ),
                        kv("exception.stacktrace", s(w.stack(&mut rng))),
                    ],
                    ..Default::default()
                });
            }
            if rng.below(100) < 8 {
                for e in 0..1 + rng.below(3) {
                    events.push(span::Event {
                        time_unix_nano: st + e * 1000,
                        name: format!(
                            "{}.{}",
                            NOUNS[rng.below(10) as usize],
                            VERBS[rng.below(15) as usize]
                        ),
                        attributes: vec![
                            kv("message", s(format!("step {e}"))),
                            kv("count", i(rng.below(100) as i64)),
                        ],
                        ..Default::default()
                    });
                }
            }
            let links = if rng.below(100) < 2 {
                vec![span::Link {
                    trace_id: rng.bytes::<16>().to_vec(),
                    span_id: rng.bytes::<8>().to_vec(),
                    attributes: vec![kv("link.kind", s("follows_from"))],
                    ..Default::default()
                }]
            } else {
                vec![]
            };
            let status = match rng.below(100) {
                0..3 => Status {
                    code: 2,
                    message: "upstream timeout".into(),
                },
                3..20 => Status {
                    code: 1,
                    message: String::new(),
                },
                _ => Status::default(),
            };
            buckets[r].push(Span {
                trace_id: trace_id.to_vec(),
                span_id: span_id.to_vec(),
                parent_span_id: parent.map(|p| ids[p].to_vec()).unwrap_or_default(),
                name,
                kind,
                start_time_unix_nano: st,
                end_time_unix_nano: st + dur,
                attributes: attrs,
                events,
                links,
                status: Some(status),
                flags: 1,
                ..Default::default()
            });
            ids.push(span_id);
            res_of.push(r);
            if buckets[r].len() >= 500 {
                flush(r, std::mem::take(&mut buckets[r]), &mut batches);
            }
        }
        total += n;
    }
    for (r, b) in buckets.into_iter().enumerate() {
        if !b.is_empty() {
            flush(r, b, &mut batches);
        }
    }
    let batch = sorted(Signal::Traces, batches);
    let stats = json!({
        "rows": batch.num_rows(),
        "arrow_bytes": segment::batch_bytes(&batch),
        "traces": traces,
        "rows_with_nested_values": nested,
        "distinct_service_name": distinct_str(&batch, col::SERVICE_NAME),
        "distinct_name": distinct_str(&batch, "name"),
        "distinct_trace_id": distinct_str(&batch, col::TRACE_ID),
    });
    Dataset {
        signal: Signal::Traces,
        batch,
        probes,
        stats,
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Kind {
    Counter,
    DeltaSum,
    UpDown,
    Gauge,
    Hist,
    ExpHist,
    Summary,
}

struct MetricDef {
    name: String,
    kind: Kind,
    unit: &'static str,
}

struct Series {
    metric: usize,
    res: usize,
    attrs: Vec<KeyValue>,
    jitter: u64,
    start: u64,
    v: f64,
    iv: i64,
    buckets: Vec<u64>,
    count: u64,
    sum: f64,
}

const BOUNDS: [f64; 14] = [
    5.0, 10.0, 25.0, 50.0, 75.0, 100.0, 250.0, 500.0, 750.0, 1000.0, 2500.0, 5000.0, 7500.0,
    10000.0,
];

pub fn metrics(rows: usize, w: &World, seed: u64) -> Dataset {
    let mut rng = Rng::new(seed ^ 0x30);
    let defs: Vec<MetricDef> = (0..60)
        .map(|k| {
            let n = NOUNS[k % 25];
            let (name, kind, unit) = match k {
                0..24 => (
                    format!(
                        "app.{n}.{}",
                        ["requests", "errors", "bytes", "retries"][k % 4]
                    ),
                    Kind::Counter,
                    "{request}",
                ),
                24..27 => (format!("billing.{n}.amount"), Kind::DeltaSum, "USD"),
                27..30 => (format!("queue.{n}.depth"), Kind::UpDown, "{message}"),
                30..50 => (format!("system.{n}.utilization"), Kind::Gauge, "1"),
                50..58 => (format!("http.server.{n}.duration"), Kind::Hist, "ms"),
                58 => ("rpc.server.duration".into(), Kind::ExpHist, "ms"),
                _ => ("legacy.gc.pause".into(), Kind::Summary, "ms"),
            };
            MetricDef { name, kind, unit }
        })
        .collect();
    let mut series = Vec::new();
    for (m, def) in defs.iter().enumerate() {
        let combos = [1, 2, 4, 8][(m * 5 + 3) % 4];
        let nres = [5, 20, 50, 100][(m * 7) % 4];
        for k in 0..nres {
            let res = (m * 37 + k * 11) % w.resources.len();
            for c in 0..combos {
                let mut attrs = vec![
                    kv(
                        "http.route",
                        s(w.routes[(c * 13 + m) % w.routes.len()].clone()),
                    ),
                    kv("http.request.method", s(HTTP_METHODS[c % 4])),
                    kv(
                        "http.response.status_class",
                        s(["2xx", "4xx", "5xx"][c % 3]),
                    ),
                ];
                if def.kind == Kind::Gauge {
                    attrs.push(kv("cpu", i(c as i64)));
                }
                let buckets = if def.kind == Kind::ExpHist {
                    20
                } else {
                    BOUNDS.len() + 1
                };
                series.push(Series {
                    metric: m,
                    res,
                    attrs,
                    jitter: rng.below(500) * 1_000_000,
                    start: BASE_NS - rng.below(86_400) * 1_000_000_000,
                    v: rng.below(1_000_000) as f64 / 10_000.0,
                    iv: rng.below(1_000_000) as i64,
                    buckets: vec![0; buckets],
                    count: 0,
                    sum: 0.0,
                });
            }
        }
    }
    let points = (rows / series.len()).clamp(1, (WINDOW_NS / STEP_NS) as usize - 1);
    let mut by_res: Vec<Vec<usize>> = vec![Vec::new(); w.resources.len()];
    for (k, se) in series.iter().enumerate() {
        by_res[se.res].push(k);
    }
    let mut batches = Vec::new();
    let mut exemplars = 0u64;
    let delta = AggregationTemporality::Delta as i32;
    let cumulative = AggregationTemporality::Cumulative as i32;
    for step in 0..points as u64 {
        for (r, idxs) in by_res.iter().enumerate() {
            if idxs.is_empty() {
                continue;
            }
            let mut per_metric: Vec<(usize, Vec<usize>)> = Vec::new();
            for &k in idxs {
                let m = series[k].metric;
                match per_metric.iter_mut().find(|(mm, _)| *mm == m) {
                    Some((_, v)) => v.push(k),
                    None => per_metric.push((m, vec![k])),
                }
            }
            let mut metrics = Vec::new();
            for (m, ks) in per_metric {
                let def = &defs[m];
                let (mut nums, mut hists, mut exps, mut sums) = (vec![], vec![], vec![], vec![]);
                for k in ks {
                    let se = &mut series[k];
                    let t = BASE_NS + step * STEP_NS + se.jitter;
                    match def.kind {
                        Kind::Counter | Kind::UpDown => {
                            se.iv = if def.kind == Kind::Counter {
                                se.iv + rng.below(1000) as i64
                            } else {
                                (se.iv + rng.below(201) as i64 - 100).max(0)
                            };
                            nums.push(NumberDataPoint {
                                attributes: se.attrs.clone(),
                                start_time_unix_nano: se.start,
                                time_unix_nano: t,
                                value: Some(number_data_point::Value::AsInt(se.iv)),
                                ..Default::default()
                            });
                        }
                        Kind::DeltaSum => nums.push(NumberDataPoint {
                            attributes: se.attrs.clone(),
                            start_time_unix_nano: t - STEP_NS,
                            time_unix_nano: t,
                            value: Some(number_data_point::Value::AsDouble(
                                rng.below(1_000_000) as f64 / 100.0,
                            )),
                            ..Default::default()
                        }),
                        Kind::Gauge => {
                            se.v = (se.v + (rng.below(2001) as f64 - 1000.0) * 0.0137)
                                .clamp(0.0, 100.0);
                            nums.push(NumberDataPoint {
                                attributes: se.attrs.clone(),
                                time_unix_nano: t,
                                value: Some(number_data_point::Value::AsDouble(se.v)),
                                ..Default::default()
                            });
                        }
                        Kind::Hist => {
                            let n = rng.below(200);
                            for _ in 0..n {
                                let bkt = skew(&mut rng, se.buckets.len());
                                se.buckets[bkt] += 1;
                            }
                            se.count += n;
                            se.sum += n as f64 * (rng.below(50_000) as f64 / 100.0);
                            let ex = if rng.below(100) < 5 {
                                exemplars += 1;
                                vec![Exemplar {
                                    filtered_attributes: vec![kv(
                                        "user.id",
                                        s(format!("u{}", rng.below(1_000_000))),
                                    )],
                                    time_unix_nano: t - rng.below(STEP_NS),
                                    span_id: rng.bytes::<8>().to_vec(),
                                    trace_id: rng.bytes::<16>().to_vec(),
                                    value: Some(exemplar::Value::AsDouble(
                                        rng.below(100_000) as f64 / 100.0,
                                    )),
                                }]
                            } else {
                                vec![]
                            };
                            hists.push(HistogramDataPoint {
                                attributes: se.attrs.clone(),
                                start_time_unix_nano: se.start,
                                time_unix_nano: t,
                                count: se.count,
                                sum: Some(se.sum),
                                bucket_counts: se.buckets.clone(),
                                explicit_bounds: BOUNDS.to_vec(),
                                exemplars: ex,
                                min: Some(0.1 + rng.below(100) as f64 / 100.0),
                                max: Some(1000.0 + rng.below(100_000) as f64 / 10.0),
                                ..Default::default()
                            });
                        }
                        Kind::ExpHist => {
                            for bkt in se.buckets.iter_mut() {
                                *bkt += rng.below(10);
                            }
                            se.count = se.buckets.iter().sum();
                            se.sum += rng.below(100_000) as f64 / 10.0;
                            exps.push(ExponentialHistogramDataPoint {
                                attributes: se.attrs.clone(),
                                start_time_unix_nano: se.start,
                                time_unix_nano: t,
                                count: se.count + 3,
                                sum: Some(se.sum),
                                scale: 3,
                                zero_count: 3,
                                positive: Some(Buckets {
                                    offset: 10,
                                    bucket_counts: se.buckets.clone(),
                                }),
                                ..Default::default()
                            });
                        }
                        Kind::Summary => {
                            se.count += rng.below(100);
                            se.sum += rng.below(10_000) as f64 / 10.0;
                            let q50 = rng.below(1000) as f64 / 100.0;
                            sums.push(SummaryDataPoint {
                                attributes: se.attrs.clone(),
                                start_time_unix_nano: se.start,
                                time_unix_nano: t,
                                count: se.count,
                                sum: se.sum,
                                quantile_values: vec![
                                    ValueAtQuantile {
                                        quantile: 0.5,
                                        value: q50,
                                    },
                                    ValueAtQuantile {
                                        quantile: 0.9,
                                        value: q50 * 3.0,
                                    },
                                    ValueAtQuantile {
                                        quantile: 0.99,
                                        value: q50 * 9.0,
                                    },
                                ],
                                ..Default::default()
                            });
                        }
                    }
                }
                let data = match def.kind {
                    Kind::Counter | Kind::DeltaSum | Kind::UpDown => Data::Sum(Sum {
                        data_points: nums,
                        aggregation_temporality: if def.kind == Kind::DeltaSum {
                            delta
                        } else {
                            cumulative
                        },
                        is_monotonic: def.kind != Kind::UpDown,
                    }),
                    Kind::Gauge => Data::Gauge(Gauge { data_points: nums }),
                    Kind::Hist => Data::Histogram(Histogram {
                        data_points: hists,
                        aggregation_temporality: cumulative,
                    }),
                    Kind::ExpHist => Data::ExponentialHistogram(ExponentialHistogram {
                        data_points: exps,
                        aggregation_temporality: cumulative,
                    }),
                    Kind::Summary => Data::Summary(Summary { data_points: sums }),
                };
                metrics.push(Metric {
                    name: def.name.clone(),
                    description: format!("Synthetic {} metric", def.name),
                    unit: def.unit.into(),
                    data: Some(data),
                    ..Default::default()
                });
            }
            let res = &w.resources[r];
            let req = ExportMetricsServiceRequest {
                resource_metrics: vec![ResourceMetrics {
                    resource: Some(res.resource.clone()),
                    scope_metrics: vec![ScopeMetrics {
                        scope: Some(w.scopes[res.svc % 6].clone()),
                        metrics,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
            };
            batches.push(convert_metrics(&req, 0).expect("convert metrics").batch);
        }
    }
    let batch = sorted(Signal::Metrics, batches);
    let metric = defs[30].name.clone();
    let names = batch
        .column_by_name(col::METRIC_NAME)
        .expect("metric_name")
        .as_string::<i32>();
    let ids = batch
        .column_by_name(col::SERIES_ID)
        .expect("series_id")
        .as_primitive::<UInt64Type>();
    let row = (0..batch.num_rows())
        .find(|&k| names.value(k) == metric)
        .expect("probe metric present");
    let distinct_series: HashSet<u64> = ids.values().iter().copied().collect();
    let stats = json!({
        "rows": batch.num_rows(),
        "arrow_bytes": segment::batch_bytes(&batch),
        "metrics": defs.len(),
        "metric_kinds": {"counter": 24, "delta_sum": 3, "up_down": 3, "gauge": 20,
                         "histogram": 8, "exp_histogram": 1, "summary": 1},
        "series": series.len(),
        "distinct_series_id": distinct_series.len(),
        "points_per_series": points,
        "step_seconds": STEP_NS / 1_000_000_000,
        "histogram_exemplars": exemplars,
    });
    let probes = Probes {
        service: w.services[0].clone(),
        route: w.routes[0].clone(),
        metric,
        series_id: ids.value(row),
        ..Default::default()
    };
    Dataset {
        signal: Signal::Metrics,
        batch,
        probes,
        stats,
    }
}

/// Dataset generator parameters, recorded with the results.
pub fn definition() -> Json {
    json!({
        "name": "format dataset v1",
        "source": "crates/vraxelith-bench/src/bin/format_bench/dataset.rs",
        "partition": {"start_ns": BASE_NS, "length_ns": WINDOW_NS},
        "services": 40, "resources": 400, "resource_attributes": 10, "scopes": 6,
        "routes": 250, "code_functions": 500, "log_body_templates": 300,
        "user_ids": 1_000_000, "selection": "cubic skew (u^3) over ordered value lists",
        "conversion": "production OTLP converters (vraxelith_model::convert), then segment::sort_batch",
    })
}
