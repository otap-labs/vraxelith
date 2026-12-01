//! Metric query semantics (PLAN step 10, R-08): fixtures ingested through
//! the engine and the reference queries of `docs/design/metrics-semantics.md`
//! run through the SQL API. The queries are read from that document, so it
//! cannot drift from what is tested.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::{Decimal128Type, Float64Type};
use arrow::util::display::array_value_to_string;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::metrics::v1::{
    AggregationTemporality, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint,
    ResourceMetrics, ScopeMetrics, Sum, metric::Data, number_data_point,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use vraxelith_model::synth::kv_str;
use vraxelith_query::{QueryConfig, QueryEngine};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest};

const T: u64 = 1_700_000_000_000_000_000;
const SEC: u64 = 1_000_000_000;
const DELTA: i32 = AggregationTemporality::Delta as i32;
const CUMULATIVE: i32 = AggregationTemporality::Cumulative as i32;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

/// The reference query `name` from the semantics document, with its
/// placeholders filled in (window bounds in seconds after `T`).
fn doc_query(name: &str, metric: &str, from_s: u64, to_s: u64) -> String {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/design/metrics-semantics.md"
    );
    let doc = std::fs::read_to_string(path).unwrap();
    let marker = format!("<!-- query: {name} -->\n```sql\n");
    let start = doc
        .find(&marker)
        .unwrap_or_else(|| panic!("no query {name}"))
        + marker.len();
    let len = doc[start..].find("```").unwrap();
    doc[start..start + len]
        .replace("$metric", metric)
        .replace("$from", &(T + from_s * SEC).to_string())
        .replace("$to", &(T + to_s * SEC).to_string())
}

/// A sum or gauge point: (start in seconds after `T`, `None` if unknown;
/// time in seconds after `T`; value, `None` for a no-recorded-value point).
type Pt = (Option<u64>, u64, Option<i64>);

fn number_points(attrs: &[KeyValue], points: &[Pt]) -> Vec<NumberDataPoint> {
    points
        .iter()
        .map(|&(start, t, v)| NumberDataPoint {
            attributes: attrs.to_vec(),
            start_time_unix_nano: start.map_or(0, |s| T + s * SEC),
            time_unix_nano: T + t * SEC,
            value: v.map(number_data_point::Value::AsInt),
            flags: u32::from(v.is_none()),
            ..Default::default()
        })
        .collect()
}

fn metric(name: &str, data: Data) -> Metric {
    Metric {
        name: name.into(),
        data: Some(data),
        ..Default::default()
    }
}

fn request(service: &str, metrics: Vec<Metric>) -> OtlpRequest {
    OtlpRequest::Metrics(ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: Some(Resource {
                attributes: vec![kv_str("service.name", service)],
                ..Default::default()
            }),
            scope_metrics: vec![ScopeMetrics {
                metrics,
                ..Default::default()
            }],
            ..Default::default()
        }],
    })
}

fn sum_request(service: &str, name: &str, temporality: i32, points: &[Pt]) -> OtlpRequest {
    sum_request_points(service, name, temporality, number_points(&[], points))
}

/// A sum whose points carry the given values (integer or double).
fn sum_request_values(
    service: &str,
    name: &str,
    temporality: i32,
    points: &[(Option<u64>, u64, number_data_point::Value)],
) -> OtlpRequest {
    let data_points = points
        .iter()
        .map(|&(start, t, v)| NumberDataPoint {
            start_time_unix_nano: start.map_or(0, |s| T + s * SEC),
            time_unix_nano: T + t * SEC,
            value: Some(v),
            ..Default::default()
        })
        .collect();
    sum_request_points(service, name, temporality, data_points)
}

fn sum_request_points(
    service: &str,
    name: &str,
    temporality: i32,
    data_points: Vec<NumberDataPoint>,
) -> OtlpRequest {
    let data = Data::Sum(Sum {
        data_points,
        aggregation_temporality: temporality,
        is_monotonic: true,
    });
    request(service, vec![metric(name, data)])
}

async fn open(dir: &std::path::Path) -> (Arc<Engine>, QueryEngine) {
    let mut cfg = EngineConfig::new(dir);
    cfg.partition_duration = Duration::from_secs(60);
    let (engine, _) = Engine::open(cfg).await.unwrap();
    let q = QueryEngine::new(engine.clone(), QueryConfig::default());
    (engine, q)
}

/// Every result row, its cells rendered as text and joined with `|`.
async fn rows(
    q: &QueryEngine,
    tenant: &str,
    name: &str,
    metric: &str,
    from_s: u64,
    to_s: u64,
) -> Vec<String> {
    let batches: Vec<RecordBatch> = q
        .sql(tenant, &doc_query(name, metric, from_s, to_s))
        .await
        .unwrap();
    let mut out = Vec::new();
    for b in &batches {
        for i in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| array_value_to_string(c, i).unwrap())
                .collect();
            out.push(cells.join("|"));
        }
    }
    out
}

/// A single-value result.
async fn scalar(
    q: &QueryEngine,
    tenant: &str,
    name: &str,
    metric: &str,
    from_s: u64,
    to_s: u64,
) -> f64 {
    let batches = q
        .sql(tenant, &doc_query(name, metric, from_s, to_s))
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let b = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    b.column(0).as_primitive::<Float64Type>().value(0)
}

/// The `sum-increase` result: (`increase_int`, `increase_double`).
async fn increase(
    q: &QueryEngine,
    tenant: &str,
    metric: &str,
    from_s: u64,
    to_s: u64,
) -> (i128, f64) {
    let batches = q
        .sql(tenant, &doc_query("sum-increase", metric, from_s, to_s))
        .await
        .unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 1);
    let b = batches.iter().find(|b| b.num_rows() == 1).unwrap();
    (
        b.column(0).as_primitive::<Decimal128Type>().value(0),
        b.column(1).as_primitive::<Float64Type>().value(0),
    )
}

/// The last column of each `sum-overlaps` row: what kind of overlap.
async fn overlap_kinds(q: &QueryEngine, tenant: &str, metric: &str) -> Vec<String> {
    rows(q, tenant, "sum-overlaps", metric, 0, 0)
        .await
        .into_iter()
        .map(|r| r.rsplit('|').next().unwrap().to_string())
        .collect()
}

const M: &str = "requests_total";

/// Cumulative counter from `api`: 10, 25, 40, then a restart at 35 (new
/// start time) and 5, 12.
const CUMULATIVE_WITH_RESET: [Pt; 5] = [
    (Some(0), 10, Some(10)),
    (Some(0), 20, Some(25)),
    (Some(0), 30, Some(40)),
    (Some(35), 40, Some(5)),
    (Some(35), 50, Some(12)),
];

/// Delta series from `worker`: 3, 4, 5 over consecutive intervals.
const DELTA_SERIES: [Pt; 3] = [
    (Some(0), 10, Some(3)),
    (Some(10), 20, Some(4)),
    (Some(20), 30, Some(5)),
];

fn without_time(points: &[Pt], t: u64) -> Vec<Pt> {
    points.iter().copied().filter(|p| p.1 != t).collect()
}

#[test]
fn cumulative_reset_and_delta_increase() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        // The run before the reset is flushed to a segment; the rest stays in
        // the memtable, so the queries read both.
        let (before, after) = CUMULATIVE_WITH_RESET.split_at(3);
        engine
            .ingest("c", sum_request("api", M, CUMULATIVE, before))
            .await
            .unwrap();
        engine.flush(true).await.unwrap();
        engine
            .ingest("c", sum_request("api", M, CUMULATIVE, after))
            .await
            .unwrap();
        assert_eq!(increase(&q, "c", M, 0, 60).await, (52, 0.0));
        assert_eq!(increase(&q, "c", M, 20, 40).await, (20, 0.0));
        // A restart that begins after the old run's last point is a reset,
        // not an overlap.
        assert!(overlap_kinds(&q, "c", M).await.is_empty());

        engine
            .ingest("d", sum_request("worker", M, DELTA, &DELTA_SERIES))
            .await
            .unwrap();
        assert_eq!(increase(&q, "d", M, 0, 60).await, (12, 0.0));
        assert_eq!(increase(&q, "d", M, 20, 40).await, (5, 0.0));

        // No start times: the first point has no baseline, and a decrease is
        // a reset.
        let legacy = [
            (None, 10, Some(100)),
            (None, 20, Some(130)),
            (None, 30, Some(20)),
            (None, 40, Some(50)),
        ];
        engine
            .ingest("l", sum_request("legacy", M, CUMULATIVE, &legacy))
            .await
            .unwrap();
        assert_eq!(increase(&q, "l", M, 0, 60).await, (80, 0.0));

        // The same reset fixture with double values.
        use number_data_point::Value::{AsDouble, AsInt};
        let doubles: Vec<_> = CUMULATIVE_WITH_RESET
            .iter()
            .map(|&(start, t, v)| (start, t, AsDouble(v.unwrap() as f64 + 0.5)))
            .collect();
        engine
            .ingest("f", sum_request_values("api", M, CUMULATIVE, &doubles))
            .await
            .unwrap();
        // 10.5 + 15 + 15 + 5.5 (new run) + 7
        assert_eq!(increase(&q, "f", M, 0, 60).await, (0, 53.0));
        assert_eq!(increase(&q, "f", M, 20, 40).await, (0, 20.5));

        // A series switching from integer to double values is compared as
        // doubles.
        let mixed = [(Some(0), 10, AsInt(10)), (Some(0), 20, AsDouble(25.5))];
        engine
            .ingest("x", sum_request_values("api", M, CUMULATIVE, &mixed))
            .await
            .unwrap();
        assert_eq!(increase(&q, "x", M, 0, 60).await, (10, 15.5));
    });
}

#[test]
fn mixed_temporalities_are_aggregated_per_series() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        engine
            .ingest(
                "t",
                sum_request("api", M, CUMULATIVE, &CUMULATIVE_WITH_RESET),
            )
            .await
            .unwrap();
        engine.flush(true).await.unwrap();
        engine
            .ingest("t", sum_request("worker", M, DELTA, &DELTA_SERIES))
            .await
            .unwrap();

        assert_eq!(
            rows(&q, "t", "temporalities", M, 0, 0).await,
            ["1|1", "2|1"]
        );
        assert_eq!(increase(&q, "t", M, 0, 60).await, (64, 0.0));
        assert_eq!(increase(&q, "t", M, 20, 40).await, (25, 0.0));
        // The plausible wrong answer: cumulative running totals are added up.
        assert_eq!(scalar(&q, "t", "naive-sum", M, 0, 60).await, 104.0);
    });
}

#[test]
fn gaps_move_cumulative_increase_and_lose_delta_increase() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        let c = without_time(&CUMULATIVE_WITH_RESET, 20);
        engine
            .ingest("c", sum_request("api", M, CUMULATIVE, &c))
            .await
            .unwrap();
        assert_eq!(increase(&q, "c", M, 0, 60).await, (52, 0.0));
        assert_eq!(increase(&q, "c", M, 20, 40).await, (35, 0.0));

        let d = without_time(&DELTA_SERIES, 20);
        engine
            .ingest("d", sum_request("worker", M, DELTA, &d))
            .await
            .unwrap();
        assert_eq!(increase(&q, "d", M, 0, 60).await, (8, 0.0));
        let gaps = rows(&q, "d", "delta-gaps", M, 0, 0).await;
        assert_eq!(gaps.len(), 1);
        assert!(
            gaps[0].ends_with("|2023-11-14T22:13:30Z|2023-11-14T22:13:40Z"),
            "{gaps:?}"
        );
    });
}

#[test]
fn retried_requests_count_once_and_conflicts_are_reported() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        for _ in 0..2 {
            engine
                .ingest(
                    "t",
                    sum_request("api", M, CUMULATIVE, &CUMULATIVE_WITH_RESET),
                )
                .await
                .unwrap();
            engine
                .ingest("t", sum_request("worker", M, DELTA, &DELTA_SERIES))
                .await
                .unwrap();
            engine.flush(true).await.unwrap();
        }
        assert_eq!(increase(&q, "t", M, 0, 60).await, (64, 0.0));
        assert_eq!(scalar(&q, "t", "naive-sum", M, 0, 60).await, 208.0);
        assert!(overlap_kinds(&q, "t", M).await.is_empty());

        // Another value for the delta point (10, 20].
        let conflict = [(Some(10), 20, Some(99))];
        engine
            .ingest("t", sum_request("worker", M, DELTA, &conflict))
            .await
            .unwrap();
        assert!(
            overlap_kinds(&q, "t", M)
                .await
                .contains(&"conflicting values".to_string()),
            "{:?}",
            overlap_kinds(&q, "t", M).await
        );
    });
}

#[test]
fn arrival_order_does_not_change_answers() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        for (i, p) in CUMULATIVE_WITH_RESET.iter().rev().enumerate() {
            engine
                .ingest("c", sum_request("api", M, CUMULATIVE, &[*p]))
                .await
                .unwrap();
            if i == 1 {
                engine.flush(true).await.unwrap();
            }
        }
        assert_eq!(increase(&q, "c", M, 0, 60).await, (52, 0.0));
        assert_eq!(increase(&q, "c", M, 20, 40).await, (20, 0.0));
    });
}

#[test]
fn overlapping_writers_are_counted_per_run_and_reported() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        let a = [
            (Some(0), 10, Some(10)),
            (Some(0), 30, Some(20)),
            (Some(0), 50, Some(30)),
        ];
        let b = [(Some(5), 20, Some(4)), (Some(5), 40, Some(8))];
        engine
            .ingest("c", sum_request("api", M, CUMULATIVE, &a))
            .await
            .unwrap();
        engine
            .ingest("c", sum_request("api", M, CUMULATIVE, &b))
            .await
            .unwrap();
        assert_eq!(increase(&q, "c", M, 0, 60).await, (38, 0.0));
        assert_eq!(
            overlap_kinds(&q, "c", M).await,
            ["cumulative run starts before an earlier run ended"]
        );

        // Same start time: the writers interleave in one run. The answer is
        // wrong (each switch looks like growth or a reset), but the decrease
        // is reported.
        let a = [(Some(0), 10, Some(10)), (Some(0), 30, Some(20))];
        let b = [(Some(0), 20, Some(4))];
        engine
            .ingest("s", sum_request("api", M, CUMULATIVE, &a))
            .await
            .unwrap();
        engine
            .ingest("s", sum_request("api", M, CUMULATIVE, &b))
            .await
            .unwrap();
        assert_eq!(
            overlap_kinds(&q, "s", M).await,
            ["cumulative value decreases within its run"]
        );

        let a = [(Some(0), 10, Some(3)), (Some(10), 20, Some(4))];
        let b = [(Some(5), 15, Some(2))];
        engine
            .ingest("d", sum_request("worker", M, DELTA, &a))
            .await
            .unwrap();
        engine
            .ingest("d", sum_request("worker", M, DELTA, &b))
            .await
            .unwrap();
        assert_eq!(increase(&q, "d", M, 0, 60).await, (9, 0.0));
        assert_eq!(
            overlap_kinds(&q, "d", M).await,
            ["delta interval overlaps the previous point"; 2]
        );
    });
}

#[test]
fn latest_gauge_value_respects_lookback_and_markers() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        let series: [(&str, &[Pt]); 5] = [
            ("a", &[(None, 100, Some(9)), (None, 540, Some(7))]),
            ("b", &[(None, 200, Some(100))]),
            ("c", &[(None, 480, Some(50)), (None, 570, None)]),
            ("d", &[(None, 590, Some(4)), (None, 600, Some(6))]),
            ("e", &[(None, 590, Some(3)), (None, 590, None)]),
        ];
        let data_points = series
            .iter()
            .flat_map(|(queue, pts)| number_points(&[kv_str("queue", *queue)], pts))
            .collect();
        let gauge = metric("queue_depth", Data::Gauge(Gauge { data_points }));
        engine
            .ingest("t", request("broker", vec![gauge]))
            .await
            .unwrap();
        assert_eq!(
            scalar(&q, "t", "gauge-latest", "queue_depth", 300, 600).await,
            13.0
        );
    });
}

/// A histogram point: (route, temporality, start, time, bounds, buckets,
/// sum).
type HistPt = (
    &'static str,
    i32,
    Option<u64>,
    u64,
    &'static [f64],
    [u64; 3],
    f64,
);

const B10: &[f64] = &[10.0, 100.0];
const B5: &[f64] = &[5.0, 50.0];
const B20: &[f64] = &[20.0, 200.0];

async fn ingest_histograms(engine: &Engine, tenant: &str, name: &str, fixture: &[HistPt]) {
    for &(route, temporality, start, t, bounds, buckets, sum) in fixture {
        let p = HistogramDataPoint {
            attributes: vec![kv_str("route", route)],
            start_time_unix_nano: start.map_or(0, |s| T + s * SEC),
            time_unix_nano: T + t * SEC,
            count: buckets.iter().sum(),
            sum: Some(sum),
            bucket_counts: buckets.to_vec(),
            explicit_bounds: bounds.to_vec(),
            ..Default::default()
        };
        let h = Data::Histogram(Histogram {
            data_points: vec![p],
            aggregation_temporality: temporality,
        });
        engine
            .ingest(tenant, request("api", vec![metric(name, h)]))
            .await
            .unwrap();
    }
}

#[test]
fn histograms_merge_per_bucket_layout() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        let fixture: [HistPt; 9] = [
            ("/a", DELTA, Some(0), 10, B10, [1, 2, 0], 60.0),
            ("/a", DELTA, Some(10), 20, B10, [0, 1, 1], 170.0),
            ("/b", DELTA, Some(0), 10, B10, [2, 0, 0], 8.0),
            ("/c", CUMULATIVE, Some(0), 10, B10, [1, 0, 0], 5.0),
            ("/c", CUMULATIVE, Some(0), 20, B10, [1, 1, 0], 55.0),
            ("/c", CUMULATIVE, Some(25), 30, B10, [0, 1, 0], 40.0),
            ("/d", DELTA, Some(0), 10, B5, [0, 3, 1], 300.0),
            ("/e", CUMULATIVE, None, 10, B10, [2, 0, 0], 10.0),
            ("/e", CUMULATIVE, None, 20, B10, [1, 0, 0], 3.0),
        ];
        ingest_histograms(&engine, "t", "latency_ms", &fixture).await;
        assert_eq!(
            rows(&q, "t", "histogram-buckets", "latency_ms", 0, 60).await,
            [
                "10,100|1|5",
                "10,100|2|5",
                "10,100|3|1",
                "5,50|1|0",
                "5,50|2|3",
                "5,50|3|1"
            ]
        );
        assert_eq!(
            rows(&q, "t", "histogram-sum", "latency_ms", 0, 60).await,
            ["10,100|336.0", "5,50|300.0"]
        );
    });
}

/// A cumulative histogram that changes its bucket bounds without a new start
/// time. The first point with the new bounds has no comparable baseline, so
/// its interval is unknown; the next point is compared with it.
#[test]
fn histogram_bounds_change_within_a_run_is_not_compared() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        let fixture: [HistPt; 3] = [
            ("/f", CUMULATIVE, Some(0), 10, B10, [1, 0, 0], 5.0),
            ("/f", CUMULATIVE, Some(0), 20, B20, [2, 1, 0], 60.0),
            ("/f", CUMULATIVE, Some(0), 30, B20, [3, 2, 1], 400.0),
        ];
        ingest_histograms(&engine, "t", "latency_ms", &fixture).await;
        assert_eq!(
            rows(&q, "t", "histogram-buckets", "latency_ms", 0, 60).await,
            [
                "10,100|1|1",
                "10,100|2|0",
                "10,100|3|0",
                "20,200|1|1",
                "20,200|2|1",
                "20,200|3|1"
            ]
        );
        assert_eq!(
            rows(&q, "t", "histogram-sum", "latency_ms", 0, 60).await,
            ["10,100|5.0", "20,200|340.0"]
        );
        // A window holding only the bounds change: nothing can be attributed
        // to buckets, although 2 observations happened in it.
        assert_eq!(
            rows(&q, "t", "histogram-buckets", "latency_ms", 10, 20).await,
            ["20,200|1|0", "20,200|2|0", "20,200|3|0"]
        );
        assert_eq!(
            rows(&q, "t", "histogram-sum", "latency_ms", 10, 20).await,
            ["20,200|0.0"]
        );
    });
}

/// Integer counters above 2^53 must not be rounded to doubles before they
/// are deduplicated, compared or subtracted.
#[test]
fn integer_counters_keep_full_precision() {
    const BIG: i64 = 9_007_199_254_740_992; // 2^53
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        let points = [(Some(0), 10, Some(BIG)), (Some(0), 20, Some(BIG + 1))];
        engine
            .ingest("p", sum_request("api", M, CUMULATIVE, &points))
            .await
            .unwrap();
        assert_eq!(increase(&q, "p", M, 10, 60).await, (1, 0.0));

        let same_time = [(Some(0), 10, Some(BIG)), (Some(0), 10, Some(BIG + 1))];
        engine
            .ingest("c", sum_request("api", M, CUMULATIVE, &same_time))
            .await
            .unwrap();
        assert_eq!(overlap_kinds(&q, "c", M).await, ["conflicting values"]);

        // The total of valid integer points can exceed 64 bits: two delta
        // points of 2^62 add up to 2^63.
        let big = [(Some(0), 10, Some(1 << 62)), (Some(10), 20, Some(1 << 62))];
        engine
            .ingest("b", sum_request("worker", M, DELTA, &big))
            .await
            .unwrap();
        assert_eq!(
            rows(&q, "b", "sum-increase", M, 0, 60).await,
            ["9223372036854775808|0.0"]
        );

        // A decrease by 1 within a run is a reset (the point counts in full)
        // and is reported; as doubles the two values would be equal.
        let decrease = [(Some(0), 10, Some(BIG + 1)), (Some(0), 20, Some(BIG))];
        engine
            .ingest("r", sum_request("api", M, CUMULATIVE, &decrease))
            .await
            .unwrap();
        assert_eq!(increase(&q, "r", M, 10, 60).await, (BIG as i128, 0.0));
        assert_eq!(
            overlap_kinds(&q, "r", M).await,
            ["cumulative value decreases within its run"]
        );
    });
}

/// One histogram point with any number of buckets; `count` is the sum of
/// `buckets`, which must fit in 64 bits (a valid OTLP point).
fn wide_histogram_request(
    name: &str,
    temporality: i32,
    start: u64,
    t: u64,
    bounds: &[f64],
    buckets: &[u64],
) -> OtlpRequest {
    let count = buckets
        .iter()
        .try_fold(0u64, |a, b| a.checked_add(*b))
        .expect("count fits in 64 bits");
    let dp = HistogramDataPoint {
        attributes: vec![kv_str("route", "/big")],
        start_time_unix_nano: T + start * SEC,
        time_unix_nano: T + t * SEC,
        count,
        sum: Some(0.5),
        bucket_counts: buckets.to_vec(),
        explicit_bounds: bounds.to_vec(),
        ..Default::default()
    };
    let h = Data::Histogram(Histogram {
        data_points: vec![dp],
        aggregation_temporality: temporality,
    });
    request("api", vec![metric(name, h)])
}

/// The three bucket-count precision fixtures of `histogram-buckets`: for
/// each metric, its points as (temporality, start, time, buckets), all with
/// the bounds `[1]`.
const P63: u64 = 1 << 63;
type WidePt = (i32, u64, u64, [u64; 2]);
const WIDE: [(&str, &[WidePt]); 3] = [
    // A delta bucket count above i64::MAX.
    ("h_delta", &[(DELTA, 0, 10, [P63, 0])]),
    // Two cumulative readings above i64::MAX, 1 apart.
    (
        "h_cum",
        &[
            (CUMULATIVE, 0, 10, [P63, 0]),
            (CUMULATIVE, 0, 20, [P63 + 1, 0]),
        ],
    ),
    // Two delta points whose total exceeds u64::MAX.
    (
        "h_total",
        &[
            (DELTA, 0, 10, [u64::MAX, 0]),
            (DELTA, 10, 20, [u64::MAX, 0]),
        ],
    ),
];

/// The expected `histogram-buckets` rows of the `WIDE` fixtures:
/// (metric, window start, window end, rows).
const WIDE_EXPECTED: [(&str, u64, u64, [&str; 2]); 4] = [
    ("h_delta", 0, 60, ["1|1|9223372036854775808", "1|2|0"]),
    ("h_cum", 10, 60, ["1|1|1", "1|2|0"]),
    ("h_cum", 0, 60, ["1|1|9223372036854775809", "1|2|0"]),
    ("h_total", 0, 60, ["1|1|36893488147419103230", "1|2|0"]),
];

/// Bucket counts are unsigned 64-bit: the reference query keeps them exact
/// above i64::MAX, in differences and in totals beyond 64 bits. Read from
/// flushed segments.
#[test]
fn histogram_bucket_counts_keep_full_precision() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        for (name, pts) in WIDE {
            for &(temporality, start, t, buckets) in pts {
                engine
                    .ingest(
                        "h",
                        wide_histogram_request(name, temporality, start, t, &[1.0], &buckets),
                    )
                    .await
                    .unwrap();
            }
        }
        engine.flush(true).await.unwrap();
        for (name, from, to, want) in WIDE_EXPECTED {
            assert_eq!(
                rows(&q, "h", "histogram-buckets", name, from, to).await,
                want,
                "{name} ({from}, {to}]"
            );
        }
    });
}

/// One histogram point as a request (the fixture rows of
/// `ingest_histograms`).
fn histogram_request(name: &str, p: &HistPt) -> OtlpRequest {
    let &(route, temporality, start, t, bounds, buckets, sum) = p;
    let dp = HistogramDataPoint {
        attributes: vec![kv_str("route", route)],
        start_time_unix_nano: start.map_or(0, |s| T + s * SEC),
        time_unix_nano: T + t * SEC,
        count: buckets.iter().sum(),
        sum: Some(sum),
        bucket_counts: buckets.to_vec(),
        explicit_bounds: bounds.to_vec(),
        ..Default::default()
    };
    let h = Data::Histogram(Histogram {
        data_points: vec![dp],
        aggregation_temporality: temporality,
    });
    request("api", vec![metric(name, h)])
}

/// The answers above hold through compacted segments. Every fixture is
/// stored in one tenant under its own metric name, its points spread over
/// four flushed segments of one partition: retried copies, conflicting
/// values with the same sort key `(metric_name, series_id, timestamp)` (a
/// delta value, a 2^53 counter, a gauge value and its marker), the reset
/// and the overlapping writers each sit in different inputs. Compaction
/// merges the four into one segment; the reference queries then read only
/// that segment.
#[test]
fn documented_answers_hold_after_compaction() {
    use number_data_point::Value::{AsDouble, AsInt};
    const BIG: i64 = 9_007_199_254_740_992;
    const K: &str = "k";
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, _) = Engine::open(EngineConfig::new(d.path())).await.unwrap();
        let q = QueryEngine::new(engine.clone(), QueryConfig::default());
        let mut segs: [Vec<OtlpRequest>; 4] = Default::default();
        let (before, after) = CUMULATIVE_WITH_RESET.split_at(3);
        segs[0].push(sum_request("api", "c_reset", CUMULATIVE, before));
        segs[2].push(sum_request("api", "c_reset", CUMULATIVE, after));
        for (i, p) in DELTA_SERIES.iter().enumerate() {
            segs[i].push(sum_request("worker", "d_delta", DELTA, &[*p]));
        }
        let legacy = [
            (None, 10, Some(100)),
            (None, 20, Some(130)),
            (None, 30, Some(20)),
            (None, 40, Some(50)),
        ];
        for (i, p) in legacy.iter().enumerate() {
            segs[3 - i].push(sum_request("legacy", "l_legacy", CUMULATIVE, &[*p]));
        }
        for (i, &(start, t, v)) in CUMULATIVE_WITH_RESET.iter().enumerate() {
            let p = [(start, t, AsDouble(v.unwrap() as f64 + 0.5))];
            segs[i % 4].push(sum_request_values("api", "f_double", CUMULATIVE, &p));
        }
        segs[1].push(sum_request_values(
            "api",
            "x_mixed",
            CUMULATIVE,
            &[(Some(0), 10, AsInt(10))],
        ));
        segs[3].push(sum_request_values(
            "api",
            "x_mixed",
            CUMULATIVE,
            &[(Some(0), 20, AsDouble(25.5))],
        ));
        segs[0].push(sum_request(
            "api",
            "t_mixed",
            CUMULATIVE,
            &CUMULATIVE_WITH_RESET,
        ));
        segs[3].push(sum_request("worker", "t_mixed", DELTA, &DELTA_SERIES));
        segs[1].push(sum_request(
            "api",
            "g_cum",
            CUMULATIVE,
            &without_time(&CUMULATIVE_WITH_RESET, 20),
        ));
        segs[2].push(sum_request(
            "worker",
            "g_delta",
            DELTA,
            &without_time(&DELTA_SERIES, 20),
        ));
        for seg in [0, 2] {
            segs[seg].push(sum_request(
                "api",
                "r_retry",
                CUMULATIVE,
                &CUMULATIVE_WITH_RESET,
            ));
            segs[seg + 1].push(sum_request("worker", "r_retry", DELTA, &DELTA_SERIES));
            segs[seg].push(sum_request("worker", "r_conflict", DELTA, &DELTA_SERIES));
        }
        segs[1].push(sum_request(
            "worker",
            "r_conflict",
            DELTA,
            &[(Some(10), 20, Some(99))],
        ));
        for (i, p) in CUMULATIVE_WITH_RESET.iter().rev().enumerate() {
            segs[i % 4].push(sum_request("api", "o_order", CUMULATIVE, &[*p]));
        }
        let a = [
            (Some(0), 10, Some(10)),
            (Some(0), 30, Some(20)),
            (Some(0), 50, Some(30)),
        ];
        segs[0].push(sum_request("api", "w_cum", CUMULATIVE, &a));
        segs[3].push(sum_request(
            "api",
            "w_cum",
            CUMULATIVE,
            &[(Some(5), 20, Some(4)), (Some(5), 40, Some(8))],
        ));
        segs[1].push(sum_request(
            "api",
            "w_same",
            CUMULATIVE,
            &[(Some(0), 10, Some(10)), (Some(0), 30, Some(20))],
        ));
        segs[2].push(sum_request(
            "api",
            "w_same",
            CUMULATIVE,
            &[(Some(0), 20, Some(4))],
        ));
        segs[2].push(sum_request(
            "worker",
            "w_delta",
            DELTA,
            &[(Some(0), 10, Some(3)), (Some(10), 20, Some(4))],
        ));
        segs[1].push(sum_request(
            "worker",
            "w_delta",
            DELTA,
            &[(Some(5), 15, Some(2))],
        ));
        let gauges: [(&str, &[Pt], usize); 6] = [
            ("a", &[(None, 100, Some(9)), (None, 540, Some(7))], 0),
            ("b", &[(None, 200, Some(100))], 1),
            ("c", &[(None, 480, Some(50)), (None, 570, None)], 2),
            ("d", &[(None, 590, Some(4)), (None, 600, Some(6))], 3),
            ("e", &[(None, 590, Some(3))], 0),
            ("e", &[(None, 590, None)], 3),
        ];
        for (queue, pts, seg) in gauges {
            let data_points = number_points(&[kv_str("queue", queue)], pts);
            let g = metric("queue_depth", Data::Gauge(Gauge { data_points }));
            segs[seg].push(request("broker", vec![g]));
        }
        let hist: [HistPt; 9] = [
            ("/a", DELTA, Some(0), 10, B10, [1, 2, 0], 60.0),
            ("/a", DELTA, Some(10), 20, B10, [0, 1, 1], 170.0),
            ("/b", DELTA, Some(0), 10, B10, [2, 0, 0], 8.0),
            ("/c", CUMULATIVE, Some(0), 10, B10, [1, 0, 0], 5.0),
            ("/c", CUMULATIVE, Some(0), 20, B10, [1, 1, 0], 55.0),
            ("/c", CUMULATIVE, Some(25), 30, B10, [0, 1, 0], 40.0),
            ("/d", DELTA, Some(0), 10, B5, [0, 3, 1], 300.0),
            ("/e", CUMULATIVE, None, 10, B10, [2, 0, 0], 10.0),
            ("/e", CUMULATIVE, None, 20, B10, [1, 0, 0], 3.0),
        ];
        for (i, p) in hist.iter().enumerate() {
            segs[(i * 3) % 4].push(histogram_request("latency_ms", p));
        }
        let bounds: [HistPt; 3] = [
            ("/f", CUMULATIVE, Some(0), 10, B10, [1, 0, 0], 5.0),
            ("/f", CUMULATIVE, Some(0), 20, B20, [2, 1, 0], 60.0),
            ("/f", CUMULATIVE, Some(0), 30, B20, [3, 2, 1], 400.0),
        ];
        for (i, p) in bounds.iter().enumerate() {
            segs[3 - i].push(histogram_request("latency_b", p));
        }
        segs[0].push(sum_request(
            "api",
            "p_prec",
            CUMULATIVE,
            &[(Some(0), 10, Some(BIG))],
        ));
        segs[2].push(sum_request(
            "api",
            "p_prec",
            CUMULATIVE,
            &[(Some(0), 20, Some(BIG + 1))],
        ));
        segs[1].push(sum_request(
            "api",
            "p_conflict",
            CUMULATIVE,
            &[(Some(0), 10, Some(BIG))],
        ));
        segs[3].push(sum_request(
            "api",
            "p_conflict",
            CUMULATIVE,
            &[(Some(0), 10, Some(BIG + 1))],
        ));
        segs[0].push(sum_request(
            "worker",
            "p_big",
            DELTA,
            &[(Some(0), 10, Some(1 << 62))],
        ));
        segs[3].push(sum_request(
            "worker",
            "p_big",
            DELTA,
            &[(Some(10), 20, Some(1 << 62))],
        ));
        segs[2].push(sum_request(
            "api",
            "p_dec",
            CUMULATIVE,
            &[(Some(0), 10, Some(BIG + 1))],
        ));
        segs[1].push(sum_request(
            "api",
            "p_dec",
            CUMULATIVE,
            &[(Some(0), 20, Some(BIG))],
        ));
        let mut seg = 0;
        for (name, pts) in WIDE {
            for &(temporality, start, t, buckets) in pts {
                segs[seg % 4].push(wide_histogram_request(
                    name,
                    temporality,
                    start,
                    t,
                    &[1.0],
                    &buckets,
                ));
                seg += 3;
            }
        }
        let mut rows_in = 0;
        for reqs in segs {
            for r in reqs {
                rows_in += engine.ingest(K, r).await.unwrap().accepted;
            }
            engine.flush(true).await.unwrap();
        }
        let key = vraxelith_storage::StreamKey::new(K, vraxelith_model::Signal::Metrics);
        assert_eq!(engine.snapshot(&key).segments.len(), 4);
        assert_eq!(engine.compact().await.unwrap(), 1);
        let snap = engine.snapshot(&key);
        assert_eq!(snap.segments.len(), 1, "one compacted segment");
        assert_eq!(snap.segments[0].meta.level, 1);
        assert_eq!(snap.segments[0].meta.rows, rows_in);
        assert!(
            snap.mem.is_empty(),
            "queries read the compacted segment only"
        );

        assert_eq!(increase(&q, K, "c_reset", 0, 60).await, (52, 0.0));
        assert_eq!(increase(&q, K, "c_reset", 20, 40).await, (20, 0.0));
        assert!(overlap_kinds(&q, K, "c_reset").await.is_empty());
        assert_eq!(increase(&q, K, "d_delta", 0, 60).await, (12, 0.0));
        assert_eq!(increase(&q, K, "d_delta", 20, 40).await, (5, 0.0));
        assert_eq!(increase(&q, K, "l_legacy", 0, 60).await, (80, 0.0));
        assert_eq!(increase(&q, K, "f_double", 0, 60).await, (0, 53.0));
        assert_eq!(increase(&q, K, "f_double", 20, 40).await, (0, 20.5));
        assert_eq!(increase(&q, K, "x_mixed", 0, 60).await, (10, 15.5));
        assert_eq!(
            rows(&q, K, "temporalities", "t_mixed", 0, 0).await,
            ["1|1", "2|1"]
        );
        assert_eq!(increase(&q, K, "t_mixed", 0, 60).await, (64, 0.0));
        assert_eq!(increase(&q, K, "t_mixed", 20, 40).await, (25, 0.0));
        assert_eq!(scalar(&q, K, "naive-sum", "t_mixed", 0, 60).await, 104.0);
        assert_eq!(increase(&q, K, "g_cum", 0, 60).await, (52, 0.0));
        assert_eq!(increase(&q, K, "g_cum", 20, 40).await, (35, 0.0));
        assert_eq!(increase(&q, K, "g_delta", 0, 60).await, (8, 0.0));
        let gaps = rows(&q, K, "delta-gaps", "g_delta", 0, 0).await;
        assert_eq!(gaps.len(), 1);
        assert!(
            gaps[0].ends_with("|2023-11-14T22:13:30Z|2023-11-14T22:13:40Z"),
            "{gaps:?}"
        );
        assert_eq!(increase(&q, K, "r_retry", 0, 60).await, (64, 0.0));
        assert_eq!(scalar(&q, K, "naive-sum", "r_retry", 0, 60).await, 208.0);
        assert!(overlap_kinds(&q, K, "r_retry").await.is_empty());
        let kinds = overlap_kinds(&q, K, "r_conflict").await;
        assert!(
            kinds.contains(&"conflicting values".to_string()),
            "{kinds:?}"
        );
        assert_eq!(increase(&q, K, "o_order", 0, 60).await, (52, 0.0));
        assert_eq!(increase(&q, K, "o_order", 20, 40).await, (20, 0.0));
        assert_eq!(increase(&q, K, "w_cum", 0, 60).await, (38, 0.0));
        assert_eq!(
            overlap_kinds(&q, K, "w_cum").await,
            ["cumulative run starts before an earlier run ended"]
        );
        assert_eq!(
            overlap_kinds(&q, K, "w_same").await,
            ["cumulative value decreases within its run"]
        );
        assert_eq!(increase(&q, K, "w_delta", 0, 60).await, (9, 0.0));
        assert_eq!(
            overlap_kinds(&q, K, "w_delta").await,
            ["delta interval overlaps the previous point"; 2]
        );
        assert_eq!(
            scalar(&q, K, "gauge-latest", "queue_depth", 300, 600).await,
            13.0
        );
        assert_eq!(
            rows(&q, K, "histogram-buckets", "latency_ms", 0, 60).await,
            [
                "10,100|1|5",
                "10,100|2|5",
                "10,100|3|1",
                "5,50|1|0",
                "5,50|2|3",
                "5,50|3|1"
            ]
        );
        assert_eq!(
            rows(&q, K, "histogram-sum", "latency_ms", 0, 60).await,
            ["10,100|336.0", "5,50|300.0"]
        );
        assert_eq!(
            rows(&q, K, "histogram-buckets", "latency_b", 0, 60).await,
            [
                "10,100|1|1",
                "10,100|2|0",
                "10,100|3|0",
                "20,200|1|1",
                "20,200|2|1",
                "20,200|3|1"
            ]
        );
        assert_eq!(
            rows(&q, K, "histogram-sum", "latency_b", 0, 60).await,
            ["10,100|5.0", "20,200|340.0"]
        );
        assert_eq!(
            rows(&q, K, "histogram-buckets", "latency_b", 10, 20).await,
            ["20,200|1|0", "20,200|2|0", "20,200|3|0"]
        );
        assert_eq!(
            rows(&q, K, "histogram-sum", "latency_b", 10, 20).await,
            ["20,200|0.0"]
        );
        assert_eq!(increase(&q, K, "p_prec", 10, 60).await, (1, 0.0));
        assert_eq!(
            overlap_kinds(&q, K, "p_conflict").await,
            ["conflicting values"]
        );
        assert_eq!(
            rows(&q, K, "sum-increase", "p_big", 0, 60).await,
            ["9223372036854775808|0.0"]
        );
        for (name, from, to, want) in WIDE_EXPECTED {
            assert_eq!(
                rows(&q, K, "histogram-buckets", name, from, to).await,
                want,
                "{name} ({from}, {to}]"
            );
        }
        assert_eq!(increase(&q, K, "p_dec", 10, 60).await, (BIG as i128, 0.0));
        assert_eq!(
            overlap_kinds(&q, K, "p_dec").await,
            ["cumulative value decreases within its run"]
        );
    });
}
