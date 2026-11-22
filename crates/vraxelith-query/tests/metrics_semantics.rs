//! Metric query semantics (PLAN step 10, R-08): fixtures ingested through
//! the engine and the reference queries of `docs/design/metrics-semantics.md`
//! run through the SQL API. The queries are read from that document, so it
//! cannot drift from what is tested.

use std::sync::Arc;
use std::time::Duration;

use arrow::array::{AsArray, RecordBatch};
use arrow::datatypes::Float64Type;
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
    let data = Data::Sum(Sum {
        data_points: number_points(&[], points),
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
        assert_eq!(scalar(&q, "c", "sum-increase", M, 0, 60).await, 52.0);
        assert_eq!(scalar(&q, "c", "sum-increase", M, 20, 40).await, 20.0);
        // A restart that begins after the old run's last point is a reset,
        // not an overlap.
        assert!(overlap_kinds(&q, "c", M).await.is_empty());

        engine
            .ingest("d", sum_request("worker", M, DELTA, &DELTA_SERIES))
            .await
            .unwrap();
        assert_eq!(scalar(&q, "d", "sum-increase", M, 0, 60).await, 12.0);
        assert_eq!(scalar(&q, "d", "sum-increase", M, 20, 40).await, 5.0);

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
        assert_eq!(scalar(&q, "l", "sum-increase", M, 0, 60).await, 80.0);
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
        assert_eq!(scalar(&q, "t", "sum-increase", M, 0, 60).await, 64.0);
        assert_eq!(scalar(&q, "t", "sum-increase", M, 20, 40).await, 25.0);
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
        assert_eq!(scalar(&q, "c", "sum-increase", M, 0, 60).await, 52.0);
        assert_eq!(scalar(&q, "c", "sum-increase", M, 20, 40).await, 35.0);

        let d = without_time(&DELTA_SERIES, 20);
        engine
            .ingest("d", sum_request("worker", M, DELTA, &d))
            .await
            .unwrap();
        assert_eq!(scalar(&q, "d", "sum-increase", M, 0, 60).await, 8.0);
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
        assert_eq!(scalar(&q, "t", "sum-increase", M, 0, 60).await, 64.0);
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
        assert_eq!(scalar(&q, "c", "sum-increase", M, 0, 60).await, 52.0);
        assert_eq!(scalar(&q, "c", "sum-increase", M, 20, 40).await, 20.0);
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
        assert_eq!(scalar(&q, "c", "sum-increase", M, 0, 60).await, 38.0);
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
        assert_eq!(scalar(&q, "d", "sum-increase", M, 0, 60).await, 9.0);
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

/// A histogram point: (route, temporality, start, time, buckets, sum).
type HistPt = (&'static str, i32, Option<u64>, u64, [u64; 3], f64);

#[test]
fn histograms_merge_per_bucket_layout() {
    let d = tempfile::tempdir().unwrap();
    rt().block_on(async {
        let (engine, q) = open(d.path()).await;
        let fixture: [HistPt; 9] = [
            ("/a", DELTA, Some(0), 10, [1, 2, 0], 60.0),
            ("/a", DELTA, Some(10), 20, [0, 1, 1], 170.0),
            ("/b", DELTA, Some(0), 10, [2, 0, 0], 8.0),
            ("/c", CUMULATIVE, Some(0), 10, [1, 0, 0], 5.0),
            ("/c", CUMULATIVE, Some(0), 20, [1, 1, 0], 55.0),
            ("/c", CUMULATIVE, Some(25), 30, [0, 1, 0], 40.0),
            ("/d", DELTA, Some(0), 10, [0, 3, 1], 300.0),
            ("/e", CUMULATIVE, None, 10, [2, 0, 0], 10.0),
            ("/e", CUMULATIVE, None, 20, [1, 0, 0], 3.0),
        ];
        for (route, temporality, start, t, buckets, sum) in fixture {
            let bounds = if route == "/d" {
                vec![5.0, 50.0]
            } else {
                vec![10.0, 100.0]
            };
            let p = HistogramDataPoint {
                attributes: vec![kv_str("route", route)],
                start_time_unix_nano: start.map_or(0, |s| T + s * SEC),
                time_unix_nano: T + t * SEC,
                count: buckets.iter().sum(),
                sum: Some(sum),
                bucket_counts: buckets.to_vec(),
                explicit_bounds: bounds,
                ..Default::default()
            };
            let h = Data::Histogram(Histogram {
                data_points: vec![p],
                aggregation_temporality: temporality,
            });
            engine
                .ingest("t", request("api", vec![metric("latency_ms", h)]))
                .await
                .unwrap();
        }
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
