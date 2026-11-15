use arrow::array::{Array, AsArray, ListArray, MapArray, StringArray, UInt64Array};
use arrow::datatypes::{Int32Type, TimestampNanosecondType};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{metric::Data, number_data_point};
use vraxelith_model::synth::{self, kv_str};
use vraxelith_model::{Signal, convert_logs, convert_metrics, convert_spans};

fn map_get(m: &MapArray, row: usize, key: &str) -> Option<String> {
    let entry = m.value(row);
    let keys = entry.column(0).as_string::<i32>();
    let vals = entry.column(1).as_string::<i32>();
    (0..keys.len())
        .find(|&i| keys.value(i) == key)
        .map(|i| vals.value(i).to_string())
}

#[test]
fn logs_convert_with_schema_and_attributes() {
    let req = synth::logs_request(1, 3, 50, 1_700_000_000_000_000_000, 1_000_000_000);
    let c = convert_logs(&req, 42).unwrap();
    assert_eq!(c.accepted(), 150);
    assert_eq!(c.rejected, 0);
    assert_eq!(c.batch.schema(), Signal::Logs.schema());
    let b = &c.batch;
    let svc = b.column_by_name("service_name").unwrap().as_string::<i32>();
    assert!(svc.iter().all(|s| s.is_some()));
    let attrs = b.column_by_name("attributes").unwrap().as_map();
    assert!(map_get(attrs, 0, "http.route").unwrap().starts_with('/'));
    let res = b.column_by_name("resource_attributes").unwrap().as_map();
    assert_eq!(
        map_get(res, 0, "deployment.environment").as_deref(),
        Some("prod")
    );
    let tid = b.column_by_name("trace_id").unwrap().as_string::<i32>();
    assert!(
        tid.iter()
            .flatten()
            .all(|t| t.len() == 32 && t.chars().all(|c| c.is_ascii_hexdigit()))
    );
    assert!(
        tid.null_count() > 0,
        "uncorrelated logs must have null trace_id"
    );
}

#[test]
fn log_timestamp_fallbacks_and_rejections() {
    let rec = |time: u64, observed: u64, trace: Vec<u8>| LogRecord {
        time_unix_nano: time,
        observed_time_unix_nano: observed,
        trace_id: trace,
        ..Default::default()
    };
    let req = ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: None,
            scope_logs: vec![ScopeLogs {
                log_records: vec![
                    rec(10, 20, vec![]),
                    rec(0, 20, vec![]),
                    rec(0, 0, vec![]),
                    rec(1, 1, vec![1; 7]),    // bad trace id length
                    rec(u64::MAX, 1, vec![]), // out of range
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let c = convert_logs(&req, 99).unwrap();
    assert_eq!(c.accepted(), 3);
    assert_eq!(c.rejected, 2);
    assert!(c.first_error.unwrap().contains("trace_id"));
    let ts = c.batch.column(0).as_primitive::<TimestampNanosecondType>();
    let obs = c.batch.column(1).as_primitive::<TimestampNanosecondType>();
    assert_eq!((ts.value(0), obs.value(0)), (10, 20));
    assert_eq!((ts.value(1), obs.value(1)), (20, 20));
    assert_eq!((ts.value(2), obs.value(2)), (99, 99));
}

#[test]
fn spans_convert_with_events_and_links() {
    let (req, ids) = synth::traces_request(7, 20, 4, 1_700_000_000_000_000_000, 1_000_000_000);
    let c = convert_spans(&req, 0).unwrap();
    assert_eq!(c.accepted(), 80);
    assert_eq!(c.batch.schema(), Signal::Traces.schema());
    let tid = c
        .batch
        .column_by_name("trace_id")
        .unwrap()
        .as_string::<i32>();
    let want = vraxelith_model::hex_lower(&ids[0]);
    assert_eq!(tid.iter().filter(|t| *t == Some(want.as_str())).count(), 4);
    let events = c
        .batch
        .column_by_name("events")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let total_events: usize = (0..events.len()).map(|i| events.value(i).len()).sum();
    assert_eq!(total_events, 20);
    let links = c
        .batch
        .column_by_name("links")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let total_links: usize = (0..links.len()).map(|i| links.value(i).len()).sum();
    assert_eq!(total_links, 20);
    let parent = c
        .batch
        .column_by_name("parent_span_id")
        .unwrap()
        .as_string::<i32>();
    assert_eq!(parent.null_count(), 20, "one root span per trace");
}

#[test]
fn spans_with_invalid_ids_are_rejected() {
    let (mut req, _) = synth::traces_request(7, 2, 2, 1, 1);
    req.resource_spans[0].scope_spans[0].spans[0].trace_id = vec![0; 16];
    let c = convert_spans(&req, 0).unwrap();
    assert_eq!(c.accepted(), 3);
    assert_eq!(c.rejected, 1);
}

#[test]
fn metrics_all_types_and_temporality() {
    let req = synth::metrics_request(3, 4, 5, 1_700_000_000_000_000_000, 10_000_000_000);
    let c = convert_metrics(&req, 0).unwrap();
    assert_eq!(c.rejected, 0);
    assert_eq!(c.accepted(), 5 * 4 * 5);
    assert_eq!(c.batch.schema(), Signal::Metrics.schema());
    let b = &c.batch;
    let types = b.column_by_name("metric_type").unwrap().as_string::<i32>();
    let temp = b
        .column_by_name("temporality")
        .unwrap()
        .as_primitive::<Int32Type>();
    for i in 0..b.num_rows() {
        let expected = match types.value(i) {
            "gauge" | "summary" => 0,
            "histogram" => 1,
            _ => 2,
        };
        assert_eq!(temp.value(i), expected, "row {i} {}", types.value(i));
    }
    // 4 distinct series per metric type => 20 distinct series ids.
    let sid = b
        .column_by_name("series_id")
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let distinct: std::collections::HashSet<u64> = sid.values().iter().copied().collect();
    assert_eq!(distinct.len(), 20);
    let q = b
        .column_by_name("quantiles")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(q.len() - q.null_count(), 20);
}

#[test]
fn series_id_ignores_attribute_order() {
    let mut a = synth::metrics_request(3, 1, 1, 1_000, 1);
    let mut b = a.clone();
    if let Some(Data::Gauge(g)) = &mut b.resource_metrics[0].scope_metrics[0].metrics[0].data {
        g.data_points[0].attributes.reverse();
    }
    // Keep only the gauge to compare one row.
    for r in [&mut a, &mut b] {
        r.resource_metrics[0].scope_metrics[0].metrics.truncate(1);
    }
    let sa = convert_metrics(&a, 0).unwrap().batch;
    let sb = convert_metrics(&b, 0).unwrap().batch;
    assert_eq!(
        sa.column_by_name("series_id"),
        sb.column_by_name("series_id")
    );
}

#[test]
fn metric_point_without_value_is_rejected() {
    let mut r = synth::metrics_request(3, 1, 2, 1_000, 1);
    if let Some(Data::Gauge(g)) = &mut r.resource_metrics[0].scope_metrics[0].metrics[0].data {
        g.data_points[0].value = None;
        g.data_points[1].value = Some(number_data_point::Value::AsInt(5));
    }
    let c = convert_metrics(&r, 0).unwrap();
    assert_eq!(c.rejected, 1);
}

#[test]
fn empty_request_gives_empty_batch() {
    let c = convert_logs(&ExportLogsServiceRequest::default(), 0).unwrap();
    assert_eq!(c.accepted(), 0);
    let _ = StringArray::from(vec!["unused"]);
    let _ = kv_str("a", "b");
}
