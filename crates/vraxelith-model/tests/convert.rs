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

// ---------------------------------------------------------------------------
// Milestone 3B: OTLP fidelity
// ---------------------------------------------------------------------------

mod fidelity {
    use super::*;
    use arrow::array::{RecordBatch, UInt8Array, UInt32Array};
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{
        AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
    };
    use opentelemetry_proto::tonic::metrics::v1::{
        AggregationTemporality, Gauge, Histogram, HistogramDataPoint, Metric, NumberDataPoint,
        ResourceMetrics, ScopeMetrics, Sum, SummaryDataPoint,
    };
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};

    fn kv(k: &str, v: Value) -> KeyValue {
        KeyValue {
            key: k.into(),
            value: Some(AnyValue { value: Some(v) }),
            ..Default::default()
        }
    }

    fn typed_attrs() -> Vec<KeyValue> {
        vec![
            kv("s", Value::StringValue("1".into())),
            kv("i", Value::IntValue(1)),
            kv("d", Value::DoubleValue(0.1)),
            kv("b", Value::BoolValue(true)),
            kv("y", Value::BytesValue(vec![0xff])),
            kv(
                "a",
                Value::ArrayValue(ArrayValue {
                    values: vec![AnyValue {
                        value: Some(Value::IntValue(2)),
                    }],
                }),
            ),
        ]
    }

    fn resource() -> Resource {
        Resource {
            attributes: vec![
                kv("service.name", Value::StringValue("svc".into())),
                kv("host.cpus", Value::IntValue(8)),
            ],
            dropped_attributes_count: 3,
            ..Default::default()
        }
    }

    fn scope() -> InstrumentationScope {
        InstrumentationScope {
            name: "lib".into(),
            version: "1.2".into(),
            attributes: vec![kv("scope.k", Value::BoolValue(false))],
            dropped_attributes_count: 4,
        }
    }

    fn map_type(m: &MapArray, row: usize, key: &str) -> Option<u8> {
        let entry = m.value(row);
        let keys = entry.column(0).as_string::<i32>();
        let vals = entry
            .column(1)
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        (0..keys.len())
            .find(|&i| keys.value(i) == key)
            .map(|i| vals.value(i))
    }

    fn col_map<'a>(b: &'a RecordBatch, name: &str) -> &'a MapArray {
        b.column_by_name(name)
            .unwrap_or_else(|| panic!("missing column {name}"))
            .as_map()
    }

    fn check_typed(b: &RecordBatch, col: &str, types_col: &str) {
        let v = col_map(b, col);
        let t = col_map(b, types_col);
        assert_eq!(map_get(v, 0, "s").as_deref(), Some("1"));
        assert_eq!(map_get(v, 0, "i").as_deref(), Some("1"));
        assert_eq!(map_get(v, 0, "d").as_deref(), Some("0.1"));
        assert_eq!(map_get(v, 0, "y").as_deref(), Some("/w=="));
        assert_eq!(
            map_get(v, 0, "a").as_deref(),
            Some(r#"{"arrayValue":{"values":[{"intValue":"2"}]}}"#)
        );
        // Strings are the implicit default: no type entry.
        assert_eq!(map_type(t, 0, "s"), None);
        assert_eq!(map_type(t, 0, "i"), Some(3));
        assert_eq!(map_type(t, 0, "d"), Some(4));
        assert_eq!(map_type(t, 0, "b"), Some(2));
        assert_eq!(map_type(t, 0, "y"), Some(7));
        assert_eq!(map_type(t, 0, "a"), Some(5));
    }

    fn check_resource_scope(b: &RecordBatch) {
        let u32col = |n: &str| {
            b.column_by_name(n)
                .unwrap()
                .as_any()
                .downcast_ref::<UInt32Array>()
                .unwrap()
                .value(0)
        };
        let s = |n: &str| {
            let c = b.column_by_name(n).unwrap().as_string::<i32>();
            (!c.is_null(0)).then(|| c.value(0).to_string())
        };
        assert_eq!(u32col("resource_dropped_attributes_count"), 3);
        assert_eq!(u32col("scope_dropped_attributes_count"), 4);
        assert_eq!(s("resource_schema_url").as_deref(), Some("https://r/1"));
        assert_eq!(s("scope_schema_url").as_deref(), Some("https://s/1"));
        assert_eq!(s("scope_name").as_deref(), Some("lib"));
        assert_eq!(s("scope_version").as_deref(), Some("1.2"));
        assert_eq!(
            map_type(col_map(b, "resource_attribute_types"), 0, "host.cpus"),
            Some(3)
        );
        assert_eq!(
            map_get(col_map(b, "scope_attributes"), 0, "scope.k").as_deref(),
            Some("false")
        );
        assert_eq!(
            map_type(col_map(b, "scope_attribute_types"), 0, "scope.k"),
            Some(2)
        );
    }

    #[test]
    fn logs_preserve_types_body_and_resource_scope() {
        let body = AnyValue {
            value: Some(Value::KvlistValue(KeyValueList {
                values: vec![kv("n", Value::IntValue(7))],
            })),
        };
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(resource()),
                schema_url: "https://r/1".into(),
                scope_logs: vec![ScopeLogs {
                    scope: Some(scope()),
                    schema_url: "https://s/1".into(),
                    log_records: vec![LogRecord {
                        time_unix_nano: 1,
                        body: Some(body),
                        attributes: typed_attrs(),
                        ..Default::default()
                    }],
                }],
            }],
        };
        let b = convert_logs(&req, 1).unwrap().batch;
        check_typed(&b, "attributes", "attribute_types");
        check_resource_scope(&b);
        let bt = b
            .column_by_name("body_type")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap();
        assert_eq!(bt.value(0), 6);
        assert_eq!(
            b.column_by_name("body")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            r#"{"kvlistValue":{"values":[{"key":"n","value":{"intValue":"7"}}]}}"#
        );
    }

    #[test]
    fn spans_preserve_types_and_resource_scope() {
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(resource()),
                schema_url: "https://r/1".into(),
                scope_spans: vec![ScopeSpans {
                    scope: Some(scope()),
                    schema_url: "https://s/1".into(),
                    spans: vec![Span {
                        trace_id: vec![1; 16],
                        span_id: vec![2; 8],
                        start_time_unix_nano: 1,
                        end_time_unix_nano: 2,
                        attributes: typed_attrs(),
                        ..Default::default()
                    }],
                }],
            }],
        };
        let b = convert_spans(&req, 0).unwrap().batch;
        check_typed(&b, "attributes", "attribute_types");
        check_resource_scope(&b);
    }

    fn gauge_req(points: Vec<NumberDataPoint>) -> ExportMetricsServiceRequest {
        metric_req(Data::Gauge(Gauge {
            data_points: points,
        }))
    }

    fn metric_req(data: Data) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: Some(resource()),
                schema_url: "https://r/1".into(),
                scope_metrics: vec![ScopeMetrics {
                    scope: Some(scope()),
                    schema_url: "https://s/1".into(),
                    metrics: vec![Metric {
                        name: "m".into(),
                        unit: "1".into(),
                        metadata: vec![kv("meta", Value::IntValue(9))],
                        data: Some(data),
                        ..Default::default()
                    }],
                }],
            }],
        }
    }

    fn point(attrs: Vec<KeyValue>) -> NumberDataPoint {
        NumberDataPoint {
            time_unix_nano: 10,
            attributes: attrs,
            value: Some(number_data_point::Value::AsDouble(1.0)),
            ..Default::default()
        }
    }

    fn series_id(req: &ExportMetricsServiceRequest) -> u64 {
        let c = convert_metrics(req, 0).unwrap();
        assert_eq!(c.rejected, 0, "{:?}", c.first_error);
        c.batch
            .column_by_name("series_id")
            .unwrap()
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0)
    }

    #[test]
    fn metrics_preserve_types_metadata_and_resource_scope() {
        let b = convert_metrics(&gauge_req(vec![point(typed_attrs())]), 0)
            .unwrap()
            .batch;
        check_typed(&b, "attributes", "attribute_types");
        check_resource_scope(&b);
        assert_eq!(
            map_get(col_map(&b, "metadata"), 0, "meta").as_deref(),
            Some("9")
        );
        assert_eq!(map_type(col_map(&b, "metadata_types"), 0, "meta"), Some(3));
    }

    #[test]
    fn series_id_covers_every_identifying_property() {
        let base = gauge_req(vec![point(vec![kv("k", Value::IntValue(1))])]);
        let base_id = series_id(&base);
        assert_eq!(base_id, series_id(&base.clone()), "deterministic");

        let mut variants: Vec<(&str, ExportMetricsServiceRequest)> = Vec::new();
        variants.push((
            "string vs int attribute",
            gauge_req(vec![point(vec![kv("k", Value::StringValue("1".into()))])]),
        ));
        let mut r = base.clone();
        r.resource_metrics[0].schema_url = "https://r/2".into();
        variants.push(("resource schema_url", r));
        let mut r = base.clone();
        r.resource_metrics[0].scope_metrics[0].schema_url = "https://s/2".into();
        variants.push(("scope schema_url", r));
        let mut r = base.clone();
        r.resource_metrics[0].scope_metrics[0]
            .scope
            .as_mut()
            .unwrap()
            .attributes = vec![kv("scope.k", Value::BoolValue(true))];
        variants.push(("scope attributes", r));
        for (what, r) in &variants {
            assert_ne!(series_id(r), base_id, "{what} must change series_id");
        }

        // Temporality and monotonicity of sums.
        let sum = |t: AggregationTemporality, mono: bool| {
            metric_req(Data::Sum(Sum {
                data_points: vec![point(vec![])],
                aggregation_temporality: t as i32,
                is_monotonic: mono,
            }))
        };
        let ids = [
            series_id(&sum(AggregationTemporality::Delta, true)),
            series_id(&sum(AggregationTemporality::Cumulative, true)),
            series_id(&sum(AggregationTemporality::Cumulative, false)),
        ];
        assert_ne!(ids[0], ids[1], "temporality must change series_id");
        assert_ne!(ids[1], ids[2], "monotonicity must change series_id");

        // Non-identifying: description and metadata.
        let mut r = base.clone();
        let m = &mut r.resource_metrics[0].scope_metrics[0].metrics[0];
        m.description = "changed".into();
        m.metadata.clear();
        assert_eq!(series_id(&r), base_id);
    }

    #[test]
    fn no_recorded_value_points_are_stored_not_rejected() {
        let flagged = NumberDataPoint {
            time_unix_nano: 10,
            flags: 1,
            value: None,
            ..Default::default()
        };
        let c = convert_metrics(&gauge_req(vec![flagged.clone()]), 0).unwrap();
        assert_eq!((c.accepted(), c.rejected), (1, 0));
        let b = &c.batch;
        assert!(b.column_by_name("value_double").unwrap().is_null(0));
        assert!(b.column_by_name("value_int").unwrap().is_null(0));

        // Value fields of a flagged point are ignored.
        let mut with_value = flagged.clone();
        with_value.value = Some(number_data_point::Value::AsInt(5));
        let b = convert_metrics(&gauge_req(vec![with_value]), 0)
            .unwrap()
            .batch;
        assert!(b.column_by_name("value_int").unwrap().is_null(0));

        // A flagged histogram is not validated against its (ignored) buckets.
        let h = metric_req(Data::Histogram(Histogram {
            data_points: vec![HistogramDataPoint {
                time_unix_nano: 10,
                flags: 1,
                count: 3,
                bucket_counts: vec![1, 2, 3],
                explicit_bounds: vec![],
                ..Default::default()
            }],
            aggregation_temporality: 2,
        }));
        let c = convert_metrics(&h, 0).unwrap();
        assert_eq!((c.accepted(), c.rejected), (1, 0));
        assert!(c.batch.column_by_name("count").unwrap().is_null(0));
        assert!(c.batch.column_by_name("bucket_counts").unwrap().is_null(0));

        let s = metric_req(Data::Summary(
            opentelemetry_proto::tonic::metrics::v1::Summary {
                data_points: vec![SummaryDataPoint {
                    time_unix_nano: 10,
                    flags: 1,
                    ..Default::default()
                }],
            },
        ));
        assert_eq!(convert_metrics(&s, 0).unwrap().accepted(), 1);

        // Without the flag, a missing value is still rejected.
        let c = convert_metrics(
            &gauge_req(vec![NumberDataPoint {
                time_unix_nano: 10,
                ..Default::default()
            }]),
            0,
        )
        .unwrap();
        assert_eq!((c.accepted(), c.rejected), (0, 1));
    }
}
