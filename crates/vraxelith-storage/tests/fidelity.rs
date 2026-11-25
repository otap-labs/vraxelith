//! OTLP fidelity through storage (milestone 3B exit evidence): rows that
//! carry typed attributes, complete resource/scope fields, structured log
//! bodies, span events and links, all five metric point types with
//! exemplars, metric metadata, and no-recorded-value points must read back
//! exactly as converted - from memtables, after flush, after compaction,
//! after WAL replay, and after reopening from segments.
//!
//! Also covers the table schema version reader rule.

mod common;

use arrow::array::{Array, RecordBatch};
use arrow::compute::concat_batches;
use common::config;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    AnyValue, ArrayValue, InstrumentationScope, KeyValue, KeyValueList, any_value::Value,
};
use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, ExponentialHistogram, ExponentialHistogramDataPoint, Gauge, Histogram,
    HistogramDataPoint, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, Summary,
    SummaryDataPoint, exemplar, exponential_histogram_data_point::Buckets, metric::Data,
    number_data_point, summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span, span};
use vraxelith_model::{SCHEMA_VERSION, Signal, convert_logs, convert_metrics, convert_spans};
use vraxelith_storage::{Engine, Error, OtlpRequest, StreamKey, manifest::Manifest, segment};

const T0: u64 = 1_700_000_000_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn av(v: Value) -> AnyValue {
    AnyValue { value: Some(v) }
}

fn kv(k: &str, v: Value) -> KeyValue {
    KeyValue {
        key: k.into(),
        value: Some(av(v)),
        ..Default::default()
    }
}

fn typed_attrs(i: i64) -> Vec<KeyValue> {
    vec![
        kv("s", Value::StringValue(i.to_string())),
        kv("i", Value::IntValue(i)),
        kv("d", Value::DoubleValue(i as f64 + 0.1)),
        kv("b", Value::BoolValue(i % 2 == 0)),
        kv("y", Value::BytesValue(vec![i as u8, 0xff])),
        kv(
            "a",
            Value::ArrayValue(ArrayValue {
                values: vec![av(Value::IntValue(i)), av(Value::StringValue("x".into()))],
            }),
        ),
        KeyValue {
            key: "empty".into(),
            value: None,
            ..Default::default()
        },
    ]
}

fn resource() -> Option<Resource> {
    Some(Resource {
        attributes: vec![
            kv("service.name", Value::StringValue("svc".into())),
            kv("host.cpus", Value::IntValue(8)),
        ],
        dropped_attributes_count: 2,
        ..Default::default()
    })
}

fn scope() -> Option<InstrumentationScope> {
    Some(InstrumentationScope {
        name: "lib".into(),
        version: "1.0".into(),
        attributes: vec![kv("scope.flag", Value::BoolValue(true))],
        dropped_attributes_count: 1,
    })
}

fn logs(n: i64) -> ExportLogsServiceRequest {
    let records = (0..n)
        .map(|i| LogRecord {
            time_unix_nano: T0 + i as u64,
            observed_time_unix_nano: T0 + i as u64,
            severity_number: 9,
            body: Some(av(Value::KvlistValue(KeyValueList {
                values: vec![
                    kv("n", Value::IntValue(i)),
                    kv("n", Value::DoubleValue(1.0)),
                ],
            }))),
            attributes: typed_attrs(i),
            event_name: "e".into(),
            ..Default::default()
        })
        .collect();
    ExportLogsServiceRequest {
        resource_logs: vec![ResourceLogs {
            resource: resource(),
            schema_url: "https://opentelemetry.io/schemas/1.26.0".into(),
            scope_logs: vec![ScopeLogs {
                scope: scope(),
                schema_url: "https://scope/1".into(),
                log_records: records,
            }],
        }],
    }
}

fn spans(n: i64) -> ExportTraceServiceRequest {
    let spans = (0..n)
        .map(|i| Span {
            trace_id: vec![(i + 1) as u8; 16],
            span_id: vec![(i + 1) as u8; 8],
            name: "op".into(),
            start_time_unix_nano: T0 + i as u64,
            end_time_unix_nano: T0 + i as u64 + 5,
            attributes: typed_attrs(i),
            events: vec![span::Event {
                time_unix_nano: T0 + 1,
                name: "ev".into(),
                attributes: typed_attrs(i + 100),
                dropped_attributes_count: 0,
            }],
            links: vec![span::Link {
                trace_id: vec![9; 16],
                span_id: vec![9; 8],
                attributes: typed_attrs(i + 200),
                ..Default::default()
            }],
            ..Default::default()
        })
        .collect();
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            resource: resource(),
            schema_url: "https://opentelemetry.io/schemas/1.26.0".into(),
            scope_spans: vec![ScopeSpans {
                scope: scope(),
                schema_url: "https://scope/1".into(),
                spans,
            }],
        }],
    }
}

fn exemplars(i: i64) -> Vec<Exemplar> {
    vec![Exemplar {
        filtered_attributes: typed_attrs(i + 300),
        time_unix_nano: T0 + 7,
        span_id: vec![3; 8],
        trace_id: vec![4; 16],
        value: Some(exemplar::Value::AsDouble(0.5)),
    }]
}

fn metrics(n: i64) -> ExportMetricsServiceRequest {
    // Every third point is a staleness marker (no recorded value).
    let flags = |i: i64| u32::from(i % 3 == 0);
    let t = |i: i64| T0 + i as u64;
    let points = (0..n)
        .map(|i| NumberDataPoint {
            time_unix_nano: t(i),
            attributes: typed_attrs(i),
            flags: flags(i),
            value: Some(number_data_point::Value::AsInt(i)),
            exemplars: exemplars(i),
            ..Default::default()
        })
        .collect::<Vec<_>>();
    let metric = |name: &str, data: Data| Metric {
        name: name.into(),
        unit: "By".into(),
        metadata: vec![kv("meta", Value::IntValue(1))],
        data: Some(data),
        ..Default::default()
    };
    let metrics = vec![
        metric(
            "gauge",
            Data::Gauge(Gauge {
                data_points: points.clone(),
            }),
        ),
        metric(
            "sum",
            Data::Sum(Sum {
                data_points: points,
                aggregation_temporality: 1,
                is_monotonic: true,
            }),
        ),
        metric(
            "histogram",
            Data::Histogram(Histogram {
                data_points: (0..n)
                    .map(|i| HistogramDataPoint {
                        start_time_unix_nano: T0 - 1,
                        time_unix_nano: t(i),
                        attributes: typed_attrs(i),
                        count: 3,
                        sum: Some(1.5),
                        bucket_counts: vec![1, 2, 0],
                        explicit_bounds: vec![1.0, 2.0],
                        exemplars: exemplars(i),
                        flags: flags(i),
                        min: Some(0.1),
                        max: Some(1.0),
                    })
                    .collect(),
                aggregation_temporality: 2,
            }),
        ),
        metric(
            "exp_histogram",
            Data::ExponentialHistogram(ExponentialHistogram {
                data_points: (0..n)
                    .map(|i| ExponentialHistogramDataPoint {
                        time_unix_nano: t(i),
                        attributes: typed_attrs(i),
                        count: 4,
                        sum: Some(2.0),
                        scale: 3,
                        zero_count: 1,
                        positive: Some(Buckets {
                            offset: -2,
                            bucket_counts: vec![1, 2],
                        }),
                        negative: Some(Buckets {
                            offset: 1,
                            bucket_counts: vec![0],
                        }),
                        flags: flags(i),
                        exemplars: exemplars(i),
                        min: Some(-1.0),
                        max: Some(3.0),
                        zero_threshold: 1e-9,
                        ..Default::default()
                    })
                    .collect(),
                aggregation_temporality: 1,
            }),
        ),
        metric(
            "summary",
            Data::Summary(Summary {
                data_points: (0..n)
                    .map(|i| SummaryDataPoint {
                        time_unix_nano: t(i),
                        attributes: typed_attrs(i),
                        count: 2,
                        sum: 3.0,
                        quantile_values: vec![
                            ValueAtQuantile {
                                quantile: 0.5,
                                value: 1.0,
                            },
                            ValueAtQuantile {
                                quantile: 0.99,
                                value: 2.0,
                            },
                        ],
                        flags: flags(i),
                        ..Default::default()
                    })
                    .collect(),
            }),
        ),
    ];
    ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            resource: resource(),
            schema_url: "https://opentelemetry.io/schemas/1.26.0".into(),
            scope_metrics: vec![ScopeMetrics {
                scope: scope(),
                schema_url: "https://scope/1".into(),
                metrics,
            }],
        }],
    }
}

/// One request per signal and the batch the converter produces for it.
fn fixtures(n: i64) -> Vec<(OtlpRequest, RecordBatch)> {
    let l = logs(n);
    let s = spans(n);
    let m = metrics(n);
    let (lb, sb, mb) = (
        convert_logs(&l, 0).unwrap(),
        convert_spans(&s, 0).unwrap(),
        convert_metrics(&m, 0).unwrap(),
    );
    for c in [&lb, &sb, &mb] {
        assert_eq!(c.rejected, 0, "{:?}", c.first_error);
    }
    vec![
        (OtlpRequest::Logs(l), lb.batch),
        (OtlpRequest::Traces(s), sb.batch),
        (OtlpRequest::Metrics(m), mb.batch),
    ]
}

/// Every visible row of a stream (memtables and segments), sorted by the
/// signal's sort key.
fn read_back(engine: &Engine, key: &StreamKey) -> RecordBatch {
    let snap = engine.snapshot(key);
    let mut batches: Vec<RecordBatch> = snap.mem.to_vec();
    for s in &snap.segments {
        batches.extend(segment::read_parquet(&s.path).unwrap());
    }
    let schema = key.signal().schema();
    let all = concat_batches(&schema, &batches).unwrap();
    segment::sort_batch(key.signal(), &all).unwrap()
}

/// `copies` concatenated copies of `b`, sorted like `read_back`.
fn expected(signal: Signal, b: &RecordBatch, copies: usize) -> RecordBatch {
    let all = concat_batches(&b.schema(), &vec![b.clone(); copies]).unwrap();
    segment::sort_batch(signal, &all).unwrap()
}

fn assert_same(stage: &str, want: &RecordBatch, got: &RecordBatch) {
    assert_eq!(want.num_rows(), got.num_rows(), "{stage}: row count");
    assert_eq!(
        want.schema().fields(),
        got.schema().fields(),
        "{stage}: schema"
    );
    for (i, f) in want.schema().fields().iter().enumerate() {
        assert_eq!(
            want.column(i).to_data(),
            got.column(i).to_data(),
            "{stage}: column {} differs",
            f.name()
        );
    }
}

fn check_all(stage: &str, engine: &Engine, fx: &[(OtlpRequest, RecordBatch)], copies: usize) {
    for (req, batch) in fx {
        let key = StreamKey::new("t", req.signal());
        let want = expected(req.signal(), batch, copies);
        assert_same(
            &format!("{stage}/{}", req.signal().table_name()),
            &want,
            &read_back(engine, &key),
        );
    }
}

#[test]
fn typed_and_complete_rows_survive_flush_compaction_and_recovery() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let fx = fixtures(7);
    {
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(async {
            for (req, _) in &fx {
                engine.ingest("t", req.clone()).await.unwrap();
            }
        });
        check_all("memtable", &engine, &fx, 1);
        rt.block_on(engine.flush(true)).unwrap();
        check_all("flushed", &engine, &fx, 1);
        // Two more flushed copies, then compact the three segments into one.
        rt.block_on(async {
            for _ in 0..2 {
                for (req, _) in &fx {
                    engine.ingest("t", req.clone()).await.unwrap();
                }
                engine.flush(true).await.unwrap();
            }
            while engine.compact().await.unwrap() > 0 {}
        });
        check_all("compacted", &engine, &fx, 3);
        // A fourth copy stays in the WAL only: crash without shutdown.
        rt.block_on(async {
            for (req, _) in &fx {
                engine.ingest("t", req.clone()).await.unwrap();
            }
        });
        drop(engine);
    }
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert!(info.wal_records_replayed >= 3);
    check_all("recovered", &engine, &fx, 4);
}

fn rewrite_manifest(dir: &std::path::Path, f: impl FnOnce(&mut Manifest)) {
    let mut m = Manifest::load(dir).unwrap().unwrap();
    f(&mut m);
    m.store(dir).unwrap();
}

#[test]
fn data_directory_with_another_schema_version_is_refused() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let fx = fixtures(2);
    {
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(async {
            engine.ingest("t", fx[0].0.clone()).await.unwrap();
            engine.flush(true).await.unwrap();
            engine.shutdown().await.unwrap();
        });
    }
    let m = Manifest::load(d.path()).unwrap().unwrap();
    assert_eq!(m.table_schema_version, SCHEMA_VERSION);
    assert!(m.all_segments().all(|s| s.schema_version == SCHEMA_VERSION));

    for other in [SCHEMA_VERSION - 1, SCHEMA_VERSION + 1] {
        rewrite_manifest(d.path(), |m| m.table_schema_version = other);
        match rt.block_on(Engine::open(config(d.path()))) {
            Err(Error::IncompatibleSchema(msg)) => assert!(msg.contains("schema version")),
            Err(e) => panic!("unexpected error {e}"),
            Ok(_) => panic!("opened a version-{other} directory"),
        }
    }
}

#[test]
fn empty_data_directory_with_old_schema_version_is_upgraded() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    {
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(engine.shutdown()).unwrap();
    }
    rewrite_manifest(d.path(), |m| m.table_schema_version = 1);
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert_eq!(info.wal_records_replayed, 0);
    assert_eq!(
        Manifest::load(d.path())
            .unwrap()
            .unwrap()
            .table_schema_version,
        SCHEMA_VERSION
    );
    drop(engine);
}

/// Every file under `dir` (relative path -> contents).
fn tree(dir: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                let rel = p.strip_prefix(dir).unwrap().to_string_lossy().to_string();
                out.insert(rel, std::fs::read(&p).unwrap());
            }
        }
    }
    out
}

/// Turn a WAL written by this build into what the previous build left on
/// disk: format-1 segment headers and no synced watermark.
fn make_legacy_wal(wal_dir: &std::path::Path) {
    for base in vraxelith_wal::segment_bases(wal_dir).unwrap() {
        let p = wal_dir.join(vraxelith_wal::segment_file_name(base));
        let mut b = std::fs::read(&p).unwrap();
        b[8..12].copy_from_slice(&1u32.to_le_bytes());
        let crc = crc32c::crc32c(&b[0..28]);
        b[28..32].copy_from_slice(&crc.to_le_bytes());
        std::fs::write(&p, b).unwrap();
    }
    std::fs::remove_file(wal_dir.join(vraxelith_wal::WATERMARK_FILE)).unwrap();
}

#[test]
fn wal_written_by_an_older_converter_is_refused_not_reinterpreted() {
    // A directory as the previous build left it (table schema 1, format-1 WAL
    // segments, no watermark) whose WAL holds a request with a valid point
    // and a no-recorded-value point. Converter v1 rejected the marker;
    // replaying the stored request with v2 would accept it.
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    {
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(engine.shutdown()).unwrap();
    }
    let mut req = metrics(2);
    if let Some(Data::Gauge(g)) = &mut req.resource_metrics[0].scope_metrics[0].metrics[0].data {
        g.data_points[0].value = None;
        g.data_points[0].flags = 1;
    }
    let mut payload = vraxelith_storage::payload::IngestPayload {
        signal: Signal::Metrics,
        tenant: "t".into(),
        ingest_ns: 1,
        request: prost::Message::encode_to_vec(&req).into(),
    }
    .encode()
    .to_vec();
    payload[1..3].copy_from_slice(&1u16.to_le_bytes()); // converter version 1
    let wal_dir = d.path().join("wal");
    {
        let (wal, _) = vraxelith_wal::Wal::open(vraxelith_wal::WalConfig::new(&wal_dir)).unwrap();
        rt.block_on(wal.append(Signal::Metrics.as_u8(), payload.into()))
            .unwrap();
        wal.close().unwrap();
    }
    make_legacy_wal(&wal_dir);
    // The previous build's manifest has no `wal_required` (format 1: false).
    rewrite_manifest(d.path(), |m| {
        m.table_schema_version = 1;
        m.wal_required = false;
    });
    // Leave a crash leftover too: a refused start must not clean it up either.
    std::fs::write(d.path().join("MANIFEST.tmp"), b"partial").unwrap();
    let before = tree(d.path());

    match rt.block_on(Engine::open(config(d.path()))) {
        Err(Error::IncompatibleSchema(msg)) => {
            assert!(msg.contains("converter version 1"), "{msg}")
        }
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("version-1 WAL payload was replayed by converter version 2"),
    }

    // Nothing changed: same file names and contents (no new WAL segment, no
    // watermark, no truncation, manifest still schema 1).
    let after = tree(d.path());
    assert_eq!(
        before.keys().collect::<Vec<_>>(),
        after.keys().collect::<Vec<_>>(),
        "file names changed"
    );
    for (k, v) in &before {
        assert!(after[k] == *v, "{k} changed");
    }
    // The previous build's reader (format-1 segments only) can still read it.
    for base in vraxelith_wal::segment_bases(&wal_dir).unwrap() {
        let p = wal_dir.join(vraxelith_wal::segment_file_name(base));
        let scan = vraxelith_wal::scan_segment(&p, 1 << 20, |_| Ok(())).unwrap();
        assert_eq!(scan.header.format_version, 1);
        assert_eq!(scan.end, vraxelith_wal::ScanEnd::Clean);
    }
    assert!(!wal_dir.join(vraxelith_wal::WATERMARK_FILE).exists());
}
