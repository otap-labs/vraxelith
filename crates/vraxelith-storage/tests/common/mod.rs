//! Shared helpers for storage-engine integration tests.
#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{Int32Type, TimestampNanosecondType, UInt64Type};
use vraxelith_model::Signal;
use vraxelith_storage::{Engine, EngineConfig, StreamKey, segment};

pub fn config(dir: &Path) -> EngineConfig {
    let mut c = EngineConfig::new(dir);
    c.memtable_flush_bytes = 256 << 10;
    c.memtable_hard_limit_bytes = 64 << 20;
    c.wal_segment_bytes = 256 << 10;
    c.partition_duration = Duration::from_secs(60);
    c.compaction.min_segments = 3;
    c
}

/// Canonical, order-independent fingerprint of one row: the identity columns
/// plus a few payload columns. Used as a multiset to compare against a
/// reference model, which also detects duplicated rows.
pub fn row_keys(signal: Signal, b: &RecordBatch) -> Vec<String> {
    let s = |name: &str| b.column_by_name(name).unwrap().as_string::<i32>().clone();
    let ts = |name: &str| {
        b.column_by_name(name)
            .unwrap()
            .as_primitive::<TimestampNanosecondType>()
            .clone()
    };
    let opt = |a: &arrow::array::StringArray, i: usize| {
        if a.is_null(i) {
            "-".to_string()
        } else {
            a.value(i).to_string()
        }
    };
    let mut out = Vec::with_capacity(b.num_rows());
    match signal {
        Signal::Logs => {
            let (t, body, svc, tid) =
                (ts("timestamp"), s("body"), s("service_name"), s("trace_id"));
            for i in 0..b.num_rows() {
                out.push(format!(
                    "{}|{}|{}|{}",
                    t.value(i),
                    opt(&svc, i),
                    opt(&body, i),
                    opt(&tid, i)
                ));
            }
        }
        Signal::Traces => {
            let (tid, sid, name, st) = (s("trace_id"), s("span_id"), s("name"), ts("start_time"));
            let kind = b
                .column_by_name("kind")
                .unwrap()
                .as_primitive::<Int32Type>();
            for i in 0..b.num_rows() {
                out.push(format!(
                    "{}|{}|{}|{}|{}",
                    tid.value(i),
                    sid.value(i),
                    name.value(i),
                    st.value(i),
                    kind.value(i)
                ));
            }
        }
        Signal::Metrics => {
            let (name, t) = (s("metric_name"), ts("timestamp"));
            let sid = b
                .column_by_name("series_id")
                .unwrap()
                .as_primitive::<UInt64Type>();
            for i in 0..b.num_rows() {
                out.push(format!("{}|{}|{}", name.value(i), sid.value(i), t.value(i)));
            }
        }
    }
    out
}

/// All rows currently visible in a stream, as a sorted multiset of keys.
pub fn stream_rows(engine: &Engine, key: &StreamKey) -> Vec<String> {
    let snap = engine.snapshot(key);
    let mut rows = Vec::new();
    for b in &snap.mem {
        rows.extend(row_keys(key.signal(), b));
    }
    for s in &snap.segments {
        for b in segment::read_parquet(&s.path).unwrap() {
            rows.extend(row_keys(key.signal(), &b));
        }
    }
    rows.sort();
    rows
}

/// Reference model: expected rows per stream.
#[derive(Default, Clone)]
pub struct Model {
    pub rows: BTreeMap<StreamKey, Vec<String>>,
}

impl Model {
    pub fn add(&mut self, key: &StreamKey, b: &RecordBatch) {
        let v = self.rows.entry(key.clone()).or_default();
        v.extend(row_keys(key.signal(), b));
        v.sort();
    }

    pub fn check(&self, engine: &Engine) {
        for (key, want) in &self.rows {
            let got = stream_rows(engine, key);
            assert_eq!(got.len(), want.len(), "row count mismatch for {key}");
            assert!(&got == want, "row content mismatch for {key}");
        }
    }
}
