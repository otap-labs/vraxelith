//! Parquet `sorting_columns` in segment footers (ADR-0003). Each declared
//! key must resolve, through the file's physical (leaf-column) schema, to
//! the signal's sort contract (`Signal::sort_columns`), in order, ascending
//! with nulls first, and the rows must satisfy it. Checked on flushed and
//! compacted segments of every signal, written through the engine.

mod common;

use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::row::{RowConverter, SortField};
use common::config;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{FileReader, SerializedFileReader};
use vraxelith_model::{Signal, synth};
use vraxelith_storage::{Engine, OtlpRequest, StreamKey};

const BASE: u64 = 1_700_000_000_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn request(signal: Signal, seed: u64) -> OtlpRequest {
    // Within one 60 s partition (`common::config`).
    match signal {
        Signal::Logs => OtlpRequest::Logs(synth::logs_request(seed, 3, 40, BASE, 1_000_000_000)),
        Signal::Traces => {
            OtlpRequest::Traces(synth::traces_request(seed, 6, 5, BASE, 1_000_000_000).0)
        }
        Signal::Metrics => {
            OtlpRequest::Metrics(synth::metrics_request(seed, 4, 5, BASE, 1_000_000_000))
        }
    }
}

/// The sort key a segment declares, resolved through its physical schema:
/// (leaf column path, descending, nulls first), the same in every row group.
fn declared(path: &Path) -> Vec<(String, bool, bool)> {
    let r = SerializedFileReader::new(File::open(path).unwrap()).unwrap();
    let md = r.metadata();
    let leaves = md.file_metadata().schema_descr();
    let mut out: Option<Vec<(String, bool, bool)>> = None;
    for rg in md.row_groups() {
        let cols: Vec<_> = rg
            .sorting_columns()
            .expect("sorting_columns declared")
            .iter()
            .map(|c| {
                (
                    leaves.column(c.column_idx as usize).path().string(),
                    c.descending,
                    c.nulls_first,
                )
            })
            .collect();
        match &out {
            None => out = Some(cols),
            Some(o) => assert_eq!(o, &cols, "every row group declares the same key"),
        }
    }
    out.expect("at least one row group")
}

/// The contract: `Signal::sort_columns`, ascending, nulls first (the order
/// `segment::sort_batch` and the streaming merge produce).
fn contract(signal: Signal) -> Vec<(String, bool, bool)> {
    signal
        .sort_columns()
        .iter()
        .map(|c| (c.to_string(), false, true))
        .collect()
}

/// The rows of a segment, in file order, are non-decreasing by the key it
/// declares.
fn assert_rows_follow(path: &Path, key: &[(String, bool, bool)]) {
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap())
        .unwrap()
        .build()
        .unwrap();
    let mut conv: Option<RowConverter> = None;
    let mut prev: Option<Vec<u8>> = None;
    let mut rows = 0usize;
    for b in reader {
        let b = b.unwrap();
        let cols: Vec<_> = key
            .iter()
            .map(|(name, _, _)| Arc::clone(b.column_by_name(name).expect("key column")))
            .collect();
        let conv = conv.get_or_insert_with(|| {
            RowConverter::new(
                key.iter()
                    .zip(&cols)
                    .map(|((_, desc, nf), c)| {
                        SortField::new_with_options(
                            c.data_type().clone(),
                            SortOptions {
                                descending: *desc,
                                nulls_first: *nf,
                            },
                        )
                    })
                    .collect(),
            )
            .unwrap()
        });
        let enc = conv.convert_columns(&cols).unwrap();
        for r in enc.iter() {
            let cur = r.as_ref().to_vec();
            if let Some(p) = &prev {
                assert!(
                    p <= &cur,
                    "row {rows} of {} breaks the declared order",
                    path.display()
                );
            }
            prev = Some(cur);
            rows += 1;
        }
    }
    assert!(rows > 1, "enough rows to check an order");
}

fn check(signal: Signal, path: &Path) {
    let want = contract(signal);
    assert_eq!(
        declared(path),
        want,
        "{signal}: declared sorting_columns resolve to the contract"
    );
    assert_rows_follow(path, &want);
}

/// A flushed segment of each signal declares its sort contract. For
/// metrics, nested columns (attribute maps) come before `series_id` and
/// `timestamp`, so leaf positions differ from top-level field positions.
#[test]
fn flushed_segments_declare_the_sort_contract() {
    for signal in [Signal::Logs, Signal::Traces, Signal::Metrics] {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(engine.ingest("t", request(signal, 1))).unwrap();
        rt.block_on(engine.flush(true)).unwrap();
        let snap = engine.snapshot(&StreamKey::new("t", signal));
        assert_eq!(snap.segments.len(), 1, "{signal}");
        check(signal, &snap.segments[0].path);
        rt.block_on(engine.shutdown()).unwrap();
    }
}

/// A compacted (streaming-merge) segment of each signal declares its sort
/// contract too.
#[test]
fn compacted_segments_declare_the_sort_contract() {
    for signal in [Signal::Logs, Signal::Traces, Signal::Metrics] {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let n = cfg.compaction.min_segments as u64;
        let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
        for seed in 0..n {
            rt.block_on(engine.ingest("t", request(signal, 10 + seed)))
                .unwrap();
            rt.block_on(engine.flush(true)).unwrap();
        }
        assert_eq!(rt.block_on(engine.compact()).unwrap(), 1, "{signal}");
        let snap = engine.snapshot(&StreamKey::new("t", signal));
        assert_eq!(snap.segments.len(), 1, "{signal}");
        assert!(snap.segments[0].meta.level > 0, "{signal}: merged");
        check(signal, &snap.segments[0].path);
        rt.block_on(engine.shutdown()).unwrap();
    }
}
