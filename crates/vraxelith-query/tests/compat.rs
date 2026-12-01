//! Storage-format compatibility with databases written by older commits
//! (PLAN step 4, `docs/compatibility.md`). The fixtures under
//! `tests/fixtures/compat/` and their row dumps were produced by
//! `scripts/compat.sh`, which also checks rollback with the old build itself.
//!
//! * `v2-aa1cc07`: table schema version 2, the current version. The current
//!   build must read exactly the rows the old build wrote, and keep working
//!   on that directory.
//! * `v1-4f3fb7b`: table schema version 1, before milestone 3B. The current
//!   build must refuse it and leave it byte-identical.
//! * `v2-ceb07b3`: the last manifest format 1 (no `wal_required`; RISKS
//!   R-37). The current build adopts it (format 2, `wal_required = true`)
//!   and reads the same rows; once upgraded, a lost `wal/` is refused.
//!
//! Metrics segments written before the sorting-columns fix declare their
//! Parquet sort key by top-level Arrow position instead of leaf-column
//! position, so the declaration names other columns. The reader ignores the
//! declaration: those files read exactly as before, and segments the
//! current build writes declare the contract.

use std::path::{Path, PathBuf};

use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use vraxelith_model::Signal;
use vraxelith_query::{QueryConfig, QueryEngine};
use vraxelith_storage::{Engine, EngineConfig, Error, StreamKey};

const TENANT: &str = "compat";

/// The generator's queries; `queries_are_the_generators` keeps them equal.
const QUERIES: [(&str, &str); 3] = [
    (
        "logs",
        "SELECT timestamp, service_name, severity_number, severity_text, body, trace_id, span_id FROM logs ORDER BY timestamp, service_name, body, trace_id, span_id",
    ),
    (
        "spans",
        "SELECT trace_id, span_id, parent_span_id, name, kind, start_time, end_time, duration_ns, status_code, service_name FROM spans ORDER BY trace_id, span_id",
    ),
    (
        "metrics",
        "SELECT metric_name, metric_type, service_name, timestamp, value_double, value_int, \"count\", \"sum\" FROM metrics ORDER BY metric_name, service_name, timestamp, value_double, value_int, \"count\", \"sum\"",
    ),
];

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/compat")
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &dst);
        } else {
            std::fs::copy(e.path(), dst).unwrap();
        }
    }
}

/// Every file under `dir` with its contents, in path order.
fn tree(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                let bytes = std::fs::read(&p).unwrap();
                out.push((p.strip_prefix(dir).unwrap().to_path_buf(), bytes));
            }
        }
    }
    out.sort();
    out
}

/// The rows of every table, formatted exactly as `compat_fixture dump`.
async fn dump(engine: &std::sync::Arc<Engine>) -> String {
    let q = QueryEngine::new(engine.clone(), QueryConfig::default());
    let mut out = String::new();
    for (table, sql) in QUERIES {
        let batches = q.sql(TENANT, sql).await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        out.push_str(&format!("## {table}: {rows} rows\n"));
        out.push_str(&format!(
            "{}\n",
            arrow::util::pretty::pretty_format_batches(&batches).unwrap()
        ));
    }
    out
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

#[test]
fn queries_are_the_generators() {
    let src = include_str!("../../vraxelith-bench/examples/compat_fixture.rs");
    // Join the generator's continued string literals and unescape quotes.
    let mut joined = String::new();
    for l in src.lines() {
        // A trailing backslash continues the literal and Rust drops the next
        // line's leading whitespace; trimming every line is equivalent here.
        let l = l.trim_start();
        if let Some(head) = l.strip_suffix('\\') {
            joined.push_str(head);
            continue;
        }
        joined.push_str(l);
        joined.push('\n');
    }
    let joined = joined.replace("\\\"", "\"");
    for (table, sql) in QUERIES {
        assert!(
            joined.contains(sql),
            "{table} query differs from the generator"
        );
    }
}

/// The sort key a segment declares, resolved to physical column paths.
fn declared_sort(path: &Path) -> Vec<String> {
    let r = SerializedFileReader::new(std::fs::File::open(path).unwrap()).unwrap();
    let md = r.metadata();
    let leaves = md.file_metadata().schema_descr();
    md.row_group(0)
        .sorting_columns()
        .expect("sorting_columns declared")
        .iter()
        .map(|c| leaves.column(c.column_idx as usize).path().string())
        .collect()
}

fn contract(signal: Signal) -> Vec<String> {
    signal
        .sort_columns()
        .iter()
        .map(|c| c.to_string())
        .collect()
}

#[test]
fn current_build_reads_a_schema_v2_database_written_by_aa1cc07() {
    let expected = std::fs::read_to_string(fixtures().join("v2-aa1cc07.rows.txt")).unwrap();
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("db");
    copy_dir(&fixtures().join("v2-aa1cc07"), &dir);
    // aa1cc07 wrote version 1 watermark slots, which do not record the start
    // of the log (RISKS R-37); the first open adopts it and writes version 2.
    let slot_magics = |dir: &Path| {
        let b = std::fs::read(dir.join("wal/SYNCED")).unwrap();
        [b[0..8].to_vec(), b[4096..4104].to_vec()]
    };
    assert!(!slot_magics(&dir).iter().any(|m| m == b"VRXSYNC2"));
    let rt = rt();
    rt.block_on(async {
        let (engine, info) = Engine::open(EngineConfig::new(&dir)).await.unwrap();
        assert!(slot_magics(&dir).iter().any(|m| m == b"VRXSYNC2"));
        assert!(info.segments > 0, "fixture has flushed segments");
        assert!(
            info.wal_records_replayed > 0,
            "fixture has WAL-only records"
        );
        // The old metrics segment declares the wrong sort key; it reads
        // exactly as written.
        let metrics = StreamKey::new(TENANT, Signal::Metrics);
        let old = engine.snapshot(&metrics).segments;
        assert!(!old.is_empty(), "fixture has a metrics segment");
        for s in &old {
            assert_ne!(declared_sort(&s.path), contract(Signal::Metrics));
        }
        assert_eq!(dump(&engine).await, expected);
        assert!(engine.verify().await.unwrap().errors.is_empty());
        let signals = [Signal::Logs, Signal::Traces, Signal::Metrics];
        let before: Vec<PathBuf> = signals
            .iter()
            .flat_map(|s| engine.snapshot(&StreamKey::new(TENANT, *s)).segments)
            .map(|h| h.path.clone())
            .collect();
        // The current build keeps working on the old directory: flush the
        // replayed records into new segments, then reopen.
        assert!(engine.flush(true).await.unwrap() > 0);
        // New segments declare the contract, beside the old ones.
        for signal in signals {
            let segs = engine.snapshot(&StreamKey::new(TENANT, signal)).segments;
            let new: Vec<_> = segs.iter().filter(|s| !before.contains(&s.path)).collect();
            assert!(!new.is_empty(), "{signal}: a segment written by this build");
            for s in new {
                assert_eq!(declared_sort(&s.path), contract(signal), "{signal}");
            }
        }
        engine.shutdown().await.unwrap();
    });
    rt.block_on(async {
        let (engine, info) = Engine::open(EngineConfig::new(&dir)).await.unwrap();
        assert_eq!(info.wal_records_replayed, 0);
        assert_eq!(dump(&engine).await, expected);
        assert!(engine.verify().await.unwrap().errors.is_empty());
    });
}

#[test]
fn current_build_refuses_a_schema_v1_database_written_by_4f3fb7b() {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("db");
    copy_dir(&fixtures().join("v1-4f3fb7b"), &dir);
    let before = tree(&dir);
    let r = rt().block_on(Engine::open(EngineConfig::new(&dir)));
    match r {
        Err(Error::IncompatibleSchema(m)) => assert!(m.contains("schema version 1"), "{m}"),
        Err(e) => panic!("expected IncompatibleSchema, got {e}"),
        Ok(_) => panic!("a schema version 1 database must be refused"),
    }
    assert!(tree(&dir) == before, "refused open changed the directory");
}

#[test]
fn current_build_adopts_a_manifest_format_1_database_written_by_ceb07b3() {
    let expected = std::fs::read_to_string(fixtures().join("v2-ceb07b3.rows.txt")).unwrap();
    let d = tempfile::tempdir().unwrap();
    let dir = d.path().join("db");
    copy_dir(&fixtures().join("v2-ceb07b3"), &dir);
    let envelope = |dir: &Path| -> serde_json::Value {
        serde_json::from_str(&std::fs::read_to_string(dir.join("MANIFEST")).unwrap()).unwrap()
    };
    assert_eq!(envelope(&dir)["format_version"], 1);
    let rt = rt();
    rt.block_on(async {
        let (engine, info) = Engine::open(EngineConfig::new(&dir)).await.unwrap();
        assert!(info.wal_required_published);
        assert!(
            info.wal_records_replayed > 0,
            "fixture has WAL-only records"
        );
        assert_eq!(dump(&engine).await, expected);
    });
    let env = envelope(&dir);
    assert_eq!(env["format_version"], 2);
    let body: serde_json::Value = serde_json::from_str(env["body"].as_str().unwrap()).unwrap();
    assert_eq!(body["wal_required"], true);
    // Upgraded with rows only in the WAL: losing wal/ is refused, nothing
    // changes, and no replacement WAL is created.
    std::fs::remove_dir_all(dir.join("wal")).unwrap();
    let before = tree(&dir);
    for _ in 0..2 {
        match rt.block_on(Engine::open(EngineConfig::new(&dir))) {
            Err(Error::Corruption(msg)) => assert!(msg.contains("uses a WAL"), "{msg}"),
            Err(e) => panic!("unexpected error {e}"),
            Ok(_) => panic!("opened an upgraded database without its WAL"),
        }
        assert_eq!(tree(&dir), before);
        assert!(!dir.join("wal").exists());
    }
}
