//! Storage-format compatibility fixtures (PLAN step 4, `scripts/compat.sh`).
//!
//! The same source is compiled against an older commit (copied into that
//! commit's `vraxelith-bench/examples/`) and against the current tree, so it
//! uses only APIs every supported commit has.
//!
//! ```text
//! compat_fixture write DIR   write a small database: flushed segments for
//!                            logs, spans and metrics, then more records of
//!                            each signal left only in the WAL
//! compat_fixture dump DIR    open DIR and print every row (SQL, fixed order)
//! compat_fixture open DIR    open DIR and report the result (exit 1 on error)
//! ```
//!
//! `dump` and `open` never call `shutdown`, so they do not flush: replayed
//! WAL records stay in the WAL.

use std::path::PathBuf;

use anyhow::{Context, Result, bail};
use vraxelith_model::synth;
use vraxelith_query::{QueryConfig, QueryEngine};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest};

const TENANT: &str = "compat";
/// 2026-01-01T00:00:00Z.
const BASE: u64 = 1_767_225_600_000_000_000;
const MIN: u64 = 60_000_000_000;

/// Columns present, with the same meaning, in every table schema version.
/// `series_id` is excluded: its definition changed in schema version 2.
const QUERIES: [(&str, &str); 3] = [
    (
        "logs",
        "SELECT timestamp, service_name, severity_number, severity_text, body, trace_id, span_id \
         FROM logs ORDER BY timestamp, service_name, body, trace_id, span_id",
    ),
    (
        "spans",
        "SELECT trace_id, span_id, parent_span_id, name, kind, start_time, end_time, duration_ns, \
         status_code, service_name FROM spans ORDER BY trace_id, span_id",
    ),
    (
        "metrics",
        "SELECT metric_name, metric_type, service_name, timestamp, value_double, value_int, \
         \"count\", \"sum\" FROM metrics ORDER BY metric_name, service_name, timestamp, \
         value_double, value_int, \"count\", \"sum\"",
    ),
];

async fn write(dir: &PathBuf) -> Result<()> {
    if dir.exists() {
        bail!("{} already exists", dir.display());
    }
    let (engine, _) = Engine::open(EngineConfig::new(dir)).await?;
    let batch = |seed: u64, at: u64| {
        let (traces, _) = synth::traces_request(seed + 1, 4, 3, BASE + at, MIN);
        [
            OtlpRequest::Logs(synth::logs_request(seed, 2, 5, BASE + at, MIN)),
            OtlpRequest::Traces(traces),
            OtlpRequest::Metrics(synth::metrics_request(
                seed + 2,
                1,
                3,
                BASE + at,
                15_000_000_000,
            )),
        ]
    };
    for r in batch(10, 0) {
        engine.ingest(TENANT, r).await?;
    }
    let segments = engine.flush(true).await?;
    for r in batch(20, 5 * MIN) {
        engine.ingest(TENANT, r).await?;
    }
    // Dropped without shutdown: the second batch stays in the WAL only.
    drop(engine);
    println!(
        "wrote {} ({segments} segments, second batch in the WAL)",
        dir.display()
    );
    Ok(())
}

async fn dump(dir: &PathBuf) -> Result<()> {
    let (engine, _) = Engine::open(EngineConfig::new(dir)).await?;
    let q = QueryEngine::new(engine.clone(), QueryConfig::default());
    for (table, sql) in QUERIES {
        let batches = q
            .sql(TENANT, sql)
            .await
            .with_context(|| table.to_string())?;
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        println!("## {table}: {rows} rows");
        println!("{}", arrow::util::pretty::pretty_format_batches(&batches)?);
    }
    Ok(())
}

async fn open(dir: &PathBuf) -> Result<()> {
    let (_engine, info) = Engine::open(EngineConfig::new(dir)).await?;
    println!(
        "opened: {} segments, {} WAL records replayed",
        info.segments, info.wal_records_replayed
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let (Some(cmd), Some(dir)) = (args.next(), args.next()) else {
        bail!("usage: compat_fixture write|dump|open DIR");
    };
    let dir = PathBuf::from(dir);
    match cmd.as_str() {
        "write" => write(&dir).await,
        "dump" => dump(&dir).await,
        "open" => open(&dir).await,
        _ => bail!("unknown command {cmd}"),
    }
}
