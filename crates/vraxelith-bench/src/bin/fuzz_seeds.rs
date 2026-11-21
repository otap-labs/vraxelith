//! Writes fuzz seeds produced by the real writers (PLAN step 3,
//! `docs/fuzzing.md`): `fuzz_seeds <out-dir>` creates `<out-dir>/<target>/`
//! for every cargo-fuzz target in `fuzz/`.
//!
//! A small engine ingests one request per signal (WAL segment and `SYNCED`
//! watermark), then flushes (manifest, Parquet segments, trace filters). The
//! OTLP and WAL-payload seeds are the same requests, encoded as the server
//! receives them and as the engine logs them.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use prost::Message;
use vraxelith_model::{Signal, synth};
use vraxelith_storage::payload::IngestPayload;
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest};

const BASE: u64 = 1_767_225_600_000_000_000;

fn requests() -> (
    ExportLogsServiceRequest,
    ExportTraceServiceRequest,
    ExportMetricsServiceRequest,
) {
    let logs = synth::logs_request(1, 1, 3, BASE, 1_000_000_000);
    let (traces, _) = synth::traces_request(2, 2, 2, BASE, 1_000_000_000);
    let metrics = synth::metrics_request(3, 1, 2, BASE, 15_000_000_000);
    (logs, traces, metrics)
}

fn put(out: &Path, target: &str, name: &str, bytes: &[u8]) -> Result<()> {
    let dir = out.join(target);
    fs::create_dir_all(&dir)?;
    fs::write(dir.join(name), bytes).with_context(|| format!("{target}/{name}"))
}

fn with_mode(mode: u8, bytes: &[u8]) -> Vec<u8> {
    let mut v = vec![mode];
    v.extend_from_slice(bytes);
    v
}

fn files_with_ext(root: &Path, ext: &str) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in fs::read_dir(&d)? {
            let p = e?.path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == ext) {
                out.push(p);
            }
        }
    }
    out.sort();
    Ok(out)
}

#[tokio::main]
async fn main() -> Result<()> {
    let out = PathBuf::from(
        std::env::args()
            .nth(1)
            .context("usage: fuzz_seeds <out-dir>")?,
    );
    let work = std::env::temp_dir().join(format!("vraxelith-fuzz-seeds-{}", std::process::id()));
    let _ = fs::remove_dir_all(&work);
    let (logs, traces, metrics) = requests();

    let (engine, _) = Engine::open(EngineConfig::new(&work)).await?;
    engine.ingest("t", OtlpRequest::Logs(logs.clone())).await?;
    engine
        .ingest("t", OtlpRequest::Traces(traces.clone()))
        .await?;
    engine
        .ingest("t", OtlpRequest::Metrics(metrics.clone()))
        .await?;

    // WAL files as the writer leaves them, before a flush can remove any.
    let wal = work.join("wal");
    let synced = fs::read(wal.join(vraxelith_wal::WATERMARK_FILE))?;
    let segments = files_with_ext(&wal, "wal")?;
    for (i, s) in segments.iter().enumerate() {
        let seg = fs::read(s)?;
        for mode in [0u8, 1] {
            put(
                &out,
                "wal_segment",
                &format!("segment{i}-mode{mode}"),
                &with_mode(mode, &seg),
            )?;
        }
        let mut both = synced.clone();
        both.extend_from_slice(&seg);
        put(
            &out,
            "wal_recovery",
            &format!("synced-segment{i}"),
            &with_mode(3, &both),
        )?;
        put(
            &out,
            "wal_recovery",
            &format!("segment{i}-without-synced"),
            &with_mode(1, &seg),
        )?;
    }
    for mode in [0u8, 1] {
        put(
            &out,
            "wal_watermark",
            &format!("synced-mode{mode}"),
            &with_mode(mode, &synced),
        )?;
    }

    engine.flush(true).await?;
    let manifest = fs::read(work.join("MANIFEST"))?;
    for mode in [0u8, 1] {
        put(
            &out,
            "manifest",
            &format!("manifest-mode{mode}"),
            &with_mode(mode, &manifest),
        )?;
    }
    for (i, p) in files_with_ext(&work.join("segments"), "parquet")?
        .iter()
        .enumerate()
    {
        put(
            &out,
            "segment_parquet",
            &format!("segment{i}"),
            &fs::read(p)?,
        )?;
    }
    for (i, p) in files_with_ext(&work.join("segments"), "tfilter")?
        .iter()
        .enumerate()
    {
        put(&out, "trace_filter", &format!("filter{i}"), &fs::read(p)?)?;
    }
    engine.shutdown().await?;
    drop(engine);

    let encoded = [
        (Signal::Logs, logs.encode_to_vec(), "otlp_logs"),
        (Signal::Traces, traces.encode_to_vec(), "otlp_traces"),
        (Signal::Metrics, metrics.encode_to_vec(), "otlp_metrics"),
    ];
    for (signal, request, target) in encoded {
        put(&out, target, "request", &request)?;
        let payload = IngestPayload {
            signal,
            tenant: "t".into(),
            ingest_ns: BASE as i64,
            request: request.into(),
        }
        .encode();
        put(
            &out,
            "wal_payload",
            signal.table_name(),
            &with_mode(signal.as_u8(), &payload),
        )?;
    }
    fs::remove_dir_all(&work)?;
    println!("seeds written to {}", out.display());
    Ok(())
}
