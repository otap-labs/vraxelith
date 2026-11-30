//! Recovery memory probe: WAL replay at startup with an unflushed backlog.
//!
//! - `gen`: write a fixture through the normal ingest path (durable
//!   acknowledgements, `wal_sync = always`): a flushed prefix, then a backlog
//!   left only in the WAL (the process exits without a final flush). Logs
//!   requests mix validity: a large encoded request (rejected records with
//!   big bodies, invalid trace id length) of which only a few rows are
//!   accepted. Spans are a second stream. Every fifth request is ingested
//!   twice (duplicate rows).
//! - `inspect`: read-only; the WAL records that require replay (after each
//!   stream's flush checkpoint) and their encoded bytes.
//! - `open`: open the fixture (run on a copy) in a fresh process and report
//!   recovery time, peak live heap (counting allocator), peak RSS
//!   (`VmHWM`), `RecoveryInfo` and the rows recovered per stream.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Instant;

use anyhow::Context;
use clap::{Parser, Subcommand};
use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
use vraxelith_model::{Signal, synth};
use vraxelith_storage::{Engine, EngineConfig, Manifest, OtlpRequest, StreamKey};

struct Counting;
static LIVE: AtomicI64 = AtomicI64::new(0);
static PEAK: AtomicI64 = AtomicI64::new(0);

fn grow(n: i64) {
    let now = LIVE.fetch_add(n, Relaxed) + n;
    PEAK.fetch_max(now, Relaxed);
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(l) };
        if !p.is_null() {
            grow(l.size() as i64);
        }
        p
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(l) };
        if !p.is_null() {
            grow(l.size() as i64);
        }
        p
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        unsafe { System.dealloc(p, l) };
        LIVE.fetch_sub(l.size() as i64, Relaxed);
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        let q = unsafe { System.realloc(p, l, n) };
        if !q.is_null() {
            grow(n as i64 - l.size() as i64);
        }
        q
    }
}

#[global_allocator]
static ALLOC: Counting = Counting;

const BASE: u64 = 1_700_000_000_000_000_000;
const MIB: f64 = 1024.0 * 1024.0;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    Gen {
        #[arg(long)]
        dir: PathBuf,
        /// Requests per stream in the backlog (left in the WAL).
        #[arg(long)]
        requests: u64,
        /// Requests per stream flushed before the backlog.
        #[arg(long, default_value_t = 10)]
        flushed: u64,
        /// Rejected log records per logs request, and their body size.
        #[arg(long, default_value_t = 2000)]
        rejected: usize,
        #[arg(long, default_value_t = 1000)]
        body_bytes: usize,
        /// Accepted log records per logs request.
        #[arg(long, default_value_t = 200)]
        accepted: usize,
    },
    Inspect {
        #[arg(long)]
        dir: PathBuf,
    },
    Open {
        #[arg(long)]
        dir: PathBuf,
    },
}

/// The same engine configuration for generation and recovery.
fn config(dir: &Path) -> EngineConfig {
    let mut c = EngineConfig::new(dir);
    c.memtable_hard_limit_bytes = 256 << 20;
    c
}

fn logs_request(
    seed: u64,
    rejected: usize,
    body_bytes: usize,
    accepted: usize,
) -> opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest {
    let mut r = synth::logs_request(seed, 1, accepted, BASE + seed * 1_000_000, 1_000_000);
    let sl = &mut r.resource_logs[0].scope_logs[0];
    let template = sl.log_records[0].clone();
    let body = "r".repeat(body_bytes);
    for _ in 0..rejected {
        let mut lr = template.clone();
        lr.trace_id = vec![7; 3];
        lr.body = Some(AnyValue {
            value: Some(Value::StringValue(body.clone())),
        });
        sl.log_records.push(lr);
    }
    r
}

fn rows(engine: &Engine, key: &StreamKey) -> u64 {
    let s = engine.snapshot(key);
    s.mem.iter().map(|b| b.num_rows() as u64).sum::<u64>()
        + s.segments.iter().map(|h| h.meta.rows).sum::<u64>()
}

fn vm_hwm_mb() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
        })
        .map_or(0.0, |kb| kb / 1024.0)
}

fn keys() -> [StreamKey; 2] {
    [
        StreamKey::new("t", Signal::Logs),
        StreamKey::new("t", Signal::Traces),
    ]
}

fn main() -> anyhow::Result<()> {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    match Args::parse().cmd {
        Cmd::Gen {
            dir,
            requests,
            flushed,
            rejected,
            body_bytes,
            accepted,
        } => {
            anyhow::ensure!(!dir.exists(), "{} exists", dir.display());
            let (engine, _) = rt.block_on(Engine::open(config(&dir)))?;
            let mut expected: BTreeMap<String, u64> = BTreeMap::new();
            let mut acked_requests = 0u64;
            rt.block_on(async {
                for i in 0..flushed + requests {
                    let copies = if i % 5 == 4 { 2 } else { 1 };
                    for _ in 0..copies {
                        let r = logs_request(i, rejected, body_bytes, accepted);
                        let o = engine.ingest("t", OtlpRequest::Logs(r)).await?;
                        *expected.entry("logs".into()).or_default() += o.accepted;
                        let (r, _) =
                            synth::traces_request(i, 10, 3, BASE + i * 1_000_000, 1_000_000);
                        let o = engine.ingest("t", OtlpRequest::Traces(r)).await?;
                        *expected.entry("spans".into()).or_default() += o.accepted;
                        acked_requests += 2;
                    }
                    if i + 1 == flushed {
                        engine.flush(true).await?;
                    }
                }
                anyhow::Ok(())
            })?;
            let out = serde_json::json!({
                "requests_acknowledged": acked_requests,
                "expected_rows": expected,
                "rejected_per_logs_request": rejected,
                "body_bytes": body_bytes,
                "accepted_per_logs_request": accepted,
            });
            std::fs::write(dir.join("expected.json"), out.to_string())?;
            println!("{out}");
            // Stop without a final flush (acknowledged records are durable).
            std::process::exit(0);
        }
        Cmd::Inspect { dir } => {
            let m = Manifest::load(&dir)?.context("no MANIFEST")?;
            let flushed: BTreeMap<StreamKey, u64> = m
                .streams
                .values()
                .filter_map(|e| e.key.clone().map(|k| (k, e.state.flushed_seq)))
                .collect();
            let wal = dir.join("wal");
            let (mut need, mut need_bytes, mut skip, mut skip_bytes, mut largest) =
                (0u64, 0u64, 0u64, 0u64, 0u64);
            let bases = vraxelith_wal::segment_bases(&wal)?;
            let mut wal_file_bytes = 0;
            for &b in &bases {
                let p = wal.join(vraxelith_wal::segment_file_name(b));
                wal_file_bytes += std::fs::metadata(&p)?.len();
                vraxelith_wal::scan_segment(&p, 64 << 20, |rec| {
                    let len = rec.payload.len() as u64;
                    let pl =
                        vraxelith_storage::payload::IngestPayload::decode(rec.kind, rec.payload)
                            .expect("payload");
                    let key = StreamKey::new(pl.tenant, pl.signal);
                    if rec.seq <= flushed.get(&key).copied().unwrap_or(0) {
                        skip += 1;
                        skip_bytes += len;
                    } else {
                        need += 1;
                        need_bytes += len;
                        largest = largest.max(len);
                    }
                    Ok(())
                })?;
            }
            println!(
                "{}",
                serde_json::json!({
                    "wal_segments": bases.len(),
                    "wal_file_mb": wal_file_bytes as f64 / MIB,
                    "records_requiring_replay": need,
                    "encoded_mb_requiring_replay": need_bytes as f64 / MIB,
                    "largest_record_mb": largest as f64 / MIB,
                    "records_already_flushed": skip,
                    "encoded_mb_already_flushed": skip_bytes as f64 / MIB,
                })
            );
        }
        Cmd::Open { dir } => {
            let expected: serde_json::Value =
                serde_json::from_slice(&std::fs::read(dir.join("expected.json"))?)?;
            PEAK.store(LIVE.load(Relaxed), Relaxed);
            let base_live = LIVE.load(Relaxed);
            let t = Instant::now();
            let (engine, info) = rt.block_on(Engine::open(config(&dir)))?;
            let secs = t.elapsed().as_secs_f64();
            let peak = PEAK.load(Relaxed) - base_live;
            let [logs, spans] = keys();
            let got =
                serde_json::json!({"logs": rows(&engine, &logs), "spans": rows(&engine, &spans)});
            println!(
                "{}",
                serde_json::json!({
                    "recovery_seconds": secs,
                    "peak_live_heap_mb": peak as f64 / MIB,
                    "peak_rss_mb": vm_hwm_mb(),
                    "replay_peak_payload_mb": info.replay_peak_payload_bytes as f64 / MIB,
                    "wal_records_replayed": info.wal_records_replayed,
                    "wal_records_skipped": info.wal_records_skipped,
                    "recovery_flushes": info.recovery_flushes,
                    "rows_recovered": got,
                    "rows_expected": expected["expected_rows"],
                    "rows_match": got == expected["expected_rows"],
                })
            );
            // No shutdown: a clean shutdown would flush (the fixture copy is
            // discarded anyway).
            std::process::exit(0);
        }
    }
    Ok(())
}
