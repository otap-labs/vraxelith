//! Isolated probe (bench-results/2026-12-05-memory-baseline): reaching
//! `memtable_hard_limit_bytes` does not make anything due for flushing.
//!
//! In-process engine (production code) with background maintenance running
//! (`run_maintenance`, 1 s tick), scaled-down limits: a 64 MiB memtable
//! limit and a 48 MiB per-stream flush threshold. Two tenants each hold one
//! logs stream below the threshold while together they reach the limit.
//! The probe then retries both tenants every 500 ms for 10 s and records
//! refusals and flushes, then forces a flush. A control run fills one
//! stream only.

use std::time::{Duration, Instant};

use anyhow::Result;
use serde_json::json;
use vraxelith_model::synth;
use vraxelith_storage::{Engine, EngineConfig, Error, OtlpRequest};

const SEC: u64 = 1_000_000_000;
const BASE: u64 = 1_764_000_000 * SEC;
const MIB: usize = 1 << 20;

fn req(seed: u64) -> OtlpRequest {
    OtlpRequest::Logs(synth::logs_request(seed, 1, 500, BASE, 60 * SEC))
}

async fn run(dir: &std::path::Path, tenants: &[&str]) -> Result<serde_json::Value> {
    let _ = std::fs::remove_dir_all(dir);
    let mut cfg = EngineConfig::new(dir);
    cfg.memtable_hard_limit_bytes = 64 * MIB;
    cfg.memtable_flush_bytes = 48 * MIB;
    let (engine, _) = Engine::open(cfg).await?;
    let maint = tokio::spawn(engine.clone().run_maintenance(Duration::from_secs(1)));
    // Fill: each tenant up to 40 MiB of its own (below the 48 MiB threshold),
    // round robin, until the first refusal.
    let mut seed = 0u64;
    let mut first_refusal = None;
    let mut own = vec![0usize; tenants.len()];
    'fill: for _ in 0..10_000 {
        for (i, t) in tenants.iter().enumerate() {
            if own[i] >= 40 * MIB {
                continue;
            }
            let before = engine.stats().memtable_bytes as usize;
            match engine.ingest(t, req(seed)).await {
                Ok(_) => own[i] += engine.stats().memtable_bytes as usize - before,
                Err(Error::ResourceExhausted(_)) => {
                    first_refusal = Some(*t);
                    break 'fill;
                }
                Err(e) => return Err(e.into()),
            }
            seed += 1;
        }
        if own.iter().all(|&b| b >= 40 * MIB) {
            break;
        }
    }
    let filled = engine.stats();
    // Retry every 500 ms for 10 s with maintenance running.
    let t0 = Instant::now();
    let (mut tries, mut refused) = (0, 0);
    while t0.elapsed() < Duration::from_secs(10) {
        for t in tenants {
            tries += 1;
            match engine.ingest(t, req(seed)).await {
                Ok(_) => {}
                Err(Error::ResourceExhausted(_)) => refused += 1,
                Err(e) => return Err(e.into()),
            }
            seed += 1;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let after_wait = engine.stats();
    let forced = engine.flush(true).await?;
    let admitted_after_force = engine.ingest(tenants[0], req(seed)).await.is_ok();
    engine.shutdown().await?;
    let _ = maint.await;
    drop(engine);
    Ok(json!({
        "tenants": tenants, "limit_mib": 64, "flush_threshold_mib": 48,
        "own_bytes_mib": own.iter().map(|b| *b as f64 / MIB as f64).collect::<Vec<_>>(),
        "first_refusal_tenant": first_refusal,
        "accounted_at_fill_mib": filled.memtable_bytes as f64 / MIB as f64,
        "flushes_at_fill": filled.flushes,
        "retries_10s": tries, "refused_10s": refused,
        "flushes_after_10s": after_wait.flushes,
        "accounted_after_10s_mib": after_wait.memtable_bytes as f64 / MIB as f64,
        "forced_flush_memtables": forced, "admitted_after_forced_flush": admitted_after_force,
    }))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let dir = std::env::args()
        .nth(1)
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("pressure-flush-probe"));
    println!("{}", run(&dir, &["a", "b"]).await?);
    println!("{}", run(&dir, &["a"]).await?);
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
