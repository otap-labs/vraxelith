//! Isolated probe (bench-results/2026-12-05-memory-baseline): memtable Arrow
//! buffers that a snapshot holds stay allocated after their flush. Compare
//! admission charges with the live heap, including after final release.
//!
//! In-process engine (production code, no background workers), a counting
//! global allocator in this binary. For each size, two fresh engines with
//! the same data: one flushed with no snapshot, one flushed while a
//! snapshot of the stream is held (then released). Reports accounted
//! memtable bytes and live heap at each step.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use std::time::Instant;

use anyhow::Result;
use serde_json::json;
use vraxelith_model::{Signal, synth};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest, StreamKey};

struct Counting;
static LIVE: AtomicI64 = AtomicI64::new(0);

// SAFETY: forwards to `System`; only counts requested bytes.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as i64, Relaxed);
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        LIVE.fetch_add(l.size() as i64, Relaxed);
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        LIVE.fetch_sub(l.size() as i64, Relaxed);
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, new: usize) -> *mut u8 {
        LIVE.fetch_add(new as i64 - l.size() as i64, Relaxed);
        unsafe { System.realloc(p, l, new) }
    }
}

#[global_allocator]
static A: Counting = Counting;

const SEC: u64 = 1_000_000_000;
const BASE: u64 = 1_764_000_000 * SEC;

fn live() -> i64 {
    LIVE.load(Relaxed)
}

// Also run this probe against engines predating retained-byte accounting.
fn charged(engine: &Engine) -> u64 {
    let stats = engine.stats();
    serde_json::to_value(&stats).unwrap()["memtable_charged_bytes"]
        .as_u64()
        .unwrap_or(stats.memtable_bytes)
}

async fn run(
    dir: &std::path::Path,
    requests: u64,
    hold_snapshot: bool,
) -> Result<serde_json::Value> {
    let _ = std::fs::remove_dir_all(dir);
    let (engine, _) = Engine::open(EngineConfig::new(dir)).await?;
    let key = StreamKey::new("t", Signal::Logs);
    let start = Instant::now();
    for i in 0..requests {
        let r = synth::logs_request(i, 1, 500, BASE, 60 * SEC);
        engine.ingest("t", OtlpRequest::Logs(r)).await?;
    }
    let ingest_us = start.elapsed().as_micros();
    let accounted_before = charged(&engine);
    let live_before = live();
    let snap = hold_snapshot.then(|| engine.snapshot(&key));
    let live_with_snapshot = live();
    let start = Instant::now();
    engine.flush(true).await?;
    let flush_us = start.elapsed().as_micros();
    let accounted_after_flush = charged(&engine);
    let live_after_flush = live();
    drop(snap);
    let live_after_release = live();
    let accounted_after_release = charged(&engine);
    engine.shutdown().await?;
    drop(engine);
    Ok(json!({
        "requests": requests, "rows": requests * 500, "hold_snapshot": hold_snapshot,
        "accounted_memtable_bytes_before_flush": accounted_before,
        "accounted_memtable_bytes_after_flush": accounted_after_flush,
        "accounted_memtable_bytes_after_release": accounted_after_release,
        "ingest_us": ingest_us, "flush_us": flush_us,
        "snapshot_struct_bytes": live_with_snapshot - live_before,
        "live_heap_drop_at_flush": live_with_snapshot - live_after_flush,
        "live_heap_drop_at_snapshot_release": live_after_flush - live_after_release,
        "live_heap_after_release_minus_before": live_after_release - live_before,
    }))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let dir = std::env::args()
        .nth(1)
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("snapshot-retention-probe"));
    for requests in [20u64, 80, 160] {
        for hold in [false, true] {
            println!("{}", run(&dir, requests, hold).await?);
        }
    }
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
