//! Run alone in its own test binary: heap observations include all threads.
use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use futures::StreamExt;
use vraxelith_model::{Signal, synth};
use vraxelith_query::{QueryConfig, QueryEngine, QueryError};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest, StreamKey};

struct Counting;
#[global_allocator]
static ALLOC: Counting = Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn add(bytes: usize) {
    let live = LIVE.fetch_add(bytes, Relaxed) + bytes;
    PEAK.fetch_max(live, Relaxed);
}

// SAFETY: identical allocations and layouts are forwarded to System.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() {
            add(layout.size());
        }
        p
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc_zeroed(layout) };
        if !p.is_null() {
            add(layout.size());
        }
        p
    }

    unsafe fn realloc(&self, p: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let p = unsafe { System.realloc(p, layout, size) };
        if !p.is_null() {
            if size >= layout.size() {
                add(size - layout.size());
            } else {
                LIVE.fetch_sub(layout.size() - size, Relaxed);
            }
        }
        p
    }

    unsafe fn dealloc(&self, p: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        unsafe { System.dealloc(p, layout) };
    }
}

const JOIN: &str = "SELECT a.body, b.body AS other FROM logs a
                    JOIN logs b ON a.severity_number = b.severity_number";
const SHARED: usize = 64 * 1024;

#[tokio::test]
async fn noisy_queries_can_exhaust_shared_capacity_before_quiet_arrives() {
    let d = tempfile::tempdir().unwrap();
    let mut cfg = EngineConfig::new(d.path());
    cfg.memtable_flush_bytes = 512 << 10;
    let (engine, _) = Engine::open(cfg).await.unwrap();
    let q = QueryEngine::new(
        engine.clone(),
        QueryConfig {
            memory_limit_bytes: 8 << 20,
            shared_memory_limit_bytes: SHARED,
            target_partitions: 1,
            batch_size: 128,
            ..Default::default()
        },
    );
    for tenant in ["noisy", "quiet"] {
        engine
            .ingest(
                tenant,
                OtlpRequest::Logs(synth::logs_request(
                    1,
                    1,
                    500,
                    1_700_000_000_000_000_000,
                    60_000_000_000,
                )),
            )
            .await
            .unwrap();
    }
    let input = engine.stats().memtable_charged_bytes;
    let key = StreamKey::new("noisy", Signal::Logs);
    let before = LIVE.load(Relaxed);
    let snapshot = engine.snapshot(&key);
    let metadata = LIVE.load(Relaxed) as i64 - before as i64;
    drop(snapshot);
    PEAK.store(LIVE.load(Relaxed), Relaxed);

    // Stop polling each hash join after one output batch. Its build side
    // stays reserved; no sleeps or guesses about when queries overlap.
    let mut held = Vec::new();
    for _ in 0..2 {
        let ctx = q.session("noisy").unwrap();
        let mut stream = ctx.sql(JOIN).await.unwrap().execute_stream().await.unwrap();
        let next = stream.next().await.unwrap().unwrap();
        assert_eq!(next.num_rows(), 128);
        held.push((ctx, stream));
    }
    let reservations: Vec<_> = held
        .iter()
        .map(|(c, _)| c.task_ctx().memory_pool().reserved())
        .collect();
    let total: usize = reservations.iter().sum();
    assert_eq!(q.memory().reserved_bytes, total);
    assert!(total > 0);
    assert!(total <= SHARED, "combined {total} > {SHARED}");
    let err = q.sql("quiet", JOIN).await.unwrap_err();
    eprintln!(
        "reservations={reservations:?} input={input} snapshot_metadata={metadata} live={} peak={} pool={:?} err={err}",
        LIVE.load(Relaxed),
        PEAK.load(Relaxed),
        q.memory()
    );
    assert!(err.to_string().contains("shared query memory"), "{err}");
    assert_eq!(q.memory().reserved_bytes, total);
    assert_eq!(engine.stats().memtable_charged_bytes, input);
    // A third tenant can still ingest and publish while both joins are live.
    assert_eq!(engine.flush(false).await.unwrap(), 0);
    let out = engine
        .ingest(
            "writer",
            OtlpRequest::Logs(synth::logs_request(
                3,
                1,
                2000,
                1_700_000_000_000_000_000,
                60_000_000_000,
            )),
        )
        .await
        .unwrap();
    assert_eq!(out.accepted, 2000);
    assert_eq!(engine.flush(false).await.unwrap(), 1);
    assert_eq!(engine.stats().segment_rows, 2000);
    assert_eq!(engine.stats().memtable_charged_bytes, input);
    assert_eq!(q.memory().reserved_bytes, total);
    // Cancel just one stream: quiet can now run alongside the other.
    drop(held.pop().unwrap());
    assert_eq!(q.memory().reserved_bytes, reservations[0]);
    let rows = q.sql("quiet", JOIN).await.unwrap();
    assert!(!rows.is_empty());
    assert_eq!(q.memory().reserved_bytes, reservations[0]);
    drop(held);
    assert_eq!(q.memory().reserved_bytes, 0);
    assert!(q.memory().peak_bytes <= SHARED);
    assert_eq!(q.memory().forced_overruns, 0);

    // Fail collection *after* the join obtained its reservation.
    let q = QueryEngine::new(
        engine,
        QueryConfig {
            max_result_rows: 1,
            ..q.config().clone()
        },
    );
    assert!(matches!(
        q.sql("quiet", JOIN).await,
        Err(QueryError::TooManyRows(1))
    ));
    assert!(q.memory().peak_bytes > 0);
    assert_eq!(q.memory().reserved_bytes, 0);
    let one = q.sql("quiet", &format!("{JOIN} LIMIT 1")).await.unwrap();
    assert_eq!(one[0].num_rows(), 1);
    assert_eq!(q.memory().reserved_bytes, 0);
}
