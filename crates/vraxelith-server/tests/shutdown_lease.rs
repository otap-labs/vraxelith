//! A query snapshot retained across server shutdown. Compaction makes the
//! segments it references obsolete; an obsolete segment handle deletes its
//! files when dropped and holds the data-directory lock until then, even
//! after the engine itself is gone. `ServerHandle::shutdown()` must not
//! report success while that lock is still held. The Tokio runtime stays
//! alive throughout.

mod tls_common;

use std::time::{Duration, Instant};

use tls_common::*;
use vraxelith_model::{Signal, synth};
use vraxelith_storage::{OtlpRequest, StreamKey};

/// A server whose first flushed segment is referenced by a snapshot and has
/// been compacted away (obsolete). Returns the server, the snapshot, the
/// obsolete file's path and the rows ingested; no caller-owned engine clone
/// remains.
async fn obsolete_segment_retained(
    t: &Tls,
) -> (
    vraxelith_server::ServerHandle,
    vraxelith_storage::StreamSnapshot,
    std::path::PathBuf,
    u64,
) {
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let key = StreamKey::new("acme", Signal::Logs);
    let engine = server.engine().clone();
    let mut rows = 0u64;
    let mut snap = None;
    let min = t.config.engine_config().unwrap().compaction.min_segments as u64;
    for seed in 0..min {
        let r = synth::logs_request(seed, 1, 5, BASE + seed * 1_000_000_000, 1_000_000);
        rows += engine
            .ingest("acme", OtlpRequest::Logs(r))
            .await
            .unwrap()
            .accepted;
        engine.flush(true).await.unwrap();
        if seed == 0 {
            // References the first flushed segment.
            snap = Some(engine.snapshot(&key));
        }
    }
    let snap = snap.unwrap();
    let first = snap.segments[0].meta.id;
    let _ = engine.compact().await.unwrap();
    let t0 = Instant::now();
    while engine
        .snapshot(&key)
        .segments
        .iter()
        .any(|s| s.meta.id == first)
    {
        assert!(
            t0.elapsed() < WAIT,
            "the snapshot's segment was compacted away"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let path = snap.segments[0].path.clone();
    drop(engine);
    (server, snap, path, rows)
}

/// The snapshot is kept past the bounded wait: shutdown must not report
/// success (on the parent it did, while reopening failed with the
/// directory "in use"). Once the snapshot is released, its obsolete file is
/// deleted and the database reopens with every row.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retained_snapshot_of_compacted_segments_keeps_shutdown_from_succeeding() {
    let t = setup_plain("5s");
    let (server, snap, path, rows) = obsolete_segment_retained(&t).await;
    let result = tokio::time::timeout(Duration::from_secs(20), server.shutdown())
        .await
        .expect("shutdown returns");
    let shutdown = result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"));
    let while_held = reopen(&t).await;
    let file_while_held = path.exists();
    drop(snap);
    let file_after = path.exists();
    let after = reopen(&t).await;
    eprintln!(
        "observed: shutdown: {shutdown:?}; reopen while the snapshot is held: {while_held:?}; \
         obsolete file present: {file_while_held}, after release: {file_after}; \
         reopen after release: {after:?} (expected rows {rows})"
    );
    match &shutdown {
        Ok(()) => panic!("shutdown reported success with the directory locked: {while_held:?}"),
        Err(e) => assert!(e.contains("data directory lock is still held"), "{e}"),
    }
    assert!(while_held.is_err(), "the lock was indeed still held");
    assert!(
        file_while_held,
        "the obsolete file is kept while referenced"
    );
    assert!(!file_after, "the obsolete segment is deleted when released");
    assert_eq!(after, Ok(rows), "the database reopens with every row");
}

/// The snapshot is released while shutdown waits for the lock: shutdown
/// then succeeds, and only after the release, so a fresh engine opens the
/// directory immediately, with every row and without the obsolete file.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_succeeds_once_a_retained_snapshot_is_released() {
    let t = setup_plain("5s");
    let (server, snap, path, rows) = obsolete_segment_retained(&t).await;
    let released = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let r = released.clone();
    let holder = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(snap);
        r.store(true, std::sync::atomic::Ordering::SeqCst);
    });
    let result = tokio::time::timeout(Duration::from_secs(20), server.shutdown())
        .await
        .expect("shutdown returns");
    let released_first = released.load(std::sync::atomic::Ordering::SeqCst);
    let reopened = reopen(&t).await;
    holder.await.unwrap();
    eprintln!(
        "observed: shutdown: {:?}; snapshot released before it returned: {released_first}; \
         reopen: {reopened:?}; obsolete file present: {}",
        result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}")),
        path.exists()
    );
    result.expect("shutdown succeeds once the lock is released");
    assert!(released_first, "success came only after the release");
    assert_eq!(
        reopened,
        Ok(rows),
        "directory opens at once, with every row"
    );
    assert!(!path.exists());
}
