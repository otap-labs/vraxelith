//! Maintenance after compaction: the optional pre-trim flush and
//! `malloc_trim` (`CompactionOptions::malloc_trim`, Linux with glibc).
//!
//! A memtable is made due *during* compaction deterministically: a callback
//! on the `compaction-before-write` failpoint, which runs inside the merge
//! while the manifest lock is held, ingests rows until a memtable freezes.
//! Callbacks on `maintenance-pre-trim-flush` and
//! `maintenance-before-malloc-trim` record what happened before the trim.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};

use common::{Model, config};
use vraxelith_model::{Signal, convert_logs, synth};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest, StreamKey};

const BASE: u64 = 1_700_000_000_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn key() -> StreamKey {
    StreamKey::new("t", Signal::Logs)
}

/// An engine with `segments` flushed logs segments in one partition
/// (`min_segments` of them make one merge).
fn engine_with_segments(
    rt: &tokio::runtime::Runtime,
    cfg: EngineConfig,
    segments: u64,
    model: &mut Model,
) -> Arc<Engine> {
    let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
    rt.block_on(async {
        for i in 0..segments {
            let r = synth::logs_request(i, 1, 20, BASE, 10_000_000_000);
            model.add(&key(), &convert_logs(&r, 0).unwrap().batch);
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            engine.flush(true).await.unwrap();
        }
    });
    engine
}

/// Make a memtable due while the merge runs: ingest (from the merge's
/// blocking thread) until buffered bytes reach the flush threshold, once.
fn make_due_during_compaction(
    rt: &tokio::runtime::Runtime,
    engine: &Arc<Engine>,
    flush_bytes: usize,
    model: &Arc<std::sync::Mutex<Model>>,
) {
    let (h, e, m) = (rt.handle().clone(), engine.clone(), model.clone());
    let done = AtomicBool::new(false);
    fail::cfg_callback("compaction-before-write", move || {
        if done.swap(true, SeqCst) {
            return;
        }
        let mut seed = 1_000;
        while e.stats().memtable_bytes < flush_bytes as u64 {
            seed += 1;
            let r = synth::logs_request(seed, 1, 50, BASE, 10_000_000_000);
            m.lock()
                .unwrap()
                .add(&key(), &convert_logs(&r, 0).unwrap().batch);
            h.block_on(e.ingest("t", OtlpRequest::Logs(r))).unwrap();
        }
    })
    .unwrap();
}

/// Counts pre-trim flush passes; records, when the trim starts, how many
/// bytes are buffered and how many flushes have completed.
struct Observed {
    pre_trim_flushes: Arc<AtomicU64>,
    mem_at_trim: Arc<AtomicU64>,
    flushes_at_trim: Arc<AtomicU64>,
}

fn observe(engine: &Arc<Engine>) -> Observed {
    let o = Observed {
        pre_trim_flushes: Arc::default(),
        mem_at_trim: Arc::new(AtomicU64::new(u64::MAX)),
        flushes_at_trim: Arc::new(AtomicU64::new(u64::MAX)),
    };
    let c = o.pre_trim_flushes.clone();
    fail::cfg_callback("maintenance-pre-trim-flush", move || {
        c.fetch_add(1, SeqCst);
    })
    .unwrap();
    let (e, mem, fl) = (
        engine.clone(),
        o.mem_at_trim.clone(),
        o.flushes_at_trim.clone(),
    );
    fail::cfg_callback("maintenance-before-malloc-trim", move || {
        let st = e.stats();
        mem.store(st.memtable_bytes, SeqCst);
        fl.store(st.flushes, SeqCst);
    })
    .unwrap();
    o
}

fn teardown() {
    for fp in [
        "compaction-before-write",
        "maintenance-pre-trim-flush",
        "maintenance-before-malloc-trim",
        "segment-before-sync",
        "manifest-before-rename",
    ] {
        fail::remove(fp);
    }
}

/// With trimming disabled, a round that merged neither flushes early nor
/// trims: a memtable that became due during the round waits for the next
/// maintenance pass, as before.
#[test]
fn disabled_trim_neither_flushes_early_nor_trims() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut cfg = config(d.path());
    cfg.compaction.malloc_trim = false;
    let mut model = Model::default();
    let engine = engine_with_segments(&rt, cfg.clone(), 3, &mut model);
    let model = Arc::new(std::sync::Mutex::new(model));
    make_due_during_compaction(&rt, &engine, cfg.memtable_flush_bytes, &model);
    let o = observe(&engine);
    let flushes = engine.stats().flushes;
    assert!(rt.block_on(engine.maintenance_pass()));
    let st = engine.stats();
    assert_eq!(st.compactions, 1);
    assert_eq!(st.malloc_trims, 0);
    assert_eq!(o.pre_trim_flushes.load(SeqCst), 0);
    assert_eq!(st.flushes, flushes, "no flush after the round");
    assert!(st.memtable_bytes >= cfg.memtable_flush_bytes as u64);
    // The next pass flushes it.
    assert!(rt.block_on(engine.maintenance_pass()));
    assert!(engine.stats().flushes > flushes);
    teardown();
    model.lock().unwrap().check(&engine);
    scenario.teardown();
}

/// A round with no merge trims nothing and runs no extra flush.
#[test]
fn a_round_without_a_merge_does_not_trim() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let cfg = config(d.path());
    let mut model = Model::default();
    // Fewer segments than min_segments: nothing to merge.
    let engine = engine_with_segments(&rt, cfg, 1, &mut model);
    let o = observe(&engine);
    assert!(rt.block_on(engine.maintenance_pass()));
    let st = engine.stats();
    assert_eq!(st.compactions, 0);
    assert_eq!(st.malloc_trims, 0);
    assert_eq!(o.pre_trim_flushes.load(SeqCst), 0);
    teardown();
    model.check(&engine);
    scenario.teardown();
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod trim_enabled {
    use super::*;

    /// A memtable that became due during the round is flushed before the
    /// trim starts. Fails if the pre-trim flush is removed: the trim would
    /// then start with the memtable still buffered.
    #[test]
    fn a_memtable_due_during_compaction_is_flushed_before_the_trim() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        assert!(cfg.compaction.malloc_trim, "on by default");
        let mut model = Model::default();
        let engine = engine_with_segments(&rt, cfg.clone(), 3, &mut model);
        let model = Arc::new(std::sync::Mutex::new(model));
        make_due_during_compaction(&rt, &engine, cfg.memtable_flush_bytes, &model);
        let o = observe(&engine);
        let flushes = engine.stats().flushes;
        assert!(rt.block_on(engine.maintenance_pass()));
        let st = engine.stats();
        assert_eq!(st.compactions, 1);
        assert_eq!(o.pre_trim_flushes.load(SeqCst), 1);
        assert_eq!(o.mem_at_trim.load(SeqCst), 0, "flushed before the trim");
        assert!(o.flushes_at_trim.load(SeqCst) > flushes);
        assert_eq!(st.malloc_trims, 1);
        assert!(st.malloc_trim_micros > 0);
        teardown();
        model.lock().unwrap().check(&engine);
        scenario.teardown();
    }

    /// When nothing became due during the round, the pre-trim flush pass is
    /// skipped and the trim runs.
    #[test]
    fn an_empty_pre_trim_flush_pass_is_skipped() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let mut model = Model::default();
        let engine = engine_with_segments(&rt, cfg, 3, &mut model);
        let o = observe(&engine);
        let flushes = engine.stats().flushes;
        assert!(rt.block_on(engine.maintenance_pass()));
        let st = engine.stats();
        assert_eq!(st.compactions, 1);
        assert_eq!(o.pre_trim_flushes.load(SeqCst), 0);
        assert_eq!(st.flushes, flushes);
        assert_eq!(st.malloc_trims, 1);
        teardown();
        model.check(&engine);
        scenario.teardown();
    }

    /// A retryable failure of the pre-trim flush keeps the memtable for the
    /// next pass, does not end the maintenance pass early (retention still
    /// runs), and the trim still runs.
    #[test]
    fn a_retryable_pre_trim_flush_failure_keeps_the_memtable() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let mut model = Model::default();
        let engine = engine_with_segments(&rt, cfg.clone(), 3, &mut model);
        let model = Arc::new(std::sync::Mutex::new(model));
        make_due_during_compaction(&rt, &engine, cfg.memtable_flush_bytes, &model);
        let o = observe(&engine);
        // The pre-trim flush's segment write fails (not fatal).
        let c = o.pre_trim_flushes.clone();
        fail::cfg_callback("maintenance-pre-trim-flush", move || {
            c.fetch_add(1, SeqCst);
            fail::cfg("segment-before-sync", "return").unwrap();
        })
        .unwrap();
        assert!(
            rt.block_on(engine.maintenance_pass()),
            "pass not ended early"
        );
        fail::remove("segment-before-sync");
        let st = engine.stats();
        assert_eq!(o.pre_trim_flushes.load(SeqCst), 1);
        assert!(st.fatal.is_none());
        assert!(o.mem_at_trim.load(SeqCst) >= cfg.memtable_flush_bytes as u64);
        assert_eq!(st.malloc_trims, 1);
        // Retried and published by the next pass.
        assert!(rt.block_on(engine.maintenance_pass()));
        assert_eq!(engine.stats().memtable_bytes, 0);
        teardown();
        model.lock().unwrap().check(&engine);
        scenario.teardown();
    }

    /// A fatal failure of the pre-trim flush makes the engine read-only, and
    /// the optional trim is skipped; acknowledged rows recover from the WAL.
    #[test]
    fn a_fatal_pre_trim_flush_skips_the_trim() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let mut model = Model::default();
        let engine = engine_with_segments(&rt, cfg.clone(), 3, &mut model);
        let model = Arc::new(std::sync::Mutex::new(model));
        make_due_during_compaction(&rt, &engine, cfg.memtable_flush_bytes, &model);
        let o = observe(&engine);
        let c = o.pre_trim_flushes.clone();
        fail::cfg_callback("maintenance-pre-trim-flush", move || {
            c.fetch_add(1, SeqCst);
            fail::cfg("manifest-before-rename", "return").unwrap();
        })
        .unwrap();
        rt.block_on(engine.maintenance_pass());
        fail::remove("manifest-before-rename");
        let st = engine.stats();
        assert_eq!(o.pre_trim_flushes.load(SeqCst), 1);
        assert!(st.fatal.is_some());
        assert_eq!(st.malloc_trims, 0, "trim skipped once read-only");
        teardown();
        drop(engine);
        let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
        model.lock().unwrap().check(&engine);
        scenario.teardown();
    }
}
