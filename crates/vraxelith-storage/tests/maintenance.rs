//! Background maintenance (`Engine::run_maintenance`): a flush worker and
//! a compaction worker, scheduled independently (design section 4.2), the
//! trim after a compaction round that merged
//! (`CompactionOptions::malloc_trim`, Linux with glibc), and shutdown.
//!
//! Every test runs the real workers; work is made due by ordinary ingest.
//! Failpoint callbacks observe or pause a merge (`compaction-before-write`)
//! or the trim (`maintenance-before-malloc-trim`, and the fallback trim's
//! `maintenance-before-fallback-trim`).

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::time::{Duration, Instant};

use common::{Model, config};
use vraxelith_model::{Signal, convert_logs, synth};
use vraxelith_storage::{Engine, EngineConfig, OtlpRequest, StreamKey, segment};

const BASE: u64 = 1_700_000_000_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn key(tenant: &str) -> StreamKey {
    StreamKey::new(tenant, Signal::Logs)
}

/// `groups` merge groups of `per_group` flushed segments for `tenant`, one
/// partition (two minutes apart) each, flushed explicitly before the
/// workers start.
fn segments(
    rt: &tokio::runtime::Runtime,
    engine: &Arc<Engine>,
    tenant: &str,
    groups: u64,
    per_group: u64,
    model: &mut Model,
) {
    rt.block_on(async {
        for g in 0..groups {
            for s in 0..per_group {
                let r = synth::logs_request(
                    g * 100 + s,
                    1,
                    20,
                    BASE + g * 120_000_000_000,
                    1_000_000_000,
                );
                model.add(&key(tenant), &convert_logs(&r, 0).unwrap().batch);
                engine.ingest(tenant, OtlpRequest::Logs(r)).await.unwrap();
                engine.flush(true).await.unwrap();
            }
        }
    });
}

/// Ingest one logs request of `rows` rows for `tenant` from a non-async
/// thread (a failpoint callback); returns its accounted bytes. Rows are
/// recorded once acknowledged; after shutdown began nothing is ingested.
fn ingest_blocking(
    h: &tokio::runtime::Handle,
    e: &Engine,
    m: &std::sync::Mutex<Model>,
    tenant: &str,
    seed: u64,
    rows: usize,
) -> u64 {
    let r = synth::logs_request(seed, 1, rows, BASE + 600_000_000_000, 1_000_000_000);
    let b = convert_logs(&r, 0).unwrap().batch;
    match h.block_on(e.ingest(tenant, OtlpRequest::Logs(r))) {
        Ok(_) => {
            m.lock().unwrap().add(&key(tenant), &b);
            segment::batch_bytes(&b) as u64
        }
        Err(vraxelith_storage::Error::ShuttingDown) => u64::MAX,
        Err(e) => panic!("ingest failed: {e}"),
    }
}

/// Ingest at least `bytes` accounted bytes for `tenant` (a memtable of it
/// froze if `bytes >= memtable_flush_bytes`). Counts what it ingests: a
/// concurrent flush drains buffered bytes.
fn ingest_bytes(
    h: &tokio::runtime::Handle,
    e: &Engine,
    m: &std::sync::Mutex<Model>,
    tenant: &str,
    seed: &mut u64,
    bytes: u64,
) {
    let mut added: u64 = 0;
    while added < bytes {
        *seed += 1;
        added = added.saturating_add(ingest_blocking(h, e, m, tenant, *seed, 50));
    }
}

fn wait_until(bound: Duration, mut f: impl FnMut() -> bool) -> bool {
    let t = Instant::now();
    while !f() {
        if t.elapsed() > bound {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    true
}

/// `shutdown()` returns within `bound`, and the workers have then exited
/// (`run_maintenance` returns at once).
fn stop(
    rt: &tokio::runtime::Runtime,
    engine: &Engine,
    maint: tokio::task::JoinHandle<()>,
    bound: Duration,
) {
    rt.block_on(async {
        tokio::time::timeout(bound, engine.shutdown())
            .await
            .expect("shutdown returns")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), maint)
            .await
            .expect("shutdown joined both workers")
            .unwrap();
    });
}

/// A failpoint callback that blocks until released (bounded), once.
#[derive(Clone)]
struct Gate {
    reached: Arc<AtomicBool>,
    released: Arc<AtomicBool>,
}

impl Gate {
    fn at(fp: &str, also: impl Fn() + Send + Sync + 'static) -> Gate {
        let g = Gate {
            reached: Arc::default(),
            released: Arc::default(),
        };
        let (r, rel) = (g.reached.clone(), g.released.clone());
        let first = AtomicBool::new(true);
        fail::cfg_callback(fp, move || {
            if first.swap(false, SeqCst) {
                also();
                r.store(true, SeqCst);
                wait_until(Duration::from_secs(20), || rel.load(SeqCst));
            }
        })
        .unwrap();
        g
    }
    fn wait_reached(&self) {
        assert!(
            wait_until(Duration::from_secs(10), || self.reached.load(SeqCst)),
            "failpoint not reached"
        );
    }
    fn release(&self) {
        self.released.store(true, SeqCst);
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.release();
    }
}

fn teardown() {
    for fp in [
        "compaction-before-write",
        "maintenance-before-malloc-trim",
        "maintenance-before-fallback-trim",
        "segment-before-sync",
    ] {
        fail::remove(fp);
    }
}

fn reopen_and_check(rt: &tokio::runtime::Runtime, cfg: EngineConfig, model: &Model) {
    let (engine, info) = rt.block_on(Engine::open(cfg)).unwrap();
    assert_eq!(info.orphan_files_removed, 0);
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
}

/// With trimming disabled, a round that merged never trims.
#[test]
fn disabled_trim_never_trims() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut cfg = config(d.path());
    cfg.compaction.malloc_trim = false;
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let mut model = Model::default();
    segments(&rt, &engine, "t", 1, 3, &mut model);
    let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(50)));
    assert!(wait_until(Duration::from_secs(10), || engine
        .stats()
        .compactions
        == 1));
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(engine.stats().malloc_trims, 0);
    stop(&rt, &engine, maint, Duration::from_secs(10));
    teardown();
    model.check(&engine);
    drop(engine);
    reopen_and_check(&rt, cfg, &model);
    scenario.teardown();
}

/// The fallback trim is on by default in the embedded engine config; zero
/// is refused at open (it would trim back to back while a round merges).
#[test]
fn the_fallback_is_on_by_default_and_zero_is_refused() {
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path());
    assert!(cfg.compaction.malloc_trim);
    assert_eq!(
        cfg.compaction.malloc_trim_fallback,
        Some(vraxelith_storage::DEFAULT_MALLOC_TRIM_FALLBACK)
    );
    assert_eq!(
        vraxelith_storage::DEFAULT_MALLOC_TRIM_FALLBACK,
        Duration::from_secs(10)
    );
    cfg.compaction.malloc_trim_fallback = Some(Duration::ZERO);
    match rt().block_on(Engine::open(cfg)) {
        Err(vraxelith_storage::Error::Config(m)) => assert!(m.contains("malloc_trim_fallback")),
        Err(e) => panic!("unexpected error: {e}"),
        Ok(_) => panic!("a zero fallback interval was accepted"),
    }
}

/// The master switch also disables the fallback: with trimming off, a merge
/// paused far beyond the fallback interval triggers no trim of either kind.
#[test]
fn disabled_trim_disables_the_fallback() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut cfg = config(d.path());
    cfg.compaction.malloc_trim = false;
    cfg.compaction.malloc_trim_fallback = Some(Duration::from_millis(20));
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let mut model = Model::default();
    segments(&rt, &engine, "t", 1, 3, &mut model);
    let merge = Gate::at("compaction-before-write", || {});
    let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(50)));
    merge.wait_reached();
    std::thread::sleep(Duration::from_millis(300));
    merge.release();
    assert!(wait_until(Duration::from_secs(10), || engine
        .stats()
        .compactions
        == 1));
    std::thread::sleep(Duration::from_millis(200));
    let st = engine.stats();
    assert_eq!((st.malloc_trims, st.malloc_trim_fallbacks), (0, 0));
    stop(&rt, &engine, maint, Duration::from_secs(10));
    teardown();
    model.check(&engine);
    scenario.teardown();
}

/// Rounds without a merge trim nothing.
#[test]
fn a_round_without_a_merge_does_not_trim() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let cfg = config(d.path());
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let mut model = Model::default();
    // Fewer segments than min_segments: nothing to merge.
    segments(&rt, &engine, "t", 1, 1, &mut model);
    let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(50)));
    assert!(wait_until(Duration::from_secs(10), || engine
        .stats()
        .compaction_rounds
        >= 3));
    let st = engine.stats();
    assert_eq!((st.compactions, st.malloc_trims), (0, 0));
    stop(&rt, &engine, maint, Duration::from_secs(10));
    teardown();
    model.check(&engine);
    scenario.teardown();
}

#[cfg(all(target_os = "linux", target_env = "gnu"))]
mod trim_enabled {
    use super::*;

    /// Round-end only (`malloc_trim_fallback = None`, the behaviour before
    /// the fallback, selected with "off" in the server config): a merge
    /// paused for 500 ms triggers no trim; the round's end trims once.
    #[test]
    fn without_the_fallback_only_the_round_end_trims() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.compaction.malloc_trim_fallback = None;
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 1, 3, &mut model);
        let merge = Gate::at("compaction-before-write", || {});
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(30)));
        merge.wait_reached();
        std::thread::sleep(Duration::from_millis(500));
        assert_eq!(engine.stats().malloc_trims, 0, "no trim inside the round");
        merge.release();
        assert!(wait_until(Duration::from_secs(10), || engine
            .stats()
            .malloc_trims
            == 1));
        let st = engine.stats();
        assert_eq!(
            (st.malloc_trim_fallbacks, st.malloc_trims_coalesced),
            (0, 0)
        );
        stop(&rt, &engine, maint, Duration::from_secs(10));
        teardown();
        model.check(&engine);
        scenario.teardown();
    }

    /// The trim starts only after the round has released `compaction_slot`
    /// and every merge reservation: while it is paused, an explicit
    /// `compact()` takes the slot at once. A memtable due by age (no size
    /// notification) that appeared during the merge is flushed while the
    /// trim is still paused: the trim does not delay it. Once that flush has
    /// published (it releases its own reservation before publishing),
    /// nothing is reserved while the trim is still paused. Checked only
    /// then: before, the flush may legitimately hold its reservation.
    #[test]
    fn the_trim_holds_nothing_and_does_not_delay_a_due_flush() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        assert!(cfg.compaction.malloc_trim, "on by default");
        // The round-end trim alone (the fallback has its own tests).
        cfg.compaction.malloc_trim_fallback = None;
        cfg.memtable_max_age = Duration::from_millis(1);
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 1, 3, &mut model);
        let model = Arc::new(std::sync::Mutex::new(model));
        // During the merge: a small write, due by age only.
        let (h, e, m) = (rt.handle().clone(), engine.clone(), model.clone());
        let at_merge = AtomicBool::new(true);
        fail::cfg_callback("compaction-before-write", move || {
            if at_merge.swap(false, SeqCst) {
                ingest_blocking(&h, &e, &m, "x", 1, 5);
            }
        })
        .unwrap();
        let trim = Gate::at("maintenance-before-malloc-trim", || {});
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(30)));
        trim.wait_reached();
        assert_eq!(engine.stats().compactions, 1);
        assert_eq!(
            rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), engine.compact()).await
            })
            .expect("compaction_slot is free during the trim")
            .unwrap(),
            0
        );
        assert!(
            wait_until(Duration::from_secs(5), || engine.stats().memtable_bytes
                == 0),
            "the due flush ran while the trim was paused"
        );
        let st = engine.stats();
        assert_eq!(st.maintenance_reserved_bytes, 0, "reservations released");
        assert_eq!(st.malloc_trims, 0, "trim still paused");
        trim.release();
        assert!(wait_until(Duration::from_secs(5), || engine
            .stats()
            .malloc_trims
            == 1));
        stop(&rt, &engine, maint, Duration::from_secs(10));
        teardown();
        let model = model.lock().unwrap().clone();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }

    /// The fallback trim (`malloc_trim_fallback`) fires while a merge is
    /// paused inside a round, before the round ends. While it is paused
    /// itself, it holds nothing the engine needs: ingest, an explicit flush
    /// (flush slot and publication lock) and `stats()` complete, and the
    /// paused merge, once released, finishes its round (compaction slot).
    /// That round's own trim is coalesced into the running fallback trim
    /// instead of overlapping or following it. Once the round has ended the
    /// fallback is disarmed: no further trim while idle. Shutdown joins all
    /// three workers.
    #[test]
    fn the_fallback_trims_during_a_paused_merge_and_holds_nothing() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.compaction.malloc_trim_fallback = Some(Duration::from_millis(200));
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 1, 3, &mut model);
        let model = Arc::new(std::sync::Mutex::new(model));
        let merge = Gate::at("compaction-before-write", || {});
        let fallback = Gate::at("maintenance-before-fallback-trim", || {});
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(30)));
        merge.wait_reached();
        fallback.wait_reached();
        let st = engine.stats();
        assert_eq!(
            (st.compactions, st.malloc_trims),
            (0, 0),
            "inside the merge"
        );
        ingest_blocking(rt.handle(), &engine, &model, "x", 1, 5);
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), engine.flush(true)).await
        })
        .expect("flush slot and publication lock are free during the trim")
        .unwrap();
        assert_eq!(engine.stats().memtable_bytes, 0);
        merge.release();
        assert!(
            wait_until(Duration::from_secs(10), || {
                let st = engine.stats();
                st.compactions == 1 && st.malloc_trims_coalesced == 1
            }),
            "the round ended during the fallback trim; its trim coalesced"
        );
        assert_eq!(
            rt.block_on(async {
                tokio::time::timeout(Duration::from_secs(5), engine.compact()).await
            })
            .expect("compaction_slot is free during the trim")
            .unwrap(),
            0
        );
        assert_eq!(engine.stats().malloc_trims, 0, "fallback trim still paused");
        fallback.release();
        assert!(wait_until(Duration::from_secs(5), || engine
            .stats()
            .malloc_trims
            == 1));
        std::thread::sleep(Duration::from_millis(600));
        let st = engine.stats();
        assert_eq!(
            (
                st.malloc_trims,
                st.malloc_trim_fallbacks,
                st.malloc_trims_coalesced
            ),
            (1, 1, 1),
            "no round merging: no further trim"
        );
        stop(&rt, &engine, maint, Duration::from_secs(10));
        teardown();
        let model = model.lock().unwrap().clone();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }

    /// Idle to active. The fallback deadline counts from the end of the
    /// last trim, not from the start of a round:
    /// - after a trim and an idle period longer than the interval (rounds
    ///   keep running but merge nothing), no trim runs;
    /// - when a merge then starts, the fallback fires at once, while that
    ///   merge is still paused, without waiting another interval;
    /// - that short round ends within 2 s of the fallback trim, so its own
    ///   round-end trim is coalesced. Memory the merge freed after the
    ///   fallback started stays resident until the next trim: with no
    ///   further merge, none runs.
    #[test]
    fn after_idle_the_fallback_fires_as_soon_as_a_merge_starts() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        let every = Duration::from_secs(2);
        cfg.compaction.malloc_trim_fallback = Some(every);
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 1, 3, &mut model);
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(50)));
        assert!(wait_until(Duration::from_secs(10), || {
            let st = engine.stats();
            st.compactions == 1 && st.malloc_trims >= 1
        }));
        std::thread::sleep(Duration::from_millis(200));
        let before = engine.stats();

        // Idle for more than twice the interval: rounds run, nothing trims.
        std::thread::sleep(every * 2 + Duration::from_millis(500));
        let idle = engine.stats();
        assert!(idle.compaction_rounds >= before.compaction_rounds + 10);
        assert_eq!(
            (
                idle.malloc_trims,
                idle.malloc_trim_fallbacks,
                idle.compactions
            ),
            (before.malloc_trims, before.malloc_trim_fallbacks, 1),
            "no trim while idle"
        );

        // A fresh merge: the fallback fires while it is paused.
        let merge = Gate::at("compaction-before-write", || {});
        segments(&rt, &engine, "u", 1, 3, &mut model);
        merge.wait_reached();
        let reached = Instant::now();
        assert!(
            wait_until(every, || engine.stats().malloc_trim_fallbacks
                == idle.malloc_trim_fallbacks + 1),
            "the fallback fired without waiting another interval"
        );
        assert!(reached.elapsed() < every / 2, "{:?}", reached.elapsed());
        assert_eq!(engine.stats().compactions, 1, "the merge is still paused");
        merge.release();
        assert!(wait_until(Duration::from_secs(10), || {
            let st = engine.stats();
            st.compactions == 2 && st.malloc_trims_coalesced == idle.malloc_trims_coalesced + 1
        }));
        let after = engine.stats();
        assert_eq!(
            after.malloc_trims,
            idle.malloc_trims + 1,
            "the round-end trim coalesced"
        );

        // Idle again: no further trim until the next merge.
        std::thread::sleep(every * 2 + Duration::from_millis(500));
        let end = engine.stats();
        assert_eq!(
            (end.malloc_trims, end.malloc_trims_coalesced),
            (after.malloc_trims, after.malloc_trims_coalesced)
        );
        stop(&rt, &engine, maint, Duration::from_secs(10));
        teardown();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }

    /// With the fallback armed but its deadline an hour away (a merge in
    /// flight), shutdown waits for the merge and joins all three workers
    /// promptly; no fallback trim ran.
    #[test]
    fn shutdown_joins_the_fallback_worker_during_a_merge() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.compaction.malloc_trim_fallback = Some(Duration::from_secs(3600));
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 1, 3, &mut model);
        let merge = Gate::at("compaction-before-write", || {});
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(3600)));
        merge.wait_reached();
        let e = engine.clone();
        let shutdown = rt.spawn(async move { e.shutdown().await });
        std::thread::sleep(Duration::from_millis(300));
        assert!(!shutdown.is_finished(), "waits for the merge in flight");
        merge.release();
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), shutdown)
                .await
                .expect("shutdown returns after the merge")
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(1), maint)
                .await
                .expect("all three workers joined")
                .unwrap();
        });
        let st = engine.stats();
        assert_eq!((st.compactions, st.malloc_trim_fallbacks), (1, 0));
        teardown();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }
}

/// Independent scheduling of the two workers.
mod scheduling {
    use super::*;

    /// A memtable that becomes due while a background merge runs is flushed
    /// during that merge: the merge (paused in its callback) observes the
    /// flush publish. Trimming is off. With one maintenance loop (before
    /// the two workers) the flush waited for the round.
    #[test]
    fn a_memtable_due_during_a_background_merge_is_flushed_during_it() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.compaction.malloc_trim = false;
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 1, 3, &mut model);
        let model = Arc::new(std::sync::Mutex::new(model));
        let (h, e, m) = (rt.handle().clone(), engine.clone(), model.clone());
        let flush_bytes = cfg.memtable_flush_bytes as u64;
        let flushed_during = Arc::new(AtomicBool::new(false));
        let fd = flushed_during.clone();
        let first = AtomicBool::new(true);
        fail::cfg_callback("compaction-before-write", move || {
            if first.swap(false, SeqCst) {
                let flushes = e.stats().flushes;
                let mut seed = 1_000;
                ingest_bytes(&h, &e, &m, "w", &mut seed, flush_bytes);
                fd.store(
                    wait_until(Duration::from_secs(10), || e.stats().flushes > flushes),
                    SeqCst,
                );
            }
        })
        .unwrap();
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(30)));
        assert!(wait_until(Duration::from_secs(20), || engine
            .stats()
            .compactions
            == 1));
        assert!(
            flushed_during.load(SeqCst),
            "the flush published while the merge was in progress"
        );
        stop(&rt, &engine, maint, Duration::from_secs(10));
        teardown();
        let model = model.lock().unwrap().clone();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }

    /// Explicit `compact()` runs the whole round: both eligible groups.
    #[test]
    fn explicit_compact_runs_the_whole_round() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 2, 3, &mut model);
        assert_eq!(rt.block_on(engine.compact()).unwrap(), 2);
        teardown();
        model.check(&engine);
        scenario.teardown();
    }

    /// While other tenants' memtables become due at every merge (by age and
    /// by size), background compaction still merges every group, and the
    /// flush worker keeps publishing meanwhile.
    #[test]
    fn compaction_progresses_while_several_tenants_have_due_memtables() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.compaction.malloc_trim = false;
        cfg.memtable_max_age = Duration::from_millis(1);
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "a", 2, 3, &mut model);
        segments(&rt, &engine, "b", 2, 3, &mut model);
        let model = Arc::new(std::sync::Mutex::new(model));
        let (h, e, m) = (rt.handle().clone(), engine.clone(), model.clone());
        let flush_bytes = cfg.memtable_flush_bytes as u64;
        let calls = Arc::new(AtomicU64::new(0));
        let c = calls.clone();
        fail::cfg_callback("compaction-before-write", move || {
            let n = c.fetch_add(1, SeqCst);
            ingest_blocking(&h, &e, &m, "c", 10_000 + n, 5);
            ingest_blocking(&h, &e, &m, "d", 20_000 + n, 5);
            let mut seed = 30_000 + n * 100;
            ingest_bytes(&h, &e, &m, "e", &mut seed, flush_bytes);
        })
        .unwrap();
        let flushes = engine.stats().flushes;
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(50)));
        let merged = wait_until(Duration::from_secs(30), || {
            ["a", "b"].iter().all(|t| {
                let segs = engine.snapshot(&key(t)).segments;
                segs.len() == 2 && segs.iter().all(|s| s.meta.level == 1)
            })
        });
        assert!(merged, "every original group merged");
        assert!(calls.load(SeqCst) >= 4);
        assert!(
            engine.stats().flushes > flushes,
            "flushes published meanwhile"
        );
        stop(&rt, &engine, maint, Duration::from_secs(20));
        teardown();
        let model = model.lock().unwrap().clone();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }

    /// The flush worker wakes at a memtable's age deadline although ingest
    /// went quiet and the tick is long: one small write is flushed shortly
    /// after `memtable_max_age`, not at the 30 s tick.
    #[test]
    fn an_age_due_memtable_is_flushed_when_ingest_goes_quiet() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.memtable_max_age = Duration::from_millis(300);
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(30)));
        // Let both workers settle into their long sleep first.
        std::thread::sleep(Duration::from_millis(200));
        let model = std::sync::Mutex::new(Model::default());
        let t = Instant::now();
        ingest_blocking(rt.handle(), &engine, &model, "t", 1, 5);
        assert!(
            wait_until(Duration::from_secs(5), || engine.stats().flushes >= 1),
            "flushed at the age deadline"
        );
        assert!(
            t.elapsed() >= Duration::from_millis(250),
            "not before it was due"
        );
        assert_eq!(engine.stats().memtable_bytes, 0);
        stop(&rt, &engine, maint, Duration::from_secs(10));
        let model = model.into_inner().unwrap();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }

    /// A failed background flush (retryable) keeps its memtable and is
    /// retried after a tick.
    #[test]
    fn a_failed_background_flush_is_retried() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        fail::cfg("segment-before-sync", "1*return").unwrap();
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(100)));
        let model = std::sync::Mutex::new(Model::default());
        let mut seed = 0;
        ingest_bytes(
            rt.handle(),
            &engine,
            &model,
            "t",
            &mut seed,
            cfg.memtable_flush_bytes as u64,
        );
        assert!(
            wait_until(Duration::from_secs(10), || engine.stats().flushes >= 1),
            "retried and published"
        );
        assert!(engine.stats().fatal.is_none());
        stop(&rt, &engine, maint, Duration::from_secs(10));
        teardown();
        let model = model.into_inner().unwrap();
        model.check(&engine);
        drop(engine);
        let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
        model.check(&engine);
        scenario.teardown();
    }

    /// With nothing to merge, the compaction worker runs one round per wake
    /// (the start, ticks, flush notifications): it does not spin.
    #[test]
    fn idle_compaction_waits_for_a_wake() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(200)));
        std::thread::sleep(Duration::from_millis(1100));
        let rounds = engine.stats().compaction_rounds;
        assert!(
            (2..=8).contains(&rounds),
            "{rounds} rounds in 1.1 s at a 200 ms tick"
        );
        stop(&rt, &engine, maint, Duration::from_secs(10));
        scenario.teardown();
    }
}

/// Shutdown with the workers idle and with work in flight.
mod shutdown {
    use super::*;

    /// Both workers asleep (1 h tick): shutdown wakes them and joins both
    /// promptly.
    #[test]
    fn shutdown_joins_idle_workers_promptly() {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(3600)));
        std::thread::sleep(Duration::from_millis(200));
        let t = Instant::now();
        stop(&rt, &engine, maint, Duration::from_secs(5));
        assert!(t.elapsed() < Duration::from_secs(2), "{:?}", t.elapsed());
        // Workers are not started after shutdown.
        rt.block_on(async {
            tokio::time::timeout(
                Duration::from_secs(1),
                engine.clone().run_maintenance(Duration::from_secs(3600)),
            )
            .await
            .expect("run_maintenance after shutdown returns at once")
        });
    }

    /// Without shutdown (a crash test, or the bench's recovery run): the
    /// caller aborts `run_maintenance` and drops the engine. The sleeping
    /// workers hold it only weakly, so the directory can be reopened and
    /// replays every acknowledged row from the WAL.
    #[test]
    fn dropping_the_engine_without_shutdown_releases_it() {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let cfg = config(d.path());
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(3600)));
        let model = std::sync::Mutex::new(Model::default());
        ingest_blocking(rt.handle(), &engine, &model, "t", 1, 20);
        std::thread::sleep(Duration::from_millis(100));
        maint.abort();
        drop(engine);
        let mut reopened = None;
        assert!(
            wait_until(Duration::from_secs(5), || {
                match rt.block_on(Engine::open(cfg.clone())) {
                    Ok(v) => {
                        reopened = Some(v);
                        true
                    }
                    Err(vraxelith_storage::Error::Config(m)) if m.contains("in use") => false,
                    Err(e) => panic!("reopen failed: {e}"),
                }
            }),
            "the engine was released"
        );
        let (engine, info) = reopened.unwrap();
        assert!(info.wal_records_replayed >= 1);
        model.into_inner().unwrap().check(&engine);
        rt.block_on(engine.shutdown()).unwrap();
    }

    /// A background merge in flight (paused in its merge) while the flush
    /// worker sleeps (1 h tick): shutdown waits for the merge, starts no
    /// further merge although another group is eligible, joins both
    /// workers, and the reopened directory holds exactly the acknowledged
    /// rows.
    #[test]
    fn shutdown_waits_for_a_merge_in_flight_and_joins_both_workers() {
        let scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.compaction.malloc_trim = false;
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let mut model = Model::default();
        segments(&rt, &engine, "t", 2, 3, &mut model);
        let merge = Gate::at("compaction-before-write", || {});
        let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_secs(3600)));
        merge.wait_reached();
        let e = engine.clone();
        let shutdown = rt.spawn(async move { e.shutdown().await });
        std::thread::sleep(Duration::from_millis(500));
        assert!(!shutdown.is_finished(), "waits for the merge in flight");
        merge.release();
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(10), shutdown)
                .await
                .expect("shutdown returns after the merge")
                .unwrap()
                .unwrap();
            tokio::time::timeout(Duration::from_secs(1), maint)
                .await
                .expect("both workers joined")
                .unwrap();
        });
        assert_eq!(
            engine.stats().compactions,
            1,
            "no merge started after shutdown began"
        );
        teardown();
        model.check(&engine);
        drop(engine);
        reopen_and_check(&rt, cfg, &model);
        scenario.teardown();
    }
}
