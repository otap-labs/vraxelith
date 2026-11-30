//! Crash-injection tests. Each failpoint makes one step of flush, compaction,
//! or manifest publication fail; the engine must then refuse writes, and after
//! a restart every acknowledged row must be present exactly once.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{Model, config, stream_rows};
use vraxelith_model::{convert_logs, convert_spans, synth};
use vraxelith_storage::{Engine, Error, Manifest, OtlpRequest, StreamKey};

const BASE: u64 = 1_700_000_000_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

async fn ingest_some(engine: &Engine, model: &mut Model, seed: u64, n: u64) {
    for i in 0..n {
        let s = seed * 100 + i;
        if i % 2 == 0 {
            let r = synth::logs_request(s, 1, 30, BASE + i * 30_000_000_000, 60_000_000_000);
            model.add(
                &StreamKey::new("t", vraxelith_model::Signal::Logs),
                &convert_logs(&r, 0).unwrap().batch,
            );
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
        } else {
            let (r, _) = synth::traces_request(s, 10, 3, BASE + i * 30_000_000_000, 60_000_000_000);
            model.add(
                &StreamKey::new("t", vraxelith_model::Signal::Traces),
                &convert_spans(&r, 0).unwrap().batch,
            );
            engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
        }
    }
}

#[test]
fn crashes_during_flush_compaction_and_publication_lose_nothing() {
    let scenario = fail::FailScenario::setup();
    let points = [
        ("segment-before-sync", false),
        ("manifest-before-sync", false),
        ("manifest-before-rename", false),
        ("manifest-after-rename", false),
        ("compaction-before-write", true),
        ("segment-before-sync", true),
        ("manifest-before-rename", true),
        ("manifest-after-rename", true),
    ];
    for (fp, during_compaction) in points {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut model = Model::default();
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(async {
            if during_compaction {
                for round in 0..4 {
                    ingest_some(&engine, &mut model, round, 6).await;
                    engine.flush(true).await.unwrap();
                }
            } else {
                ingest_some(&engine, &mut model, 0, 10).await;
                engine.flush(true).await.unwrap();
                ingest_some(&engine, &mut model, 1, 10).await;
            }
            fail::cfg(fp, "return").unwrap();
            let r = if during_compaction {
                engine.compact().await.map(|_| ())
            } else {
                engine.flush(true).await.map(|_| ())
            };
            fail::remove(fp);
            assert!(
                r.is_err(),
                "{fp} (compaction={during_compaction}) should fail"
            );
            // Fatal manifest errors make the engine read-only.
            if fp.starts_with("manifest") {
                let w = engine
                    .ingest(
                        "t",
                        OtlpRequest::Logs(synth::logs_request(1, 1, 1, BASE, 1)),
                    )
                    .await;
                assert!(matches!(w, Err(Error::Fatal(_))), "{fp}: {w:?}");
            }
        });
        drop(engine);
        let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        model.check(&engine);
        assert!(
            rt.block_on(engine.verify()).unwrap().errors.is_empty(),
            "{fp}"
        );
        // Leftover temp files or unreferenced segments are cleaned up at startup.
        let _ = info.orphan_files_removed;
        // The recovered engine is fully functional.
        rt.block_on(async {
            ingest_some(&engine, &mut model, 9, 4).await;
            engine.flush(true).await.unwrap();
            while engine.compact().await.unwrap() > 0 {}
        });
        model.check(&engine);
        drop(engine);
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        model.check(&engine);
    }
    scenario.teardown();
}

#[test]
fn wal_fsync_failure_makes_engine_read_only_and_recovers() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(async {
        ingest_some(&engine, &mut model, 0, 6).await;
        fail::cfg("wal-sync", "return").unwrap();
        let r = engine
            .ingest(
                "t",
                OtlpRequest::Logs(synth::logs_request(777, 1, 5, BASE, 1)),
            )
            .await;
        fail::remove("wal-sync");
        assert!(matches!(r, Err(Error::Fatal(_))), "{r:?}");
        // Unacknowledged rows must not become visible.
        model.check(&engine);
        assert!(engine.flush(true).await.is_err());
    });
    drop(engine);
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    // The failed record may have reached disk; it was never acknowledged, so
    // it is allowed (not required) to appear. Everything acknowledged must.
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let got = common::stream_rows(&engine, &key);
    let want = &model.rows[&key];
    assert!(
        got.len() == want.len() || got.len() == want.len() + 5,
        "{} vs {}",
        got.len(),
        want.len()
    );
    for w in want {
        assert!(got.binary_search(w).is_ok());
    }
    scenario.teardown();
}

/// PLAN step 2: an OS error injected at failpoint `fp` while the WAL writes
/// batch B fails B with that error, and after the fault clears and the
/// engine restarts, every record of the acknowledged batch A is present
/// exactly once and B is absent.
///
/// Only for faults injected before B is fully written: a missing
/// acknowledgement alone does not prove a write never reached disk.
fn wal_write_fault_keeps_acknowledged_records(fp: &str, action: &str, errno: i32) {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(async {
        // Acknowledged only after fsync (the default SyncPolicy::Always).
        let a = synth::logs_request(1, 2, 50, BASE, 60_000_000_000);
        model.add(&key, &convert_logs(&a, 0).unwrap().batch);
        engine.ingest("t", OtlpRequest::Logs(a)).await.unwrap();

        fail::cfg(fp, action).unwrap();
        let b = synth::logs_request(2, 2, 50, BASE + 1_000, 60_000_000_000);
        let r = engine.ingest("t", OtlpRequest::Logs(b)).await;
        fail::remove(fp);
        // The OS's own text for the error, so the check does not depend on
        // the locale; a generic injected error would not contain it.
        let os_error = std::io::Error::from_raw_os_error(errno).to_string();
        match &r {
            Err(Error::Fatal(m)) => assert!(m.contains(&os_error), "{fp} {action}: {m}"),
            other => panic!("{fp} {action}: batch B must fail with {os_error:?}, got {other:?}"),
        }
        // B was never acknowledged, so none of it may become visible.
        model.check(&engine);
        // The engine stays read-only after the fault clears; a restart is
        // the recovery path.
        let again = engine
            .ingest(
                "t",
                OtlpRequest::Logs(synth::logs_request(3, 1, 1, BASE, 1)),
            )
            .await;
        assert!(
            matches!(again, Err(Error::Fatal(_))),
            "{fp} {action}: {again:?}"
        );
    });
    drop(engine);

    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    // Exactly the rows of A, each once. No part of B can be complete on
    // disk: either nothing was written or a torn prefix that recovery
    // truncates.
    model.check(&engine);
    if fp == "wal-partial-write" {
        assert!(
            info.wal_truncated_bytes > 0,
            "{action}: torn tail of B not truncated"
        );
    }
    assert!(
        rt.block_on(engine.verify()).unwrap().errors.is_empty(),
        "{fp} {action}"
    );
}

/// PLAN step 2 (ENOSPC at WAL write), before any byte of B reaches the file
/// and after a short write of half of it (a torn record that recovery must
/// truncate).
#[test]
fn enospc_during_wal_write_fails_the_batch_and_keeps_acknowledged_records() {
    let scenario = fail::FailScenario::setup();
    for fp in ["wal-write", "wal-partial-write"] {
        wal_write_fault_keeps_acknowledged_records(fp, "return(enospc)", 28);
    }
    scenario.teardown();
}

/// PLAN step 2 (EIO at WAL write), before any byte of B reaches the file
/// and after a short write of half of it (a torn record that recovery must
/// truncate).
#[test]
fn eio_during_wal_write_fails_the_batch_and_keeps_acknowledged_records() {
    let scenario = fail::FailScenario::setup();
    for fp in ["wal-write", "wal-partial-write"] {
        wal_write_fault_keeps_acknowledged_records(fp, "return(eio)", 5);
    }
    scenario.teardown();
}

/// Temporary files under the segments directory, with their sizes.
fn temp_segment_files(dir: &std::path::Path) -> Vec<(std::path::PathBuf, u64)> {
    let mut out = Vec::new();
    let mut stack = vec![dir.join("segments")];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if p.extension().is_some_and(|x| x == "tmp") {
                let len = std::fs::metadata(&p).unwrap().len();
                out.push((p, len));
            }
        }
    }
    out
}

/// PLAN step 2 (segment write): an OS error injected with `action` part-way
/// through writing a flush's temporary Parquet file fails the flush with
/// that error before publication. The manifest keeps the same live segments
/// and flush checkpoint, and a restart without a successful flush or
/// graceful shutdown recovers every acknowledged row exactly once.
fn segment_write_fault_fails_the_flush_before_publication(action: &str, errno: i32) {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    let before = rt.block_on(async {
        // A1 is in a live segment; A2 is acknowledged and only in the WAL.
        let a1 = synth::logs_request(1, 2, 50, BASE, 60_000_000_000);
        model.add(&key, &convert_logs(&a1, 0).unwrap().batch);
        engine.ingest("t", OtlpRequest::Logs(a1)).await.unwrap();
        engine.flush(true).await.unwrap();
        let a2 = synth::logs_request(2, 2, 200, BASE + 1_000, 60_000_000_000);
        model.add(&key, &convert_logs(&a2, 0).unwrap().batch);
        let a2_seq = engine
            .ingest("t", OtlpRequest::Logs(a2))
            .await
            .unwrap()
            .seq
            .unwrap();
        let before = Manifest::load(d.path()).unwrap().unwrap();
        assert!(before.all_segments().count() > 0);
        assert!(before.flushed_seq(&key) < a2_seq);

        // Let the first write of the temporary Parquet file through, then
        // fail (the Parquet writer buffers, so its writes are few and large).
        fail::cfg("segment-partial-write", &format!("1*off->{action}")).unwrap();
        let r = engine.flush(true).await;
        // The OS's own text, so the check does not depend on the locale.
        let os_error = std::io::Error::from_raw_os_error(errno).to_string();
        match &r {
            Err(e) => assert!(e.to_string().contains(&os_error), "{action}: {e}"),
            Ok(n) => panic!("{action}: flush must fail with {os_error:?}, wrote {n} segments"),
        }
        // The failed preparation released its memory reservation.
        assert_eq!(engine.stats().maintenance_reserved_bytes, 0, "{action}");
        before
    });
    // Nothing was published: same live segments, same flush checkpoint.
    let after = Manifest::load(d.path()).unwrap().unwrap();
    assert_eq!(after, before, "{action}");
    assert_eq!(after.flushed_seq(&key), before.flushed_seq(&key));
    // The failed preparation removed its partial temporary file (its ids
    // were never published): only live files remain. Retries use fresh ids,
    // so leaving it would add one more file per failed attempt.
    let temps = temp_segment_files(d.path());
    assert!(temps.is_empty(), "{action}: {temps:?}");
    assert_eq!(
        segment_files(d.path()),
        live_files(d.path(), &before),
        "{action}"
    );

    // Stop without a successful flush or a graceful shutdown, clear the
    // fault, and check that nothing was published in between.
    drop(engine);
    fail::remove("segment-partial-write");
    assert_eq!(
        Manifest::load(d.path()).unwrap().unwrap(),
        before,
        "{action}"
    );

    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    // A1 from its segment and A2 from WAL replay, each row exactly once.
    model.check(&engine);
    assert_eq!(info.orphan_files_removed, 0, "{action}: nothing left over");
    assert!(temp_segment_files(d.path()).is_empty(), "{action}");
    rt.block_on(async {
        assert!(engine.flush(true).await.unwrap() > 0, "{action}");
        assert!(engine.verify().await.unwrap().errors.is_empty(), "{action}");
    });
    model.check(&engine);
}

/// PLAN step 2 (ENOSPC and EIO at segment write), each in a fresh data
/// directory.
#[test]
fn io_errors_during_segment_write_fail_the_flush_before_publication() {
    let scenario = fail::FailScenario::setup();
    for (action, errno) in [("return(enospc)", 28), ("return(eio)", 5)] {
        segment_write_fault_fails_the_flush_before_publication(action, errno);
    }
    scenario.teardown();
}

/// Which side of the `MANIFEST` rename (the commit point) a publication
/// fault falls on.
#[derive(Clone, Copy, Debug, PartialEq)]
enum RenameSide {
    Before,
    After,
}

/// The data directory the engine reopens.
#[derive(Clone, Copy, Debug, PartialEq)]
enum OnDisk {
    /// Exactly as the failed process left it (process restart, no power loss).
    AsLeft,
    /// Constructed fixture, after-rename faults only: a power loss undid the
    /// rename whose directory sync failed. The previous `MANIFEST` is back and
    /// the complete new manifest (fsynced before the rename) is
    /// `MANIFEST.tmp` again.
    RenameLostTmpKept,
    /// Constructed fixture: as above, but the `MANIFEST.tmp` directory entry
    /// was lost too (it was never covered by a directory sync).
    RenameLostTmpGone,
}

/// Failpoints across `Manifest::store`, in order.
const BEFORE_RENAME_FAULTS: [&str; 3] = [
    // Short write of MANIFEST.tmp.
    "manifest-partial-write",
    // fsync of MANIFEST.tmp.
    "manifest-before-sync",
    // The rename itself: MANIFEST is not replaced.
    "manifest-before-rename",
];
// Directory fsync after the rename: replacement visible, not yet durable.
const AFTER_RENAME_FAULT: &str = "manifest-after-rename";

const OS_ERRORS: [(&str, i32); 2] = [("return(enospc)", 28), ("return(eio)", 5)];

/// Every file under the segments directory.
fn segment_files(dir: &std::path::Path) -> std::collections::BTreeSet<std::path::PathBuf> {
    let mut out = std::collections::BTreeSet::new();
    let mut stack = vec![dir.join("segments")];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                out.insert(p);
            }
        }
    }
    out
}

/// Files a manifest references (segments and trace filters).
fn live_files(
    dir: &std::path::Path,
    m: &Manifest,
) -> std::collections::BTreeSet<std::path::PathBuf> {
    m.all_segments()
        .flat_map(|s| {
            std::iter::once(dir.join(&s.path))
                .chain(s.trace_filter_path.as_ref().map(|p| dir.join(p)))
        })
        .collect()
}

/// PLAN step 2 (manifest publication). Batch A1 is in a live segment and
/// acknowledged batch A2 awaits flush; the flush that would publish A2 hits
/// an OS error at `fp`. Checks the error, that the engine turns read-only,
/// which manifest recovery uses and where A2 comes from, that recovery
/// removes exactly the abandoned files, and that the recovered engine
/// flushes, verifies and reopens again with every acknowledged row present
/// exactly once.
fn manifest_publication_fault(
    fp: &str,
    side: RenameSide,
    on_disk: OnDisk,
    action: &str,
    errno: i32,
) {
    let case = format!("{fp} {action} {on_disk:?}");
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let manifest_path = dir.join("MANIFEST");
    let tmp_path = dir.join("MANIFEST.tmp");
    let rt = rt();
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
    let a2_seq = rt.block_on(async {
        let a1 = synth::logs_request(1, 2, 50, BASE, 60_000_000_000);
        model.add(&key, &convert_logs(&a1, 0).unwrap().batch);
        engine.ingest("t", OtlpRequest::Logs(a1)).await.unwrap();
        engine.flush(true).await.unwrap();
        let a2 = synth::logs_request(2, 2, 50, BASE + 1_000, 60_000_000_000);
        model.add(&key, &convert_logs(&a2, 0).unwrap().batch);
        engine
            .ingest("t", OtlpRequest::Logs(a2))
            .await
            .unwrap()
            .seq
            .unwrap()
    });
    let previous_bytes = std::fs::read(&manifest_path).unwrap();
    let previous = Manifest::load(dir).unwrap().unwrap();
    assert!(previous.all_segments().count() > 0, "{case}");
    assert!(previous.flushed_seq(&key) < a2_seq, "{case}");
    assert_eq!(segment_files(dir), live_files(dir, &previous), "{case}");

    rt.block_on(async {
        fail::cfg(fp, action).unwrap();
        let r = engine.flush(true).await;
        fail::remove(fp);
        // The OS's own text, so the check does not depend on the locale.
        let os_error = std::io::Error::from_raw_os_error(errno).to_string();
        match &r {
            Err(Error::Fatal(m)) => assert!(m.contains(&os_error), "{case}: {m}"),
            other => panic!("{case}: flush must fail fatally with {os_error:?}, got {other:?}"),
        }
        let again = engine
            .ingest(
                "t",
                OtlpRequest::Logs(synth::logs_request(9, 1, 1, BASE, 1)),
            )
            .await;
        assert!(matches!(again, Err(Error::Fatal(_))), "{case}: {again:?}");
        // A2 is still served once, from memory.
        model.check(&engine);
    });

    // What the failed process left on disk. The new segment files were made
    // durable before publication started.
    let left = Manifest::load(dir).unwrap().unwrap();
    let new_files: std::collections::BTreeSet<_> = segment_files(dir)
        .difference(&live_files(dir, &previous))
        .cloned()
        .collect();
    assert!(!new_files.is_empty(), "{case}: the flush wrote no segment");
    match side {
        RenameSide::Before => {
            assert_eq!(
                std::fs::read(&manifest_path).unwrap(),
                previous_bytes,
                "{case}: MANIFEST must not change before the rename"
            );
            assert!(tmp_path.exists(), "{case}: MANIFEST.tmp left behind");
        }
        RenameSide::After => {
            assert!(left.version > previous.version, "{case}");
            assert!(left.flushed_seq(&key) >= a2_seq, "{case}");
            assert!(new_files.is_subset(&live_files(dir, &left)), "{case}");
            assert!(!tmp_path.exists(), "{case}");
        }
    }
    drop(engine);

    match on_disk {
        OnDisk::AsLeft => {}
        OnDisk::RenameLostTmpKept | OnDisk::RenameLostTmpGone => {
            assert_eq!(
                side,
                RenameSide::After,
                "{case}: fixture is for after-rename faults"
            );
            let new_bytes = std::fs::read(&manifest_path).unwrap();
            if on_disk == OnDisk::RenameLostTmpKept {
                std::fs::write(&tmp_path, new_bytes).unwrap();
            }
            std::fs::write(&manifest_path, &previous_bytes).unwrap();
        }
    }
    // The new manifest is authoritative only if the rename is on disk.
    let new_wins = side == RenameSide::After && on_disk == OnDisk::AsLeft;
    let expected = if new_wins { left } else { previous };

    let (engine, info) = rt.block_on(Engine::open(config(dir))).unwrap();
    assert_eq!(Manifest::load(dir).unwrap().unwrap(), expected, "{case}");
    assert!(!tmp_path.exists(), "{case}: MANIFEST.tmp not removed");
    // Every live file exists and only the abandoned files were removed.
    assert_eq!(segment_files(dir), live_files(dir, &expected), "{case}");
    if new_wins {
        assert_eq!(info.orphan_files_removed, 0, "{case}");
        assert_eq!(
            info.wal_records_replayed, 0,
            "{case}: A2 is in the published segment"
        );
        assert!(info.wal_records_skipped >= 1, "{case}");
    } else {
        assert_eq!(info.orphan_files_removed, new_files.len() as u64, "{case}");
        assert_eq!(
            info.wal_records_replayed, 1,
            "{case}: A2 is replayed from the WAL"
        );
    }
    model.check(&engine);

    rt.block_on(async {
        let a3 = synth::logs_request(3, 1, 20, BASE + 2_000, 60_000_000_000);
        model.add(&key, &convert_logs(&a3, 0).unwrap().batch);
        engine.ingest("t", OtlpRequest::Logs(a3)).await.unwrap();
        assert!(engine.flush(true).await.unwrap() > 0, "{case}");
        assert!(engine.verify().await.unwrap().errors.is_empty(), "{case}");
    });
    model.check(&engine);
    drop(engine);

    let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
    model.check(&engine);
    let m = Manifest::load(dir).unwrap().unwrap();
    assert_eq!(segment_files(dir), live_files(dir, &m), "{case}");
    assert!(
        rt.block_on(engine.verify()).unwrap().errors.is_empty(),
        "{case}"
    );
}

/// Before the rename the previous manifest and flush checkpoint stay
/// authoritative: A1 comes from its segment, A2 from WAL replay.
#[test]
fn io_errors_before_manifest_rename_keep_the_previous_manifest() {
    let scenario = fail::FailScenario::setup();
    for (action, errno) in OS_ERRORS {
        for fp in BEFORE_RENAME_FAULTS {
            manifest_publication_fault(fp, RenameSide::Before, OnDisk::AsLeft, action, errno);
        }
    }
    scenario.teardown();
}

/// After the rename the replacement is visible to a reopening process, but
/// the failed directory sync means a power loss may still undo it. Recovery
/// must be exact from the state actually left and from both constructed
/// power-loss states.
#[test]
fn io_errors_after_manifest_rename_recover_from_either_manifest() {
    let scenario = fail::FailScenario::setup();
    for (action, errno) in OS_ERRORS {
        for on_disk in [
            OnDisk::AsLeft,
            OnDisk::RenameLostTmpKept,
            OnDisk::RenameLostTmpGone,
        ] {
            manifest_publication_fault(
                AFTER_RENAME_FAULT,
                RenameSide::After,
                on_disk,
                action,
                errno,
            );
        }
    }
    scenario.teardown();
}

/// PLAN step 2 (segment write, same-process retry): an OS error part-way
/// through A2's temporary Parquet file fails the flush without making the
/// engine read-only. Without reopening, the fault clears, A3 is
/// acknowledged on the same instance, and a retried flush publishes A2 and
/// A3; a further forced flush has nothing left to publish.
fn segment_write_fault_then_retry_in_process(action: &str, errno: i32) {
    let d = tempfile::tempdir().unwrap();
    let dir = d.path();
    let rt = rt();
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
    rt.block_on(async {
        let a1 = synth::logs_request(1, 2, 50, BASE, 60_000_000_000);
        model.add(&key, &convert_logs(&a1, 0).unwrap().batch);
        engine.ingest("t", OtlpRequest::Logs(a1)).await.unwrap();
        engine.flush(true).await.unwrap();
        let a2 = synth::logs_request(2, 2, 50, BASE + 1_000, 60_000_000_000);
        model.add(&key, &convert_logs(&a2, 0).unwrap().batch);
        let a2_seq = engine
            .ingest("t", OtlpRequest::Logs(a2))
            .await
            .unwrap()
            .seq
            .unwrap();
        let before = Manifest::load(dir).unwrap().unwrap();
        assert!(before.flushed_seq(&key) < a2_seq, "{action}");

        fail::cfg("segment-partial-write", &format!("1*off->{action}")).unwrap();
        let r = engine.flush(true).await;
        let os_error = std::io::Error::from_raw_os_error(errno).to_string();
        match &r {
            Err(e) => assert!(e.to_string().contains(&os_error), "{action}: {e}"),
            Ok(n) => panic!("{action}: flush must fail with {os_error:?}, wrote {n} segments"),
        }
        // Not published: the on-disk checkpoint is unchanged, and A1 (from
        // its segment) and A2 (from memory) are each readable once.
        assert_eq!(Manifest::load(dir).unwrap().unwrap(), before, "{action}");
        model.check(&engine);

        // Clear the fault without reopening; the same instance still
        // accepts writes and retries the flush.
        fail::remove("segment-partial-write");
        let a3 = synth::logs_request(3, 2, 50, BASE + 2_000, 60_000_000_000);
        model.add(&key, &convert_logs(&a3, 0).unwrap().batch);
        let a3_seq = engine
            .ingest("t", OtlpRequest::Logs(a3))
            .await
            .unwrap()
            .seq
            .unwrap();
        assert!(engine.flush(true).await.unwrap() > 0, "{action}: retry");
        let retried = Manifest::load(dir).unwrap().unwrap();
        assert!(retried.flushed_seq(&key) >= a3_seq, "{action}");
        assert!(temp_segment_files(dir).is_empty(), "{action}");
        assert_eq!(segment_files(dir), live_files(dir, &retried), "{action}");
        model.check(&engine);

        // Nothing is left to publish.
        assert_eq!(engine.flush(true).await.unwrap(), 0, "{action}");
        assert_eq!(Manifest::load(dir).unwrap().unwrap(), retried, "{action}");
        model.check(&engine);
    });
    drop(engine);

    let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
    model.check(&engine);
    let m = Manifest::load(dir).unwrap().unwrap();
    assert_eq!(segment_files(dir), live_files(dir, &m), "{action}");
    assert!(
        rt.block_on(engine.verify()).unwrap().errors.is_empty(),
        "{action}"
    );
}

/// PLAN step 2 (ENOSPC and EIO at segment write, retried in the same
/// process), each in a fresh data directory.
#[test]
fn io_errors_during_segment_write_are_retried_in_process() {
    let scenario = fail::FailScenario::setup();
    for (action, errno) in OS_ERRORS {
        segment_write_fault_then_retry_in_process(action, errno);
    }
    scenario.teardown();
}

/// `verify` must decode the bytes it checked. Here a different valid segment
/// is renamed over the checked path between the check and the decode; the
/// report must describe the checked file, and a second `verify` must detect
/// the replacement.
#[test]
fn verify_decodes_the_file_it_checked() {
    let scenario = fail::FailScenario::setup();
    let rt = rt();
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let flushed_segment = |dir: &std::path::Path, seed: u64, rows: usize| {
        let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
        rt.block_on(async {
            let r = synth::logs_request(seed, 1, rows, BASE, 1_000);
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            engine.flush(true).await.unwrap();
        });
        let segs = engine.snapshot(&logs).segments.clone();
        assert_eq!(segs.len(), 1);
        (engine, segs[0].path.clone())
    };
    let d = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    let (engine, checked) = flushed_segment(d.path(), 1, 100);
    let (_other_engine, replacement) = flushed_segment(other.path(), 2, 30);
    let staged = d.path().join("replacement.parquet");
    std::fs::copy(&replacement, &staged).unwrap();

    let target = checked.clone();
    fail::cfg_callback("verify-after-check", move || {
        if staged.exists() {
            std::fs::rename(&staged, &target).unwrap();
        }
    })
    .unwrap();
    let r = rt.block_on(engine.verify()).unwrap();
    fail::remove("verify-after-check");
    assert!(r.errors.is_empty(), "{:?}", r.errors);
    assert_eq!((r.segments_checked, r.rows_checked), (1, 100));

    let r = rt.block_on(engine.verify()).unwrap();
    assert_eq!(r.errors.len(), 1, "{:?}", r.errors);
    assert!(r.errors[0].contains(&checked.display().to_string()));
    scenario.teardown();
}

/// Every file under `dir` (relative path -> bytes).
fn tree(dir: &std::path::Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    let mut out = std::collections::BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else {
                let rel = p.strip_prefix(dir).unwrap().to_string_lossy().to_string();
                out.insert(rel, std::fs::read(&p).unwrap());
            }
        }
    }
    out
}

/// Sequence numbers of every record left in the WAL (read-only scan).
fn wal_seqs(dir: &std::path::Path) -> Vec<u64> {
    let wal = dir.join("wal");
    let mut seqs = Vec::new();
    for base in vraxelith_wal::segment_bases(&wal).unwrap() {
        let p = wal.join(vraxelith_wal::segment_file_name(base));
        vraxelith_wal::scan_segment(&p, 64 << 20, |r| {
            seqs.push(r.seq);
            Ok(())
        })
        .unwrap();
    }
    seqs
}

/// With MANIFEST removed, two opens must both refuse with a corruption error
/// and change nothing on disk.
fn assert_refused_twice(rt: &tokio::runtime::Runtime, dir: &std::path::Path) {
    let before = tree(dir);
    assert!(!before.contains_key("MANIFEST"));
    for attempt in 1..=2 {
        match rt.block_on(Engine::open(config(dir))) {
            Err(Error::Corruption(msg)) => assert!(msg.contains("MANIFEST is missing"), "{msg}"),
            Err(e) => panic!("attempt {attempt}: unexpected error {e}"),
            Ok((_, info)) => panic!(
                "attempt {attempt}: opened as a fresh database \
                 ({} orphan files removed)",
                info.orphan_files_removed
            ),
        }
        assert_eq!(tree(dir), before, "attempt {attempt} changed files");
        assert!(!dir.join("MANIFEST").exists());
    }
}

/// Reviewer's case: an acknowledged row is flushed to Parquet and its WAL
/// record reclaimed, so the segment is its only copy. Without MANIFEST,
/// startup must refuse instead of initializing an empty database and
/// deleting the segment as an orphan. Restoring MANIFEST recovers every row.
#[test]
fn missing_manifest_with_flushed_segments_is_refused_and_preserved() {
    // Serialize with the failpoint tests in this file.
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    let row_seq = {
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        let seq = rt.block_on(async {
            let r = synth::logs_request(1, 1, 1, BASE, 1_000);
            model.add(&key, &convert_logs(&r, 0).unwrap().batch);
            let seq = engine
                .ingest("t", OtlpRequest::Logs(r))
                .await
                .unwrap()
                .seq
                .unwrap();
            engine.flush(true).await.unwrap();
            // Roll the WAL past the row's segment, then flush so the segment
            // holding the row's record is reclaimed.
            let mut i = 2;
            while engine.stats().wal_segments < 2 {
                let r = synth::logs_request(i, 1, 200, BASE, 60_000_000_000);
                model.add(&key, &convert_logs(&r, 0).unwrap().batch);
                engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
                i += 1;
            }
            engine.flush(true).await.unwrap();
            seq
        });
        model.check(&engine);
        rt.block_on(engine.shutdown()).unwrap();
        seq
    };
    let seqs = wal_seqs(d.path());
    assert!(
        !seqs.contains(&row_seq),
        "the row's WAL record {row_seq} was not reclaimed"
    );
    assert!(tree(d.path()).keys().any(|k| k.ends_with(".parquet")));

    let manifest = std::fs::read(d.path().join("MANIFEST")).unwrap();
    std::fs::remove_file(d.path().join("MANIFEST")).unwrap();
    assert_refused_twice(&rt, d.path());

    std::fs::write(d.path().join("MANIFEST"), manifest).unwrap();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    model.check(&engine);
}

/// WAL records but no flushed segment, and a `MANIFEST.tmp` left by an
/// interrupted publication: refused, with the temp file and WAL untouched.
#[test]
fn missing_manifest_with_wal_data_is_refused_and_keeps_manifest_tmp() {
    // Serialize with the failpoint tests in this file.
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut model = Model::default();
    {
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(ingest_some(&engine, &mut model, 1, 4));
        model.check(&engine);
        // Crash: no shutdown, so nothing is flushed.
        drop(engine);
    }
    assert!(!tree(d.path()).keys().any(|k| k.starts_with("segments/")));
    assert!(!wal_seqs(d.path()).is_empty());
    let manifest = std::fs::read(d.path().join("MANIFEST")).unwrap();
    std::fs::remove_file(d.path().join("MANIFEST")).unwrap();
    std::fs::write(d.path().join("MANIFEST.tmp"), b"partial").unwrap();
    assert_refused_twice(&rt, d.path());
    assert_eq!(
        std::fs::read(d.path().join("MANIFEST.tmp")).unwrap(),
        b"partial"
    );

    std::fs::write(d.path().join("MANIFEST"), manifest).unwrap();
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert_eq!(info.wal_records_replayed, 4);
    model.check(&engine);
}

/// A directory left by an interrupted first open (lock file and empty
/// directories only) is still initialized as a fresh database.
#[test]
fn fresh_directory_with_lock_file_and_empty_dirs_initializes() {
    // Serialize with the failpoint tests in this file.
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    std::fs::write(d.path().join("LOCK"), b"").unwrap();
    std::fs::create_dir_all(d.path().join("segments/t/logs")).unwrap();
    std::fs::create_dir_all(d.path().join("wal")).unwrap();
    let rt = rt();
    let mut model = Model::default();
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert_eq!((info.segments, info.wal_records_replayed), (0, 0));
    assert!(d.path().join("MANIFEST").exists());
    rt.block_on(ingest_some(&engine, &mut model, 1, 2));
    model.check(&engine);
}

/// WAL segments in order: (base sequence, sequence numbers of its records).
fn wal_layout(dir: &std::path::Path) -> Vec<(u64, Vec<u64>)> {
    let wal = dir.join("wal");
    vraxelith_wal::segment_bases(&wal)
        .unwrap()
        .into_iter()
        .map(|base| {
            let mut seqs = Vec::new();
            let p = wal.join(vraxelith_wal::segment_file_name(base));
            vraxelith_wal::scan_segment(&p, 64 << 20, |r| {
                seqs.push(r.seq);
                Ok(())
            })
            .unwrap();
            (base, seqs)
        })
        .collect()
}

fn remove_wal_segment(dir: &std::path::Path, base: u64) {
    std::fs::remove_file(dir.join("wal").join(vraxelith_wal::segment_file_name(base))).unwrap();
}

/// Open after a WAL segment was removed: must refuse with a WAL corruption
/// error twice and change nothing. Before the WAL recorded its start, startup
/// accepted the first surviving segment as the start of the log (RISKS R-37).
fn assert_wal_refused_twice(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
    cfg: &vraxelith_storage::EngineConfig,
    model: &Model,
) {
    let before = tree(dir);
    for attempt in 1..=2 {
        match rt.block_on(Engine::open(cfg.clone())) {
            Err(Error::Wal(vraxelith_wal::WalError::Corruption { .. })) => {}
            Err(e) => panic!("attempt {attempt}: unexpected error {e}"),
            Ok((engine, info)) => {
                let want: usize = model.rows.values().map(Vec::len).sum();
                let got: usize = model
                    .rows
                    .keys()
                    .map(|k| stream_rows(&engine, k).len())
                    .sum();
                panic!(
                    "attempt {attempt}: opened ({} WAL records replayed) with {got} of \
                     {want} acknowledged rows",
                    info.wal_records_replayed
                )
            }
        }
        assert_eq!(tree(dir), before, "attempt {attempt} changed files");
    }
}

/// Independent review against b04c0e1: two acknowledged requests in
/// separate WAL segments, neither flushed; only the first segment is
/// removed (the later segment and SYNCED stay intact).
#[test]
fn missing_first_wal_segment_with_unflushed_records_is_refused() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut cfg = config(d.path());
    cfg.wal_segment_bytes = 4096;
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    {
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        rt.block_on(async {
            for i in 1..=2 {
                let r = synth::logs_request(i, 1, 100, BASE, 60_000_000_000);
                model.add(&key, &convert_logs(&r, 0).unwrap().batch);
                engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            }
        });
        model.check(&engine);
        drop(engine); // close without flushing
    }
    let layout = wal_layout(d.path());
    assert_eq!(layout[..2], [(1, vec![1]), (2, vec![2])], "{layout:?}");
    assert!(!tree(d.path()).keys().any(|k| k.starts_with("segments/")));
    remove_wal_segment(d.path(), 1);
    assert_wal_refused_twice(&rt, d.path(), &cfg, &model);
}

/// Two streams, so a later sequence is flushed while an earlier one from
/// another stream is still needed:
///
/// - seq 1 (tenant a, large) in WAL segment 1, flushed; segment 1 reclaimed;
/// - seq 2 (tenant b, small) in segment 2, never flushed (needed);
/// - seq 3 (tenant a, large) in segment 3, flushed.
///
/// The manifest then has `max_seq = 3` while seq 2 is needed. Returns the
/// config and the model of every acknowledged row.
fn two_stream_reclaimed_prefix(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
) -> (vraxelith_storage::EngineConfig, Model) {
    let logs = vraxelith_model::Signal::Logs;
    let (ka, kb) = (StreamKey::new("a", logs), StreamKey::new("b", logs));
    let big = |i| synth::logs_request(i, 1, 200, BASE, 60_000_000_000);
    let small = synth::logs_request(2, 1, 60, BASE, 60_000_000_000);
    let mut cfg = config(dir);
    cfg.wal_segment_bytes = 4096;
    // A large request alone freezes its memtable (due by size); the small
    // one never does.
    cfg.memtable_flush_bytes =
        vraxelith_storage::segment::batch_bytes(&convert_logs(&big(1), 0).unwrap().batch);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    rt.block_on(async {
        model.add(&ka, &convert_logs(&big(1), 0).unwrap().batch);
        engine.ingest("a", OtlpRequest::Logs(big(1))).await.unwrap();
        model.add(&kb, &convert_logs(&small, 0).unwrap().batch);
        engine.ingest("b", OtlpRequest::Logs(small)).await.unwrap();
        assert_eq!(engine.flush(false).await.unwrap(), 1); // a only
        model.add(&ka, &convert_logs(&big(3), 0).unwrap().batch);
        engine.ingest("a", OtlpRequest::Logs(big(3))).await.unwrap();
        assert_eq!(engine.flush(false).await.unwrap(), 1); // a only
    });
    model.check(&engine);
    drop(engine); // close without flushing b
    let manifest = Manifest::load(dir).unwrap().unwrap();
    assert_eq!(manifest.max_seq, 3);
    assert_eq!(manifest.flushed_seq(&ka), 3);
    assert_eq!(manifest.flushed_seq(&kb), 0);
    // Segment 1 was legitimately reclaimed (the recorded start is 2);
    // segment 2 still holds seq 2; the last (active) segment is empty.
    let layout = wal_layout(dir);
    assert_eq!(
        layout,
        [(2, vec![2]), (3, vec![3]), (4, vec![])],
        "{layout:?}"
    );
    assert_eq!(wal_start(dir), Some(2));
    (cfg, model)
}

/// The engine reclaimed the WAL prefix (segment 1) itself: startup must
/// succeed and return every row (seq 2 replayed from the WAL). A rule that
/// required every stream's `flushed_seq` to reach the first surviving
/// segment would refuse this directory (stream b has `flushed_seq = 0`).
/// The empty last segment does not move the start: seq 2 stays required.
#[test]
fn legitimately_reclaimed_wal_prefix_opens_with_every_row() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (cfg, model) = two_stream_reclaimed_prefix(&rt, d.path());
    for _ in 0..2 {
        let (engine, info) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        assert_eq!(info.wal_records_replayed, 1);
        model.check(&engine);
        assert_eq!(wal_start(d.path()), Some(2));
    }
}

/// Empty tail plus a manifest whose `max_seq` (10) is beyond the end of the
/// WAL (seq 3) while seq 2 is still needed. Moving the start to
/// `max_seq + 1` would drop seq 2, and continuing behind a gap would make
/// the next start fail: `max_seq` alone cannot authorize either, so startup
/// is refused with every file kept.
#[test]
fn manifest_max_seq_beyond_the_wal_does_not_move_its_start() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (cfg, model) = two_stream_reclaimed_prefix(&rt, d.path());
    let mut m = Manifest::load(d.path()).unwrap().unwrap();
    m.max_seq = 10;
    m.store(d.path()).unwrap();
    assert_wal_refused_twice(&rt, d.path(), &cfg, &model);
    assert_eq!(wal_start(d.path()), Some(2));
}

/// Same directory, but the first segment still needed (segment 2, seq 2 of
/// stream b) is removed too. `manifest.max_seq = 3` covers the new first
/// surviving segment (base 3), so a rule based on `max_seq` alone would
/// accept this directory and lose seq 2.
#[test]
fn missing_needed_wal_segment_below_manifest_max_seq_is_refused() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (cfg, model) = two_stream_reclaimed_prefix(&rt, d.path());
    remove_wal_segment(d.path(), 2);
    // Crash leftovers that a successful start would clean up must survive
    // the refusal: a manifest temp file, a WAL temp file, an orphan segment.
    std::fs::write(d.path().join("MANIFEST.tmp"), b"partial").unwrap();
    std::fs::write(d.path().join("wal/00000000000000000009.wal.tmp"), b"tmp").unwrap();
    std::fs::create_dir_all(d.path().join("segments/orphan")).unwrap();
    std::fs::write(
        d.path().join("segments/orphan/0000000000000099.parquet"),
        b"x",
    )
    .unwrap();
    assert_wal_refused_twice(&rt, d.path(), &cfg, &model);
}

/// The start of the log recorded in the newest `SYNCED` slot.
fn wal_start(dir: &std::path::Path) -> Option<u64> {
    vraxelith_wal::watermark::read(&dir.join("wal"))
        .unwrap()
        .watermark()
        .unwrap()
        .start_base
}

/// A reclamation fault after flushed rows were published: the flush fails
/// fatally (engine read-only) and no acknowledged row is lost on restart.
/// - `wal-watermark-sync`: recording the new start fails; nothing unlinked.
/// - `wal-reclaim-before-unlink`: the new start is durable, nothing unlinked.
/// - `wal-reclaim-after-unlink`: one of several victims unlinked, directory
///   not synced.
///
/// In the last two, restart removes the remaining segments below the start.
#[test]
fn wal_reclamation_faults_are_fatal_and_lose_nothing() {
    let _scenario = fail::FailScenario::setup();
    for fp in [
        "wal-watermark-sync",
        "wal-reclaim-before-unlink",
        "wal-reclaim-after-unlink",
    ] {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        cfg.wal_segment_bytes = 4096;
        let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
        let mut model = Model::default();
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        rt.block_on(async {
            // Each large request fills a segment. The writer rotates after
            // acknowledging, so a final small request (too small to rotate)
            // makes the layout settled when it returns.
            for i in 1..=5 {
                let rows = if i < 5 { 100 } else { 1 };
                let r = synth::logs_request(i, 1, rows, BASE, 60_000_000_000);
                model.add(&key, &convert_logs(&r, 0).unwrap().batch);
                engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            }
        });
        let before = vraxelith_wal::segment_bases(&d.path().join("wal")).unwrap();
        // Everything is flushed below, so every segment but the active one is
        // a victim and the active one becomes the start.
        assert!(before.len() >= 4, "{fp}: {before:?}");
        let new_start = *before.last().unwrap();
        fail::cfg(fp, "return").unwrap();
        let err = rt.block_on(engine.flush(true)).unwrap_err();
        fail::remove(fp);
        assert!(matches!(err, Error::Fatal(_)), "{fp}: {err}");
        let r = synth::logs_request(9, 1, 1, BASE, 1_000);
        assert!(
            rt.block_on(engine.ingest("t", OtlpRequest::Logs(r)))
                .is_err(),
            "{fp}"
        );
        let after = vraxelith_wal::segment_bases(&d.path().join("wal")).unwrap();
        match fp {
            "wal-watermark-sync" => assert_eq!(after, before, "{fp}"),
            "wal-reclaim-before-unlink" => {
                assert_eq!(after, before, "{fp}");
                assert_eq!(wal_start(d.path()), Some(new_start), "{fp}");
            }
            _ => {
                assert_eq!(after, before[1..], "{fp}");
                assert_eq!(wal_start(d.path()), Some(new_start), "{fp}");
            }
        }
        drop(engine);
        let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
        model.check(&engine);
        // No segment below the start survives the restart.
        let reopened = vraxelith_wal::segment_bases(&d.path().join("wal")).unwrap();
        assert_eq!(reopened[0], new_start, "{fp}: {reopened:?}");
    }
}

/// Cancelling `compact()` while its blocking worker is paused at
/// `pause_at` (before the merge output is written, or before the merge's
/// manifest rename), then starting a flush of the same stream, then
/// releasing the worker. While the worker is publishing, the publication
/// lock must not be released: the flush must wait. While it is only
/// preparing, the flush may prepare and publish meanwhile (overlap): its
/// segment ids are its own. Either way segment ids must not collide, the
/// manifest must load (checksum), `verify` must pass, and the exact
/// acknowledged rows (a multiset, so duplicates count) must be present
/// before and after reopening.
fn cancelled_compaction_then_flush(pause_at: &str, via_maintenance: bool) {
    use std::collections::HashSet;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use std::sync::mpsc;
    use std::time::Duration;
    const BOUND: Duration = Duration::from_secs(10);

    let d = tempfile::tempdir().unwrap();
    // Compaction runs on its own runtime so that, after the test, shutting
    // it down waits (bounded) for any blocking worker left behind.
    let rt_c = rt();
    let rt = rt();
    let cfg = config(d.path());
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    rt.block_on(async {
        // Three flushed segments in one partition (eligible), then rows of
        // the same stream that only the later flush persists.
        for i in 1..=4 {
            let r = synth::logs_request(i, 1, 50, BASE, 10_000_000_000);
            model.add(&key, &convert_logs(&r, 0).unwrap().batch);
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            if i < 4 {
                engine.flush(true).await.unwrap();
            }
        }
    });
    model.check(&engine);

    let (entered_tx, entered_rx) = mpsc::channel::<()>();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = std::sync::Mutex::new(release_rx);
    let armed = AtomicBool::new(true);
    fail::cfg_callback(pause_at, move || {
        if armed.swap(false, SeqCst) {
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(BOUND)
                .expect("never released");
        }
    })
    .unwrap();

    let e = engine.clone();
    // Cancelling `compact()` cancels its caller only. Cancelling
    // `run_maintenance` (the server aborts its task) does not stop the
    // workers it started: the compaction worker's round continues.
    let compaction = rt_c.spawn(async move {
        if via_maintenance {
            e.run_maintenance(Duration::from_secs(3600)).await;
            Ok(0)
        } else {
            e.compact().await
        }
    });
    entered_rx
        .recv_timeout(BOUND)
        .expect("merge worker never paused");
    compaction.abort();
    let cancelled = rt_c.block_on(async { tokio::time::timeout(BOUND, compaction).await });
    assert!(
        cancelled
            .expect("cancel timed out")
            .unwrap_err()
            .is_cancelled()
    );

    let e = engine.clone();
    let flush = rt.spawn(async move { e.flush(true).await });
    // While the worker is paused the flush must not get through.
    std::thread::sleep(Duration::from_millis(500));
    let flushed_while_paused = flush.is_finished();
    release_tx.send(()).unwrap();
    let flushed = rt
        .block_on(async { tokio::time::timeout(BOUND, flush).await })
        .expect("flush did not settle")
        .unwrap();
    if via_maintenance {
        // Shutdown joins the workers (still running on `rt_c`).
        rt.block_on(async { tokio::time::timeout(BOUND, engine.shutdown()).await })
            .expect("shutdown joins the workers")
            .unwrap();
    }
    // Settle any worker left behind by the cancelled caller (bounded).
    rt_c.shutdown_timeout(BOUND);
    fail::remove(pause_at);
    if pause_at.starts_with("manifest-") {
        assert!(
            !flushed_while_paused,
            "{pause_at}: the flush published while the cancelled compaction's worker \
             held the publication lock"
        );
    }
    flushed.unwrap();

    let manifest = Manifest::load(d.path()).unwrap().unwrap();
    let ids: Vec<u64> = manifest.all_segments().map(|s| s.id).collect();
    let unique: HashSet<u64> = ids.iter().copied().collect();
    assert_eq!(
        unique.len(),
        ids.len(),
        "{pause_at}: duplicate segment ids {ids:?}"
    );
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{pause_at}: {:?}", report.errors);
    model.check(&engine);
    drop(engine);
    let (engine, info) = rt.block_on(Engine::open(cfg)).unwrap();
    assert_eq!(info.wal_records_replayed, 0, "{pause_at}");
    model.check(&engine);
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{pause_at}: {:?}", report.errors);
}

#[test]
fn cancelled_compaction_cannot_overwrite_a_later_flush() {
    let _scenario = fail::FailScenario::setup();
    cancelled_compaction_then_flush("compaction-before-write", false);
}

#[test]
fn cancelled_maintenance_compaction_cannot_overwrite_a_later_flush() {
    let _scenario = fail::FailScenario::setup();
    cancelled_compaction_then_flush("compaction-before-write", true);
}

#[test]
fn cancelled_compaction_publication_cannot_race_a_later_flush() {
    let _scenario = fail::FailScenario::setup();
    cancelled_compaction_then_flush("manifest-before-rename", false);
}

/// Wait for a spawned task, failing instead of hanging after `bound`.
fn settle<T>(
    rt: &tokio::runtime::Runtime,
    what: &str,
    h: tokio::task::JoinHandle<T>,
    bound: std::time::Duration,
) -> T {
    rt.block_on(async { tokio::time::timeout(bound, h).await })
        .unwrap_or_else(|_| panic!("{what} still waiting {bound:?} after the WAL failed"))
        .unwrap()
}

/// A flush waits (`wait_committed`) for a WAL record whose write then fails;
/// a graceful shutdown waits behind that flush (manifest lock). Both must
/// finish with errors within a bounded time instead of waiting forever on a
/// poisoned WAL.
#[test]
fn flush_and_shutdown_waiting_on_a_failed_wal_write_finish_with_errors() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};
    const BOUND: Duration = Duration::from_secs(10);
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    let r = synth::logs_request(1, 1, 20, BASE, 1_000);
    rt.block_on(engine.ingest("t", OtlpRequest::Logs(r)))
        .unwrap();

    // Block the writer inside the next write.
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let release_rx = std::sync::Mutex::new(release_rx);
    let armed = AtomicBool::new(true);
    fail::cfg_callback("wal-write", move || {
        if armed.swap(false, SeqCst) {
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(BOUND)
                .expect("never released");
        }
    })
    .unwrap();
    // Signal once a commit waiter is about to sleep.
    let (parked_tx, parked_rx) = mpsc::channel();
    let parked_armed = AtomicBool::new(true);
    fail::cfg_callback("wal-wait-before-sleep", move || {
        if parked_armed.swap(false, SeqCst) {
            parked_tx.send(()).unwrap();
        }
    })
    .unwrap();

    let before = engine.stats().memtable_bytes;
    let e = engine.clone();
    let r = synth::logs_request(2, 1, 20, BASE, 1_000);
    let ingest = rt.spawn(async move { e.ingest("t", OtlpRequest::Logs(r)).await });
    entered_rx
        .recv_timeout(BOUND)
        .expect("writer never blocked");
    // The record is inserted into the memtable before its commit is awaited.
    let deadline = Instant::now() + BOUND;
    while engine.stats().memtable_bytes == before {
        assert!(
            Instant::now() < deadline,
            "record never reached the memtable"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let e = engine.clone();
    let flush = rt.spawn(async move { e.flush(true).await });
    parked_rx
        .recv_timeout(BOUND)
        .expect("flush never waited for the uncommitted record");
    let e = engine.clone();
    let shutdown = rt.spawn(async move { e.shutdown().await });

    fail::cfg("wal-partial-write", "return").unwrap();
    release_tx.send(()).unwrap();
    let ingested = settle(&rt, "ingest", ingest, BOUND);
    assert!(ingested.is_err(), "{ingested:?}");
    let flushed = settle(&rt, "flush", flush, BOUND);
    assert!(flushed.is_err(), "{flushed:?}");
    let shut = settle(&rt, "shutdown", shutdown, BOUND);
    assert!(shut.is_err(), "{shut:?}");
    fail::remove("wal-partial-write");
    fail::remove("wal-wait-before-sleep");
    fail::remove("wal-write");
}

/// RISKS R-37, remaining case: the whole `wal/` directory is lost. A write is
/// acknowledged under `sync = always` and not flushed (no segment holds it),
/// the engine is closed without flushing, and `wal/` is removed. Startup
/// must refuse with a corruption error and change nothing. Before the
/// manifest recorded `wal_required`, it opened an empty WAL and the
/// acknowledged rows were silently gone.
#[test]
fn lost_wal_directory_with_acknowledged_unflushed_rows_is_refused() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let cfg = config(d.path());
    assert_eq!(cfg.wal_sync, vraxelith_wal::SyncPolicy::Always);
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    {
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let r = synth::logs_request(1, 1, 50, BASE, 1_000);
        model.add(&key, &convert_logs(&r, 0).unwrap().batch);
        let out = rt
            .block_on(engine.ingest("t", OtlpRequest::Logs(r)))
            .unwrap();
        assert_eq!(out.accepted, 50);
        // Acknowledged (synced) but not flushed.
        assert!(engine.stats().wal_committed_seq >= out.seq.unwrap());
        assert_eq!((engine.stats().flushes, engine.stats().segments), (0, 0));
        model.check(&engine);
        drop(engine); // close without flushing
    }
    assert!(!tree(d.path()).keys().any(|k| k.starts_with("segments/")));
    assert!(wal_seqs(d.path()).contains(&1));
    std::fs::remove_dir_all(d.path().join("wal")).unwrap();
    // No segment exists: remove the empty segments/ as well, so the refused
    // opens must not create directories either.
    std::fs::remove_dir(d.path().join("segments")).unwrap();
    assert_lost_wal_refused_twice(&rt, d.path(), &cfg, |engine| {
        stream_rows(engine, &key).len()
    });
}

/// Two opens of a directory whose manifest requires a WAL that is gone:
/// both refuse with a corruption error, and no file or directory changes
/// (no replacement `wal/`). `rows` reports what an unexpected open found.
fn assert_lost_wal_refused_twice(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
    cfg: &vraxelith_storage::EngineConfig,
    rows: impl Fn(&Engine) -> usize,
) {
    assert!(Manifest::load(dir).unwrap().unwrap().wal_required);
    let (before, paths) = (tree(dir), listing(dir));
    for attempt in 1..=2 {
        match rt.block_on(Engine::open(cfg.clone())) {
            Err(Error::Corruption(msg)) => assert!(msg.contains("uses a WAL"), "{msg}"),
            Err(e) => panic!("attempt {attempt}: unexpected error {e}"),
            Ok((engine, info)) => panic!(
                "attempt {attempt}: opened ({} WAL records replayed) with {} rows",
                info.wal_records_replayed,
                rows(&engine)
            ),
        }
        assert_eq!(tree(dir), before, "attempt {attempt} changed files");
        assert_eq!(listing(dir), paths, "attempt {attempt} changed the tree");
        assert!(!dir.join("wal").exists());
    }
}

/// Every path under `dir`, directories included.
fn listing(dir: &std::path::Path) -> std::collections::BTreeSet<String> {
    let mut out = std::collections::BTreeSet::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            out.insert(p.strip_prefix(dir).unwrap().to_string_lossy().to_string());
            if p.is_dir() {
                stack.push(p);
            }
        }
    }
    out
}

/// Control: a backup made by `Engine::backup` legitimately has no `wal/`
/// (everything acknowledged was flushed into it). Its manifest copy says
/// `wal_required = false`, the source keeps `true`, and `backup()` returns
/// exactly what it wrote. Restoring it (opening a copy as a data directory)
/// succeeds with every row and sets the flag before serving. After one new
/// acknowledged, unflushed write, losing the restored WAL is refused.
#[test]
fn restored_backup_without_wal_opens_with_every_row() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let (src, backup, restored) = (
        d.path().join("src"),
        d.path().join("backup"),
        d.path().join("restored"),
    );
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(&src))).unwrap();
    rt.block_on(async {
        ingest_some(&engine, &mut model, 1, 4).await;
        engine.flush(true).await.unwrap();
        // More rows only in the WAL and memtables when the backup starts.
        ingest_some(&engine, &mut model, 2, 3).await;
    });
    let returned = rt.block_on(engine.backup(&backup)).unwrap();
    assert!(!backup.join("wal").exists(), "a backup has no WAL");
    let written = Manifest::load(&backup).unwrap().unwrap();
    assert_eq!(
        returned, written,
        "backup() must return the manifest it wrote"
    );
    assert!(!written.wal_required);
    assert!(
        Manifest::load(&src).unwrap().unwrap().wal_required,
        "source unchanged"
    );
    drop(engine);
    assert!(Manifest::load(&src).unwrap().unwrap().wal_required);

    copy_tree(&backup, &restored);
    let (engine, info) = rt.block_on(Engine::open(config(&restored))).unwrap();
    assert_eq!(info.wal_records_replayed, 0);
    assert!(info.wal_required_published);
    assert!(Manifest::load(&restored).unwrap().unwrap().wal_required);
    model.check(&engine);
    assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
    // A new acknowledged write, not flushed; it survives a restart.
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let r = synth::logs_request(77, 1, 10, BASE, 1_000);
    model.add(&key, &convert_logs(&r, 0).unwrap().batch);
    rt.block_on(engine.ingest("t", OtlpRequest::Logs(r)))
        .unwrap();
    drop(engine);
    let (engine, info) = rt.block_on(Engine::open(config(&restored))).unwrap();
    assert_eq!(info.wal_records_replayed, 1);
    assert!(!info.wal_required_published);
    model.check(&engine);
    drop(engine); // still unflushed
    std::fs::remove_dir_all(restored.join("wal")).unwrap();
    assert_lost_wal_refused_twice(&rt, &restored, &config(&restored), |e| {
        stream_rows(e, &key).len()
    });
}

/// After a clean shutdown every row is in segments, but the manifest cannot
/// know the WAL held nothing: removing `wal/` is refused too (documented
/// conservative case).
#[test]
fn lost_wal_directory_after_clean_shutdown_is_refused() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(ingest_some(&engine, &mut model, 1, 3));
    rt.block_on(engine.shutdown()).unwrap();
    drop(engine);
    std::fs::remove_dir_all(d.path().join("wal")).unwrap();
    assert_lost_wal_refused_twice(&rt, d.path(), &config(d.path()), |_| 0);
}

/// `SYNCED` missing, or all zero, with the rest of `wal/` intact: refused
/// as well when the manifest requires a WAL.
#[test]
fn missing_or_zeroed_synced_with_a_required_wal_is_refused() {
    let _scenario = fail::FailScenario::setup();
    for zero in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut model = Model::default();
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(ingest_some(&engine, &mut model, 1, 3));
        rt.block_on(engine.shutdown()).unwrap();
        drop(engine);
        // A second clean cycle reclaims the segment holding the records, so
        // the WAL is one empty segment: without the flag, a missing SYNCED
        // would then read as a fresh WAL (the existing rule refuses only
        // when a segment holds data).
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        rt.block_on(engine.shutdown()).unwrap();
        drop(engine);
        let wal_dir = d.path().join("wal");
        let segs = vraxelith_wal::segment_bases(&wal_dir).unwrap();
        assert_eq!(segs.len(), 1);
        let seg = wal_dir.join(vraxelith_wal::segment_file_name(segs[0]));
        assert_eq!(std::fs::metadata(&seg).unwrap().len(), 32, "empty segment");
        let synced = d.path().join("wal").join(vraxelith_wal::WATERMARK_FILE);
        if zero {
            let len = std::fs::metadata(&synced).unwrap().len() as usize;
            std::fs::write(&synced, vec![0u8; len]).unwrap();
        } else {
            std::fs::remove_file(&synced).unwrap();
        }
        let before = tree(d.path());
        for attempt in 1..=2 {
            match rt.block_on(Engine::open(config(d.path()))) {
                Err(Error::Corruption(msg)) => assert!(msg.contains("uses a WAL"), "{msg}"),
                Err(e) => panic!("zero={zero} attempt {attempt}: unexpected error {e}"),
                Ok(_) => panic!("zero={zero} attempt {attempt}: opened without SYNCED"),
            }
            assert_eq!(tree(d.path()), before, "zero={zero} attempt {attempt}");
        }
    }
}

/// Publishing `wal_required = true` on the first open of a directory without
/// it (here a restored backup) fails before or after the manifest rename:
/// the open fails. The next open succeeds, with the WAL created by the
/// failed open, every row, and the flag set.
#[test]
fn interrupted_wal_required_publication_fails_the_open_and_recovers() {
    let _scenario = fail::FailScenario::setup();
    for fp in ["manifest-before-rename", "manifest-after-rename"] {
        let d = tempfile::tempdir().unwrap();
        let (src, restored) = (d.path().join("src"), d.path().join("restored"));
        let rt = rt();
        let mut model = Model::default();
        let (engine, _) = rt.block_on(Engine::open(config(&src))).unwrap();
        rt.block_on(ingest_some(&engine, &mut model, 1, 3));
        rt.block_on(engine.backup(&restored)).unwrap();
        drop(engine);
        assert!(!Manifest::load(&restored).unwrap().unwrap().wal_required);

        fail::cfg(fp, "return").unwrap();
        let r = rt.block_on(Engine::open(config(&restored)));
        fail::remove(fp);
        assert!(r.is_err(), "{fp}: the open must fail");
        drop(r);
        // The WAL was made durable before the publication was attempted.
        assert!(
            restored
                .join("wal")
                .join(vraxelith_wal::WATERMARK_FILE)
                .exists()
        );
        let published = Manifest::load(&restored).unwrap().unwrap().wal_required;
        assert_eq!(published, fp == "manifest-after-rename", "{fp}");

        let (engine, info) = rt.block_on(Engine::open(config(&restored))).unwrap();
        assert_eq!(info.wal_required_published, !published, "{fp}");
        assert!(Manifest::load(&restored).unwrap().unwrap().wal_required);
        model.check(&engine);
    }
}

/// Normal reopens and ingests publish nothing for the flag: the manifest
/// version stays the same until a flush.
#[test]
fn wal_required_is_published_once() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut model = Model::default();
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert!(info.wal_required_published);
    let v = Manifest::load(d.path()).unwrap().unwrap().version;
    rt.block_on(ingest_some(&engine, &mut model, 1, 3));
    assert_eq!(Manifest::load(d.path()).unwrap().unwrap().version, v);
    drop(engine);
    for _ in 0..2 {
        let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        assert!(!info.wal_required_published);
        assert_eq!(info.manifest_version, v);
        assert_eq!(Manifest::load(d.path()).unwrap().unwrap().version, v);
        model.check(&engine);
    }
}

/// Rewrite `MANIFEST` as a format 1 envelope (as builds before the flag
/// wrote it): body without `wal_required`.
fn make_manifest_v1(dir: &std::path::Path) {
    let p = dir.join("MANIFEST");
    let mut env: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&p).unwrap()).unwrap();
    let mut body: serde_json::Value = serde_json::from_str(env["body"].as_str().unwrap()).unwrap();
    body.as_object_mut().unwrap().remove("wal_required");
    body["format_version"] = 1.into();
    let body = serde_json::to_string(&body).unwrap();
    env["format_version"] = 1.into();
    env["crc32c"] = crc32c::crc32c(body.as_bytes()).into();
    env["body"] = body.into();
    std::fs::write(&p, serde_json::to_string(&env).unwrap()).unwrap();
}

/// A format 1 manifest (no flag) is adopted: the first open publishes
/// format 2 with `wal_required = true`, and from then on a lost `wal/` is
/// refused. A `wal/` lost *before* that first open cannot be detected (the
/// documented adoption limit): it opens without the unflushed rows.
#[test]
fn version_1_manifest_is_adopted_on_first_open() {
    let _scenario = fail::FailScenario::setup();
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let setup = |dir: &std::path::Path, rt: &tokio::runtime::Runtime, model: &mut Model| {
        let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
        let r = synth::logs_request(1, 1, 30, BASE, 1_000);
        model.add(&key, &convert_logs(&r, 0).unwrap().batch);
        rt.block_on(engine.ingest("t", OtlpRequest::Logs(r)))
            .unwrap();
        drop(engine); // unflushed
        make_manifest_v1(dir);
    };
    let rt = rt();
    // Adopted, then protected.
    let d = tempfile::tempdir().unwrap();
    let mut model = Model::default();
    setup(d.path(), &rt, &mut model);
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert!(info.wal_required_published);
    model.check(&engine);
    drop(engine);
    let env: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(d.path().join("MANIFEST")).unwrap()).unwrap();
    assert_eq!(env["format_version"], 2);
    assert!(Manifest::load(d.path()).unwrap().unwrap().wal_required);
    std::fs::remove_dir_all(d.path().join("wal")).unwrap();
    assert_lost_wal_refused_twice(&rt, d.path(), &config(d.path()), |e| {
        stream_rows(e, &key).len()
    });
    // Lost before adoption: undetectable.
    let d = tempfile::tempdir().unwrap();
    let mut model = Model::default();
    setup(d.path(), &rt, &mut model);
    std::fs::remove_dir_all(d.path().join("wal")).unwrap();
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert!(info.wal_required_published);
    assert_eq!(stream_rows(&engine, &key).len(), 0);
}

fn copy_tree(from: &std::path::Path, to: &std::path::Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_tree(&e.path(), &dst);
        } else {
            std::fs::copy(e.path(), dst).unwrap();
        }
    }
}

/// The envelope's `format_version` is outside the CRC. A format 2 live
/// database (acknowledged, unflushed rows) whose envelope alone is changed
/// from 2 to 1 (body and CRC untouched) must not be read as format 1, which
/// would drop `wal_required`: with `wal/` removed, two opens refuse, the
/// surviving tree is unchanged and no WAL is created.
#[test]
fn envelope_version_disagreeing_with_the_body_is_refused() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let cfg = config(d.path());
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    {
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        let r = synth::logs_request(1, 1, 40, BASE, 1_000);
        rt.block_on(engine.ingest("t", OtlpRequest::Logs(r)))
            .unwrap();
        assert_eq!(engine.stats().segments, 0);
        drop(engine); // acknowledged, not flushed
    }
    let p = d.path().join("MANIFEST");
    let text = std::fs::read_to_string(&p).unwrap();
    let mut env: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(env["format_version"], 2);
    let body: serde_json::Value = serde_json::from_str(env["body"].as_str().unwrap()).unwrap();
    assert_eq!(
        (body["format_version"].clone(), body["wal_required"].clone()),
        (2.into(), true.into())
    );
    env["format_version"] = 1.into();
    std::fs::write(&p, serde_json::to_string(&env).unwrap()).unwrap();
    std::fs::remove_dir_all(d.path().join("wal")).unwrap();
    let (before, paths) = (tree(d.path()), listing(d.path()));
    for attempt in 1..=2 {
        match rt.block_on(Engine::open(cfg.clone())) {
            Err(Error::Corruption(msg)) => assert!(msg.contains("format"), "{msg}"),
            Err(e) => panic!("attempt {attempt}: unexpected error {e}"),
            Ok((engine, info)) => panic!(
                "attempt {attempt}: opened as format 1 (wal_required published: {}) with {} \
                 of 40 acknowledged rows; WAL recreated: {}",
                info.wal_required_published,
                stream_rows(&engine, &key).len(),
                d.path().join("wal").exists()
            ),
        }
        assert_eq!(tree(d.path()), before, "attempt {attempt} changed files");
        assert_eq!(
            listing(d.path()),
            paths,
            "attempt {attempt} changed the tree"
        );
        assert!(
            !d.path().join("wal").exists(),
            "attempt {attempt} created a WAL"
        );
    }
}

/// A failpoint paused on its first hit. `wait_reached` returns once the hit
/// is blocked; `release` lets it continue (idempotent). Dropping the pause
/// releases it too, so a failing assertion cannot leave a writer blocked
/// forever (the runtime's drop would wait for it).
struct Pause {
    state: Arc<(std::sync::Mutex<(bool, bool)>, std::sync::Condvar)>,
}

impl Pause {
    fn first_hit(fp: &str) -> Pause {
        let state = Arc::new((
            std::sync::Mutex::new((false, false)),
            std::sync::Condvar::new(),
        ));
        let first = Arc::new(AtomicBool::new(true));
        let st = state.clone();
        fail::cfg_callback(fp, move || {
            if first.swap(false, Ordering::SeqCst) {
                let (m, cv) = &*st;
                let mut g = m.lock().unwrap();
                g.0 = true;
                cv.notify_all();
                while !g.1 {
                    g = cv.wait(g).unwrap();
                }
            }
        })
        .unwrap();
        Pause { state }
    }

    fn wait_reached(&self) {
        let (m, cv) = &*self.state;
        let g = m.lock().unwrap();
        let (g, t) = cv
            .wait_timeout_while(g, Duration::from_secs(10), |g| !g.0)
            .unwrap();
        assert!(!t.timed_out() && g.0, "failpoint not reached");
    }

    fn release(&self) {
        let (m, cv) = &*self.state;
        m.lock().unwrap().1 = true;
        cv.notify_all();
    }
}

impl Drop for Pause {
    fn drop(&mut self) {
        self.release();
    }
}

/// A blocking writer that outlives its async owner keeps the data directory
/// locked. A flush is paused inside its blocking segment write; its runtime
/// is then shut down without waiting, so every async owner (the caller, the
/// owned task, the engine itself) is dropped while the writer can still
/// write. A second open from an independent runtime must be refused until
/// the writer returns; afterwards the directory opens, the abandoned output
/// is removed as an orphan, and every acknowledged row is recovered.
#[test]
fn a_blocking_writer_that_outlives_its_owner_keeps_the_directory_locked() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let cfg = config(d.path());
    let mut model = Model::default();
    let rt1 = rt();
    let (engine, _) = rt1.block_on(Engine::open(cfg.clone())).unwrap();
    rt1.block_on(ingest_some(&engine, &mut model, 0, 10));
    let pause = Pause::first_hit("segment-before-sync");
    let weak = Arc::downgrade(&engine);
    let e = engine.clone();
    rt1.spawn(async move {
        let _ = e.flush(true).await;
    });
    drop(engine);
    pause.wait_reached();

    // The async owners go away while the writer is paused on its thread.
    rt1.shutdown_background();
    let t = Instant::now();
    while weak.upgrade().is_some() {
        assert!(t.elapsed() < Duration::from_secs(10), "engine not dropped");
        std::thread::sleep(Duration::from_millis(10));
    }

    let rt2 = rt();
    match rt2.block_on(Engine::open(cfg.clone())) {
        Err(Error::Config(m)) => assert!(m.contains("in use"), "{m}"),
        Ok(_) => panic!("opened while an abandoned writer can still write"),
        Err(e) => panic!("unexpected error: {e}"),
    }

    // Let the writer finish; its lease is the last one.
    pause.release();
    let t = Instant::now();
    let (engine, info) = loop {
        match rt2.block_on(Engine::open(cfg.clone())) {
            Ok(v) => break v,
            Err(Error::Config(m)) if m.contains("in use") => {
                assert!(t.elapsed() < Duration::from_secs(10), "still locked");
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    };
    fail::remove("segment-before-sync");
    assert!(info.orphan_files_removed >= 1, "abandoned output removed");
    let report = rt2.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&engine);
    rt2.block_on(engine.shutdown()).unwrap();
}

/// Owned work racing shutdown is either admitted and awaited, or refused
/// before it starts.
///
/// First, deterministically: an admitted flush paused in its segment write
/// keeps shutdown waiting; once shutdown has begun (ingest is refused),
/// a backup, a compaction and a flush are refused with `ShuttingDown`
/// without starting (the backup destination is never created). Releasing
/// the flush lets it and shutdown finish, and every acknowledged row is
/// durable.
///
/// Then, concurrently: a backup and a shutdown started together, in
/// alternating spawn order, many times. A backup that succeeds has written its manifest before shutdown
/// returns; a refused one has created nothing.
#[test]
fn owned_work_racing_shutdown_is_awaited_or_refused() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let out = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(ingest_some(&engine, &mut model, 0, 10));
    let pause = Pause::first_hit("segment-before-sync");
    let e = engine.clone();
    let flush = rt.spawn(async move { e.flush(true).await });
    pause.wait_reached();
    let e = engine.clone();
    let shut = rt.spawn(async move { e.shutdown().await });
    // Shutdown has begun once ingest is refused.
    rt.block_on(async {
        for i in 0.. {
            let r = synth::logs_request(9_000 + i, 1, 5, BASE, 1_000_000_000);
            let b = convert_logs(&r, 0).unwrap().batch;
            match engine.ingest("t", OtlpRequest::Logs(r)).await {
                Ok(_) => model.add(&StreamKey::new("t", vraxelith_model::Signal::Logs), &b),
                Err(Error::ShuttingDown) => break,
                Err(e) => panic!("unexpected error: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });
    // Refused at once; bounded, because admitted work would wait behind
    // the paused flush.
    let within = Duration::from_secs(5);
    let refused = |r: Result<Result<(), Error>, tokio::time::error::Elapsed>| {
        matches!(r, Ok(Err(Error::ShuttingDown)))
    };
    let dest = out.path().join("backup");
    let r = rt.block_on(async {
        tokio::time::timeout(within, async { engine.backup(&dest).await.map(|_| ()) }).await
    });
    assert!(refused(r), "backup after shutdown began must be refused");
    assert!(!dest.exists(), "a refused backup does not start");
    let r = rt.block_on(async {
        tokio::time::timeout(within, async { engine.compact().await.map(|_| ()) }).await
    });
    assert!(
        refused(r),
        "compaction after shutdown began must be refused"
    );
    let r = rt.block_on(async {
        tokio::time::timeout(within, async { engine.flush(true).await.map(|_| ()) }).await
    });
    assert!(refused(r), "flush after shutdown began must be refused");
    std::thread::sleep(Duration::from_millis(200));
    assert!(!shut.is_finished(), "shutdown waits for the admitted flush");
    pause.release();
    assert!(rt.block_on(flush).unwrap().unwrap() >= 1);
    rt.block_on(shut).unwrap().unwrap();
    fail::remove("segment-before-sync");
    drop(engine);
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    model.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();

    let (mut admitted, mut refused) = (0, 0);
    for i in 0..30 {
        let d = tempfile::tempdir().unwrap();
        let dest = out.path().join(format!("race-{i}"));
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        let mut model = Model::default();
        rt.block_on(ingest_some(&engine, &mut model, i, 4));
        let (backup, done_when_shut_down) = rt.block_on(async {
            let (e1, e2, to) = (engine.clone(), engine.clone(), dest.clone());
            // Alternate which one is spawned first.
            let (b, s) = if i % 2 == 0 {
                let b = tokio::spawn(async move { e1.backup(&to).await });
                (b, tokio::spawn(async move { e2.shutdown().await }))
            } else {
                let s = tokio::spawn(async move { e2.shutdown().await });
                (tokio::spawn(async move { e1.backup(&to).await }), s)
            };
            s.await.unwrap().unwrap();
            let done = dest.join("MANIFEST").exists();
            (b.await.unwrap(), done)
        });
        match backup {
            Ok(_) => {
                assert!(done_when_shut_down, "an admitted backup is awaited");
                admitted += 1;
            }
            Err(Error::ShuttingDown) => {
                assert!(!dest.exists(), "a refused backup does not start");
                refused += 1;
            }
            Err(e) => panic!("unexpected error: {e}"),
        }
    }
    eprintln!("racing backups: {admitted} admitted, {refused} refused");
}

/// Reusing a surviving `Arc<Engine>` after the runtime that ran its owned
/// work is shut down. A compaction is paused in its blocking merge before
/// the output write, on runtime A, while the test keeps an engine reference
/// outside it. Shutting runtime A down drops the owned task (and with it
/// the manifest lock) while the blocking writer can still write. A flush of
/// the same stream on the retained engine from runtime B must then either
/// be refused promptly or wait for the writer: it must not publish a segment
/// the old writer could still overwrite. After the writer is released and
/// has finished, reopening finds an intact manifest and exactly the
/// acknowledged rows.
#[test]
fn retained_engine_after_runtime_shutdown_cannot_collide_with_an_orphaned_writer() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let cfg = config(d.path());
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let mut model = Model::default();
    let rt_b = rt();
    let (engine, _) = rt_b.block_on(Engine::open(cfg.clone())).unwrap();
    rt_b.block_on(async {
        // Three flushed segments (eligible), then rows only a later flush
        // persists.
        for i in 1..=4 {
            let r = synth::logs_request(i, 1, 50, BASE, 10_000_000_000);
            model.add(&key, &convert_logs(&r, 0).unwrap().batch);
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            if i < 4 {
                engine.flush(true).await.unwrap();
            }
        }
    });

    let pause = Pause::first_hit("compaction-before-write");
    let rt_a = rt();
    let e = engine.clone();
    rt_a.spawn(async move {
        let _ = e.compact().await;
    });
    pause.wait_reached();
    // Runtime A goes away: its tasks are dropped, the paused blocking
    // writer is not (bounded wait, then return).
    rt_a.shutdown_timeout(Duration::from_millis(500));
    // The orphaned worker still holds the merge's memory reservation, at
    // least the compressed inputs it holds whole.
    let inputs: u64 = Manifest::load(d.path())
        .unwrap()
        .unwrap()
        .all_segments()
        .map(|s| s.file_bytes)
        .sum();
    assert!(engine.stats().maintenance_reserved_bytes >= inputs);

    // The retained engine, from runtime B.
    let e = engine.clone();
    let flush = rt_b.spawn(async move { e.flush(true).await });
    let settled = rt_b.block_on(async {
        tokio::time::timeout(Duration::from_secs(2), async {
            while !flush.is_finished() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .is_ok()
    });
    let while_paused = if settled {
        Some(rt_b.block_on(flush).unwrap())
    } else {
        None
    };
    pause.release();
    fail::remove("compaction-before-write");
    match &while_paused {
        // Prompt refusal to mutate the affected engine.
        Some(Err(e)) => eprintln!("flush refused while the orphaned writer ran: {e}"),
        // Serialization: the flush is still waiting for the writer.
        None => eprintln!("flush waited for the orphaned writer"),
        Some(Ok(n)) => panic!(
            "a flush published {n} segment(s) while an orphaned compaction writer \
             could still write"
        ),
    }
    // The reservation is released when the worker finishes, not before.
    let t = Instant::now();
    while engine.stats().maintenance_reserved_bytes > 0 {
        assert!(t.elapsed() < Duration::from_secs(10), "reservation kept");
        std::thread::sleep(Duration::from_millis(10));
    }
    let _ = rt_b.block_on(engine.shutdown());
    drop(engine);

    // The writer has finished once its directory lease is gone.
    let t = Instant::now();
    let (engine, _) = loop {
        match rt_b.block_on(Engine::open(cfg.clone())) {
            Ok(v) => break v,
            Err(Error::Config(m)) if m.contains("in use") => {
                assert!(t.elapsed() < Duration::from_secs(10), "still locked");
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("reopen failed: {e}"),
        }
    };
    let m = Manifest::load(d.path()).unwrap().unwrap();
    let ids: Vec<u64> = m.all_segments().map(|s| s.id).collect();
    let unique: std::collections::HashSet<u64> = ids.iter().copied().collect();
    assert_eq!(ids.len(), unique.len(), "segment ids are unique");
    assert!(ids.iter().all(|id| *id < m.next_segment_id));
    let report = rt_b.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&engine);
    rt_b.block_on(engine.shutdown()).unwrap();
}

/// Three flushed `t/logs` segments (eligible for a merge) and one memtable of
/// unflushed rows, all recorded in `model`.
fn three_segments_and_a_memtable(rt: &tokio::runtime::Runtime, engine: &Engine, model: &mut Model) {
    let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
    rt.block_on(async {
        for i in 1..=4 {
            let r = synth::logs_request(i, 1, 50, BASE, 10_000_000_000);
            model.add(&key, &convert_logs(&r, 0).unwrap().batch);
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            if i < 4 {
                engine.flush(true).await.unwrap();
            }
        }
    });
}

/// Reopen once every lease on the directory is gone (bounded).
fn reopen_when_unlocked(
    rt: &tokio::runtime::Runtime,
    cfg: &vraxelith_storage::EngineConfig,
) -> (Arc<Engine>, vraxelith_storage::RecoveryInfo) {
    let t = Instant::now();
    loop {
        match rt.block_on(Engine::open(cfg.clone())) {
            Ok(v) => return v,
            Err(Error::Config(m)) if m.contains("in use") => {
                assert!(t.elapsed() < Duration::from_secs(10), "still locked");
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("reopen failed: {e}"),
        }
    }
}

/// Preparation and publication are separate steps. Paused after a flush's
/// or a merge's files are written and synced (`flush-prepared`,
/// `compaction-prepared`) and before publication: the manifest is
/// unchanged, the output exists only as an unreferenced file, and readers
/// see every original row exactly once (memtable rows, or the merge
/// inputs). A restart at that point (the operation's runtime goes away, the
/// engine is dropped) removes the output as an orphan and recovers every
/// acknowledged row from the unchanged manifest and the WAL.
///
/// Segment ids: the flush (two partitions) reserved two ids and the merge
/// one, and none was published. The reopen removes those orphans before
/// anything is written, every live file is left byte-identical, and only
/// then are the same ids handed out again: rerunning the operation reuses
/// them without touching a live file or losing a row.
#[test]
fn prepared_unpublished_output_is_invisible_and_a_restart_recovers_every_row() {
    let _scenario = fail::FailScenario::setup();
    for merge in [false, true] {
        let fp = if merge {
            "compaction-prepared"
        } else {
            "flush-prepared"
        };
        let d = tempfile::tempdir().unwrap();
        let cfg = config(d.path());
        let mut model = Model::default();
        let rt_b = rt();
        let (engine, _) = rt_b.block_on(Engine::open(cfg.clone())).unwrap();
        three_segments_and_a_memtable(&rt_b, &engine, &mut model);
        // A second partition in the memtable: the flush writes two files.
        let r = synth::logs_request(5, 1, 50, BASE + 120_000_000_000, 10_000_000_000);
        let key = StreamKey::new("t", vraxelith_model::Signal::Logs);
        model.add(&key, &convert_logs(&r, 0).unwrap().batch);
        rt_b.block_on(engine.ingest("t", OtlpRequest::Logs(r)))
            .unwrap();
        let before = Manifest::load(d.path()).unwrap().unwrap();
        let before_ids: Vec<u64> = before.all_segments().map(|s| s.id).collect();
        // Every live file: segments and their trace-filter sidecars.
        let live: Vec<(std::path::PathBuf, Vec<u8>)> = before
            .all_segments()
            .flat_map(|s| std::iter::once(&s.path).chain(&s.trace_filter_path))
            .map(|rel| {
                let p = d.path().join(rel);
                let bytes = std::fs::read(&p).unwrap();
                (p, bytes)
            })
            .collect();
        let reserved: Vec<u64> = (before.next_segment_id..)
            .take(if merge { 1 } else { 2 })
            .collect();
        let outs: Vec<std::path::PathBuf> = reserved
            .iter()
            .flat_map(|id| {
                ["parquet", "tfilter"]
                    .map(|ext| d.path().join(format!("segments/t/logs/{id:016}.{ext}")))
            })
            .collect();

        // `rt_a` is declared first so that, on a failed assertion, the
        // pause is released (dropped) before the runtime waits for its
        // blocking threads.
        let rt_a = rt();
        let pause = Pause::first_hit(fp);
        let e = engine.clone();
        rt_a.spawn(async move {
            let _ = if merge {
                e.compact().await.map(|_| ())
            } else {
                e.flush(true).await.map(|_| ())
            };
        });
        pause.wait_reached();
        assert!(
            outs.iter().all(|o| o.exists()),
            "{fp}: the output is prepared under the reserved ids"
        );
        let now = Manifest::load(d.path()).unwrap().unwrap();
        assert_eq!(now.version, before.version, "{fp}: nothing published");
        assert_eq!(
            now.all_segments().map(|s| s.id).collect::<Vec<_>>(),
            before_ids
        );
        // Readers: every original row exactly once, from the memtable or
        // the still-visible inputs; the prepared output is not visible.
        model.check(&engine);

        // Restart at this point.
        rt_a.shutdown_timeout(Duration::from_millis(500));
        drop(engine);
        pause.release();
        fail::remove(fp);
        let (engine, info) = reopen_when_unlocked(&rt_b, &cfg);
        assert_eq!(info.orphan_files_removed, outs.len() as u64, "{fp}");
        assert!(
            outs.iter().all(|o| !o.exists()),
            "{fp}: the unpublished output is gone before any id is reused"
        );
        for (p, bytes) in &live {
            assert_eq!(&std::fs::read(p).unwrap(), bytes, "{fp}: {}", p.display());
        }
        let m = Manifest::load(d.path()).unwrap().unwrap();
        assert_eq!(
            m.all_segments().map(|s| s.id).collect::<Vec<_>>(),
            before_ids
        );
        let report = rt_b.block_on(engine.verify()).unwrap();
        assert!(report.errors.is_empty(), "{fp}: {:?}", report.errors);
        model.check(&engine);

        // The same ids, now reused by the rerun operation.
        rt_b.block_on(async {
            if merge {
                engine.compact().await.map(|_| ())
            } else {
                engine.flush(true).await.map(|_| ())
            }
        })
        .unwrap();
        let m = Manifest::load(d.path()).unwrap().unwrap();
        for id in &reserved {
            assert!(m.all_segments().any(|s| s.id == *id), "{fp}: id {id}");
        }
        for (p, bytes) in &live {
            let still_live = m.all_segments().any(|s| {
                std::iter::once(&s.path)
                    .chain(&s.trace_filter_path)
                    .any(|rel| d.path().join(rel) == *p)
            });
            if still_live {
                assert_eq!(&std::fs::read(p).unwrap(), bytes, "{fp}: {}", p.display());
            }
        }
        let report = rt_b.block_on(engine.verify()).unwrap();
        assert!(report.errors.is_empty(), "{fp}: {:?}", report.errors);
        model.check(&engine);
        rt_b.block_on(engine.shutdown()).unwrap();
        drop(engine);
        let (engine, _) = reopen_when_unlocked(&rt_b, &cfg);
        model.check(&engine);
        rt_b.block_on(engine.shutdown()).unwrap();
    }
}

/// An ambiguous manifest store: the rename happened but its directory sync
/// failed (`manifest-after-rename`), so the manifest on disk may reference
/// the new output. The publication fails (fatal) and must leave the prepared
/// output, and a merge's inputs, in place; the reopen then finds the
/// renamed manifest's files and every acknowledged row.
#[test]
fn an_ambiguous_manifest_store_leaves_potentially_referenced_output_in_place() {
    let _scenario = fail::FailScenario::setup();
    for merge in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let cfg = config(d.path());
        let mut model = Model::default();
        let rt = rt();
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        three_segments_and_a_memtable(&rt, &engine, &mut model);
        let before = Manifest::load(d.path()).unwrap().unwrap();
        let id = before.next_segment_id;
        let out = d.path().join(format!("segments/t/logs/{id:016}.parquet"));
        let inputs: Vec<std::path::PathBuf> = before
            .all_segments()
            .map(|s| d.path().join(&s.path))
            .collect();

        fail::cfg("manifest-after-rename", "return").unwrap();
        let r = rt.block_on(async {
            if merge {
                engine.compact().await.map(|_| ())
            } else {
                engine.flush(true).await.map(|_| ())
            }
        });
        fail::remove("manifest-after-rename");
        assert!(r.is_err(), "merge={merge}: the publication fails");
        assert!(out.exists(), "merge={merge}: prepared output left in place");
        if merge {
            assert!(inputs.iter().all(|p| p.exists()), "inputs left in place");
        }
        drop(engine);

        let (engine, _) = reopen_when_unlocked(&rt, &cfg);
        let m = Manifest::load(d.path()).unwrap().unwrap();
        assert!(
            m.all_segments().any(|s| s.id == id),
            "merge={merge}: the renamed manifest references the output"
        );
        let report = rt.block_on(engine.verify()).unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        model.check(&engine);
        rt.block_on(engine.shutdown()).unwrap();
    }
}

/// Maintenance memory is reserved before preparation work starts and
/// released when preparation ends, before publication. A flush holds at
/// least its estimate (4 x the memtable's accounted bytes) before the
/// memtable is concatenated and split (`flush-before-split`); a merge holds
/// at least its compressed inputs before writing (`compaction-before-write`).
/// At `flush-prepared` and `compaction-prepared` (files synced, nothing
/// published) nothing is reserved.
#[test]
fn maintenance_memory_is_reserved_before_preparation_and_released_before_publication() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let cfg = config(d.path());
    let mut model = Model::default();
    let rt_b = rt();
    let (engine, _) = rt_b.block_on(Engine::open(cfg.clone())).unwrap();
    three_segments_and_a_memtable(&rt_b, &engine, &mut model);
    let inputs: u64 = Manifest::load(d.path())
        .unwrap()
        .unwrap()
        .all_segments()
        .map(|s| s.file_bytes)
        .sum();
    let memtable = engine.stats().memtable_bytes;
    assert!(memtable > 0);

    let rt_a = rt();
    for (start, prepared, merge) in [
        ("flush-before-split", "flush-prepared", false),
        ("compaction-before-write", "compaction-prepared", true),
    ] {
        let at_start = Pause::first_hit(start);
        let at_prepared = Pause::first_hit(prepared);
        let e = engine.clone();
        let task = rt_a.spawn(async move {
            if merge {
                e.compact().await.map(|_| ())
            } else {
                e.flush(true).await.map(|_| ())
            }
        });
        at_start.wait_reached();
        let reserved = engine.stats().maintenance_reserved_bytes;
        let floor = if merge { inputs } else { 4 * memtable };
        assert!(reserved >= floor, "{start}: {reserved} < {floor}");
        at_start.release();
        at_prepared.wait_reached();
        let version = Manifest::load(d.path()).unwrap().unwrap().version;
        assert_eq!(
            engine.stats().maintenance_reserved_bytes,
            0,
            "{prepared}: released before publication"
        );
        at_prepared.release();
        rt_a.block_on(task).unwrap().unwrap();
        fail::remove(start);
        fail::remove(prepared);
        assert!(Manifest::load(d.path()).unwrap().unwrap().version > version);
        assert_eq!(engine.stats().maintenance_reserved_bytes, 0);
    }
    let s = engine.stats();
    assert!(s.compactions >= 1 && s.maintenance_reserved_peak_bytes >= inputs);
    model.check(&engine);
    let report = rt_b.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    rt_b.block_on(engine.shutdown()).unwrap();
}

/// Design 9.1 setup: three `t/logs` segments in one partition (`a, b, c`;
/// `b`'s request acknowledged twice, so rows are duplicated), and
/// acknowledged, unflushed rows in `t/spans`. With `old_a`, `a`'s rows are
/// 30 s older than `b` and `c`'s (same partition), for a retention cutoff
/// between them. Returns the model without `a`'s rows too.
fn overlap_setup(rt: &tokio::runtime::Runtime, engine: &Engine, old_a: bool) -> (Model, Model) {
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let spans = StreamKey::new("t", vraxelith_model::Signal::Traces);
    let (mut model, mut without_a) = (Model::default(), Model::default());
    rt.block_on(async {
        for i in 1..=3u64 {
            let base = if old_a && i > 1 {
                BASE + 30_000_000_000
            } else {
                BASE
            };
            let r = synth::logs_request(i, 1, 50, base, 1_000_000_000);
            let b = convert_logs(&r, 0).unwrap().batch;
            let times = if i == 2 { 2 } else { 1 };
            for _ in 0..times {
                model.add(&logs, &b);
                if i > 1 {
                    without_a.add(&logs, &b);
                }
                engine
                    .ingest("t", OtlpRequest::Logs(r.clone()))
                    .await
                    .unwrap();
            }
            engine.flush(true).await.unwrap();
        }
        let (r, _) = synth::traces_request(7, 20, 3, BASE, 1_000_000_000);
        let b = convert_spans(&r, 0).unwrap().batch;
        model.add(&spans, &b);
        without_a.add(&spans, &b);
        engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
    });
    (model, without_a)
}

fn stream_ids(m: &Manifest, key: &StreamKey) -> Vec<u64> {
    m.all_segments()
        .filter(|s| &s.stream == key)
        .map(|s| s.id)
        .collect()
}

/// Ingest spans until a memtable is due (frozen), recording them.
fn make_spans_flush_due(
    rt: &tokio::runtime::Runtime,
    engine: &Engine,
    cfg: &vraxelith_storage::EngineConfig,
    models: &mut [&mut Model],
) {
    let spans = StreamKey::new("t", vraxelith_model::Signal::Traces);
    rt.block_on(async {
        let mut seed = 100;
        while engine.stats().memtable_bytes < cfg.memtable_flush_bytes as u64 {
            let (r, _) = synth::traces_request(seed, 20, 3, BASE, 1_000_000_000);
            let b = convert_spans(&r, 0).unwrap().batch;
            for m in models.iter_mut() {
                m.add(&spans, &b);
            }
            engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
            seed += 1;
        }
    });
}

/// Design 9.1, steps 1-5. A merge of `a, b, c` is paused after its output
/// is prepared (`compaction-prepared`) and before it publishes. A flush
/// made due meanwhile must publish within 10 s. Released, the merge
/// publishes on the latest manifest: the final manifest holds the flush
/// output and the merge output and not `a, b, c`; `verify` passes; after a
/// reopen (no orphans) exactly the acknowledged rows, duplicates included,
/// are present. On `9a804f4` the flush waits for the paused merge's
/// manifest lock and times out.
#[test]
fn a_flush_publishes_while_a_prepared_merge_waits_to_publish() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let cfg = config(d.path());
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let spans = StreamKey::new("t", vraxelith_model::Signal::Traces);
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let (mut model, _) = overlap_setup(&rt, &engine, false);
    let before = Manifest::load(d.path()).unwrap().unwrap();
    let abc = stream_ids(&before, &logs);
    assert_eq!(abc.len(), 3);
    let out_id = before.next_segment_id;
    let out = d
        .path()
        .join(format!("segments/t/logs/{out_id:016}.parquet"));

    let rt_a = crate::rt();
    let pause = Pause::first_hit("compaction-prepared");
    let e = engine.clone();
    let merge = rt_a.spawn(async move { e.compact().await });
    pause.wait_reached();
    assert!(out.exists(), "the merge output is prepared");
    assert!(!stream_ids(&Manifest::load(d.path()).unwrap().unwrap(), &logs).contains(&out_id));

    make_spans_flush_due(&rt, &engine, &cfg, &mut [&mut model]);
    let flushed = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), engine.flush(false)).await
    });
    match flushed {
        Ok(Ok(n)) => assert!(n >= 1, "flushed {n}"),
        Ok(Err(e)) => panic!("flush failed: {e}"),
        Err(_) => panic!("the flush did not publish within 10 s while the merge was paused"),
    }
    let m = Manifest::load(d.path()).unwrap().unwrap();
    assert!(m.version > before.version);
    assert!(
        !stream_ids(&m, &spans).is_empty(),
        "the spans segment is published"
    );
    assert_eq!(stream_ids(&m, &logs), abc, "a, b, c still listed");
    model.check(&engine);

    pause.release();
    assert_eq!(rt_a.block_on(merge).unwrap().unwrap(), 1);
    fail::remove("compaction-prepared");
    let m = Manifest::load(d.path()).unwrap().unwrap();
    assert_eq!(
        stream_ids(&m, &logs),
        vec![out_id],
        "the merge output replaced a, b, c"
    );
    let ids: Vec<u64> = m.all_segments().map(|s| s.id).collect();
    let unique: std::collections::HashSet<u64> = ids.iter().copied().collect();
    assert_eq!(unique.len(), ids.len(), "ids are unique");
    assert!(ids.iter().all(|&i| i < m.next_segment_id));
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
    drop(engine);
    drop(rt_a);

    let (engine, info) = reopen_when_unlocked(&rt, &cfg);
    assert_eq!(info.orphan_files_removed, 0);
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
}

/// Design 9.1, retention variant. While the merge of `a, b, c` is paused
/// before publishing, retention removes `a`. The merge then finds an input
/// gone from the latest manifest: it publishes nothing and deletes its
/// prepared output (expired rows are not resurrected). After a reopen there
/// are no orphans, and the rows are the acknowledged ones minus `a`'s.
#[test]
fn a_prepared_merge_whose_input_retention_removed_is_discarded() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path());
    cfg.retention
        .insert(vraxelith_model::Signal::Logs, Duration::from_secs(60));
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let (_, without_a) = overlap_setup(&rt, &engine, true);
    let before = Manifest::load(d.path()).unwrap().unwrap();
    let abc = stream_ids(&before, &logs);
    let out_id = before.next_segment_id;
    let out = d
        .path()
        .join(format!("segments/t/logs/{out_id:016}.parquet"));

    let rt_a = crate::rt();
    let pause = Pause::first_hit("compaction-prepared");
    let e = engine.clone();
    let merge = rt_a.spawn(async move { e.compact().await });
    pause.wait_reached();
    // Cutoff 10 s after `a`'s rows, 20 s before `b` and `c`'s.
    let now = (BASE + 10_000_000_000 + 60_000_000_000) as i64;
    let removed = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), engine.apply_retention(now)).await
    });
    assert_eq!(
        removed.expect("retention runs during the pause").unwrap(),
        1
    );
    assert_eq!(
        stream_ids(&Manifest::load(d.path()).unwrap().unwrap(), &logs),
        abc[1..].to_vec()
    );

    pause.release();
    assert_eq!(rt_a.block_on(merge).unwrap().unwrap(), 0, "nothing merged");
    fail::remove("compaction-prepared");
    assert!(!out.exists(), "the stale output is deleted");
    assert_eq!(engine.stats().merge_stale_discards, 1);
    assert_eq!(
        stream_ids(&Manifest::load(d.path()).unwrap().unwrap(), &logs),
        abc[1..].to_vec()
    );
    without_a.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
    drop(engine);
    drop(rt_a);

    let (engine, info) = reopen_when_unlocked(&rt, &cfg);
    assert_eq!(info.orphan_files_removed, 0);
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    without_a.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
}

/// Design 9.1, fatal variant (walkthrough B). While a prepared merge waits
/// to publish, a flush publication fails (`manifest-before-rename`) and
/// makes the engine fatal. Released, the merge sees the fatal state at
/// publication: it returns the fatal error and stores, swaps and deletes
/// nothing (its output stays on disk, unreferenced). The reopen removes the
/// unreferenced files as orphans and recovers every acknowledged row.
#[test]
fn a_prepared_merge_queued_behind_a_fatal_publication_changes_nothing() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let cfg = config(d.path());
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let (model, _) = overlap_setup(&rt, &engine, false);
    let before = Manifest::load(d.path()).unwrap().unwrap();
    let abc = stream_ids(&before, &logs);
    let out_id = before.next_segment_id;
    let out = d
        .path()
        .join(format!("segments/t/logs/{out_id:016}.parquet"));

    let rt_a = crate::rt();
    let pause = Pause::first_hit("compaction-prepared");
    let e = engine.clone();
    let merge = rt_a.spawn(async move { e.compact().await });
    pause.wait_reached();
    fail::cfg("manifest-before-rename", "return").unwrap();
    let flushed = rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), engine.flush(true)).await
    });
    fail::remove("manifest-before-rename");
    assert!(
        flushed
            .expect("the flush publication is attempted")
            .is_err(),
        "the flush publication fails"
    );
    assert!(engine.stats().fatal.is_some());

    pause.release();
    match rt_a.block_on(merge).unwrap() {
        Err(Error::Fatal(_)) => {}
        other => panic!("the queued merge must return the fatal error, got {other:?}"),
    }
    fail::remove("compaction-prepared");
    assert!(out.exists(), "nothing deleted after the fatal error");
    assert_eq!(
        stream_ids(&Manifest::load(d.path()).unwrap().unwrap(), &logs),
        abc,
        "nothing stored"
    );
    assert_eq!(engine.snapshot(&logs).segments.len(), 3, "nothing swapped");
    drop(engine);
    drop(rt_a);

    let (engine, info) = reopen_when_unlocked(&rt, &cfg);
    assert!(
        info.orphan_files_removed >= 1,
        "the prepared output is an orphan"
    );
    assert!(!out.exists());
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
}

/// Backup during a paused, prepared merge: the backup flushes and copies
/// within 10 s (it does not wait for the merge), and the copy holds exactly
/// the published state: `a, b, c` and every acknowledged row, not the
/// unpublished merge output. The merge publishes after the backup.
#[test]
fn a_backup_completes_while_a_prepared_merge_waits_to_publish() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let cfg = config(d.path());
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let (model, _) = overlap_setup(&rt, &engine, false);
    let abc = stream_ids(&Manifest::load(d.path()).unwrap().unwrap(), &logs);

    let rt_a = crate::rt();
    let pause = Pause::first_hit("compaction-prepared");
    let e = engine.clone();
    let merge = rt_a.spawn(async move { e.compact().await });
    pause.wait_reached();
    let dest = d.path().join("backup");
    let copied = rt
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(10), engine.backup(&dest)).await
        })
        .expect("the backup does not wait for the paused merge")
        .unwrap();
    assert_eq!(stream_ids(&copied, &logs), abc);

    pause.release();
    assert_eq!(rt_a.block_on(merge).unwrap().unwrap(), 1);
    fail::remove("compaction-prepared");
    model.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
    drop(engine);
    drop(rt_a);

    let (copy, info) = rt.block_on(Engine::open(config(&dest))).unwrap();
    assert_eq!(info.orphan_files_removed, 0);
    let report = rt.block_on(copy.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&copy);
    rt.block_on(copy.shutdown()).unwrap();
}

/// Poll `f` every 10 ms until it returns `Some`, for at most `bound`.
fn poll<T>(bound: Duration, mut f: impl FnMut() -> Option<T>) -> Option<T> {
    let t = Instant::now();
    loop {
        if let Some(v) = f() {
            return Some(v);
        }
        if t.elapsed() > bound {
            return None;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

fn manifest_ids(dir: &std::path::Path, key: &StreamKey) -> Vec<u64> {
    stream_ids(&Manifest::load(dir).unwrap().unwrap(), key)
}

/// Ingest `t/logs` (or `t/spans`) requests until at least `bytes` of
/// memtable-accounted bytes went into that stream (with `bytes` >=
/// `memtable_flush_bytes`, one of its memtables froze), recording them;
/// `dup` acknowledges each request twice (duplicate rows). Counts what it
/// ingests rather than watching buffered bytes, which a concurrent flush
/// drains.
fn ingest_until_grown(
    rt: &tokio::runtime::Runtime,
    engine: &Engine,
    model: &mut Model,
    spans: bool,
    bytes: u64,
    seed: &mut u64,
    dup: bool,
) {
    let times = if dup { 2 } else { 1 };
    let mut added = 0u64;
    rt.block_on(async {
        while added < bytes {
            *seed += 1;
            let (key, batch, req) = if spans {
                let (r, _) = synth::traces_request(*seed, 20, 3, BASE, 1_000_000_000);
                let b = convert_spans(&r, 0).unwrap().batch;
                (
                    StreamKey::new("t", vraxelith_model::Signal::Traces),
                    b,
                    OtlpRequest::Traces(r),
                )
            } else {
                let r = synth::logs_request(*seed, 1, 50, BASE, 1_000_000_000);
                let b = convert_logs(&r, 0).unwrap().batch;
                (
                    StreamKey::new("t", vraxelith_model::Signal::Logs),
                    b,
                    OtlpRequest::Logs(r),
                )
            };
            for _ in 0..times {
                model.add(&key, &batch);
                added += vraxelith_storage::segment::batch_bytes(&batch) as u64;
                engine.ingest("t", req.clone()).await.unwrap();
            }
        }
    });
}

/// Design 9.2, the real background loop: only ingest and
/// `run_maintenance`, no explicit `flush()` or `compact()`. Background
/// flushes create three `t/logs` segments; the background merge of them is
/// paused after preparing (`compaction-prepared`). Spans ingested until a
/// memtable is due must appear as a segment in the on-disk manifest within
/// 10 s while the merge is still paused. Released, the merge publishes;
/// further ingest (duplicates included) is flushed by the flush worker;
/// `shutdown()` returns with both workers joined. After a reopen: the
/// manifest loads, `verify` passes, no orphans, exact rows. On `47c8940`
/// (one maintenance loop) the spans segment never appears while the merge
/// is paused.
#[test]
fn the_background_flush_worker_publishes_while_the_background_merge_is_paused() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path());
    cfg.memtable_hard_limit_bytes = 256 << 20;
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let spans = StreamKey::new("t", vraxelith_model::Signal::Traces);
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let pause = Pause::first_hit("compaction-prepared");
    let maint = rt.spawn(engine.clone().run_maintenance(Duration::from_millis(50)));
    let mut model = Model::default();
    let mut seed = 0;

    // Background flushes publish three logs segments (one partition).
    let flush_bytes = cfg.memtable_flush_bytes as u64;
    while manifest_ids(d.path(), &logs).len() < 3 {
        let dup = seed % 3 == 0;
        ingest_until_grown(&rt, &engine, &mut model, false, 1, &mut seed, dup);
        assert!(seed < 10_000, "background flushes never published");
    }
    // ... and the background merge of them reaches its pause.
    pause.wait_reached();
    let inputs = manifest_ids(d.path(), &logs);
    assert!(inputs.len() >= 3);

    // A spans memtable becomes due; its segment must be published within
    // 10 s while the merge stays paused.
    ingest_until_grown(
        &rt,
        &engine,
        &mut model,
        true,
        flush_bytes,
        &mut seed,
        false,
    );
    let published = poll(Duration::from_secs(10), || {
        (!manifest_ids(d.path(), &spans).is_empty()).then_some(())
    });
    assert!(
        published.is_some(),
        "no spans segment within 10 s while the background merge was paused"
    );
    assert_eq!(
        manifest_ids(d.path(), &logs),
        inputs,
        "the merge is still paused"
    );

    pause.release();
    let merged = poll(Duration::from_secs(10), || {
        let ids = manifest_ids(d.path(), &logs);
        (!inputs.iter().any(|i| ids.contains(i))).then_some(ids)
    })
    .expect("the released merge publishes");
    fail::remove("compaction-prepared");

    // More rows, duplicates included: the flush worker publishes them.
    ingest_until_grown(
        &rt,
        &engine,
        &mut model,
        false,
        flush_bytes,
        &mut seed,
        true,
    );
    poll(Duration::from_secs(10), || {
        let ids = manifest_ids(d.path(), &logs);
        ids.iter().any(|i| !merged.contains(i)).then_some(())
    })
    .expect("further ingest is flushed by the flush worker");
    model.check(&engine);

    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(10), engine.shutdown())
            .await
            .expect("shutdown returns")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), maint)
            .await
            .expect("both workers joined by shutdown")
            .unwrap();
    });
    drop(engine);
    let (engine, info) = reopen_when_unlocked(&rt, &cfg);
    assert_eq!(info.orphan_files_removed, 0);
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    model.check(&engine);
    rt.block_on(engine.shutdown()).unwrap();
}

/// Every directory (`None`) and file (its bytes) under `dir`, by relative
/// path.
fn entries(dir: &std::path::Path) -> std::collections::BTreeMap<String, Option<Vec<u8>>> {
    let mut out = std::collections::BTreeMap::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            let rel = p.strip_prefix(dir).unwrap().to_string_lossy().to_string();
            if p.is_dir() {
                out.insert(rel, None);
                stack.push(p);
            } else {
                out.insert(rel, Some(std::fs::read(&p).unwrap()));
            }
        }
    }
    out
}

/// Entries added, removed or changed from `a` to `b`.
fn entry_diff(
    a: &std::collections::BTreeMap<String, Option<Vec<u8>>>,
    b: &std::collections::BTreeMap<String, Option<Vec<u8>>>,
) -> Vec<String> {
    let mut d = Vec::new();
    for (k, v) in a {
        match b.get(k) {
            None => d.push(format!("removed {k}")),
            Some(w) if w != v => d.push(format!(
                "changed {k} ({} -> {} bytes)",
                v.as_ref().map_or(0, Vec::len),
                w.as_ref().map_or(0, Vec::len)
            )),
            _ => {}
        }
    }
    for k in b.keys().filter(|k| !a.contains_key(*k)) {
        d.push(format!("added {k}"));
    }
    d
}

/// Two consecutive opens must fail, and leave every directory entry and file
/// byte as it was before the first. One exception: startup takes the
/// directory lock first, so an absent `LOCK` may be created (empty); the
/// caller removes it beforehand so the exception is exercised. Returns the
/// error message of each attempt, checked against `want` after the files.
fn assert_refused_unchanged(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
    want: &[&str],
) -> Vec<String> {
    let before = entries(dir);
    assert!(!before.contains_key("LOCK"), "remove LOCK first");
    let mut allowed = before.clone();
    allowed.insert("LOCK".into(), Some(Vec::new()));
    let mut msgs = Vec::new();
    for attempt in 1..=2 {
        let msg = match rt.block_on(Engine::open(config(dir))) {
            Err(e) => e.to_string(),
            Ok((_, info)) => panic!("attempt {attempt}: opened ({info:?})"),
        };
        let changed = entry_diff(&allowed, &entries(dir));
        assert!(
            changed.is_empty(),
            "attempt {attempt} failed with {msg:?} but changed {changed:?}"
        );
        for w in want {
            assert!(msg.contains(w), "attempt {attempt}: {msg:?} lacks {w:?}");
        }
        msgs.push(msg);
    }
    msgs
}

/// A `MANIFEST.tmp` and an unlisted segment file, as an interrupted
/// publication and an unpublished flush would leave them; their bytes are
/// recognizable. Also removes `LOCK` (see `assert_refused_unchanged`).
fn plant_leftovers(dir: &std::path::Path) -> std::path::PathBuf {
    std::fs::write(dir.join("MANIFEST.tmp"), b"recognizable MANIFEST.tmp").unwrap();
    let orphan = dir.join("segments/t/logs/7777777777777777.parquet");
    std::fs::write(&orphan, b"recognizable unlisted segment").unwrap();
    std::fs::remove_file(dir.join("LOCK")).unwrap();
    orphan
}

/// Flushed segments (logs, and spans with trace filters), then two
/// acknowledged requests only in the WAL; the process then stops without a
/// shutdown.
fn database_with_segments_and_wal_rows(
    rt: &tokio::runtime::Runtime,
    dir: &std::path::Path,
) -> Model {
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
    rt.block_on(async {
        ingest_some(&engine, &mut model, 1, 4).await;
        engine.flush(true).await.unwrap();
        ingest_some(&engine, &mut model, 2, 2).await;
    });
    model.check(&engine);
    drop(engine);
    model
}

#[derive(Clone, Copy, Debug)]
enum SegmentDamage {
    Missing,
    Shorter,
    Longer,
}

/// Independent review: startup removed `MANIFEST.tmp` and unlisted segment
/// files before checking that every segment the manifest lists exists with
/// its recorded size. A listed segment is missing or has the wrong size:
/// two opens refuse, naming it, and change nothing (the leftovers an
/// operator may need stay). With the segment restored, the next open
/// removes the leftovers, replays the WAL rows and verifies clean.
fn listed_segment_damage_is_refused_before_cleanup(damage: SegmentDamage) {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let model = database_with_segments_and_wal_rows(&rt, d.path());
    let m = Manifest::load(d.path()).unwrap().unwrap();
    let seg = m.all_segments().next().unwrap().clone();
    let path = d.path().join(&seg.path);
    let original = std::fs::read(&path).unwrap();
    assert_eq!(original.len() as u64, seg.file_bytes);
    let orphan = plant_leftovers(d.path());
    let want_size = match damage {
        SegmentDamage::Missing => {
            std::fs::remove_file(&path).unwrap();
            None
        }
        SegmentDamage::Shorter => {
            std::fs::write(&path, &original[..original.len() - 1]).unwrap();
            Some(original.len() - 1)
        }
        SegmentDamage::Longer => {
            std::fs::write(&path, [&original[..], b"x"].concat()).unwrap();
            Some(original.len() + 1)
        }
    };
    let name = path.display().to_string();
    let detail = match want_size {
        None => "is missing".to_string(),
        Some(n) => format!("has {n} bytes, manifest says {}", seg.file_bytes),
    };
    assert_refused_unchanged(&rt, d.path(), &[&name, &detail, "left unchanged"]);

    std::fs::write(&path, &original).unwrap();
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert_eq!(info.orphan_files_removed, 1, "{damage:?}");
    assert!(!orphan.exists() && !d.path().join("MANIFEST.tmp").exists());
    assert_eq!(info.wal_records_replayed, 2);
    model.check(&engine);
    assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
}

#[test]
fn missing_listed_segment_is_refused_before_cleanup() {
    listed_segment_damage_is_refused_before_cleanup(SegmentDamage::Missing);
}

#[test]
fn shorter_listed_segment_is_refused_before_cleanup() {
    listed_segment_damage_is_refused_before_cleanup(SegmentDamage::Shorter);
}

#[test]
fn longer_listed_segment_is_refused_before_cleanup() {
    listed_segment_damage_is_refused_before_cleanup(SegmentDamage::Longer);
}

/// Append one record to the WAL of a closed database with the WAL's own
/// writer (valid framing, checksum and synced watermark), as kind `Logs`.
fn append_wal_record(rt: &tokio::runtime::Runtime, dir: &std::path::Path, payload: Vec<u8>) -> u64 {
    let cfg = config(dir);
    let mut w = vraxelith_wal::WalConfig::new(dir.join("wal"));
    w.segment_bytes = cfg.wal_segment_bytes;
    w.max_record_bytes = cfg.max_record_bytes;
    w.min_next_seq = Manifest::load(dir).unwrap().unwrap().max_seq + 1;
    let (wal, _) = vraxelith_wal::Wal::open(w).unwrap();
    let seq = rt
        .block_on(wal.append(vraxelith_model::Signal::Logs.as_u8(), payload.into()))
        .unwrap();
    wal.close().unwrap();
    seq
}

/// A logs request as the engine's WAL payload: (payload, its rows).
fn logs_payload(seed: u64) -> (Vec<u8>, arrow::array::RecordBatch) {
    use prost::Message;
    let r = synth::logs_request(seed, 1, 7, BASE, 1_000);
    let batch = convert_logs(&r, 0).unwrap().batch;
    let p = vraxelith_storage::payload::IngestPayload {
        signal: vraxelith_model::Signal::Logs,
        tenant: "t".into(),
        ingest_ns: 0,
        request: r.encode_to_vec().into(),
    };
    (p.encode().to_vec(), batch)
}

/// Independent review: the read-only WAL preflight refused only payloads
/// from an older converter and ignored every other `IngestPayload::decode`
/// error, so a record with valid framing and checksum but a payload header
/// this build refuses failed only during replay, after recovery had
/// changed files. The record is acknowledged and after the flushed rows,
/// so it must be replayed. Two opens refuse with the decoder's own error
/// (the scan reached it) and change nothing.
fn invalid_wal_payload_header_is_refused_before_recovery_changes_files(
    header: fn(Vec<u8>) -> Vec<u8>,
    want: &str,
) {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    database_with_segments_and_wal_rows(&rt, d.path());
    let (good, _) = logs_payload(9);
    let seq = append_wal_record(&rt, d.path(), header(good));
    assert!(wal_seqs(d.path()).contains(&seq));
    assert!(seq > Manifest::load(d.path()).unwrap().unwrap().max_seq);
    plant_leftovers(d.path());
    assert_refused_unchanged(&rt, d.path(), &["WAL payload", want]);
}

#[test]
fn wal_payload_with_an_unsupported_version_is_refused_before_recovery_changes_files() {
    invalid_wal_payload_header_is_refused_before_recovery_changes_files(
        |mut p| {
            p[0] = 99;
            p
        },
        "unsupported payload version 99",
    );
}

#[test]
fn wal_payload_with_a_truncated_header_is_refused_before_recovery_changes_files() {
    invalid_wal_payload_header_is_refused_before_recovery_changes_files(
        |p| p[..3].to_vec(),
        "truncated header",
    );
}

/// Control for the two tests above: the same database and the same way of
/// appending a record, with a valid payload. The open removes the
/// leftovers, replays all three WAL records (the appended one included)
/// and verifies clean.
#[test]
fn wal_record_appended_by_the_same_writer_with_a_valid_header_is_replayed() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut model = database_with_segments_and_wal_rows(&rt, d.path());
    let (good, batch) = logs_payload(9);
    append_wal_record(&rt, d.path(), good);
    model.add(&StreamKey::new("t", vraxelith_model::Signal::Logs), &batch);
    let orphan = plant_leftovers(d.path());
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert_eq!(info.orphan_files_removed, 1);
    assert!(!orphan.exists() && !d.path().join("MANIFEST.tmp").exists());
    assert_eq!(info.wal_records_replayed, 3);
    model.check(&engine);
    assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
}

/// What a WAL holds for replay: records after their stream's flush
/// checkpoint, their encoded bytes, the largest one, and the WAL segments
/// holding them; read-only.
struct Backlog {
    records: u64,
    bytes: u64,
    largest: u64,
    segments: usize,
}

fn backlog(dir: &std::path::Path) -> Backlog {
    let m = Manifest::load(dir).unwrap().unwrap();
    let flushed: std::collections::HashMap<StreamKey, u64> = m
        .streams
        .values()
        .filter_map(|e| e.key.clone().map(|k| (k, e.state.flushed_seq)))
        .collect();
    let wal = dir.join("wal");
    let mut b = Backlog {
        records: 0,
        bytes: 0,
        largest: 0,
        segments: 0,
    };
    for base in vraxelith_wal::segment_bases(&wal).unwrap() {
        let mut here = false;
        let p = wal.join(vraxelith_wal::segment_file_name(base));
        vraxelith_wal::scan_segment(&p, 64 << 20, |r| {
            let len = r.payload.len() as u64;
            let pl = vraxelith_storage::payload::IngestPayload::decode(r.kind, r.payload).unwrap();
            if r.seq
                > flushed
                    .get(&StreamKey::new(pl.tenant, pl.signal))
                    .copied()
                    .unwrap_or(0)
            {
                b.records += 1;
                b.bytes += len;
                b.largest = b.largest.max(len);
                here = true;
            }
            Ok(())
        })
        .unwrap();
        b.segments += here as usize;
    }
    b
}

/// A logs request whose encoding is mostly records the converter rejects
/// (invalid trace id length, 2 KB bodies), with `accepted` valid rows.
fn mixed_logs_request(
    seed: u64,
    accepted: usize,
) -> opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
    let mut r = synth::logs_request(seed, 1, accepted, BASE + seed * 1_000_000, 1_000_000);
    let sl = &mut r.resource_logs[0].scope_logs[0];
    let mut bad = sl.log_records[0].clone();
    bad.trace_id = vec![7; 3];
    bad.body = Some(AnyValue {
        value: Some(Value::StringValue("r".repeat(2000))),
    });
    sl.log_records.extend(std::iter::repeat_n(bad, 60));
    r
}

/// Through the normal ingest path (`wal_sync = always`): logs and spans,
/// a flushed prefix, then a backlog left only in the WAL: mixed-validity
/// logs requests (about 120 KB encoded, 40 rows accepted) and spans,
/// every fifth request ingested twice (duplicate rows). The process stops
/// without a final flush. Returns the expected rows.
fn recovery_backlog(rt: &tokio::runtime::Runtime, dir: &std::path::Path) -> Model {
    let logs = StreamKey::new("t", vraxelith_model::Signal::Logs);
    let spans = StreamKey::new("t", vraxelith_model::Signal::Traces);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(dir))).unwrap();
    rt.block_on(async {
        for i in 0..70u64 {
            for _ in 0..if i % 5 == 4 { 2 } else { 1 } {
                let r = mixed_logs_request(i, 40);
                model.add(&logs, &convert_logs(&r, 0).unwrap().batch);
                let o = engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
                assert_eq!((o.accepted, o.rejected), (40, 60));
                let (r, _) = synth::traces_request(i, 10, 3, BASE + i * 1_000_000, 1_000_000);
                model.add(&spans, &convert_spans(&r, 0).unwrap().batch);
                engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
            }
            if i == 9 {
                engine.flush(true).await.unwrap();
            }
        }
    });
    model.check(&engine);
    drop(engine);
    model
}

/// The recovery configuration: a 1 MiB recovery flush threshold (half the
/// memtable hard limit), so replaying the backlog flushes several times.
fn recovery_config(dir: &std::path::Path) -> vraxelith_storage::EngineConfig {
    let mut c = config(dir);
    c.memtable_hard_limit_bytes = 2 << 20;
    c
}

/// Source review: recovery collected every unflushed WAL payload before
/// converting any, so its memory grew with the encoded backlog. Replay now
/// reads and converts one record at a time: the encoded bytes it holds at
/// once (`replay_peak_payload_bytes`) are at most the largest record,
/// although the backlog spans many WAL segments. Recovery flushes run
/// during replay; every row is recovered exactly once (duplicates and the
/// flushed prefix included), `verify()` passes, and a second open gives the
/// same rows.
#[test]
fn incremental_replay_of_a_multi_segment_backlog_recovers_exact_rows() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let model = recovery_backlog(&rt, d.path());
    let b = backlog(d.path());
    assert!(b.segments >= 4, "backlog in {} WAL segments", b.segments);
    assert!(b.records >= 100 && b.bytes > 8 * b.largest);

    let (engine, info) = rt
        .block_on(Engine::open(recovery_config(d.path())))
        .unwrap();
    assert_eq!(info.wal_records_replayed, b.records);
    assert!(info.recovery_flushes >= 2, "{info:?}");
    assert!(
        info.replay_peak_payload_bytes <= b.largest,
        "replay held {} encoded bytes at once; the largest record is {} and the \
         backlog {}",
        info.replay_peak_payload_bytes,
        b.largest,
        b.bytes
    );
    model.check(&engine);
    assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
    drop(engine);
    let (engine, _) = rt
        .block_on(Engine::open(recovery_config(d.path())))
        .unwrap();
    model.check(&engine);
    assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
}

/// Recovery stops (`recovery-after-flush`) right after its first flush
/// during replay, as a crash would. That flush must not have reclaimed WAL
/// segments holding records replay had not read: the next open recovers
/// every row exactly once, and so does the one after.
#[test]
fn interruption_after_an_intermediate_recovery_flush_loses_nothing() {
    let _scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let model = recovery_backlog(&rt, d.path());
    let before = backlog(d.path());
    fail::cfg("recovery-after-flush", "1*return").unwrap();
    let e = rt
        .block_on(Engine::open(recovery_config(d.path())))
        .err()
        .expect("recovery interrupted");
    assert!(e.to_string().contains("recovery-after-flush"), "{e}");
    fail::remove("recovery-after-flush");
    let after = backlog(d.path());
    assert!(
        after.records < before.records,
        "the first flush published rows"
    );
    for _ in 0..2 {
        let (engine, _) = rt
            .block_on(Engine::open(recovery_config(d.path())))
            .unwrap();
        model.check(&engine);
        assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
    }
}
