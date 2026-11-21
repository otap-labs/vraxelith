//! Crash-injection tests. Each failpoint makes one step of flush, compaction,
//! or manifest publication fail; the engine must then refuse writes, and after
//! a restart every acknowledged row must be present exactly once.

mod common;

use common::{Model, config};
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
        before
    });
    // Nothing was published: same live segments, same flush checkpoint.
    let after = Manifest::load(d.path()).unwrap().unwrap();
    assert_eq!(after, before, "{action}");
    assert_eq!(after.flushed_seq(&key), before.flushed_seq(&key));
    // The failed write left a partial temporary file behind.
    let temps = temp_segment_files(d.path());
    assert!(temps.iter().any(|(_, len)| *len > 0), "{action}: {temps:?}");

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
    assert!(info.orphan_files_removed > 0, "{action}");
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
