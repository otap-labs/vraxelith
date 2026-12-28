mod common;

use std::sync::Arc;
use std::time::Duration;

use common::{Model, config, stream_rows};
use vraxelith_model::{Signal, convert_logs, convert_metrics, convert_spans, synth};
use vraxelith_storage::{Engine, Error, OtlpRequest, StreamKey};

const BASE: u64 = 1_700_000_000_000_000_000;

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

/// Build a random request; return it and the rows the converter accepts.
fn random_request(seed: u64) -> (OtlpRequest, arrow::array::RecordBatch) {
    let mut rng = synth::Rng::new(seed);
    let base = BASE + rng.below(10) * 60_000_000_000;
    match rng.below(3) {
        0 => {
            let r = synth::logs_request(
                seed,
                1 + rng.below(3) as usize,
                1 + rng.below(80) as usize,
                base,
                120_000_000_000,
            );
            let b = convert_logs(&r, 0).unwrap().batch;
            (OtlpRequest::Logs(r), b)
        }
        1 => {
            let (r, _) = synth::traces_request(
                seed,
                1 + rng.below(30) as usize,
                1 + rng.below(5) as usize,
                base,
                90_000_000_000,
            );
            let b = convert_spans(&r, 0).unwrap().batch;
            (OtlpRequest::Traces(r), b)
        }
        _ => {
            let r = synth::metrics_request(
                seed,
                1 + rng.below(4) as usize,
                1 + rng.below(6) as usize,
                base,
                15_000_000_000,
            );
            let b = convert_metrics(&r, 0).unwrap().batch;
            (OtlpRequest::Metrics(r), b)
        }
    }
}

#[test]
fn reference_model_across_flush_compaction_and_restarts() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut model = Model::default();
    let tenants = ["acme", "globex"];
    let mut seed = 0u64;
    for round in 0..6 {
        let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        if round > 0 {
            assert!(info.wal_records_replayed > 0 || info.segments > 0);
        }
        model.check(&engine);
        rt.block_on(async {
            for i in 0..60 {
                seed += 1;
                let tenant = tenants[(seed % 2) as usize];
                let (req, batch) = random_request(seed);
                let key = StreamKey::new(tenant, req.signal());
                let out = engine.ingest(tenant, req).await.unwrap();
                assert_eq!(out.accepted as usize, batch.num_rows());
                model.add(&key, &batch);
                match i % 20 {
                    7 => {
                        engine.flush(true).await.unwrap();
                    }
                    13 => {
                        engine.compact().await.unwrap();
                    }
                    _ => {}
                }
            }
        });
        model.check(&engine);
        // Crash: drop without shutdown. Memtables are lost; WAL must restore them.
        drop(engine);
    }
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    model.check(&engine);
    let report = rt.block_on(engine.verify()).unwrap();
    assert!(report.errors.is_empty(), "{:?}", report.errors);
    assert!(report.segments_checked > 0);
    let stats = engine.stats();
    assert!(
        stats.wal_segments < 20,
        "WAL must be truncated after flushes: {}",
        stats.wal_segments
    );
}

#[test]
fn concurrent_ingest_and_snapshots_are_consistent() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    let key = StreamKey::new("t", Signal::Traces);
    rt.block_on(async {
        let mut hs = Vec::new();
        for w in 0..8u64 {
            let e = engine.clone();
            hs.push(tokio::spawn(async move {
                let mut n = 0;
                for i in 0..40u64 {
                    let (r, _) = synth::traces_request(w * 1000 + i, 5, 2, BASE, 60_000_000_000);
                    n += e
                        .ingest("t", OtlpRequest::Traces(r))
                        .await
                        .unwrap()
                        .accepted;
                }
                n
            }));
        }
        // Readers: row counts never decrease while flush/compaction run.
        let e = engine.clone();
        let k = key.clone();
        let reader = tokio::spawn(async move {
            let mut last = 0;
            for _ in 0..50 {
                let n = tokio::task::block_in_place(|| stream_rows(&e, &k).len());
                assert!(n >= last, "visible rows went from {last} to {n}");
                last = n;
                e.flush(false).await.unwrap();
                e.compact().await.unwrap();
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        });
        let mut total = 0;
        for h in hs {
            total += h.await.unwrap();
        }
        reader.await.unwrap();
        assert_eq!(total, 8 * 40 * 10);
        engine.flush(true).await.unwrap();
        while engine.compact().await.unwrap() > 0 {}
        assert_eq!(
            tokio::task::block_in_place(|| stream_rows(&engine, &key).len()),
            3200
        );
    });
}

#[test]
fn trace_filter_prunes_segments() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut cfg = config(d.path());
    cfg.compaction.enabled = false;
    let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
    let mut all_ids = Vec::new();
    rt.block_on(async {
        for i in 0..5 {
            let (r, ids) = synth::traces_request(i, 200, 3, BASE, 1_000_000_000);
            all_ids.push(ids);
            engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
            engine.flush(true).await.unwrap();
        }
    });
    let snap = engine.snapshot(&StreamKey::new("t", Signal::Traces));
    assert_eq!(snap.segments.len(), 5);
    for (i, ids) in all_ids.iter().enumerate() {
        let hex = vraxelith_model::hex_lower(&ids[0]);
        let hits: Vec<usize> = snap
            .segments
            .iter()
            .enumerate()
            .filter(|(_, s)| s.may_contain_trace(&hex))
            .map(|(j, _)| j)
            .collect();
        assert!(hits.contains(&i), "no false negatives");
        assert!(
            hits.len() <= 2,
            "filter should prune most segments, got {hits:?}"
        );
    }
}

#[test]
fn retention_drops_expired_segments_and_files() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut cfg = config(d.path());
    cfg.retention
        .insert(Signal::Logs, Duration::from_secs(3600));
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let key = StreamKey::new("t", Signal::Logs);
    rt.block_on(async {
        engine
            .ingest(
                "t",
                OtlpRequest::Logs(synth::logs_request(1, 1, 50, BASE, 1_000)),
            )
            .await
            .unwrap();
        engine
            .ingest(
                "t",
                OtlpRequest::Logs(synth::logs_request(
                    2,
                    1,
                    50,
                    BASE + 7_200_000_000_000,
                    1_000,
                )),
            )
            .await
            .unwrap();
        engine.flush(true).await.unwrap();
    });
    let before = engine.snapshot(&key).segments;
    assert_eq!(before.len(), 2);
    let old_path = before
        .iter()
        .find(|s| s.meta.max_time < (BASE + 3_600_000_000_000) as i64)
        .unwrap()
        .path
        .clone();
    // A query holding a snapshot keeps the file alive.
    let held = engine.snapshot(&key);
    drop(before);
    let now = (BASE + 7_200_000_000_000 + 1_000) as i64;
    assert_eq!(rt.block_on(engine.apply_retention(now)).unwrap(), 1);
    assert!(
        old_path.exists(),
        "file referenced by a live snapshot must not be deleted"
    );
    drop(held);
    assert!(
        !old_path.exists(),
        "file must be deleted after the last reference"
    );
    assert_eq!(stream_rows(&engine, &key).len(), 50);
    drop(engine);
    let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
    assert_eq!(stream_rows(&engine, &key).len(), 50);
}

#[test]
fn backpressure_rejects_when_memory_budget_exceeded() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut cfg = config(d.path());
    cfg.memtable_flush_bytes = 1 << 20;
    cfg.memtable_hard_limit_bytes = 1 << 20;
    let (engine, _) = rt.block_on(Engine::open(cfg)).unwrap();
    let err = rt.block_on(async {
        for i in 0..1000 {
            if let Err(e) = engine
                .ingest(
                    "t",
                    OtlpRequest::Logs(synth::logs_request(i, 2, 200, BASE, 1_000)),
                )
                .await
            {
                return e;
            }
        }
        panic!("never hit the memory limit");
    });
    assert!(matches!(err, Error::ResourceExhausted(_)) && err.is_retryable());
    // After a flush, ingestion is accepted again.
    rt.block_on(engine.flush(true)).unwrap();
    rt.block_on(engine.ingest(
        "t",
        OtlpRequest::Logs(synth::logs_request(9, 1, 10, BASE, 1_000)),
    ))
    .unwrap();
}

#[test]
fn backup_is_a_consistent_openable_copy() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    let key = StreamKey::new("t", Signal::Traces);
    rt.block_on(async {
        for i in 0..10 {
            let (r, _) = synth::traces_request(i, 10, 2, BASE, 1_000);
            engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
        }
    });
    let dest = d.path().join("backup");
    rt.block_on(engine.backup(&dest)).unwrap();
    // Writes after the backup are not in it.
    let (r, _) = synth::traces_request(99, 10, 2, BASE, 1_000);
    rt.block_on(engine.ingest("t", OtlpRequest::Traces(r)))
        .unwrap();
    let want = 200;
    assert_eq!(stream_rows(&engine, &key).len(), want + 20);
    let (restored, _) = rt.block_on(Engine::open(config(&dest))).unwrap();
    assert_eq!(stream_rows(&restored, &key).len(), want);
    assert!(rt.block_on(restored.verify()).unwrap().errors.is_empty());
}

#[test]
fn corrupt_segment_is_detected_by_verify() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(async {
        engine
            .ingest(
                "t",
                OtlpRequest::Logs(synth::logs_request(1, 1, 100, BASE, 1_000)),
            )
            .await
            .unwrap();
        engine.flush(true).await.unwrap();
    });
    let handle = engine.snapshot(&StreamKey::new("t", Signal::Logs)).segments[0].clone();
    let seg = handle.path.clone();
    // A query has already checked this segment instance (the check is cached
    // per handle); verify must still check the bytes again.
    handle.verified_file().unwrap();
    let mut bytes = std::fs::read(&seg).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xFF;
    std::fs::write(&seg, bytes).unwrap();
    let r = rt.block_on(engine.verify()).unwrap();
    assert!(!r.errors.is_empty());
}

#[test]
fn tenants_are_isolated_and_validated() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(async {
        engine
            .ingest(
                "a",
                OtlpRequest::Logs(synth::logs_request(1, 1, 10, BASE, 1_000)),
            )
            .await
            .unwrap();
        engine
            .ingest(
                "b",
                OtlpRequest::Logs(synth::logs_request(2, 1, 20, BASE, 1_000)),
            )
            .await
            .unwrap();
        for bad in ["", "../x", "a/b", "-x", &"x".repeat(65)] {
            let r = engine
                .ingest(
                    bad,
                    OtlpRequest::Logs(synth::logs_request(3, 1, 1, BASE, 1)),
                )
                .await;
            assert!(matches!(r, Err(Error::InvalidArgument(_))), "{bad:?}");
        }
    });
    assert_eq!(
        stream_rows(&engine, &StreamKey::new("a", Signal::Logs)).len(),
        10
    );
    assert_eq!(
        stream_rows(&engine, &StreamKey::new("b", Signal::Logs)).len(),
        20
    );
    assert_eq!(engine.streams("a"), vec![StreamKey::new("a", Signal::Logs)]);
}

#[test]
fn graceful_shutdown_flushes_everything() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(async {
        engine
            .ingest(
                "t",
                OtlpRequest::Logs(synth::logs_request(1, 1, 10, BASE, 1_000)),
            )
            .await
            .unwrap();
        engine.shutdown().await.unwrap();
        assert!(matches!(
            engine
                .ingest(
                    "t",
                    OtlpRequest::Logs(synth::logs_request(1, 1, 10, BASE, 1_000))
                )
                .await,
            Err(Error::ShuttingDown)
        ));
    });
    drop(engine);
    let (engine, info) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert_eq!(
        info.wal_records_replayed, 0,
        "shutdown must leave nothing to replay"
    );
    assert_eq!(
        stream_rows(&engine, &StreamKey::new("t", Signal::Logs)).len(),
        10
    );
    let _ = Arc::strong_count(&engine);
}

#[test]
fn data_directory_is_exclusively_locked() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    assert!(matches!(
        rt.block_on(Engine::open(config(d.path()))),
        Err(Error::Config(_))
    ));
    drop(engine);
    rt.block_on(Engine::open(config(d.path()))).unwrap();
}

/// Compaction must not merge an input whose bytes no longer match the
/// checksum recorded in the manifest. Here one segment file is overwritten
/// with another valid segment, which still decodes: without the check,
/// compaction merged it (duplicating one batch and losing another) and wrote
/// the result under a fresh, valid checksum, hiding the corruption from
/// `verify`.
#[test]
fn compaction_refuses_an_input_that_does_not_match_its_checksum() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let key = StreamKey::new("t", Signal::Logs);
    let mut model = Model::default();
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(async {
        // Three segments in one partition, so compaction picks them.
        for i in 0..3u64 {
            let r = synth::logs_request(i, 1, 20, BASE + i * 1_000, 1_000_000);
            model.add(&key, &convert_logs(&r, 0).unwrap().batch);
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            engine.flush(true).await.unwrap();
        }
    });
    let segs = engine.snapshot(&key).segments;
    assert_eq!(segs.len(), 3);
    std::fs::copy(&segs[1].path, &segs[0].path).unwrap();
    let manifest = std::fs::read(d.path().join("MANIFEST")).unwrap();

    rt.block_on(async {
        match engine.compact().await {
            Err(Error::Corruption(m)) => {
                let name = segs[0].path.file_name().unwrap().to_string_lossy();
                assert!(m.contains(name.as_ref()), "{m}");
            }
            other => panic!("compaction must refuse the corrupt input, got {other:?}"),
        }
        // Nothing was published, and the engine is not read-only.
        assert_eq!(std::fs::read(d.path().join("MANIFEST")).unwrap(), manifest);
        let r = synth::logs_request(9, 1, 5, BASE + 9_000, 1_000_000);
        model.add(&key, &convert_logs(&r, 0).unwrap().batch);
        engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
        // verify still reports the input (here as a length mismatch).
        let report = engine.verify().await.unwrap();
        let name = segs[0].path.display().to_string();
        assert!(
            report.errors.iter().any(|e| e.contains(&name)),
            "{:?}",
            report.errors
        );
    });
}

/// Compaction streams its inputs (every signal) and relies on each being
/// sorted. A segment whose CRC matches the manifest but whose rows are out
/// of order exactly at the merge's batch boundary (row 65,536) must fail
/// the compaction before anything is published; the inputs stay live and
/// readable, and reopening removes the abandoned output.
#[test]
fn compaction_refuses_a_logs_input_out_of_sort_order_at_a_batch_boundary() {
    refuses_input_out_of_sort_order_at_a_batch_boundary(Signal::Logs);
}

#[test]
fn compaction_refuses_a_metrics_input_out_of_sort_order_at_a_batch_boundary() {
    refuses_input_out_of_sort_order_at_a_batch_boundary(Signal::Metrics);
}

#[test]
fn compaction_refuses_a_spans_input_out_of_sort_order_at_a_batch_boundary() {
    refuses_input_out_of_sort_order_at_a_batch_boundary(Signal::Traces);
}

/// A request of `signal` with `rows` rows (logs: one resource; metrics: five
/// point types x series x points; spans: traces of 5 spans) and its
/// converted batch.
fn ordered_request(
    signal: Signal,
    seed: u64,
    rows: usize,
) -> (OtlpRequest, arrow::array::RecordBatch) {
    match signal {
        Signal::Logs => {
            let r = synth::logs_request(seed, 1, rows, BASE, 10_000_000_000);
            let b = convert_logs(&r, 0).unwrap().batch;
            (OtlpRequest::Logs(r), b)
        }
        Signal::Metrics => {
            let (series, points) = if rows >= 100 {
                (rows / 500, 100)
            } else {
                (1, rows / 5)
            };
            // 100 ms apart: one 60 s test partition.
            let r = synth::metrics_request(seed, series, points, BASE, 100_000_000);
            let b = convert_metrics(&r, 0).unwrap().batch;
            assert_eq!(b.num_rows(), rows);
            (OtlpRequest::Metrics(r), b)
        }
        Signal::Traces => {
            // Start times within 10 s: one 60 s test partition.
            let (r, _) = synth::traces_request(seed, rows / 5, 5, BASE, 10_000_000_000);
            let b = convert_spans(&r, 0).unwrap().batch;
            assert_eq!(b.num_rows(), rows);
            (OtlpRequest::Traces(r), b)
        }
    }
}

fn refuses_input_out_of_sort_order_at_a_batch_boundary(signal: Signal) {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let key = StreamKey::new("t", signal);
    let mut model = Model::default();
    let mut cfg = config(d.path());
    // One flush = one segment, even for the large one.
    cfg.memtable_flush_bytes = 1 << 30;
    cfg.memtable_hard_limit_bytes = 2 << 30;
    // A budget for that flush reserve plus a full-size merge.
    cfg.maintenance_memory_bytes = cfg.flush_reserve_bytes() + (2 << 30);
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    rt.block_on(async {
        // Three segments in one partition; the second has more rows than
        // one merge batch.
        for (i, (requests, rows)) in [(1u64, 20usize), (14, 5_000), (1, 20)]
            .into_iter()
            .enumerate()
        {
            for j in 0..requests {
                let (r, b) = ordered_request(signal, i as u64 * 100 + j, rows);
                model.add(&key, &b);
                engine.ingest("t", r).await.unwrap();
            }
            engine.flush(true).await.unwrap();
        }
    });
    let segs = engine.snapshot(&key).segments;
    assert_eq!(segs.len(), 3);
    drop(segs);
    drop(engine);

    // Rewrite the large segment: the first 65,536 rows and the rest are each
    // sorted, but the rest starts below the first part's last row. Update its
    // length and CRC in the manifest so the checksum check passes.
    let mut m = vraxelith_storage::Manifest::load(d.path())
        .unwrap()
        .unwrap();
    let meta = &mut m.stream_mut(&key).segments[1];
    let path = d.path().join(&meta.path);
    let sorted = arrow::compute::concat_batches(
        &signal.schema(),
        &vraxelith_storage::segment::read_parquet(&path).unwrap(),
    )
    .unwrap();
    let n = sorted.num_rows();
    assert_eq!(n, 70_000);
    let batch = 64 * 1024;
    let bad = arrow::compute::concat_batches(
        &sorted.schema(),
        &[sorted.slice(n - batch, batch), sorted.slice(0, n - batch)],
    )
    .unwrap();
    let w = vraxelith_storage::segment::write_parquet(
        signal,
        &bad,
        &path,
        &vraxelith_storage::SegmentOptions::default(),
    )
    .unwrap();
    meta.file_bytes = w.bytes;
    meta.file_crc32c = w.crc32c;
    let next_id = m.next_segment_id;
    m.store(d.path()).unwrap();

    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    let manifest = std::fs::read(d.path().join("MANIFEST")).unwrap();
    rt.block_on(async {
        match engine.compact().await {
            Err(Error::Corruption(msg)) => {
                assert!(
                    msg.contains("out of sort order at a batch boundary (row 65536)"),
                    "{msg}"
                );
                let name = path.file_name().unwrap().to_string_lossy();
                assert!(msg.contains(name.as_ref()), "{msg}");
            }
            other => panic!("compaction must refuse the unsorted input, got {other:?}"),
        }
        // Nothing published; the engine stays writable; the refused merge
        // released its memory reservation.
        assert_eq!(std::fs::read(d.path().join("MANIFEST")).unwrap(), manifest);
        assert_eq!(engine.stats().maintenance_reserved_bytes, 0);
        let (r, b) = ordered_request(signal, 999, 5);
        model.add(&key, &b);
        engine.ingest("t", r).await.unwrap();
    });
    assert_eq!(engine.snapshot(&key).segments.len(), 3, "inputs still live");
    model.check(&engine);
    let out = path
        .parent()
        .unwrap()
        .join(format!("{next_id:016}.parquet"));
    let tmp = path
        .parent()
        .unwrap()
        .join(format!("{next_id:016}.parquet.tmp"));
    assert!(!out.exists(), "no output published");
    // The failed preparation removes its partial output: a retry would
    // use a fresh id and otherwise leave one more file per attempt.
    assert!(
        !tmp.exists(),
        "the failed write's temporary file is removed"
    );
    drop(engine);

    // Nothing left to remove on reopen; the inputs stay readable.
    let (engine, info) = rt.block_on(Engine::open(cfg)).unwrap();
    assert_eq!(info.orphan_files_removed, 0);
    assert!(!tmp.exists());
    assert_eq!(engine.snapshot(&key).segments.len(), 3);
    model.check(&engine);
}

/// A flush whose estimate exceeds the flush reserve (oversized) takes the
/// excess from the shared part; one that exceeds the whole maintenance
/// budget (exclusive) takes all of it. Both save every acknowledged row.
#[test]
fn oversized_and_exclusive_flushes_save_every_acknowledged_row() {
    for exclusive in [false, true] {
        let d = tempfile::tempdir().unwrap();
        let rt = rt();
        let mut cfg = config(d.path());
        // A tiny flush reserve: 4 x (1 KiB + 8 KiB). Each 20-row request
        // (about 4 KiB encoded) converts to more than 9 KiB, so each
        // memtable is oversized.
        cfg.memtable_flush_bytes = 1 << 10;
        cfg.max_record_bytes = 8 << 10;
        if exclusive {
            // A budget of only the flush reserve.
            cfg.compaction.enabled = false;
            cfg.maintenance_memory_bytes = cfg.flush_reserve_bytes();
        }
        let key = StreamKey::new("t", Signal::Logs);
        let mut model = Model::default();
        let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();
        rt.block_on(async {
            for i in 0..3 {
                let r = synth::logs_request(i, 1, 20, BASE + i * 1_000, 1_000);
                model.add(&key, &convert_logs(&r, 0).unwrap().batch);
                engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            }
            assert!(engine.flush(true).await.unwrap() >= 1);
        });
        let s = engine.stats();
        assert!(
            s.flush_memory_oversized >= 1,
            "exclusive={exclusive}: {s:?}"
        );
        if exclusive {
            assert!(s.flush_memory_exclusive >= 1 && s.flush_memory_overshoot_max_bytes > 0);
        } else {
            assert_eq!(s.flush_memory_exclusive, 0);
        }
        assert_eq!(s.maintenance_reserved_bytes, 0);
        assert_eq!(s.memtable_bytes, 0, "everything flushed");
        model.check(&engine);
        rt.block_on(engine.shutdown()).unwrap();
        drop(engine);
        let (engine, info) = rt.block_on(Engine::open(cfg)).unwrap();
        assert_eq!(info.wal_records_replayed, 0, "rows came from segments");
        model.check(&engine);
        assert!(rt.block_on(engine.verify()).unwrap().errors.is_empty());
    }
}

/// The merge holds each input to its manifest length at the read itself. A
/// segment enlarged after startup (here by 64 MiB, sparse) is refused as
/// corruption before it is read and before publication: the manifest and
/// the live inputs are unchanged, and nothing is left reserved or on disk.
#[test]
fn compaction_refuses_an_input_enlarged_after_startup() {
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let key = StreamKey::new("t", Signal::Logs);
    let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
    rt.block_on(async {
        for i in 0..3 {
            let r = synth::logs_request(i, 1, 50, BASE, 10_000_000_000);
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            engine.flush(true).await.unwrap();
        }
    });
    let segs = engine.snapshot(&key).segments;
    assert_eq!(segs.len(), 3);
    let target = segs[1].path.clone();
    let len = std::fs::metadata(&target).unwrap().len();
    assert_eq!(len, segs[1].meta.file_bytes);
    let paths: Vec<_> = segs.iter().map(|s| s.path.clone()).collect();
    drop(segs);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&target)
        .unwrap()
        .set_len(len + (64 << 20))
        .unwrap();
    let manifest = std::fs::read(d.path().join("MANIFEST")).unwrap();
    let files_before: Vec<_> = std::fs::read_dir(target.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();

    match rt.block_on(engine.compact()) {
        Err(Error::Corruption(msg)) => {
            let name = target.file_name().unwrap().to_string_lossy();
            assert!(msg.contains(name.as_ref()), "{msg}");
            assert!(
                msg.contains(&format!(
                    "has {} bytes, manifest says {len}",
                    len + (64 << 20)
                )),
                "refused on length, before reading: {msg}"
            );
        }
        other => panic!("compaction must refuse the enlarged input, got {other:?}"),
    }
    assert_eq!(std::fs::read(d.path().join("MANIFEST")).unwrap(), manifest);
    let s = engine.stats();
    assert_eq!((s.maintenance_reserved_bytes, s.compactions), (0, 0));
    let live: Vec<_> = engine
        .snapshot(&key)
        .segments
        .iter()
        .map(|s| s.path.clone())
        .collect();
    assert_eq!(live, paths, "inputs still live");
    assert!(paths.iter().all(|p| p.exists()));
    let mut files_after: Vec<_> = std::fs::read_dir(target.parent().unwrap())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    let mut files_before = files_before;
    files_before.sort();
    files_after.sort();
    assert_eq!(files_after, files_before, "no output left behind");
}

/// What one `ingest_handoff` callback saw: whether it ran, and the memtable
/// bytes and WAL position at that moment.
#[derive(Default)]
struct Handoff {
    ran: std::sync::atomic::AtomicBool,
    memtable_bytes: std::sync::atomic::AtomicU64,
}

fn handoff(engine: &Arc<Engine>, seen: &Arc<Handoff>) -> impl FnOnce() + Send + 'static {
    let (e, s) = (engine.clone(), seen.clone());
    move || {
        use std::sync::atomic::Ordering::SeqCst;
        assert!(!s.ran.swap(true, SeqCst), "runs once");
        s.memtable_bytes.store(e.stats().memtable_bytes, SeqCst);
    }
}

/// The server's transport charge passes to storage through `ingest_handoff`:
/// the callback runs once, after the batch is charged to the memtable
/// ledger (so the two charges overlap, never leave a gap), and is dropped
/// without running when ingestion ends earlier, with no WAL record.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ingest_handoff_runs_once_after_the_memtable_charge() {
    use std::sync::atomic::Ordering::SeqCst;
    let d = tempfile::tempdir().unwrap();
    let req = synth::logs_request(1, 1, 20, BASE, 1);
    let bytes = vraxelith_storage::segment::batch_bytes(&convert_logs(&req, 0).unwrap().batch);
    let mut cfg = config(d.path());
    cfg.memtable_hard_limit_bytes = bytes * 4;
    cfg.memtable_flush_bytes = bytes * 4;
    let (engine, _) = Engine::open(cfg).await.unwrap();

    let ok = Arc::new(Handoff::default());
    engine
        .ingest_handoff("t", OtlpRequest::Logs(req), handoff(&engine, &ok))
        .await
        .unwrap();
    assert!(ok.ran.load(SeqCst));
    let at_handoff = ok.memtable_bytes.load(SeqCst);
    assert!(at_handoff > 0, "charged to the memtable before the handoff");
    assert_eq!(at_handoff, engine.stats().memtable_bytes);
    assert_eq!(engine.stats().wal_committed_seq, 1);

    // Ends earlier: no accepted rows; a batch above the whole memtable
    // limit (permanent); a tenant name storage refuses.
    let mut invalid = synth::logs_request(2, 1, 2, BASE, 1);
    for r in &mut invalid.resource_logs[0].scope_logs[0].log_records {
        r.trace_id = vec![1; 7];
    }
    let large = synth::logs_request(3, 1, 400, BASE, 1);
    for (tenant, req) in [("t", invalid), ("t", large.clone()), ("bad/tenant", large)] {
        let seen = Arc::new(Handoff::default());
        let probe = handoff(&engine, &seen);
        let _ = engine
            .ingest_handoff(tenant, OtlpRequest::Logs(req), probe)
            .await;
        assert!(!seen.ran.load(SeqCst), "{tenant}: dropped, not run");
        assert_eq!(Arc::strong_count(&seen), 1, "{tenant}: callback dropped");
    }
    assert_eq!(engine.stats().wal_committed_seq, 1, "no WAL record");
    engine.shutdown().await.unwrap();
}
