//! Memtable byte budget (`memtable_hard_limit_bytes`) under concurrent
//! ingestion. The admission decision is made with the converted batch size
//! inside the ingest-order critical section, before WAL submission, so
//! concurrent requests cannot both be admitted against the same free room.

mod common;

use std::sync::{Arc, Barrier};

use common::{Model, config, stream_rows};
use vraxelith_model::{Signal, convert_logs, synth};
use vraxelith_storage::{Engine, Error, OtlpRequest, StreamKey, segment};

const BASE: u64 = 1_700_000_000_000_000_000;

/// Two requests that each fit in the free room, but not together, pass the
/// early check at the same time (a barrier on the
/// `ingest-after-early-admission` failpoint holds both until each has
/// passed it). Exactly one is admitted. The admitted batch is queryable and
/// survives a restart (WAL replay); the rejected one is retryable, never
/// reaches the WAL, and is absent after replay. After a flush frees room it
/// is accepted.
#[test]
fn concurrent_batches_that_only_fit_one_at_a_time_admit_exactly_one() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let key = StreamKey::new("t", Signal::Logs);
    let reqs = [
        synth::logs_request(1, 1, 200, BASE, 10_000_000_000),
        synth::logs_request(2, 1, 200, BASE, 10_000_000_000),
    ];
    let batches: Vec<_> = reqs
        .iter()
        .map(|r| convert_logs(r, 0).unwrap().batch)
        .collect();
    let sizes: Vec<usize> = batches.iter().map(segment::batch_bytes).collect();
    let mut cfg = config(d.path());
    // Room for either request, not both. The flush threshold equals the
    // limit, so one request alone does not freeze a memtable.
    cfg.memtable_hard_limit_bytes = sizes[0].max(sizes[1]) + sizes[0].min(sizes[1]) / 2;
    cfg.memtable_flush_bytes = cfg.memtable_hard_limit_bytes;
    let (engine, _) = rt.block_on(Engine::open(cfg.clone())).unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let b = barrier.clone();
    fail::cfg_callback("ingest-after-early-admission", move || {
        b.wait();
    })
    .unwrap();
    let results: Vec<_> = reqs
        .iter()
        .cloned()
        .map(|r| {
            let (h, e) = (rt.handle().clone(), engine.clone());
            std::thread::spawn(move || h.block_on(e.ingest("t", OtlpRequest::Logs(r))))
        })
        .collect::<Vec<_>>()
        .into_iter()
        .map(|t| t.join().unwrap())
        .collect();
    fail::remove("ingest-after-early-admission");

    let admitted: Vec<usize> = (0..2).filter(|i| results[*i].is_ok()).collect();
    assert_eq!(admitted.len(), 1, "exactly one admitted: {results:?}");
    let (won, lost) = (admitted[0], 1 - admitted[0]);
    match &results[lost] {
        Err(e @ Error::ResourceExhausted(_)) => assert!(e.is_retryable()),
        other => panic!("expected a retryable capacity rejection, got {other:?}"),
    }
    let st = engine.stats();
    assert_eq!(st.memtable_bytes as usize, sizes[won]);
    assert!(st.memtable_bytes as usize <= cfg.memtable_hard_limit_bytes);
    assert_eq!(st.backpressure_rejections, 1);
    let mut model = Model::default();
    model.add(&key, &batches[won]);
    model.check(&engine);
    assert_eq!(stream_rows(&engine, &key).len(), batches[won].num_rows());
    drop(engine);

    // Restart: WAL replay restores the admitted batch only.
    let (engine, info) = rt.block_on(Engine::open(cfg.clone())).unwrap();
    assert_eq!(info.wal_records_replayed, 1);
    model.check(&engine);

    // A flush frees room; the rejected request is accepted on retry.
    rt.block_on(engine.flush(true)).unwrap();
    let out = rt
        .block_on(engine.ingest("t", OtlpRequest::Logs(reqs[lost].clone())))
        .unwrap();
    assert_eq!(out.accepted as usize, batches[lost].num_rows());
    model.add(&key, &batches[lost]);
    model.check(&engine);
    scenario.teardown();
}
