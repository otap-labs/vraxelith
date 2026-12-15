//! Tenant floors, pressure relief and WAL admission (`memory-budget.md` §6.10).

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Barrier, mpsc};
use std::time::Duration;

use arrow::array::RecordBatch;
use common::{Model, config, stream_rows};
use vraxelith_model::{Signal, convert_logs, convert_spans, synth};
use vraxelith_storage::{
    AdmissionRefusals, Engine, EngineConfig, EngineStats, Error, IngestOutcome, OtlpRequest,
    StreamKey, segment,
};

const BASE: u64 = 1_700_000_000_000_000_000;

struct Batch {
    req: OtlpRequest,
    accepted: RecordBatch,
    rejected: u64,
}

impl Batch {
    fn new(req: OtlpRequest) -> Self {
        let conv = match &req {
            OtlpRequest::Logs(r) => convert_logs(r, 0),
            OtlpRequest::Traces(r) => convert_spans(r, 0),
            OtlpRequest::Metrics(_) => unreachable!(),
        }
        .unwrap();
        Self {
            req,
            accepted: conv.batch,
            rejected: conv.rejected,
        }
    }

    fn logs(id: u64, rows: usize) -> Self {
        Self::new(OtlpRequest::Logs(synth::logs_request(
            7,
            1,
            rows,
            BASE + id * 100_000,
            10_000,
        )))
    }

    // Same converted size, distinct timestamps for the recovery oracle.
    fn unit(id: u64) -> Self {
        Self::logs(id, 16)
    }

    fn traces(id: u64) -> Self {
        let (r, _) = synth::traces_request(7, 3, 2, BASE + id * 100_000, 10_000);
        Self::new(OtlpRequest::Traces(r))
    }

    fn bytes(&self) -> usize {
        segment::batch_bytes(&self.accepted)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Decision {
    Admit,
    Limit,
    Share,
    Capacity,
}

use Decision::{Admit, Capacity, Limit, Share};

struct Case {
    engine: Arc<Engine>,
    model: Model,
    _dir: tempfile::TempDir,
}

impl Case {
    async fn new(limit: usize, configure: impl FnOnce(&mut EngineConfig)) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(dir.path());
        cfg.memtable_hard_limit_bytes = limit;
        cfg.memtable_flush_bytes = limit;
        cfg.tenant_active_window = Duration::from_secs(3600);
        cfg.memtable_max_age = Duration::from_secs(3600);
        cfg.compaction.enabled = false;
        configure(&mut cfg);
        let (engine, _) = Engine::open(cfg).await.unwrap();
        Self {
            engine,
            model: Model::default(),
            _dir: dir,
        }
    }

    async fn send(&mut self, tenant: &str, b: &Batch, want: Decision) {
        let before = self.engine.stats();
        let result = self.engine.ingest(tenant, b.req.clone()).await;
        self.check(tenant, b, want, result, &before);
    }

    fn check(
        &mut self,
        tenant: &str,
        b: &Batch,
        want: Decision,
        result: vraxelith_storage::Result<IngestOutcome>,
        before: &EngineStats,
    ) {
        let after = self.engine.stats();
        let key = StreamKey::new(tenant, b.req.signal());
        // Check even streams that never had an admission.
        self.model.rows.entry(key.clone()).or_default();
        if want == Admit {
            let outcome = result.unwrap();
            let rows = b.accepted.num_rows() as u64;
            assert_eq!((outcome.accepted, outcome.rejected), (rows, b.rejected));
            assert_eq!(outcome.first_error.is_some(), b.rejected != 0);
            assert_eq!(
                after.wal_committed_seq,
                before.wal_committed_seq + u64::from(rows > 0)
            );
            assert_eq!(outcome.seq, (rows > 0).then_some(after.wal_committed_seq));
            self.model.add(&key, &b.accepted);
        } else {
            let err = result.unwrap_err();
            if want == Limit {
                assert!(matches!(err, Error::InvalidArgument(_)), "{tenant}: {err}");
            } else {
                assert!(
                    matches!(err, Error::ResourceExhausted(_)),
                    "{tenant}: {err}"
                );
            }
            assert_eq!(err.is_retryable(), want != Limit);
            assert_eq!(
                after.wal_committed_seq, before.wal_committed_seq,
                "{tenant}: {want:?}"
            );
            let counts = |c: AdmissionRefusals| [c.limit, c.share, c.capacity];
            let delta = [
                u64::from(want == Limit),
                u64::from(want == Share),
                u64::from(want == Capacity),
            ];
            for (prev, next) in [
                (before.admission_refusals, after.admission_refusals),
                (
                    before
                        .admission_refusals_by_tenant
                        .get(tenant)
                        .copied()
                        .unwrap_or_default(),
                    after.admission_refusals_by_tenant[tenant],
                ),
            ] {
                assert_eq!(
                    counts(next),
                    std::array::from_fn(|i| counts(prev)[i] + delta[i])
                );
            }
        }
        assert!(after.memtable_bytes <= self.engine.config().memtable_hard_limit_bytes as u64);
    }

    async fn units(&mut self, tenant: &str, ids: std::ops::Range<u64>) {
        for id in ids {
            self.send(tenant, &Batch::unit(id), Admit).await;
        }
    }

    // Drop without shutdown's forced flush: recover both published segments
    // and the unflushed WAL tail, including the absence of refused rows.
    async fn reopen(self) {
        self.model.check(&self.engine);
        let cfg = self.engine.config().clone();
        drop(self.engine);
        let (e, _) = Engine::open(cfg).await.unwrap();
        self.model.check(&e);
    }
}

#[tokio::test]
async fn overlapping_snapshots_keep_one_charge_until_the_last_batch_drops() {
    let u = Batch::unit(0).bytes();
    for reverse in [false, true] {
        let mut c = Case::new(u, |_| {}).await;
        c.units("t", 0..1).await;
        let key = StreamKey::new("t", Signal::Logs);
        let mut readers = [c.engine.snapshot(&key), c.engine.snapshot(&key)];
        assert_eq!(c.engine.stats().memtable_charged_bytes, u as u64);
        assert_eq!(c.engine.stats().memtable_retained_bytes, 0);
        if reverse {
            readers.reverse();
        }
        c.engine.flush(true).await.unwrap();
        let [first, second] = readers;
        assert_eq!(first.mem[0].num_rows(), 16);
        assert_eq!(second.mem[0].num_rows(), 16);
        let st = c.engine.stats();
        assert_eq!(st.memtable_bytes, 0);
        assert_eq!(st.memtable_retained_bytes, u as u64);
        assert_eq!(st.memtable_charged_bytes, u as u64);
        assert_eq!(st.memtable_retained_bytes_by_tenant["t"], u);
        let next = Batch::unit(1);
        c.send("t", &next, Capacity).await;
        drop(first);
        let batch = second.mem[0].clone();
        drop(second);
        c.send("t", &next, Capacity).await;
        drop(batch);
        assert_eq!(c.engine.stats().memtable_charged_bytes, 0);
        c.send("t", &next, Admit).await;
        c.reopen().await;
    }
}

#[tokio::test]
async fn publication_releases_unshared_entries_and_tracks_nested_and_validity_buffers() {
    let mut c = Case::new(1 << 20, |_| {}).await;
    let batch = Batch::logs(0, 100);
    c.send("t", &batch, Admit).await;
    let second = Batch::logs(1, 100);
    c.send("t", &second, Admit).await;
    c.units("t", 2..3).await;
    let snap = c.engine.snapshot(&StreamKey::new("t", Signal::Logs));
    let attributes = snap.mem[0].column_by_name("attributes").unwrap().to_data();
    let keys = attributes.child_data()[0].child_data()[0].buffers()[1].clone();
    let validity = snap.mem[1]
        .column_by_name("trace_id")
        .unwrap()
        .nulls()
        .unwrap()
        .clone();
    drop(attributes);
    drop(snap);
    c.engine.flush(true).await.unwrap();
    assert_eq!(
        c.engine.stats().memtable_charged_bytes,
        (batch.bytes() + second.bytes()) as u64
    );
    drop(keys);
    assert_eq!(
        c.engine.stats().memtable_retained_bytes,
        second.bytes() as u64
    );
    drop(validity);
    assert_eq!(c.engine.stats().memtable_charged_bytes, 0);
    c.units("t", 3..4).await;
    c.engine.flush(true).await.unwrap();
    assert_eq!(c.engine.stats().memtable_charged_bytes, 0);
    c.reopen().await;
}

#[tokio::test(start_paused = true)]
async fn retained_only_tenant_stays_active_past_the_demand_window() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(8 * u, |cfg| {
        cfg.tenant_active_window = Duration::from_secs(60)
    })
    .await;
    c.units("steady", 0..1).await;
    let steady = c.engine.snapshot(&StreamKey::new("steady", Signal::Logs));
    c.engine.flush(true).await.unwrap();
    tokio::time::advance(Duration::from_secs(3600)).await;
    // One retained unit counts towards the two-unit floor. Its other
    // unit is still protected, despite the expired demand timestamp.
    c.units("noisy", 1..7).await;
    let noisy = c.engine.snapshot(&StreamKey::new("noisy", Signal::Logs));
    c.send("noisy", &Batch::unit(7), Capacity).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 0);
    c.engine.flush(true).await.unwrap();
    let held = c.engine.stats().memtable_retained_bytes_by_tenant;
    assert_eq!((held["steady"], held["noisy"]), (u, 6 * u));
    drop(steady);
    c.units("noisy", 7..9).await;
    drop(noisy);
    assert_eq!(c.engine.stats().memtable_charged_bytes, (2 * u) as u64);
    c.reopen().await;
}

#[tokio::test]
async fn pinned_capacity_does_not_freeze_an_unrelated_stream() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(8 * u, |_| {}).await;
    c.units("owner", 0..6).await;
    let snap = c.engine.snapshot(&StreamKey::new("owner", Signal::Logs));
    c.engine.flush(true).await.unwrap();
    c.units("other", 6..8).await;
    let next = Batch::logs(8, 80);
    assert!(next.bytes() > 2 * u && next.bytes() <= 6 * u);
    for _ in 0..2 {
        c.send("other", &next, Capacity).await;
        assert_eq!(c.engine.flush(false).await.unwrap(), 0);
    }
    let stats = c.engine.stats();
    assert_eq!(stats.memtable_pressure_freezes, 0);
    assert_eq!(stats.memtable_bytes, (2 * u) as u64);
    assert_eq!(stats.memtable_retained_bytes_by_tenant["owner"], 6 * u);
    drop(snap);
    c.send("other", &next, Admit).await;
    c.reopen().await;
}

#[tokio::test]
async fn frozen_but_pinned_data_cannot_cover_a_pressure_shortfall() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(8 * u, |cfg| cfg.memtable_flush_bytes = 5 * u).await;
    c.units("owner", 0..5).await;
    let snap = c.engine.snapshot(&StreamKey::new("owner", Signal::Logs));
    c.units("other", 5..8).await;
    let next = Batch::unit(8);
    c.send("other", &next, Capacity).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 1);
    assert_eq!(c.engine.flush(false).await.unwrap(), 2);
    assert_eq!(c.engine.stats().memtable_charged_bytes, (5 * u) as u64);
    c.send("other", &next, Admit).await;
    drop(snap);
    c.reopen().await;
}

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
        if std::thread::current().name() == Some("same-tenant-race") {
            b.wait();
        }
    })
    .unwrap();
    let results: Vec<_> = reqs
        .iter()
        .cloned()
        .map(|r| {
            let (h, e) = (rt.handle().clone(), engine.clone());
            std::thread::Builder::new()
                .name("same-tenant-race".into())
                .spawn(move || h.block_on(e.ingest("t", OtlpRequest::Logs(r))))
                .unwrap()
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

#[tokio::test]
async fn infeasible_first_batch_neither_freezes_nor_registers() {
    let small = Batch::unit(0);
    let large = Batch::logs(1, 500);
    let limit = small.bytes() + large.bytes();
    assert!(large.bytes() > limit - limit / 4 && 4 * small.bytes() <= limit);
    let mut c = Case::new(limit, |_| {}).await;
    c.send("A", &small, Admit).await;
    c.send("B", &large, Share).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 0);
    assert_eq!(c.engine.flush(false).await.unwrap(), 0);
    c.units("A", 2..5).await;
    c.engine.flush(true).await.unwrap();
    // Were B active, even an empty A could not submit this batch (b > S).
    c.send("A", &large, Admit).await;
    c.reopen().await;
}

#[tokio::test]
async fn noisy_cannot_take_the_last_unit_of_steadys_floor() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(8 * u, |_| {}).await;
    c.units("steady", 0..1).await;
    for i in 1..=6 {
        c.units("noisy", i..i + 1).await;
        assert_eq!(
            c.engine.stats().memtable_bytes as usize,
            (1 + i as usize) * u
        );
    }
    // The global limit alone would allow one more unit here.
    c.send("noisy", &Batch::unit(7), Capacity).await;
    c.send("steady", &Batch::unit(8), Admit).await;
    assert_eq!(c.engine.stats().memtable_bytes as usize, 8 * u);
    c.reopen().await;
}

#[tokio::test]
async fn returning_tenant_at_full_limit_progresses_after_one_nonforced_flush() {
    let u = Batch::unit(0).bytes();
    let traces = Batch::traces(10);
    let limit = 7 * u + traces.bytes();
    let mut c = Case::new(limit, |_| {}).await;
    c.units("noisy", 0..7).await;
    c.send("noisy", &traces, Admit).await;
    assert_eq!(c.engine.stats().memtable_bytes as usize, limit);
    // At L, but split across signals: neither stream is age- or size-due.
    assert_eq!(c.engine.flush(false).await.unwrap(), 0);
    let r = Batch::unit(11);
    c.send("steady", &r, Capacity).await;
    assert!(c.engine.stats().memtable_pressure_freezes > 0);
    assert!(c.engine.flush(false).await.unwrap() > 0);
    assert!(limit - c.engine.stats().memtable_bytes as usize >= r.bytes());
    c.send("steady", &r, Admit).await;
    c.reopen().await;
}

#[tokio::test(start_paused = true)]
async fn empty_tenants_floor_expires_at_the_window_boundary() {
    let u = Batch::unit(0).bytes();
    let window = Duration::from_secs(60);
    let mut c = Case::new(8 * u, |cfg| cfg.tenant_active_window = window).await;
    let registered = tokio::time::Instant::now();
    c.units("steady", 0..1).await;
    c.engine.flush(true).await.unwrap();
    c.units("noisy", 1..7).await;
    let ms = Duration::from_millis(1);
    tokio::time::advance(window - ms - registered.elapsed()).await;
    c.send("noisy", &Batch::unit(7), Capacity).await;
    tokio::time::advance(ms).await;
    c.units("noisy", 7..9).await;
    assert_eq!(c.engine.stats().memtable_bytes as usize, 8 * u);
    c.reopen().await;
}

#[tokio::test]
async fn a_second_newcomer_accounts_for_the_first_newcomers_unused_floor() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(8 * u, |_| {}).await;
    c.units("noisy", 0..7).await;
    c.units("B", 7..8).await;
    c.send("C", &Batch::unit(8), Capacity).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 1);
    c.engine.flush(false).await.unwrap();
    // B was below its floor and should not have been frozen for C.
    assert_eq!(c.engine.stats().memtable_bytes as usize, u);
    assert!(
        c.engine
            .snapshot(&StreamKey::new("B", Signal::Logs))
            .segments
            .is_empty()
    );
    c.send("C", &Batch::unit(8), Admit).await;
    c.reopen().await;
}

fn mixed_logs(id: u64, keep_valid: bool, invalid_body_bytes: usize) -> Batch {
    use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value::Value};
    let OtlpRequest::Logs(mut req) = Batch::unit(id).req else {
        unreachable!()
    };
    let rows = &mut req.resource_logs[0].scope_logs[0].log_records;
    let mut bad = rows[0].clone();
    bad.trace_id = vec![0; 3];
    bad.body = Some(AnyValue {
        value: Some(Value::StringValue("x".repeat(invalid_body_bytes))),
    });
    if !keep_valid {
        rows.clear();
    }
    rows.push(bad);
    Batch::new(OtlpRequest::Logs(req))
}

#[tokio::test]
async fn only_accepted_rows_register_and_count_towards_partial_batch_admission() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(8 * u, |_| {}).await;
    c.send("C", &mixed_logs(0, false, 8 * u), Admit).await;
    // If all-invalid had registered C, noisy would stop at 6u.
    c.units("noisy", 1..8).await;
    let partial = mixed_logs(8, true, 8 * u);
    assert_eq!(partial.bytes(), u);
    assert_eq!(partial.rejected, 1);
    c.send("C", &partial, Admit).await;
    c.engine.flush(true).await.unwrap();
    c.units("noisy", 10..16).await;
    c.send("noisy", &Batch::unit(16), Capacity).await;
    c.units("C", 17..19).await;
    c.send("C", &mixed_logs(19, true, 8 * u), Capacity).await;
    c.reopen().await;
}

async fn check_oversized_wal_request(prefill: u64) {
    use prost::Message;

    let u = Batch::unit(0).bytes();
    let last = Batch::logs(20, 1);
    assert!(last.bytes() < u);
    let partial = mixed_logs(10, true, 4 * u);
    assert_eq!((partial.bytes(), partial.rejected), (u, 1));
    let OtlpRequest::Logs(req) = &partial.req else {
        unreachable!()
    };
    // The protobuf alone fits exactly; its WAL envelope does not.
    let limit = 7 * u + last.bytes();
    let mut c = Case::new(limit, |cfg| cfg.max_record_bytes = req.encoded_len()).await;
    c.units("resident", 0..prefill).await;
    // Even an oversized original request needs no WAL record if all rows were rejected.
    c.send("new", &mixed_logs(11, false, 8 * u), Admit).await;
    let before = c.engine.stats();
    let err = c.engine.ingest("new", partial.req).await.unwrap_err();
    assert!(
        matches!(err, Error::InvalidArgument(_)) && !err.is_retryable(),
        "{err}"
    );
    let after = c.engine.stats();
    assert_eq!(after.wal_committed_seq, before.wal_committed_seq);
    assert_eq!(
        after.memtable_pressure_freezes,
        before.memtable_pressure_freezes
    );
    assert_eq!(c.engine.flush(false).await.unwrap(), 0);

    // No floor was registered: the resident can still use the last byte.
    c.units("resident", prefill..7).await;
    c.send("resident", &last, Admit).await;
    assert_eq!(c.engine.stats().memtable_bytes as usize, limit);
    c.reopen().await;
}

#[tokio::test]
async fn oversized_wal_request_does_not_register_demand() {
    check_oversized_wal_request(1).await;
}

#[tokio::test]
async fn oversized_wal_request_does_not_trigger_capacity_pressure() {
    check_oversized_wal_request(7).await;
}

#[tokio::test]
async fn below_minimum_pressure_freezes_only_the_largest_eligible_stream() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(8 * u, |cfg| cfg.memtable_pressure_freeze_min_bytes = 6 * u).await;
    c.units("larger", 0..5).await;
    c.units("smaller", 5..8).await;
    assert_eq!(c.engine.flush(false).await.unwrap(), 0);
    let r = Batch::unit(8);
    c.send("new", &r, Capacity).await;
    c.send("new", &r, Capacity).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 1);
    c.engine.flush(false).await.unwrap();
    assert_eq!(c.engine.stats().memtable_bytes as usize, 3 * u);
    assert!(
        c.engine
            .snapshot(&StreamKey::new("larger", Signal::Logs))
            .mem
            .is_empty()
    );
    c.send("new", &r, Admit).await;
    c.reopen().await;
}

#[tokio::test]
async fn already_frozen_excess_is_credited_before_freezing_more() {
    let u = Batch::unit(0).bytes();
    let mut c = Case::new(7 * u + u / 2, |cfg| cfg.memtable_flush_bytes = 6 * u).await;
    c.units("noisy", 0..7).await; // 6u normally frozen and u still active.
    let r = Batch::unit(7);
    c.send("steady", &r, Capacity).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 0);
    c.engine.flush(false).await.unwrap();
    assert_eq!(c.engine.stats().memtable_bytes as usize, u);
    c.send("steady", &r, Admit).await;
    c.reopen().await;
}

#[tokio::test]
async fn batch_above_the_entire_limit_is_permanently_invalid() {
    let limit = 8 * Batch::unit(0).bytes();
    let mut c = Case::new(limit, |_| {}).await;
    c.units("noisy", 0..1).await;
    let large = Batch::logs(1, 500);
    assert!(large.bytes() > limit);
    c.send("large", &large, Limit).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 0);
    assert_eq!(c.engine.flush(false).await.unwrap(), 0);
    c.units("noisy", 2..9).await;
    c.reopen().await;
}

const WAIT: Duration = Duration::from_secs(10);

// Each blocked callback sends its own release handle. Both threads must reach
// the pre-early gate before either is released. Other harness threads never
// participate, even though failpoints are global to this integration binary.
fn arrival_gate(
    name: &str,
    only: Option<&'static str>,
) -> mpsc::Receiver<(String, mpsc::Sender<()>)> {
    let (arrived, events) = mpsc::channel();
    fail::cfg_callback(name, move || {
        let thread = std::thread::current();
        let Some(id @ ("B" | "C")) = thread.name() else {
            return;
        };
        if only.is_none_or(|selected| selected == id) {
            let (release, gate) = mpsc::channel();
            arrived.send((id.to_string(), release)).unwrap();
            gate.recv_timeout(WAIT)
                .expect("coordinator did not open arrival gate");
        }
    })
    .unwrap();
    events
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn overlapping_newcomers_see_early_registrations_in_both_release_orders() {
    let _scenario = fail::FailScenario::setup();
    let u = Batch::unit(0).bytes();
    for (first, second) in [("B", "C"), ("C", "B")] {
        let mut c = Case::new(8 * u, |_| {}).await;
        c.units("noisy", 0..7).await;
        let early = arrival_gate("ingest-before-early-admission", None);
        let registered = arrival_gate("ingest-after-early-admission", Some(first));
        let spawn = |id: &'static str, b: &Batch| {
            let (rt, engine, req) = (
                tokio::runtime::Handle::current(),
                c.engine.clone(),
                b.req.clone(),
            );
            std::thread::Builder::new()
                .name(id.into())
                .spawn(move || rt.block_on(engine.ingest(id, req)))
                .unwrap()
        };
        let (r1, r2) = (Batch::unit(7), Batch::unit(8));
        let (t1, t2) = (spawn(first, &r1), spawn(second, &r2));
        let mut gates: BTreeMap<_, _> = (0..2).map(|_| early.recv_timeout(WAIT).unwrap()).collect();
        gates.remove(first).unwrap().send(()).unwrap();
        let (who, final_gate) = registered.recv_timeout(WAIT).unwrap();
        assert_eq!(who, first);
        let before = c.engine.stats();
        // First has passed its early check but not submitted. Second's early
        // check sees its empty floor, refuses, and registers the second floor.
        gates.remove(second).unwrap().send(()).unwrap();
        c.check(second, &r2, Capacity, t2.join().unwrap(), &before);
        let before = c.engine.stats();
        // The serialized final check now sees the second registration.
        final_gate.send(()).unwrap();
        c.check(first, &r1, Capacity, t1.join().unwrap(), &before);
        fail::remove("ingest-before-early-admission");
        fail::remove("ingest-after-early-admission");
        assert_eq!(c.engine.stats().memtable_pressure_freezes, 1);
        assert_eq!(c.engine.stats().memtable_bytes as usize, 7 * u);
        c.engine.flush(false).await.unwrap();
        c.send(first, &r1, Admit).await;
        c.send(second, &r2, Admit).await;
        c.units("noisy", 9..13).await;
        // M=6u and H_noisy=2u (u unused for each newcomer).
        c.send("noisy", &Batch::unit(13), Capacity).await;
        c.reopen().await;
    }
}

#[tokio::test]
async fn equal_useful_credit_prefers_the_older_memtable() {
    let u = Batch::unit(0).bytes();
    for (older, newer) in [("a", "z"), ("z", "a")] {
        let mut c = Case::new(8 * u, |_| {}).await;
        c.units(older, 0..4).await;
        c.units(newer, 4..8).await;
        c.send("new", &Batch::unit(8), Capacity).await;
        assert_eq!(c.engine.stats().memtable_pressure_freezes, 1);
        c.engine.flush(false).await.unwrap();
        assert!(
            c.engine
                .snapshot(&StreamKey::new(older, Signal::Logs))
                .mem
                .is_empty()
        );
        assert!(
            c.engine
                .snapshot(&StreamKey::new(newer, Signal::Logs))
                .segments
                .is_empty()
        );
        c.send("new", &Batch::unit(8), Admit).await;
        c.reopen().await;
    }
}

#[tokio::test]
async fn frozen_credit_exhausts_a_tenants_excess_across_all_signals() {
    // A has f normally frozen logs and a large, active trace stream. B's
    // active logs are smaller than A's traces. A's frozen data consumes ALL
    // its useful credit, so *only B* can provide the rest of the shortfall.
    let large = Batch::logs(1, 500);
    let (f, trace, u) = (
        large.bytes(),
        Batch::traces(0).bytes(),
        Batch::unit(0).bytes(),
    );
    let traces = (f - 1) / trace;
    let units = (f * 3 / 5) / u;
    let (a, b) = (traces * trace, units * u);
    let limit = f + a + b;
    let floor = limit / 2;
    let excess = f + a - floor;
    assert!(a > b && excess > b && excess < f && f <= limit - floor);
    let mut c = Case::new(limit, |cfg| {
        cfg.memtable_flush_bytes = f;
        cfg.memtable_tenant_floor_bytes = Some(floor);
    })
    .await;
    c.send("A", &large, Admit).await;
    for i in 0..traces {
        c.send("A", &Batch::traces(i as u64 + 2), Admit).await;
    }
    c.units("B", 100..100 + units as u64).await;
    c.send("B", &large, Capacity).await;
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 1);
    c.engine.flush(false).await.unwrap();
    assert_eq!(c.engine.stats().memtable_bytes as usize, a);
    assert!(
        c.engine
            .snapshot(&StreamKey::new("A", Signal::Traces))
            .segments
            .is_empty()
    );
    c.send("B", &large, Admit).await;
    c.reopen().await;
}

// The oracle reads actual snapshot batch charges, not the admission ledger.
fn charges(e: &Engine, tenant: &str) -> usize {
    e.streams(tenant)
        .iter()
        .map(|k| {
            e.snapshot(k)
                .mem
                .iter()
                .map(segment::batch_bytes)
                .sum::<usize>()
        })
        .sum()
}

#[tokio::test]
async fn generated_orders_preserve_floors_and_every_capacity_retry_makes_progress() {
    let tenants = ["a", "b", "c", "d", "e", "f"];
    let limit = 16 * Batch::unit(0).bytes();
    let mut c = Case::new(limit, |_| {}).await;
    let mut active = BTreeSet::new();
    let mut rng = synth::Rng::new(25);
    for id in 0..80 {
        let tenant = tenants[rng.below(tenants.len() as u64) as usize];
        let b = match rng.below(5) {
            0 => Batch::traces(id),
            1 => Batch::logs(id, 120),
            2 => Batch::logs(id, 50),
            _ => Batch::unit(id),
        };
        let mut counted = active.clone();
        counted.insert(tenant);
        let floor = (limit / 4).min(limit / counted.len());
        let protected = |e: &Engine| {
            counted
                .iter()
                .filter(|&&id| id != tenant)
                .map(|&id| floor.saturating_sub(charges(e, id)))
                .sum::<usize>()
        };
        let total = |e: &Engine| tenants.iter().map(|t| charges(e, t)).sum::<usize>();
        let m = total(&c.engine);
        assert_eq!(m, c.engine.stats().memtable_bytes as usize);
        let want = if b.bytes() > limit {
            Limit
        } else if b.bytes() > limit - (counted.len() - 1) * floor {
            Share
        } else if m + b.bytes() + protected(&c.engine) > limit {
            Capacity
        } else {
            Admit
        };
        c.send(tenant, &b, want).await;
        if want == Capacity {
            assert!(c.engine.flush(false).await.unwrap() > 0);
            assert!(total(&c.engine) + b.bytes() + protected(&c.engine) <= limit);
            c.send(tenant, &b, Admit).await;
        }
        if matches!(want, Admit | Capacity) {
            assert!(
                total(&c.engine) + protected(&c.engine) <= limit,
                "step {id}: {tenant}"
            );
            active.insert(tenant);
        }
        assert!(total(&c.engine) <= limit);
    }
    assert_eq!(active.len(), tenants.len(), "exercise the L/n floor cap");
    assert!(c.engine.stats().admission_refusals.capacity > 0);
    c.reopen().await;
}

#[tokio::test(start_paused = true)]
async fn pressure_wakes_the_real_worker_with_headroom_and_no_normally_due_stream() {
    let u = Batch::unit(0).bytes();
    let tick = Duration::from_secs(3600);
    let mut c = Case::new(8 * u, |cfg| cfg.compaction.malloc_trim = false).await;
    c.units("steady", 0..1).await;
    c.units("noisy", 1..7).await;
    let before = c.engine.stats();
    assert_eq!(before.memtable_bytes as usize, 7 * u);
    assert_eq!(before.flushes, 0);

    let worker = tokio::spawn(c.engine.clone().run_maintenance(tick));
    // On the paused current-thread runtime this timer auto-advances only
    // after ready tasks drain: the startup scan and any queued insert wakes
    // cannot be mistaken for a wake caused by the following refusal.
    tokio::time::sleep(Duration::from_millis(1)).await;
    tokio::time::resume();
    assert_eq!(c.engine.stats().flushes, 0);
    let r = Batch::unit(7);
    c.send("noisy", &r, Capacity).await; // M+b=L, but steady needs another u.
    assert_eq!(c.engine.stats().memtable_pressure_freezes, 1);
    tokio::time::timeout(WAIT, async {
        while c.engine.stats().memtable_bytes as usize != u {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("worker did not publish pressure-frozen data");
    assert_eq!(c.engine.stats().flushes, 1);
    c.send("noisy", &r, Admit).await;
    // Drop without shutdown: workers keep only a weak reference between
    // steps and exit on their next wake. Fast-forward their hour-long tick.
    let cfg = c.engine.config().clone();
    c.model.check(&c.engine);
    drop(c.engine);
    tokio::time::pause();
    tokio::time::timeout(3 * tick, worker)
        .await
        .unwrap()
        .unwrap();
    let (engine, _) = Engine::open(cfg).await.unwrap();
    c.model.check(&engine);
}
