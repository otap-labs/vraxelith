//! Fault-injection tests. Failpoints are process-global, so these live in a
//! separate test binary and run sequentially within one test function.

use std::path::Path;

use bytes::Bytes;
use vraxelith_wal::{Wal, WalConfig, WalError};

fn big_cfg(dir: &Path) -> WalConfig {
    let mut c = WalConfig::new(dir);
    c.segment_bytes = 1 << 30;
    c.max_record_bytes = 1 << 20;
    c.max_inflight_bytes = 4 << 20;
    c
}

fn payload(i: u64) -> Bytes {
    Bytes::from(format!("record-{i}-{}", "x".repeat((i % 97) as usize)))
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

fn collect(wal: &Wal, from: u64) -> Vec<(u64, Bytes)> {
    let mut v = Vec::new();
    wal.replay(from, |r| {
        v.push((r.seq, r.payload));
        Ok(())
    })
    .unwrap();
    v
}

#[test]
fn io_failures_poison_the_wal_and_recovery_keeps_acked_records() {
    let scenario = fail::FailScenario::setup();
    for fp in [
        "wal-sync",
        "wal-watermark-sync",
        "wal-write",
        "wal-partial-write",
    ] {
        let d = tempfile::tempdir().unwrap();
        let c = big_cfg(d.path());
        let (wal, _) = Wal::open(c.clone()).unwrap();
        let rt = rt();
        rt.block_on(async {
            for i in 0..10 {
                wal.append(1, payload(i)).await.unwrap();
            }
        });
        fail::cfg(fp, "return").unwrap();
        let r = rt.block_on(wal.append(1, payload(10)));
        assert!(matches!(r, Err(WalError::Poisoned(_))), "{fp}: {r:?}");
        fail::remove(fp);
        // The WAL stays poisoned after the fault clears (fsyncgate).
        let r = rt.block_on(wal.append(1, payload(11)));
        assert!(matches!(r, Err(WalError::Poisoned(_))), "{fp}: {r:?}");
        assert!(wal.is_poisoned());
        assert!(wal.close().is_err());
        drop(wal);
        let (wal, rep) = Wal::open(c).unwrap();
        let got = collect(&wal, 1);
        // The 10 acknowledged records survive; the failed one was never
        // acknowledged and may or may not be present.
        assert!(
            got.len() == 10 || got.len() == 11,
            "{fp}: {} records",
            got.len()
        );
        for (i, (seq, p)) in got.iter().enumerate() {
            assert_eq!(*seq, i as u64 + 1);
            assert_eq!(*p, payload(i as u64));
        }
        if fp == "wal-partial-write" {
            assert!(
                rep.truncated_bytes > 0,
                "partial write must leave a torn tail"
            );
        }
    }
    scenario.teardown();
}

/// Poll a future once with a no-op waker. For the WAL's `append` and
/// `reclaim_through` this enqueues the command (the synchronous part) and
/// returns `Pending` while the reply is outstanding.
fn poll_once<F: std::future::Future>(f: &mut std::pin::Pin<Box<F>>) -> std::task::Poll<F::Output> {
    f.as_mut()
        .poll(&mut std::task::Context::from_waker(std::task::Waker::noop()))
}

/// Wait for a pending caller's result; fail instead of hanging if none comes.
fn within<F: std::future::Future>(rt: &tokio::runtime::Runtime, f: F) -> F::Output {
    rt.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(10), f)
            .await
            .expect("a pending caller got no result")
    })
}

/// The first reclaim of a writer batch fails and poisons the WAL while a
/// second reclaim (with a later checkpoint) is queued in the same batch,
/// and the batch's append makes the active segment due for rotation. After
/// poisoning, the writer must not write `SYNCED` again, unlink, or rotate;
/// every pending caller gets a result; the append, committed before the
/// failure, keeps its success.
///
/// Deterministic batching: the writer is held inside the previous batch
/// (a blocking callback on `wal-write`) while the append and both reclaims
/// are enqueued, in that order, so it picks all three up as one batch.
#[test]
fn reclaim_failure_stops_later_reclaims_and_rotation_in_the_same_batch() {
    let scenario = fail::FailScenario::setup();
    // Watermark stores after release: batch 1 commit, batch 2 commit, then
    // the first reclaim. Fail that one, or the first unlink.
    for (fp, action) in [
        ("wal-watermark-sync", "2*off->1*return->off"),
        ("wal-reclaim-before-unlink", "1*return->off"),
    ] {
        let d = tempfile::tempdir().unwrap();
        let mut c = big_cfg(d.path());
        c.segment_bytes = 4096;
        {
            let (wal, _) = Wal::open(c.clone()).unwrap();
            let rt = rt();
            rt.block_on(async {
                for i in 0..300 {
                    wal.append(1, payload(i)).await.unwrap();
                }
            });
            wal.close().unwrap();
        }
        let (wal, _) = Wal::open(c.clone()).unwrap();
        let wal_dir = d.path();
        let bases = vraxelith_wal::segment_bases(wal_dir).unwrap();
        assert!(bases.len() >= 6, "{bases:?}");
        let start_of = || {
            vraxelith_wal::watermark::read(wal_dir)
                .unwrap()
                .watermark()
                .unwrap()
        };
        let before = start_of();
        assert_eq!(before.start_base, Some(bases[0]));
        // The first reclaim would move the start to bases[2], the second to
        // bases[4].
        let (c1, c2) = (bases[2] - 1, bases[4] - 1);
        let rt = rt();

        let entered = std::sync::Arc::new(std::sync::Barrier::new(2));
        let release = std::sync::Arc::new(std::sync::Barrier::new(2));
        let armed = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
        {
            let (entered, release, armed) = (entered.clone(), release.clone(), armed.clone());
            fail::cfg_callback("wal-write", move || {
                if armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                    entered.wait();
                    release.wait();
                }
            })
            .unwrap();
        }
        std::thread::scope(|s| {
            let blocked = s.spawn(|| rt.block_on(wal.append(1, payload(1000))));
            entered.wait(); // the writer is inside batch 1
            let mut append = Box::pin(wal.append(1, Bytes::from(vec![7u8; 8192])));
            let mut r1 = Box::pin(wal.reclaim_through(c1));
            let mut r2 = Box::pin(wal.reclaim_through(c2));
            assert!(poll_once(&mut append).is_pending());
            assert!(poll_once(&mut r1).is_pending());
            assert!(poll_once(&mut r2).is_pending());
            fail::cfg(fp, action).unwrap();
            release.wait();

            let committed = blocked.join().unwrap().unwrap();
            let appended = within(&rt, append);
            let first = within(&rt, r1);
            let second = within(&rt, r2);
            fail::remove(fp);
            fail::remove("wal-write");

            // Appends committed before the failure keep their success.
            assert_eq!(appended.unwrap(), committed + 1, "{fp}");
            assert!(
                matches!(first, Err(WalError::Poisoned(_))),
                "{fp}: {first:?}"
            );
            assert!(
                matches!(second, Err(WalError::Poisoned(_))),
                "{fp}: {second:?}"
            );
        });
        assert!(wal.is_poisoned());
        // The writer replies before it would rotate: join it (close) so the
        // checks below see everything it did with this batch.
        assert!(wal.close().is_err());
        // No unlink and no rotation (no new segment) after the failure.
        assert_eq!(
            vraxelith_wal::segment_bases(wal_dir).unwrap(),
            bases,
            "{fp}"
        );
        // No watermark write after the failure: the newest slot is the
        // batch's group commit or the failed first reclaim, never the second
        // reclaim (start bases[4]) or a rotation (a later segment).
        let after = start_of();
        assert_eq!(
            after.segment_base,
            *bases.last().unwrap(),
            "{fp}: {after:?}"
        );
        assert!(
            [Some(bases[0]), Some(bases[2])].contains(&after.start_base),
            "{fp}: {after:?}"
        );
        drop(wal);
        // Recovery keeps every record: the append plus the 300 before it,
        // from whichever start is durable.
        let (wal, _) = Wal::open(c).unwrap();
        let got = collect(&wal, c2 + 1);
        assert_eq!(got.last().unwrap().0, 302, "{fp}");
        assert!(got.windows(2).all(|w| w[0].0 + 1 == w[1].0), "{fp}");
    }
    scenario.teardown();
}

/// A waker that records whether it was woken.
struct Flag(std::sync::atomic::AtomicBool);

impl std::task::Wake for Flag {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

/// Block the writer inside its next `do_write` (once); returns the channel
/// that says it is blocked and the one that releases it.
fn block_next_write() -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let release_rx = std::sync::Mutex::new(release_rx);
    let armed = std::sync::atomic::AtomicBool::new(true);
    fail::cfg_callback("wal-write", move || {
        if armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(10))
                .expect("writer never released");
        }
    })
    .unwrap();
    (entered_rx, release_tx)
}

/// `wait_committed(6)` is parked (polled once, registered, `Pending`) while
/// record 6 is being written; the write then fails and poisons the WAL. The
/// waiter must be woken and get the poison error, with the WAL still open
/// (so neither shutdown nor channel closure can wake it). Records already
/// committed keep their sequence and successful waits.
#[test]
fn parked_commit_waiter_is_woken_by_a_write_failure() {
    use std::future::Future;
    use std::sync::Arc;
    use std::sync::atomic::Ordering::SeqCst;
    use std::task::{Context, Poll};
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (wal, _) = Wal::open(big_cfg(d.path())).unwrap();
    rt.block_on(async {
        for i in 0..5 {
            wal.append(1, payload(i)).await.unwrap();
        }
    });
    assert_eq!(wal.committed_seq(), 5);
    let (entered, release) = block_next_write();
    std::thread::scope(|s| {
        let append = s.spawn(|| rt.block_on(wal.append(1, payload(5))));
        entered
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("writer never blocked");
        // Park the waiter for the uncommitted record.
        let flag = Arc::new(Flag(false.into()));
        let waker = std::task::Waker::from(flag.clone());
        let mut wait = Box::pin(wal.wait_committed(6));
        assert!(
            wait.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        // A committed record still waits successfully.
        assert!(rt.block_on(wal.wait_committed(5)).is_ok());

        fail::cfg("wal-partial-write", "return").unwrap();
        release.send(()).unwrap();
        let r = append.join().unwrap();
        assert!(matches!(r, Err(WalError::Poisoned(_))), "{r:?}");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !flag.0.load(SeqCst) && std::time::Instant::now() < deadline {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        assert!(
            flag.0.load(SeqCst),
            "the waiter parked on record 6 was never woken by the write failure"
        );
        match wait.as_mut().poll(&mut Context::from_waker(&waker)) {
            Poll::Ready(Err(WalError::Poisoned(_))) => {}
            other => panic!("expected the poison error, got {other:?}"),
        }
    });
    fail::remove("wal-partial-write");
    fail::remove("wal-write");
    // Still open: committed sequence and successful waits are preserved.
    assert!(wal.is_poisoned());
    assert_eq!(wal.committed_seq(), 5);
    assert!(rt.block_on(wal.wait_committed(5)).is_ok());
    assert!(matches!(
        rt.block_on(wal.wait_committed(6)),
        Err(WalError::Poisoned(_))
    ));
    drop(wal);
    scenario.teardown();
}

/// The failure lands after the waiter checked the state and before it goes
/// to sleep (a `wal-wait-before-sleep` callback releases the blocked writer
/// and waits until the WAL is poisoned). The waiter must still get the
/// poison error promptly, with the WAL open.
#[test]
fn write_failure_between_check_and_sleep_still_wakes_the_waiter() {
    use std::sync::Arc;
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let (wal, _) = Wal::open(big_cfg(d.path())).unwrap();
    let wal = Arc::new(wal);
    rt.block_on(wal.append(1, payload(0))).unwrap();
    let (entered, release) = block_next_write();
    fail::cfg("wal-partial-write", "return").unwrap();
    {
        let wal = wal.clone();
        let armed = std::sync::atomic::AtomicBool::new(true);
        let release = std::sync::Mutex::new(release);
        fail::cfg_callback("wal-wait-before-sleep", move || {
            if armed.swap(false, std::sync::atomic::Ordering::SeqCst) {
                release.lock().unwrap().send(()).unwrap();
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                while !wal.is_poisoned() && std::time::Instant::now() < deadline {
                    std::thread::sleep(std::time::Duration::from_millis(1));
                }
                assert!(wal.is_poisoned(), "the write did not fail");
            }
        })
        .unwrap();
    }
    let w = wal.clone();
    let append = std::thread::spawn(move || rt_append(&w));
    entered
        .recv_timeout(std::time::Duration::from_secs(10))
        .expect("writer never blocked");
    let r = rt.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(5), wal.wait_committed(2)).await
    });
    assert!(
        matches!(r, Ok(Err(WalError::Poisoned(_)))),
        "waiter not woken by a failure between its check and its sleep: {r:?}"
    );
    assert!(matches!(append.join().unwrap(), Err(WalError::Poisoned(_))));
    fail::remove("wal-wait-before-sleep");
    fail::remove("wal-partial-write");
    fail::remove("wal-write");
    assert_eq!(wal.committed_seq(), 1);
    drop(wal);
    scenario.teardown();
}

fn rt_append(wal: &Wal) -> Result<u64, WalError> {
    rt().block_on(wal.append(1, payload(1)))
}

/// The last durably synced sequence, as recorded on disk in `SYNCED`.
fn synced_on_disk(dir: &Path) -> u64 {
    match vraxelith_wal::watermark::read(dir).unwrap() {
        vraxelith_wal::WatermarkState::Exact(w) => w.last_seq,
        other => panic!("watermark {other:?}"),
    }
}

/// An interval WAL whose writer takes one record per batch and about
/// `write_ms` per write (`wal-write` callback), so records submitted
/// together stay queued across several sync deadlines.
fn slow_interval_wal(dir: &Path, interval_ms: u64, write_ms: u64) -> Wal {
    slow_wal(
        dir,
        vraxelith_wal::SyncPolicy::Interval(std::time::Duration::from_millis(interval_ms)),
        write_ms,
    )
}

fn slow_wal(dir: &Path, policy: vraxelith_wal::SyncPolicy, write_ms: u64) -> Wal {
    let mut c = big_cfg(dir);
    c.sync = policy;
    c.max_batch_bytes = 1;
    let (wal, _) = Wal::open(c).unwrap();
    fail::cfg_callback("wal-write", move || {
        std::thread::sleep(std::time::Duration::from_millis(write_ms))
    })
    .unwrap();
    wal
}

fn submit_all(
    rt: &tokio::runtime::Runtime,
    wal: &Wal,
    n: u64,
) -> Vec<vraxelith_wal::PendingAppend> {
    rt.block_on(async {
        let mut v = Vec::new();
        for i in 0..n {
            v.push(wal.submit(1, payload(i)).await.unwrap());
        }
        v
    })
}

/// Interval mode must initiate a sync once it observes, between batches,
/// that the interval has elapsed, even while more records are queued, not
/// only when the writer finds its queue empty. 100 records
/// are queued at once and written one per batch at about 10 ms each, so
/// work stays queued for about 1 s across 100 ms deadlines. The synced
/// watermark on disk (not an append acknowledgement, which interval mode
/// gives at write) must advance at least twice while records are still
/// unwritten. Nothing else can sync: no `sync()` call, no rotation (1 GiB
/// segments; one segment throughout), no shutdown before the check.
#[test]
fn interval_sync_deadline_is_honoured_while_work_stays_queued() {
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let wal = slow_interval_wal(d.path(), 100, 10);
    let start = synced_on_disk(d.path());
    let n = 100;
    let pending = submit_all(&rt, &wal, n);
    let mut advances = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let mut last = start;
    while advances.len() < 2 {
        assert!(std::time::Instant::now() < deadline, "bounded");
        let synced = synced_on_disk(d.path());
        let written = wal.committed_seq();
        assert!(
            written < n,
            "every record was written before the synced watermark advanced twice \
             while work was queued (synced on disk: {advances:?} from {start})"
        );
        if synced > last {
            advances.push((synced, written));
            last = synced;
        }
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    assert_eq!(wal.segment_count(), 1, "no rotation");
    fail::remove("wal-write");
    rt.block_on(async {
        for p in pending {
            p.wait().await.unwrap();
        }
    });
    wal.close().unwrap();
    assert_eq!(synced_on_disk(d.path()), n);
    scenario.teardown();
}

/// A periodic sync fails (`wal-sync`, EIO) while records are queued and
/// unsynced. The callers of the batch being synced, and of every later
/// one, get the documented `WalError::Poisoned` (fsync failed); records
/// acknowledged earlier keep their acknowledgement (interval mode
/// acknowledges at write). Later submissions and `sync()` are refused.
/// The poisoned writer, idle with unsynced records outstanding, must then
/// sleep: it may not keep waking on the already expired deadline
/// (`wal-interval-deadline` counts those wakes). Closing it returns the
/// poison error promptly.
#[test]
fn failed_periodic_sync_fails_pending_callers_and_the_idle_poisoned_writer_sleeps() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let wal = slow_interval_wal(d.path(), 100, 10);
    fail::cfg("wal-sync", "return(eio)").unwrap();
    let n = 50;
    let pending = submit_all(&rt, &wal, n);
    let results: Vec<_> = rt.block_on(async {
        let mut v = Vec::new();
        for p in pending {
            v.push(p.wait().await);
        }
        v
    });
    let acked = results.iter().take_while(|r| r.is_ok()).count();
    assert!(
        acked < results.len(),
        "the periodic sync failed while records were queued, but every caller \
         was acknowledged"
    );
    assert!(
        acked >= 1,
        "records written before the deadline are acknowledged"
    );
    for (i, r) in results.iter().enumerate().skip(acked) {
        match r {
            Err(WalError::Poisoned(m)) => {
                assert!(
                    m.contains("fsync") && m.contains("Input/output error"),
                    "{m}"
                )
            }
            other => panic!("record {}: {other:?}", i + 1),
        }
    }
    assert!(wal.is_poisoned());
    assert!(matches!(
        rt.block_on(wal.sync()),
        Err(WalError::Poisoned(_))
    ));
    assert!(matches!(
        rt.block_on(wal.append(1, payload(0))),
        Err(WalError::Poisoned(_))
    ));

    // Idle, poisoned, with unsynced records: count deadline wakes.
    let wakes = Arc::new(AtomicU64::new(0));
    let w = wakes.clone();
    fail::cfg_callback("wal-interval-deadline", move || {
        w.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));
    let woke = wakes.load(Ordering::SeqCst);
    assert!(
        woke <= 1,
        "the idle poisoned writer woke {woke} times in 500 ms on an expired deadline"
    );
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(wal.close()).unwrap());
    let closed = rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("close returns");
    assert!(matches!(closed, Err(WalError::Poisoned(_))), "{closed:?}");
    scenario.teardown();
}

/// The idle case of the test above: one record is written, traffic stops,
/// and the periodic sync that follows (on the deadline, with nothing
/// queued) fails. The poisoned writer, with that record still unsynced,
/// must then sleep instead of waking again and again on the expired
/// deadline (counted by `wal-interval-deadline`).
#[test]
fn idle_writer_sleeps_after_its_periodic_sync_fails() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    let scenario = fail::FailScenario::setup();
    let d = tempfile::tempdir().unwrap();
    let rt = rt();
    let mut c = big_cfg(d.path());
    c.sync = vraxelith_wal::SyncPolicy::Interval(std::time::Duration::from_millis(50));
    let (wal, _) = Wal::open(c).unwrap();
    fail::cfg("wal-sync", "return(eio)").unwrap();
    assert_eq!(rt.block_on(wal.append(1, payload(1))).unwrap(), 1);
    let t = std::time::Instant::now();
    while !wal.is_poisoned() {
        assert!(t.elapsed() < std::time::Duration::from_secs(5), "bounded");
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    assert!(synced_on_disk(d.path()) < 1, "record 1 is unsynced");
    let wakes = Arc::new(AtomicU64::new(0));
    let w = wakes.clone();
    fail::cfg_callback("wal-interval-deadline", move || {
        w.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(500));
    let woke = wakes.load(Ordering::SeqCst);
    assert!(
        woke <= 1,
        "the idle poisoned writer woke {woke} times in 500 ms on an expired deadline"
    );
    assert!(matches!(
        rt.block_on(wal.sync()),
        Err(WalError::Poisoned(_))
    ));
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || tx.send(wal.close()).unwrap());
    let closed = rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("close returns");
    assert!(matches!(closed, Err(WalError::Poisoned(_))), "{closed:?}");
    scenario.teardown();
}

/// The deadline rule is interval-only. `Never`: about 300 ms of queued
/// writes (well past any interval) leave the synced watermark where it was;
/// only shutdown syncs. `Always`: every acknowledged append is already
/// synced on disk.
#[test]
fn always_and_never_policies_are_unchanged() {
    let scenario = fail::FailScenario::setup();
    let rt = rt();
    let d = tempfile::tempdir().unwrap();
    let wal = slow_wal(d.path(), vraxelith_wal::SyncPolicy::Never, 10);
    let start = synced_on_disk(d.path());
    let pending = submit_all(&rt, &wal, 30);
    rt.block_on(async {
        for p in pending {
            p.wait().await.unwrap();
        }
    });
    assert_eq!(wal.committed_seq(), 30);
    assert_eq!(synced_on_disk(d.path()), start, "Never: no periodic sync");
    wal.close().unwrap();
    assert_eq!(synced_on_disk(d.path()), 30, "Never: synced at shutdown");

    let d = tempfile::tempdir().unwrap();
    let wal = slow_wal(d.path(), vraxelith_wal::SyncPolicy::Always, 1);
    for i in 1..=20 {
        let seq = rt.block_on(wal.append(1, payload(i))).unwrap();
        assert!(
            synced_on_disk(d.path()) >= seq,
            "Always: acked {seq} is synced"
        );
    }
    wal.close().unwrap();
    scenario.teardown();
}
