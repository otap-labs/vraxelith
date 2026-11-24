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
