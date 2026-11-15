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
