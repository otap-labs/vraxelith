use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use proptest::prelude::*;
use vraxelith_wal::{SyncPolicy, Wal, WalConfig, WalError, segment_file_name};

fn cfg(dir: &Path) -> WalConfig {
    let mut c = WalConfig::new(dir);
    c.segment_bytes = 4096;
    c.max_record_bytes = 1 << 20;
    c.max_inflight_bytes = 4 << 20;
    c
}

fn big_cfg(dir: &Path) -> WalConfig {
    let mut c = cfg(dir);
    c.segment_bytes = 1 << 30;
    c
}

fn payload(i: u64) -> Bytes {
    Bytes::from(format!("record-{i}-{}", "x".repeat((i % 97) as usize)))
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

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap()
}

fn write_n(mut c: WalConfig, n: u64, sync: SyncPolicy) {
    c.sync = sync;
    let (wal, _) = Wal::open(c).unwrap();
    rt().block_on(async {
        for i in 0..n {
            let seq = wal.append(1, payload(i)).await.unwrap();
            assert_eq!(seq, i + 1);
        }
    });
    wal.close().unwrap();
}

#[test]
fn append_reopen_replay_with_rotation() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let (wal, rep) = Wal::open(cfg(d.path())).unwrap();
    assert!(
        rep.segments > 3,
        "expected rotation, got {} segments",
        rep.segments
    );
    assert_eq!(rep.records, 300);
    assert_eq!(rep.last_seq, Some(300));
    assert_eq!(rep.next_seq, 301);
    assert_eq!(rep.truncated_bytes, 0);
    let got = collect(&wal, 1);
    assert_eq!(got.len(), 300);
    for (i, (seq, p)) in got.iter().enumerate() {
        assert_eq!(*seq, i as u64 + 1);
        assert_eq!(*p, payload(i as u64));
    }
    let tail = collect(&wal, 250);
    assert_eq!(tail.first().unwrap().0, 250);
    assert_eq!(tail.len(), 51);
}

#[test]
fn remove_through_keeps_unflushed_records() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let (wal, _) = Wal::open(cfg(d.path())).unwrap();
    let before = wal.segment_count();
    let removed = wal.remove_through(150).unwrap();
    assert!(removed > 0 && removed < before);
    let got = collect(&wal, 151);
    assert_eq!(got.len(), 150);
    assert_eq!(got[0].0, 151);
    drop(wal);
    let (wal, rep) = Wal::open(cfg(d.path())).unwrap();
    assert!(rep.first_seq.unwrap() <= 151);
    assert_eq!(collect(&wal, 151).len(), 150);
}

#[test]
fn min_next_seq_survives_empty_wal() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 10, SyncPolicy::Always);
    // Simulate a checkpoint at 10 that deleted every WAL file.
    for e in fs::read_dir(d.path()).unwrap() {
        fs::remove_file(e.unwrap().path()).unwrap();
    }
    let mut c = cfg(d.path());
    c.min_next_seq = 11;
    let (wal, rep) = Wal::open(c).unwrap();
    assert_eq!(rep.next_seq, 11);
    let seq = rt()
        .block_on(wal.append(1, Bytes::from_static(b"a")))
        .unwrap();
    assert_eq!(seq, 11);
}

#[test]
fn reopen_keeps_sequence_contiguous_across_restarts() {
    let d = tempfile::tempdir().unwrap();
    for round in 0..5u64 {
        let (wal, rep) = Wal::open(cfg(d.path())).unwrap();
        assert_eq!(rep.next_seq, round * 3 + 1);
        rt().block_on(async {
            for _ in 0..3 {
                wal.append(1, Bytes::from_static(b"r")).await.unwrap();
            }
        });
        wal.close().unwrap();
    }
    let (wal, rep) = Wal::open(cfg(d.path())).unwrap();
    assert_eq!(rep.records, 15);
    assert_eq!(collect(&wal, 1).len(), 15);
}

#[test]
fn torn_tail_is_truncated_and_acked_records_survive() {
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 20, SyncPolicy::Always);
    // Simulate a torn write of a never-acknowledged record.
    let seg = d.path().join(segment_file_name(1));
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(&[0xAB; 13]).unwrap();
    drop(f);
    let (wal, rep) = Wal::open(big_cfg(d.path())).unwrap();
    assert_eq!(rep.truncated_bytes, 13);
    assert_eq!(rep.records, 20);
    assert_eq!(collect(&wal, 1).len(), 20);
}

#[test]
fn zero_filled_tail_is_truncated() {
    // Some filesystems expose zero-filled blocks after a crash during extension.
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 5, SyncPolicy::Always);
    let seg = d.path().join(segment_file_name(1));
    let mut f = OpenOptions::new().append(true).open(&seg).unwrap();
    f.write_all(&[0u8; 4096]).unwrap();
    drop(f);
    let (wal, rep) = Wal::open(big_cfg(d.path())).unwrap();
    assert_eq!(rep.truncated_bytes, 4096);
    assert_eq!(collect(&wal, 1).len(), 5);
}

#[test]
fn corruption_in_sealed_segment_is_an_error() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let first = d.path().join(segment_file_name(1));
    let mut bytes = fs::read(&first).unwrap();
    let i = bytes.len() / 2;
    bytes[i] ^= 0xFF;
    fs::write(&first, bytes).unwrap();
    match Wal::open(cfg(d.path())) {
        Err(WalError::Corruption { .. }) => {}
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("corruption not detected"),
    }
}

#[test]
fn missing_middle_segment_is_an_error() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let mut segs: Vec<_> = fs::read_dir(d.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    segs.sort();
    fs::remove_file(&segs[2]).unwrap();
    assert!(matches!(
        Wal::open(cfg(d.path())),
        Err(WalError::Corruption { .. })
    ));
}

#[test]
fn concurrent_appends_are_contiguous_and_complete() {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path());
    c.segment_bytes = 64 << 10;
    let (wal, _) = Wal::open(c.clone()).unwrap();
    let wal = Arc::new(wal);
    let rt = rt();
    let mut seqs = rt.block_on(async {
        let mut hs = Vec::new();
        for t in 0..16u64 {
            let wal = wal.clone();
            hs.push(tokio::spawn(async move {
                let mut v = Vec::new();
                for i in 0..200u64 {
                    let id = t * 1000 + i;
                    v.push((
                        wal.append(2, Bytes::from(id.to_le_bytes().to_vec()))
                            .await
                            .unwrap(),
                        id,
                    ));
                }
                v
            }));
        }
        let mut all = Vec::new();
        for h in hs {
            all.extend(h.await.unwrap());
        }
        all
    });
    assert_eq!(wal.committed_seq(), 3200);
    seqs.sort();
    let wal = Arc::try_unwrap(wal).ok().unwrap();
    wal.close().unwrap();
    drop(wal);
    let (wal, _) = Wal::open(c).unwrap();
    let got = collect(&wal, 1);
    assert_eq!(got.len(), 3200);
    for ((seq, id), (rseq, p)) in seqs.iter().zip(got.iter()) {
        assert_eq!(seq, rseq);
        assert_eq!(id.to_le_bytes().as_slice(), p.as_ref());
    }
}

#[test]
fn record_too_large_is_rejected() {
    let d = tempfile::tempdir().unwrap();
    let (wal, _) = Wal::open(cfg(d.path())).unwrap();
    let r = rt().block_on(wal.append(1, Bytes::from(vec![0u8; (1 << 20) + 1])));
    assert!(matches!(r, Err(WalError::RecordTooLarge { .. })));
}

#[test]
fn interval_policy_acks_and_syncs() {
    let d = tempfile::tempdir().unwrap();
    let mut c = cfg(d.path());
    c.sync = SyncPolicy::Interval(std::time::Duration::from_millis(5));
    let (wal, _) = Wal::open(c.clone()).unwrap();
    rt().block_on(async {
        for i in 0..50 {
            wal.append(1, payload(i)).await.unwrap();
        }
        assert_eq!(wal.sync().await.unwrap(), 50);
    });
    drop(wal);
    let (wal, _) = Wal::open(c).unwrap();
    assert_eq!(collect(&wal, 1).len(), 50);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Truncating the log at any byte offset (a crash that lost an arbitrary
    /// unsynced suffix) recovers exactly the records fully inside the prefix.
    #[test]
    fn arbitrary_truncation_recovers_a_prefix(n in 1u64..60, cut_frac in 0.0f64..1.0) {
        let d = tempfile::tempdir().unwrap();
        write_n(big_cfg(d.path()), n, SyncPolicy::Never);
        let seg = d.path().join(segment_file_name(1));
        let len = fs::metadata(&seg).unwrap().len();
        let header = vraxelith_wal::format::SEGMENT_HEADER_LEN as u64;
        let cut = header + ((len - header) as f64 * cut_frac) as u64;
        OpenOptions::new().write(true).open(&seg).unwrap().set_len(cut).unwrap();
        let (wal, rep) = Wal::open(big_cfg(d.path())).unwrap();
        let got = collect(&wal, 1);
        prop_assert_eq!(got.len() as u64, rep.records);
        for (i, (seq, p)) in got.iter().enumerate() {
            prop_assert_eq!(*seq, i as u64 + 1);
            prop_assert_eq!(p, &payload(i as u64));
        }
        let next = rt().block_on(wal.append(1, Bytes::from_static(b"z"))).unwrap();
        prop_assert_eq!(next, got.len() as u64 + 1);
    }

    /// A flipped bit in the tail segment never yields corrupted records:
    /// recovery returns an exact prefix of what was written.
    #[test]
    fn bit_flip_in_tail_segment_yields_exact_prefix(n in 1u64..40, pos_frac in 0.0f64..1.0, bit in 0u8..8) {
        let d = tempfile::tempdir().unwrap();
        write_n(big_cfg(d.path()), n, SyncPolicy::Never);
        let seg = d.path().join(segment_file_name(1));
        let mut bytes = fs::read(&seg).unwrap();
        let header = vraxelith_wal::format::SEGMENT_HEADER_LEN;
        let pos = header + ((bytes.len() - header - 1) as f64 * pos_frac) as usize;
        bytes[pos] ^= 1 << bit;
        fs::write(&seg, &bytes).unwrap();
        let (wal, _) = Wal::open(big_cfg(d.path())).unwrap();
        let got = collect(&wal, 1);
        prop_assert!((got.len() as u64) < n);
        for (i, (seq, p)) in got.iter().enumerate() {
            prop_assert_eq!(*seq, i as u64 + 1);
            prop_assert_eq!(p, &payload(i as u64));
        }
    }
}
