use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::Arc;

use bytes::Bytes;
use proptest::prelude::*;
use vraxelith_wal::{
    SyncPolicy, WATERMARK_FILE, Wal, WalConfig, WalError, WatermarkState, segment_file_name,
};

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
fn reclaim_through_keeps_unflushed_records() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let (wal, _) = Wal::open(cfg(d.path())).unwrap();
    let before = wal.segment_count();
    let removed = rt().block_on(wal.reclaim_through(150)).unwrap();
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

    /// A crash loses an arbitrary suffix that the synced watermark does not
    /// cover: recovery returns exactly the records fully inside the prefix.
    /// Losing bytes the watermark covers (acknowledged records) is reported
    /// as corruption instead of being silently truncated (R-02).
    #[test]
    fn truncation_is_recovered_above_the_watermark_and_reported_below(
        n in 2u64..60, k_frac in 0.0f64..1.0, cut_frac in 0.0f64..1.0,
    ) {
        let d = tempfile::tempdir().unwrap();
        let k = 1 + ((n - 1) as f64 * k_frac) as u64;
        let (wal, _) = Wal::open(big_cfg(d.path())).unwrap();
        let wm_path = d.path().join(WATERMARK_FILE);
        rt().block_on(async {
            for i in 0..n {
                wal.append(1, payload(i)).await.unwrap();
                if i + 1 == k {
                    snapshot_watermark(&wm_path);
                }
            }
        });
        wal.close().unwrap();
        drop(wal);
        // As if the process died right after record k: later syncs never
        // reached the watermark.
        fs::write(&wm_path, fs::read(d.path().join("wm.snapshot")).unwrap()).unwrap();
        let wm = vraxelith_wal::watermark::read(d.path())
            .unwrap()
            .watermark()
            .unwrap();
        prop_assert_eq!(wm.last_seq, k);

        let seg = d.path().join(segment_file_name(1));
        let len = fs::metadata(&seg).unwrap().len();
        let header = vraxelith_wal::format::SEGMENT_HEADER_LEN as u64;
        let cut = header + ((len - header) as f64 * cut_frac) as u64;
        OpenOptions::new().write(true).open(&seg).unwrap().set_len(cut).unwrap();
        match Wal::open(big_cfg(d.path())) {
            Ok((wal, rep)) => {
                prop_assert!(cut >= wm.offset, "cut {} below watermark {} accepted", cut, wm.offset);
                let got = collect(&wal, 1);
                prop_assert_eq!(got.len() as u64, rep.records);
                prop_assert!(rep.records >= k);
                for (i, (seq, p)) in got.iter().enumerate() {
                    prop_assert_eq!(*seq, i as u64 + 1);
                    prop_assert_eq!(p, &payload(i as u64));
                }
                let next = rt().block_on(wal.append(1, Bytes::from_static(b"z"))).unwrap();
                prop_assert_eq!(next, got.len() as u64 + 1);
            }
            Err(WalError::Corruption { .. }) => prop_assert!(cut < wm.offset),
            Err(e) => prop_assert!(false, "unexpected error {}", e),
        }
    }

    /// A flipped bit anywhere in an acknowledged record of the active segment
    /// is reported as corruption; recovery never truncates it away (R-02).
    #[test]
    fn bit_flip_in_acknowledged_records_is_reported(
        n in 1u64..40, pos_frac in 0.0f64..1.0, bit in 0u8..8,
    ) {
        let d = tempfile::tempdir().unwrap();
        write_n(big_cfg(d.path()), n, SyncPolicy::Always);
        let seg = d.path().join(segment_file_name(1));
        let mut bytes = fs::read(&seg).unwrap();
        let header = vraxelith_wal::format::SEGMENT_HEADER_LEN;
        let pos = header + ((bytes.len() - header - 1) as f64 * pos_frac) as usize;
        bytes[pos] ^= 1 << bit;
        fs::write(&seg, &bytes).unwrap();
        let reported = matches!(Wal::open(big_cfg(d.path())), Err(WalError::Corruption { .. }));
        prop_assert!(reported, "flip at {} not reported", pos);
    }
}

/// Copy the watermark file to `wm.snapshot` next to it.
fn snapshot_watermark(wm_path: &Path) {
    let snap = wm_path.with_file_name("wm.snapshot");
    fs::copy(wm_path, snap).unwrap();
}

#[test]
fn corrupt_last_acknowledged_record_in_active_segment_is_an_error() {
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 20, SyncPolicy::Always);
    let seg = d.path().join(segment_file_name(1));
    let mut bytes = fs::read(&seg).unwrap();
    let last = bytes.len() - 1; // last payload byte of the last acknowledged record
    bytes[last] ^= 0x01;
    fs::write(&seg, &bytes).unwrap();
    match Wal::open(big_cfg(d.path())) {
        Err(WalError::Corruption { reason, .. }) => {
            assert!(reason.contains("acknowledged"), "{reason}")
        }
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("damaged acknowledged record was silently truncated"),
    }
}

#[test]
fn watermark_pointing_at_a_missing_segment_is_an_error() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let mut bases: Vec<_> = fs::read_dir(d.path())
        .unwrap()
        .filter_map(|e| {
            let n = e.unwrap().file_name().to_string_lossy().to_string();
            n.strip_suffix(".wal").map(|b| b.parse::<u64>().unwrap())
        })
        .collect();
    bases.sort();
    fs::remove_file(d.path().join(segment_file_name(*bases.last().unwrap()))).unwrap();
    assert!(matches!(
        Wal::open(cfg(d.path())),
        Err(WalError::Corruption { .. })
    ));
}

/// Offset of the watermark slot with the highest counter.
fn newest_slot(dir: &Path) -> usize {
    let b = fs::read(dir.join(WATERMARK_FILE)).unwrap();
    let stride = vraxelith_wal::watermark::SLOT_STRIDE as usize;
    let counter = |at: usize| u64::from_le_bytes(b[at + 8..at + 16].try_into().unwrap());
    if counter(stride) > counter(0) {
        stride
    } else {
        0
    }
}

fn flip(path: &Path, at: usize) {
    let mut b = fs::read(path).unwrap();
    b[at] ^= 0x01;
    fs::write(path, b).unwrap();
}

/// Rewrite a segment header as format version 1 (written before the
/// watermark existed).
fn make_legacy(seg: &Path) {
    let mut b = fs::read(seg).unwrap();
    b[8..12].copy_from_slice(&1u32.to_le_bytes());
    let crc = crc32c::crc32c(&b[0..28]);
    b[28..32].copy_from_slice(&crc.to_le_bytes());
    fs::write(seg, b).unwrap();
}

#[test]
fn damaged_newest_watermark_slot_and_damaged_tail_is_an_error() {
    // Two acknowledged records; then the newest watermark slot and the
    // second record are damaged. Falling back to the older slot would
    // silently truncate the acknowledged second record.
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 2, SyncPolicy::Always);
    flip(&d.path().join(WATERMARK_FILE), newest_slot(d.path()) + 20);
    let seg = d.path().join(segment_file_name(1));
    let len = fs::metadata(&seg).unwrap().len() as usize;
    flip(&seg, len - 1);
    match Wal::open(big_cfg(d.path())) {
        Err(WalError::Corruption { reason, .. }) => {
            assert!(reason.contains("cannot prove"), "{reason}")
        }
        Err(e) => panic!("unexpected error {e}"),
        Ok((_, rep)) => panic!(
            "acknowledged data discarded: {} records kept, {} bytes truncated",
            rep.records, rep.truncated_bytes
        ),
    }
}

#[test]
fn damaged_watermark_slot_is_refused_even_when_the_log_looks_intact() {
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 5, SyncPolicy::Always);
    flip(&d.path().join(WATERMARK_FILE), newest_slot(d.path()) + 20);
    assert!(matches!(
        Wal::open(big_cfg(d.path())),
        Err(WalError::Corruption { .. })
    ));
}

#[test]
fn damaged_watermark_slot_and_truncation_at_a_record_boundary_is_an_error() {
    // Two acknowledged records; the newest watermark slot is damaged and the
    // log is cut exactly after record one. The remaining log is well formed,
    // so only the watermark can tell that record two is missing.
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 2, SyncPolicy::Always);
    let seg = d.path().join(segment_file_name(1));
    let after_first = (vraxelith_wal::format::SEGMENT_HEADER_LEN
        + vraxelith_wal::format::RECORD_HEADER_LEN
        + payload(0).len()) as u64;
    flip(&d.path().join(WATERMARK_FILE), newest_slot(d.path()) + 20);
    OpenOptions::new()
        .write(true)
        .open(&seg)
        .unwrap()
        .set_len(after_first)
        .unwrap();
    match Wal::open(big_cfg(d.path())) {
        Err(WalError::Corruption { .. }) => {}
        Err(e) => panic!("unexpected error {e}"),
        Ok((wal, rep)) => panic!(
            "acknowledged record lost: {} of 2 records recovered",
            collect(&wal, 1).len().max(rep.records as usize)
        ),
    }
}

#[test]
fn lost_watermark_file_in_a_current_wal_is_an_error() {
    for never_written in [false, true] {
        let d = tempfile::tempdir().unwrap();
        write_n(big_cfg(d.path()), 10, SyncPolicy::Always);
        let wm = d.path().join(WATERMARK_FILE);
        if never_written {
            fs::write(&wm, vec![0u8; 8192]).unwrap();
        } else {
            fs::remove_file(&wm).unwrap();
        }
        match Wal::open(big_cfg(d.path())) {
            Err(WalError::Corruption { reason, .. }) => {
                assert!(reason.contains("watermark-aware"), "{reason}")
            }
            Err(e) => panic!("unexpected error {e}"),
            Ok(_) => panic!("lost watermark (never_written={never_written}) not detected"),
        }
        // The check must not have recreated the file.
        assert_eq!(wm.exists(), never_written);
    }
}

#[test]
fn legacy_wal_without_watermark_falls_back_to_tail_truncation() {
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 10, SyncPolicy::Always);
    fs::remove_file(d.path().join(WATERMARK_FILE)).unwrap();
    let seg = d.path().join(segment_file_name(1));
    make_legacy(&seg);
    let len = fs::metadata(&seg).unwrap().len();
    OpenOptions::new()
        .write(true)
        .open(&seg)
        .unwrap()
        .set_len(len - 3)
        .unwrap();
    let (wal, rep) = Wal::open(big_cfg(d.path())).unwrap();
    assert!(rep.watermark.is_none());
    assert_eq!(collect(&wal, 1).len(), 9);
    drop(wal);
    // The file now exists, so the next recovery is protected again.
    assert!(matches!(
        vraxelith_wal::watermark::read(d.path()).unwrap(),
        WatermarkState::Exact(_)
    ));
}

// --- Start of the log (RISKS R-37) ---

/// File name -> bytes for every file in a WAL directory.
fn tree(dir: &Path) -> std::collections::BTreeMap<String, Vec<u8>> {
    fs::read_dir(dir)
        .unwrap()
        .map(|e| {
            let e = e.unwrap();
            (
                e.file_name().to_string_lossy().to_string(),
                fs::read(e.path()).unwrap(),
            )
        })
        .collect()
}

/// The start of the log recorded in the newest watermark slot.
fn start_of(dir: &Path) -> Option<u64> {
    vraxelith_wal::watermark::read(dir)
        .unwrap()
        .watermark()
        .unwrap()
        .start_base
}

fn bases(dir: &Path) -> Vec<u64> {
    vraxelith_wal::segment_bases(dir).unwrap()
}

#[test]
fn stale_and_equal_reclaim_requests_are_no_ops() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let (wal, _) = Wal::open(cfg(d.path())).unwrap();
    let rt = rt();
    assert!(rt.block_on(wal.reclaim_through(150)).unwrap() > 0);
    let start = start_of(d.path()).unwrap();
    assert_eq!(start, bases(d.path())[0]);
    assert!(start <= 151);
    // The same checkpoint (equal start) and older ones: no slot write, no
    // unlink.
    let before = tree(d.path());
    for checkpoint in [150, start - 1, 100, 0] {
        assert_eq!(rt.block_on(wal.reclaim_through(checkpoint)).unwrap(), 0);
        assert_eq!(
            tree(d.path()),
            before,
            "checkpoint {checkpoint} changed the WAL"
        );
    }
    assert_eq!(collect(&wal, 151).len(), 150);
}

#[test]
fn rotation_after_reclaim_keeps_the_recorded_start() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let (wal, _) = Wal::open(cfg(d.path())).unwrap();
    let rt = rt();
    rt.block_on(wal.reclaim_through(150)).unwrap();
    let start = start_of(d.path()).unwrap();
    let segments = wal.segment_count();
    rt.block_on(async {
        for i in 300..600 {
            assert_eq!(wal.append(1, payload(i)).await.unwrap(), i + 1);
        }
    });
    assert!(wal.segment_count() > segments, "no rotation");
    // Every slot written since (group commits and rotations) carries it.
    assert_eq!(start_of(d.path()), Some(start));
    wal.close().unwrap();
    drop(wal);
    let (wal, rep) = Wal::open(cfg(d.path())).unwrap();
    assert_eq!(
        (
            rep.start_base,
            rep.start_adopted,
            rep.leftover_segments_removed
        ),
        (start, false, 0)
    );
    let got = collect(&wal, 151);
    assert_eq!(got.len(), 450);
    assert!(got.windows(2).all(|w| w[0].0 + 1 == w[1].0));
}

/// Rewrite `SYNCED` as a build without the start base left it: the newest
/// watermark as a version 1 slot (44 bytes), the other slot empty.
fn make_watermark_v1(dir: &Path) {
    let w = vraxelith_wal::watermark::read(dir)
        .unwrap()
        .watermark()
        .unwrap();
    let mut b = vec![0u8; 2 * vraxelith_wal::watermark::SLOT_STRIDE as usize];
    b[0..8].copy_from_slice(b"VRXSYNC1");
    b[8..16].copy_from_slice(&1u64.to_le_bytes());
    b[16..24].copy_from_slice(&w.segment_base.to_le_bytes());
    b[24..32].copy_from_slice(&w.offset.to_le_bytes());
    b[32..40].copy_from_slice(&w.last_seq.to_le_bytes());
    let crc = crc32c::crc32c(&b[0..40]);
    b[40..44].copy_from_slice(&crc.to_le_bytes());
    fs::write(dir.join(WATERMARK_FILE), b).unwrap();
}

/// Upgrade from a version 1 watermark. Its start is not recorded, so the
/// first open adopts the first surviving segment: a prefix lost *before*
/// the upgrade cannot be detected. From then on the start is recorded, and
/// losing it is refused with the directory left unchanged.
#[test]
fn version_1_watermark_adopts_its_first_segment_and_records_it() {
    let d = tempfile::tempdir().unwrap();
    write_n(cfg(d.path()), 300, SyncPolicy::Always);
    let b = bases(d.path());
    assert!(b.len() >= 4, "{b:?}");
    make_watermark_v1(d.path());
    assert_eq!(start_of(d.path()), None);
    fs::remove_file(d.path().join(segment_file_name(b[0]))).unwrap();

    let (wal, rep) = Wal::open(cfg(d.path())).unwrap();
    assert!(rep.start_adopted);
    assert_eq!(rep.start_base, b[1]);
    assert_eq!(start_of(d.path()), Some(b[1]));
    // Undetectable: the records of the segment lost before adoption are gone.
    assert_eq!(collect(&wal, 1)[0].0, b[1]);
    wal.close().unwrap();
    drop(wal);

    fs::remove_file(d.path().join(segment_file_name(b[1]))).unwrap();
    let before = tree(d.path());
    for _ in 0..2 {
        match Wal::open(cfg(d.path())) {
            Err(WalError::Corruption { reason, .. }) => {
                assert!(reason.contains("required WAL segment"), "{reason}")
            }
            Err(e) => panic!("unexpected error {e}"),
            Ok(_) => panic!("lost start segment accepted after adoption"),
        }
        assert_eq!(tree(d.path()), before);
    }
}

/// `min_next_seq` beyond the end of a log that still holds records: moving
/// the start forward could skip a record that is still needed (the WAL
/// cannot tell), and continuing behind a gap would make the next start
/// fail. Refused, nothing changed.
#[test]
fn min_next_seq_beyond_a_log_with_records_is_refused() {
    let d = tempfile::tempdir().unwrap();
    write_n(big_cfg(d.path()), 5, SyncPolicy::Always);
    let mut c = big_cfg(d.path());
    c.min_next_seq = 20;
    let before = tree(d.path());
    match Wal::open(c) {
        Err(WalError::Corruption { reason, .. }) => {
            assert!(reason.contains("already in use"), "{reason}")
        }
        Err(e) => panic!("unexpected error {e}"),
        Ok(_) => panic!("opened behind a gap"),
    }
    assert_eq!(tree(d.path()), before);
    let (wal, _) = Wal::open(big_cfg(d.path())).unwrap();
    assert_eq!(collect(&wal, 1).len(), 5);
}

/// A log with no record moves its start to `min_next_seq`, recording the
/// new start before creating the segment. A crash in between leaves the
/// start segment missing while the watermark says nothing was synced in
/// it: recovery recreates it. Once a record in it was synced, losing it is
/// corruption.
#[test]
fn missing_empty_start_segment_is_recreated_only_if_nothing_was_synced_in_it() {
    let d = tempfile::tempdir().unwrap();
    drop(Wal::open(cfg(d.path())).unwrap());
    let mut c = cfg(d.path());
    c.min_next_seq = 11;
    {
        let (wal, rep) = Wal::open(c.clone()).unwrap();
        assert_eq!(rep.start_base, 11);
        wal.close().unwrap();
    }
    assert_eq!(bases(d.path()), [11]);
    fs::remove_file(d.path().join(segment_file_name(11))).unwrap();
    let (wal, rep) = Wal::open(c.clone()).unwrap();
    assert_eq!((rep.start_base, bases(d.path())), (11, vec![11]));
    assert_eq!(rt().block_on(wal.append(1, payload(0))).unwrap(), 11);
    wal.close().unwrap();
    drop(wal);

    fs::remove_file(d.path().join(segment_file_name(11))).unwrap();
    assert!(matches!(Wal::open(c), Err(WalError::Corruption { .. })));
}
