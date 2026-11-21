//! The synced watermark (RISKS R-02): a durable record of how far the active
//! WAL segment is known to be synced, so recovery can tell a torn tail of
//! never-acknowledged writes (truncate) from damage to acknowledged records
//! (report as corruption).
//!
//! # File format
//!
//! `SYNCED` holds two slots, at offsets 0 and [`SLOT_STRIDE`], in separate
//! 4 KiB blocks so one torn write cannot damage both. Each slot (little
//! endian):
//!
//! | Bytes | Field |
//! |---|---|
//! | 0..8 | magic `VRXSYNC1` |
//! | 8..16 | counter (incremented on every update) |
//! | 16..24 | segment base sequence number |
//! | 24..32 | synced byte offset within that segment |
//! | 32..40 | last synced sequence number |
//! | 40..44 | CRC32C of bytes 0..40 |
//!
//! Updates alternate slots (`counter % 2`); readers take the valid slot with
//! the highest counter. An all-zero slot was never written. A slot that is
//! neither valid nor all-zero is *damaged*, and recovery refuses to start
//! (see `read`).
//!
//! # Ordering (per group commit)
//!
//! 1. write records to the segment; 2. `fdatasync` the segment;
//! 3. write the next slot; 4. `fdatasync` the watermark file;
//! 5. publish the committed sequence (acknowledge).
//!
//! So the watermark never claims bytes that were not durable (it is written
//! only after step 2 returned), and no record is acknowledged under
//! `SyncPolicy::Always` before a durable watermark covers it. A crash
//! between 2 and 4 leaves the previous slot in force: the newer records are
//! synced but were never acknowledged, so treating them as a tail is safe.
//! A failure in step 3 or 4 poisons the WAL like a failed data `fsync`.

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};

use crate::error::{Result, WalError};

pub const WATERMARK_FILE: &str = "SYNCED";
const MAGIC: [u8; 8] = *b"VRXSYNC1";
const SLOT_LEN: usize = 44;
pub const SLOT_STRIDE: u64 = 4096;
const FILE_LEN: u64 = 2 * SLOT_STRIDE;

/// Everything up to `offset` bytes of segment `segment_base` (and every
/// earlier segment) was synced; `last_seq` is the last record in that range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Watermark {
    pub segment_base: u64,
    pub offset: u64,
    pub last_seq: u64,
}

pub(crate) struct WatermarkFile {
    file: File,
    path: PathBuf,
    counter: u64,
}

fn encode(counter: u64, w: &Watermark) -> [u8; SLOT_LEN] {
    let mut b = [0u8; SLOT_LEN];
    b[0..8].copy_from_slice(&MAGIC);
    b[8..16].copy_from_slice(&counter.to_le_bytes());
    b[16..24].copy_from_slice(&w.segment_base.to_le_bytes());
    b[24..32].copy_from_slice(&w.offset.to_le_bytes());
    b[32..40].copy_from_slice(&w.last_seq.to_le_bytes());
    let crc = crc32c::crc32c(&b[0..40]);
    b[40..44].copy_from_slice(&crc.to_le_bytes());
    b
}

fn decode(b: &[u8]) -> Option<(u64, Watermark)> {
    let u = |r: std::ops::Range<usize>| u64::from_le_bytes(b[r].try_into().unwrap());
    if b[0..8] != MAGIC {
        return None;
    }
    let crc = u32::from_le_bytes(b[40..44].try_into().unwrap());
    if crc32c::crc32c(&b[0..40]) != crc {
        return None;
    }
    // The writer increments the counter once per commit, so u64::MAX cannot
    // be written; continuing from it would overflow. Treat it as damage.
    if u(8..16) == u64::MAX {
        return None;
    }
    Some((
        u(8..16),
        Watermark {
            segment_base: u(16..24),
            offset: u(24..32),
            last_seq: u(32..40),
        },
    ))
}

/// What the watermark file says, and how much recovery may rely on it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatermarkState {
    /// No `SYNCED` file exists.
    Missing,
    /// The file exists but no slot was ever written (all zeros).
    NeverWritten,
    /// Every written slot is valid; `Watermark` is the newest.
    Exact(Watermark),
}

impl WatermarkState {
    pub fn watermark(&self) -> Option<Watermark> {
        match self {
            WatermarkState::Exact(w) => Some(*w),
            _ => None,
        }
    }
}

/// Read the watermark in `dir` without creating or modifying anything.
pub fn read(dir: &Path) -> Result<WatermarkState> {
    let path = dir.join(WATERMARK_FILE);
    if !path.exists() {
        return Ok(WatermarkState::Missing);
    }
    let bytes = fs::read(&path).map_err(|e| WalError::io(&path, e))?;
    let corrupt = |reason: &str| WalError::Corruption {
        path: path.clone(),
        offset: 0,
        reason: reason.into(),
    };
    if bytes.len() as u64 != FILE_LEN {
        return Err(corrupt("synced watermark file has the wrong length"));
    }
    // A slot is empty (never written), valid, or damaged.
    let slot = |at: usize| {
        let b = &bytes[at..at + SLOT_LEN];
        if b.iter().all(|&x| x == 0) {
            Ok(None)
        } else {
            decode(b).map(Some).ok_or(())
        }
    };
    let slots = [slot(0), slot(SLOT_STRIDE as usize)];
    let valid: Vec<(u64, Watermark)> = slots.iter().filter_map(|s| s.ok().flatten()).collect();
    let damaged = slots.iter().filter(|s| s.is_err()).count();
    let newest = valid.iter().max_by_key(|(c, _)| *c).map(|(_, w)| *w);
    // A damaged slot is never accepted. It may have held the newest
    // watermark, and no other durable evidence says how far acknowledged
    // records extend: valid records after the remaining slot do not prove
    // the log is complete (it could have been cut at a record boundary).
    // Slots are 44 bytes inside one sector-aligned block, so a crash during
    // an update does not tear them on devices with atomic sector writes (the
    // assumption PostgreSQL makes for pg_control); damage means corruption.
    match (newest, damaged) {
        (_, d) if d > 0 => Err(corrupt(
            "a written slot of the synced watermark is damaged; recovery cannot \
             prove which acknowledged WAL records exist",
        )),
        (None, _) => Ok(WatermarkState::NeverWritten),
        (Some(w), _) => Ok(WatermarkState::Exact(w)),
    }
}

impl WatermarkFile {
    /// Open the existing watermark file in `dir`, or create an empty one.
    /// Recovery reads the state with [`read`] *before* calling this, so a
    /// missing file is never silently replaced before it was checked.
    pub(crate) fn open_or_create(dir: &Path, state: &WatermarkState) -> Result<Self> {
        let path = dir.join(WATERMARK_FILE);
        if *state == WatermarkState::Missing {
            let tmp = dir.join(format!("{WATERMARK_FILE}.tmp"));
            let mut f = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp)
                .map_err(|e| WalError::io(&tmp, e))?;
            f.write_all(&vec![0u8; FILE_LEN as usize])
                .map_err(|e| WalError::io(&tmp, e))?;
            f.sync_all().map_err(|e| WalError::io(&tmp, e))?;
            fs::rename(&tmp, &path).map_err(|e| WalError::io(&path, e))?;
            crate::fsync_dir(dir)?;
        }
        // Continue the counter from the newest slot (recovery has already
        // refused any damaged one).
        let bytes = fs::read(&path).map_err(|e| WalError::io(&path, e))?;
        let counter = [0usize, SLOT_STRIDE as usize]
            .iter()
            .filter_map(|&at| decode(&bytes[at..at + SLOT_LEN]).map(|(c, _)| c))
            .max()
            .unwrap_or(0);
        let file = OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(|e| WalError::io(&path, e))?;
        Ok(WatermarkFile {
            file,
            path,
            counter,
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Durably record `w` (steps 3 and 4 of the ordering above).
    pub(crate) fn store(&mut self, w: &Watermark) -> std::io::Result<()> {
        let counter = self
            .counter
            .checked_add(1)
            .ok_or_else(|| std::io::Error::other("synced watermark counter exhausted"))?;
        let slot = encode(counter, w);
        self.file.write_all_at(&slot, (counter % 2) * SLOT_STRIDE)?;
        #[cfg(feature = "failpoints")]
        fail::fail_point!("wal-watermark-sync", |msg: Option<String>| {
            Err(std::io::Error::other(
                msg.unwrap_or_else(|| "wal-watermark-sync".into()),
            ))
        });
        self.file.sync_data()?;
        self.counter = counter;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn wm(i: u64) -> Watermark {
        Watermark {
            segment_base: 1,
            offset: 100 * i,
            last_seq: i,
        }
    }

    fn file_with(dir: &Path, updates: u64) -> WatermarkFile {
        let mut f = WatermarkFile::open_or_create(dir, &read(dir).unwrap()).unwrap();
        for i in 1..=updates {
            f.store(&wm(i)).unwrap();
        }
        f
    }

    #[test]
    fn states_missing_never_written_and_exact() {
        let d = tempfile::tempdir().unwrap();
        assert_eq!(read(d.path()).unwrap(), WatermarkState::Missing);
        drop(file_with(d.path(), 0));
        assert_eq!(read(d.path()).unwrap(), WatermarkState::NeverWritten);
        // One write leaves the other slot empty, which is not damage.
        drop(file_with(d.path(), 1));
        assert_eq!(read(d.path()).unwrap(), WatermarkState::Exact(wm(1)));
    }

    #[test]
    fn slots_alternate_and_newest_wins() {
        let d = tempfile::tempdir().unwrap();
        drop(file_with(d.path(), 3));
        assert_eq!(read(d.path()).unwrap(), WatermarkState::Exact(wm(3)));
        // Reopening continues the counter.
        let mut f = file_with(d.path(), 0);
        f.store(&wm(4)).unwrap();
        assert_eq!(read(d.path()).unwrap(), WatermarkState::Exact(wm(4)));
    }

    /// Fuzzer finding (PLAN step 3, `wal_recovery` target): a slot with a
    /// valid checksum and counter `u64::MAX` was accepted, and the next
    /// store overflowed the counter (a panic with overflow checks; without
    /// them the new slot got counter 0 and the stale slot stayed "newest").
    /// The writer can never produce that counter, so the slot is damaged.
    #[test]
    fn exhausted_slot_counter_is_corruption() {
        for (at, other) in [(0, SLOT_STRIDE as usize), (SLOT_STRIDE as usize, 0)] {
            let d = tempfile::tempdir().unwrap();
            drop(file_with(d.path(), 2));
            let p = d.path().join(WATERMARK_FILE);
            let mut b = fs::read(&p).unwrap();
            b[at..at + SLOT_LEN].copy_from_slice(&encode(u64::MAX, &wm(9)));
            b[other..other + SLOT_LEN].fill(0);
            fs::write(&p, &b).unwrap();
            assert!(
                matches!(read(d.path()), Err(WalError::Corruption { .. })),
                "slot at {at}"
            );
        }
    }

    #[test]
    fn any_damaged_slot_is_corruption() {
        for at in [20, SLOT_STRIDE as usize + 20] {
            let d = tempfile::tempdir().unwrap();
            drop(file_with(d.path(), 2));
            let p = d.path().join(WATERMARK_FILE);
            let mut b = fs::read(&p).unwrap();
            b[at] ^= 1;
            fs::write(&p, &b).unwrap();
            assert!(
                matches!(read(d.path()), Err(WalError::Corruption { .. })),
                "damage at {at}"
            );
        }
    }
}
