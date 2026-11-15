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
//! the highest counter. A file of all zeros means "never written".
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
    Some((
        u(8..16),
        Watermark {
            segment_base: u(16..24),
            offset: u(24..32),
            last_seq: u(32..40),
        },
    ))
}

/// Read the watermark in `dir` without creating or modifying anything.
/// `Ok(None)` if the file is missing or was never written.
pub fn read(dir: &Path) -> Result<Option<Watermark>> {
    let path = dir.join(WATERMARK_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let bytes = fs::read(&path).map_err(|e| WalError::io(&path, e))?;
    if bytes.len() as u64 != FILE_LEN {
        return Err(WalError::Corruption {
            path,
            offset: 0,
            reason: "synced watermark file has the wrong length".into(),
        });
    }
    let slots = [
        decode(&bytes[0..SLOT_LEN]),
        decode(&bytes[SLOT_STRIDE as usize..SLOT_STRIDE as usize + SLOT_LEN]),
    ];
    Ok(slots
        .iter()
        .flatten()
        .max_by_key(|(c, _)| *c)
        .map(|(_, w)| *w))
}

impl WatermarkFile {
    /// Open the watermark file in `dir`, creating an empty one if missing.
    /// Returns `None` as the watermark when it has never been written or the
    /// file did not exist (`existed == false`).
    pub(crate) fn open(dir: &Path) -> Result<(Self, Option<Watermark>, bool)> {
        let path = dir.join(WATERMARK_FILE);
        let existed = path.exists();
        if !existed {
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
        let bytes = fs::read(&path).map_err(|e| WalError::io(&path, e))?;
        let corrupt = |reason: &str| WalError::Corruption {
            path: path.clone(),
            offset: 0,
            reason: reason.into(),
        };
        if bytes.len() as u64 != FILE_LEN {
            return Err(corrupt("synced watermark file has the wrong length"));
        }
        let slots = [
            decode(&bytes[0..SLOT_LEN]),
            decode(&bytes[SLOT_STRIDE as usize..SLOT_STRIDE as usize + SLOT_LEN]),
        ];
        let best = slots.iter().flatten().max_by_key(|(c, _)| *c).copied();
        if best.is_none() && bytes.iter().any(|&b| b != 0) {
            return Err(corrupt(
                "both slots of the synced watermark are invalid; the extent of \
                 acknowledged WAL data is unknown",
            ));
        }
        let file = OpenOptions::new()
            .write(true)
            .open(&path)
            .map_err(|e| WalError::io(&path, e))?;
        Ok((
            WatermarkFile {
                file,
                path,
                counter: best.map_or(0, |(c, _)| c),
            },
            best.map(|(_, w)| w),
            existed,
        ))
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Durably record `w` (steps 3 and 4 of the ordering above).
    pub(crate) fn store(&mut self, w: &Watermark) -> std::io::Result<()> {
        let counter = self.counter + 1;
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

    #[test]
    fn slots_alternate_and_newest_wins() {
        let d = tempfile::tempdir().unwrap();
        let (mut f, w, existed) = WatermarkFile::open(d.path()).unwrap();
        assert!(w.is_none() && !existed);
        for i in 1..=3 {
            f.store(&Watermark {
                segment_base: 1,
                offset: 100 * i,
                last_seq: i,
            })
            .unwrap();
        }
        drop(f);
        let (_, w, existed) = WatermarkFile::open(d.path()).unwrap();
        assert!(existed);
        assert_eq!(w.unwrap().offset, 300);
    }

    #[test]
    fn torn_newest_slot_falls_back_to_previous() {
        let d = tempfile::tempdir().unwrap();
        let (mut f, _, _) = WatermarkFile::open(d.path()).unwrap();
        for i in 1..=2 {
            f.store(&Watermark {
                segment_base: 1,
                offset: 100 * i,
                last_seq: i,
            })
            .unwrap();
        }
        drop(f);
        // Counter 2 lives in slot 0; damage it.
        let p = d.path().join(WATERMARK_FILE);
        let mut b = fs::read(&p).unwrap();
        b[20] ^= 1;
        fs::write(&p, &b).unwrap();
        let (_, w, _) = WatermarkFile::open(d.path()).unwrap();
        assert_eq!(w.unwrap().offset, 100);
        // Both slots damaged: the extent of acknowledged data is unknown.
        b[SLOT_STRIDE as usize + 20] ^= 1;
        fs::write(&p, &b).unwrap();
        assert!(matches!(
            WatermarkFile::open(d.path()),
            Err(WalError::Corruption { .. })
        ));
    }
}
