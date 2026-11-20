//! Durable, checksummed write-ahead log with group commit.
//!
//! # Durability contract
//!
//! [`Wal::submit`] assigns a monotonically increasing sequence number and
//! enqueues a record. The returned [`PendingAppend`] resolves once the record
//! satisfies the configured [`SyncPolicy`]:
//!
//! * [`SyncPolicy::Always`] - the record (and every record with a smaller
//!   sequence number) has been written *and* `fdatasync`ed. This is the only
//!   policy under which an acknowledgement implies durability across an OS
//!   crash or power loss.
//! * [`SyncPolicy::Interval`] - the record has been handed to the kernel
//!   (`write(2)` returned). It survives a process crash but may be lost on OS
//!   crash/power loss if it falls within the last interval.
//! * [`SyncPolicy::Never`] - as `Interval`, but never synced except on
//!   segment rotation and shutdown. For tests and benchmarks only.
//!
//! The *committed sequence* (see [`Wal::committed_seq`]) is the highest
//! sequence number that satisfies the policy; all lower sequence numbers do too.
//!
//! # Failure semantics
//!
//! Any failed `write` or `fsync` poisons the WAL: on Linux a failed `fsync`
//! may drop dirty pages and clear the error, so retrying is unsafe
//! ("fsyncgate"). A poisoned WAL rejects all further writes; the process must
//! restart, at which point recovery re-reads the on-disk state.
//!
//! # Recovery
//!
//! On open, every segment is scanned. Records are validated by CRC32C,
//! length bounds, and sequence continuity. Invalid data in any segment but
//! the last is reported as corruption because segments are synced before
//! rotation. In the last segment, the durable *synced watermark*
//! ([`watermark`]) separates acknowledged bytes from a possible torn tail:
//!
//! * an invalid record, or a file shorter than the watermark, *below* the
//!   watermark is damage to synced (under `Always`: acknowledged) data and is
//!   reported as [`WalError::Corruption`];
//! * an invalid suffix *above* the watermark is a torn write of
//!   never-acknowledged data and is truncated.
//!
//! Recovery fails conservatively whenever it cannot prove that discarded
//! data was never acknowledged:
//!
//! * if any written watermark slot is damaged, recovery fails: the damaged
//!   slot may have been the newest, and valid records after the other slot
//!   do not prove the log is complete (it may end at a record boundary);
//! * if the watermark file is missing or was never written while a segment
//!   of format version 2 (written by a watermark-aware build) holds data,
//!   recovery fails: the file was lost, not legitimately absent.
//!
//! Only a WAL whose segments are all format version 1 (written before the
//! watermark existed) falls back to truncating an invalid suffix of the last
//! segment, with a warning; the watermark file is created on open.

mod error;
pub mod format;
mod reader;
pub mod watermark;

use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, oneshot, watch};

pub use error::{Result, WalError};
use format::{RECORD_HEADER_LEN, SegmentHeader, encode_record};
pub use reader::{Record, ScanEnd, SegmentScan, scan_segment};
use watermark::WatermarkFile;
pub use watermark::{WATERMARK_FILE, Watermark, WatermarkState};

/// When acknowledged records are made durable. See the crate docs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncPolicy {
    Always,
    Interval(Duration),
    Never,
}

#[derive(Debug, Clone)]
pub struct WalConfig {
    pub dir: PathBuf,
    /// Rotate to a new segment once the active one exceeds this size.
    pub segment_bytes: u64,
    /// Upper bound on a single record payload.
    pub max_record_bytes: usize,
    /// Bytes accepted by `submit` but not yet written. Bounds WAL memory and
    /// provides backpressure to producers.
    pub max_inflight_bytes: usize,
    /// Soft cap on bytes written per group-commit batch.
    pub max_batch_bytes: usize,
    pub sync: SyncPolicy,
    /// The first sequence number handed out will be at least this value. The
    /// storage engine passes `checkpoint + 1` so sequence numbers never go
    /// backwards even if all WAL files were removed.
    pub min_next_seq: u64,
}

impl WalConfig {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Self {
            dir: dir.into(),
            segment_bytes: 64 << 20,
            max_record_bytes: 32 << 20,
            max_inflight_bytes: 256 << 20,
            max_batch_bytes: 8 << 20,
            sync: SyncPolicy::Always,
            min_next_seq: 1,
        }
    }

    fn validate(&self) -> Result<()> {
        if self.max_record_bytes == 0
            || self.max_record_bytes > u32::MAX as usize - RECORD_HEADER_LEN
        {
            return Err(WalError::Config("max_record_bytes out of range".into()));
        }
        if self.max_inflight_bytes < self.max_record_bytes + RECORD_HEADER_LEN
            || self.max_inflight_bytes > Semaphore::MAX_PERMITS.min(u32::MAX as usize)
        {
            return Err(WalError::Config(
                "max_inflight_bytes must be >= max_record_bytes + header and fit in u32".into(),
            ));
        }
        if self.segment_bytes < 4096 {
            return Err(WalError::Config(
                "segment_bytes must be at least 4096".into(),
            ));
        }
        if self.min_next_seq == 0 {
            return Err(WalError::Config("sequence numbers start at 1".into()));
        }
        Ok(())
    }
}

/// Summary of what recovery found on disk.
#[derive(Debug, Clone, Default)]
pub struct RecoveryReport {
    pub segments: usize,
    pub records: u64,
    pub first_seq: Option<u64>,
    pub last_seq: Option<u64>,
    /// Bytes discarded from the tail of the last segment (torn writes).
    pub truncated_bytes: u64,
    pub truncation_reason: Option<String>,
    pub next_seq: u64,
    /// Synced watermark found on disk (`None`: never written, or no
    /// watermark file existed).
    pub watermark: Option<Watermark>,
}

enum Cmd {
    Append {
        seq: u64,
        kind: u8,
        payload: Bytes,
        done: oneshot::Sender<Result<u64>>,
        _permit: OwnedSemaphorePermit,
    },
    Sync {
        done: oneshot::Sender<Result<u64>>,
    },
}

struct Shared {
    dir: PathBuf,
    committed: watch::Sender<u64>,
    poisoned: AtomicBool,
    poison_reason: Mutex<Option<String>>,
    /// Base sequence numbers of live segment files, ascending. The last one is active.
    segments: Mutex<Vec<u64>>,
}

impl Shared {
    fn poison(&self, reason: String) {
        tracing::error!(%reason, "WAL poisoned");
        let mut g = self.poison_reason.lock();
        if g.is_none() {
            *g = Some(reason);
        }
        self.poisoned.store(true, Ordering::SeqCst);
    }

    fn poison_error(&self) -> Option<WalError> {
        if self.poisoned.load(Ordering::SeqCst) {
            Some(WalError::Poisoned(
                self.poison_reason.lock().clone().unwrap_or_default(),
            ))
        } else {
            None
        }
    }
}

struct SubmitState {
    tx: Option<mpsc::Sender<Cmd>>,
    next_seq: u64,
}

/// Handle to an open write-ahead log.
pub struct Wal {
    config: WalConfig,
    submit: Mutex<SubmitState>,
    inflight: Arc<Semaphore>,
    shared: Arc<Shared>,
    writer: Mutex<Option<JoinHandle<()>>>,
}

/// A record that has been sequenced but not necessarily committed.
#[must_use = "the record is not durable until `wait` resolves"]
pub struct PendingAppend {
    seq: u64,
    rx: oneshot::Receiver<Result<u64>>,
}

impl PendingAppend {
    pub fn seq(&self) -> u64 {
        self.seq
    }

    /// Resolve once the record satisfies the WAL's sync policy.
    pub async fn wait(self) -> Result<u64> {
        self.rx.await.map_err(|_| WalError::Closed)?
    }
}

pub fn segment_file_name(base_seq: u64) -> String {
    format!("{base_seq:020}.wal")
}

fn parse_segment_name(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".wal")?;
    if stem.len() != 20 {
        return None;
    }
    stem.parse().ok()
}

pub(crate) fn fsync_dir(dir: &Path) -> Result<()> {
    let f = File::open(dir).map_err(|e| WalError::io(dir, e))?;
    f.sync_all().map_err(|e| WalError::io(dir, e))
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Create a new segment atomically: write header to a temp file, sync, rename, sync dir.
fn create_segment(dir: &Path, base_seq: u64) -> Result<File> {
    let final_path = dir.join(segment_file_name(base_seq));
    let tmp_path = dir.join(format!("{}.tmp", segment_file_name(base_seq)));
    {
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp_path)
            .map_err(|e| WalError::io(&tmp_path, e))?;
        let header = SegmentHeader {
            base_seq,
            created_ms: now_ms(),
            format_version: format::FORMAT_VERSION,
        };
        f.write_all(&header.encode())
            .map_err(|e| WalError::io(&tmp_path, e))?;
        f.sync_all().map_err(|e| WalError::io(&tmp_path, e))?;
    }
    fs::rename(&tmp_path, &final_path).map_err(|e| WalError::io(&final_path, e))?;
    fsync_dir(dir)?;
    OpenOptions::new()
        .append(true)
        .open(&final_path)
        .map_err(|e| WalError::io(&final_path, e))
}

/// Base sequence numbers of the segment files in `dir`, ascending.
/// Read-only; used by callers that inspect a WAL before opening it.
pub fn segment_bases(dir: &Path) -> Result<Vec<u64>> {
    list_segments(dir)
}

fn list_segments(dir: &Path) -> Result<Vec<u64>> {
    let mut bases = Vec::new();
    for entry in fs::read_dir(dir).map_err(|e| WalError::io(dir, e))? {
        let entry = entry.map_err(|e| WalError::io(dir, e))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if let Some(base) = parse_segment_name(&name) {
            bases.push(base);
        }
    }
    bases.sort_unstable();
    Ok(bases)
}

impl Wal {
    /// Open (creating if necessary) the WAL in `config.dir`, running recovery.
    pub fn open(config: WalConfig) -> Result<(Wal, RecoveryReport)> {
        config.validate()?;
        let dir = config.dir.clone();
        if !dir.exists() {
            fs::create_dir_all(&dir).map_err(|e| WalError::io(&dir, e))?;
            if let Some(parent) = dir.parent() {
                fsync_dir(parent)?;
            }
        }
        // Leftover temp files are segments whose creation never completed.
        for entry in fs::read_dir(&dir).map_err(|e| WalError::io(&dir, e))? {
            let entry = entry.map_err(|e| WalError::io(&dir, e))?;
            if entry.file_name().to_string_lossy().ends_with(".wal.tmp") {
                fs::remove_file(entry.path()).map_err(|e| WalError::io(entry.path(), e))?;
            }
        }

        let mut bases = list_segments(&dir)?;
        // Read (never create) the watermark before looking at the segments, so
        // a lost file is detected rather than silently replaced.
        let wm_state = watermark::read(&dir)?;
        let wm = wm_state.watermark();
        if let Some(w) = wm
            && bases.last().is_none_or(|&last| w.segment_base > last)
        {
            return Err(WalError::Corruption {
                path: dir.join(WATERMARK_FILE),
                offset: 0,
                reason: format!(
                    "synced watermark refers to WAL segment {} which does not exist",
                    w.segment_base
                ),
            });
        }
        let mut report = RecoveryReport {
            segments: bases.len(),
            watermark: wm,
            ..Default::default()
        };
        let mut legacy_segments = false;
        let mut prev_end: Option<u64> = None; // next expected base
        let mut last_record_seq: Option<u64> = None;
        let n = bases.len();
        let mut last_segment_empty = false;
        for (i, &base) in bases.iter().enumerate() {
            let path = dir.join(segment_file_name(base));
            let scan = scan_segment(&path, config.max_record_bytes, |_| Ok(()))?;
            if scan.header.base_seq != base {
                return Err(WalError::Corruption {
                    path,
                    offset: 0,
                    reason: format!(
                        "header base_seq {} does not match file name",
                        scan.header.base_seq
                    ),
                });
            }
            if let Some(expected) = prev_end
                && expected != base
            {
                return Err(WalError::Corruption {
                    path,
                    offset: 0,
                    reason: format!("gap between segments: expected base {expected}, found {base}"),
                });
            }
            if wm.is_none() {
                if scan.header.format_version >= 2
                    && scan.file_len > format::SEGMENT_HEADER_LEN as u64
                {
                    return Err(WalError::Corruption {
                        path: dir.join(WATERMARK_FILE),
                        offset: 0,
                        reason: format!(
                            "the synced watermark is missing or was never written, but segment \
                             {} was written by a watermark-aware build and holds data; \
                             acknowledged records cannot be told apart from a torn tail",
                            path.display()
                        ),
                    });
                }
                legacy_segments |= scan.header.format_version < 2;
            }
            if let Some(w) = wm
                && w.segment_base == base
            {
                if let ScanEnd::Invalid { offset, reason } = &scan.end
                    && *offset < w.offset
                {
                    return Err(WalError::Corruption {
                        path,
                        offset: *offset,
                        reason: format!(
                            "{reason}, inside the synced region (synced through offset {} \
                             and sequence {}): acknowledged records are damaged",
                            w.offset, w.last_seq
                        ),
                    });
                }
                if scan.valid_len < w.offset && scan.end == ScanEnd::Clean {
                    return Err(WalError::Corruption {
                        path,
                        offset: scan.valid_len,
                        reason: format!(
                            "segment ends at {} but was synced through offset {} (sequence {}): \
                             acknowledged records are missing",
                            scan.valid_len, w.offset, w.last_seq
                        ),
                    });
                }
            }
            if let ScanEnd::Invalid { offset, reason } = &scan.end {
                if i + 1 < n {
                    return Err(WalError::Corruption {
                        path,
                        offset: *offset,
                        reason: reason.clone(),
                    });
                }
                tracing::warn!(
                    path = %path.display(), offset, reason = %reason,
                    discarded = scan.file_len - offset,
                    "truncating torn tail of last WAL segment"
                );
                let f = OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .map_err(|e| WalError::io(&path, e))?;
                f.set_len(*offset).map_err(|e| WalError::io(&path, e))?;
                f.sync_all().map_err(|e| WalError::io(&path, e))?;
                report.truncated_bytes = scan.file_len - offset;
                report.truncation_reason = Some(reason.clone());
            }
            if scan.records > 0 {
                report.first_seq.get_or_insert(base);
                last_record_seq = scan.last_seq;
            }
            report.records += scan.records;
            prev_end = Some(scan.last_seq.map_or(base, |s| s + 1));
            last_segment_empty = scan.records == 0;
        }
        report.last_seq = last_record_seq;

        let mut next_seq = config.min_next_seq;
        if let Some(end) = prev_end {
            next_seq = next_seq.max(end);
        }
        report.next_seq = next_seq;

        // Choose the active segment: reuse an empty last segment with the right
        // base, otherwise start a new one so sequence numbers stay contiguous
        // within every file.
        let active = if last_segment_empty && bases.last() == Some(&next_seq) {
            let path = dir.join(segment_file_name(next_seq));
            OpenOptions::new()
                .append(true)
                .open(&path)
                .map_err(|e| WalError::io(&path, e))?
        } else {
            if last_segment_empty && let Some(&b) = bases.last() {
                let path = dir.join(segment_file_name(b));
                fs::remove_file(&path).map_err(|e| WalError::io(&path, e))?;
                bases.pop();
            }
            let f = create_segment(&dir, next_seq)?;
            bases.push(next_seq);
            f
        };
        let active_len = active.metadata().map_err(|e| WalError::io(&dir, e))?.len();
        // Every earlier segment is now sealed; make sure its bytes (possibly
        // only in the page cache after a process crash) are durable before the
        // watermark moves past it.
        if bases.len() >= 2 {
            let prev = dir.join(segment_file_name(bases[bases.len() - 2]));
            File::open(&prev)
                .and_then(|f| f.sync_all())
                .map_err(|e| WalError::io(&prev, e))?;
        }
        if legacy_segments {
            tracing::warn!(
                dir = %dir.display(),
                "WAL segments predate the synced watermark (format version 1): an invalid \
                 tail of the last segment is truncated without proof it was unacknowledged"
            );
        }
        let active_base = *bases.last().expect("active segment");
        let mut wm_file = WatermarkFile::open_or_create(&dir, &wm_state)?;
        wm_file
            .store(&Watermark {
                segment_base: active_base,
                offset: active_len,
                last_seq: next_seq - 1,
            })
            .map_err(|e| WalError::io(wm_file.path(), e))?;

        let (committed_tx, _) = watch::channel(next_seq - 1);
        let shared = Arc::new(Shared {
            dir: dir.clone(),
            committed: committed_tx,
            poisoned: AtomicBool::new(false),
            poison_reason: Mutex::new(None),
            segments: Mutex::new(bases),
        });
        let (tx, rx) = mpsc::channel();
        let writer = Writer {
            shared: shared.clone(),
            file: active,
            file_len: active_len,
            written_seq: next_seq - 1,
            synced_seq: next_seq - 1,
            segment_bytes: config.segment_bytes,
            max_batch_bytes: config.max_batch_bytes,
            sync: config.sync,
            buf: Vec::with_capacity(1 << 20),
            watermark: wm_file,
        };
        let handle = std::thread::Builder::new()
            .name("vraxelith-wal-writer".into())
            .spawn(move || writer.run(rx))
            .map_err(|e| WalError::io(&dir, e))?;

        tracing::info!(
            dir = %dir.display(), segments = report.segments, records = report.records,
            next_seq, truncated_bytes = report.truncated_bytes, "WAL opened"
        );
        let wal = Wal {
            inflight: Arc::new(Semaphore::new(config.max_inflight_bytes)),
            config,
            submit: Mutex::new(SubmitState {
                tx: Some(tx),
                next_seq,
            }),
            shared,
            writer: Mutex::new(Some(handle)),
        };
        Ok((wal, report))
    }

    pub fn config(&self) -> &WalConfig {
        &self.config
    }

    /// Sequence and enqueue a record. Waits (asynchronously) while more than
    /// `max_inflight_bytes` are queued. Records are written in sequence order.
    pub async fn submit(&self, kind: u8, payload: Bytes) -> Result<PendingAppend> {
        if payload.len() > self.config.max_record_bytes {
            return Err(WalError::RecordTooLarge {
                len: payload.len(),
                max: self.config.max_record_bytes,
            });
        }
        if let Some(e) = self.shared.poison_error() {
            return Err(e);
        }
        let cost = (payload.len() + RECORD_HEADER_LEN) as u32;
        let permit = self
            .inflight
            .clone()
            .acquire_many_owned(cost)
            .await
            .map_err(|_| WalError::Closed)?;
        let (done, rx) = oneshot::channel();
        let mut st = self.submit.lock();
        let seq = st.next_seq;
        let tx = st.tx.as_ref().ok_or(WalError::Closed)?;
        tx.send(Cmd::Append {
            seq,
            kind,
            payload,
            done,
            _permit: permit,
        })
        .map_err(|_| WalError::Closed)?;
        st.next_seq += 1;
        Ok(PendingAppend { seq, rx })
    }

    /// Submit and wait for commit.
    pub async fn append(&self, kind: u8, payload: Bytes) -> Result<u64> {
        self.submit(kind, payload).await?.wait().await
    }

    /// Force an fsync of everything written so far; returns the synced sequence.
    pub async fn sync(&self) -> Result<u64> {
        let (done, rx) = oneshot::channel();
        {
            let st = self.submit.lock();
            let tx = st.tx.as_ref().ok_or(WalError::Closed)?;
            tx.send(Cmd::Sync { done }).map_err(|_| WalError::Closed)?;
        }
        rx.await.map_err(|_| WalError::Closed)?
    }

    /// Highest sequence number satisfying the sync policy.
    pub fn committed_seq(&self) -> u64 {
        *self.shared.committed.borrow()
    }

    pub fn subscribe_committed(&self) -> watch::Receiver<u64> {
        self.shared.committed.subscribe()
    }

    /// Wait until `committed_seq() >= seq`, or the WAL fails.
    pub async fn wait_committed(&self, seq: u64) -> Result<()> {
        let mut rx = self.subscribe_committed();
        loop {
            if *rx.borrow_and_update() >= seq {
                return Ok(());
            }
            if let Some(e) = self.shared.poison_error() {
                return Err(e);
            }
            if rx.changed().await.is_err() {
                return Err(WalError::Closed);
            }
        }
    }

    /// The next sequence number that will be assigned.
    pub fn next_seq(&self) -> u64 {
        self.submit.lock().next_seq
    }

    pub fn is_poisoned(&self) -> bool {
        self.shared.poisoned.load(Ordering::SeqCst)
    }

    /// Replay all records with `seq >= from_seq` in order. Intended for use at
    /// startup, before new records are submitted.
    pub fn replay(&self, from_seq: u64, mut f: impl FnMut(Record) -> Result<()>) -> Result<u64> {
        let bases = self.shared.segments.lock().clone();
        let mut n = 0;
        for (i, &base) in bases.iter().enumerate() {
            if let Some(&next) = bases.get(i + 1)
                && next <= from_seq
            {
                continue;
            }
            let path = self.shared.dir.join(segment_file_name(base));
            scan_segment(&path, self.config.max_record_bytes, |r| {
                if r.seq >= from_seq {
                    n += 1;
                    f(r)?;
                }
                Ok(())
            })?;
        }
        Ok(n)
    }

    /// Delete segment files that contain only records with `seq <= checkpoint`.
    /// The active segment is never removed. Returns the number of files deleted.
    pub fn remove_through(&self, checkpoint: u64) -> Result<usize> {
        let mut segs = self.shared.segments.lock();
        let mut removed = 0;
        while segs.len() > 1 && segs[1] <= checkpoint.saturating_add(1) {
            let path = self.shared.dir.join(segment_file_name(segs[0]));
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(WalError::io(&path, e)),
            }
            segs.remove(0);
            removed += 1;
        }
        drop(segs);
        if removed > 0 {
            fsync_dir(&self.shared.dir)?;
        }
        Ok(removed)
    }

    /// Number of live segment files.
    pub fn segment_count(&self) -> usize {
        self.shared.segments.lock().len()
    }

    /// Flush, sync and stop the writer thread. Blocks; call from a blocking context.
    pub fn close(&self) -> Result<()> {
        self.submit.lock().tx.take();
        if let Some(h) = self.writer.lock().take() {
            let _ = h.join();
        }
        match self.shared.poison_error() {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        self.submit.lock().tx.take();
        if let Some(h) = self.writer.lock().take() {
            let _ = h.join();
        }
    }
}

struct Writer {
    shared: Arc<Shared>,
    file: File,
    file_len: u64,
    written_seq: u64,
    synced_seq: u64,
    segment_bytes: u64,
    max_batch_bytes: usize,
    sync: SyncPolicy,
    buf: Vec<u8>,
    watermark: WatermarkFile,
}

/// Error returned by an I/O failpoint. The action arguments `enospc` and
/// `eio` (`fail::cfg(name, "return(enospc)")`) yield the OS disk-full and
/// I/O errors; any other argument becomes the message of a generic error.
#[cfg(feature = "failpoints")]
fn injected_io_error(default_msg: &str, msg: Option<String>) -> std::io::Error {
    match msg.as_deref() {
        // ENOSPC ("No space left on device") is 28 on Linux and the BSDs.
        Some("enospc") => std::io::Error::from_raw_os_error(28),
        // EIO ("Input/output error") is 5 on Linux and the BSDs.
        Some("eio") => std::io::Error::from_raw_os_error(5),
        Some(m) => std::io::Error::other(m.to_string()),
        None => std::io::Error::other(default_msg.to_string()),
    }
}

#[cfg(feature = "failpoints")]
macro_rules! failpoint {
    ($name:expr) => {
        fail::fail_point!($name, |msg: Option<String>| {
            Err(injected_io_error($name, msg))
        })
    };
}
#[cfg(not(feature = "failpoints"))]
macro_rules! failpoint {
    ($name:expr) => {};
}

impl Writer {
    fn active_path(&self) -> PathBuf {
        let base = *self.shared.segments.lock().last().expect("active segment");
        self.shared.dir.join(segment_file_name(base))
    }

    fn run(mut self, rx: mpsc::Receiver<Cmd>) {
        let mut batch: Vec<Cmd> = Vec::new();
        let mut last_sync = Instant::now();
        loop {
            let first = match self.sync {
                SyncPolicy::Interval(d) if self.written_seq > self.synced_seq => {
                    let wait = d.saturating_sub(last_sync.elapsed());
                    match rx.recv_timeout(wait) {
                        Ok(c) => Some(c),
                        Err(mpsc::RecvTimeoutError::Timeout) => None,
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
                _ => match rx.recv() {
                    Ok(c) => Some(c),
                    Err(_) => break,
                },
            };
            let mut force_sync = false;
            if let Some(c) = first {
                fn cost(c: &Cmd) -> usize {
                    match c {
                        Cmd::Append { payload, .. } => payload.len() + RECORD_HEADER_LEN,
                        Cmd::Sync { .. } => 0,
                    }
                }
                let mut bytes = cost(&c);
                batch.push(c);
                while bytes < self.max_batch_bytes {
                    match rx.try_recv() {
                        Ok(c) => {
                            bytes += cost(&c);
                            batch.push(c);
                        }
                        Err(_) => break,
                    }
                }
            } else {
                force_sync = true; // interval elapsed
            }
            self.process(&mut batch, force_sync, &mut last_sync);
        }
        // Shutdown: make everything written durable.
        if self.shared.poison_error().is_none() && self.written_seq > self.synced_seq {
            match self.do_sync() {
                Ok(()) => {
                    self.synced_seq = self.written_seq;
                    self.publish_committed(self.written_seq);
                }
                Err(e) => self.shared.poison(format!("fsync at shutdown failed: {e}")),
            }
        }
    }

    fn publish_committed(&self, seq: u64) {
        self.shared.committed.send_if_modified(|c| {
            if seq > *c {
                *c = seq;
                true
            } else {
                false
            }
        });
    }

    fn do_write(&mut self) -> std::io::Result<()> {
        failpoint!("wal-write");
        #[cfg(feature = "failpoints")]
        fail::fail_point!("wal-partial-write", |msg: Option<String>| {
            let half = self.buf.len() / 2;
            self.file.write_all(&self.buf[..half])?;
            Err(injected_io_error("injected partial write", msg))
        });
        self.file.write_all(&self.buf)
    }

    /// Sync the active segment, then durably advance the synced watermark
    /// to its current end (see `watermark` for the ordering argument).
    fn do_sync(&mut self) -> std::io::Result<()> {
        failpoint!("wal-sync");
        self.file.sync_data()?;
        let base = *self.shared.segments.lock().last().expect("active segment");
        self.watermark.store(&Watermark {
            segment_base: base,
            offset: self.file_len,
            last_seq: self.written_seq,
        })
    }

    fn fail_batch(batch: &mut Vec<Cmd>, err: impl Fn() -> WalError) {
        for c in batch.drain(..) {
            match c {
                Cmd::Append { done, .. } => {
                    let _ = done.send(Err(err()));
                }
                Cmd::Sync { done } => {
                    let _ = done.send(Err(err()));
                }
            }
        }
    }

    fn process(&mut self, batch: &mut Vec<Cmd>, force_sync: bool, last_sync: &mut Instant) {
        if let Some(e) = self.shared.poison_error() {
            let msg = e.to_string();
            Self::fail_batch(batch, || WalError::Poisoned(msg.clone()));
            return;
        }
        self.buf.clear();
        let mut want_sync = force_sync || self.sync == SyncPolicy::Always;
        let mut last = self.written_seq;
        for c in batch.iter() {
            match c {
                Cmd::Append {
                    seq, kind, payload, ..
                } => {
                    debug_assert_eq!(*seq, last + 1, "records must arrive in sequence order");
                    // Length was validated in submit(); encoding cannot fail.
                    let _ = encode_record(&mut self.buf, *seq, *kind, payload);
                    last = *seq;
                }
                Cmd::Sync { .. } => want_sync = true,
            }
        }
        if !self.buf.is_empty() {
            if let Err(e) = self.do_write() {
                let msg = format!("write to {} failed: {e}", self.active_path().display());
                self.shared.poison(msg.clone());
                Self::fail_batch(batch, || WalError::Poisoned(msg.clone()));
                return;
            }
            self.file_len += self.buf.len() as u64;
            self.written_seq = last;
        }
        if want_sync && self.written_seq > self.synced_seq {
            if let Err(e) = self.do_sync() {
                let msg = format!("fsync of {} failed: {e}", self.active_path().display());
                self.shared.poison(msg.clone());
                Self::fail_batch(batch, || WalError::Poisoned(msg.clone()));
                return;
            }
            self.synced_seq = self.written_seq;
            *last_sync = Instant::now();
        }
        let committed = match self.sync {
            SyncPolicy::Always => self.synced_seq,
            SyncPolicy::Interval(_) | SyncPolicy::Never => self.written_seq,
        };
        self.publish_committed(committed);
        for c in batch.drain(..) {
            match c {
                Cmd::Append { seq, done, .. } => {
                    let _ = done.send(Ok(seq));
                }
                Cmd::Sync { done } => {
                    let _ = done.send(Ok(self.synced_seq));
                }
            }
        }
        if self.file_len >= self.segment_bytes
            && let Err(e) = self.rotate()
        {
            self.shared.poison(format!("segment rotation failed: {e}"));
        }
    }

    /// Sync the active segment and start a new one at `written_seq + 1`.
    fn rotate(&mut self) -> Result<()> {
        if self.written_seq > self.synced_seq {
            self.do_sync()
                .map_err(|e| WalError::io(self.active_path(), e))?;
            self.synced_seq = self.written_seq;
            self.publish_committed(self.synced_seq);
        }
        let base = self.written_seq + 1;
        let file = create_segment(&self.shared.dir, base)?;
        self.shared.segments.lock().push(base);
        self.file = file;
        self.file_len = format::SEGMENT_HEADER_LEN as u64;
        self.watermark
            .store(&Watermark {
                segment_base: base,
                offset: self.file_len,
                last_seq: self.written_seq,
            })
            .map_err(|e| WalError::io(self.watermark.path(), e))?;
        tracing::debug!(base, "rotated WAL segment");
        Ok(())
    }
}
