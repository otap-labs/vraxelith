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
//! * [`SyncPolicy::Interval`] - acknowledges after the write reaches the
//!   operating system (`write(2)` returned). The record survives a process
//!   crash; it may be lost on an OS crash or power loss until it is synced.
//!   While writes remain unsynced, the writer checks the deadline between
//!   batches and initiates a sync when it observes that the interval has
//!   elapsed, even if more commands are queued. Scheduling and I/O can delay
//!   when that sync completes, so the unsynced window is not strictly capped
//!   at one interval.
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
//! restart, at which point recovery re-reads the on-disk state. When a
//! periodic `Interval` sync fails, the commands of the batch being synced
//! and every later one get [`WalError::Poisoned`]; records acknowledged
//! earlier (at write) stay acknowledged but may not be durable. The poisoned
//! writer then waits for commands only (it does not keep retrying the
//! sync).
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
//!
//! # Start of the log
//!
//! The watermark also records the first segment that must exist
//! (`start_base`, RISKS R-37). [`Wal::reclaim_through`] records a new start
//! durably, on the writer thread, before unlinking the segments below it.
//! Recovery ([`validate`], also used read-only by the storage engine's
//! startup preflight) refuses a missing start segment instead of treating
//! the first surviving segment as the start, and removes segments below the
//! start (an interrupted reclamation). A watermark written before the start
//! existed (version 1 slots) makes recovery adopt the first surviving
//! segment once; a prefix lost before that cannot be detected.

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
    /// First required segment after recovery (recorded in the watermark).
    pub start_base: u64,
    /// The start was not recorded on disk (a watermark from before the start
    /// base existed) and was adopted from the first surviving segment.
    pub start_adopted: bool,
    /// Segments below the recorded start that recovery removed (left by an
    /// interrupted reclamation).
    pub leftover_segments_removed: usize,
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
    /// Advance the start of the log past segments whose records all have
    /// `seq <= checkpoint`, then unlink them (see [`Wal::reclaim_through`]).
    Reclaim {
        checkpoint: u64,
        done: oneshot::Sender<Result<usize>>,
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
        // Wake every `wait_committed` waiter: no further sequence will ever be
        // committed, so a waiter parked on the committed watch would otherwise
        // sleep until the WAL is dropped. `send_modify` notifies without
        // changing the committed sequence. It runs after the flag is set: a
        // waiter that checked the flag before it was set has already marked
        // the current value seen, so its `changed()` returns at once and the
        // next check sees the poison.
        self.committed.send_modify(|_| {});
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

/// What the read-only recovery checks found; see [`validate`].
#[derive(Debug, Clone)]
pub struct Validated {
    /// The synced watermark as read.
    pub watermark: WatermarkState,
    /// First required segment: recorded in the watermark (version 2 slot),
    /// or adopted from the first surviving segment when the watermark does
    /// not record it. `None`: no segment and nothing recorded.
    pub start_base: Option<u64>,
    /// Whether `start_base` was recorded rather than adopted.
    pub start_recorded: bool,
    /// Segments below the recorded start, left by a reclamation that crashed
    /// after recording the new start. [`Wal::open`] removes them.
    pub leftover_segments: Vec<u64>,
    /// Required segments (from the start), ascending.
    pub segments: Vec<u64>,
    /// The recorded start segment is missing, but the watermark proves it
    /// held no synced record (it is the synced segment, synced through its
    /// header only). [`Wal::open`] recreates it.
    pub recreate_start: bool,
    /// Valid records in the required segments.
    pub records: u64,
    pub first_seq: Option<u64>,
    pub last_seq: Option<u64>,
    /// The sequence number the log continues with.
    pub next_seq: u64,
    jump: bool,
    torn_tail: Option<(u64, String, u64)>,
    legacy_segments: bool,
    last_segment_empty: bool,
}

/// The read-only part of recovery, shared by [`Wal::open`] and callers that
/// must refuse a damaged WAL before changing anything else on disk.
///
/// Fails with [`WalError::Corruption`] when acknowledged records may be
/// missing: a required segment (from the recorded start through the synced
/// watermark) is absent, segments are not contiguous, synced bytes are
/// damaged or missing, the watermark is damaged or lost while current data
/// exists, or `min_next_seq` lies beyond the end of a log that still holds
/// unreclaimed records (continuing would leave a gap recovery could not tell
/// from a lost segment). Never creates or modifies a file.
pub fn validate(dir: &Path, max_record_bytes: usize, min_next_seq: u64) -> Result<Validated> {
    let (bases, wm_state) = if dir.is_dir() {
        // Read the watermark rather than create it, so a lost file is
        // detected instead of silently replaced.
        (list_segments(dir)?, watermark::read(dir)?)
    } else {
        (Vec::new(), WatermarkState::Missing)
    };
    let wm = wm_state.watermark();
    let corrupt = |path: PathBuf, reason: String| WalError::Corruption {
        path,
        offset: 0,
        reason,
    };
    let (start, start_recorded) = match wm.and_then(|w| w.start_base) {
        Some(s) => (Some(s), true),
        None => (bases.first().copied(), false),
    };
    let (leftover_segments, segments): (Vec<u64>, Vec<u64>) =
        bases.iter().partition(|&&b| start.is_some_and(|s| b < s));
    let mut recreate_start = false;
    if let (Some(s), Some(w)) = (start, wm)
        && start_recorded
    {
        if s > w.segment_base {
            return Err(corrupt(
                dir.join(WATERMARK_FILE),
                format!(
                    "the recorded start of the log (segment {s}) is after the synced \
                     segment {}",
                    w.segment_base
                ),
            ));
        }
        if segments.first() != Some(&s) {
            recreate_start = segments.is_empty()
                && s == w.segment_base
                && w.offset == format::SEGMENT_HEADER_LEN as u64
                && w.last_seq.checked_add(1) == Some(s);
            if !recreate_start {
                let end = segments.first().map_or(w.last_seq, |&b| b - 1);
                return Err(corrupt(
                    dir.join(segment_file_name(s)),
                    format!(
                        "required WAL segment {} is missing: the log starts at sequence {s} \
                         (recorded in {WATERMARK_FILE}) and sequence numbers {s}..={end} \
                         were never reclaimed, so acknowledged records may be lost; \
                         recovery refuses and leaves the surviving files unchanged",
                        segment_file_name(s)
                    ),
                ));
            }
        }
    }
    if let Some(w) = wm
        && !recreate_start
        && segments.last().is_none_or(|&last| w.segment_base > last)
    {
        return Err(corrupt(
            dir.join(WATERMARK_FILE),
            format!(
                "synced watermark refers to WAL segment {} which does not exist",
                w.segment_base
            ),
        ));
    }
    let mut v = Validated {
        watermark: wm_state,
        start_base: start,
        start_recorded,
        leftover_segments,
        segments: Vec::new(),
        recreate_start,
        records: 0,
        first_seq: None,
        last_seq: None,
        next_seq: min_next_seq,
        jump: false,
        torn_tail: None,
        legacy_segments: false,
        last_segment_empty: false,
    };
    let mut prev_end: Option<u64> = None; // next expected base
    if recreate_start {
        prev_end = start;
        v.last_segment_empty = true;
    }
    let n = segments.len();
    for (i, &base) in segments.iter().enumerate() {
        let path = dir.join(segment_file_name(base));
        let scan = scan_segment(&path, max_record_bytes, |_| Ok(()))?;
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
            if scan.header.format_version >= 2 && scan.file_len > format::SEGMENT_HEADER_LEN as u64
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
            v.legacy_segments |= scan.header.format_version < 2;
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
            v.torn_tail = Some((*offset, reason.clone(), scan.file_len));
        }
        if scan.records > 0 {
            v.first_seq.get_or_insert(base);
            v.last_seq = scan.last_seq;
        }
        v.records += scan.records;
        prev_end = Some(scan.last_seq.map_or(base, |s| s + 1));
        v.last_segment_empty = scan.records == 0;
    }
    v.segments = segments;
    if let Some(end) = prev_end {
        v.next_seq = v.next_seq.max(end);
        v.jump = v.next_seq > end;
    }
    if v.jump && v.records > 0 {
        return Err(corrupt(
            dir.to_path_buf(),
            format!(
                "the log ends at sequence {} and still holds unreclaimed records from \
                 sequence {}, but sequence numbers through {} are already in use \
                 (min_next_seq {min_next_seq}); continuing would leave a gap that \
                 recovery could not tell from a lost segment",
                prev_end.unwrap_or(0).saturating_sub(1),
                start.unwrap_or(0),
                v.next_seq - 1
            ),
        ));
    }
    Ok(v)
}

impl Wal {
    /// Open (creating if necessary) the WAL in `config.dir`, running recovery.
    ///
    /// The read-only checks of [`validate`] run first, so a refused open
    /// changes nothing on disk. Only then does recovery remove temporary
    /// files and segments below the recorded start, recreate an empty start
    /// segment, truncate a torn tail, choose the active segment, and write
    /// the watermark.
    pub fn open(config: WalConfig) -> Result<(Wal, RecoveryReport)> {
        config.validate()?;
        let dir = config.dir.clone();
        let v = validate(&dir, config.max_record_bytes, config.min_next_seq)?;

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
        // Segments below the recorded start: a reclamation recorded the new
        // start durably and crashed before (or while) unlinking them.
        for &b in &v.leftover_segments {
            let path = dir.join(segment_file_name(b));
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(WalError::io(&path, e)),
            }
        }
        if !v.leftover_segments.is_empty() {
            tracing::warn!(
                segments = ?v.leftover_segments, start = ?v.start_base,
                "removed WAL segments below the recorded start (interrupted reclamation)"
            );
            fsync_dir(&dir)?;
        }
        if !v.start_recorded && !v.segments.is_empty() {
            tracing::warn!(
                dir = %dir.display(), start = ?v.start_base,
                "the WAL start is not recorded (watermark written before the start base \
                 existed): adopting the first surviving segment; a segment removed before \
                 this upgrade cannot be detected"
            );
        }
        let mut bases = v.segments.clone();
        let start_base = v.start_base;
        if v.recreate_start
            && let Some(s) = start_base
        {
            tracing::warn!(base = s, "recreating the empty start segment of the WAL");
            drop(create_segment(&dir, s)?);
            bases = vec![s];
        }
        if let Some((offset, reason, file_len)) = &v.torn_tail {
            let path = dir.join(segment_file_name(*bases.last().expect("torn segment")));
            tracing::warn!(
                path = %path.display(), offset, reason = %reason,
                discarded = file_len - offset,
                "truncating torn tail of last WAL segment"
            );
            let f = OpenOptions::new()
                .write(true)
                .open(&path)
                .map_err(|e| WalError::io(&path, e))?;
            f.set_len(*offset).map_err(|e| WalError::io(&path, e))?;
            f.sync_all().map_err(|e| WalError::io(&path, e))?;
        }
        let mut report = RecoveryReport {
            segments: bases.len(),
            records: v.records,
            first_seq: v.first_seq,
            last_seq: v.last_seq,
            truncated_bytes: v.torn_tail.as_ref().map_or(0, |(o, _, len)| len - o),
            truncation_reason: v.torn_tail.as_ref().map(|(_, r, _)| r.clone()),
            next_seq: v.next_seq,
            watermark: v.watermark.watermark(),
            start_base: 0,
            start_adopted: !v.start_recorded && !v.segments.is_empty(),
            leftover_segments_removed: v.leftover_segments.len(),
        };
        let next_seq = v.next_seq;
        let mut start = start_base.unwrap_or(next_seq);
        let mut wm_file = WatermarkFile::open_or_create(&dir, &v.watermark)?;

        // Choose the active segment: reuse an empty last segment with the right
        // base, otherwise start a new one so sequence numbers stay contiguous
        // within every file.
        let active = if v.jump {
            // `min_next_seq` is beyond the end of a log whose required
            // segments hold no record (`validate` refuses otherwise): nothing
            // at or after the start is needed, so the start may move to
            // `next_seq`. Record it before removing the empty segments; a
            // crash before the new segment exists leaves an empty start
            // segment that recovery recreates.
            wm_file
                .store(&Watermark {
                    segment_base: next_seq,
                    offset: format::SEGMENT_HEADER_LEN as u64,
                    last_seq: next_seq - 1,
                    start_base: Some(next_seq),
                })
                .map_err(|e| WalError::io(wm_file.path(), e))?;
            start = next_seq;
            for &b in &bases {
                let path = dir.join(segment_file_name(b));
                fs::remove_file(&path).map_err(|e| WalError::io(&path, e))?;
            }
            if !bases.is_empty() {
                fsync_dir(&dir)?;
            }
            bases = vec![next_seq];
            create_segment(&dir, next_seq)?
        } else if v.last_segment_empty && bases.last() == Some(&next_seq) {
            let path = dir.join(segment_file_name(next_seq));
            OpenOptions::new()
                .append(true)
                .open(&path)
                .map_err(|e| WalError::io(&path, e))?
        } else {
            let f = create_segment(&dir, next_seq)?;
            bases.push(next_seq);
            f
        };
        report.start_base = start;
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
        if v.legacy_segments {
            tracing::warn!(
                dir = %dir.display(),
                "WAL segments predate the synced watermark (format version 1): an invalid \
                 tail of the last segment is truncated without proof it was unacknowledged"
            );
        }
        let active_base = *bases.last().expect("active segment");
        wm_file
            .store(&Watermark {
                segment_base: active_base,
                offset: active_len,
                last_seq: next_seq - 1,
                start_base: Some(start),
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
            start,
        };
        let handle = std::thread::Builder::new()
            .name("vraxelith-wal-writer".into())
            .spawn(move || writer.run(rx))
            .map_err(|e| WalError::io(&dir, e))?;

        tracing::info!(
            dir = %dir.display(), segments = report.segments, records = report.records,
            next_seq, start, truncated_bytes = report.truncated_bytes, "WAL opened"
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
            // Tests: the waiter has checked the state and is about to sleep.
            #[cfg(feature = "failpoints")]
            fail::fail_point!("wal-wait-before-sleep");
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

    /// Reclaim the segments whose records all have `seq <= checkpoint`; the
    /// caller guarantees those records are no longer needed. The active
    /// segment is never removed.
    ///
    /// The writer thread serializes this with group commits and rotation: it
    /// durably records the new start of the log in the synced watermark
    /// (under every sync policy) before unlinking any segment, then syncs the
    /// directory. A request that would not advance the start (equal or
    /// older) is a successful no-op. If recording the start fails, nothing is
    /// unlinked; any failure poisons the WAL. Returns the number of segments
    /// removed.
    pub async fn reclaim_through(&self, checkpoint: u64) -> Result<usize> {
        let (done, rx) = oneshot::channel();
        {
            let st = self.submit.lock();
            let tx = st.tx.as_ref().ok_or(WalError::Closed)?;
            tx.send(Cmd::Reclaim { checkpoint, done })
                .map_err(|_| WalError::Closed)?;
        }
        rx.await.map_err(|_| WalError::Closed)?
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
    /// First required segment, carried by every watermark slot.
    start: u64,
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
            // A poisoned writer only fails commands (`process`); it waits for
            // them rather than for a deadline it can no longer meet.
            let first = match self.sync {
                SyncPolicy::Interval(d)
                    if self.written_seq > self.synced_seq
                        && !self.shared.poisoned.load(Ordering::SeqCst) =>
                {
                    let wait = d.saturating_sub(last_sync.elapsed());
                    match rx.recv_timeout(wait) {
                        Ok(c) => Some(c),
                        Err(mpsc::RecvTimeoutError::Timeout) => {
                            // Tests: the writer woke because the sync
                            // deadline passed with nothing queued.
                            #[cfg(feature = "failpoints")]
                            fail::fail_point!("wal-interval-deadline");
                            None
                        }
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
                        Cmd::Sync { .. } | Cmd::Reclaim { .. } => 0,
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
            // The deadline also holds while commands keep arriving: a batch
            // processed after it has passed is synced, so continuous traffic
            // cannot postpone the periodic sync.
            if let SyncPolicy::Interval(d) = self.sync
                && last_sync.elapsed() >= d
            {
                force_sync = true;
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
            start_base: Some(self.start),
        })
    }

    /// Handle [`Cmd::Reclaim`]: record the new start durably, then unlink.
    fn reclaim(&mut self, checkpoint: u64) -> Result<usize> {
        // An earlier failure in this batch (or before) poisoned the WAL:
        // no further watermark write or unlink.
        if let Some(e) = self.shared.poison_error() {
            return Err(e);
        }
        let (victims, new_start) = {
            let segs = self.shared.segments.lock();
            let mut k = 0;
            while k + 1 < segs.len() && segs[k + 1] <= checkpoint.saturating_add(1) {
                k += 1;
            }
            (segs[..k].to_vec(), segs[k])
        };
        if victims.is_empty() || new_start <= self.start {
            return Ok(0);
        }
        let mut w = self.watermark.last().expect("watermark written at open");
        w.start_base = Some(new_start);
        if let Err(e) = self.watermark.store(&w) {
            // The slot may or may not be durable: unlink nothing, poison.
            let msg = format!(
                "recording WAL start {new_start} in {} failed: {e}",
                self.watermark.path().display()
            );
            self.shared.poison(msg.clone());
            return Err(WalError::Poisoned(msg));
        }
        self.start = new_start;
        if let Err(e) = self.unlink_segments(&victims) {
            let msg = format!("removing reclaimed WAL segments failed: {e}");
            self.shared.poison(msg.clone());
            return Err(WalError::Poisoned(msg));
        }
        self.shared.segments.lock().drain(..victims.len());
        tracing::debug!(
            removed = victims.len(),
            start = new_start,
            "reclaimed WAL segments"
        );
        Ok(victims.len())
    }

    /// Unlink reclaimed segments (all below the recorded start), then sync
    /// the directory.
    fn unlink_segments(&self, victims: &[u64]) -> std::io::Result<()> {
        // Crash simulation: the new start is durable, no segment unlinked.
        failpoint!("wal-reclaim-before-unlink");
        for &b in victims {
            let path = self.shared.dir.join(segment_file_name(b));
            match fs::remove_file(&path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e),
            }
            // Crash simulation: part of the victims unlinked, directory not
            // synced.
            failpoint!("wal-reclaim-after-unlink");
        }
        File::open(&self.shared.dir)?.sync_all()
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
                Cmd::Reclaim { done, .. } => {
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
                Cmd::Reclaim { .. } => {}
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
                Cmd::Reclaim { checkpoint, done } => {
                    let r = self.reclaim(checkpoint);
                    let _ = done.send(r);
                }
            }
        }
        // A failure earlier in this batch (a reclaim) poisoned the WAL: no
        // rotation (no new segment, no watermark write).
        if self.shared.poison_error().is_none()
            && self.file_len >= self.segment_bytes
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
                start_base: Some(self.start),
            })
            .map_err(|e| WalError::io(self.watermark.path(), e))?;
        tracing::debug!(base, "rotated WAL segment");
        Ok(())
    }
}
