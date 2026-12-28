use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use arrow::array::RecordBatch;
use bytes::Bytes;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use parking_lot::{Mutex, RwLock};
use prost::Message;
use tokio::sync::Notify;
use vraxelith_model::{Converted, Signal, convert_logs, convert_metrics, convert_spans};
use vraxelith_wal::{SyncPolicy, Wal, WalConfig};

use crate::error::{Error, Result};
use crate::manifest::{Manifest, SegmentMeta, StreamKey, create_dir_durable};
use crate::payload::IngestPayload;
use crate::segment::{self, SegmentOptions, TraceFilter};

mod admission;
mod retention;
pub use admission::AdmissionRefusals;

const WAL_DIR: &str = "wal";
const SEGMENTS_DIR: &str = "segments";

#[derive(Debug, Clone)]
pub struct CompactionOptions {
    pub enabled: bool,
    /// Merge once a (partition, level) group has this many segments.
    pub min_segments: usize,
    /// Upper bound on the summed file size of one merge's inputs.
    pub max_input_bytes: u64,
    /// After a compaction round that merged, run one due-flush pass, then
    /// return free allocator memory to the OS with `malloc_trim(0)`. glibc
    /// otherwise keeps memory freed by merges resident (RISKS R-28). Only
    /// on Linux with glibc; a no-op elsewhere.
    pub malloc_trim: bool,
    /// With `malloc_trim` set: also trim when this long has passed since
    /// the last trim ended (or, before any trim, since the round started
    /// merging) while a compaction round is merging, even in the middle of
    /// one long merge. Rounds that merge nothing (idle) never arm it. A
    /// round-end trim is skipped while a fallback trim runs or within
    /// `TRIM_COALESCE` after one, so trims never overlap or run back to
    /// back. Default `DEFAULT_MALLOC_TRIM_FALLBACK` (10 s, measured at 75k
    /// in bench-results/2026-11-29-trim-fallback-75k); `None`: only
    /// round-end trims (the behaviour before the fallback). Zero is
    /// rejected by `EngineConfig::validate`.
    pub malloc_trim_fallback: Option<Duration>,
}

/// The default `CompactionOptions::malloc_trim_fallback`.
pub const DEFAULT_MALLOC_TRIM_FALLBACK: Duration = Duration::from_secs(10);

/// A round-end trim this soon after a fallback trim ended is skipped.
const TRIM_COALESCE: Duration = Duration::from_secs(2);

impl Default for CompactionOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            min_segments: 4,
            max_input_bytes: 512 << 20,
            malloc_trim: true,
            malloc_trim_fallback: Some(DEFAULT_MALLOC_TRIM_FALLBACK),
        }
    }
}

#[derive(Debug, Clone)]
pub struct EngineConfig {
    pub data_dir: PathBuf,
    pub wal_sync: SyncPolicy,
    pub wal_segment_bytes: u64,
    pub max_record_bytes: usize,
    /// Freeze a stream's memtable once it holds this many bytes.
    pub memtable_flush_bytes: usize,
    /// Freeze a memtable once its oldest entry is this old. Bounds WAL size and replay time.
    pub memtable_max_age: Duration,
    /// Global limit for active plus frozen memtables. A batch larger than
    /// this can never fit; the client must split it.
    pub memtable_hard_limit_bytes: usize,
    /// Default: one quarter of the global limit. Capped at limit / active tenants.
    pub memtable_tenant_floor_bytes: Option<usize>,
    pub tenant_active_window: Duration,
    pub memtable_pressure_freeze_min_bytes: usize,
    pub partition_duration: Duration,
    pub segment: SegmentOptions,
    pub compaction: CompactionOptions,
    /// Retention per signal; `None` keeps data forever.
    pub retention: HashMap<Signal, Duration>,
    /// Byte budget for flush and merge preparation (reservations, see
    /// `flush_reserve_bytes`). Must hold the flush reserve plus a minimum
    /// merge.
    pub maintenance_memory_bytes: u64,
}

impl EngineConfig {
    pub fn new(data_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            wal_sync: SyncPolicy::Always,
            wal_segment_bytes: 64 << 20,
            max_record_bytes: 64 << 20,
            memtable_flush_bytes: 64 << 20,
            memtable_max_age: Duration::from_secs(300),
            memtable_hard_limit_bytes: 1 << 30,
            memtable_tenant_floor_bytes: None,
            tenant_active_window: Duration::from_secs(60),
            memtable_pressure_freeze_min_bytes: 1 << 20,
            partition_duration: Duration::from_secs(3600),
            segment: SegmentOptions::default(),
            compaction: CompactionOptions::default(),
            retention: HashMap::new(),
            maintenance_memory_bytes: 3 << 29,
        }
    }

    /// The part of `maintenance_memory_bytes` only flushes may take: the
    /// flush estimate for the largest regular memtable (a memtable freezes
    /// at `memtable_flush_bytes`, and one more record can pass it).
    pub fn flush_reserve_bytes(&self) -> u64 {
        crate::memory::flush_estimate(
            self.memtable_flush_bytes as u64 + self.max_record_bytes as u64,
        )
    }

    /// The smallest merge the budget must fit beside the flush reserve:
    /// `compaction.max_input_bytes` of compressed inputs held whole, two
    /// inputs and an output batch of the minimum batch rows, at the default
    /// bytes per row.
    pub fn min_merge_bytes(&self) -> u64 {
        if !self.compaction.enabled {
            return 0;
        }
        self.compaction.max_input_bytes
            + crate::memory::merge_decoded_estimate(
                &[crate::memory::MIN_MERGE_BATCH_ROWS as u64; 2],
                crate::memory::MIN_MERGE_BATCH_ROWS,
                crate::memory::DEFAULT_BYTES_PER_ROW,
            )
    }

    pub fn validate(&self) -> Result<()> {
        if self.memtable_flush_bytes == 0
            || self.memtable_hard_limit_bytes < self.memtable_flush_bytes
        {
            return Err(Error::Config(
                "memtable_hard_limit_bytes must be >= memtable_flush_bytes > 0".into(),
            ));
        }
        if self.partition_duration.as_nanos() == 0
            || self.partition_duration.as_nanos() > i64::MAX as u128
        {
            return Err(Error::Config("partition_duration out of range".into()));
        }
        if self.compaction.malloc_trim_fallback == Some(Duration::ZERO) {
            // A zero interval would trim back to back for as long as a
            // round merges.
            return Err(Error::Config(
                "compaction.malloc_trim_fallback must be > 0 (None: trim only after rounds)".into(),
            ));
        }
        if self.compaction.min_segments < 2 {
            return Err(Error::Config("compaction.min_segments must be >= 2".into()));
        }
        if !(1..=22).contains(&self.segment.zstd_level) {
            return Err(Error::Config("segment.zstd_level must be in 1..=22".into()));
        }
        let (budget, reserve, merge) = (
            self.maintenance_memory_bytes,
            self.flush_reserve_bytes(),
            self.min_merge_bytes(),
        );
        if budget / 1024 > u32::MAX as u64 {
            return Err(Error::Config(
                "maintenance_memory_bytes must be below 4 TiB".into(),
            ));
        }
        if budget < reserve.saturating_add(merge) {
            return Err(Error::Config(format!(
                "maintenance_memory_bytes ({budget}) must be >= the flush reserve \
                 ({reserve}: 4 x (memtable_flush_bytes + max_record_bytes)) plus a minimum \
                 merge ({merge}: compaction.max_input_bytes plus two 4K-row inputs)"
            )));
        }
        Ok(())
    }
}

/// Decoded OTLP export request of any signal.
#[derive(Debug, Clone)]
pub enum OtlpRequest {
    Logs(ExportLogsServiceRequest),
    Traces(ExportTraceServiceRequest),
    Metrics(ExportMetricsServiceRequest),
}

impl OtlpRequest {
    pub fn signal(&self) -> Signal {
        match self {
            OtlpRequest::Logs(_) => Signal::Logs,
            OtlpRequest::Traces(_) => Signal::Traces,
            OtlpRequest::Metrics(_) => Signal::Metrics,
        }
    }

    fn convert(&self, ingest_ns: i64) -> Result<Converted> {
        let r = match self {
            OtlpRequest::Logs(r) => convert_logs(r, ingest_ns),
            OtlpRequest::Traces(r) => convert_spans(r, ingest_ns),
            OtlpRequest::Metrics(r) => convert_metrics(r, ingest_ns),
        };
        r.map_err(|e| Error::InvalidArgument(e.to_string()))
    }

    fn encoded_len(&self) -> usize {
        match self {
            OtlpRequest::Logs(r) => r.encoded_len(),
            OtlpRequest::Traces(r) => r.encoded_len(),
            OtlpRequest::Metrics(r) => r.encoded_len(),
        }
    }

    fn encode(&self) -> Bytes {
        match self {
            OtlpRequest::Logs(r) => r.encode_to_vec(),
            OtlpRequest::Traces(r) => r.encode_to_vec(),
            OtlpRequest::Metrics(r) => r.encode_to_vec(),
        }
        .into()
    }

    fn decode(signal: Signal, b: &[u8]) -> Result<Self> {
        let e = |e: prost::DecodeError| Error::Corruption(format!("WAL OTLP payload: {e}"));
        Ok(match signal {
            Signal::Logs => OtlpRequest::Logs(ExportLogsServiceRequest::decode(b).map_err(e)?),
            Signal::Traces => OtlpRequest::Traces(ExportTraceServiceRequest::decode(b).map_err(e)?),
            Signal::Metrics => {
                OtlpRequest::Metrics(ExportMetricsServiceRequest::decode(b).map_err(e)?)
            }
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IngestOutcome {
    pub accepted: u64,
    pub rejected: u64,
    pub first_error: Option<String>,
    /// WAL sequence number; `None` if nothing was accepted.
    pub seq: Option<u64>,
}

/// Tenant ids appear in file paths, so they are restricted to a safe alphabet.
pub fn validate_tenant(t: &str) -> Result<()> {
    let ok = !t.is_empty()
        && t.len() <= 64
        && t.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
        && !t.starts_with('-');
    if ok {
        Ok(())
    } else {
        Err(Error::InvalidArgument(format!("invalid tenant id {t:?}")))
    }
}

pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

fn now_ms() -> u64 {
    (now_ns() / 1_000_000) as u64
}

// ---------------------------------------------------------------------------
// In-memory state
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Memtable {
    entries: Vec<retention::Entry>,
    bytes: usize,
    rows: usize,
    created: Option<Instant>,
}

impl Memtable {
    fn push(&mut self, seq: u64, batch: RecordBatch) -> usize {
        let b = segment::batch_bytes(&batch);
        self.bytes += b;
        self.rows += batch.num_rows();
        self.created.get_or_insert_with(Instant::now);
        self.entries.push(retention::Entry::new(seq, batch, b));
        b
    }
    fn min_seq(&self) -> Option<u64> {
        self.entries.first().map(|e| e.seq)
    }
    fn max_seq(&self) -> Option<u64> {
        self.entries.last().map(|e| e.seq)
    }
    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[derive(Default)]
struct StreamMem {
    active: Memtable,
    /// Frozen memtables, oldest first. Flushed strictly in order so that the
    /// flushed records of a stream are always a prefix by sequence number.
    frozen: VecDeque<Arc<Memtable>>,
}

impl StreamMem {
    fn freeze(&mut self) -> bool {
        if self.active.is_empty() {
            return false;
        }
        let m = std::mem::take(&mut self.active);
        self.frozen.push_back(Arc::new(m));
        true
    }
}

/// The segment-id allocator shared by flush and merge preparation. Every
/// output file gets its id here before it is written, so two preparations
/// never share a path. It starts past the recovered manifest (after orphan
/// removal, so no unreferenced file can carry a reusable id); an id reserved
/// by an abandoned preparation is a gap. Ids stop at `u64::MAX - 1`, so the
/// manifest's `next_segment_id` (highest published id + 1) never wraps; a
/// reservation that does not fit fails and changes nothing.
struct SegmentIds {
    /// The lowest id not yet handed out.
    next: AtomicU64,
}

impl SegmentIds {
    fn new(manifest: &Manifest) -> Self {
        let past_live = manifest
            .all_segments()
            .map(|s| s.id.saturating_add(1))
            .max()
            .unwrap_or(0);
        Self {
            next: AtomicU64::new(manifest.next_segment_id.max(past_live)),
        }
    }

    /// Reserve `n` consecutive ids, or report the next id if `n` more would
    /// pass `u64::MAX - 1`.
    fn reserve(&self, n: u64) -> std::result::Result<std::ops::Range<u64>, u64> {
        self.next
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                cur.checked_add(n)
            })
            .map(|cur| cur..cur + n)
    }
}

/// The exclusive lock on the data directory (`LOCK`), shared by everything
/// that may still write in the directory: the engine, every blocking task
/// that writes segment, manifest or backup files, and every obsolete segment
/// handle (whose drop deletes its files). The lock is released only when the
/// last lease is dropped, so a writer that outlives its async owner keeps
/// another engine from opening the directory until it has finished.
#[derive(Clone)]
struct DirLease(Arc<LockFile>);

/// The locked `LOCK` file. Closing it releases the lock; `released` is set
/// only after the close, so a [`DirLockWatch`] never reports the lock free
/// before another engine could take it.
struct LockFile {
    file: Option<fs::File>,
    released: Arc<AtomicBool>,
}

impl Drop for LockFile {
    fn drop(&mut self) {
        drop(self.file.take());
        self.released.store(true, Ordering::SeqCst);
    }
}

impl DirLease {
    fn new(file: fs::File) -> Self {
        Self(Arc::new(LockFile {
            file: Some(file),
            released: Arc::default(),
        }))
    }
}

/// Observes an engine's data-directory lock (`LOCK`). The lock is shared by
/// the engine, every blocking task still writing in the directory, and
/// every obsolete segment handle still referenced (by a query or a
/// retained [`StreamSnapshot`]), whose drop deletes its files. It is
/// released, and another engine can open the directory, only once the last
/// of them is gone; the watch does not keep it held.
#[derive(Clone)]
pub struct DirLockWatch(Arc<AtomicBool>);

impl DirLockWatch {
    /// Whether the lock has been released (the `LOCK` file is closed).
    pub fn is_released(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// A live segment. Files are deleted when the segment has been removed from
/// the manifest *and* the last query holding a reference drops it.
pub struct SegmentHandle {
    pub meta: SegmentMeta,
    pub path: PathBuf,
    pub filter_path: Option<PathBuf>,
    obsolete: AtomicBool,
    /// Set with `obsolete`: the deletion in `drop` keeps the directory locked
    /// even if a reader drops the handle after the engine is gone.
    obsolete_lease: OnceLock<DirLease>,
    filter: OnceLock<Option<Arc<TraceFilter>>>,
    /// Set only after the file matched the manifest (see `verified_file`).
    verified: OnceLock<Arc<fs::File>>,
}

impl SegmentHandle {
    fn new(dir: &Path, meta: SegmentMeta) -> Arc<Self> {
        Arc::new(Self {
            path: dir.join(&meta.path),
            filter_path: meta.trace_filter_path.as_ref().map(|p| dir.join(p)),
            meta,
            obsolete: AtomicBool::new(false),
            obsolete_lease: OnceLock::new(),
            filter: OnceLock::new(),
            verified: OnceLock::new(),
        })
    }

    /// Removed from the manifest: delete the files when the last reference
    /// is dropped, holding `lease` until then.
    fn mark_obsolete(&self, lease: &DirLease) {
        let _ = self.obsolete_lease.set(lease.clone());
        self.obsolete.store(true, Ordering::SeqCst);
    }

    /// The segment file, opened and checked against the length and CRC32C
    /// recorded in the manifest. Readers must decode from this `File`, not
    /// by reopening the path: the check then covers exactly the bytes they
    /// read, even if the path is later replaced.
    ///
    /// Only a successful check is cached, and only for this handle (one
    /// immutable segment instance); a new handle, such as after a restart,
    /// checks again. A failed check returns `Error::Corruption` every time.
    /// The check reads the whole file once per handle.
    pub fn verified_file(&self) -> Result<Arc<fs::File>> {
        if let Some(f) = self.verified.get() {
            return Ok(f.clone());
        }
        let file = fs::File::open(&self.path).map_err(|e| Error::io(&self.path, e))?;
        segment::verify_open_file(
            &file,
            &self.path,
            self.meta.file_bytes,
            self.meta.file_crc32c,
        )?;
        Ok(self.verified.get_or_init(|| Arc::new(file)).clone())
    }

    /// Whether this segment may contain `hex_trace_id`. False positives are
    /// possible; false negatives are not. A filter that cannot be loaded is
    /// treated as "may contain" so lookups degrade to scanning, never to
    /// missing data.
    pub fn may_contain_trace(&self, hex_trace_id: &str) -> bool {
        let Some(p) = &self.filter_path else {
            return false;
        };
        let f = self.filter.get_or_init(|| match TraceFilter::load(p, self.meta.trace_filter_crc32c) {
            Ok(f) => Some(Arc::new(f)),
            Err(e) => {
                tracing::error!(segment = self.meta.id, error = %e, "failed to load trace filter");
                None
            }
        });
        f.as_ref().is_none_or(|f| f.may_contain(hex_trace_id))
    }
}

impl Drop for SegmentHandle {
    fn drop(&mut self) {
        if self.obsolete.load(Ordering::SeqCst) {
            for p in std::iter::once(&self.path).chain(self.filter_path.as_ref()) {
                if let Err(e) = fs::remove_file(p)
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    tracing::warn!(path = %p.display(), error = %e, "failed to delete obsolete segment file");
                }
            }
        }
    }
}

struct State {
    mem: HashMap<StreamKey, StreamMem>,
    segments: HashMap<StreamKey, Vec<Arc<SegmentHandle>>>,
    mem_bytes: usize,
    retained: retention::Retained,
    admission: admission::Admission,
}

/// Point-in-time view of one stream for queries.
pub struct StreamSnapshot {
    pub key: StreamKey,
    /// Committed batches in arrival order. Clones, projections and slices
    /// sharing any input buffer keep the original batch charged after flush.
    pub mem: Vec<RecordBatch>,
    pub segments: Vec<Arc<SegmentHandle>>,
}

#[derive(Debug, Default)]
struct Counters {
    ingest_requests: AtomicU64,
    ingested_rows: AtomicU64,
    rejected_rows: AtomicU64,
    ingest_bytes: AtomicU64,
    flushes: AtomicU64,
    flushed_rows: AtomicU64,
    flushed_bytes: AtomicU64,
    compactions: AtomicU64,
    compaction_rounds: AtomicU64,
    compaction_bytes_in: AtomicU64,
    compaction_bytes_out: AtomicU64,
    merge_stale_discards: AtomicU64,
    retention_segments_deleted: AtomicU64,
    retention_bytes_deleted: AtomicU64,
    malloc_trims: AtomicU64,
    malloc_trim_micros: AtomicU64,
    malloc_trim_fallbacks: AtomicU64,
    malloc_trims_coalesced: AtomicU64,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct EngineStats {
    pub ingest_requests: u64,
    pub ingested_rows: u64,
    pub rejected_rows: u64,
    pub ingest_bytes: u64,
    pub backpressure_rejections: u64,
    pub admission_refusals: AdmissionRefusals,
    pub admission_refusals_by_tenant: BTreeMap<String, AdmissionRefusals>,
    pub memtable_pressure_freezes: u64,
    pub flushes: u64,
    pub flushed_rows: u64,
    pub flushed_bytes: u64,
    pub compactions: u64,
    /// Compaction rounds started (background and explicit), merging or not.
    pub compaction_rounds: u64,
    pub compaction_bytes_in: u64,
    pub compaction_bytes_out: u64,
    /// Prepared merges discarded at publication because an input was
    /// removed meanwhile (retention).
    pub merge_stale_discards: u64,
    pub retention_segments_deleted: u64,
    pub retention_bytes_deleted: u64,
    /// `malloc_trim(0)` calls after compaction, and their total duration.
    pub malloc_trims: u64,
    pub malloc_trim_micros: u64,
    /// Of `malloc_trims`, those started by the fallback timer
    /// (`CompactionOptions::malloc_trim_fallback`).
    pub malloc_trim_fallbacks: u64,
    /// Round-end trims skipped because a fallback trim was running or had
    /// just ended.
    pub malloc_trims_coalesced: u64,
    /// Buffered bytes (active and frozen), excluding published data.
    pub memtable_bytes: u64,
    pub memtable_retained_bytes: u64,
    pub memtable_retained_bytes_by_tenant: BTreeMap<String, usize>,
    /// Buffered plus reader-retained bytes, the amount used by admission.
    pub memtable_charged_bytes: u64,
    pub segments: u64,
    pub segment_bytes: u64,
    pub segment_rows: u64,
    pub wal_segments: u64,
    pub wal_committed_seq: u64,
    pub manifest_version: u64,
    /// Maintenance memory (`EngineConfig::maintenance_memory_bytes`):
    /// reservations are claims taken before allocating, and their sum never
    /// exceeds the budget; measured allocations are sampled at checkpoints
    /// and can exceed reservations between them (overshoot). Neither bounds
    /// RSS (R-28).
    pub maintenance_memory_budget_bytes: u64,
    pub maintenance_flush_reserve_bytes: u64,
    /// Reserved now, and the largest sum of reservations so far.
    pub maintenance_reserved_bytes: u64,
    pub maintenance_reserved_peak_bytes: u64,
    /// Largest measured allocation of one flush or merge at a checkpoint.
    pub maintenance_measured_peak_bytes: u64,
    /// Flushes that needed more than the flush reserve, and those that
    /// needed more than the whole budget (run alone, exclusive mode).
    pub flush_memory_oversized: u64,
    pub flush_memory_exclusive: u64,
    /// Flush checkpoints that measured more than the flush held, and the
    /// largest excess (exclusive mode counts its unreserved excess too).
    pub flush_memory_overshoots: u64,
    pub flush_memory_overshoot_max_bytes: u64,
    /// Merges abandoned for memory (then retried smaller), or for a flush
    /// waiting for memory; merges deferred because memory was not free.
    pub merge_memory_abandons: u64,
    pub merge_flush_priority_abandons: u64,
    pub merge_memory_deferred: u64,
    /// Merge checkpoints that measured more than the merge held, the
    /// largest excess, and those whose excess was larger than the output
    /// batch measured at the same checkpoint.
    pub merge_memory_overshoots: u64,
    pub merge_memory_overshoot_max_bytes: u64,
    pub merge_memory_overshoots_above_output_batch: u64,
    /// Compaction groups whose smallest merge cannot fit the merge share.
    pub compaction_unfit_groups: u64,
    pub fatal: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub struct RecoveryInfo {
    pub wal_records_replayed: u64,
    pub wal_records_skipped: u64,
    pub wal_truncated_bytes: u64,
    pub orphan_files_removed: u64,
    pub segments: usize,
    pub manifest_version: u64,
    /// This open published `wal_required = true` (first open of a fresh
    /// directory, a restored backup, or a directory from an older build).
    pub wal_required_published: bool,
    /// Largest number of encoded WAL payload bytes replay held at once
    /// (records read but not yet converted). Replay reads and converts one
    /// record at a time, so this is the largest replayed record.
    pub replay_peak_payload_bytes: u64,
    /// Flushes run during replay (`memtable_hard_limit_bytes / 2` reached).
    pub recovery_flushes: u64,
    pub duration: Duration,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct IntegrityReport {
    pub segments_checked: u64,
    pub rows_checked: u64,
    pub bytes_checked: u64,
    pub errors: Vec<String>,
}

pub struct Engine {
    cfg: EngineConfig,
    wal: Wal,
    state: RwLock<State>,
    /// Current manifest, and the publication lock (`publish` in
    /// docs/design/concurrent-flush-compaction.md): held only to apply one
    /// change to the latest manifest (store, then swap in-memory state), or
    /// for a backup's copy. Taken last (after `flush_slot` or
    /// `compaction_slot`), through `lock_publish`; nothing waits for
    /// maintenance memory while holding it. Its holders run on owned tasks
    /// ([`Engine::run_owned`]), so it is held until they complete even if
    /// the caller is cancelled.
    manifest: tokio::sync::Mutex<Manifest>,
    /// The task holding `manifest` (for the memory-wait assertion).
    publish_holder: Mutex<Option<tokio::task::Id>>,
    /// One flush pass at a time (explicit flush, backup, shutdown, the
    /// maintenance loop): frozen memtables are flushed in order, and their
    /// preparation runs outside `manifest`.
    flush_slot: tokio::sync::Mutex<()>,
    /// One compaction round at a time; its merges prepare outside
    /// `manifest`, concurrently with a flush.
    compaction_slot: tokio::sync::Mutex<()>,
    manifest_version: AtomicU64,
    /// Held across sequence assignment and memtable insertion so that, for
    /// every stream, memtable order equals sequence order and no committed
    /// record can be "in flight" while the WAL floor is computed.
    ingest_order: tokio::sync::Mutex<()>,
    fatal: Mutex<Option<String>>,
    closing: AtomicBool,
    /// Admission of owned work (`run_owned`) against shutdown.
    owned: Mutex<OwnedGate>,
    /// Notified when the last admitted owned operation ends.
    owned_idle: Notify,
    /// Notified when the last maintenance worker exits.
    workers_idle: Notify,
    /// Wakes the flush worker: a memtable froze, a memtable got its first
    /// row (a new age deadline), a compaction round ended with a flush due,
    /// or shutdown began.
    flush_needed: Arc<Notify>,
    /// Wakes the compaction worker: a flush published segments, or
    /// shutdown began.
    compaction_wake: Arc<Notify>,
    /// Trim coordination (`CompactionOptions::malloc_trim_fallback`).
    trim: Mutex<TrimState>,
    /// Wakes the fallback trim worker: a round started merging, shutdown.
    trim_wake: Arc<Notify>,
    counters: Counters,
    /// Ids for prepared segment files.
    segment_ids: SegmentIds,
    /// Byte budget for flush and merge preparation.
    memory: Arc<crate::memory::MaintenanceMemory>,
    /// Merge groups whose smallest form does not fit the merge share, keyed
    /// by every segment of the group; skipped until the group changes.
    unfit_merges: Mutex<HashSet<GroupKey>>,
    /// The data-directory lock. Declared after `wal`, so the WAL writer
    /// thread is joined before the engine's lease is released.
    lease: DirLease,
    /// This engine, for spawning work that must outlive a cancelled caller.
    this: Weak<Engine>,
}

impl Engine {
    /// Open the engine, running crash recovery.
    pub async fn open(mut cfg: EngineConfig) -> Result<(Arc<Engine>, RecoveryInfo)> {
        cfg.validate()?;
        let started = Instant::now();
        create_dir_durable(&cfg.data_dir)?;
        // Segment paths are handed to the query layer's object store, which
        // requires absolute paths.
        cfg.data_dir = fs::canonicalize(&cfg.data_dir).map_err(|e| Error::io(&cfg.data_dir, e))?;
        let dir = cfg.data_dir.clone();
        let lease = DirLease::new(acquire_lock(&dir)?);
        // Compatibility checks are read-only and run before recovery changes
        // anything on disk (files or directories), so a refused start leaves
        // the directory exactly as the build that wrote it expects.
        let loaded = Manifest::load(&dir)?;
        if loaded.is_none() {
            refuse_missing_manifest(&dir)?;
        }
        let stored_schema_version = loaded.as_ref().map(|m| m.table_schema_version);
        let checked = loaded.map(|m| check_schema_version(m, &dir)).transpose()?;
        // The same read-only WAL checks as `Wal::open` (shared code), here
        // before the manifest temp file or orphans are removed: a missing
        // required WAL segment is refused with every file left in place.
        let min_next_seq = checked.as_ref().map_or(0, |(m, _)| m.max_seq) + 1;
        let wal_checked =
            vraxelith_wal::validate(&dir.join(WAL_DIR), cfg.max_record_bytes, min_next_seq)?;
        // A directory that uses a WAL must still have it: an absent `wal/`,
        // `SYNCED` missing or never written would otherwise start an empty
        // WAL and lose acknowledged records that were not flushed (R-37).
        if checked.as_ref().is_some_and(|(m, _)| m.wal_required)
            && !matches!(
                wal_checked.watermark,
                vraxelith_wal::WatermarkState::Exact(_)
            )
        {
            return Err(Error::Corruption(format!(
                "{} is missing, or its {} file is missing or was never written, but \
                 MANIFEST records that this data directory uses a WAL: acknowledged \
                 records that were not flushed would be lost; refusing to start an empty \
                 WAL (database files were left unchanged and no WAL was created)",
                dir.join(WAL_DIR).display(),
                vraxelith_wal::WATERMARK_FILE
            )));
        }
        check_wal_replayable(
            &dir.join(WAL_DIR),
            &wal_checked.segments,
            cfg.max_record_bytes,
        )?;
        // Every segment the manifest lists must exist with its recorded
        // size. Checked here, read-only, so a refused start keeps
        // `MANIFEST.tmp` and unlisted files (orphans) an operator may need.
        let segments = match &checked {
            Some((m, _)) => listed_segments(&dir, m)?,
            None => HashMap::new(),
        };
        // Recovery: mutations start here.
        create_dir_durable(&dir.join(SEGMENTS_DIR))?;
        Manifest::remove_temp(&dir)?;
        let (mut manifest, schema_upgrade) = match checked {
            Some(c) => c,
            None => {
                let m = Manifest::new();
                m.store(&dir)?;
                (m, false)
            }
        };
        let mut info = RecoveryInfo {
            manifest_version: manifest.version,
            segments: segments.values().map(Vec::len).sum(),
            ..Default::default()
        };

        // Remove files not referenced by the manifest.
        let live: HashSet<PathBuf> = manifest
            .all_segments()
            .flat_map(|s| {
                std::iter::once(dir.join(&s.path))
                    .chain(s.trace_filter_path.as_ref().map(|p| dir.join(p)))
            })
            .collect();
        info.orphan_files_removed = remove_orphans(&dir.join(SEGMENTS_DIR), &live)?;

        let mut wcfg = WalConfig::new(dir.join(WAL_DIR));
        wcfg.sync = cfg.wal_sync;
        wcfg.segment_bytes = cfg.wal_segment_bytes;
        wcfg.max_record_bytes = cfg.max_record_bytes;
        wcfg.max_inflight_bytes = (cfg.max_record_bytes + 64).max(256 << 20);
        wcfg.min_next_seq = manifest.max_seq + 1;
        let (wal, wal_report) = Wal::open(wcfg)?;
        info.wal_truncated_bytes = wal_report.truncated_bytes;
        // `Wal::open` returned, so the WAL and a written `SYNCED` slot are
        // durable. Record that this directory requires them before anything
        // is replayed or served, so before any acknowledgement. Only a fresh
        // directory, a restored backup or one written by an older build needs
        // this publication; a failure fails the open. A pending table schema
        // upgrade is not persisted here (only after replay, below).
        if !manifest.wal_required {
            let mut next = manifest.clone();
            next.wal_required = true;
            next.version += 1;
            if schema_upgrade && let Some(v) = stored_schema_version {
                next.table_schema_version = v;
            }
            next.store(&dir)?;
            manifest.wal_required = true;
            manifest.version = next.version;
            info.wal_required_published = true;
        }
        info.manifest_version = manifest.version;

        let memory = crate::memory::MaintenanceMemory::new(
            cfg.maintenance_memory_bytes,
            cfg.flush_reserve_bytes(),
        );
        let engine = Arc::new_cyclic(|this| Engine {
            this: this.clone(),
            manifest_version: AtomicU64::new(manifest.version),
            cfg,
            wal,
            state: RwLock::new(State {
                mem: HashMap::new(),
                segments,
                mem_bytes: 0,
                retained: Default::default(),
                admission: Default::default(),
            }),
            segment_ids: SegmentIds::new(&manifest),
            memory,
            unfit_merges: Mutex::new(HashSet::new()),
            manifest: tokio::sync::Mutex::new(manifest),
            publish_holder: Mutex::new(None),
            flush_slot: tokio::sync::Mutex::new(()),
            compaction_slot: tokio::sync::Mutex::new(()),
            ingest_order: tokio::sync::Mutex::new(()),
            fatal: Mutex::new(None),
            closing: AtomicBool::new(false),
            owned: Mutex::new(OwnedGate::default()),
            owned_idle: Notify::new(),
            workers_idle: Notify::new(),
            flush_needed: Arc::new(Notify::new()),
            compaction_wake: Arc::new(Notify::new()),
            trim: Mutex::new(TrimState::default()),
            trim_wake: Arc::new(Notify::new()),
            counters: Counters::default(),
            lease,
        });

        // The read-only preflight (`check_wal_replayable`) decoded every WAL
        // payload header with the current converter version, so the in-place
        // schema upgrade can be made durable now, before a recovery flush
        // writes segments in the new schema.
        if schema_upgrade {
            engine.manifest.lock().await.store(&dir)?;
        }

        // Replay records not yet contained in segments, in sequence order, one
        // record at a time: each is decoded and converted inside the WAL scan,
        // so replay holds one encoded record, not the whole backlog. Once the
        // memtables pass half their hard limit, the scan stops after that
        // record, the memtables are flushed (outside the WAL reader, which has
        // returned), and the scan resumes at the next sequence number.
        // Recovery flushes do not reclaim WAL segments (`recovery_flush`).
        let flushed: HashMap<StreamKey, u64> = {
            let m = engine.manifest.lock().await;
            m.streams
                .values()
                .filter_map(|e| e.key.clone().map(|k| (k, e.state.flushed_seq)))
                .collect()
        };
        let flush_at = engine.cfg.memtable_hard_limit_bytes / 2;
        let mut from = 1;
        loop {
            let mut replay_err = None;
            let mut resume = None;
            let scanned = engine.wal.replay(from, |rec| {
                let seq = rec.seq;
                info.replay_peak_payload_bytes =
                    info.replay_peak_payload_bytes.max(rec.payload.len() as u64);
                let step = (|| -> Result<bool> {
                    let p = IngestPayload::decode(rec.kind, rec.payload)?;
                    let key = StreamKey::new(p.tenant.clone(), p.signal);
                    if seq <= flushed.get(&key).copied().unwrap_or(0) {
                        info.wal_records_skipped += 1;
                        return Ok(false);
                    }
                    let req = OtlpRequest::decode(p.signal, &p.request)?;
                    let conv = req.convert(p.ingest_ns)?;
                    if conv.batch.num_rows() > 0 {
                        engine.insert_mem(key, seq, conv.batch);
                    }
                    info.wal_records_replayed += 1;
                    Ok(engine.state.read().mem_bytes > flush_at)
                })();
                match step {
                    Ok(false) => Ok(()),
                    Ok(true) => {
                        resume = Some(seq + 1);
                        Err(vraxelith_wal::WalError::Closed)
                    }
                    Err(e) => {
                        replay_err = Some(e);
                        Err(vraxelith_wal::WalError::Closed)
                    }
                }
            });
            if let Some(e) = replay_err {
                return Err(e);
            }
            match resume {
                Some(next) => {
                    engine.recovery_flush().await?;
                    info.recovery_flushes += 1;
                    // Crash simulation: recovery stops after a flush.
                    crate::failpoint!("recovery-after-flush");
                    from = next;
                }
                None => {
                    scanned?;
                    break;
                }
            }
        }
        // Records that survived in the page cache but were never synced become
        // durable now, before anything is served.
        engine.wal.sync().await?;
        info.duration = started.elapsed();
        tracing::info!(?info, "storage engine recovered");
        Ok((engine, info))
    }

    pub fn config(&self) -> &EngineConfig {
        &self.cfg
    }

    /// Whether an active memtable is due for flush: older than
    /// `memtable_max_age` or at least `memtable_flush_bytes`.
    fn active_due(&self, m: &Memtable) -> bool {
        m.created
            .is_some_and(|c| c.elapsed() >= self.cfg.memtable_max_age)
            || m.bytes >= self.cfg.memtable_flush_bytes
    }

    /// Whether a non-forced flush pass would write anything: some stream has
    /// a frozen memtable, or an active one that is due.
    fn flush_due(&self) -> bool {
        let st = self.state.read();
        st.mem
            .values()
            .any(|sm| !sm.frozen.is_empty() || self.active_due(&sm.active))
    }

    /// Fatal error or shutdown observed: optional background work stops.
    fn stopping(&self) -> bool {
        self.closing.load(Ordering::SeqCst) || self.fatal.lock().is_some()
    }

    /// Refuse to mutate state after a fatal error (flush checks this too).
    fn check_not_fatal(&self) -> Result<()> {
        match self.fatal.lock().clone() {
            Some(m) => Err(Error::Fatal(m)),
            None => Ok(()),
        }
    }

    fn check_writable(&self) -> Result<()> {
        if let Some(m) = self.fatal.lock().clone() {
            return Err(Error::Fatal(m));
        }
        if self.closing.load(Ordering::SeqCst) {
            return Err(Error::ShuttingDown);
        }
        Ok(())
    }

    /// Take the publication lock (always last: after a slot, never before
    /// one). Records the holding task for `assert_not_publishing`.
    async fn lock_publish(&self) -> PublishGuard<'_> {
        let guard = self.manifest.lock().await;
        *self.publish_holder.lock() = tokio::task::try_id();
        PublishGuard {
            guard,
            holder: &self.publish_holder,
        }
    }

    /// Rule R2: no task takes (or waits for) maintenance memory while it
    /// holds the publication lock.
    fn assert_not_publishing(&self) {
        if let Some(me) = tokio::task::try_id() {
            debug_assert!(
                *self.publish_holder.lock() != Some(me),
                "maintenance memory requested while holding the publication lock"
            );
        }
    }

    /// Reserve ids for `n` output files. Running out of ids is permanent, so
    /// it makes the engine read-only (nothing is written or published).
    fn reserve_segment_ids(&self, n: u64) -> Result<std::ops::Range<u64>> {
        self.segment_ids.reserve(n).map_err(|next| {
            self.set_fatal(format!(
                "segment id space exhausted: {n} ids needed, next id {next}"
            ))
        })
    }

    fn set_fatal(&self, msg: String) -> Error {
        tracing::error!(error = %msg, "storage engine entering read-only mode");
        let mut g = self.fatal.lock();
        g.get_or_insert(msg.clone());
        Error::Fatal(msg)
    }

    /// Insert into the active memtable; returns whether a flush should be triggered.
    fn insert_mem(&self, key: StreamKey, seq: u64, batch: RecordBatch) -> bool {
        let mut st = self.state.write();
        let tenant = key.tenant.clone();
        let sm = st.mem.entry(key).or_default();
        let first = sm.active.is_empty();
        let added = sm.active.push(seq, batch);
        if first {
            // A new age deadline for the flush worker.
            self.flush_needed.notify_one();
        }
        let freeze = sm.active.bytes >= self.cfg.memtable_flush_bytes;
        if freeze {
            sm.freeze();
        }
        st.mem_bytes += added;
        st.admission.tenants.entry(tenant).or_default().bytes += added;
        freeze
    }

    fn admit_to_memtables(&self, tenant: &str, batch_bytes: usize) -> Result<()> {
        self.state
            .write()
            .check_admission(tenant, batch_bytes, &self.cfg, &self.flush_needed)
    }

    /// Validate, persist, and buffer one OTLP request. Returns once accepted
    /// rows satisfy the WAL durability policy.
    pub async fn ingest(&self, tenant: &str, req: OtlpRequest) -> Result<IngestOutcome> {
        self.ingest_handoff(tenant, req, || {}).await
    }

    /// [`Engine::ingest`] for a caller that accounts for the request while
    /// it is in flight (the server's transport budget).
    ///
    /// `handoff` runs once, when the request's memory has passed to budgets
    /// the engine owns: the converted batch is in a memtable and charged to
    /// the memtable ledger, the WAL payload is in the WAL queue, and the
    /// decoded request has been dropped. It runs under the ingest-order lock,
    /// after the memtable charge, so the two charges overlap for an instant
    /// but are never both absent; it must be cheap and must not block. If
    /// ingestion ends earlier (refusal, error, no accepted rows, or the
    /// future is dropped), `handoff` is dropped without running, and the
    /// caller's charge is released with it.
    pub async fn ingest_handoff(
        &self,
        tenant: &str,
        req: OtlpRequest,
        handoff: impl FnOnce() + Send,
    ) -> Result<IngestOutcome> {
        validate_tenant(tenant)?;
        self.check_writable()?;
        let signal = req.signal();
        let ingest_ns = now_ns();
        let conv = req.convert(ingest_ns)?;
        self.counters
            .ingest_requests
            .fetch_add(1, Ordering::Relaxed);
        self.counters
            .rejected_rows
            .fetch_add(conv.rejected, Ordering::Relaxed);
        let mut outcome = IngestOutcome {
            accepted: conv.accepted(),
            rejected: conv.rejected,
            first_error: conv.first_error,
            seq: None,
        };
        if conv.batch.num_rows() == 0 {
            return Ok(outcome);
        }
        // The WAL stores the original protobuf, including rejected rows.
        // Check its framed length before admission can register demand or freeze data.
        let payload_len = IngestPayload::encoded_len(tenant, req.encoded_len());
        if payload_len > self.cfg.max_record_bytes {
            return Err(Error::InvalidArgument(format!(
                "encoded request of {payload_len} bytes exceeds the {} byte limit; split the batch",
                self.cfg.max_record_bytes
            )));
        }
        let batch_bytes = segment::batch_bytes(&conv.batch);
        // Early check: skip encoding a request that cannot fit now. The
        // decision is made again below, under the ingest-order lock.
        #[cfg(feature = "failpoints")]
        fail::fail_point!("ingest-before-early-admission");
        {
            // Registration changes other tenants' headroom. It must not
            // slip between a final grant and its WAL submit + insertion.
            let _order = self.ingest_order.lock().await;
            self.admit_to_memtables(tenant, batch_bytes)?;
        }
        // Tests: hold concurrent requests here, after the early check.
        #[cfg(feature = "failpoints")]
        fail::fail_point!("ingest-after-early-admission");
        let payload = IngestPayload {
            signal,
            tenant: tenant.to_string(),
            ingest_ns,
            request: req.encode(),
        }
        .encode();
        debug_assert_eq!(payload.len(), payload_len);
        // Not needed after encoding; free it before the WAL wait.
        drop(req);
        let pending = {
            let _order = self.ingest_order.lock().await;
            self.check_writable()?;
            // Final admission. Memtable inserts happen only under this lock,
            // so buffered bytes cannot grow between this check and the insert
            // below (flushes only shrink them): concurrent requests cannot both
            // be admitted against the same room. A rejected request never
            // reaches the WAL. No engine state lock is held across the WAL
            // await.
            self.admit_to_memtables(tenant, batch_bytes)?;
            let pending = match self.wal.submit(signal.as_u8(), payload).await {
                Ok(p) => p,
                Err(e @ vraxelith_wal::WalError::RecordTooLarge { .. }) => {
                    return Err(Error::InvalidArgument(e.to_string()));
                }
                Err(e) => return Err(self.set_fatal(format!("WAL submit failed: {e}"))),
            };
            if self.insert_mem(StreamKey::new(tenant, signal), pending.seq(), conv.batch) {
                self.flush_needed.notify_one();
            }
            handoff();
            pending
        };
        let seq = pending
            .wait()
            .await
            .map_err(|e| self.set_fatal(format!("WAL commit failed: {e}")))?;
        self.counters
            .ingested_rows
            .fetch_add(outcome.accepted, Ordering::Relaxed);
        self.counters
            .ingest_bytes
            .fetch_add(payload_len as u64, Ordering::Relaxed);
        outcome.seq = Some(seq);
        Ok(outcome)
    }

    /// Streams known to the engine for a tenant.
    pub fn streams(&self, tenant: &str) -> Vec<StreamKey> {
        let st = self.state.read();
        let mut v: Vec<StreamKey> = st
            .mem
            .keys()
            .chain(st.segments.keys())
            .filter(|k| k.tenant == tenant)
            .cloned()
            .collect();
        v.sort();
        v.dedup();
        v
    }

    /// Consistent snapshot of a stream: committed memtable rows plus segments.
    /// A watch on this engine's data-directory lock (see [`DirLockWatch`]).
    pub fn dir_lock_watch(&self) -> DirLockWatch {
        DirLockWatch(self.lease.0.released.clone())
    }

    pub fn snapshot(&self, key: &StreamKey) -> StreamSnapshot {
        let committed = self.wal.committed_seq();
        let st = self.state.read();
        let mut mem = Vec::new();
        if let Some(sm) = st.mem.get(key) {
            for m in sm
                .frozen
                .iter()
                .map(|a| a.as_ref())
                .chain(std::iter::once(&sm.active))
            {
                mem.extend(
                    m.entries
                        .iter()
                        .filter(|entry| entry.seq <= committed)
                        .map(retention::Entry::snapshot),
                );
            }
        }
        let segments = st.segments.get(key).cloned().unwrap_or_default();
        drop(st);
        StreamSnapshot {
            key: key.clone(),
            mem: mem
                .into_iter()
                .map(retention::SnapshotBatch::into_batch)
                .collect(),
            segments,
        }
    }

    /// Run manifest-locked work `op` on its own task and wait for it.
    ///
    /// Flush, compaction, retention and backup hold the manifest lock across
    /// awaits on blocking workers that write segment files or the manifest,
    /// and update in-memory state after them. If the caller's future were
    /// dropped at such an await, the guard would be released while the worker
    /// still runs: a later flush could take the same segment id and the worker
    /// would overwrite its published file, or two manifest stores could
    /// interleave. On its own task the work cannot be cancelled by the caller
    /// (dropping the caller only detaches it), so the lock is released only
    /// once the work, including its in-memory updates, is complete.
    async fn run_owned<T, F, Fut>(&self, op: F) -> Result<T>
    where
        F: FnOnce(Arc<Engine>) -> Fut,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
        T: Send + 'static,
    {
        let this = self
            .this
            .upgrade()
            .ok_or_else(|| Error::Fatal("storage engine dropped".into()))?;
        // Admission and the start of shutdown take the same lock: work is
        // either counted before shutdown closes the gate (and awaited by it)
        // or refused here, before it starts.
        {
            let mut g = self.owned.lock();
            if g.closed {
                return Err(Error::ShuttingDown);
            }
            self.check_not_fatal()?;
            g.active += 1;
        }
        let admitted = Admitted(this.clone());
        let work = OwnedRun::new(this.clone(), op(this));
        tokio::spawn(async move {
            let _admitted = admitted;
            work.await
        })
        .await
        .map_err(|e| self.set_fatal(format!("storage maintenance task failed: {e}")))?
    }

    /// Wait until no maintenance worker is running.
    async fn workers_idle(&self) {
        loop {
            let notified = self.workers_idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.owned.lock().workers == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Wait until no admitted owned operation is running.
    async fn owned_idle(&self) {
        loop {
            let notified = self.owned_idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.owned.lock().active == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Freeze memtables that are due (or all, if `force`), then flush every
    /// frozen memtable. Returns the number of segments written.
    pub async fn flush(&self, force: bool) -> Result<usize> {
        self.run_owned(move |e| async move {
            let _slot = e.flush_slot.lock().await;
            e.flush_pass(force).await
        })
        .await
    }

    /// One flush pass; the caller holds `flush_slot`. Each frozen memtable,
    /// oldest first per stream, is prepared outside the publication lock and
    /// published under it; a merge may prepare or publish in between. WAL
    /// records are reclaimed after the pass, outside the lock.
    async fn flush_pass(&self, force: bool) -> Result<usize> {
        let written = self.flush_memtables(force).await?;
        self.truncate_wal().await?;
        Ok(written)
    }

    /// A flush during recovery, between two parts of the WAL scan: every
    /// memtable is flushed and published like any flush, but no WAL segment
    /// is reclaimed. Replay still has to read the segments after the records
    /// in memory, and the reclamation checkpoint (`truncate_wal`: the oldest
    /// record still in a memtable, or the end of the log when there is none)
    /// does not count records replay has not read yet; with every memtable
    /// flushed it would reclaim them. The first flush after recovery
    /// reclaims as usual. Runs as owned work, like `flush`.
    async fn recovery_flush(&self) -> Result<()> {
        self.run_owned(|e| async move {
            let _slot = e.flush_slot.lock().await;
            e.flush_memtables(true).await.map(|_| ())
        })
        .await
    }

    /// The memtable part of a flush pass (no WAL reclamation).
    async fn flush_memtables(&self, force: bool) -> Result<usize> {
        if let Some(m) = self.fatal.lock().clone() {
            return Err(Error::Fatal(m));
        }
        let work: Vec<(StreamKey, Arc<Memtable>)> = {
            let mut st = self.state.write();
            let mut work = Vec::new();
            for (k, sm) in st.mem.iter_mut() {
                if force || self.active_due(&sm.active) {
                    sm.freeze();
                }
                work.extend(sm.frozen.iter().map(|m| (k.clone(), m.clone())));
            }
            work
        };
        let mut written = 0;
        for (key, mt) in work {
            let n = self.flush_memtable(&key, mt).await?;
            if n > 0 {
                self.compaction_wake.notify_one();
            }
            written += n;
        }
        Ok(written)
    }

    /// Flush one frozen memtable: prepare its segment files (no lock), then
    /// take the publication lock, recheck the fatal state, and publish on
    /// the latest manifest. After a fatal error the prepared files are left
    /// for the next open to remove.
    async fn flush_memtable(&self, key: &StreamKey, mt: Arc<Memtable>) -> Result<usize> {
        match self.prepare_flush(key, mt).await? {
            Some(p) => {
                let mut manifest = self.lock_publish().await;
                self.check_not_fatal()?;
                self.publish_flush(&mut manifest, p).await
            }
            None => Ok(0),
        }
    }

    /// Preparation of a flush: once the memtable's WAL records are durable,
    /// reserve maintenance memory for it, split it by partition, reserve one
    /// id per partition, then write and sync the segment files (and trace
    /// filters). Changes neither the manifest nor in-memory state: the rows
    /// stay visible in the memtable, and the files are orphans until
    /// published. `None` for an empty memtable.
    ///
    /// The memory reservation is taken before the memtable is concatenated
    /// and split, travels with the work into each blocking worker, and is
    /// released when the files are written or the preparation fails, so
    /// before publication. A worker that outlives this future keeps it
    /// until it finishes. An oversized flush still runs (its rows exist only
    /// in memory and the WAL): see `MaintenanceMemory::reserve_flush`.
    async fn prepare_flush(
        &self,
        key: &StreamKey,
        mt: Arc<Memtable>,
    ) -> Result<Option<PreparedFlush>> {
        let (Some(min_seq), Some(max_seq)) = (mt.min_seq(), mt.max_seq()) else {
            return Ok(None);
        };
        // Never persist rows whose WAL record is not durable.
        self.wal
            .wait_committed(max_seq)
            .await
            .map_err(|e| self.set_fatal(format!("WAL failed before flush: {e}")))?;
        let signal = key.signal();
        let partition_ns = self.cfg.partition_duration.as_nanos() as i64;
        let dir = self.cfg.data_dir.clone();
        let opts = self.cfg.segment.clone();
        let rel_dir = format!("{SEGMENTS_DIR}/{}/{}", key.tenant, signal.table_name());
        // Within the flush reserve this does not wait (one flush at a time);
        // beyond it, it may wait for a preparing merge to abandon. Never
        // under the publication lock (R2).
        self.assert_not_publishing();
        let res = self
            .memory
            .reserve_flush(crate::memory::flush_estimate(mt.bytes as u64))
            .await;
        let mt2 = mt.clone();
        let (parts, res) = tokio::task::spawn_blocking(
            move || -> Result<(BTreeMap<i64, RecordBatch>, crate::memory::Reservation)> {
                let mut res = res;
                crate::failpoint!("flush-before-split");
                let batches: Vec<RecordBatch> = mt2
                    .entries
                    .iter()
                    .map(|entry| entry.batch.clone())
                    .collect();
                let all = segment::concat(signal, &batches)?;
                let parts = segment::split_by_partition(signal, &all, partition_ns)?;
                // One partition shares the concatenated buffers.
                let copies: usize = if parts.len() > 1 {
                    parts.values().map(segment::batch_bytes).sum()
                } else {
                    0
                };
                res.flush_checkpoint((segment::batch_bytes(&all) + copies) as u64);
                Ok((parts, res))
            },
        )
        .await
        .map_err(|e| Error::Fatal(format!("flush task panicked: {e}")))??;
        let ids = self.reserve_segment_ids(parts.len() as u64)?;
        let lease = self.lease.clone();
        let mut metas = tokio::task::spawn_blocking(move || -> Result<Vec<SegmentMeta>> {
            let _lease = lease;
            let mut res = res;
            let sizes: Vec<u64> = parts
                .values()
                .map(|b| segment::batch_bytes(b) as u64)
                .collect();
            let write = |res: &mut crate::memory::Reservation| -> Result<Vec<SegmentMeta>> {
                create_dir_durable(&dir.join(&rel_dir))?;
                let mut out = Vec::new();
                for (i, (id, (partition_start, part))) in ids.clone().zip(parts).enumerate() {
                    // Partitions not yet written, plus this one's sorted copy.
                    let pending: u64 = sizes[i..].iter().sum();
                    out.push(write_segment(
                        &dir,
                        &rel_dir,
                        id,
                        signal,
                        partition_start,
                        &part,
                        &opts,
                        0,
                        min_seq,
                        max_seq,
                        &mut |phase| {
                            if let MergePhase::Sorted(b) = phase {
                                res.flush_checkpoint(pending + segment::batch_bytes(b) as u64);
                            }
                        },
                    )?);
                }
                Ok(out)
            };
            let out = write(&mut res);
            // Preparation has ended: its copies are freed.
            drop(res);
            let out = out.inspect_err(|_| remove_unpublished(&dir, &rel_dir, ids))?;
            // Files written and synced, memory released; nothing published.
            crate::failpoint!("flush-prepared");
            Ok(out)
        })
        .await
        .map_err(|e| Error::Fatal(format!("flush task panicked: {e}")))??;
        for m in &mut metas {
            m.stream = key.clone();
        }
        Ok(Some(PreparedFlush {
            key: key.clone(),
            mt,
            metas,
            max_seq,
        }))
    }

    /// Publication of a prepared flush: add its segments to the manifest and
    /// advance the stream's flush checkpoint, persist that, and only then
    /// make the segments visible and drop the memtable, in one state update.
    /// The memtable is the oldest frozen one of its stream (frozen memtables
    /// flush in order). A failed store is fatal and leaves the prepared
    /// files in place: the manifest on disk may reference them.
    async fn publish_flush(&self, manifest: &mut Manifest, p: PreparedFlush) -> Result<usize> {
        let PreparedFlush {
            key,
            mt,
            metas,
            max_seq,
        } = p;
        let mut next = manifest.clone();
        // Never backward: a higher id may already be published. Reserved ids
        // are below `u64::MAX`, so `id + 1` does not saturate.
        let end = metas.iter().map(|m| m.id.saturating_add(1)).max();
        next.next_segment_id = next.next_segment_id.max(end.unwrap_or(0));
        next.version += 1;
        next.max_seq = next.max_seq.max(max_seq);
        let entry = next.stream_mut(&key);
        entry.state.flushed_seq = entry.state.flushed_seq.max(max_seq);
        entry.segments.extend(metas.iter().cloned());
        self.publish(manifest, next).await?;

        let rows: u64 = metas.iter().map(|m| m.rows).sum();
        let bytes: u64 = metas.iter().map(|m| m.file_bytes).sum();
        {
            let mut st = self.state.write();
            let handles: Vec<_> = metas
                .into_iter()
                .map(|m| SegmentHandle::new(&self.cfg.data_dir, m))
                .collect();
            st.segments.entry(key.clone()).or_default().extend(handles);
            if let Some(sm) = st.mem.get_mut(&key) {
                let front = sm.frozen.pop_front();
                debug_assert!(
                    front.as_ref().is_some_and(|f| Arc::ptr_eq(f, &mt)),
                    "frozen memtables flush in order"
                );
            }
            st.mem_bytes -= mt.bytes;
            st.admission.tenants.get_mut(&key.tenant).unwrap().bytes -= mt.bytes;
            for entry in &mt.entries {
                entry.publish(&st.retained, &key.tenant);
            }
        }
        self.counters.flushes.fetch_add(1, Ordering::Relaxed);
        self.counters
            .flushed_rows
            .fetch_add(rows, Ordering::Relaxed);
        self.counters
            .flushed_bytes
            .fetch_add(bytes, Ordering::Relaxed);
        tracing::debug!(stream = %key, rows, bytes, max_seq, "flushed memtable");
        Ok(1)
    }

    /// Persist `next` and make it current. A failure is fatal: after a failed
    /// rename or directory sync the durable manifest state is unknown.
    async fn publish(&self, current: &mut Manifest, next: Manifest) -> Result<()> {
        let dir = self.cfg.data_dir.clone();
        let to_store = next.clone();
        let lease = self.lease.clone();
        tokio::task::spawn_blocking(move || {
            let _lease = lease;
            to_store.store(&dir)
        })
        .await
        .map_err(|e| Error::Fatal(format!("manifest task panicked: {e}")))?
        .map_err(|e| self.set_fatal(format!("manifest publication failed: {e}")))?;
        self.manifest_version.store(next.version, Ordering::SeqCst);
        *current = next;
        Ok(())
    }

    /// Reclaim WAL segments whose records are all contained in segments.
    /// The checkpoint is computed under `ingest_order`, which is released
    /// before waiting for the WAL writer (it records the new start of the
    /// log durably before unlinking). A failure leaves durability uncertain
    /// and is fatal.
    async fn truncate_wal(&self) -> Result<()> {
        let through = {
            let _order = self.ingest_order.lock().await;
            let st = self.state.read();
            let floor = st
                .mem
                .values()
                .flat_map(|sm| {
                    sm.frozen
                        .iter()
                        .filter_map(|m| m.min_seq())
                        .chain(sm.active.min_seq())
                })
                .min();
            match floor {
                Some(f) => f - 1,
                None => self.wal.next_seq() - 1,
            }
        };
        self.wal
            .reclaim_through(through)
            .await
            .map_err(|e| self.set_fatal(format!("WAL reclamation failed: {e}")))?;
        Ok(())
    }

    /// Run one round of size-tiered compaction. Returns the number of merges.
    pub async fn compact(&self) -> Result<usize> {
        self.run_owned(|e| async move { Ok(e.slotted_round().await?.merges) })
            .await
    }

    /// One round under `compaction_slot`. Once it ends (or is dropped), the
    /// round no longer arms the fallback trim.
    async fn slotted_round(&self) -> Result<CompactionRound> {
        struct Disarm<'a>(&'a Engine);
        impl Drop for Disarm<'_> {
            fn drop(&mut self) {
                self.0.trim.lock().merging_since = None;
            }
        }
        let _slot = self.compaction_slot.lock().await;
        let _disarm = Disarm(self);
        self.compact_round().await
    }

    /// Merge eligible groups until none is left; the caller holds
    /// `compaction_slot`. Each merge prepares outside the publication lock
    /// and publishes under it (`merge`), so a flush can prepare and publish
    /// meanwhile; flushes never wait for the round. A group whose merge is
    /// deferred (memory not free now) is skipped for the rest of the round;
    /// one whose smallest form cannot fit the share is marked unfit and
    /// skipped until it changes. Other groups keep merging either way. Once
    /// shutdown has begun, no further merge starts (the one in progress
    /// completes).
    async fn compact_round(&self) -> Result<CompactionRound> {
        let mut round = CompactionRound::default();
        self.counters
            .compaction_rounds
            .fetch_add(1, Ordering::Relaxed);
        if !self.cfg.compaction.enabled {
            return Ok(round);
        }
        self.check_not_fatal()?;
        self.forget_changed_unfit_groups();
        let mut skip: HashSet<GroupKey> = HashSet::new();
        loop {
            let Some((group, key, inputs)) = self.pick_compaction(&skip) else {
                break;
            };
            if self.closing.load(Ordering::SeqCst) {
                break;
            }
            match self.merge(&key, inputs).await? {
                MergeOutcome::Merged => round.merges += 1,
                // An input was removed meanwhile (retention): the group has
                // changed, so pick again.
                MergeOutcome::Stale => {}
                MergeOutcome::Deferred => {
                    skip.insert(group);
                }
                MergeOutcome::Unfit { needed, share } => {
                    tracing::warn!(
                        stream = %key,
                        segments = group.3.len(),
                        needed_bytes = needed,
                        merge_share_bytes = share,
                        "compaction group cannot fit the maintenance memory budget; \
                         its segments stay unmerged (and queryable) until the group changes"
                    );
                    self.unfit_merges.lock().insert(group.clone());
                    skip.insert(group);
                }
            }
        }
        Ok(round)
    }

    /// Every compaction group now: (stream, partition, level) and its
    /// segments, sorted by id.
    fn compaction_groups(&self) -> Vec<(GroupKey, StreamKey, Vec<Arc<SegmentHandle>>)> {
        #[cfg(feature = "failpoints")]
        fail::fail_point!("compaction-groups");
        let st = self.state.read();
        let mut keys: Vec<&StreamKey> = st.segments.keys().collect();
        keys.sort();
        let mut out = Vec::new();
        for key in keys {
            let mut groups: BTreeMap<(i64, u32), Vec<Arc<SegmentHandle>>> = BTreeMap::new();
            for s in &st.segments[key] {
                groups
                    .entry((s.meta.partition_start, s.meta.level))
                    .or_default()
                    .push(s.clone());
            }
            for ((partition, level), mut g) in groups {
                g.sort_by_key(|s| s.meta.id);
                let ids = g.iter().map(|s| s.meta.id).collect();
                out.push(((key.clone(), partition, level, ids), key.clone(), g));
            }
        }
        out
    }

    /// Unfit groups that no longer exist as they were (a segment joined or
    /// left) are evaluated again. `unfit_merges` is not held while the
    /// groups are read (that takes a state read guard, and `stats()` takes
    /// the two in the other order). Only a round, under `compaction_slot`,
    /// adds unfit groups, so none is added between the two steps.
    fn forget_changed_unfit_groups(&self) {
        if self.unfit_merges.lock().is_empty() {
            return;
        }
        let now: HashSet<GroupKey> = self.compaction_groups().into_iter().map(|g| g.0).collect();
        self.unfit_merges.lock().retain(|g| now.contains(g));
    }

    /// The first eligible group not in `skip` and not unfit, and the inputs
    /// to merge from it (a prefix by id within `max_input_bytes`).
    fn pick_compaction(
        &self,
        skip: &HashSet<GroupKey>,
    ) -> Option<(GroupKey, StreamKey, Vec<Arc<SegmentHandle>>)> {
        let opts = &self.cfg.compaction;
        let unfit = self.unfit_merges.lock().clone();
        for (group, key, g) in self.compaction_groups() {
            if g.len() < opts.min_segments || skip.contains(&group) || unfit.contains(&group) {
                continue;
            }
            let mut chosen = Vec::new();
            let mut bytes = 0;
            for s in g {
                if !chosen.is_empty() && bytes + s.meta.file_bytes > opts.max_input_bytes {
                    break;
                }
                bytes += s.meta.file_bytes;
                chosen.push(s);
            }
            if chosen.len() >= 2 {
                return Some((group, key, chosen));
            }
        }
        None
    }

    /// One merge: reserve memory for it and prepare the output file, outside
    /// the publication lock; then take the lock and publish on the latest
    /// manifest (`publish_prepared_merge`).
    ///
    /// Memory (docs/design/concurrent-flush-compaction.md, section 7): the
    /// merge is admitted by estimate (exact compressed input bytes plus the
    /// decoded estimate from each input's row count), shrinking first its
    /// batch rows (down to `MIN_MERGE_BATCH_ROWS`), then its inputs (down to
    /// two, a prefix by id), until the estimate fits the merge share. It
    /// never waits for memory: if the bytes are not free now, it is
    /// deferred. If preparation abandons (its footer estimate or a
    /// checkpoint could not be reserved), the next attempt is smaller.
    ///
    /// Only this group's own evidence makes it unfit: its exact compressed
    /// bytes, or the bytes per row its own footers or checkpoints showed.
    /// Before an attempt has read the group, the estimate uses the signal's
    /// bytes per row from the most recent completed merge, a hint: if the
    /// hint alone says even the smallest form cannot fit, the merge is tried
    /// at full size with the whole share, and its own footers decide.
    async fn merge(
        &self,
        key: &StreamKey,
        picked: Vec<Arc<SegmentHandle>>,
    ) -> Result<MergeOutcome> {
        use crate::memory::{Abandon, MIN_MERGE_BATCH_ROWS, merge_decoded_estimate};
        self.note_round_merging();
        let share = self.memory.merge_share_bytes();
        let mut inputs = picked.clone();
        let mut batch_rows = crate::stream_merge::BATCH_ROWS;
        // This group's own bytes per row, once an attempt has read it.
        let mut own: Option<u64> = None;
        let shrink = |inputs: &mut Vec<Arc<SegmentHandle>>, batch_rows: &mut usize| {
            if *batch_rows > MIN_MERGE_BATCH_ROWS {
                *batch_rows = (*batch_rows / 2).max(MIN_MERGE_BATCH_ROWS);
                true
            } else if inputs.len() > 2 {
                inputs.pop();
                true
            } else {
                false
            }
        };
        let compressed =
            |inputs: &[Arc<SegmentHandle>]| inputs.iter().map(|s| s.meta.file_bytes).sum::<u64>();
        loop {
            let bpr = own.unwrap_or_else(|| self.memory.bytes_per_row(key.signal()));
            let estimate = |inputs: &[Arc<SegmentHandle>], batch_rows| {
                let rows: Vec<u64> = inputs.iter().map(|s| s.meta.rows).collect();
                compressed(inputs) + merge_decoded_estimate(&rows, batch_rows, bpr)
            };
            let mut needed = estimate(&inputs, batch_rows);
            while needed > share && shrink(&mut inputs, &mut batch_rows) {
                needed = estimate(&inputs, batch_rows);
            }
            let reserve = if needed <= share {
                needed
            } else if own.is_some() || compressed(&inputs) > share {
                return Ok(MergeOutcome::Unfit { needed, share });
            } else {
                // Only the signal-wide hint says it cannot fit: read this
                // group's own sizes, from its full form.
                inputs = picked.clone();
                batch_rows = crate::stream_merge::BATCH_ROWS;
                share
            };
            self.assert_not_publishing();
            let Some(res) = self.memory.try_reserve_merge(reserve) else {
                self.memory.note_merge_deferred();
                return Ok(MergeOutcome::Deferred);
            };
            match self
                .prepare_merge(key, inputs.clone(), batch_rows, own.unwrap_or(0), res)
                .await?
            {
                Ok(p) => return self.publish_prepared_merge(p).await,
                Err((Abandon::FlushPriority, _)) => return Ok(MergeOutcome::Deferred),
                Err((Abandon::Memory { needed }, measured)) => {
                    own = Some(own.unwrap_or(0).max(measured).max(1));
                    // Always smaller than the attempt that abandoned.
                    if !shrink(&mut inputs, &mut batch_rows) {
                        return Ok(if needed > share {
                            MergeOutcome::Unfit { needed, share }
                        } else {
                            self.memory.note_merge_deferred();
                            MergeOutcome::Deferred
                        });
                    }
                }
            }
        }
    }

    /// Preparation of a merge: reserve an id, then read, check and merge the
    /// inputs into one segment file (and trace filter), written and synced,
    /// with `batch_rows` rows per batch and row group, counting its memory
    /// against `res` (which covers the compressed inputs and the decoded
    /// estimate). `bytes_per_row_floor` is this group's own bytes per row
    /// from an earlier attempt (0: none). Every input is read with exactly
    /// its manifest length. Changes neither the manifest nor in-memory
    /// state: the inputs stay visible, and the output is an orphan until
    /// published.
    ///
    /// `res` moves into the blocking worker and is released when the worker
    /// ends (written, failed or abandoned), so before publication, and not
    /// before the worker has dropped what it covers. `Ok(Err((why, bpr)))`:
    /// the merge abandoned for memory, having seen `bpr` bytes per row of its
    /// own (footers or checkpoints); its partial output is removed. Only a
    /// completed merge updates the signal's bytes-per-row hint.
    async fn prepare_merge(
        &self,
        key: &StreamKey,
        inputs: Vec<Arc<SegmentHandle>>,
        batch_rows: usize,
        bytes_per_row_floor: u64,
        res: crate::memory::Reservation,
    ) -> Result<std::result::Result<PreparedMerge, (crate::memory::Abandon, u64)>> {
        let id = self.reserve_segment_ids(1)?.start;
        let signal = key.signal();
        let dir = self.cfg.data_dir.clone();
        let mut opts = self.cfg.segment.clone();
        opts.max_row_group_rows = opts.max_row_group_rows.min(batch_rows);
        let input_bytes: u64 = inputs.iter().map(|s| s.meta.file_bytes).sum();
        let decoded_estimate = res.bytes().saturating_sub(input_bytes);
        let rel_dir = format!("{SEGMENTS_DIR}/{}/{}", key.tenant, signal.table_name());
        let partition_start = inputs[0].meta.partition_start;
        let level = inputs.iter().map(|s| s.meta.level).max().unwrap_or(0) + 1;
        let min_seq = inputs.iter().map(|s| s.meta.min_seq).min().unwrap_or(0);
        let max_seq = inputs.iter().map(|s| s.meta.max_seq).max().unwrap_or(0);
        let paths: Vec<(PathBuf, u32)> = inputs
            .iter()
            .map(|s| (s.path.clone(), s.meta.file_crc32c))
            .collect();
        let lens: Vec<u64> = inputs.iter().map(|s| s.meta.file_bytes).collect();
        let lease = self.lease.clone();
        let memory = self.memory.clone();
        let (r, abandoned) = tokio::task::spawn_blocking(move || {
            let _lease = lease;
            let mut mm = crate::memory::MergeMemory::new(
                res,
                input_bytes,
                decoded_estimate,
                bytes_per_row_floor,
            );
            let mut st = crate::stream_merge::StreamStats::default();
            let r = crate::stream_merge::merge_streaming_with(
                &dir,
                &rel_dir,
                id,
                signal,
                partition_start,
                &paths,
                &opts,
                level,
                min_seq,
                max_seq,
                batch_rows,
                &mut st,
                Some(&mut mm),
                Some(&lens),
            );
            if r.is_ok() {
                memory.set_bytes_per_row(signal, mm.measured_bytes_per_row);
            }
            let own = mm.footer_bytes_per_row.max(mm.measured_bytes_per_row);
            let abandoned = mm.abandoned.map(|a| (a, own));
            // Preparation has ended: the merge's buffers are freed.
            drop(mm);
            let r = r.inspect_err(|_| remove_unpublished(&dir, &rel_dir, id..id + 1));
            if r.is_ok() {
                // File written and synced, memory released; nothing
                // published yet.
                crate::failpoint!("compaction-prepared");
            }
            Ok::<_, Error>((r, abandoned))
        })
        .await
        .map_err(|e| Error::Fatal(format!("compaction task panicked: {e}")))??;
        let mut meta = match (r, abandoned) {
            (Ok(meta), _) => meta,
            (Err(_), Some(a)) => return Ok(Err(a)),
            (Err(e), None) => return Err(e),
        };
        meta.stream = key.clone();
        meta.created_ms = now_ms();
        Ok(Ok(PreparedMerge {
            key: key.clone(),
            inputs,
            meta,
        }))
    }

    /// Take the publication lock and apply a prepared merge (holding no
    /// memory reservation) to the latest manifest: after a fatal error,
    /// return it and change nothing (the output is left for the next open
    /// to remove); if any input is no longer in the latest manifest
    /// (retention removed it), delete the never-referenced output while
    /// holding the lock and publish nothing; otherwise publish.
    async fn publish_prepared_merge(&self, p: PreparedMerge) -> Result<MergeOutcome> {
        let mut manifest = self.lock_publish().await;
        self.check_not_fatal()?;
        let live: HashSet<u64> = manifest
            .streams
            .values()
            .filter(|e| e.key.as_ref() == Some(&p.key))
            .flat_map(|e| e.segments.iter().map(|s| s.id))
            .collect();
        if !p.inputs.iter().all(|s| live.contains(&s.meta.id)) {
            let rel_dir = format!(
                "{SEGMENTS_DIR}/{}/{}",
                p.key.tenant,
                p.key.signal().table_name()
            );
            let (dir, id) = (self.cfg.data_dir.clone(), p.meta.id);
            let lease = self.lease.clone();
            tokio::task::spawn_blocking(move || {
                let _lease = lease;
                remove_unpublished(&dir, &rel_dir, id..id + 1)
            })
            .await
            .map_err(|e| Error::Fatal(format!("compaction task panicked: {e}")))?;
            self.counters
                .merge_stale_discards
                .fetch_add(1, Ordering::Relaxed);
            tracing::info!(stream = %p.key, segment = id, "discarded a merge whose input was removed meanwhile");
            return Ok(MergeOutcome::Stale);
        }
        self.publish_merge(&mut manifest, p).await?;
        Ok(MergeOutcome::Merged)
    }

    /// Publication of a prepared merge: replace its inputs with the output
    /// in the manifest, persist that, and only then swap them in visible
    /// state (inputs out, output in, in one update) and mark the inputs
    /// obsolete. Until the store succeeds the inputs stay visible and live.
    /// A failed store is fatal and leaves the output and the inputs in
    /// place: the manifest on disk may reference either.
    async fn publish_merge(&self, manifest: &mut Manifest, p: PreparedMerge) -> Result<()> {
        let PreparedMerge { key, inputs, meta } = p;
        let ids: HashSet<u64> = inputs.iter().map(|s| s.meta.id).collect();
        let bytes_in: u64 = inputs.iter().map(|s| s.meta.file_bytes).sum();
        let level = meta.level;
        let mut next = manifest.clone();
        // Never backward (see `publish_flush`).
        next.next_segment_id = next.next_segment_id.max(meta.id.saturating_add(1));
        next.version += 1;
        let entry = next.stream_mut(&key);
        entry.segments.retain(|s| !ids.contains(&s.id));
        entry.segments.push(meta.clone());
        self.publish(manifest, next).await?;

        let bytes_out = meta.file_bytes;
        {
            let mut st = self.state.write();
            let segs = st.segments.entry(key.clone()).or_default();
            segs.retain(|s| !ids.contains(&s.meta.id));
            segs.push(SegmentHandle::new(&self.cfg.data_dir, meta));
        }
        for s in &inputs {
            s.mark_obsolete(&self.lease);
        }
        self.counters.compactions.fetch_add(1, Ordering::Relaxed);
        self.counters
            .compaction_bytes_in
            .fetch_add(bytes_in, Ordering::Relaxed);
        self.counters
            .compaction_bytes_out
            .fetch_add(bytes_out, Ordering::Relaxed);
        tracing::debug!(stream = %key, inputs = inputs.len(), bytes_in, bytes_out, level, "compacted segments");
        Ok(())
    }

    /// Drop segments entirely older than their signal's retention, as of `now_ns`.
    pub async fn apply_retention(&self, now_ns: i64) -> Result<usize> {
        self.run_owned(move |e| async move { e.apply_retention_owned(now_ns).await })
            .await
    }

    async fn apply_retention_owned(&self, now_ns: i64) -> Result<usize> {
        let mut manifest = self.lock_publish().await;
        self.check_not_fatal()?;
        let expired: Vec<(StreamKey, Arc<SegmentHandle>)> = {
            let st = self.state.read();
            st.segments
                .iter()
                .flat_map(|(k, segs)| {
                    let cutoff = self
                        .cfg
                        .retention
                        .get(&k.signal())
                        .map(|d| now_ns - d.as_nanos() as i64);
                    segs.iter()
                        .filter(move |s| cutoff.is_some_and(|c| s.meta.max_time < c))
                        .map(move |s| (k.clone(), s.clone()))
                })
                .collect()
        };
        if expired.is_empty() {
            return Ok(0);
        }
        let ids: HashSet<u64> = expired.iter().map(|(_, s)| s.meta.id).collect();
        let mut next = manifest.clone();
        next.version += 1;
        for e in next.streams.values_mut() {
            e.segments.retain(|s| !ids.contains(&s.id));
        }
        self.publish(&mut manifest, next).await?;
        {
            let mut st = self.state.write();
            for segs in st.segments.values_mut() {
                segs.retain(|s| !ids.contains(&s.meta.id));
            }
        }
        let bytes: u64 = expired.iter().map(|(_, s)| s.meta.file_bytes).sum();
        for (_, s) in &expired {
            s.mark_obsolete(&self.lease);
        }
        self.counters
            .retention_segments_deleted
            .fetch_add(expired.len() as u64, Ordering::Relaxed);
        self.counters
            .retention_bytes_deleted
            .fetch_add(bytes, Ordering::Relaxed);
        tracing::info!(
            segments = expired.len(),
            bytes,
            "retention removed segments"
        );
        Ok(expired.len())
    }

    /// Verify checksums and readability of every live segment.
    pub async fn verify(&self) -> Result<IntegrityReport> {
        let segs: Vec<Arc<SegmentHandle>> = self
            .state
            .read()
            .segments
            .values()
            .flatten()
            .cloned()
            .collect();
        tokio::task::spawn_blocking(move || {
            let mut r = IntegrityReport::default();
            for s in segs {
                r.segments_checked += 1;
                // Open once, check this file fresh (not the per-handle query
                // cache: verify must see damage done after a query), then
                // decode the same file, so a replaced path cannot be decoded
                // in its place.
                let checked = fs::File::open(&s.path)
                    .map_err(|e| Error::io(&s.path, e))
                    .and_then(|f| {
                        segment::verify_open_file(
                            &f,
                            &s.path,
                            s.meta.file_bytes,
                            s.meta.file_crc32c,
                        )
                        .map(|()| f)
                    });
                let file = match checked {
                    Ok(f) => {
                        r.bytes_checked += s.meta.file_bytes;
                        f
                    }
                    Err(e) => {
                        r.errors.push(e.to_string());
                        continue;
                    }
                };
                #[cfg(feature = "failpoints")]
                fail::fail_point!("verify-after-check");
                match segment::read_parquet_from(file, &s.path) {
                    Ok(b) => {
                        let rows: u64 = b.iter().map(|b| b.num_rows() as u64).sum();
                        r.rows_checked += rows;
                        if rows != s.meta.rows {
                            r.errors.push(format!(
                                "{}: {rows} rows, manifest says {}",
                                s.path.display(),
                                s.meta.rows
                            ));
                        }
                    }
                    Err(e) => r.errors.push(format!("{}: {e}", s.path.display())),
                }
                if let (Some(p), Some(crc)) = (&s.filter_path, s.meta.trace_filter_crc32c)
                    && let Err(e) = TraceFilter::load(p, Some(crc))
                {
                    r.errors.push(e.to_string());
                }
            }
            r
        })
        .await
        .map_err(|e| Error::Fatal(format!("verify task panicked: {e}")))
    }

    /// Write a consistent, self-contained copy of the database to `dest`
    /// (which must not exist). All buffered data is flushed first, so the copy
    /// contains every write acknowledged before this call. The copy is a valid
    /// data directory without a WAL. Returns the manifest written to `dest`
    /// (`wal_required = false`; the first open of the copy sets it).
    ///
    /// `dest` is claimed by creating it, which is atomic and exclusive across
    /// engines and processes: of two backups to the same destination exactly
    /// one proceeds, and the other fails with `Error::InvalidArgument`
    /// without touching it. Files are hard-linked, or copied into newly
    /// created files where links are unavailable; nothing in `dest` is ever
    /// overwritten. Every new file and directory entry is synced before the
    /// manifest is written, so a published backup manifest refers only to
    /// durable entries. If the backup fails before its manifest is written,
    /// it removes what it created (and only that).
    pub async fn backup(&self, dest: &Path) -> Result<Manifest> {
        let dest = dest.to_path_buf();
        self.run_owned(move |e| async move { e.backup_owned(&dest).await })
            .await
    }

    async fn backup_owned(&self, dest: &Path) -> Result<Manifest> {
        claim_backup_dir(dest)?;
        let r = self.backup_claimed(dest).await;
        if r.is_err() {
            // Empty unless the copy left something it could not remove; a
            // non-empty directory is left as it is.
            let _ = fs::remove_dir(dest);
        }
        r
    }

    /// `backup` into `dest`, which this call has just created (empty).
    async fn backup_claimed(&self, dest: &Path) -> Result<Manifest> {
        // The forced flush prepares outside the publication lock and
        // publishes under it; `flush_slot` keeps other flushes out until
        // the copy is done. The copy holds the lock, so it sees one
        // published state (manifest and pinned handles agree); a merge
        // prepared meanwhile publishes after it.
        let _slot = self.flush_slot.lock().await;
        self.flush_pass(true).await?;
        let manifest = self.lock_publish().await;
        self.check_not_fatal()?;
        // Pin segments so concurrent deletion cannot race the copy.
        let pinned: Vec<Arc<SegmentHandle>> = self
            .state
            .read()
            .segments
            .values()
            .flatten()
            .cloned()
            .collect();
        // The copy has no WAL: its manifest must not require one. The source
        // manifest is unchanged.
        let mut snapshot = manifest.clone();
        snapshot.wal_required = false;
        let src = self.cfg.data_dir.clone();
        let dest = dest.to_path_buf();
        let m = snapshot.clone();
        let lease = self.lease.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let _lease = lease;
            let _pinned = pinned;
            // Entries this backup created, in creation order: on failure
            // before the manifest, exactly these are removed.
            let mut created: Vec<(PathBuf, bool)> = Vec::new();
            let copied = (|| -> Result<()> {
                for s in m.all_segments() {
                    for rel in std::iter::once(&s.path).chain(s.trace_filter_path.as_ref()) {
                        let to = dest.join(rel);
                        create_backup_dirs(&dest, to.parent().expect("has parent"), &mut created)?;
                        link_or_copy_new(&src.join(rel), &to)?;
                        created.push((to, false));
                    }
                }
                // Every new entry durable before the manifest is published:
                // the files (copies are synced; links share the live,
                // synced inode) in their directories, and each directory in
                // its parent. `dest`'s own entry was synced when claimed.
                for (p, is_dir) in created.iter().rev() {
                    if *is_dir {
                        backup_sync_dir(p)?;
                    }
                }
                backup_sync_dir(&dest)
            })();
            if let Err(e) = copied {
                for (p, is_dir) in created.iter().rev() {
                    let _ = if *is_dir {
                        fs::remove_dir(p)
                    } else {
                        fs::remove_file(p)
                    };
                }
                return Err(e);
            }
            crate::failpoint!("backup-before-manifest");
            m.store(&dest)
        })
        .await
        .map_err(|e| Error::Fatal(format!("backup task panicked: {e}")))??;
        Ok(snapshot)
    }

    /// Snapshot buffered and retained charges together (state, then ledger).
    /// Release both before inspecting any other subsystem.
    pub fn stats(&self) -> EngineStats {
        let c = &self.counters;
        let (mem_bytes, retained, n, bytes, rows, refusals, by_tenant, freezes) = {
            let st = self.state.read();
            let (mut n, mut bytes, mut rows) = (0u64, 0u64, 0u64);
            for s in st.segments.values().flatten() {
                n += 1;
                bytes += s.meta.file_bytes;
                rows += s.meta.rows;
            }
            (
                st.mem_bytes as u64,
                st.retained.lock().clone(),
                n,
                bytes,
                rows,
                st.admission.refusals,
                st.admission.by_tenant.clone(),
                st.admission.freezes,
            )
        };
        #[cfg(feature = "failpoints")]
        fail::fail_point!("stats-after-state");
        let m = self.memory.stats();
        let retained_bytes = retained.values().sum::<usize>() as u64;
        EngineStats {
            ingest_requests: c.ingest_requests.load(Ordering::Relaxed),
            ingested_rows: c.ingested_rows.load(Ordering::Relaxed),
            rejected_rows: c.rejected_rows.load(Ordering::Relaxed),
            ingest_bytes: c.ingest_bytes.load(Ordering::Relaxed),
            backpressure_rejections: refusals.share + refusals.capacity,
            admission_refusals: refusals,
            admission_refusals_by_tenant: by_tenant,
            memtable_pressure_freezes: freezes,
            flushes: c.flushes.load(Ordering::Relaxed),
            flushed_rows: c.flushed_rows.load(Ordering::Relaxed),
            flushed_bytes: c.flushed_bytes.load(Ordering::Relaxed),
            compactions: c.compactions.load(Ordering::Relaxed),
            compaction_rounds: c.compaction_rounds.load(Ordering::Relaxed),
            compaction_bytes_in: c.compaction_bytes_in.load(Ordering::Relaxed),
            compaction_bytes_out: c.compaction_bytes_out.load(Ordering::Relaxed),
            merge_stale_discards: c.merge_stale_discards.load(Ordering::Relaxed),
            retention_segments_deleted: c.retention_segments_deleted.load(Ordering::Relaxed),
            retention_bytes_deleted: c.retention_bytes_deleted.load(Ordering::Relaxed),
            malloc_trims: c.malloc_trims.load(Ordering::Relaxed),
            malloc_trim_micros: c.malloc_trim_micros.load(Ordering::Relaxed),
            malloc_trim_fallbacks: c.malloc_trim_fallbacks.load(Ordering::Relaxed),
            malloc_trims_coalesced: c.malloc_trims_coalesced.load(Ordering::Relaxed),
            memtable_bytes: mem_bytes,
            memtable_retained_bytes: retained_bytes,
            memtable_charged_bytes: mem_bytes + retained_bytes,
            memtable_retained_bytes_by_tenant: retained,
            segments: n,
            segment_bytes: bytes,
            segment_rows: rows,
            wal_segments: self.wal.segment_count() as u64,
            wal_committed_seq: self.wal.committed_seq(),
            manifest_version: self.manifest_version.load(Ordering::SeqCst),
            maintenance_memory_budget_bytes: m.budget_bytes,
            maintenance_flush_reserve_bytes: m.flush_reserve_bytes,
            maintenance_reserved_bytes: m.reserved_bytes,
            maintenance_reserved_peak_bytes: m.reserved_peak_bytes,
            maintenance_measured_peak_bytes: m.measured_peak_bytes,
            flush_memory_oversized: m.flush_oversized,
            flush_memory_exclusive: m.flush_exclusive,
            flush_memory_overshoots: m.flush_overshoots,
            flush_memory_overshoot_max_bytes: m.flush_overshoot_max_bytes,
            merge_memory_abandons: m.merge_abandons,
            merge_flush_priority_abandons: m.merge_flush_abandons,
            merge_memory_deferred: m.merge_deferred,
            merge_memory_overshoots: m.merge_overshoots,
            merge_memory_overshoot_max_bytes: m.merge_overshoot_max_bytes,
            merge_memory_overshoots_above_output_batch: m.merge_overshoots_above_output_batch,
            compaction_unfit_groups: self.unfit_merges.lock().len() as u64,
            fatal: self.fatal.lock().clone(),
        }
    }

    /// Background maintenance: a flush worker and a compaction worker, each
    /// on its own task, scheduled independently (design section 4.2). Both
    /// are tracked by the engine: `shutdown` wakes them and waits for both
    /// to exit. Returns when both have exited (after `shutdown`, or after a
    /// fatal error). Aborting the returned future does not stop them.
    ///
    /// - **Flush worker.** Wakes when a memtable freezes or gets its first
    ///   row, when a compaction round ends with a flush due, at the oldest
    ///   active memtable's age deadline, and at least every `tick`. If a
    ///   flush is due, it runs one pass (`flush_slot`). After a failed pass
    ///   it waits a full `tick` before retrying.
    /// - **Compaction worker.** Wakes when a flush publishes segments and
    ///   every `tick`, and runs one round (`compaction_slot`). After a round
    ///   that merged, holding no slot or reservation, it notifies the flush
    ///   worker if a flush is due, then trims (`after_round`). It runs
    ///   retention every 60 s. Between rounds it always waits for a wake,
    ///   so idle or deferred compaction does not spin.
    pub async fn run_maintenance(self: Arc<Self>, tick: Duration) {
        {
            // The same lock as shutdown's start: workers are counted before
            // shutdown closes the gate, or not started.
            let mut g = self.owned.lock();
            if g.closed {
                return;
            }
            g.workers += if self.trim_fallback().is_some() { 3 } else { 2 };
        }
        // The workers hold the engine weakly between steps: dropping every
        // other reference (without shutdown, as a crash test does) lets
        // them exit at their next wake instead of keeping the engine and
        // its directory lock alive.
        let weak = Arc::downgrade(&self);
        let flush = tokio::spawn(flush_worker(
            WorkerRun(weak.clone()),
            self.flush_needed.clone(),
            tick,
        ));
        let compaction = tokio::spawn(compaction_worker(
            WorkerRun(weak),
            self.compaction_wake.clone(),
            tick,
        ));
        let fallback = self.trim_fallback().map(|every| {
            tokio::spawn(trim_fallback_worker(
                WorkerRun(Arc::downgrade(&self)),
                self.trim_wake.clone(),
                every,
            ))
        });
        drop(self);
        let _ = flush.await;
        let _ = compaction.await;
        if let Some(f) = fallback {
            let _ = f.await;
        }
    }

    /// One step of the flush worker: a pass if a flush is due. Returns how
    /// long to sleep (unless woken): a full `tick` after a failure, else
    /// until the next age deadline, at most `tick`.
    async fn flush_step(&self, tick: Duration) -> Duration {
        if self.flush_due() {
            match self.flush(false).await {
                Ok(_) | Err(Error::ShuttingDown) => {}
                Err(e) => {
                    tracing::error!(error = %e, "flush failed");
                    return tick;
                }
            }
        }
        match self.next_age_deadline() {
            Some(due) => tick
                .min(due.saturating_duration_since(Instant::now()))
                .max(Duration::from_millis(1)),
            None => tick,
        }
    }

    /// When the next memtable becomes due by age: now if one is frozen, else
    /// the oldest active memtable's `created + memtable_max_age`.
    fn next_age_deadline(&self) -> Option<Instant> {
        let st = self.state.read();
        let mut next: Option<Instant> = None;
        for sm in st.mem.values() {
            let due = if sm.frozen.is_empty() {
                sm.active.created.map(|c| c + self.cfg.memtable_max_age)
            } else {
                Some(Instant::now())
            };
            next = match (next, due) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
        }
        next
    }

    /// One step of the compaction worker: a round (`compaction_slot`, on an
    /// owned task), `after_round` if it merged, and retention if 60 s have
    /// passed since the last.
    async fn compaction_step(&self, last_retention: &mut Instant) {
        match self
            .run_owned(|e| async move { e.slotted_round().await })
            .await
        {
            // The owned task has returned: `compaction_slot` and every merge
            // reservation are released.
            Ok(round) if round.merges > 0 => self.after_round().await,
            Ok(_) | Err(Error::ShuttingDown) => {}
            Err(e) => tracing::error!(error = %e, "compaction failed"),
        }
        if self.stopping() {
            return;
        }
        if last_retention.elapsed() >= Duration::from_secs(60) {
            *last_retention = Instant::now();
            if let Err(e) = self.apply_retention(now_ns()).await
                && !matches!(e, Error::ShuttingDown)
            {
                tracing::error!(error = %e, "retention failed");
            }
        }
    }

    /// After a compaction round that merged, holding no slot, lock or
    /// reservation: if a flush became due, wake the flush worker (it runs
    /// the flush with its own slot and reservation; this worker never
    /// flushes and never waits for it). Then, if
    /// `CompactionOptions::malloc_trim` is set and supported (Linux with
    /// glibc) and the engine is not stopping, return free allocator memory
    /// to the OS with `malloc_trim(0)` on a blocking thread.
    async fn after_round(&self) {
        if self.flush_due() {
            self.flush_needed.notify_one();
        }
        if !(self.cfg.compaction.malloc_trim && alloc::TRIM_SUPPORTED) || self.stopping() {
            return;
        }
        #[cfg(feature = "failpoints")]
        fail::fail_point!("maintenance-before-malloc-trim");
        if self.trim_fallback().is_some() && !self.trim_begin(false) {
            self.counters
                .malloc_trims_coalesced
                .fetch_add(1, Ordering::Relaxed);
            return;
        }
        self.run_trim(false).await;
    }

    /// The fallback trim interval, if trimming is on and supported.
    fn trim_fallback(&self) -> Option<Duration> {
        let c = &self.cfg.compaction;
        if c.malloc_trim && alloc::TRIM_SUPPORTED {
            c.malloc_trim_fallback
        } else {
            None
        }
    }

    /// A merge is starting: the round arms the fallback trim.
    fn note_round_merging(&self) {
        if self.trim_fallback().is_none() {
            return;
        }
        let mut t = self.trim.lock();
        if t.merging_since.is_none() {
            t.merging_since = Some(Instant::now());
            drop(t);
            self.trim_wake.notify_one();
        }
    }

    /// Claim the trim (fallback mode only). Refused while one runs, and for
    /// a round-end trim within `TRIM_COALESCE` after a fallback trim ended.
    fn trim_begin(&self, fallback: bool) -> bool {
        let mut t = self.trim.lock();
        let recent = t
            .last_fallback_end
            .is_some_and(|e| e.elapsed() < TRIM_COALESCE);
        if t.running || (!fallback && recent) {
            return false;
        }
        t.running = true;
        true
    }

    /// `malloc_trim(0)` on a blocking thread, counted. In fallback mode the
    /// caller has claimed it (`trim_begin`); this releases the claim.
    async fn run_trim(&self, fallback: bool) {
        let claimed = self.trim_fallback().is_some();
        let t = Instant::now();
        let released = tokio::task::spawn_blocking(alloc::malloc_trim).await;
        if claimed {
            let mut s = self.trim.lock();
            s.running = false;
            s.last_end = Some(Instant::now());
            if fallback {
                s.last_fallback_end = s.last_end;
            }
        }
        let released = match released {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(error = %e, "malloc_trim task failed");
                return;
            }
        };
        let micros = t.elapsed().as_micros() as u64;
        self.counters.malloc_trims.fetch_add(1, Ordering::Relaxed);
        if fallback {
            self.counters
                .malloc_trim_fallbacks
                .fetch_add(1, Ordering::Relaxed);
        }
        self.counters
            .malloc_trim_micros
            .fetch_add(micros, Ordering::Relaxed);
        tracing::debug!(micros, released, fallback, "malloc_trim");
    }

    /// One step of the fallback trim worker. Returns how long to sleep
    /// (unless woken); `None`: until woken (no round is merging).
    async fn trim_fallback_step(&self, every: Duration) -> Option<Duration> {
        let due = {
            let t = self.trim.lock();
            let since = t.merging_since?;
            t.last_end.unwrap_or(since) + every
        };
        let now = Instant::now();
        if now < due {
            return Some(due - now);
        }
        if !self.trim_begin(true) {
            // A round-end trim is running; it resets the deadline.
            return Some(Duration::from_millis(50));
        }
        #[cfg(feature = "failpoints")]
        fail::fail_point!("maintenance-before-fallback-trim");
        self.run_trim(true).await;
        Some(every)
    }

    /// Stop accepting writes, flush buffered data, and close the WAL.
    pub async fn shutdown(&self) -> Result<()> {
        {
            // Under the admission lock: no owned operation can be admitted
            // after this point (see `run_owned`).
            let mut g = self.owned.lock();
            g.closed = true;
            self.closing.store(true, Ordering::SeqCst);
        }
        // Wake both maintenance workers: each finishes the operation it is in
        // (or has it refused) and exits.
        self.flush_needed.notify_one();
        self.compaction_wake.notify_one();
        self.trim_wake.notify_one();
        // Wait for in-flight ingests to finish sequencing.
        drop(self.ingest_order.lock().await);
        self.workers_idle().await;
        // Wait for every admitted flush, compaction, retention and backup.
        self.owned_idle().await;
        let flush_result = if self.fatal.lock().is_none() {
            // The final flush bypasses the closed gate, on its own task like
            // any manifest-locked work.
            let this = self
                .this
                .upgrade()
                .ok_or_else(|| Error::Fatal("storage engine dropped".into()))?;
            let e = this.clone();
            tokio::spawn(OwnedRun::new(this, async move {
                let _slot = e.flush_slot.lock().await;
                e.flush_pass(true).await
            }))
            .await
            .map_err(|e| self.set_fatal(format!("storage maintenance task failed: {e}")))?
            .map(|_| ())
        } else {
            Ok(())
        };
        let wal = &self.wal;
        tokio::task::block_in_place(|| wal.close())?;
        flush_result
    }
}

/// The publication lock (`Engine::lock_publish`): the latest manifest, and
/// the holder's task id, cleared on release.
struct PublishGuard<'a> {
    guard: tokio::sync::MutexGuard<'a, Manifest>,
    holder: &'a Mutex<Option<tokio::task::Id>>,
}

impl std::ops::Deref for PublishGuard<'_> {
    type Target = Manifest;
    fn deref(&self) -> &Manifest {
        &self.guard
    }
}

impl std::ops::DerefMut for PublishGuard<'_> {
    fn deref_mut(&mut self) -> &mut Manifest {
        &mut self.guard
    }
}

impl Drop for PublishGuard<'_> {
    fn drop(&mut self) {
        *self.holder.lock() = None;
    }
}

/// A compaction group: stream, partition start, level, and the ids of all
/// its segments.
type GroupKey = (StreamKey, i64, u32, Vec<u64>);

/// What one `Engine::merge` call did.
enum MergeOutcome {
    Merged,
    /// An input was gone from the latest manifest at publication; the
    /// prepared output was deleted.
    Stale,
    /// Memory was not free now (or a flush needed it): retried in a later
    /// round.
    Deferred,
    /// Even the smallest form needs more than the merge share.
    Unfit {
        needed: u64,
        share: u64,
    },
}

/// A flush whose segment files are written and synced but not yet in the
/// manifest (`Engine::prepare_flush`).
struct PreparedFlush {
    key: StreamKey,
    /// The frozen memtable these files hold; dropped from memory when they
    /// are published.
    mt: Arc<Memtable>,
    metas: Vec<SegmentMeta>,
    max_seq: u64,
}

/// A merge whose output file is written and synced but not yet in the
/// manifest (`Engine::prepare_merge`). Its inputs are still visible.
struct PreparedMerge {
    key: StreamKey,
    inputs: Vec<Arc<SegmentHandle>>,
    meta: SegmentMeta,
}

/// The future of an owned operation (`run_owned`, and shutdown's final
/// flush). Its task can be dropped before it completes only if its runtime
/// shuts down (callers never abort it: a cancelled caller detaches). Then a
/// blocking worker it started may still be writing segment or manifest
/// files, and the manifest lock it holds is released with it. So, before
/// that happens, the engine is marked fatal: every later flush, compaction,
/// retention, backup or ingest on this engine is refused, and nothing can
/// publish a file the orphaned worker could still overwrite. The directory
/// lease keeps a new engine from opening until the worker has finished.
struct OwnedRun<F> {
    engine: Arc<Engine>,
    work: Option<std::pin::Pin<Box<F>>>,
}

impl<F> OwnedRun<F> {
    fn new(engine: Arc<Engine>, work: F) -> Self {
        Self {
            engine,
            work: Some(Box::pin(work)),
        }
    }
}

impl<F: std::future::Future> std::future::Future for OwnedRun<F> {
    type Output = F::Output;

    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<F::Output> {
        let work = self
            .work
            .as_mut()
            .expect("owned work polled after completion");
        let out = std::task::ready!(work.as_mut().poll(cx));
        self.work = None;
        std::task::Poll::Ready(out)
    }
}

impl<F> Drop for OwnedRun<F> {
    fn drop(&mut self) {
        if self.work.is_some() {
            self.engine.set_fatal(
                "an owned storage operation was dropped before it completed (its runtime \
                 shut down); a blocking writer it started may still be running"
                    .into(),
            );
            // Only now release the locks the work holds.
            self.work = None;
        }
    }
}

/// Owned operations admitted and not yet finished, and whether shutdown has
/// closed admission.
#[derive(Default)]
struct OwnedGate {
    closed: bool,
    active: usize,
    /// Running maintenance workers (`run_maintenance`).
    workers: usize,
}

/// An admitted owned operation. Dropped when its task ends, however it
/// ends (completed, failed, or dropped with its runtime).
struct Admitted(Arc<Engine>);

impl Drop for Admitted {
    fn drop(&mut self) {
        let mut g = self.0.owned.lock();
        g.active -= 1;
        if g.active == 0 {
            self.0.owned_idle.notify_waiters();
        }
    }
}

/// Trim coordination in fallback mode (`CompactionOptions::malloc_trim_fallback`).
#[derive(Debug, Default)]
struct TrimState {
    /// A trim is running.
    running: bool,
    /// When the last trim (of either kind) ended.
    last_end: Option<Instant>,
    /// When the last fallback trim ended.
    last_fallback_end: Option<Instant>,
    /// Since when the current compaction round has been merging; `None`
    /// outside merging rounds (the fallback is disarmed).
    merging_since: Option<Instant>,
}

/// What one background compaction round did.
#[derive(Debug, Default, Clone, Copy)]
struct CompactionRound {
    merges: usize,
}

/// The flush worker (`Engine::run_maintenance`): sleeps until woken or its
/// deadline, then runs one `flush_step`, holding the engine only for it.
async fn flush_worker(run: WorkerRun, wake: Arc<Notify>, tick: Duration) {
    let mut wait = Duration::ZERO;
    loop {
        if !wait.is_zero() {
            tokio::select! {
                _ = wake.notified() => {}
                _ = tokio::time::sleep(wait) => {}
            }
        }
        let Some(e) = run.0.upgrade() else { break };
        if e.stopping() {
            break;
        }
        wait = e.flush_step(tick).await;
    }
}

/// The compaction worker (`Engine::run_maintenance`): a round at start,
/// then one `compaction_step` per wake (a flush publication or the tick);
/// it always waits for a wake between rounds.
async fn compaction_worker(run: WorkerRun, wake: Arc<Notify>, tick: Duration) {
    let mut last_retention = Instant::now() - Duration::from_secs(3600);
    let mut first = true;
    loop {
        if !std::mem::take(&mut first) {
            tokio::select! {
                _ = wake.notified() => {}
                _ = tokio::time::sleep(tick) => {}
            }
        }
        let Some(e) = run.0.upgrade() else { break };
        if e.stopping() {
            break;
        }
        e.compaction_step(&mut last_retention).await;
    }
}

/// The fallback trim worker (`Engine::run_maintenance`, only with
/// `CompactionOptions::malloc_trim_fallback`): while a compaction round is
/// merging, trims once `every` has passed since the last trim ended. Holds
/// the engine only during a step, and no lock or slot across the trim.
async fn trim_fallback_worker(run: WorkerRun, wake: Arc<Notify>, every: Duration) {
    let mut wait: Option<Duration> = Some(Duration::ZERO);
    loop {
        match wait {
            Some(d) if d.is_zero() => {}
            Some(d) => {
                tokio::select! {
                    _ = wake.notified() => {}
                    _ = tokio::time::sleep(d) => {}
                }
            }
            None => wake.notified().await,
        }
        let Some(e) = run.0.upgrade() else { break };
        if e.stopping() {
            break;
        }
        wait = e.trim_fallback_step(every).await;
    }
}

/// A running maintenance worker (`Engine::run_maintenance`), holding the
/// engine weakly. Dropped when its task ends, however it ends; `shutdown`
/// waits for none to remain.
struct WorkerRun(Weak<Engine>);

impl Drop for WorkerRun {
    fn drop(&mut self) {
        if let Some(e) = self.0.upgrade() {
            let mut g = e.owned.lock();
            g.workers -= 1;
            if g.workers == 0 {
                e.workers_idle.notify_waiters();
            }
        }
    }
}

/// A step of a compaction merge, reported to the observer of
/// [`merge_segment_files`] (used by benchmarks to measure each step).
#[doc(hidden)]
pub enum MergePhase<'a> {
    /// A streaming merge finished: its steps interleave, so it
    /// reports where its time and memory went once, at the end.
    Streamed(&'a crate::stream_merge::StreamStats),
    /// All inputs read, checked and decoded.
    Decoded(&'a [RecordBatch]),
    /// Inputs concatenated; the decoded batches have been released.
    Concatenated(&'a RecordBatch),
    Sorted(&'a RecordBatch),
    Written(&'a segment::WrittenFile),
    /// Trace filter built and written (if the batch has trace ids).
    Filtered,
}

/// The work of one compaction merge, run on a blocking thread by
/// `Engine::merge`. Returns the new segment's metadata (stream unset).
///
/// Every signal uses the streaming merge (`stream_merge::merge_streaming`),
/// whose memory does not grow with the inputs' row count.
/// [`merge_segment_files_in_memory`] stays available to benchmarks as the
/// reference.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn merge_segment_files(
    dir: &Path,
    rel_dir: &str,
    id: u64,
    signal: Signal,
    partition_start: i64,
    inputs: &[(PathBuf, u32)],
    opts: &SegmentOptions,
    level: u32,
    min_seq: u64,
    max_seq: u64,
    observe: &mut dyn FnMut(MergePhase<'_>),
) -> Result<SegmentMeta> {
    let mut stats = crate::stream_merge::StreamStats::default();
    let mut meta = crate::stream_merge::merge_streaming(
        dir,
        rel_dir,
        id,
        signal,
        partition_start,
        inputs,
        opts,
        level,
        min_seq,
        max_seq,
        crate::stream_merge::BATCH_ROWS,
        &mut stats,
    )?;
    meta.created_ms = now_ms();
    observe(MergePhase::Streamed(&stats));
    Ok(meta)
}

/// Compaction merge that holds every input in memory: read and check every
/// input against its manifest CRC, decode, concatenate, then sort and write
/// the merged segment (`write_segment`). Not used by the engine: benchmarks
/// and tests use it as the reference for the streaming merge.
///
/// The decoded input batches are released as soon as they are concatenated,
/// so they are no longer live while the merged batch is sorted and written.
#[doc(hidden)]
#[allow(clippy::too_many_arguments)]
pub fn merge_segment_files_in_memory(
    dir: &Path,
    rel_dir: &str,
    id: u64,
    signal: Signal,
    partition_start: i64,
    inputs: &[(PathBuf, u32)],
    opts: &SegmentOptions,
    level: u32,
    min_seq: u64,
    max_seq: u64,
    observe: &mut dyn FnMut(MergePhase<'_>),
) -> Result<SegmentMeta> {
    let mut batches = Vec::new();
    // Inputs are checked against their manifest checksums: merging a corrupt
    // input would hide the corruption behind the output's new, valid
    // checksum.
    for (p, crc) in inputs {
        batches.extend(segment::read_parquet_verified(p, *crc)?);
    }
    observe(MergePhase::Decoded(&batches));
    let all = segment::concat(signal, &batches)?;
    drop(batches);
    observe(MergePhase::Concatenated(&all));
    crate::failpoint!("compaction-before-write");
    write_segment(
        dir,
        rel_dir,
        id,
        signal,
        partition_start,
        &all,
        opts,
        level,
        min_seq,
        max_seq,
        observe,
    )
}

#[allow(clippy::too_many_arguments)]
fn write_segment(
    dir: &Path,
    rel_dir: &str,
    id: u64,
    signal: Signal,
    partition_start: i64,
    batch: &RecordBatch,
    opts: &SegmentOptions,
    level: u32,
    min_seq: u64,
    max_seq: u64,
    observe: &mut dyn FnMut(MergePhase<'_>),
) -> Result<SegmentMeta> {
    let sorted = segment::sort_batch(signal, batch)?;
    observe(MergePhase::Sorted(&sorted));
    let (min_time, max_time) = segment::time_bounds(signal, &sorted).unwrap_or((0, 0));
    let rel = format!("{rel_dir}/{id:016}.parquet");
    let written = segment::write_parquet(signal, &sorted, &dir.join(&rel), opts)?;
    observe(MergePhase::Written(&written));
    let (trace_filter_path, trace_filter_crc32c) = match segment::build_trace_filter(&sorted)? {
        Some(bytes) => {
            let frel = format!("{rel_dir}/{id:016}.tfilter");
            let w = segment::write_trace_filter(&bytes, &dir.join(&frel))?;
            (Some(frel), Some(w.crc32c))
        }
        None => (None, None),
    };
    observe(MergePhase::Filtered);
    Ok(SegmentMeta {
        id,
        stream: StreamKey::new(String::new(), signal),
        partition_start,
        min_time,
        max_time,
        rows: sorted.num_rows() as u64,
        file_bytes: written.bytes,
        file_crc32c: written.crc32c,
        path: rel,
        trace_filter_path,
        trace_filter_crc32c,
        level,
        created_ms: now_ms(),
        min_seq,
        max_seq,
        schema_version: vraxelith_model::SCHEMA_VERSION,
    })
}

/// Claim a backup destination by creating it: `create_dir` is atomic and
/// fails if anything exists at `dest`, so at most one caller, in any engine
/// or process, owns a given destination. Missing ancestors are created;
/// the new entry is synced in its parent.
fn claim_backup_dir(dest: &Path) -> Result<()> {
    let parent = match dest.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    create_dir_durable(parent)?;
    match fs::create_dir(dest) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
            return Err(Error::InvalidArgument(format!(
                "backup destination {} already exists",
                dest.display()
            )));
        }
        Err(e) => return Err(Error::io(dest, e)),
    }
    backup_sync_dir(parent).inspect_err(|_| {
        let _ = fs::remove_dir(dest);
    })
}

/// Sync a directory of a backup (its new entries durable).
fn backup_sync_dir(dir: &Path) -> Result<()> {
    crate::failpoint!("backup-sync-dir");
    crate::manifest::sync_dir(dir)
}

/// Create `dir` (inside the claimed `dest`) and its missing ancestors below
/// `dest`, each exclusively: a directory this backup did not create is
/// refused, never reused. Created directories are appended to `created`
/// (and synced, with their entries, before the manifest is written).
fn create_backup_dirs(dest: &Path, dir: &Path, created: &mut Vec<(PathBuf, bool)>) -> Result<()> {
    let rel = dir.strip_prefix(dest).expect("inside the destination");
    let mut cur = dest.to_path_buf();
    for c in rel.components() {
        cur.push(c);
        if created.iter().any(|(p, d)| *d && *p == cur) {
            continue;
        }
        fs::create_dir(&cur).map_err(|e| Error::io(&cur, e))?;
        created.push((cur.clone(), true));
    }
    Ok(())
}

/// Put a copy of `src` at `to`, which must not exist: a hard link, or, where
/// links are unavailable, a new file (`copy_new`). An existing `to` is an
/// error in both cases and is left as it is.
fn link_or_copy_new(src: &Path, to: &Path) -> Result<()> {
    match backup_hard_link(src, to) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Err(Error::io(to, e)),
        Err(_) => copy_new(src, to),
    }
}

fn backup_hard_link(src: &Path, to: &Path) -> std::io::Result<()> {
    // Fault injection: hard links unavailable (e.g. another file system).
    #[cfg(feature = "failpoints")]
    fail::fail_point!("backup-hard-link", |_| Err(std::io::Error::new(
        std::io::ErrorKind::CrossesDevices,
        "injected: hard links unavailable"
    )));
    fs::hard_link(src, to)
}

/// Copy `src` into a new file at `to` (created exclusively), synced. If the
/// copy fails after `to` was created, `to` (this call's own file) is
/// removed.
fn copy_new(src: &Path, to: &Path) -> Result<()> {
    let mut out = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(to)
        .map_err(|e| Error::io(to, e))?;
    let r = fs::File::open(src)
        .map_err(|e| Error::io(src, e))
        .and_then(|mut f| {
            std::io::copy(&mut f, &mut out)
                .and_then(|_| out.sync_all())
                .map_err(|e| Error::io(to, e))
        });
    if r.is_err() {
        drop(out);
        let _ = fs::remove_file(to);
    }
    r
}

/// Remove what a failed preparation wrote under its reserved ids: segment
/// and trace-filter files, final or `.tmp`. Those ids were never published
/// and are referenced by no manifest. Without this, every retry of a
/// failing flush (fresh ids each time) would leave more files behind until
/// the next open. Best effort: anything left is removed at the next open.
fn remove_unpublished(dir: &Path, rel_dir: &str, ids: std::ops::Range<u64>) {
    for id in ids {
        for ext in ["parquet", "parquet.tmp", "tfilter", "tfilter.tmp"] {
            let p = dir.join(format!("{rel_dir}/{id:016}.{ext}"));
            match fs::remove_file(&p) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    tracing::warn!(path = %p.display(), error = %e, "could not remove unpublished file");
                }
                _ => {}
            }
        }
    }
}

/// Read-only check that replay will decode every WAL record: the same
/// `IngestPayload::decode` replay applies to each valid record (framing and
/// checksum intact) of the required segments. It refuses older converter
/// versions (`IncompatibleSchema`) and any payload header this build cannot
/// read (`Corruption`). Runs before recovery mutates anything. Other WAL
/// problems (torn tails, invalid framing) are left to WAL recovery, which
/// repairs or refuses them; the scan stops at the first invalid record, as
/// replay does. The request body is decoded only during replay.
fn check_wal_replayable(wal_dir: &Path, segments: &[u64], max_record_bytes: usize) -> Result<()> {
    for &base in segments {
        let path = wal_dir.join(vraxelith_wal::segment_file_name(base));
        let mut refused = None;
        let _ = vraxelith_wal::scan_segment(&path, max_record_bytes, |rec| {
            let seq = rec.seq;
            match IngestPayload::decode(rec.kind, rec.payload) {
                Ok(_) => Ok(()),
                Err(e) => {
                    refused = Some(match e {
                        Error::Corruption(m) => Error::Corruption(format!(
                            "WAL record {seq} in {}: {m}; this build cannot replay it, so \
                             startup refuses before recovery changes anything (database \
                             files were left unchanged)",
                            path.display()
                        )),
                        e => e,
                    });
                    Err(vraxelith_wal::WalError::Closed)
                }
            }
        });
        if let Some(e) = refused {
            return Err(e);
        }
    }
    Ok(())
}

/// Handles for every segment `m` lists, after checking (read-only, by file
/// metadata) that each exists with the size the manifest records. Trace
/// filters are optional here and are checked when they are loaded.
fn listed_segments(
    dir: &Path,
    m: &Manifest,
) -> Result<HashMap<StreamKey, Vec<Arc<SegmentHandle>>>> {
    let mut segments: HashMap<StreamKey, Vec<Arc<SegmentHandle>>> = HashMap::new();
    for entry in m.streams.values() {
        let Some(key) = entry.key.clone() else {
            continue;
        };
        for s in &entry.segments {
            let p = dir.join(&s.path);
            let len = match fs::metadata(&p) {
                Ok(md) => md.len(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    return Err(Error::Corruption(format!(
                        "segment {} listed in MANIFEST is missing; refusing to start \
                         (database files were left unchanged)",
                        p.display()
                    )));
                }
                Err(e) => return Err(Error::io(&p, e)),
            };
            if len != s.file_bytes {
                return Err(Error::Corruption(format!(
                    "segment {} has {len} bytes, manifest says {}; refusing to start \
                     (database files were left unchanged)",
                    p.display(),
                    s.file_bytes
                )));
            }
            segments
                .entry(key.clone())
                .or_default()
                .push(SegmentHandle::new(dir, s.clone()));
        }
    }
    Ok(segments)
}

/// Reader rule: a build opens only data directories whose segments use its
/// own table schema version. A directory without segments is upgraded in
/// place (returned flag), but only once WAL replay has shown that every WAL
/// payload was written by the current converter version (older payloads are
/// refused by `IngestPayload::decode`); the caller persists the upgrade then.
fn check_schema_version(mut m: Manifest, dir: &Path) -> Result<(Manifest, bool)> {
    let want = vraxelith_model::SCHEMA_VERSION;
    if m.table_schema_version == want {
        return Ok((m, false));
    }
    if m.all_segments().next().is_none() {
        m.table_schema_version = want;
        return Ok((m, true));
    }
    Err(Error::IncompatibleSchema(format!(
        "{} holds segments with table schema version {}, but this build reads only \
         version {want}. No migration exists between these versions yet: use the \
         build that wrote the data, or start from an empty data directory.",
        dir.display(),
        m.table_schema_version
    )))
}

const LOCK_FILE: &str = "LOCK";

fn acquire_lock(dir: &Path) -> Result<fs::File> {
    let p = dir.join(LOCK_FILE);
    let f = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&p)
        .map_err(|e| Error::io(&p, e))?;
    match f.try_lock() {
        Ok(()) => Ok(f),
        Err(fs::TryLockError::WouldBlock) => Err(Error::Config(format!(
            "data directory {} is in use by another process",
            dir.display()
        ))),
        Err(fs::TryLockError::Error(e)) => Err(Error::io(&p, e)),
    }
}

/// Called when MANIFEST does not exist, before anything on disk is changed.
/// Only a fresh directory may be initialized: one holding at most the lock
/// file and empty directories (an interrupted first open). Any WAL file,
/// segment file, or `MANIFEST.tmp` means a database existed; initializing
/// it would publish an empty manifest, delete its segments as orphans, and
/// lose acknowledged data whose WAL records were already reclaimed. Refuse
/// with a corruption error and leave every file in place.
fn refuse_missing_manifest(dir: &Path) -> Result<()> {
    let tmp = dir.join(crate::manifest::MANIFEST_TMP);
    let mut found = tmp.symlink_metadata().is_ok().then_some(tmp);
    for sub in [WAL_DIR, SEGMENTS_DIR] {
        if found.is_none() {
            found = first_file(&dir.join(sub))?;
        }
    }
    match found {
        None => Ok(()),
        Some(p) => Err(Error::Corruption(format!(
            "{} is missing but the data directory holds an existing database \
             (found {}); refusing to initialize it as empty, which would delete \
             its segments. Restore MANIFEST (for example from a backup); the \
             database files were left unchanged",
            dir.join(crate::manifest::MANIFEST_FILE).display(),
            p.display()
        ))),
    }
}

/// The first non-directory entry under `root` (recursively), if any. A
/// missing `root` has none.
fn first_file(root: &Path) -> Result<Option<PathBuf>> {
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        let entries = match fs::read_dir(&d) {
            Ok(e) => e,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && d == root => return Ok(None),
            Err(e) => return Err(Error::io(&d, e)),
        };
        for entry in entries {
            let entry = entry.map_err(|e| Error::io(&d, e))?;
            let p = entry.path();
            if entry.file_type().map_err(|e| Error::io(&p, e))?.is_dir() {
                stack.push(p);
            } else {
                return Ok(Some(p));
            }
        }
    }
    Ok(None)
}

fn remove_orphans(root: &Path, live: &HashSet<PathBuf>) -> Result<u64> {
    let mut removed = 0;
    let mut stack = vec![root.to_path_buf()];
    while let Some(d) = stack.pop() {
        for entry in fs::read_dir(&d).map_err(|e| Error::io(&d, e))? {
            let entry = entry.map_err(|e| Error::io(&d, e))?;
            let p = entry.path();
            let ft = entry.file_type().map_err(|e| Error::io(&p, e))?;
            if ft.is_dir() {
                stack.push(p);
            } else if !live.contains(&p) {
                tracing::warn!(path = %p.display(), "removing orphan file");
                fs::remove_file(&p).map_err(|e| Error::io(&p, e))?;
                removed += 1;
            }
        }
    }
    Ok(removed)
}

/// Returning free allocator memory to the OS after compaction.
mod alloc {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub const TRIM_SUPPORTED: bool = true;
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    pub const TRIM_SUPPORTED: bool = false;

    /// `malloc_trim(0)`: release free memory at the top of the heap and free
    /// pages inside every glibc arena. Returns whether any was released.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    pub fn malloc_trim() -> bool {
        // SAFETY: malloc_trim takes only a padding size and touches no
        // memory owned by the caller.
        unsafe { libc::malloc_trim(0) != 0 }
    }

    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    pub fn malloc_trim() -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vraxelith_model::synth;

    const BASE: u64 = 1_700_000_000_000_000_000;
    const MINUTE: u64 = 60_000_000_000;

    fn config(dir: &Path) -> EngineConfig {
        let mut c = EngineConfig::new(dir);
        c.partition_duration = Duration::from_secs(60);
        c.compaction.min_segments = 3;
        c
    }

    fn meta(id: u64) -> SegmentMeta {
        SegmentMeta {
            id,
            stream: StreamKey::new("t", Signal::Logs),
            partition_start: 0,
            min_time: 0,
            max_time: 0,
            rows: 0,
            file_bytes: 0,
            file_crc32c: 0,
            path: format!("segments/t/logs/{id:016}.parquet"),
            trace_filter_path: None,
            trace_filter_crc32c: None,
            level: 0,
            created_ms: 0,
            min_seq: 0,
            max_seq: 0,
            schema_version: Default::default(),
        }
    }

    /// Ingest one logs request; returns its row count.
    async fn ingest(engine: &Engine, seed: u64, base: u64, span: u64) -> usize {
        let r = synth::logs_request(seed, 1, 40, base, span);
        let n = convert_logs(&r, 0).unwrap().batch.num_rows();
        engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
        n
    }

    #[tokio::test]
    async fn publication_accounts_for_readers_at_publish_not_at_prepare() {
        let d = tempfile::tempdir().unwrap();
        let (engine, _) = Engine::open(config(d.path())).await.unwrap();
        let key = StreamKey::new("t", Signal::Logs);
        for keep in [false, true] {
            ingest(&engine, 7, BASE, MINUTE).await;
            let mt = {
                let mut st = engine.state.write();
                let sm = st.mem.get_mut(&key).unwrap();
                sm.freeze();
                sm.frozen.front().unwrap().clone()
            };
            let bytes = mt.bytes as u64;
            let prepared = engine.prepare_flush(&key, mt).await.unwrap().unwrap();
            let mut reader = Some(engine.snapshot(&key));
            if !keep {
                drop(reader.take());
            }
            let mut guard = engine.lock_publish().await;
            engine.publish_flush(&mut guard, prepared).await.unwrap();
            drop(guard);
            assert!(engine.snapshot(&key).mem.is_empty());
            assert_eq!(
                engine.stats().memtable_charged_bytes,
                if keep { bytes } else { 0 }
            );
            drop(reader);
            assert_eq!(engine.stats().memtable_charged_bytes, 0);
        }
    }

    fn rows(engine: &Engine, key: &StreamKey) -> usize {
        let snap = engine.snapshot(key);
        snap.mem.iter().map(|b| b.num_rows()).sum::<usize>()
            + snap
                .segments
                .iter()
                .map(|s| s.meta.rows as usize)
                .sum::<usize>()
    }

    #[test]
    fn segment_ids_reserved_concurrently_are_disjoint_and_never_wrap() {
        let ids = Arc::new(SegmentIds {
            next: AtomicU64::new(7),
        });
        let threads: Vec<_> = (0..8u64)
            .map(|t| {
                let ids = ids.clone();
                std::thread::spawn(move || {
                    (0..2000u64)
                        .map(|i| ids.reserve((t + i) % 4).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        let mut all: Vec<_> = threads
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .filter(|r| !r.is_empty())
            .collect();
        all.sort_by_key(|r| r.start);
        // Disjoint and gap-free: each range starts where the previous ended.
        let mut at = 7;
        for r in &all {
            assert_eq!(r.start, at, "overlapping or skipped reservation");
            at = r.end;
        }
        assert_eq!(ids.next.load(Ordering::Acquire), at);

        // Exhaustion: the last id handed out is u64::MAX - 1; a reservation
        // that does not fit fails and leaves the counter unchanged.
        let ids = SegmentIds {
            next: AtomicU64::new(u64::MAX - 3),
        };
        assert_eq!(ids.reserve(4), Err(u64::MAX - 3));
        assert_eq!(ids.reserve(3), Ok(u64::MAX - 3..u64::MAX));
        assert_eq!(ids.reserve(1), Err(u64::MAX));
        assert_eq!(ids.next.load(Ordering::Acquire), u64::MAX);

        // Initialization: past the manifest's counter and every live id.
        let mut m = Manifest::new();
        m.next_segment_id = 5;
        let key = StreamKey::new("t", Signal::Logs);
        m.stream_mut(&key).segments.push(meta(9));
        assert_eq!(SegmentIds::new(&m).next.load(Ordering::Acquire), 10);
        m.stream_mut(&key).segments.push(meta(u64::MAX));
        assert_eq!(SegmentIds::new(&m).reserve(1), Err(u64::MAX));
    }

    /// The reported collision: the target already exists as a hard link to
    /// the live file (another backup linked it). Neither the link nor the
    /// copy fallback may write to it: both refuse, and the live bytes are
    /// unchanged. A plain existing file is refused the same way. Into a new
    /// path, the copy is a separate file with the same bytes.
    #[test]
    fn backup_link_and_copy_never_write_to_an_existing_target() {
        use std::os::unix::fs::MetadataExt;
        let d = tempfile::tempdir().unwrap();
        let live = d.path().join("live.parquet");
        let bytes: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
        fs::write(&live, &bytes).unwrap();
        let linked = d.path().join("linked");
        fs::hard_link(&live, &linked).unwrap();
        let other = d.path().join("other");
        fs::write(&other, b"someone else's").unwrap();
        for to in [&linked, &other] {
            let before = fs::read(to).unwrap();
            let e = link_or_copy_new(&live, to).unwrap_err();
            assert!(
                matches!(&e, Error::Io { source, .. } if source.kind() == std::io::ErrorKind::AlreadyExists),
                "{e}"
            );
            let e = copy_new(&live, to).unwrap_err();
            assert!(
                matches!(&e, Error::Io { source, .. } if source.kind() == std::io::ErrorKind::AlreadyExists),
                "{e}"
            );
            assert_eq!(fs::read(to).unwrap(), before);
        }
        assert_eq!(fs::read(&live).unwrap(), bytes);
        let copy = d.path().join("copy");
        copy_new(&live, &copy).unwrap();
        assert_eq!(fs::read(&copy).unwrap(), bytes);
        assert_ne!(
            fs::metadata(&copy).unwrap().ino(),
            fs::metadata(&live).unwrap().ino()
        );
    }

    /// Pause the first thread named `thread` that reaches failpoint `name`
    /// until released, for at most 20 s (a failed test cannot leave it
    /// paused). Other threads pass.
    struct Pause {
        reached: std::sync::mpsc::Receiver<()>,
        release: std::sync::mpsc::Sender<()>,
    }

    impl Pause {
        fn at(name: &str, thread: &'static str) -> Self {
            let (reached_tx, reached) = std::sync::mpsc::channel();
            let (release, release_rx) = std::sync::mpsc::channel::<()>();
            let release_rx = Mutex::new(release_rx);
            let first = AtomicBool::new(true);
            fail::cfg_callback(name, move || {
                if std::thread::current().name() == Some(thread)
                    && first.swap(false, Ordering::SeqCst)
                {
                    let _ = reached_tx.send(());
                    let _ = release_rx.lock().recv_timeout(Duration::from_secs(20));
                }
            })
            .unwrap();
            Self { reached, release }
        }

        fn wait_reached(&self) -> bool {
            self.reached.recv_timeout(Duration::from_secs(10)).is_ok()
        }
    }

    /// Run `f` on a new named thread; its result arrives on the receiver. A
    /// thread that never finishes is left behind (the test does not join it).
    fn on_thread<T: Send + 'static>(
        name: &'static str,
        f: impl FnOnce() -> T + Send + 'static,
    ) -> std::sync::mpsc::Receiver<T> {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::Builder::new()
            .name(name.into())
            .spawn(move || {
                let _ = tx.send(f());
            })
            .unwrap();
        rx
    }

    fn until(mut cond: impl FnMut() -> bool) -> bool {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            if cond() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        false
    }

    /// Lock order between `stats()` (the monitoring entry point), compaction
    /// and a state writer, with a nonempty unfit set. `state` is task-fair:
    /// once a writer waits, new readers wait behind it. If `stats()` held
    /// its state read guard while taking `unfit_merges`, and compaction held
    /// `unfit_merges` while taking a state read guard, the three would wait
    /// on each other for ever. Deterministic: `stats()` is paused right after
    /// its state snapshot (`stats-after-state`), the writer is queued, and
    /// compaction is paused where it reads the groups (`compaction-groups`).
    /// There, each must hold nothing the other needs; then all three must
    /// finish (bounded waits; a stuck thread is left behind, not joined).
    /// Afterwards the unfit group is still skipped, and once it changes it
    /// is merged.
    #[test]
    fn stats_compaction_and_a_queued_writer_never_deadlock() {
        let _scenario = fail::FailScenario::setup();
        let d = tempfile::tempdir().unwrap();
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (engine, _) = rt.block_on(Engine::open(config(d.path()))).unwrap();
        let key = StreamKey::new("t", Signal::Logs);
        rt.block_on(async {
            for i in 0..3 {
                ingest(&engine, i, BASE, MINUTE / 2).await;
                engine.flush(true).await.unwrap();
            }
        });
        let groups = engine.compaction_groups();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].2.len(), 3, "eligible: min_segments = 3");
        engine.unfit_merges.lock().insert(groups[0].0.clone());
        let rows_before = rows(&engine, &key);

        let in_stats = Pause::at("stats-after-state", "lock-order-stats");
        let in_compaction = Pause::at("compaction-groups", "lock-order-compaction");
        let e = engine.clone();
        let stats = on_thread("lock-order-stats", move || e.stats());
        assert!(in_stats.wait_reached(), "stats() reached its pause");
        let stats_holds_state = engine.state.try_write().is_none();
        let e = engine.clone();
        let writer = on_thread("lock-order-writer", move || drop(e.state.write()));
        let mut writer_done = false;
        assert!(until(|| {
            writer_done = writer_done || writer.try_recv().is_ok();
            writer_done || engine.state.try_read().is_none()
        }));
        let writer_queued = !writer_done;
        let e = engine.clone();
        let compaction = on_thread("lock-order-compaction", move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(e.compact())
        });
        assert!(in_compaction.wait_reached(), "compaction reached its pause");
        let compaction_holds_unfit = engine.unfit_merges.try_lock().is_none();
        let _ = in_compaction.release.send(());
        let _ = in_stats.release.send(());
        let bound = Duration::from_secs(10);
        let st = stats.recv_timeout(bound).ok();
        writer_done = writer_done || writer.recv_timeout(bound).is_ok();
        let merged = compaction.recv_timeout(bound).ok();
        let seen = format!(
            "stats holds state: {stats_holds_state}; writer queued behind it: {writer_queued}; \
             compaction holds unfit_merges at its state read: {compaction_holds_unfit}; \
             stats returned: {}; writer done: {writer_done}; compaction returned: {}",
            st.is_some(),
            merged.is_some()
        );
        if st.is_none() || !writer_done || merged.is_none() {
            // Deadlocked: leave the stuck threads (and their engine
            // references) behind; do not wait for them.
            rt.shutdown_background();
            std::mem::forget(engine);
            panic!("deadlock: {seen}");
        }
        assert!(
            !stats_holds_state && !compaction_holds_unfit,
            "nested acquisition: {seen}"
        );
        // The unfit group was skipped, and stays unfit.
        let st = st.unwrap();
        assert_eq!(merged.unwrap().unwrap(), 0, "{seen}");
        assert_eq!((st.compaction_unfit_groups, st.segments), (1, 3));
        assert_eq!(engine.stats().compaction_unfit_groups, 1);
        // Once the group changes (a fourth segment), it is evaluated again
        // and merged.
        let added = rt.block_on(async {
            let n = ingest(&engine, 9, BASE, MINUTE / 2).await;
            engine.flush(true).await.unwrap();
            assert!(engine.compact().await.unwrap() >= 1);
            n
        });
        let st = engine.stats();
        assert_eq!(st.compaction_unfit_groups, 0);
        assert!(st.segments < 4);
        assert_eq!(rows(&engine, &key), rows_before + added);
    }

    /// A merge and a multi-partition flush prepared together reserve disjoint
    /// ids; publishing the lower id after the higher one does not move the
    /// manifest's `next_segment_id` back. Production never runs these
    /// concurrently (scheduling is serialized); this drives the steps
    /// directly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepared_flush_and_merge_get_disjoint_ids_and_out_of_order_publication_keeps_the_counter()
     {
        let d = tempfile::tempdir().unwrap();
        let cfg = config(d.path());
        let key = StreamKey::new("t", Signal::Logs);
        let (engine, _) = Engine::open(cfg.clone()).await.unwrap();
        let mut expected = 0;
        for i in 0..3 {
            expected += ingest(&engine, i, BASE, MINUTE / 6).await;
            engine.flush(true).await.unwrap();
        }
        // Unflushed rows spanning several partitions.
        expected += ingest(&engine, 9, BASE, 3 * MINUTE).await;
        let before = engine.manifest.lock().await.clone();

        let (inputs, mt) = {
            let mut st = engine.state.write();
            let sm = st.mem.get_mut(&key).unwrap();
            assert!(sm.freeze());
            let mt = sm.frozen.front().unwrap().clone();
            (st.segments[&key].clone(), mt)
        };
        assert_eq!(inputs.len(), 3);
        // The merge reserves on its first poll; the flush after splitting.
        let res = engine.memory.try_reserve_merge(64 << 20).unwrap();
        let (pm, pf) = tokio::join!(
            engine.prepare_merge(&key, inputs, crate::stream_merge::BATCH_ROWS, 0, res),
            engine.prepare_flush(&key, mt)
        );
        let (pm, pf) = (pm.unwrap().unwrap(), pf.unwrap().unwrap());
        let flush_ids: Vec<u64> = pf.metas.iter().map(|m| m.id).collect();
        assert!(flush_ids.len() >= 2, "multi-partition flush: {flush_ids:?}");
        let mut all = flush_ids.clone();
        all.push(pm.meta.id);
        all.sort_unstable();
        all.dedup();
        assert_eq!(all.len(), flush_ids.len() + 1, "overlapping ids");
        let highest = *all.last().unwrap();
        // Every id handed out is accounted for by the allocator.
        assert_eq!(engine.segment_ids.next.load(Ordering::Acquire), highest + 1);
        assert!(pm.meta.id < flush_ids[0], "the merge holds the lower id");
        for m in pf.metas.iter().chain([&pm.meta]) {
            assert!(d.path().join(&m.path).exists(), "{}", m.path);
            assert!(before.all_segments().all(|s| s.path != m.path));
        }

        let mut guard = engine.manifest.lock().await;
        engine.publish_flush(&mut guard, pf).await.unwrap();
        assert_eq!(guard.next_segment_id, highest + 1);
        // The lower id, published second: the counter stays.
        engine.publish_merge(&mut guard, pm).await.unwrap();
        assert_eq!(guard.next_segment_id, highest + 1);
        drop(guard);
        let on_disk = Manifest::load(d.path()).unwrap().unwrap();
        assert_eq!(on_disk.next_segment_id, highest + 1);
        assert_eq!(rows(&engine, &key), expected);
        let report = engine.verify().await.unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        engine.shutdown().await.unwrap();
        drop(engine);

        let (engine, info) = Engine::open(cfg).await.unwrap();
        assert_eq!(info.orphan_files_removed, 0);
        assert_eq!(rows(&engine, &key), expected);
        assert_eq!(engine.segment_ids.next.load(Ordering::Acquire), highest + 1);
        engine.shutdown().await.unwrap();
    }

    fn files(dir: &Path, signal: &str) -> Vec<String> {
        let mut v: Vec<String> = fs::read_dir(dir.join("segments/t").join(signal))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        v.sort();
        v
    }

    fn live(dir: &Path, signal: &str) -> Vec<String> {
        let m = Manifest::load(dir).unwrap().unwrap();
        let mut v: Vec<String> = m
            .all_segments()
            .flat_map(|s| std::iter::once(&s.path).chain(&s.trace_filter_path))
            .filter(|p| p.starts_with(&format!("segments/t/{signal}/")))
            .map(|p| p.rsplit('/').next().unwrap().to_string())
            .collect();
        v.sort();
        v
    }

    #[test]
    fn the_maintenance_budget_must_hold_the_flush_reserve_and_a_minimum_merge() {
        let mut c = EngineConfig::new("unused");
        c.validate().unwrap();
        assert_eq!(c.flush_reserve_bytes(), 4 * (128 << 20));
        c.maintenance_memory_bytes = c.flush_reserve_bytes() + c.min_merge_bytes() - 1;
        let refused = |c: &EngineConfig| matches!(c.validate(), Err(Error::Config(m)) if m.contains("maintenance_memory_bytes"));
        assert!(refused(&c));
        // Without compaction only the flush reserve is needed.
        c.compaction.enabled = false;
        c.validate().unwrap();
        c.maintenance_memory_bytes = c.flush_reserve_bytes() - 1;
        assert!(refused(&c));
    }

    /// A logs request of `rows` rows whose bodies are distinct
    /// `body_bytes`-byte strings (wide rows).
    fn wide_logs(seed: u64, rows: usize, body_bytes: usize, base: u64) -> ExportLogsServiceRequest {
        use opentelemetry_proto::tonic::common::v1::{AnyValue, any_value};
        let mut r = synth::logs_request(seed, 1, rows, base, MINUTE / 6);
        let mut i = 0u64;
        for rl in &mut r.resource_logs {
            for sl in &mut rl.scope_logs {
                for lr in &mut sl.log_records {
                    let mut body = format!("{seed}-{i:08}-");
                    body.extend(std::iter::repeat_n('x', body_bytes));
                    lr.body = Some(AnyValue {
                        value: Some(any_value::Value::StringValue(body)),
                    });
                    i += 1;
                }
            }
        }
        r
    }

    async fn ingest_request(engine: &Engine, r: ExportLogsServiceRequest) -> usize {
        let n = convert_logs(&r, 0).unwrap().batch.num_rows();
        engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
        n
    }

    fn row_groups(path: &Path) -> Vec<i64> {
        let f = fs::File::open(path).unwrap();
        let b = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(f).unwrap();
        b.metadata()
            .row_groups()
            .iter()
            .map(|g| g.num_rows())
            .collect()
    }

    /// Admitted by an estimate far below what the inputs' footers then
    /// show, the merge cannot reserve the footer-based estimate and abandons
    /// before decoding; each retry halves its batch rows until it fits. The
    /// merged rows are exact, the output's row groups hold the smaller
    /// batch, and nothing stays reserved or on disk.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_merge_that_cannot_reserve_what_it_needs_abandons_and_retries_smaller() {
        let d = tempfile::tempdir().unwrap();
        let mut cfg = config(d.path());
        cfg.compaction.max_input_bytes = 8 << 20;
        cfg.maintenance_memory_bytes = cfg.flush_reserve_bytes() + (40 << 20);
        let key = StreamKey::new("t", Signal::Logs);
        let (engine, _) = Engine::open(cfg).await.unwrap();
        let mut expected = 0;
        for i in 0..3 {
            let r = synth::logs_request(i, 1, 20_000, BASE, MINUTE / 6);
            expected += ingest_request(&engine, r).await;
            engine.flush(true).await.unwrap();
        }
        engine.memory.set_bytes_per_row(Signal::Logs, 1);
        assert_eq!(engine.compact().await.unwrap(), 1);
        let s = engine.stats();
        assert!(s.merge_memory_abandons >= 1, "{s:?}");
        assert_eq!(s.merge_memory_deferred, 0);
        assert_eq!(s.compaction_unfit_groups, 0);
        assert_eq!(s.maintenance_reserved_bytes, 0);
        assert!(s.maintenance_reserved_peak_bytes <= s.maintenance_memory_budget_bytes);
        assert!(engine.memory.bytes_per_row(Signal::Logs) > 1, "measured");
        let segs = engine.snapshot(&key).segments;
        assert_eq!(segs.len(), 1);
        let groups = row_groups(&segs[0].path);
        assert!(
            groups.len() > 1 && groups.iter().all(|&n| n < 32 * 1024),
            "shrunk batches: {groups:?}"
        );
        drop(segs);
        assert_eq!(rows(&engine, &key), expected);
        assert_eq!(files(d.path(), "logs"), live(d.path(), "logs"));
        let report = engine.verify().await.unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        engine.shutdown().await.unwrap();
    }

    /// A group whose own rows are too wide for even its smallest merge
    /// (two inputs, 4K-row batches) in the merge share is marked unfit: its
    /// segments stay live and readable, another group merges in the same
    /// round, and the unfit group is not tried again (no id, no
    /// reservation) until a segment joins it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_unfit_merge_group_stays_readable_and_other_groups_keep_merging() {
        let d = tempfile::tempdir().unwrap();
        let mut cfg = config(d.path());
        cfg.compaction.max_input_bytes = 4 << 20;
        cfg.maintenance_memory_bytes =
            cfg.flush_reserve_bytes() + cfg.min_merge_bytes() + (1 << 20);
        let logs = StreamKey::new("t", Signal::Logs);
        let traces = StreamKey::new("t", Signal::Traces);
        let (engine, _) = Engine::open(cfg).await.unwrap();
        let (mut n_logs, mut n_traces) = (0, 0);
        for i in 0..3 {
            // 4096 rows of about 2 KiB each.
            n_logs += ingest_request(&engine, wide_logs(i, 4096, 2048, BASE)).await;
            let (r, _) = synth::traces_request(i, 10, 3, BASE, MINUTE / 6);
            n_traces += convert_spans(&r, 0).unwrap().batch.num_rows();
            engine.ingest("t", OtlpRequest::Traces(r)).await.unwrap();
            engine.flush(true).await.unwrap();
        }
        assert_eq!(engine.compact().await.unwrap(), 1, "the traces group");
        let s = engine.stats();
        assert_eq!(s.compaction_unfit_groups, 1, "{s:?}");
        assert_eq!(s.maintenance_reserved_bytes, 0);
        assert_eq!(engine.snapshot(&logs).segments.len(), 3);
        assert_eq!(engine.snapshot(&traces).segments.len(), 1);
        assert_eq!(rows(&engine, &logs), n_logs);
        assert_eq!(rows(&engine, &traces), n_traces);
        assert_eq!(files(d.path(), "logs"), live(d.path(), "logs"));

        // Not tried again while the group is unchanged.
        let next = engine.segment_ids.next.load(Ordering::Acquire);
        let abandons = engine.stats().merge_memory_abandons;
        assert_eq!(engine.compact().await.unwrap(), 0);
        assert_eq!(engine.segment_ids.next.load(Ordering::Acquire), next);
        assert_eq!(engine.stats().merge_memory_abandons, abandons);

        // A segment joins the group: it is evaluated again (and is still
        // unfit); its rows stay readable.
        n_logs += ingest_request(&engine, wide_logs(9, 4096, 2048, BASE)).await;
        engine.flush(true).await.unwrap();
        assert_eq!(engine.compact().await.unwrap(), 0);
        let s = engine.stats();
        assert!(s.merge_memory_abandons > abandons, "evaluated again");
        assert_eq!(s.compaction_unfit_groups, 1);
        assert_eq!(engine.snapshot(&logs).segments.len(), 4);
        assert_eq!(rows(&engine, &logs), n_logs);
        let report = engine.verify().await.unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        engine.shutdown().await.unwrap();
    }

    /// One merge of very wide rows leaves the signal's bytes-per-row hint
    /// high. A narrow group of the same signal, which that hint says cannot
    /// fit even its smallest form, is still merged in the same round, from
    /// its own footers, without any segment joining it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_wide_merge_does_not_disqualify_a_narrow_group_of_the_same_signal() {
        let d = tempfile::tempdir().unwrap();
        let key = StreamKey::new("t", Signal::Logs);
        let (engine, _) = Engine::open(config(d.path())).await.unwrap();
        let share = engine.memory.merge_share_bytes();
        let mut expected = 0;
        // Partition 1 (picked first): two rows of 200 KiB per segment.
        for i in 0..3 {
            expected += ingest_request(&engine, wide_logs(i, 2, 200 << 10, BASE)).await;
            engine.flush(true).await.unwrap();
        }
        // Partition 2: 5000 narrow rows per segment.
        for i in 0..3 {
            let r = synth::logs_request(10 + i, 1, 5000, BASE + 2 * MINUTE, MINUTE / 6);
            expected += ingest_request(&engine, r).await;
            engine.flush(true).await.unwrap();
        }
        assert_eq!(engine.compact().await.unwrap(), 2);
        let s = engine.stats();
        assert_eq!(s.compaction_unfit_groups, 0, "{s:?}");
        assert_eq!(s.maintenance_reserved_bytes, 0);
        assert_eq!(engine.snapshot(&key).segments.len(), 2);
        assert_eq!(rows(&engine, &key), expected);

        // The hint the wide merge left did say the narrow group cannot fit.
        let wide = 200 << 10;
        let hinted = crate::memory::merge_decoded_estimate(
            &[5000, 5000],
            crate::memory::MIN_MERGE_BATCH_ROWS,
            wide,
        );
        assert!(hinted > share, "{hinted} <= {share}");
        assert!(
            engine.memory.bytes_per_row(Signal::Logs) < 4096,
            "narrow merge measured last"
        );
        let report = engine.verify().await.unwrap();
        assert!(report.errors.is_empty(), "{:?}", report.errors);
        engine.shutdown().await.unwrap();
    }

    /// Flush priority. A merge holds the whole merge share; an oversized
    /// flush (more than the flush reserve) then waits for shared memory,
    /// no new merge can start, and the running merge abandons at its next
    /// abandon point. That releases its memory, the flush completes, and
    /// the merge leaves no output behind. Production never runs these
    /// concurrently (scheduling is serialized); this drives the steps
    /// directly.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_oversized_flush_makes_a_running_merge_abandon() {
        let d = tempfile::tempdir().unwrap();
        let mut cfg = config(d.path());
        cfg.memtable_flush_bytes = 1 << 10;
        cfg.max_record_bytes = 8 << 10;
        let key = StreamKey::new("t", Signal::Logs);
        let (engine, _) = Engine::open(cfg.clone()).await.unwrap();
        let mut expected = 0;
        for i in 0..3 {
            let r = synth::logs_request(i, 1, 20, BASE, 1_000);
            expected += convert_logs(&r, 0).unwrap().batch.num_rows();
            engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
            engine.flush(true).await.unwrap();
        }
        let r = synth::logs_request(7, 1, 20, BASE, 1_000);
        expected += convert_logs(&r, 0).unwrap().batch.num_rows();
        engine.ingest("t", OtlpRequest::Logs(r)).await.unwrap();
        let (inputs, mt) = {
            let mut st = engine.state.write();
            let sm = st.mem.get_mut(&key).unwrap();
            sm.freeze();
            let mt = sm.frozen.front().unwrap().clone();
            (st.segments[&key].clone(), mt)
        };
        assert!(crate::memory::flush_estimate(mt.bytes as u64) > cfg.flush_reserve_bytes());

        let res = engine
            .memory
            .try_reserve_merge(engine.memory.merge_share_bytes())
            .unwrap();
        let (e, k) = (engine.clone(), key.clone());
        let flush = tokio::spawn(async move { e.prepare_flush(&k, mt).await });
        let t = Instant::now();
        while !engine.memory.flush_waiting() {
            assert!(t.elapsed() < Duration::from_secs(10), "flush never waited");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(
            engine.memory.try_reserve_merge(1).is_none(),
            "no merge starts"
        );
        let r = engine
            .prepare_merge(&key, inputs, crate::stream_merge::BATCH_ROWS, 0, res)
            .await
            .unwrap();
        assert!(matches!(r, Err((crate::memory::Abandon::FlushPriority, _))));
        let pf = tokio::time::timeout(Duration::from_secs(10), flush)
            .await
            .expect("the flush proceeds")
            .unwrap()
            .unwrap()
            .unwrap();
        let mut guard = engine.manifest.lock().await;
        engine.publish_flush(&mut guard, pf).await.unwrap();
        drop(guard);
        let s = engine.stats();
        assert_eq!(s.merge_flush_priority_abandons, 1);
        assert!(s.flush_memory_oversized >= 1);
        assert_eq!(s.maintenance_reserved_bytes, 0);
        assert_eq!(rows(&engine, &key), expected);
        assert_eq!(files(d.path(), "logs"), live(d.path(), "logs"));
        engine.shutdown().await.unwrap();
    }

    /// Rule R2: preparing a flush (which takes maintenance memory) while
    /// holding the publication lock is a debug assertion.
    #[cfg(debug_assertions)]
    #[tokio::test]
    #[should_panic(expected = "maintenance memory requested while holding the publication lock")]
    async fn taking_maintenance_memory_under_the_publication_lock_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let key = StreamKey::new("t", Signal::Logs);
        let (engine, _) = Engine::open(config(d.path())).await.unwrap();
        ingest(&engine, 1, BASE, MINUTE / 6).await;
        let mt = {
            let mut st = engine.state.write();
            let sm = st.mem.get_mut(&key).unwrap();
            sm.freeze();
            sm.frozen.front().unwrap().clone()
        };
        // Like every holder of the lock, inside a task (`run_owned`).
        let held = tokio::spawn(async move {
            let _publish = engine.lock_publish().await;
            let _ = engine.prepare_flush(&key, mt).await;
        })
        .await;
        if let Err(e) = held {
            std::panic::resume_unwind(e.into_panic());
        }
    }

    /// The directory lock watch reports the lock released only once its last
    /// holder is gone: after the engine is shut down and dropped, a segment
    /// compacted away but still referenced by a snapshot keeps the lock (and
    /// its file) until the snapshot is released, which deletes the file.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_lock_watch_waits_for_obsolete_segments_still_referenced() {
        let d = tempfile::tempdir().unwrap();
        let key = StreamKey::new("t", Signal::Logs);
        let (engine, _) = Engine::open(config(d.path())).await.unwrap();
        let mut n = 0;
        for i in 0..3 {
            n += ingest(&engine, i, BASE, MINUTE / 6).await;
            engine.flush(true).await.unwrap();
        }
        let snap = engine.snapshot(&key);
        assert_eq!(engine.compact().await.unwrap(), 1);
        let watch = engine.dir_lock_watch();
        engine.shutdown().await.unwrap();
        drop(engine);
        assert!(!watch.is_released(), "held by the obsolete segments");
        assert!(Engine::open(config(d.path())).await.is_err());
        let paths: Vec<PathBuf> = snap.segments.iter().map(|s| s.path.clone()).collect();
        assert!(paths.iter().all(|p| p.exists()));
        drop(snap);
        assert!(watch.is_released(), "released with the last holder");
        assert!(paths.iter().all(|p| !p.exists()), "obsolete files deleted");
        let (engine, _) = Engine::open(config(d.path())).await.unwrap();
        assert_eq!(rows(&engine, &key), n);
        engine.shutdown().await.unwrap();
    }

    /// Background compaction deferred for memory (the whole merge share is
    /// held) waits for a wake between rounds instead of spinning; once the
    /// memory is free, the next wake merges.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_background_compaction_waits_for_a_wake() {
        let d = tempfile::tempdir().unwrap();
        let (engine, _) = Engine::open(config(d.path())).await.unwrap();
        for i in 0..3 {
            ingest(&engine, i, BASE, MINUTE / 6).await;
            engine.flush(true).await.unwrap();
        }
        let held = engine
            .memory
            .try_reserve_merge(engine.memory.merge_share_bytes())
            .unwrap();
        let maint = tokio::spawn(engine.clone().run_maintenance(Duration::from_millis(200)));
        tokio::time::sleep(Duration::from_millis(1100)).await;
        let s = engine.stats();
        assert_eq!(s.compactions, 0);
        assert!(s.merge_memory_deferred >= 1, "{s:?}");
        assert!(
            s.compaction_rounds <= 8 && s.merge_memory_deferred <= s.compaction_rounds,
            "{} rounds, {} deferrals in 1.1 s at a 200 ms tick",
            s.compaction_rounds,
            s.merge_memory_deferred
        );
        drop(held);
        let t = Instant::now();
        while engine.stats().compactions == 0 {
            assert!(
                t.elapsed() < Duration::from_secs(5),
                "merged at the next wake"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        engine.shutdown().await.unwrap();
        tokio::time::timeout(Duration::from_secs(1), maint)
            .await
            .expect("workers joined")
            .unwrap();
    }

    /// Ids run out explicitly: the last id is `u64::MAX - 1`, after which
    /// the manifest's counter is `u64::MAX` (no wrap); a flush needing more
    /// ids writes and publishes nothing and makes the engine read-only, and
    /// every acknowledged row survives a restart.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn exhausted_segment_ids_refuse_the_flush_without_wrapping() {
        let d = tempfile::tempdir().unwrap();
        let cfg = config(d.path());
        let key = StreamKey::new("t", Signal::Logs);
        let (engine, _) = Engine::open(cfg.clone()).await.unwrap();
        let mut expected = ingest(&engine, 1, BASE, MINUTE / 6).await;
        engine.shutdown().await.unwrap();
        drop(engine);
        let mut m = Manifest::load(d.path()).unwrap().unwrap();
        m.next_segment_id = u64::MAX - 1;
        m.version += 1;
        m.store(d.path()).unwrap();

        let (engine, _) = Engine::open(cfg.clone()).await.unwrap();
        expected += ingest(&engine, 2, BASE, MINUTE / 6).await;
        assert_eq!(engine.flush(true).await.unwrap(), 1);
        let m = Manifest::load(d.path()).unwrap().unwrap();
        assert!(m.all_segments().any(|s| s.id == u64::MAX - 1));
        assert_eq!(m.next_segment_id, u64::MAX);

        expected += ingest(&engine, 3, BASE, MINUTE / 6).await;
        let files = |d: &Path| fs::read_dir(d.join("segments/t/logs")).unwrap().count();
        let n_files = files(d.path());
        let err = engine.flush(true).await.unwrap_err();
        assert!(
            matches!(&err, Error::Fatal(msg) if msg.contains("exhausted")),
            "{err}"
        );
        assert_eq!(files(d.path()), n_files, "nothing written");
        assert_eq!(Manifest::load(d.path()).unwrap().unwrap(), m);
        assert_eq!(rows(&engine, &key), expected);
        drop(engine);

        let (engine, _) = Engine::open(cfg).await.unwrap();
        assert_eq!(rows(&engine, &key), expected);
    }
}
