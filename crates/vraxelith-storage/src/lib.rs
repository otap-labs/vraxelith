//! Storage engine for OpenTelemetry logs, traces, and metrics.
//!
//! See `docs/design/storage-engine.md` for the full design. In short:
//!
//! * **Write path**: OTLP request -> validate/convert to Arrow -> append the
//!   encoded request to the WAL -> insert the Arrow batch into the stream's
//!   active memtable -> wait for the WAL commit -> acknowledge.
//! * **Read path**: a snapshot of memtable batches whose sequence number is
//!   committed, plus the stream's immutable segment files.
//! * **Flush**: memtables are frozen, sorted, split by time partition, and
//!   written as Parquet segments; a new manifest is published atomically.
//! * **Compaction**: size-tiered merging of segments within a time partition.
//! * **Retention**: whole segments are dropped once their newest row is older
//!   than the signal's retention period.

mod engine;
mod error;
pub mod manifest;
pub(crate) mod memory;
pub mod payload;
pub mod segment;
#[doc(hidden)]
pub mod stream_merge;

pub use engine::{
    AdmissionRefusals, CompactionOptions, DEFAULT_MALLOC_TRIM_FALLBACK, DirLockWatch, Engine,
    EngineConfig, EngineStats, IngestOutcome, IntegrityReport, OtlpRequest, RecoveryInfo,
    SegmentHandle, StreamSnapshot, validate_tenant,
};
#[doc(hidden)]
pub use engine::{MergePhase, merge_segment_files, merge_segment_files_in_memory};
pub use error::{Error, Result};
pub use manifest::{Manifest, SegmentMeta, StreamKey};
pub use segment::{SegmentOptions, TraceFilter};
pub use vraxelith_wal::SyncPolicy;

/// I/O error returned by a failpoint. The action arguments `enospc` and
/// `eio` (`fail::cfg(name, "return(enospc)")`) yield the OS disk-full and
/// I/O errors; any other argument becomes the message of a generic error.
#[cfg(feature = "failpoints")]
pub(crate) fn injected_io_error(default_msg: &str, msg: Option<String>) -> std::io::Error {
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
#[macro_export]
#[doc(hidden)]
macro_rules! failpoint {
    ($name:expr) => {
        fail::fail_point!($name, |msg: Option<String>| {
            Err($crate::Error::Io {
                path: std::path::PathBuf::from($name),
                source: $crate::injected_io_error($name, msg),
            })
        })
    };
}

#[cfg(not(feature = "failpoints"))]
#[macro_export]
#[doc(hidden)]
macro_rules! failpoint {
    ($name:expr) => {};
}
