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
pub mod payload;
pub mod segment;

pub use engine::{
    CompactionOptions, Engine, EngineConfig, EngineStats, IngestOutcome, IntegrityReport,
    OtlpRequest, RecoveryInfo, SegmentHandle, StreamSnapshot, validate_tenant,
};
pub use error::{Error, Result};
pub use manifest::{Manifest, SegmentMeta, StreamKey};
pub use segment::{SegmentOptions, TraceFilter};
pub use vraxelith_wal::SyncPolicy;

#[cfg(feature = "failpoints")]
#[macro_export]
#[doc(hidden)]
macro_rules! failpoint {
    ($name:expr) => {
        fail::fail_point!($name, |msg: Option<String>| {
            Err($crate::Error::Io {
                path: std::path::PathBuf::from($name),
                source: std::io::Error::other(msg.unwrap_or_else(|| $name.to_string())),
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
