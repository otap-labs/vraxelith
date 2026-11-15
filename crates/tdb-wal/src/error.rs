use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("I/O error on {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("WAL corruption in {path} at offset {offset}: {reason}")]
    Corruption {
        path: PathBuf,
        offset: u64,
        reason: String,
    },
    #[error("record of {len} bytes exceeds the maximum of {max} bytes")]
    RecordTooLarge { len: usize, max: usize },
    /// A previous write or fsync failed. Per Linux fsync semantics the state of
    /// the page cache is unknown afterwards, so the WAL refuses all further
    /// writes until the process restarts and re-runs recovery from disk.
    #[error("WAL is poisoned after an earlier failure: {0}")]
    Poisoned(String),
    #[error("WAL is closed")]
    Closed,
    #[error("invalid WAL configuration: {0}")]
    Config(String),
}

impl WalError {
    pub(crate) fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        WalError::Io {
            path: path.into(),
            source,
        }
    }

    /// Whether a client may reasonably retry the operation later.
    pub fn is_retryable(&self) -> bool {
        matches!(self, WalError::Closed)
    }
}

pub type Result<T, E = WalError> = std::result::Result<T, E>;
