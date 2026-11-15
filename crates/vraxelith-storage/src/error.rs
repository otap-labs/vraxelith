use std::path::PathBuf;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("I/O error on {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(transparent)]
    Wal(#[from] vraxelith_wal::WalError),
    #[error("arrow error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),
    #[error("parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),
    #[error("data corruption: {0}")]
    Corruption(String),
    #[error("invalid request: {0}")]
    InvalidArgument(String),
    /// Ingestion is temporarily refused because buffered data exceeds the
    /// memory budget. Clients should retry with backoff.
    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),
    /// The engine stopped accepting writes after an unrecoverable I/O error.
    #[error("storage engine is read-only after a fatal error: {0}")]
    Fatal(String),
    #[error("storage engine is shutting down")]
    ShuttingDown,
    #[error("invalid configuration: {0}")]
    Config(String),
    /// The data directory was written with a table schema this build cannot
    /// read (see `vraxelith_model::SCHEMA_VERSION`).
    #[error("incompatible data directory: {0}")]
    IncompatibleSchema(String),
}

impl Error {
    pub(crate) fn io(path: impl Into<PathBuf>, source: std::io::Error) -> Self {
        Error::Io {
            path: path.into(),
            source,
        }
    }

    /// Whether the client may retry the same request later.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Error::ResourceExhausted(_) | Error::ShuttingDown)
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;
