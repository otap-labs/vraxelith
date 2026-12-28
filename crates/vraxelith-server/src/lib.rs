//! Vraxelith server library (used by the `vraxelith` binary and integration tests).

pub mod auth;
pub mod config;
pub mod grpc;
pub mod http;
pub mod ingest_budget;
pub mod server;
pub mod state;

pub use config::Config;
pub use server::{ServerHandle, start};

/// Initialize structured logging.
pub fn init_logging(cfg: &config::LoggingSection) {
    use tracing_subscriber::EnvFilter;
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&cfg.filter));
    let b = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(true);
    let _ = if cfg.format == "json" {
        b.json().flatten_event(true).try_init()
    } else {
        b.try_init()
    };
}
