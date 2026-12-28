//! Shared server state, ingestion entry point, and server-level metrics.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use parking_lot::Mutex;
use vraxelith_query::QueryEngine;
use vraxelith_storage::{Engine, Error as StorageError, IngestOutcome, OtlpRequest};

use crate::auth::{AuthError, Authenticator, Principal};
use crate::config::{Config, Role};
use crate::ingest_budget::{Charge, IngestBudget, Refused};

pub struct AppState {
    pub config: Config,
    pub engine: Arc<Engine>,
    pub query: QueryEngine,
    pub auth: Authenticator,
    /// In-flight OTLP requests, shared by both transports.
    pub ingest_budget: Arc<IngestBudget>,
    pub metrics: ServerMetrics,
    pub started: Instant,
}

/// Error classes shared by the gRPC and HTTP front ends.
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error(transparent)]
    Auth(#[from] AuthError),
    #[error("{0}")]
    InvalidArgument(String),
    /// Temporary overload; the client should retry with backoff.
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    Internal(String),
    #[error("{0}")]
    NotFound(String),
}

impl From<StorageError> for ApiError {
    fn from(e: StorageError) -> Self {
        match e {
            StorageError::InvalidArgument(m) => ApiError::InvalidArgument(m),
            // Writes are refused but nothing was acknowledged; clients should
            // retry (possibly against another replica, or after a restart).
            StorageError::ResourceExhausted(_)
            | StorageError::ShuttingDown
            | StorageError::Fatal(_) => ApiError::Unavailable(e.to_string()),
            other => ApiError::Internal(other.to_string()),
        }
    }
}

impl From<Refused> for ApiError {
    fn from(e: Refused) -> Self {
        ApiError::Unavailable(e.to_string())
    }
}

impl AppState {
    pub fn authorize(
        &self,
        authorization: Option<&str>,
        tenant: Option<&str>,
        role: Role,
    ) -> Result<Principal, ApiError> {
        self.auth
            .authorize(authorization, tenant, role)
            .map_err(|e| {
                self.metrics.inc("auth_failures_total", e.to_string());
                crate::audit!("authorize", None::<&Principal>, "denied", reason = %e, role = ?role);
                ApiError::Auth(e)
            })
    }

    /// Ingest a decoded request whose working set `charge` has reserved.
    /// The charge passes to storage at the memtable insert
    /// (`Engine::ingest_handoff`), or is released when ingestion ends
    /// earlier.
    pub async fn ingest(
        &self,
        p: &Principal,
        req: OtlpRequest,
        transport: &'static str,
        charge: Charge,
    ) -> Result<IngestOutcome, ApiError> {
        let signal = req.signal();
        let started = Instant::now();
        // Tests: hold a request here while it owns its full reservation. A
        // callback that blocks would strand the tasks queued on this worker
        // (its LIFO slot cannot be stolen), so hand them off first.
        #[cfg(feature = "failpoints")]
        {
            use tokio::runtime::{Handle, RuntimeFlavor};
            if Handle::current().runtime_flavor() == RuntimeFlavor::MultiThread {
                tokio::task::block_in_place(|| fail::fail_point!("ingest-transport-reserved"));
            } else {
                fail::fail_point!("ingest-transport-reserved");
            }
        }
        let r = self
            .engine
            .ingest_handoff(&p.tenant, req, move || drop(charge))
            .await;
        let code = match &r {
            Ok(_) => "ok",
            Err(e) if e.is_retryable() => "unavailable",
            Err(StorageError::InvalidArgument(_)) => "invalid",
            Err(_) => "error",
        };
        self.metrics.inc(
            "ingest_requests_total",
            format!("{transport},{signal},{code}"),
        );
        self.metrics.observe(
            "ingest_seconds",
            signal.to_string(),
            started.elapsed().as_secs_f64(),
        );
        if let Ok(o) = &r {
            self.metrics
                .add("ingest_rejected_rows_total", signal.to_string(), o.rejected);
        }
        Ok(r?)
    }
}

/// Minimal Prometheus-style metrics: labelled counters and latency summaries.
#[derive(Default)]
pub struct ServerMetrics {
    counters: Mutex<BTreeMap<(String, String), Arc<AtomicU64>>>,
    summaries: Mutex<BTreeMap<(String, String), (u64, f64)>>,
}

impl ServerMetrics {
    fn counter(&self, name: &str, labels: String) -> Arc<AtomicU64> {
        self.counters
            .lock()
            .entry((name.to_string(), labels))
            .or_default()
            .clone()
    }

    pub fn inc(&self, name: &str, labels: String) {
        self.add(name, labels, 1);
    }

    pub fn add(&self, name: &str, labels: String, n: u64) {
        self.counter(name, labels).fetch_add(n, Ordering::Relaxed);
    }

    pub fn observe(&self, name: &str, labels: String, v: f64) {
        let mut g = self.summaries.lock();
        let e = g.entry((name.to_string(), labels)).or_insert((0, 0.0));
        e.0 += 1;
        e.1 += v;
    }

    /// Render in the Prometheus text exposition format. `label_names` maps a
    /// metric name to the names of its comma-separated label values.
    pub fn render(&self, out: &mut String, label_names: &dyn Fn(&str) -> &'static [&'static str]) {
        use std::fmt::Write;
        let fmt_labels = |name: &str, values: &str| {
            let names = label_names(name);
            if names.is_empty() || values.is_empty() {
                return String::new();
            }
            let parts: Vec<String> = names
                .iter()
                .zip(values.split(','))
                .map(|(k, v)| format!("{k}=\"{}\"", v.replace('\\', "\\\\").replace('"', "\\\"")))
                .collect();
            format!("{{{}}}", parts.join(","))
        };
        let mut last = String::new();
        for ((name, labels), v) in self.counters.lock().iter() {
            if *name != last {
                let _ = writeln!(out, "# TYPE vraxelith_{name} counter");
                last = name.clone();
            }
            let _ = writeln!(
                out,
                "vraxelith_{name}{} {}",
                fmt_labels(name, labels),
                v.load(Ordering::Relaxed)
            );
        }
        last.clear();
        for ((name, labels), (count, sum)) in self.summaries.lock().iter() {
            if *name != last {
                let _ = writeln!(out, "# TYPE vraxelith_{name} summary");
                last = name.clone();
            }
            let l = fmt_labels(name, labels);
            let _ = writeln!(out, "vraxelith_{name}_count{l} {count}");
            let _ = writeln!(out, "vraxelith_{name}_sum{l} {sum}");
        }
    }
}

pub fn metric_label_names(name: &str) -> &'static [&'static str] {
    match name {
        "ingest_requests_total" => &["transport", "signal", "code"],
        "ingest_seconds" | "ingest_rejected_rows_total" => &["signal"],
        "auth_failures_total" => &["reason"],
        "http_requests_total" => &["route", "status"],
        "query_seconds" => &["kind"],
        _ => &[],
    }
}
