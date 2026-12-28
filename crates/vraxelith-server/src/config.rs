//! Server configuration (TOML), with validation.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;
use vraxelith_model::Signal;
use vraxelith_query::QueryConfig;
use vraxelith_storage::{EngineConfig, SyncPolicy};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub data_dir: PathBuf,
    #[serde(default)]
    pub server: ServerSection,
    #[serde(default)]
    pub tls: Option<TlsSection>,
    #[serde(default)]
    pub auth: AuthSection,
    #[serde(default)]
    pub storage: StorageSection,
    #[serde(default)]
    pub query: QuerySection,
    /// Retention per signal, e.g. `logs = "7d"`.
    #[serde(default)]
    pub retention: RetentionSection,
    #[serde(default)]
    pub logging: LoggingSection,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct ServerSection {
    pub grpc_addr: SocketAddr,
    pub http_addr: SocketAddr,
    /// Maximum size of a decoded OTLP request (gRPC message or HTTP body).
    pub max_request_bytes: usize,
    /// Server-wide budget for OTLP requests in flight, both transports and
    /// all signals (`crate::ingest_budget`). Default: 512 MiB, or the
    /// estimated working set of one `max_request_bytes` request if larger.
    pub ingest_memory_limit_bytes: Option<u64>,
    /// Directory that admin backups are written into.
    pub backup_dir: Option<PathBuf>,
    pub shutdown_grace: String,
}

impl Default for ServerSection {
    fn default() -> Self {
        Self {
            grpc_addr: "127.0.0.1:4317".parse().expect("valid addr"),
            http_addr: "127.0.0.1:4318".parse().expect("valid addr"),
            max_request_bytes: 32 << 20,
            ingest_memory_limit_bytes: None,
            backup_dir: None,
            shutdown_grace: "30s".into(),
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsSection {
    pub cert_path: PathBuf,
    pub key_path: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AuthMode {
    /// No authentication. The tenant comes from the `x-tenant-id` header
    /// (default `default`). For local development only.
    None,
    /// Bearer API keys; the tenant is bound to the key.
    #[default]
    ApiKey,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    Ingest,
    Query,
    Admin,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiKey {
    /// Human-readable id used in audit logs. Never the secret itself.
    pub id: String,
    /// Hex SHA-256 of the key. Preferred: the secret never appears in config.
    pub sha256: Option<String>,
    /// Name of an environment variable holding the plaintext key.
    pub from_env: Option<String>,
    pub tenant: String,
    pub roles: Vec<Role>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct AuthSection {
    pub mode: AuthMode,
    pub keys: Vec<ApiKey>,
}

impl Default for AuthSection {
    fn default() -> Self {
        Self {
            mode: AuthMode::ApiKey,
            keys: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WalSync {
    /// fsync before acknowledging (group commit). Survives power loss.
    Always,
    /// Acknowledge after write(2); a sync is initiated once
    /// `wal_sync_interval` has elapsed with writes unsynced (checked between
    /// batches). Survives process crashes; unsynced writes may be lost on OS
    /// crash/power loss (scheduling and I/O can extend that window past one
    /// interval).
    Interval,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct StorageSection {
    pub wal_sync: WalSync,
    pub wal_sync_interval: String,
    pub wal_segment_bytes: u64,
    pub memtable_flush_bytes: usize,
    pub memtable_max_age: String,
    pub memtable_hard_limit_bytes: usize,
    pub memtable_tenant_floor_bytes: Option<usize>,
    pub tenant_active_window: String,
    pub memtable_pressure_freeze_min_bytes: usize,
    pub partition_duration: String,
    pub zstd_level: i32,
    pub compaction: bool,
    pub compaction_min_segments: usize,
    pub compaction_max_input_bytes: u64,
    /// Return free allocator memory to the OS after compaction rounds that
    /// merged (Linux with glibc; ignored elsewhere).
    pub compaction_malloc_trim: bool,
    /// With `compaction_malloc_trim`: also trim when this long has passed
    /// since the last trim while a compaction round is merging (default
    /// "10s"). "off": trim only after rounds. Must be > 0.
    pub compaction_malloc_trim_fallback: String,
    pub maintenance_interval: String,
    /// Byte budget for flush and merge preparation; must hold the flush
    /// reserve (4 x (memtable_flush_bytes + max record bytes)) plus a
    /// minimum merge (compaction_max_input_bytes plus two 4K-row inputs).
    pub maintenance_memory_bytes: u64,
}

impl Default for StorageSection {
    fn default() -> Self {
        let e = EngineConfig::new("unused");
        Self {
            wal_sync: WalSync::Always,
            wal_sync_interval: "100ms".into(),
            wal_segment_bytes: e.wal_segment_bytes,
            memtable_flush_bytes: e.memtable_flush_bytes,
            memtable_max_age: "5m".into(),
            memtable_hard_limit_bytes: e.memtable_hard_limit_bytes,
            memtable_tenant_floor_bytes: e.memtable_tenant_floor_bytes,
            tenant_active_window: "60s".into(),
            memtable_pressure_freeze_min_bytes: e.memtable_pressure_freeze_min_bytes,
            partition_duration: "1h".into(),
            zstd_level: e.segment.zstd_level,
            compaction: true,
            compaction_min_segments: e.compaction.min_segments,
            compaction_max_input_bytes: e.compaction.max_input_bytes,
            compaction_malloc_trim: e.compaction.malloc_trim,
            compaction_malloc_trim_fallback: match e.compaction.malloc_trim_fallback {
                Some(d) => format!("{}s", d.as_secs()),
                None => "off".into(),
            },
            maintenance_interval: "1s".into(),
            maintenance_memory_bytes: e.maintenance_memory_bytes,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct QuerySection {
    pub memory_limit_bytes: usize,
    pub shared_memory_limit_bytes: usize,
    pub max_concurrent_queries: usize,
    pub timeout: String,
    pub max_result_rows: usize,
}

impl Default for QuerySection {
    fn default() -> Self {
        let q = QueryConfig::default();
        Self {
            memory_limit_bytes: q.memory_limit_bytes,
            shared_memory_limit_bytes: q.shared_memory_limit_bytes,
            max_concurrent_queries: q.max_concurrent_queries,
            timeout: "60s".into(),
            max_result_rows: q.max_result_rows,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionSection {
    pub logs: Option<String>,
    pub spans: Option<String>,
    pub metrics: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LoggingSection {
    /// `json` or `text`.
    pub format: String,
    /// `RUST_LOG`-style filter.
    pub filter: String,
}

impl Default for LoggingSection {
    fn default() -> Self {
        Self {
            format: "text".into(),
            filter: "info".into(),
        }
    }
}

/// Parse durations like `250ms`, `30s`, `5m`, `12h`, `7d`.
pub fn parse_duration(s: &str) -> Result<Duration, String> {
    let s = s.trim();
    let split = s
        .find(|c: char| !c.is_ascii_digit())
        .ok_or_else(|| format!("duration {s:?} has no unit"))?;
    let (num, unit) = s.split_at(split);
    let n: u64 = num.parse().map_err(|_| format!("invalid duration {s:?}"))?;
    let mult = match unit {
        "ms" => return Ok(Duration::from_millis(n)),
        "s" => 1,
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        _ => {
            return Err(format!(
                "unknown duration unit in {s:?} (use ms, s, m, h, d)"
            ));
        }
    };
    n.checked_mul(mult)
        .map(Duration::from_secs)
        .ok_or_else(|| format!("duration {s:?} overflows"))
}

impl Config {
    pub fn from_toml(text: &str) -> anyhow::Result<Self> {
        let c: Config = toml::from_str(text)?;
        c.validate()?;
        Ok(c)
    }

    pub fn load(path: &std::path::Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|e| anyhow::anyhow!("reading {}: {e}", path.display()))?;
        Self::from_toml(&text)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        use anyhow::{bail, ensure};
        let d = |s: &str| parse_duration(s).map_err(anyhow::Error::msg);
        d(&self.server.shutdown_grace)?;
        d(&self.storage.wal_sync_interval)?;
        d(&self.storage.memtable_max_age)?;
        ensure!(
            d(&self.storage.partition_duration)? >= Duration::from_secs(60),
            "partition_duration must be >= 1m"
        );
        ensure!(
            d(&self.storage.maintenance_interval)? >= Duration::from_millis(10),
            "maintenance_interval too small"
        );
        d(&self.query.timeout)?;
        for r in [
            &self.retention.logs,
            &self.retention.spans,
            &self.retention.metrics,
        ]
        .into_iter()
        .flatten()
        {
            ensure!(
                d(r)? >= Duration::from_secs(3600),
                "retention must be at least 1h"
            );
        }
        ensure!(
            self.server.max_request_bytes >= 1024,
            "max_request_bytes too small"
        );
        let one = crate::ingest_budget::max_charge(self.server.max_request_bytes as u64);
        if let Some(limit) = self.server.ingest_memory_limit_bytes {
            ensure!(
                limit >= one,
                "server.ingest_memory_limit_bytes ({limit}) must be at least {one}, the estimated \
                 working set of one max_request_bytes request; raise it or lower max_request_bytes"
            );
        }
        ensure!(
            self.query.max_concurrent_queries > 0,
            "max_concurrent_queries must be > 0"
        );
        ensure!(
            self.query.shared_memory_limit_bytes > 0,
            "query.shared_memory_limit_bytes must be > 0"
        );
        ensure!(
            matches!(self.logging.format.as_str(), "json" | "text"),
            "logging.format must be json or text"
        );
        if self.auth.mode == AuthMode::ApiKey {
            ensure!(
                !self.auth.keys.is_empty(),
                "auth.mode = api_key requires at least one [[auth.keys]] entry"
            );
        }
        let mut ids = std::collections::HashSet::new();
        for k in &self.auth.keys {
            ensure!(ids.insert(&k.id), "duplicate API key id {}", k.id);
            vraxelith_storage::validate_tenant(&k.tenant)
                .map_err(|e| anyhow::anyhow!("key {}: {e}", k.id))?;
            ensure!(!k.roles.is_empty(), "key {} has no roles", k.id);
            match (&k.sha256, &k.from_env) {
                (Some(h), None) => {
                    ensure!(
                        h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()),
                        "key {}: sha256 must be 64 hex chars",
                        k.id
                    )
                }
                (None, Some(_)) => {}
                _ => bail!("key {}: set exactly one of sha256 or from_env", k.id),
            }
        }
        self.engine_config()?.validate()?;
        Ok(())
    }

    /// The effective in-flight ingest budget (see `ServerSection`).
    pub fn ingest_memory_limit(&self) -> u64 {
        self.server.ingest_memory_limit_bytes.unwrap_or_else(|| {
            crate::ingest_budget::DEFAULT_LIMIT_BYTES.max(crate::ingest_budget::max_charge(
                self.server.max_request_bytes as u64,
            ))
        })
    }

    pub fn engine_config(&self) -> anyhow::Result<EngineConfig> {
        let d = |s: &str| parse_duration(s).map_err(anyhow::Error::msg);
        let s = &self.storage;
        let mut e = EngineConfig::new(&self.data_dir);
        e.wal_sync = match s.wal_sync {
            WalSync::Always => SyncPolicy::Always,
            WalSync::Interval => SyncPolicy::Interval(d(&s.wal_sync_interval)?),
        };
        e.wal_segment_bytes = s.wal_segment_bytes;
        // A WAL record holds one encoded request plus a small header.
        e.max_record_bytes = self.server.max_request_bytes + 4096;
        e.memtable_flush_bytes = s.memtable_flush_bytes;
        e.memtable_max_age = d(&s.memtable_max_age)?;
        e.memtable_hard_limit_bytes = s.memtable_hard_limit_bytes;
        e.memtable_tenant_floor_bytes = s.memtable_tenant_floor_bytes;
        e.tenant_active_window = d(&s.tenant_active_window)?;
        e.memtable_pressure_freeze_min_bytes = s.memtable_pressure_freeze_min_bytes;
        e.partition_duration = d(&s.partition_duration)?;
        e.segment.zstd_level = s.zstd_level;
        e.compaction.enabled = s.compaction;
        e.compaction.min_segments = s.compaction_min_segments;
        e.compaction.max_input_bytes = s.compaction_max_input_bytes;
        e.compaction.malloc_trim = s.compaction_malloc_trim;
        e.compaction.malloc_trim_fallback = match s.compaction_malloc_trim_fallback.trim() {
            "off" => None,
            v => match d(v)? {
                z if z.is_zero() => anyhow::bail!(
                    "storage.compaction_malloc_trim_fallback must be > 0 \
                     (\"off\": trim only after compaction rounds)"
                ),
                v => Some(v),
            },
        };
        e.maintenance_memory_bytes = s.maintenance_memory_bytes;
        let mut retention = HashMap::new();
        for (sig, v) in [
            (Signal::Logs, &self.retention.logs),
            (Signal::Traces, &self.retention.spans),
            (Signal::Metrics, &self.retention.metrics),
        ] {
            if let Some(v) = v {
                retention.insert(sig, d(v)?);
            }
        }
        e.retention = retention;
        Ok(e)
    }

    pub fn query_config(&self) -> anyhow::Result<QueryConfig> {
        Ok(QueryConfig {
            memory_limit_bytes: self.query.memory_limit_bytes,
            shared_memory_limit_bytes: self.query.shared_memory_limit_bytes,
            max_concurrent_queries: self.query.max_concurrent_queries,
            timeout: parse_duration(&self.query.timeout).map_err(anyhow::Error::msg)?,
            max_result_rows: self.query.max_result_rows,
            ..QueryConfig::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(parse_duration("250ms").unwrap(), Duration::from_millis(250));
        assert_eq!(
            parse_duration("7d").unwrap(),
            Duration::from_secs(7 * 86_400)
        );
        assert!(parse_duration("7").is_err());
        assert!(parse_duration("7w").is_err());
        assert!(parse_duration("99999999999999999999d").is_err());
    }

    #[test]
    fn minimal_and_invalid_configs() {
        let ok = r#"
            data_dir = "/tmp/x"
            [auth]
            mode = "none"
        "#;
        Config::from_toml(ok).unwrap();
        assert!(
            Config::from_toml(&format!("{ok}\n[query]\nshared_memory_limit_bytes = 0")).is_err()
        );
        for bad in [
            "data_dir = \"/x\"\n[auth]\nmode = \"api_key\"\n",
            "data_dir = \"/x\"\nunknown = 1\n[auth]\nmode = \"none\"\n",
            "data_dir = \"/x\"\n[auth]\nmode = \"none\"\n[retention]\nlogs = \"5m\"\n",
            "data_dir = \"/x\"\n[auth]\nmode = \"none\"\n[storage]\nzstd_level = 40\n",
            "data_dir = \"/x\"\n[[auth.keys]]\nid = \"a\"\ntenant = \"t\"\nroles = [\"ingest\"]\n",
            "data_dir = \"/x\"\n[[auth.keys]]\nid = \"a\"\ntenant = \"../t\"\nroles = [\"ingest\"]\nfrom_env = \"K\"\n",
        ] {
            assert!(Config::from_toml(bad).is_err(), "should reject:\n{bad}");
        }
    }

    fn storage(extra: &str) -> anyhow::Result<EngineConfig> {
        Config::from_toml(&format!(
            "data_dir = \"/tmp/x\"\n[auth]\nmode = \"none\"\n[storage]\n{extra}\n"
        ))?
        .engine_config()
    }

    /// The fallback trim is on by default, at the embedded engine's default
    /// interval; "off" keeps round-end trims only; zero is rejected; the
    /// master switch stays independent.
    #[test]
    fn malloc_trim_fallback_settings() {
        let embedded = EngineConfig::new("/tmp/x").compaction;
        assert!(embedded.malloc_trim);
        assert_eq!(embedded.malloc_trim_fallback, Some(Duration::from_secs(10)));
        assert_eq!(
            StorageSection::default().compaction_malloc_trim_fallback,
            "10s"
        );
        let c = storage("").unwrap().compaction;
        assert!(c.malloc_trim);
        assert_eq!(c.malloc_trim_fallback, embedded.malloc_trim_fallback);
        let c = storage("compaction_malloc_trim_fallback = \"off\"")
            .unwrap()
            .compaction;
        assert!(c.malloc_trim, "round-end trims stay on");
        assert_eq!(c.malloc_trim_fallback, None);
        let c = storage("compaction_malloc_trim_fallback = \"30s\"")
            .unwrap()
            .compaction;
        assert_eq!(c.malloc_trim_fallback, Some(Duration::from_secs(30)));
        let c = storage("compaction_malloc_trim = false")
            .unwrap()
            .compaction;
        assert!(!c.malloc_trim, "the master switch disables both trims");
        for bad in ["\"0s\"", "\"0ms\"", "\"10\"", "\"never\"", "10"] {
            let r = storage(&format!("compaction_malloc_trim_fallback = {bad}"));
            assert!(r.is_err(), "should reject {bad}");
        }
    }
}
