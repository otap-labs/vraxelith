//! Telemetry data model: Arrow schemas for logs, spans, and metric data
//! points, and deterministic conversion from OTLP export requests.

pub mod anyvalue;
pub mod convert;
pub mod schema;
pub mod synth;

pub use convert::{
    ConvertError, Converted, convert_logs, convert_metrics, convert_spans, hex_lower,
};

use arrow::datatypes::SchemaRef;

/// Version of the table schemas and the `series_id` definition.
///
/// Bump whenever a stored column is added, removed, retyped, or changes
/// meaning. Version history:
///
/// * 1: initial schema.
/// * 2: typed attributes (`*_types` columns, OTLP/JSON for nested values),
///   `body_type`, complete resource/scope columns (schema URLs, dropped
///   counts, scope attributes on every table), metric `metadata`, and
///   `series_id` v2 (typed; includes scope attributes, schema URLs,
///   temporality, and monotonicity).
pub const SCHEMA_VERSION: u32 = 2;

/// The three OpenTelemetry signals stored by the database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Signal {
    Logs,
    Traces,
    Metrics,
}

impl Signal {
    pub const ALL: [Signal; 3] = [Signal::Logs, Signal::Traces, Signal::Metrics];

    pub fn as_u8(self) -> u8 {
        match self {
            Signal::Logs => 1,
            Signal::Traces => 2,
            Signal::Metrics => 3,
        }
    }

    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            1 => Some(Signal::Logs),
            2 => Some(Signal::Traces),
            3 => Some(Signal::Metrics),
            _ => None,
        }
    }

    /// SQL table name exposed to queries.
    pub fn table_name(self) -> &'static str {
        match self {
            Signal::Logs => "logs",
            Signal::Traces => "spans",
            Signal::Metrics => "metrics",
        }
    }

    pub fn from_table_name(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|sig| sig.table_name() == s)
    }

    pub fn schema(self) -> SchemaRef {
        match self {
            Signal::Logs => schema::logs_schema(),
            Signal::Traces => schema::spans_schema(),
            Signal::Metrics => schema::metrics_schema(),
        }
    }

    /// Column holding the primary event time, used for time partitioning and pruning.
    pub fn time_column(self) -> &'static str {
        match self {
            Signal::Logs | Signal::Metrics => schema::col::TIMESTAMP,
            Signal::Traces => schema::col::START_TIME,
        }
    }

    /// Sort key applied when a segment is written. See ADR-0003.
    pub fn sort_columns(self) -> &'static [&'static str] {
        match self {
            Signal::Logs => &[schema::col::SERVICE_NAME, schema::col::TIMESTAMP],
            Signal::Traces => &[schema::col::TRACE_ID, schema::col::START_TIME],
            Signal::Metrics => &[
                schema::col::METRIC_NAME,
                schema::col::SERIES_ID,
                schema::col::TIMESTAMP,
            ],
        }
    }
}

impl std::fmt::Display for Signal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.table_name())
    }
}
