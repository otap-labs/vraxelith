//! Arrow schemas for the three telemetry tables.
//!
//! See `docs/design/data-model.md` for the rationale behind each column.

use std::sync::{Arc, LazyLock};

use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef, TimeUnit};

pub const TS_TZ: &str = "UTC";

pub fn ts_type() -> DataType {
    DataType::Timestamp(TimeUnit::Nanosecond, Some(TS_TZ.into()))
}

/// `Map<Utf8, Utf8>` used for attributes. Field names match `MapBuilder` defaults.
pub fn attr_map_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::Utf8, true),
            ])),
            false,
        )),
        false,
    )
}

/// `Map<Utf8, UInt8>` holding the type code of every non-string attribute
/// value (see `crate::anyvalue`).
pub fn attr_type_map_type() -> DataType {
    DataType::Map(
        Arc::new(Field::new(
            "entries",
            DataType::Struct(Fields::from(vec![
                Field::new("keys", DataType::Utf8, false),
                Field::new("values", DataType::UInt8, true),
            ])),
            false,
        )),
        false,
    )
}

/// Name of the type-code column paired with an attribute column, e.g.
/// `attributes` -> `attribute_types`, `filtered_attributes` ->
/// `filtered_attribute_types`, `metadata` -> `metadata_types`.
pub fn types_column(attr_column: &str) -> String {
    match attr_column.strip_suffix("attributes") {
        Some(prefix) => format!("{prefix}attribute_types"),
        None => format!("{attr_column}_types"),
    }
}

fn attrs(name: &str) -> Field {
    Field::new(name, attr_map_type(), false)
}

/// An attribute column followed by its type-code column.
fn typed_attrs(name: &str) -> [Field; 2] {
    [
        attrs(name),
        Field::new(types_column(name), attr_type_map_type(), false),
    ]
}

/// Resource and instrumentation-scope columns, shared by all tables and
/// always last, in this order.
pub fn resource_scope_fields() -> Vec<Field> {
    let mut f = Vec::new();
    f.extend(typed_attrs("resource_attributes"));
    f.push(Field::new(
        "resource_dropped_attributes_count",
        DataType::UInt32,
        false,
    ));
    f.push(Field::new("resource_schema_url", DataType::Utf8, true));
    f.push(Field::new("scope_name", DataType::Utf8, true));
    f.push(Field::new("scope_version", DataType::Utf8, true));
    f.extend(typed_attrs("scope_attributes"));
    f.push(Field::new(
        "scope_dropped_attributes_count",
        DataType::UInt32,
        false,
    ));
    f.push(Field::new("scope_schema_url", DataType::Utf8, true));
    f
}

fn table(mut fields: Vec<Field>) -> SchemaRef {
    fields.extend(resource_scope_fields());
    Arc::new(Schema::new(fields))
}

fn list_of(item: DataType) -> DataType {
    DataType::List(Arc::new(Field::new("item", item, true)))
}

/// Column names shared by the storage and query layers.
pub mod col {
    pub const TIMESTAMP: &str = "timestamp";
    pub const OBSERVED_TIMESTAMP: &str = "observed_timestamp";
    pub const START_TIME: &str = "start_time";
    pub const END_TIME: &str = "end_time";
    pub const SERVICE_NAME: &str = "service_name";
    pub const TRACE_ID: &str = "trace_id";
    pub const SPAN_ID: &str = "span_id";
    pub const METRIC_NAME: &str = "metric_name";
    pub const SERIES_ID: &str = "series_id";
}

pub fn event_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("time", ts_type(), false),
        Field::new("name", DataType::Utf8, false),
        attrs("attributes"),
        Field::new("attribute_types", attr_type_map_type(), false),
        Field::new("dropped_attributes_count", DataType::UInt32, false),
    ])
}

pub fn link_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("trace_state", DataType::Utf8, true),
        attrs("attributes"),
        Field::new("attribute_types", attr_type_map_type(), false),
        Field::new("dropped_attributes_count", DataType::UInt32, false),
        Field::new("flags", DataType::UInt32, false),
    ])
}

pub fn exemplar_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("time", ts_type(), false),
        Field::new("value_double", DataType::Float64, true),
        Field::new("value_int", DataType::Int64, true),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        attrs("filtered_attributes"),
        Field::new("filtered_attribute_types", attr_type_map_type(), false),
    ])
}

pub fn quantile_struct_fields() -> Fields {
    Fields::from(vec![
        Field::new("quantile", DataType::Float64, false),
        Field::new("value", DataType::Float64, false),
    ])
}

static LOGS: LazyLock<SchemaRef> = LazyLock::new(|| {
    let mut f = vec![
        Field::new(col::TIMESTAMP, ts_type(), false),
        Field::new(col::OBSERVED_TIMESTAMP, ts_type(), false),
        Field::new(col::SERVICE_NAME, DataType::Utf8, true),
        Field::new("severity_number", DataType::Int32, false),
        Field::new("severity_text", DataType::Utf8, true),
        Field::new("body", DataType::Utf8, true),
        // `crate::anyvalue` type code of the body; 0 when there is no body.
        Field::new("body_type", DataType::UInt8, false),
        Field::new(col::TRACE_ID, DataType::Utf8, true),
        Field::new(col::SPAN_ID, DataType::Utf8, true),
        Field::new("flags", DataType::UInt32, false),
        Field::new("event_name", DataType::Utf8, true),
    ];
    f.extend(typed_attrs("attributes"));
    f.push(Field::new(
        "dropped_attributes_count",
        DataType::UInt32,
        false,
    ));
    table(f)
});

static SPANS: LazyLock<SchemaRef> = LazyLock::new(|| {
    let mut f = vec![
        Field::new(col::TRACE_ID, DataType::Utf8, false),
        Field::new(col::SPAN_ID, DataType::Utf8, false),
        Field::new("parent_span_id", DataType::Utf8, true),
        Field::new("trace_state", DataType::Utf8, true),
        Field::new("name", DataType::Utf8, false),
        Field::new("kind", DataType::Int32, false),
        Field::new(col::START_TIME, ts_type(), false),
        Field::new(col::END_TIME, ts_type(), false),
        Field::new("duration_ns", DataType::Int64, false),
        Field::new("status_code", DataType::Int32, false),
        Field::new("status_message", DataType::Utf8, true),
        Field::new(col::SERVICE_NAME, DataType::Utf8, true),
        Field::new("flags", DataType::UInt32, false),
    ];
    f.extend(typed_attrs("attributes"));
    f.extend([
        Field::new(
            "events",
            list_of(DataType::Struct(event_struct_fields())),
            false,
        ),
        Field::new(
            "links",
            list_of(DataType::Struct(link_struct_fields())),
            false,
        ),
        Field::new("dropped_attributes_count", DataType::UInt32, false),
        Field::new("dropped_events_count", DataType::UInt32, false),
        Field::new("dropped_links_count", DataType::UInt32, false),
    ]);
    table(f)
});

static METRICS: LazyLock<SchemaRef> = LazyLock::new(|| {
    let mut f = vec![
        Field::new(col::METRIC_NAME, DataType::Utf8, false),
        Field::new("metric_type", DataType::Utf8, false),
        Field::new("description", DataType::Utf8, true),
        Field::new("unit", DataType::Utf8, true),
    ];
    f.extend(typed_attrs("metadata"));
    f.extend([
        Field::new("temporality", DataType::Int32, false),
        Field::new("is_monotonic", DataType::Boolean, true),
        Field::new(col::SERVICE_NAME, DataType::Utf8, true),
        Field::new(col::SERIES_ID, DataType::UInt64, false),
        Field::new("start_timestamp", ts_type(), true),
        Field::new(col::TIMESTAMP, ts_type(), false),
        Field::new("value_double", DataType::Float64, true),
        Field::new("value_int", DataType::Int64, true),
        Field::new("count", DataType::UInt64, true),
        Field::new("sum", DataType::Float64, true),
        Field::new("min", DataType::Float64, true),
        Field::new("max", DataType::Float64, true),
        Field::new("bucket_counts", list_of(DataType::UInt64), true),
        Field::new("explicit_bounds", list_of(DataType::Float64), true),
        Field::new("exp_scale", DataType::Int32, true),
        Field::new("exp_zero_count", DataType::UInt64, true),
        Field::new("exp_zero_threshold", DataType::Float64, true),
        Field::new("exp_positive_offset", DataType::Int32, true),
        Field::new(
            "exp_positive_bucket_counts",
            list_of(DataType::UInt64),
            true,
        ),
        Field::new("exp_negative_offset", DataType::Int32, true),
        Field::new(
            "exp_negative_bucket_counts",
            list_of(DataType::UInt64),
            true,
        ),
        Field::new(
            "quantiles",
            list_of(DataType::Struct(quantile_struct_fields())),
            true,
        ),
        Field::new(
            "exemplars",
            list_of(DataType::Struct(exemplar_struct_fields())),
            false,
        ),
        Field::new("flags", DataType::UInt32, false),
    ]);
    f.extend(typed_attrs("attributes"));
    table(f)
});

pub fn logs_schema() -> SchemaRef {
    LOGS.clone()
}

pub fn spans_schema() -> SchemaRef {
    SPANS.clone()
}

pub fn metrics_schema() -> SchemaRef {
    METRICS.clone()
}
