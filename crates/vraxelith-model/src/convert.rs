//! Conversion from OTLP export requests into Arrow record batches.
//!
//! Each `convert_*` function validates every record, appends valid ones to a
//! batch, and counts the rest as rejected (reported to clients through OTLP
//! partial success). Conversion is deterministic given `(request, ingest_ns)`,
//! which lets WAL replay reproduce exactly the rows that were acknowledged.

use std::sync::Arc;

use arrow::array::{
    ArrayBuilder, ArrayRef, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, ListArray,
    ListBuilder, MapBuilder, PrimitiveArray, RecordBatch, StringBuilder, StructArray,
    TimestampNanosecondBuilder, UInt8Builder, UInt32Builder, UInt64Builder,
};
use arrow::buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Fields, TimestampNanosecondType};
use arrow::error::ArrowError;
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{InstrumentationScope, KeyValue, any_value::Value};
use opentelemetry_proto::tonic::metrics::v1::{
    Exemplar, exemplar, metric::Data, number_data_point, summary_data_point::ValueAtQuantile,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use xxhash_rust::xxh3::Xxh3;

use crate::anyvalue::{TYPE_EMPTY, TYPE_STRING, hash_attr_set, render_any_value, value_type};
use crate::schema::{
    TS_TZ, event_struct_fields, exemplar_struct_fields, link_struct_fields, logs_schema,
    metrics_schema, quantile_struct_fields, spans_schema,
};

#[derive(Debug, thiserror::Error)]
pub enum ConvertError {
    #[error("arrow error: {0}")]
    Arrow(#[from] ArrowError),
}

/// Result of converting one export request.
#[derive(Debug)]
pub struct Converted {
    pub batch: RecordBatch,
    /// Number of rejected records (log records, spans, or data points).
    pub rejected: u64,
    /// Description of the first rejection, for the OTLP partial-success message.
    pub first_error: Option<String>,
}

impl Converted {
    pub fn accepted(&self) -> u64 {
        self.batch.num_rows() as u64
    }
}

#[derive(Default)]
struct Rejections {
    count: u64,
    first: Option<String>,
}

impl Rejections {
    fn reject(&mut self, msg: impl FnOnce() -> String) {
        self.count += 1;
        if self.first.is_none() {
            self.first = Some(msg());
        }
    }
}

const HEX: &[u8; 16] = b"0123456789abcdef";

pub fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0xf) as usize] as char);
    }
    s
}

fn ts(ns: u64) -> Option<i64> {
    i64::try_from(ns).ok()
}

fn service_name(resource: Option<&Resource>) -> Option<&str> {
    resource?
        .attributes
        .iter()
        .find(|kv| kv.key == "service.name")
        .and_then(|kv| match &kv.value {
            Some(v) => match &v.value {
                Some(Value::StringValue(s)) => Some(s.as_str()),
                _ => None,
            },
            None => None,
        })
}

fn non_empty(s: &str) -> Option<&str> {
    if s.is_empty() { None } else { Some(s) }
}

/// Builder for an attribute column and its type-code column
/// (`Map<Utf8, Utf8>` + `Map<Utf8, UInt8>`, see `crate::anyvalue`).
struct AttrMap {
    vals: MapBuilder<StringBuilder, StringBuilder>,
    types: MapBuilder<StringBuilder, UInt8Builder>,
    scratch: String,
}

impl AttrMap {
    fn new() -> Self {
        Self {
            vals: MapBuilder::new(None, StringBuilder::new(), StringBuilder::new()),
            types: MapBuilder::new(None, StringBuilder::new(), UInt8Builder::new()),
            scratch: String::new(),
        }
    }

    fn append(&mut self, kvs: &[KeyValue]) -> Result<(), ArrowError> {
        for kv in kvs {
            self.vals.keys().append_value(&kv.key);
            let t = value_type(kv.value.as_ref());
            match &kv.value {
                Some(v) if t != TYPE_EMPTY => {
                    self.scratch.clear();
                    render_any_value(v, &mut self.scratch);
                    self.vals.values().append_value(&self.scratch);
                }
                _ => self.vals.values().append_null(),
            }
            if t != TYPE_EMPTY && t != TYPE_STRING {
                self.types.keys().append_value(&kv.key);
                self.types.values().append_value(t);
            }
        }
        self.vals.append(true)?;
        self.types.append(true)
    }

    /// The attribute column followed by its type-code column.
    fn finish(&mut self) -> [ArrayRef; 2] {
        [Arc::new(self.vals.finish()), Arc::new(self.types.finish())]
    }
}

/// Resource and scope of the records being converted.
struct ResScope<'a> {
    attributes: &'a [KeyValue],
    dropped_attributes_count: u32,
    schema_url: Option<&'a str>,
    scope: ScopeInfo<'a>,
    scope_schema_url: Option<&'a str>,
}

impl<'a> ResScope<'a> {
    fn new(
        resource: Option<&'a Resource>,
        resource_schema_url: &'a str,
        scope: Option<&'a InstrumentationScope>,
        scope_schema_url: &'a str,
    ) -> Self {
        Self {
            attributes: resource.map(|r| r.attributes.as_slice()).unwrap_or(&[]),
            dropped_attributes_count: resource.map_or(0, |r| r.dropped_attributes_count),
            schema_url: non_empty(resource_schema_url),
            scope: scope_info(scope),
            scope_schema_url: non_empty(scope_schema_url),
        }
    }
}

/// Builders for `schema::resource_scope_fields`.
struct ResScopeCols {
    res_attrs: AttrMap,
    res_dropped: UInt32Builder,
    res_schema_url: StringBuilder,
    scope_name: StringBuilder,
    scope_version: StringBuilder,
    scope_attrs: AttrMap,
    scope_dropped: UInt32Builder,
    scope_schema_url: StringBuilder,
}

impl ResScopeCols {
    fn new() -> Self {
        Self {
            res_attrs: AttrMap::new(),
            res_dropped: UInt32Builder::new(),
            res_schema_url: StringBuilder::new(),
            scope_name: StringBuilder::new(),
            scope_version: StringBuilder::new(),
            scope_attrs: AttrMap::new(),
            scope_dropped: UInt32Builder::new(),
            scope_schema_url: StringBuilder::new(),
        }
    }

    fn append(&mut self, rs: &ResScope<'_>) -> Result<(), ArrowError> {
        self.res_attrs.append(rs.attributes)?;
        self.res_dropped.append_value(rs.dropped_attributes_count);
        self.res_schema_url.append_option(rs.schema_url);
        self.scope_name.append_option(rs.scope.name);
        self.scope_version.append_option(rs.scope.version);
        self.scope_attrs.append(rs.scope.attributes)?;
        self.scope_dropped
            .append_value(rs.scope.dropped_attributes_count);
        self.scope_schema_url.append_option(rs.scope_schema_url);
        Ok(())
    }

    fn finish_into(mut self, cols: &mut Vec<ArrayRef>) {
        cols.extend(self.res_attrs.finish());
        cols.push(Arc::new(self.res_dropped.finish()));
        cols.push(Arc::new(self.res_schema_url.finish()));
        cols.push(Arc::new(self.scope_name.finish()));
        cols.push(Arc::new(self.scope_version.finish()));
        cols.extend(self.scope_attrs.finish());
        cols.push(Arc::new(self.scope_dropped.finish()));
        cols.push(Arc::new(self.scope_schema_url.finish()));
    }
}

/// Build the output batch with buffers shrunk to their used size. Builders
/// pre-allocate for ~1024 values, so without this a small request would pin
/// tens of times its real size in the memtable (and in its accounting).
fn batch(
    schema: arrow::datatypes::SchemaRef,
    mut cols: Vec<ArrayRef>,
) -> Result<RecordBatch, ArrowError> {
    for c in &mut cols {
        <ArrayRef as arrow::array::Array>::shrink_to_fit(c);
    }
    RecordBatch::try_new(schema, cols)
}

fn ts_builder() -> TimestampNanosecondBuilder {
    TimestampNanosecondBuilder::new().with_timezone(TS_TZ)
}

fn ts_array(v: Vec<i64>) -> PrimitiveArray<TimestampNanosecondType> {
    PrimitiveArray::<TimestampNanosecondType>::new(ScalarBuffer::from(v), None).with_timezone(TS_TZ)
}

fn list_of_struct(
    fields: Fields,
    children: Vec<ArrayRef>,
    offsets: Vec<i32>,
) -> Result<ListArray, ArrowError> {
    let values = StructArray::try_new(fields.clone(), children, None)?;
    let item = Arc::new(Field::new("item", DataType::Struct(fields), true));
    ListArray::try_new(
        item,
        OffsetBuffer::new(ScalarBuffer::from(offsets)),
        Arc::new(values),
        None,
    )
}

struct ScopeInfo<'a> {
    name: Option<&'a str>,
    version: Option<&'a str>,
    attributes: &'a [KeyValue],
    dropped_attributes_count: u32,
}

fn scope_info(s: Option<&InstrumentationScope>) -> ScopeInfo<'_> {
    match s {
        Some(s) => ScopeInfo {
            name: non_empty(&s.name),
            version: non_empty(&s.version),
            attributes: &s.attributes,
            dropped_attributes_count: s.dropped_attributes_count,
        },
        None => ScopeInfo {
            name: None,
            version: None,
            attributes: &[],
            dropped_attributes_count: 0,
        },
    }
}

// ---------------------------------------------------------------------------
// Logs
// ---------------------------------------------------------------------------

pub fn convert_logs(
    req: &ExportLogsServiceRequest,
    ingest_ns: i64,
) -> Result<Converted, ConvertError> {
    let mut rej = Rejections::default();
    let mut timestamp = ts_builder();
    let mut observed = ts_builder();
    let mut service = StringBuilder::new();
    let mut sev_num = Int32Builder::new();
    let mut sev_text = StringBuilder::new();
    let mut body = StringBuilder::new();
    let mut body_type = UInt8Builder::new();
    let mut trace_id = StringBuilder::new();
    let mut span_id = StringBuilder::new();
    let mut flags = UInt32Builder::new();
    let mut event_name = StringBuilder::new();
    let mut attrs = AttrMap::new();
    let mut dropped = UInt32Builder::new();
    let mut rs_cols = ResScopeCols::new();
    let mut scratch = String::new();

    for rl in &req.resource_logs {
        let resource = rl.resource.as_ref();
        let svc = service_name(resource);
        for sl in &rl.scope_logs {
            let rs = ResScope::new(resource, &rl.schema_url, sl.scope.as_ref(), &sl.schema_url);
            for lr in &sl.log_records {
                if !(lr.trace_id.is_empty() || lr.trace_id.len() == 16) {
                    rej.reject(|| {
                        format!(
                            "log record trace_id has invalid length {}",
                            lr.trace_id.len()
                        )
                    });
                    continue;
                }
                if !(lr.span_id.is_empty() || lr.span_id.len() == 8) {
                    rej.reject(|| {
                        format!("log record span_id has invalid length {}", lr.span_id.len())
                    });
                    continue;
                }
                let (Some(t), Some(o)) = (ts(lr.time_unix_nano), ts(lr.observed_time_unix_nano))
                else {
                    rej.reject(|| "log record timestamp out of range".into());
                    continue;
                };
                let obs = if o != 0 { o } else { ingest_ns };
                let time = if t != 0 { t } else { obs };
                timestamp.append_value(time);
                observed.append_value(obs);
                service.append_option(svc);
                sev_num.append_value(lr.severity_number);
                sev_text.append_option(non_empty(&lr.severity_text));
                let bt = value_type(lr.body.as_ref());
                match &lr.body {
                    Some(b) if bt != TYPE_EMPTY => {
                        scratch.clear();
                        render_any_value(b, &mut scratch);
                        body.append_value(&scratch);
                    }
                    _ => body.append_null(),
                }
                body_type.append_value(bt);
                if lr.trace_id.is_empty() || lr.trace_id.iter().all(|&b| b == 0) {
                    trace_id.append_null();
                } else {
                    trace_id.append_value(hex_lower(&lr.trace_id));
                }
                if lr.span_id.is_empty() || lr.span_id.iter().all(|&b| b == 0) {
                    span_id.append_null();
                } else {
                    span_id.append_value(hex_lower(&lr.span_id));
                }
                flags.append_value(lr.flags);
                event_name.append_option(non_empty(&lr.event_name));
                attrs.append(&lr.attributes)?;
                dropped.append_value(lr.dropped_attributes_count);
                rs_cols.append(&rs)?;
            }
        }
    }

    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(timestamp.finish()),
        Arc::new(observed.finish()),
        Arc::new(service.finish()),
        Arc::new(sev_num.finish()),
        Arc::new(sev_text.finish()),
        Arc::new(body.finish()),
        Arc::new(body_type.finish()),
        Arc::new(trace_id.finish()),
        Arc::new(span_id.finish()),
        Arc::new(flags.finish()),
        Arc::new(event_name.finish()),
    ];
    cols.extend(attrs.finish());
    cols.push(Arc::new(dropped.finish()));
    rs_cols.finish_into(&mut cols);
    Ok(Converted {
        batch: batch(logs_schema(), cols)?,
        rejected: rej.count,
        first_error: rej.first,
    })
}

// ---------------------------------------------------------------------------
// Traces
// ---------------------------------------------------------------------------

fn valid_id(id: &[u8], len: usize) -> bool {
    id.len() == len && id.iter().any(|&b| b != 0)
}

pub fn convert_spans(
    req: &ExportTraceServiceRequest,
    _ingest_ns: i64,
) -> Result<Converted, ConvertError> {
    let mut rej = Rejections::default();
    let mut trace_id = StringBuilder::new();
    let mut span_id = StringBuilder::new();
    let mut parent = StringBuilder::new();
    let mut trace_state = StringBuilder::new();
    let mut name = StringBuilder::new();
    let mut kind = Int32Builder::new();
    let mut start = ts_builder();
    let mut end = ts_builder();
    let mut duration = Int64Builder::new();
    let mut status_code = Int32Builder::new();
    let mut status_msg = StringBuilder::new();
    let mut service = StringBuilder::new();
    let mut flags = UInt32Builder::new();
    let mut attrs = AttrMap::new();
    let mut rs_cols = ResScopeCols::new();
    let mut dropped_attrs = UInt32Builder::new();
    let mut dropped_events = UInt32Builder::new();
    let mut dropped_links = UInt32Builder::new();

    // Flattened children of the `events` list.
    let mut ev_off = vec![0i32];
    let mut ev_time = Vec::new();
    let mut ev_name = StringBuilder::new();
    let mut ev_attrs = AttrMap::new();
    let mut ev_dropped = UInt32Builder::new();
    // Flattened children of the `links` list.
    let mut ln_off = vec![0i32];
    let mut ln_trace = StringBuilder::new();
    let mut ln_span = StringBuilder::new();
    let mut ln_state = StringBuilder::new();
    let mut ln_attrs = AttrMap::new();
    let mut ln_dropped = UInt32Builder::new();
    let mut ln_flags = UInt32Builder::new();

    for rsp in &req.resource_spans {
        let resource = rsp.resource.as_ref();
        let svc = service_name(resource);
        for ss in &rsp.scope_spans {
            let rs = ResScope::new(resource, &rsp.schema_url, ss.scope.as_ref(), &ss.schema_url);
            'span: for sp in &ss.spans {
                if !valid_id(&sp.trace_id, 16) {
                    rej.reject(|| "span has invalid trace_id (must be 16 non-zero bytes)".into());
                    continue;
                }
                if !valid_id(&sp.span_id, 8) {
                    rej.reject(|| "span has invalid span_id (must be 8 non-zero bytes)".into());
                    continue;
                }
                if !(sp.parent_span_id.is_empty() || sp.parent_span_id.len() == 8) {
                    rej.reject(|| "span has invalid parent_span_id length".into());
                    continue;
                }
                let (Some(st), Some(et)) = (ts(sp.start_time_unix_nano), ts(sp.end_time_unix_nano))
                else {
                    rej.reject(|| "span timestamp out of range".into());
                    continue;
                };
                let mut ev_times = Vec::with_capacity(sp.events.len());
                for e in &sp.events {
                    match ts(e.time_unix_nano) {
                        Some(t) => ev_times.push(t),
                        None => {
                            rej.reject(|| "span event timestamp out of range".into());
                            continue 'span;
                        }
                    }
                }
                for l in &sp.links {
                    if !valid_id(&l.trace_id, 16) || !valid_id(&l.span_id, 8) {
                        rej.reject(|| "span link has invalid trace_id or span_id".into());
                        continue 'span;
                    }
                }

                trace_id.append_value(hex_lower(&sp.trace_id));
                span_id.append_value(hex_lower(&sp.span_id));
                if valid_id(&sp.parent_span_id, 8) {
                    parent.append_value(hex_lower(&sp.parent_span_id));
                } else {
                    parent.append_null();
                }
                trace_state.append_option(non_empty(&sp.trace_state));
                name.append_value(&sp.name);
                kind.append_value(sp.kind);
                start.append_value(st);
                end.append_value(et);
                duration.append_value(et.saturating_sub(st));
                let (code, msg) = sp
                    .status
                    .as_ref()
                    .map(|s| (s.code, s.message.as_str()))
                    .unwrap_or((0, ""));
                status_code.append_value(code);
                status_msg.append_option(non_empty(msg));
                service.append_option(svc);
                flags.append_value(sp.flags);
                attrs.append(&sp.attributes)?;
                rs_cols.append(&rs)?;
                dropped_attrs.append_value(sp.dropped_attributes_count);
                dropped_events.append_value(sp.dropped_events_count);
                dropped_links.append_value(sp.dropped_links_count);

                for (e, t) in sp.events.iter().zip(ev_times) {
                    ev_time.push(t);
                    ev_name.append_value(&e.name);
                    ev_attrs.append(&e.attributes)?;
                    ev_dropped.append_value(e.dropped_attributes_count);
                }
                ev_off.push(ev_time.len() as i32);
                for l in &sp.links {
                    ln_trace.append_value(hex_lower(&l.trace_id));
                    ln_span.append_value(hex_lower(&l.span_id));
                    ln_state.append_option(non_empty(&l.trace_state));
                    ln_attrs.append(&l.attributes)?;
                    ln_dropped.append_value(l.dropped_attributes_count);
                    ln_flags.append_value(l.flags);
                }
                ln_off.push(ln_trace.len() as i32);
            }
        }
    }

    let mut ev_cols: Vec<ArrayRef> = vec![Arc::new(ts_array(ev_time)), Arc::new(ev_name.finish())];
    ev_cols.extend(ev_attrs.finish());
    ev_cols.push(Arc::new(ev_dropped.finish()));
    let events = list_of_struct(event_struct_fields(), ev_cols, ev_off)?;
    let mut ln_cols: Vec<ArrayRef> = vec![
        Arc::new(ln_trace.finish()),
        Arc::new(ln_span.finish()),
        Arc::new(ln_state.finish()),
    ];
    ln_cols.extend(ln_attrs.finish());
    ln_cols.push(Arc::new(ln_dropped.finish()));
    ln_cols.push(Arc::new(ln_flags.finish()));
    let links = list_of_struct(link_struct_fields(), ln_cols, ln_off)?;

    let mut cols: Vec<ArrayRef> = vec![
        Arc::new(trace_id.finish()),
        Arc::new(span_id.finish()),
        Arc::new(parent.finish()),
        Arc::new(trace_state.finish()),
        Arc::new(name.finish()),
        Arc::new(kind.finish()),
        Arc::new(start.finish()),
        Arc::new(end.finish()),
        Arc::new(duration.finish()),
        Arc::new(status_code.finish()),
        Arc::new(status_msg.finish()),
        Arc::new(service.finish()),
        Arc::new(flags.finish()),
    ];
    cols.extend(attrs.finish());
    cols.extend([
        Arc::new(events) as ArrayRef,
        Arc::new(links),
        Arc::new(dropped_attrs.finish()),
        Arc::new(dropped_events.finish()),
        Arc::new(dropped_links.finish()),
    ]);
    rs_cols.finish_into(&mut cols);
    Ok(Converted {
        batch: batch(spans_schema(), cols)?,
        rejected: rej.count,
        first_error: rej.first,
    })
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

fn hash_str(h: &mut Xxh3, s: &str) {
    h.update(&(s.len() as u64).to_le_bytes());
    h.update(s.as_bytes());
}

/// `DataPointFlags.DATA_POINT_FLAGS_NO_RECORDED_VALUE_MASK`.
const FLAG_NO_RECORDED_VALUE: u32 = 1;

/// Identity of a metric stream without its point attributes (`series_id`
/// v2, see `SCHEMA_VERSION`): resource (attributes, schema URL), scope (name,
/// version, attributes, schema URL), metric name, point type, unit,
/// temporality, and monotonicity. Attribute sets are hashed as typed,
/// unordered sets. Every input is also stored in its own column, so
/// colliding ids can be told apart by grouping on those columns.
fn series_base_hash(
    rs: &ResScope<'_>,
    name: &str,
    mtype: &str,
    unit: &str,
    temporality: i32,
    is_monotonic: Option<bool>,
) -> Xxh3 {
    let mut h = Xxh3::new();
    hash_str(&mut h, "vraxelith.series_id.v2");
    hash_attr_set(&mut h, rs.attributes);
    hash_str(&mut h, rs.schema_url.unwrap_or(""));
    hash_str(&mut h, rs.scope.name.unwrap_or(""));
    hash_str(&mut h, rs.scope.version.unwrap_or(""));
    hash_attr_set(&mut h, rs.scope.attributes);
    hash_str(&mut h, rs.scope_schema_url.unwrap_or(""));
    hash_str(&mut h, name);
    hash_str(&mut h, mtype);
    hash_str(&mut h, unit);
    h.update(&temporality.to_le_bytes());
    h.update(&[match is_monotonic {
        None => 0,
        Some(false) => 1,
        Some(true) => 2,
    }]);
    h
}

#[derive(Default)]
struct ExpBuckets<'a> {
    scale: i32,
    zero_count: u64,
    zero_threshold: f64,
    pos_offset: i32,
    pos: &'a [u64],
    neg_offset: i32,
    neg: &'a [u64],
}

#[derive(Default)]
struct Point<'a> {
    start_ns: u64,
    time_ns: u64,
    attrs: &'a [KeyValue],
    flags: u32,
    value_double: Option<f64>,
    value_int: Option<i64>,
    count: Option<u64>,
    sum: Option<f64>,
    min: Option<f64>,
    max: Option<f64>,
    bucket_counts: Option<&'a [u64]>,
    explicit_bounds: Option<&'a [f64]>,
    exp: Option<ExpBuckets<'a>>,
    quantiles: Option<&'a [ValueAtQuantile]>,
    exemplars: &'a [Exemplar],
}

impl<'a> Point<'a> {
    /// A point flagged "no recorded value": identity and time only.
    fn no_value(
        start_ns: u64,
        time_ns: u64,
        attrs: &'a [KeyValue],
        flags: u32,
        exemplars: &'a [Exemplar],
    ) -> Self {
        Self {
            start_ns,
            time_ns,
            attrs,
            flags,
            exemplars,
            ..Default::default()
        }
    }
}

struct MetricCtx<'a> {
    name: &'a str,
    mtype: &'static str,
    description: Option<&'a str>,
    unit: Option<&'a str>,
    metadata: &'a [KeyValue],
    temporality: i32,
    is_monotonic: Option<bool>,
    service: Option<&'a str>,
    base_hash: Xxh3,
    rs: &'a ResScope<'a>,
}

struct MetricsBuilder {
    rej: Rejections,
    name: StringBuilder,
    mtype: StringBuilder,
    description: StringBuilder,
    unit: StringBuilder,
    metadata: AttrMap,
    temporality: Int32Builder,
    is_monotonic: BooleanBuilder,
    service: StringBuilder,
    series_id: UInt64Builder,
    start: TimestampNanosecondBuilder,
    time: TimestampNanosecondBuilder,
    value_double: Float64Builder,
    value_int: Int64Builder,
    count: UInt64Builder,
    sum: Float64Builder,
    min: Float64Builder,
    max: Float64Builder,
    bucket_counts: ListBuilder<UInt64Builder>,
    explicit_bounds: ListBuilder<Float64Builder>,
    exp_scale: Int32Builder,
    exp_zero_count: UInt64Builder,
    exp_zero_threshold: Float64Builder,
    exp_pos_offset: Int32Builder,
    exp_pos: ListBuilder<UInt64Builder>,
    exp_neg_offset: Int32Builder,
    exp_neg: ListBuilder<UInt64Builder>,
    q_off: Vec<i32>,
    q_valid: Vec<bool>,
    q_quantile: Float64Builder,
    q_value: Float64Builder,
    ex_off: Vec<i32>,
    ex_time: Vec<i64>,
    ex_double: Float64Builder,
    ex_int: Int64Builder,
    ex_trace: StringBuilder,
    ex_span: StringBuilder,
    ex_attrs: AttrMap,
    flags: UInt32Builder,
    attrs: AttrMap,
    rs_cols: ResScopeCols,
}

impl MetricsBuilder {
    fn new() -> Self {
        Self {
            rej: Rejections::default(),
            name: StringBuilder::new(),
            mtype: StringBuilder::new(),
            description: StringBuilder::new(),
            unit: StringBuilder::new(),
            metadata: AttrMap::new(),
            temporality: Int32Builder::new(),
            is_monotonic: BooleanBuilder::new(),
            service: StringBuilder::new(),
            series_id: UInt64Builder::new(),
            start: ts_builder(),
            time: ts_builder(),
            value_double: Float64Builder::new(),
            value_int: Int64Builder::new(),
            count: UInt64Builder::new(),
            sum: Float64Builder::new(),
            min: Float64Builder::new(),
            max: Float64Builder::new(),
            bucket_counts: ListBuilder::new(UInt64Builder::new()),
            explicit_bounds: ListBuilder::new(Float64Builder::new()),
            exp_scale: Int32Builder::new(),
            exp_zero_count: UInt64Builder::new(),
            exp_zero_threshold: Float64Builder::new(),
            exp_pos_offset: Int32Builder::new(),
            exp_pos: ListBuilder::new(UInt64Builder::new()),
            exp_neg_offset: Int32Builder::new(),
            exp_neg: ListBuilder::new(UInt64Builder::new()),
            q_off: vec![0],
            q_valid: Vec::new(),
            q_quantile: Float64Builder::new(),
            q_value: Float64Builder::new(),
            ex_off: vec![0],
            ex_time: Vec::new(),
            ex_double: Float64Builder::new(),
            ex_int: Int64Builder::new(),
            ex_trace: StringBuilder::new(),
            ex_span: StringBuilder::new(),
            ex_attrs: AttrMap::new(),
            flags: UInt32Builder::new(),
            attrs: AttrMap::new(),
            rs_cols: ResScopeCols::new(),
        }
    }

    fn push(&mut self, m: &MetricCtx<'_>, p: Point<'_>) -> Result<(), ArrowError> {
        let (Some(start), Some(time)) = (ts(p.start_ns), ts(p.time_ns)) else {
            self.rej
                .reject(|| format!("metric {}: data point timestamp out of range", m.name));
            return Ok(());
        };
        if time == 0 {
            self.rej
                .reject(|| format!("metric {}: data point has no timestamp", m.name));
            return Ok(());
        }
        let mut ex_times = Vec::with_capacity(p.exemplars.len());
        for e in p.exemplars {
            let ok = ts(e.time_unix_nano).filter(|_| {
                (e.trace_id.is_empty() || e.trace_id.len() == 16)
                    && (e.span_id.is_empty() || e.span_id.len() == 8)
            });
            match ok {
                Some(t) => ex_times.push(t),
                None => {
                    self.rej
                        .reject(|| format!("metric {}: invalid exemplar", m.name));
                    return Ok(());
                }
            }
        }

        let mut h = m.base_hash.clone();
        hash_attr_set(&mut h, p.attrs);
        self.series_id.append_value(h.digest());

        self.name.append_value(m.name);
        self.mtype.append_value(m.mtype);
        self.description.append_option(m.description);
        self.unit.append_option(m.unit);
        self.metadata.append(m.metadata)?;
        self.temporality.append_value(m.temporality);
        self.is_monotonic.append_option(m.is_monotonic);
        self.service.append_option(m.service);
        self.start
            .append_option(if start == 0 { None } else { Some(start) });
        self.time.append_value(time);
        self.value_double.append_option(p.value_double);
        self.value_int.append_option(p.value_int);
        self.count.append_option(p.count);
        self.sum.append_option(p.sum);
        self.min.append_option(p.min);
        self.max.append_option(p.max);
        match p.bucket_counts {
            Some(b) => {
                self.bucket_counts.values().append_slice(b);
                self.bucket_counts.append(true);
            }
            None => self.bucket_counts.append(false),
        }
        match p.explicit_bounds {
            Some(b) => {
                self.explicit_bounds.values().append_slice(b);
                self.explicit_bounds.append(true);
            }
            None => self.explicit_bounds.append(false),
        }
        match &p.exp {
            Some(e) => {
                self.exp_scale.append_value(e.scale);
                self.exp_zero_count.append_value(e.zero_count);
                self.exp_zero_threshold.append_value(e.zero_threshold);
                self.exp_pos_offset.append_value(e.pos_offset);
                self.exp_pos.values().append_slice(e.pos);
                self.exp_pos.append(true);
                self.exp_neg_offset.append_value(e.neg_offset);
                self.exp_neg.values().append_slice(e.neg);
                self.exp_neg.append(true);
            }
            None => {
                self.exp_scale.append_null();
                self.exp_zero_count.append_null();
                self.exp_zero_threshold.append_null();
                self.exp_pos_offset.append_null();
                self.exp_pos.append(false);
                self.exp_neg_offset.append_null();
                self.exp_neg.append(false);
            }
        }
        match p.quantiles {
            Some(qs) => {
                for q in qs {
                    self.q_quantile.append_value(q.quantile);
                    self.q_value.append_value(q.value);
                }
                self.q_valid.push(true);
            }
            None => self.q_valid.push(false),
        }
        self.q_off.push(self.q_quantile.len() as i32);
        for (e, t) in p.exemplars.iter().zip(ex_times) {
            self.ex_time.push(t);
            match e.value {
                Some(exemplar::Value::AsDouble(d)) => {
                    self.ex_double.append_value(d);
                    self.ex_int.append_null();
                }
                Some(exemplar::Value::AsInt(i)) => {
                    self.ex_double.append_null();
                    self.ex_int.append_value(i);
                }
                None => {
                    self.ex_double.append_null();
                    self.ex_int.append_null();
                }
            }
            self.ex_trace.append_option(if e.trace_id.is_empty() {
                None
            } else {
                Some(hex_lower(&e.trace_id))
            });
            self.ex_span.append_option(if e.span_id.is_empty() {
                None
            } else {
                Some(hex_lower(&e.span_id))
            });
            self.ex_attrs.append(&e.filtered_attributes)?;
        }
        self.ex_off.push(self.ex_time.len() as i32);
        self.flags.append_value(p.flags);
        self.attrs.append(p.attrs)?;
        self.rs_cols.append(m.rs)?;
        Ok(())
    }

    fn finish(mut self) -> Result<Converted, ConvertError> {
        let quantiles = {
            let fields = quantile_struct_fields();
            let values = StructArray::try_new(
                fields.clone(),
                vec![
                    Arc::new(self.q_quantile.finish()),
                    Arc::new(self.q_value.finish()),
                ],
                None,
            )?;
            let item = Arc::new(Field::new("item", DataType::Struct(fields), true));
            ListArray::try_new(
                item,
                OffsetBuffer::new(ScalarBuffer::from(self.q_off)),
                Arc::new(values),
                Some(NullBuffer::from(self.q_valid)),
            )?
        };
        let mut ex_cols: Vec<ArrayRef> = vec![
            Arc::new(ts_array(self.ex_time)),
            Arc::new(self.ex_double.finish()),
            Arc::new(self.ex_int.finish()),
            Arc::new(self.ex_trace.finish()),
            Arc::new(self.ex_span.finish()),
        ];
        ex_cols.extend(self.ex_attrs.finish());
        let exemplars = list_of_struct(exemplar_struct_fields(), ex_cols, self.ex_off)?;
        let mut cols: Vec<ArrayRef> = vec![
            Arc::new(self.name.finish()),
            Arc::new(self.mtype.finish()),
            Arc::new(self.description.finish()),
            Arc::new(self.unit.finish()),
        ];
        cols.extend(self.metadata.finish());
        cols.extend([
            Arc::new(self.temporality.finish()) as ArrayRef,
            Arc::new(self.is_monotonic.finish()),
            Arc::new(self.service.finish()),
            Arc::new(self.series_id.finish()),
            Arc::new(self.start.finish()),
            Arc::new(self.time.finish()),
            Arc::new(self.value_double.finish()),
            Arc::new(self.value_int.finish()),
            Arc::new(self.count.finish()),
            Arc::new(self.sum.finish()),
            Arc::new(self.min.finish()),
            Arc::new(self.max.finish()),
            Arc::new(self.bucket_counts.finish()),
            Arc::new(self.explicit_bounds.finish()),
            Arc::new(self.exp_scale.finish()),
            Arc::new(self.exp_zero_count.finish()),
            Arc::new(self.exp_zero_threshold.finish()),
            Arc::new(self.exp_pos_offset.finish()),
            Arc::new(self.exp_pos.finish()),
            Arc::new(self.exp_neg_offset.finish()),
            Arc::new(self.exp_neg.finish()),
            Arc::new(quantiles),
            Arc::new(exemplars),
            Arc::new(self.flags.finish()),
        ]);
        cols.extend(self.attrs.finish());
        self.rs_cols.finish_into(&mut cols);
        Ok(Converted {
            batch: batch(metrics_schema(), cols)?,
            rejected: self.rej.count,
            first_error: self.rej.first,
        })
    }
}

pub fn convert_metrics(
    req: &ExportMetricsServiceRequest,
    _ingest_ns: i64,
) -> Result<Converted, ConvertError> {
    let mut b = MetricsBuilder::new();
    for rm in &req.resource_metrics {
        let resource = rm.resource.as_ref();
        let svc = service_name(resource);
        for sm in &rm.scope_metrics {
            let rs = ResScope::new(resource, &rm.schema_url, sm.scope.as_ref(), &sm.schema_url);
            for metric in &sm.metrics {
                let Some(data) = &metric.data else {
                    // A metric without data carries no data points; nothing to store or reject.
                    continue;
                };
                let (mtype, temporality, is_monotonic) = match data {
                    Data::Gauge(_) => ("gauge", 0, None),
                    Data::Sum(s) => ("sum", s.aggregation_temporality, Some(s.is_monotonic)),
                    Data::Histogram(h) => ("histogram", h.aggregation_temporality, None),
                    Data::ExponentialHistogram(h) => {
                        ("exponential_histogram", h.aggregation_temporality, None)
                    }
                    Data::Summary(_) => ("summary", 0, None),
                };
                let base_hash = series_base_hash(
                    &rs,
                    &metric.name,
                    mtype,
                    &metric.unit,
                    temporality,
                    is_monotonic,
                );
                let ctx = MetricCtx {
                    name: &metric.name,
                    mtype,
                    description: non_empty(&metric.description),
                    unit: non_empty(&metric.unit),
                    metadata: &metric.metadata,
                    temporality,
                    is_monotonic,
                    service: svc,
                    base_hash,
                    rs: &rs,
                };
                if metric.name.is_empty() {
                    let n = match data {
                        Data::Gauge(g) => g.data_points.len(),
                        Data::Sum(s) => s.data_points.len(),
                        Data::Histogram(h) => h.data_points.len(),
                        Data::ExponentialHistogram(h) => h.data_points.len(),
                        Data::Summary(s) => s.data_points.len(),
                    };
                    for _ in 0..n {
                        b.rej.reject(|| "metric has empty name".into());
                    }
                    continue;
                }
                match data {
                    Data::Gauge(g) => push_number_points(&mut b, &ctx, &g.data_points)?,
                    Data::Sum(s) => push_number_points(&mut b, &ctx, &s.data_points)?,
                    Data::Histogram(h) => {
                        for dp in &h.data_points {
                            if dp.flags & FLAG_NO_RECORDED_VALUE != 0 {
                                b.push(
                                    &ctx,
                                    Point::no_value(
                                        dp.start_time_unix_nano,
                                        dp.time_unix_nano,
                                        &dp.attributes,
                                        dp.flags,
                                        &dp.exemplars,
                                    ),
                                )?;
                                continue;
                            }
                            if !dp.bucket_counts.is_empty()
                                && dp.bucket_counts.len() != dp.explicit_bounds.len() + 1
                            {
                                b.rej.reject(|| {
                                    format!(
                                        "histogram {}: bucket_counts length must be bounds + 1",
                                        metric.name
                                    )
                                });
                                continue;
                            }
                            b.push(
                                &ctx,
                                Point {
                                    start_ns: dp.start_time_unix_nano,
                                    time_ns: dp.time_unix_nano,
                                    attrs: &dp.attributes,
                                    flags: dp.flags,
                                    count: Some(dp.count),
                                    sum: dp.sum,
                                    min: dp.min,
                                    max: dp.max,
                                    bucket_counts: Some(&dp.bucket_counts),
                                    explicit_bounds: Some(&dp.explicit_bounds),
                                    exemplars: &dp.exemplars,
                                    ..Default::default()
                                },
                            )?;
                        }
                    }
                    Data::ExponentialHistogram(h) => {
                        for dp in &h.data_points {
                            if dp.flags & FLAG_NO_RECORDED_VALUE != 0 {
                                b.push(
                                    &ctx,
                                    Point::no_value(
                                        dp.start_time_unix_nano,
                                        dp.time_unix_nano,
                                        &dp.attributes,
                                        dp.flags,
                                        &dp.exemplars,
                                    ),
                                )?;
                                continue;
                            }
                            let pos = dp.positive.as_ref();
                            let neg = dp.negative.as_ref();
                            b.push(
                                &ctx,
                                Point {
                                    start_ns: dp.start_time_unix_nano,
                                    time_ns: dp.time_unix_nano,
                                    attrs: &dp.attributes,
                                    flags: dp.flags,
                                    count: Some(dp.count),
                                    sum: dp.sum,
                                    min: dp.min,
                                    max: dp.max,
                                    exp: Some(ExpBuckets {
                                        scale: dp.scale,
                                        zero_count: dp.zero_count,
                                        zero_threshold: dp.zero_threshold,
                                        pos_offset: pos.map_or(0, |p| p.offset),
                                        pos: pos.map_or(&[][..], |p| &p.bucket_counts),
                                        neg_offset: neg.map_or(0, |p| p.offset),
                                        neg: neg.map_or(&[][..], |p| &p.bucket_counts),
                                    }),
                                    exemplars: &dp.exemplars,
                                    ..Default::default()
                                },
                            )?;
                        }
                    }
                    Data::Summary(s) => {
                        for dp in &s.data_points {
                            if dp.flags & FLAG_NO_RECORDED_VALUE != 0 {
                                b.push(
                                    &ctx,
                                    Point::no_value(
                                        dp.start_time_unix_nano,
                                        dp.time_unix_nano,
                                        &dp.attributes,
                                        dp.flags,
                                        &[],
                                    ),
                                )?;
                                continue;
                            }
                            b.push(
                                &ctx,
                                Point {
                                    start_ns: dp.start_time_unix_nano,
                                    time_ns: dp.time_unix_nano,
                                    attrs: &dp.attributes,
                                    flags: dp.flags,
                                    count: Some(dp.count),
                                    sum: Some(dp.sum),
                                    quantiles: Some(&dp.quantile_values),
                                    ..Default::default()
                                },
                            )?;
                        }
                    }
                }
            }
        }
    }
    b.finish()
}

fn push_number_points(
    b: &mut MetricsBuilder,
    ctx: &MetricCtx<'_>,
    points: &[opentelemetry_proto::tonic::metrics::v1::NumberDataPoint],
) -> Result<(), ArrowError> {
    for dp in points {
        if dp.flags & FLAG_NO_RECORDED_VALUE != 0 {
            // A staleness marker: the series has no value at this time. Other
            // value fields must be ignored (OTel data model, DataPointFlags).
            b.push(
                ctx,
                Point::no_value(
                    dp.start_time_unix_nano,
                    dp.time_unix_nano,
                    &dp.attributes,
                    dp.flags,
                    &dp.exemplars,
                ),
            )?;
            continue;
        }
        let (vd, vi) = match dp.value {
            Some(number_data_point::Value::AsDouble(d)) => (Some(d), None),
            Some(number_data_point::Value::AsInt(i)) => (None, Some(i)),
            None => {
                b.rej
                    .reject(|| format!("metric {}: number data point has no value", ctx.name));
                continue;
            }
        };
        b.push(
            ctx,
            Point {
                start_ns: dp.start_time_unix_nano,
                time_ns: dp.time_unix_nano,
                attrs: &dp.attributes,
                flags: dp.flags,
                value_double: vd,
                value_int: vi,
                exemplars: &dp.exemplars,
                ..Default::default()
            },
        )?;
    }
    Ok(())
}
