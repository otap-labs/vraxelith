//! HTTP API: OTLP/HTTP (protobuf) ingestion, SQL queries, trace lookup,
//! health, metrics, and administration.

use std::io::Read;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::RecordBatch;
use axum::Router;
use axum::body::{Body, BodyDataStream, Bytes};
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures::StreamExt;
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use prost::Message;
use serde::Deserialize;
use vraxelith_model::Signal;
use vraxelith_query::QueryError;
use vraxelith_storage::OtlpRequest;

use crate::auth::{AuthError, Principal, TENANT_HEADER};
use crate::config::Role;
use crate::ingest_budget::{Charge, Refused, Transport, working_set};
use crate::state::{ApiError, AppState, metric_label_names};

type S = State<Arc<AppState>>;

fn error_response(status: StatusCode, msg: impl Into<String>) -> Response {
    let mut r = (
        status,
        axum::Json(serde_json::json!({ "error": msg.into() })),
    )
        .into_response();
    if status == StatusCode::SERVICE_UNAVAILABLE || status == StatusCode::TOO_MANY_REQUESTS {
        r.headers_mut()
            .insert(header::RETRY_AFTER, HeaderValue::from_static("1"));
    }
    r
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let status = match &self {
            ApiError::Auth(AuthError::Missing | AuthError::Invalid) => StatusCode::UNAUTHORIZED,
            ApiError::Auth(AuthError::Forbidden) => StatusCode::FORBIDDEN,
            ApiError::InvalidArgument(_) => StatusCode::BAD_REQUEST,
            ApiError::Unavailable(_) => StatusCode::SERVICE_UNAVAILABLE,
            ApiError::NotFound(_) => StatusCode::NOT_FOUND,
            ApiError::Internal(_) => StatusCode::INTERNAL_SERVER_ERROR,
        };
        error_response(status, self.to_string())
    }
}

fn query_error(e: QueryError) -> Response {
    let status = match &e {
        QueryError::Overloaded | QueryError::MemoryContention => StatusCode::TOO_MANY_REQUESTS,
        QueryError::Timeout(_) => StatusCode::REQUEST_TIMEOUT,
        QueryError::TooManyRows(_) => StatusCode::PAYLOAD_TOO_LARGE,
        e if e.is_client_error() => StatusCode::BAD_REQUEST,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    error_response(status, e.to_string())
}

fn authorize(state: &AppState, headers: &HeaderMap, role: Role) -> Result<Principal, ApiError> {
    let h = |n: &str| headers.get(n).and_then(|v| v.to_str().ok());
    state.authorize(h("authorization"), h(TENANT_HEADER), role)
}

pub fn router(state: Arc<AppState>) -> Router {
    let limit = state.config.server.max_request_bytes;
    let otlp = Router::new()
        .route("/v1/logs", post(otlp_logs))
        .route("/v1/traces", post(otlp_traces))
        .route("/v1/metrics", post(otlp_metrics))
        .layer(axum::middleware::map_response(otlp_error_body));
    Router::new()
        .merge(otlp)
        .route("/api/v1/query", post(query))
        .route("/api/v1/traces/{trace_id}", get(trace))
        .route("/health/live", get(|| async { "ok" }))
        .route("/health/ready", get(ready))
        .route("/metrics", get(metrics))
        .route("/admin/stats", get(admin_stats))
        .route("/admin/verify", post(admin_verify))
        .route("/admin/backup", post(admin_backup))
        .layer(DefaultBodyLimit::max(limit))
        .with_state(state)
}

// ---------------------------------------------------------------------------
// OTLP/HTTP
// ---------------------------------------------------------------------------

/// Content encodings accepted on OTLP/HTTP requests.
#[derive(Clone, Copy)]
enum Encoding {
    Gzip,
    Zstd,
}

/// Check the content type and encoding before any body byte is read.
#[allow(clippy::result_large_err)]
fn otlp_encoding(headers: &HeaderMap) -> Result<Option<Encoding>, Response> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !ct.starts_with("application/x-protobuf") {
        return Err(error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "only application/x-protobuf is supported (OTLP/HTTP JSON is not implemented)",
        ));
    }
    match headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("identity")
    {
        "identity" | "" => Ok(None),
        "gzip" => Ok(Some(Encoding::Gzip)),
        "zstd" => Ok(Some(Encoding::Zstd)),
        other => Err(error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            format!("unsupported encoding {other}"),
        )),
    }
}

/// Why an OTLP/HTTP body could not be read or decompressed.
enum BodyError {
    /// Permanent: above `max_request_bytes` (413).
    TooLarge(&'static str),
    /// Temporary: the transport budget is exhausted (503, `Retry-After`).
    Refused(Refused),
    /// Malformed or interrupted (400).
    Invalid(String),
}

impl IntoResponse for BodyError {
    fn into_response(self) -> Response {
        match self {
            BodyError::TooLarge(m) => error_response(StatusCode::PAYLOAD_TOO_LARGE, m),
            BodyError::Refused(e) => ApiError::from(e).into_response(),
            BodyError::Invalid(m) => error_response(StatusCode::BAD_REQUEST, m),
        }
    }
}

const BODY_TOO_LARGE: &str = "request body exceeds max_request_bytes";
const DECOMPRESSED_TOO_LARGE: &str = "decompressed body exceeds max_request_bytes";
/// Smallest growth step of a buffer of unknown final size.
const MIN_GROWTH: usize = 64 << 10;

/// Append `chunk` to `buf`, reserving any growth of its capacity in `charge`
/// before allocating it (capacity doubles, capped at `limit`).
fn append_charged(
    buf: &mut Vec<u8>,
    chunk: &[u8],
    limit: usize,
    charge: &mut Charge,
    too_large: &'static str,
) -> Result<(), BodyError> {
    let needed = buf.len() + chunk.len();
    if needed > limit {
        return Err(BodyError::TooLarge(too_large));
    }
    if needed > buf.capacity() {
        let cap = needed
            .max(buf.capacity().saturating_mul(2))
            .max(MIN_GROWTH)
            .min(limit);
        charge
            .try_grow((cap - buf.capacity()) as u64)
            .map_err(BodyError::Refused)?;
        buf.reserve_exact(cap - buf.len());
    }
    buf.extend_from_slice(chunk);
    Ok(())
}

/// Read the request body under the transport budget. With a
/// `Content-Length`, it is checked against the limit and reserved before
/// anything is read; without one (chunked), every growth is reserved as the
/// body arrives, so a slow sender holds only what it has sent.
async fn read_body(
    headers: &HeaderMap,
    stream: &mut BodyDataStream,
    limit: usize,
    charge: &mut Charge,
) -> Result<Vec<u8>, BodyError> {
    let mut buf = Vec::new();
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if let Some(len) = declared {
        if len > limit as u64 {
            return Err(BodyError::TooLarge(BODY_TOO_LARGE));
        }
        charge.try_grow(len).map_err(BodyError::Refused)?;
        buf.reserve_exact(len as usize);
    }
    while let Some(chunk) = stream.next().await {
        let chunk =
            chunk.map_err(|e| BodyError::Invalid(format!("reading the request body: {e}")))?;
        append_charged(&mut buf, &chunk, limit, charge, BODY_TOO_LARGE)?;
    }
    Ok(buf)
}

/// Read and discard the rest of a body the server refused before reading it
/// all (authorization, content type, budget), buffering nothing, up to
/// `limit` bytes. An HTTP/1 client still uploading then receives the
/// response; closing under it would turn a retryable 503 into a broken
/// pipe. Bodies above the limit are not drained (413, as before).
async fn discard(stream: &mut BodyDataStream, limit: usize) {
    let mut n = 0;
    while let Some(Ok(chunk)) = stream.next().await {
        n += chunk.len();
        if n > limit {
            break;
        }
    }
}

/// Decompress under the transport budget, enforcing `max_request_bytes`
/// on the output (protecting against compression bombs).
fn decompress(
    enc: Encoding,
    wire: &[u8],
    limit: usize,
    charge: &mut Charge,
) -> Result<Vec<u8>, BodyError> {
    let failed = |e: std::io::Error| BodyError::Invalid(format!("decompression failed: {e}"));
    let mut reader: Box<dyn Read + '_> = match enc {
        Encoding::Gzip => Box::new(flate2::read::GzDecoder::new(wire)),
        Encoding::Zstd => Box::new(zstd::stream::read::Decoder::new(wire).map_err(failed)?),
    };
    let mut out = Vec::new();
    let mut scratch = [0u8; 16 << 10];
    loop {
        match reader.read(&mut scratch) {
            Ok(0) => return Ok(out),
            Ok(n) => append_charged(
                &mut out,
                &scratch[..n],
                limit,
                charge,
                DECOMPRESSED_TOO_LARGE,
            )?,
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(failed(e)),
        }
    }
}

/// `google.rpc.Status`, the body the OTLP/HTTP specification requires for
/// every 4xx/5xx response. `details` (field 3) is never populated.
#[derive(Clone, PartialEq, Message)]
pub struct RpcStatus {
    #[prost(int32, tag = "1")]
    pub code: i32,
    #[prost(string, tag = "2")]
    pub message: String,
}

/// gRPC status code matching an HTTP status, for `RpcStatus::code`.
fn grpc_code(status: StatusCode) -> i32 {
    match status.as_u16() {
        400 | 415 => 3, // INVALID_ARGUMENT
        401 => 16,      // UNAUTHENTICATED
        403 => 7,       // PERMISSION_DENIED
        404 => 5,       // NOT_FOUND
        405 => 12,      // UNIMPLEMENTED
        408 => 4,       // DEADLINE_EXCEEDED
        413 | 429 => 8, // RESOURCE_EXHAUSTED
        500 => 13,      // INTERNAL
        503 => 14,      // UNAVAILABLE
        _ => 2,         // UNKNOWN
    }
}

/// Rewrite every error response of the OTLP/HTTP routes - including those
/// produced by extractors and layers (body limit, method not allowed) - into
/// a protobuf `google.rpc.Status`, keeping status code and headers such as
/// `Retry-After`.
async fn otlp_error_body(resp: Response) -> Response {
    let status = resp.status();
    if !(status.is_client_error() || status.is_server_error()) {
        return resp;
    }
    let (mut parts, body) = resp.into_parts();
    let bytes = axum::body::to_bytes(body, 64 << 10)
        .await
        .unwrap_or_default();
    let message = serde_json::from_slice::<serde_json::Value>(&bytes)
        .ok()
        .and_then(|v| v.get("error").and_then(|e| e.as_str()).map(str::to_owned))
        .unwrap_or_else(|| {
            let text = String::from_utf8_lossy(&bytes).trim().to_string();
            if text.is_empty() {
                status.canonical_reason().unwrap_or("error").to_string()
            } else {
                text
            }
        });
    let encoded = RpcStatus {
        code: grpc_code(status),
        message,
    }
    .encode_to_vec();
    parts.headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/x-protobuf"),
    );
    parts.headers.remove(header::CONTENT_LENGTH);
    Response::from_parts(parts, axum::body::Body::from(encoded))
}

fn protobuf_response(m: impl Message) -> Response {
    (
        [(header::CONTENT_TYPE, "application/x-protobuf")],
        m.encode_to_vec(),
    )
        .into_response()
}

/// One OTLP/HTTP request: authorize, then read, decompress and decode the
/// body under the transport budget, then ingest. Allocation by allocation:
/// - the body buffer and the decompressed buffer are reserved, at their
///   capacity, before they grow;
/// - the compressed body is freed (and its charge returned) once
///   decompressed; an identity body is decoded in place, not copied;
/// - before Prost decoding, the charge grows to the request's estimated
///   working set (decoded request, conversion, WAL copies), which then
///   passes to storage at the memtable insert.
async fn otlp_ingest(
    state: &AppState,
    headers: &HeaderMap,
    body: Body,
    signal: Signal,
) -> Result<(u64, Option<String>), Response> {
    let limit = state.config.server.max_request_bytes;
    let mut stream = body.into_data_stream();
    let refused = match authorize(state, headers, Role::Ingest) {
        Ok(p) => match otlp_encoding(headers) {
            Ok(enc) => Ok((p, enc)),
            Err(r) => Err(r),
        },
        Err(e) => Err(e.into_response()),
    };
    let (p, enc) = match refused {
        Ok(v) => v,
        Err(r) => {
            discard(&mut stream, limit).await;
            return Err(r);
        }
    };
    let mut charge = state.ingest_budget.charge(Transport::Http);
    let wire = match read_body(headers, &mut stream, limit, &mut charge).await {
        Ok(w) => w,
        Err(e @ BodyError::Refused(_)) => {
            // Nothing more is buffered or charged while draining.
            drop(charge);
            discard(&mut stream, limit).await;
            return Err(e.into_response());
        }
        Err(e) => return Err(e.into_response()),
    };
    drop(stream);
    let raw = match enc {
        None => wire,
        Some(enc) => {
            let out =
                decompress(enc, &wire, limit, &mut charge).map_err(IntoResponse::into_response)?;
            let freed = wire.capacity() as u64;
            drop(wire);
            charge.shrink(freed);
            out
        }
    };
    charge
        .try_grow_to(working_set(signal, raw.len() as u64).max(raw.capacity() as u64))
        .map_err(|e| ApiError::from(e).into_response())?;
    let bad = |e: prost::DecodeError| {
        error_response(StatusCode::BAD_REQUEST, format!("invalid protobuf: {e}"))
    };
    let req = match signal {
        Signal::Logs => {
            OtlpRequest::Logs(ExportLogsServiceRequest::decode(raw.as_slice()).map_err(bad)?)
        }
        Signal::Traces => {
            OtlpRequest::Traces(ExportTraceServiceRequest::decode(raw.as_slice()).map_err(bad)?)
        }
        Signal::Metrics => {
            OtlpRequest::Metrics(ExportMetricsServiceRequest::decode(raw.as_slice()).map_err(bad)?)
        }
    };
    // Its share of the charge stays: it covers the WAL encode copies.
    drop(raw);
    let o = state
        .ingest(&p, req, "http", charge)
        .await
        .map_err(IntoResponse::into_response)?;
    Ok((o.rejected, o.first_error))
}

async fn otlp_logs(State(s): S, headers: HeaderMap, body: Body) -> Response {
    match otlp_ingest(&s, &headers, body, Signal::Logs).await {
        Ok((n, m)) => protobuf_response(ExportLogsServiceResponse {
            partial_success: (n > 0).then(|| ExportLogsPartialSuccess {
                rejected_log_records: n as i64,
                error_message: m.unwrap_or_default(),
            }),
        }),
        Err(r) => r,
    }
}

async fn otlp_traces(State(s): S, headers: HeaderMap, body: Body) -> Response {
    match otlp_ingest(&s, &headers, body, Signal::Traces).await {
        Ok((n, m)) => protobuf_response(ExportTraceServiceResponse {
            partial_success: (n > 0).then(|| ExportTracePartialSuccess {
                rejected_spans: n as i64,
                error_message: m.unwrap_or_default(),
            }),
        }),
        Err(r) => r,
    }
}

async fn otlp_metrics(State(s): S, headers: HeaderMap, body: Body) -> Response {
    match otlp_ingest(&s, &headers, body, Signal::Metrics).await {
        Ok((n, m)) => protobuf_response(ExportMetricsServiceResponse {
            partial_success: (n > 0).then(|| ExportMetricsPartialSuccess {
                rejected_data_points: n as i64,
                error_message: m.unwrap_or_default(),
            }),
        }),
        Err(r) => r,
    }
}

// ---------------------------------------------------------------------------
// Query
// ---------------------------------------------------------------------------

#[derive(Deserialize)]
struct QueryBody {
    sql: String,
}

/// JSON for non-finite floats. JSON has no NaN or infinity, and the default
/// Arrow encoder writes `null` for them, which a client cannot tell apart
/// (or, with omitted SQL nulls, easily tell from a missing value). Contract
/// (`docs/operations.md`, "Query results as JSON"): finite values are JSON
/// numbers, byte for byte as before (the default encoder writes them);
/// NaN, +Infinity and -Infinity are the strings `"NaN"`, `"Infinity"` and
/// `"-Infinity"`; SQL nulls are unchanged (the key is omitted).
#[derive(Debug)]
struct NonFiniteFloatsAsStrings;

enum FloatValues<'a> {
    F16(&'a arrow::array::Float16Array),
    F32(&'a arrow::array::Float32Array),
    F64(&'a arrow::array::Float64Array),
}

struct NonFiniteFloatEncoder<'a> {
    values: FloatValues<'a>,
    /// The default encoder, used for finite values.
    finite: arrow::json::writer::NullableEncoder<'a>,
}

impl arrow::json::Encoder for NonFiniteFloatEncoder<'_> {
    fn encode(&mut self, idx: usize, out: &mut Vec<u8>) {
        let v = match &self.values {
            FloatValues::F16(a) => a.value(idx).to_f64(),
            FloatValues::F32(a) => f64::from(a.value(idx)),
            FloatValues::F64(a) => a.value(idx),
        };
        match v {
            v if v.is_nan() => out.extend_from_slice(b"\"NaN\""),
            f64::INFINITY => out.extend_from_slice(b"\"Infinity\""),
            f64::NEG_INFINITY => out.extend_from_slice(b"\"-Infinity\""),
            _ => self.finite.encode(idx, out),
        }
    }
}

impl arrow::json::EncoderFactory for NonFiniteFloatsAsStrings {
    fn make_default_encoder<'a>(
        &self,
        field: &'a arrow::datatypes::FieldRef,
        array: &'a dyn arrow::array::Array,
        _options: &'a arrow::json::EncoderOptions,
    ) -> Result<Option<arrow::json::writer::NullableEncoder<'a>>, arrow::error::ArrowError> {
        use arrow::array::AsArray;
        use arrow::datatypes::{DataType, Float16Type, Float32Type, Float64Type};
        static DEFAULT: std::sync::LazyLock<arrow::json::EncoderOptions> =
            std::sync::LazyLock::new(arrow::json::EncoderOptions::default);
        let values = match array.data_type() {
            DataType::Float16 => FloatValues::F16(array.as_primitive::<Float16Type>()),
            DataType::Float32 => FloatValues::F32(array.as_primitive::<Float32Type>()),
            DataType::Float64 => FloatValues::F64(array.as_primitive::<Float64Type>()),
            _ => return Ok(None),
        };
        // Default options: for a float array they only matter for nulls,
        // which the writer handles from the null buffer below.
        let finite = arrow::json::writer::make_encoder(field, array, &DEFAULT)?;
        Ok(Some(arrow::json::writer::NullableEncoder::new(
            Box::new(NonFiniteFloatEncoder { values, finite }),
            array.nulls().cloned(),
        )))
    }
}

fn batches_to_json(batches: &[RecordBatch]) -> Result<String, arrow::error::ArrowError> {
    let mut w = arrow::json::WriterBuilder::new()
        .with_encoder_factory(Arc::new(NonFiniteFloatsAsStrings))
        .build::<_, arrow::json::writer::JsonArray>(Vec::new());
    for b in batches {
        w.write(b)?;
    }
    w.finish()?;
    let buf = w.into_inner();
    Ok(if buf.is_empty() {
        "[]".to_string()
    } else {
        String::from_utf8_lossy(&buf).into_owned()
    })
}

fn rows_response(batches: &[RecordBatch], started: Instant) -> Response {
    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    match batches_to_json(batches) {
        Ok(json) => {
            let body = format!(
                "{{\"row_count\":{rows},\"elapsed_ms\":{:.3},\"rows\":{json}}}",
                started.elapsed().as_secs_f64() * 1000.0
            );
            ([(header::CONTENT_TYPE, "application/json")], body).into_response()
        }
        Err(e) => error_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("encoding result: {e}"),
        ),
    }
}

async fn query(State(s): S, headers: HeaderMap, body: Bytes) -> Response {
    let p = match authorize(&s, &headers, Role::Query) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let q: QueryBody = match serde_json::from_slice(&body) {
        Ok(q) => q,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, format!("invalid JSON body: {e}"));
        }
    };
    let started = Instant::now();
    let r = s.query.sql(&p.tenant, &q.sql).await;
    s.metrics.observe(
        "query_seconds",
        "sql".into(),
        started.elapsed().as_secs_f64(),
    );
    let outcome = if r.is_ok() { "ok" } else { "error" };
    crate::audit!("query", Some(&p), outcome, sql = %q.sql, elapsed_ms = started.elapsed().as_millis() as u64);
    match r {
        Ok(b) => rows_response(&b, started),
        Err(e) => query_error(e),
    }
}

async fn trace(State(s): S, headers: HeaderMap, Path(trace_id): Path<String>) -> Response {
    let p = match authorize(&s, &headers, Role::Query) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let started = Instant::now();
    let r = s.query.trace(&p.tenant, &trace_id).await;
    s.metrics.observe(
        "query_seconds",
        "trace".into(),
        started.elapsed().as_secs_f64(),
    );
    match r {
        Ok(b) if b.iter().all(|b| b.num_rows() == 0) => {
            ApiError::NotFound("trace not found".into()).into_response()
        }
        Ok(b) => rows_response(&b, started),
        Err(e) => query_error(e),
    }
}

// ---------------------------------------------------------------------------
// Health, metrics, admin
// ---------------------------------------------------------------------------

async fn ready(State(s): S) -> Response {
    match s.engine.stats().fatal {
        None => "ready".into_response(),
        Some(m) => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            format!("storage engine is read-only: {m}"),
        ),
    }
}

fn query_memory(s: &AppState) -> [(&'static str, u64); 4] {
    let memory = s.query.memory();
    [
        (
            "query_memory_limit_bytes",
            s.query.config().shared_memory_limit_bytes as u64,
        ),
        ("query_memory_reserved_bytes", memory.reserved_bytes as u64),
        ("query_memory_peak_bytes", memory.peak_bytes as u64),
        ("query_memory_forced_overruns", memory.forced_overruns),
    ]
}

async fn metrics(State(s): S, headers: HeaderMap) -> Response {
    if let Err(e) = authorize(&s, &headers, Role::Admin) {
        return e.into_response();
    }
    use std::fmt::Write;
    let st = s.engine.stats();
    let mut out = String::new();
    let v = serde_json::to_value(&st).unwrap_or_default();
    if let Some(obj) = v.as_object() {
        for (k, v) in obj {
            if let Some(n) = v.as_u64() {
                let _ = writeln!(
                    out,
                    "# TYPE vraxelith_engine_{k} gauge\nvraxelith_engine_{k} {n}"
                );
            }
        }
    }
    for (name, value) in query_memory(&s) {
        let _ = writeln!(
            out,
            "# TYPE vraxelith_{name} gauge\nvraxelith_{name} {value}"
        );
    }
    let im = s.ingest_budget.stats();
    for (name, value) in [
        ("ingest_memory_limit_bytes", im.limit_bytes),
        ("ingest_memory_reserved_bytes", im.reserved_bytes),
        ("ingest_memory_peak_bytes", im.peak_bytes),
        ("ingest_requests_in_flight", im.requests_in_flight),
    ] {
        let _ = writeln!(
            out,
            "# TYPE vraxelith_{name} gauge\nvraxelith_{name} {value}"
        );
    }
    let _ = writeln!(
        out,
        "# TYPE vraxelith_ingest_memory_refusals_total counter\n\
         vraxelith_ingest_memory_refusals_total{{transport=\"http\"}} {}\n\
         vraxelith_ingest_memory_refusals_total{{transport=\"grpc\"}} {}",
        im.refusals_http, im.refusals_grpc
    );
    let refusals = st.admission_refusals;
    let _ = writeln!(
        out,
        "# TYPE vraxelith_engine_admission_refusals_total counter"
    );
    for (reason, count) in [
        ("limit", refusals.limit),
        ("share", refusals.share),
        ("capacity", refusals.capacity),
    ] {
        let _ = writeln!(
            out,
            "vraxelith_engine_admission_refusals_total{{reason=\"{reason}\"}} {count}"
        );
    }
    let _ = writeln!(
        out,
        "# TYPE vraxelith_engine_fatal gauge\nvraxelith_engine_fatal {}",
        u8::from(st.fatal.is_some())
    );
    let _ = writeln!(
        out,
        "# TYPE vraxelith_uptime_seconds gauge\nvraxelith_uptime_seconds {}",
        s.started.elapsed().as_secs()
    );
    s.metrics.render(&mut out, &metric_label_names);
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4")], out).into_response()
}

async fn admin_stats(State(s): S, headers: HeaderMap) -> Response {
    match authorize(&s, &headers, Role::Admin) {
        Ok(_) => {
            let mut stats = serde_json::json!(s.engine.stats());
            for (name, value) in query_memory(&s) {
                stats[name] = value.into();
            }
            stats["ingest_memory"] = serde_json::json!(s.ingest_budget.stats());
            axum::Json(stats).into_response()
        }
        Err(e) => e.into_response(),
    }
}

async fn admin_verify(State(s): S, headers: HeaderMap) -> Response {
    let p = match authorize(&s, &headers, Role::Admin) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let r = s.engine.verify().await;
    crate::audit!("verify", Some(&p), if r.is_ok() { "ok" } else { "error" });
    match r {
        Ok(rep) => {
            let status = if rep.errors.is_empty() {
                StatusCode::OK
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };
            (status, axum::Json(rep)).into_response()
        }
        Err(e) => ApiError::from(e).into_response(),
    }
}

#[derive(Deserialize)]
struct BackupBody {
    name: String,
}

async fn admin_backup(State(s): S, headers: HeaderMap, body: Bytes) -> Response {
    let p = match authorize(&s, &headers, Role::Admin) {
        Ok(p) => p,
        Err(e) => return e.into_response(),
    };
    let Some(dir) = s.config.server.backup_dir.clone() else {
        return error_response(
            StatusCode::BAD_REQUEST,
            "server.backup_dir is not configured",
        );
    };
    let b: BackupBody = match serde_json::from_slice(&body) {
        Ok(b) => b,
        Err(e) => {
            return error_response(StatusCode::BAD_REQUEST, format!("invalid JSON body: {e}"));
        }
    };
    if vraxelith_storage::validate_tenant(&b.name).is_err() {
        return error_response(
            StatusCode::BAD_REQUEST,
            "backup name must match [A-Za-z0-9_-]{1,64}",
        );
    }
    let dest = dir.join(&b.name);
    let r = s.engine.backup(&dest).await;
    crate::audit!("backup", Some(&p), if r.is_ok() { "ok" } else { "error" }, dest = %dest.display());
    match r {
        Ok(m) => axum::Json(serde_json::json!({
            "path": dest,
            "manifest_version": m.version,
            "segments": m.all_segments().count(),
        }))
        .into_response(),
        Err(e) => ApiError::from(e).into_response(),
    }
}

#[cfg(test)]
mod json_tests {
    use std::sync::Arc;

    use arrow::array::{ArrayRef, Float32Array, Float64Array, Int64Array, ListArray, RecordBatch};
    use arrow::datatypes::{DataType, Float64Type};

    use super::batches_to_json;

    fn batch(cols: Vec<(&str, ArrayRef)>) -> RecordBatch {
        RecordBatch::try_from_iter(cols).unwrap()
    }

    fn default_json(b: &RecordBatch) -> String {
        let mut w = arrow::json::ArrayWriter::new(Vec::new());
        w.write(b).unwrap();
        w.finish().unwrap();
        String::from_utf8(w.into_inner()).unwrap()
    }

    /// Finite values (all float widths, signs, magnitudes) and nulls are
    /// written exactly as by the default encoder.
    #[test]
    fn finite_floats_and_nulls_are_byte_identical_to_the_default_encoder() {
        let b = batch(vec![
            (
                "f64",
                Arc::new(Float64Array::from(vec![
                    Some(1.5),
                    Some(-0.0),
                    Some(3.0),
                    Some(1e21),
                    Some(1e-7),
                    Some(f64::MAX),
                    Some(f64::MIN_POSITIVE),
                    None,
                ])) as ArrayRef,
            ),
            (
                "f32",
                Arc::new(Float32Array::from(vec![
                    Some(0.1f32),
                    Some(-2.5),
                    Some(f32::MAX),
                    Some(1e-30),
                    None,
                    Some(7.0),
                    Some(0.0),
                    Some(123456.79),
                ])),
            ),
            (
                "f16",
                arrow::compute::cast(
                    &Float32Array::from(vec![
                        Some(0.5f32),
                        None,
                        Some(65504.0),
                        Some(-1.0),
                        Some(3.25),
                        None,
                        Some(0.0),
                        Some(6.1035156e-5),
                    ]),
                    &DataType::Float16,
                )
                .unwrap(),
            ),
            (
                "i64",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    None,
                    Some(-3),
                    Some(0),
                    None,
                    Some(5),
                    Some(6),
                    Some(7),
                ])),
            ),
        ]);
        assert_eq!(
            batches_to_json(std::slice::from_ref(&b)).unwrap(),
            default_json(&b)
        );
    }

    /// Special values become strings, also inside lists; the default encoder
    /// wrote `null` for all three.
    #[test]
    fn non_finite_floats_are_strings_also_when_nested() {
        let list = ListArray::from_iter_primitive::<Float64Type, _, _>(vec![
            Some(vec![
                Some(1.0),
                Some(f64::NAN),
                None,
                Some(f64::NEG_INFINITY),
            ]),
            None,
        ]);
        let b = batch(vec![
            (
                "v",
                Arc::new(Float32Array::from(vec![
                    Some(f32::INFINITY),
                    Some(f32::NAN),
                ])) as ArrayRef,
            ),
            ("l", Arc::new(list)),
        ]);
        assert_eq!(
            batches_to_json(std::slice::from_ref(&b)).unwrap(),
            r#"[{"v":"Infinity","l":[1.0,"NaN",null,"-Infinity"]},{"v":"NaN"}]"#
        );
        assert_eq!(
            default_json(&b),
            r#"[{"v":null,"l":[1.0,null,null,null]},{"v":null}]"#
        );
    }
}
