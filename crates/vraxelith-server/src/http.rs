//! HTTP API: OTLP/HTTP (protobuf) ingestion, SQL queries, trace lookup,
//! health, metrics, and administration.

use std::io::Read;
use std::sync::Arc;
use std::time::Instant;

use arrow::array::RecordBatch;
use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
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
        QueryError::Overloaded => StatusCode::TOO_MANY_REQUESTS,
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

/// Decode an OTLP/HTTP body, enforcing the size limit after decompression
/// (protecting against compression bombs).
#[allow(clippy::result_large_err)]
fn decode_body(headers: &HeaderMap, body: &Bytes, limit: usize) -> Result<Vec<u8>, Response> {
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
    let enc = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("identity");
    let mut out = Vec::new();
    let read = |r: &mut dyn Read, out: &mut Vec<u8>| r.take(limit as u64 + 1).read_to_end(out);
    let res = match enc {
        "identity" | "" => return Ok(body.to_vec()),
        "gzip" => read(&mut flate2::read::GzDecoder::new(body.as_ref()), &mut out),
        "zstd" => match zstd::stream::read::Decoder::new(body.as_ref()) {
            Ok(mut d) => read(&mut d, &mut out),
            Err(e) => Err(e),
        },
        other => {
            return Err(error_response(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                format!("unsupported encoding {other}"),
            ));
        }
    };
    if let Err(e) = res {
        return Err(error_response(
            StatusCode::BAD_REQUEST,
            format!("decompression failed: {e}"),
        ));
    }
    if out.len() > limit {
        return Err(error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            "decompressed body exceeds max_request_bytes",
        ));
    }
    Ok(out)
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

#[allow(clippy::result_large_err)]
async fn otlp_ingest(
    state: &AppState,
    headers: &HeaderMap,
    body: &Bytes,
    signal: Signal,
) -> Result<(u64, Option<String>), Response> {
    let p = authorize(state, headers, Role::Ingest).map_err(IntoResponse::into_response)?;
    let raw = decode_body(headers, body, state.config.server.max_request_bytes)?;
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
    let o = state
        .ingest(&p, req, "http")
        .await
        .map_err(IntoResponse::into_response)?;
    Ok((o.rejected, o.first_error))
}

async fn otlp_logs(State(s): S, headers: HeaderMap, body: Bytes) -> Response {
    match otlp_ingest(&s, &headers, &body, Signal::Logs).await {
        Ok((n, m)) => protobuf_response(ExportLogsServiceResponse {
            partial_success: (n > 0).then(|| ExportLogsPartialSuccess {
                rejected_log_records: n as i64,
                error_message: m.unwrap_or_default(),
            }),
        }),
        Err(r) => r,
    }
}

async fn otlp_traces(State(s): S, headers: HeaderMap, body: Bytes) -> Response {
    match otlp_ingest(&s, &headers, &body, Signal::Traces).await {
        Ok((n, m)) => protobuf_response(ExportTraceServiceResponse {
            partial_success: (n > 0).then(|| ExportTracePartialSuccess {
                rejected_spans: n as i64,
                error_message: m.unwrap_or_default(),
            }),
        }),
        Err(r) => r,
    }
}

async fn otlp_metrics(State(s): S, headers: HeaderMap, body: Bytes) -> Response {
    match otlp_ingest(&s, &headers, &body, Signal::Metrics).await {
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

fn batches_to_json(batches: &[RecordBatch]) -> Result<String, arrow::error::ArrowError> {
    let mut w = arrow::json::ArrayWriter::new(Vec::new());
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
        Ok(_) => axum::Json(s.engine.stats()).into_response(),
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
