//! OTLP/gRPC ingestion services.
//!
//! Error mapping follows the OTLP specification's retry semantics: retryable
//! conditions (overload, shutdown, read-only engine) return `UNAVAILABLE`;
//! malformed requests return `INVALID_ARGUMENT`; authentication failures
//! return `UNAUTHENTICATED` / `PERMISSION_DENIED`. Individually invalid
//! records are reported through OTLP partial success rather than failing the
//! whole request.

use std::sync::Arc;

use opentelemetry_proto::tonic::collector::logs::v1::logs_service_server::{
    LogsService, LogsServiceServer,
};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsPartialSuccess, ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_server::{
    MetricsService, MetricsServiceServer,
};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsPartialSuccess, ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_server::{
    TraceService, TraceServiceServer,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTracePartialSuccess, ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use tonic::codec::CompressionEncoding;
use tonic::{Request, Response, Status};
use vraxelith_storage::{IngestOutcome, OtlpRequest};

use crate::auth::{AuthError, TENANT_HEADER};
use crate::config::Role;
use crate::state::{ApiError, AppState};

impl From<ApiError> for Status {
    fn from(e: ApiError) -> Self {
        match e {
            ApiError::Auth(AuthError::Missing | AuthError::Invalid) => {
                Status::unauthenticated(e.to_string())
            }
            ApiError::Auth(AuthError::Forbidden) => Status::permission_denied(e.to_string()),
            ApiError::InvalidArgument(m) => Status::invalid_argument(m),
            ApiError::Unavailable(m) => Status::unavailable(m),
            ApiError::NotFound(m) => Status::not_found(m),
            ApiError::Internal(m) => Status::internal(m),
        }
    }
}

#[derive(Clone)]
pub struct OtlpGrpc {
    state: Arc<AppState>,
}

impl OtlpGrpc {
    async fn handle<T>(
        &self,
        req: Request<T>,
        wrap: impl FnOnce(T) -> OtlpRequest,
    ) -> Result<IngestOutcome, Status> {
        let md = req.metadata();
        let authz = md
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let tenant = md
            .get(TENANT_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let p = self
            .state
            .authorize(authz.as_deref(), tenant.as_deref(), Role::Ingest)?;
        Ok(self
            .state
            .ingest(&p, wrap(req.into_inner()), "grpc")
            .await?)
    }
}

fn partial(o: &IngestOutcome) -> Option<(i64, String)> {
    (o.rejected > 0).then(|| (o.rejected as i64, o.first_error.clone().unwrap_or_default()))
}

#[tonic::async_trait]
impl LogsService for OtlpGrpc {
    async fn export(
        &self,
        req: Request<ExportLogsServiceRequest>,
    ) -> Result<Response<ExportLogsServiceResponse>, Status> {
        let o = self.handle(req, OtlpRequest::Logs).await?;
        Ok(Response::new(ExportLogsServiceResponse {
            partial_success: partial(&o).map(|(n, m)| ExportLogsPartialSuccess {
                rejected_log_records: n,
                error_message: m,
            }),
        }))
    }
}

#[tonic::async_trait]
impl TraceService for OtlpGrpc {
    async fn export(
        &self,
        req: Request<ExportTraceServiceRequest>,
    ) -> Result<Response<ExportTraceServiceResponse>, Status> {
        let o = self.handle(req, OtlpRequest::Traces).await?;
        Ok(Response::new(ExportTraceServiceResponse {
            partial_success: partial(&o).map(|(n, m)| ExportTracePartialSuccess {
                rejected_spans: n,
                error_message: m,
            }),
        }))
    }
}

#[tonic::async_trait]
impl MetricsService for OtlpGrpc {
    async fn export(
        &self,
        req: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let o = self.handle(req, OtlpRequest::Metrics).await?;
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: partial(&o).map(|(n, m)| ExportMetricsPartialSuccess {
                rejected_data_points: n,
                error_message: m,
            }),
        }))
    }
}

pub fn router(state: Arc<AppState>) -> tonic::service::Routes {
    let max = state.config.server.max_request_bytes;
    let svc = OtlpGrpc { state };
    let mut b = tonic::service::Routes::builder();
    b.add_service(
        LogsServiceServer::new(svc.clone())
            .max_decoding_message_size(max)
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd),
    );
    b.add_service(
        TraceServiceServer::new(svc.clone())
            .max_decoding_message_size(max)
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd),
    );
    b.add_service(
        MetricsServiceServer::new(svc)
            .max_decoding_message_size(max)
            .accept_compressed(CompressionEncoding::Gzip)
            .accept_compressed(CompressionEncoding::Zstd),
    );
    b.routes()
}
