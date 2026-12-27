use std::io::Write;
use std::path::Path;
use std::time::Duration;

use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
use opentelemetry_proto::tonic::collector::logs::v1::logs_service_client::LogsServiceClient;
use opentelemetry_proto::tonic::collector::metrics::v1::metrics_service_client::MetricsServiceClient;
use opentelemetry_proto::tonic::collector::trace::v1::trace_service_client::TraceServiceClient;
use prost::Message;
use sha2::Digest;
use tonic::Code;
use tonic::metadata::MetadataValue;
use vraxelith_model::{hex_lower, synth};
use vraxelith_server::{Config, ServerHandle};

const BASE: u64 = 1_700_000_000_000_000_000;
const ACME_INGEST: &str = "acme-ingest-key-0123456789";
const ACME_QUERY: &str = "acme-query-key-0123456789";
const GLOBEX_ALL: &str = "globex-all-key-0123456789";
const ADMIN: &str = "admin-key-0123456789abcdef";

fn h(k: &str) -> String {
    hex::encode(sha2::Sha256::digest(k.as_bytes()))
}

fn config(dir: &Path, extra: &str) -> Config {
    let text = format!(
        r#"
data_dir = "{data}"
[server]
grpc_addr = "127.0.0.1:0"
http_addr = "127.0.0.1:0"
backup_dir = "{backup}"
shutdown_grace = "5s"
[storage]
maintenance_interval = "50ms"
partition_duration = "1h"
[[auth.keys]]
id = "acme-ingest"
sha256 = "{a}"
tenant = "acme"
roles = ["ingest"]
[[auth.keys]]
id = "acme-query"
sha256 = "{b}"
tenant = "acme"
roles = ["query"]
[[auth.keys]]
id = "globex"
sha256 = "{c}"
tenant = "globex"
roles = ["ingest", "query"]
[[auth.keys]]
id = "admin"
sha256 = "{d}"
tenant = "ops"
roles = ["admin"]
{extra}
"#,
        data = dir.join("data").display(),
        backup = dir.join("backups").display(),
        a = h(ACME_INGEST),
        b = h(ACME_QUERY),
        c = h(GLOBEX_ALL),
        d = h(ADMIN),
    );
    Config::from_toml(&text).unwrap()
}

fn bearer<T>(mut r: tonic::Request<T>, key: &str) -> tonic::Request<T> {
    r.metadata_mut().insert(
        "authorization",
        MetadataValue::try_from(format!("Bearer {key}")).unwrap(),
    );
    r
}

async fn sql(http: &reqwest::Client, base: &str, key: &str, q: &str) -> (u16, serde_json::Value) {
    let r = http
        .post(format!("{base}/api/v1/query"))
        .bearer_auth(key)
        .json(&serde_json::json!({ "sql": q }))
        .send()
        .await
        .unwrap();
    let status = r.status().as_u16();
    (status, r.json().await.unwrap_or_default())
}

async fn count(http: &reqwest::Client, base: &str, key: &str, table: &str) -> i64 {
    let (s, v) = sql(
        http,
        base,
        key,
        &format!("SELECT count(*) AS n FROM {table}"),
    )
    .await;
    assert_eq!(s, 200, "{v}");
    v["rows"][0]["n"].as_i64().unwrap()
}

async fn start(dir: &Path) -> (ServerHandle, String, String) {
    let s = vraxelith_server::start(config(dir, "")).await.unwrap();
    let grpc = format!("http://{}", s.grpc_addr);
    let http = format!("http://{}", s.http_addr);
    (s, grpc, http)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn end_to_end_ingest_query_auth_isolation_and_restart() {
    let d = tempfile::tempdir().unwrap();
    let (server, grpc, base) = start(d.path()).await;
    let http = reqwest::Client::new();

    // --- OTLP/gRPC ingestion for all three signals.
    let mut logs = LogsServiceClient::connect(grpc.clone()).await.unwrap();
    let mut traces = TraceServiceClient::connect(grpc.clone()).await.unwrap();
    let mut metrics = MetricsServiceClient::connect(grpc.clone()).await.unwrap();
    let r = logs
        .export(bearer(
            tonic::Request::new(synth::logs_request(1, 2, 50, BASE, 1_000_000)),
            ACME_INGEST,
        ))
        .await
        .unwrap();
    assert!(r.get_ref().partial_success.is_none());
    let (treq, ids) = synth::traces_request(2, 20, 3, BASE, 1_000_000);
    traces
        .export(bearer(tonic::Request::new(treq), ACME_INGEST))
        .await
        .unwrap();
    metrics
        .export(bearer(
            tonic::Request::new(synth::metrics_request(3, 2, 3, BASE, 1_000_000)),
            ACME_INGEST,
        ))
        .await
        .unwrap();

    // --- Partial success: one invalid span is rejected and reported.
    let (mut bad, _) = synth::traces_request(4, 2, 1, BASE, 1);
    bad.resource_spans[0].scope_spans[0].spans[0].span_id = vec![1, 2, 3];
    let r = traces
        .export(bearer(tonic::Request::new(bad), ACME_INGEST))
        .await
        .unwrap();
    let ps = r
        .get_ref()
        .partial_success
        .as_ref()
        .expect("partial success");
    assert_eq!(ps.rejected_spans, 1);
    assert!(ps.error_message.contains("span_id"));

    // --- Authentication and authorization on gRPC.
    let e = logs
        .export(tonic::Request::new(synth::logs_request(5, 1, 1, BASE, 1)))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::Unauthenticated);
    let e = logs
        .export(bearer(
            tonic::Request::new(synth::logs_request(5, 1, 1, BASE, 1)),
            "wrong",
        ))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::Unauthenticated);
    let e = logs
        .export(bearer(
            tonic::Request::new(synth::logs_request(5, 1, 1, BASE, 1)),
            ACME_QUERY,
        ))
        .await
        .unwrap_err();
    assert_eq!(
        e.code(),
        Code::PermissionDenied,
        "query-only key cannot ingest"
    );
    let mut spoof = bearer(
        tonic::Request::new(synth::logs_request(5, 1, 1, BASE, 1)),
        ACME_INGEST,
    );
    spoof
        .metadata_mut()
        .insert("x-tenant-id", MetadataValue::from_static("globex"));
    assert_eq!(
        logs.export(spoof).await.unwrap_err().code(),
        Code::PermissionDenied,
        "tenant header cannot override key"
    );

    // --- Query over HTTP.
    assert_eq!(count(&http, &base, ACME_QUERY, "logs").await, 100);
    assert_eq!(count(&http, &base, ACME_QUERY, "spans").await, 60 + 1);
    assert_eq!(count(&http, &base, ACME_QUERY, "metrics").await, 5 * 2 * 3);
    let r = http
        .get(format!("{base}/api/v1/traces/{}", hex_lower(&ids[0])))
        .bearer_auth(ACME_QUERY)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let v: serde_json::Value = r.json().await.unwrap();
    assert_eq!(v["row_count"], 3);
    assert_eq!(v["rows"][0]["trace_id"], hex_lower(&ids[0]));
    assert!(
        v["rows"][0]["attributes"].is_object(),
        "map columns render as JSON objects: {}",
        v["rows"][0]
    );

    // --- Cross-tenant isolation through every API.
    assert_eq!(count(&http, &base, GLOBEX_ALL, "spans").await, 0);
    let r = http
        .get(format!("{base}/api/v1/traces/{}", hex_lower(&ids[0])))
        .bearer_auth(GLOBEX_ALL)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 404);
    let (s, _) = sql(&http, &base, ACME_INGEST, "SELECT 1").await;
    assert_eq!(s, 403, "ingest-only key cannot query");
    let (s, _) = sql(&http, &base, "nope", "SELECT 1").await;
    assert_eq!(s, 401);
    let r = http
        .post(format!("{base}/api/v1/query"))
        .bearer_auth(GLOBEX_ALL)
        .header("x-tenant-id", "acme")
        .json(&serde_json::json!({"sql": "SELECT count(*) FROM spans"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let (s, v) = sql(&http, &base, ACME_QUERY, "DROP TABLE spans").await;
    assert_eq!(s, 400, "{v}");
    let (s, _) = sql(&http, &base, ACME_QUERY, "SELEC nonsense").await;
    assert_eq!(s, 400);

    // --- OTLP/HTTP with gzip.
    let body = synth::logs_request(6, 1, 7, BASE, 1).encode_to_vec();
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    gz.write_all(&body).unwrap();
    let r = http
        .post(format!("{base}/v1/logs"))
        .bearer_auth(GLOBEX_ALL)
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "gzip")
        .body(gz.finish().unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let resp = ExportLogsServiceResponse::decode(r.bytes().await.unwrap()).unwrap();
    assert!(resp.partial_success.is_none());
    assert_eq!(count(&http, &base, GLOBEX_ALL, "logs").await, 7);
    let r = http
        .post(format!("{base}/v1/logs"))
        .bearer_auth(GLOBEX_ALL)
        .header("content-type", "application/json")
        .body("{}")
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 415);
    let r = http
        .post(format!("{base}/v1/logs"))
        .bearer_auth(GLOBEX_ALL)
        .header("content-type", "application/x-protobuf")
        .body(vec![0xff, 0xff, 0xff])
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);

    // --- Admin endpoints require the admin role.
    let r = http
        .get(format!("{base}/metrics"))
        .bearer_auth(ACME_QUERY)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 403);
    let r = http
        .get(format!("{base}/metrics"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap();
    let text = r.text().await.unwrap();
    assert!(text.contains("vraxelith_engine_ingested_rows"), "{text}");
    assert!(text.contains("vraxelith_query_memory_peak_bytes "));
    assert!(
        text.contains("vraxelith_ingest_requests_total{transport=\"grpc\""),
        "{text}"
    );
    let r = http
        .post(format!("{base}/admin/verify"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let r = http
        .post(format!("{base}/admin/backup"))
        .bearer_auth(ADMIN)
        .json(&serde_json::json!({"name": "../../etc"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 400);
    let r = http
        .post(format!("{base}/admin/backup"))
        .bearer_auth(ADMIN)
        .json(&serde_json::json!({"name": "b1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200, "{}", r.text().await.unwrap());
    assert_eq!(
        http.get(format!("{base}/health/ready"))
            .send()
            .await
            .unwrap()
            .status(),
        200
    );

    // --- Graceful shutdown and restart preserve everything.
    drop((logs, traces, metrics));
    server.shutdown().await.unwrap();
    let (server, _, base) = start(d.path()).await;
    assert_eq!(server.recovery.wal_records_replayed, 0);
    assert_eq!(count(&http, &base, ACME_QUERY, "spans").await, 61);
    assert_eq!(count(&http, &base, GLOBEX_ALL, "logs").await, 7);
    server.shutdown().await.unwrap();

    // --- The backup is an openable, consistent database.
    let mut restored = config(d.path(), "");
    restored.data_dir = d.path().join("backups/b1");
    let s = vraxelith_server::start(restored).await.unwrap();
    let base = format!("http://{}", s.http_addr);
    assert_eq!(count(&http, &base, ACME_QUERY, "spans").await, 61);
    assert_eq!(count(&http, &base, GLOBEX_ALL, "logs").await, 7);
    s.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tls_serves_grpc_and_http() {
    let _ = tokio_rustls::rustls::crypto::ring::default_provider().install_default();
    let d = tempfile::tempdir().unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_pem = cert.cert.pem();
    std::fs::write(d.path().join("cert.pem"), &cert_pem).unwrap();
    std::fs::write(d.path().join("key.pem"), cert.signing_key.serialize_pem()).unwrap();
    let extra = format!(
        "[tls]\ncert_path = \"{}\"\nkey_path = \"{}\"\n",
        d.path().join("cert.pem").display(),
        d.path().join("key.pem").display()
    );
    let server = vraxelith_server::start(config(d.path(), &extra))
        .await
        .unwrap();

    let ca = tonic::transport::Certificate::from_pem(&cert_pem);
    let channel = tonic::transport::Channel::from_shared(format!(
        "https://localhost:{}",
        server.grpc_addr.port()
    ))
    .unwrap()
    .tls_config(
        tonic::transport::ClientTlsConfig::new()
            .ca_certificate(ca)
            .domain_name("localhost"),
    )
    .unwrap()
    .connect()
    .await
    .unwrap();
    let mut logs = LogsServiceClient::new(channel);
    logs.export(bearer(
        tonic::Request::new(synth::logs_request(1, 1, 5, BASE, 1)),
        ACME_INGEST,
    ))
    .await
    .unwrap();

    let http = reqwest::Client::builder()
        .add_root_certificate(reqwest::Certificate::from_pem(cert_pem.as_bytes()).unwrap())
        .resolve("localhost", server.http_addr)
        .build()
        .unwrap();
    let base = format!("https://localhost:{}", server.http_addr.port());
    assert_eq!(count(&http, &base, ACME_QUERY, "logs").await, 5);
    // Plaintext HTTP to the TLS port fails.
    let plain = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .unwrap();
    assert!(
        plain
            .get(format!("http://{}/health/live", server.http_addr))
            .send()
            .await
            .is_err()
    );
    server.shutdown().await.unwrap();
}

/// Client-side mirror of `google.rpc.Status` (fields 1 and 2).
#[derive(Clone, PartialEq, Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn otlp_http_errors_are_google_rpc_status() {
    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path(), "");
    cfg.server.max_request_bytes = 4096;
    // No accepted batch can ever fit in this budget.
    cfg.storage.memtable_flush_bytes = 1;
    cfg.storage.memtable_hard_limit_bytes = 1;
    let s = vraxelith_server::start(cfg).await.unwrap();
    let base = format!("http://{}", s.http_addr);
    let http = reqwest::Client::new();
    let small = synth::logs_request(1, 1, 2, BASE, 1).encode_to_vec();
    let gzip = |b: &[u8]| {
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(b).unwrap();
        gz.finish().unwrap()
    };
    let bomb = gzip(&vec![0u8; 64 << 10]);
    assert!(bomb.len() < 4096);

    struct Case {
        what: &'static str,
        key: Option<&'static str>,
        content_type: &'static str,
        encoding: Option<&'static str>,
        body: Vec<u8>,
        status: u16,
        code: i32,
    }
    let cases = [
        Case {
            what: "missing key",
            key: None,
            content_type: "application/x-protobuf",
            encoding: None,
            body: small.clone(),
            status: 401,
            code: 16,
        },
        Case {
            what: "wrong role",
            key: Some(ACME_QUERY),
            content_type: "application/x-protobuf",
            encoding: None,
            body: small.clone(),
            status: 403,
            code: 7,
        },
        Case {
            what: "json body",
            key: Some(GLOBEX_ALL),
            content_type: "application/json",
            encoding: None,
            body: b"{}".to_vec(),
            status: 415,
            code: 3,
        },
        Case {
            what: "bad protobuf",
            key: Some(GLOBEX_ALL),
            content_type: "application/x-protobuf",
            encoding: None,
            body: vec![0xff; 3],
            status: 400,
            code: 3,
        },
        Case {
            what: "bad gzip",
            key: Some(GLOBEX_ALL),
            content_type: "application/x-protobuf",
            encoding: Some("gzip"),
            body: vec![1, 2, 3],
            status: 400,
            code: 3,
        },
        Case {
            what: "body over limit",
            key: Some(GLOBEX_ALL),
            content_type: "application/x-protobuf",
            encoding: None,
            body: vec![0; 8192],
            status: 413,
            code: 8,
        },
        Case {
            what: "decompressed over limit",
            key: Some(GLOBEX_ALL),
            content_type: "application/x-protobuf",
            encoding: Some("gzip"),
            body: bomb,
            status: 413,
            code: 8,
        },
        Case {
            what: "accepted batch larger than memtable limit",
            key: Some(GLOBEX_ALL),
            content_type: "application/x-protobuf",
            encoding: None,
            body: small.clone(),
            status: 400,
            code: 3,
        },
    ];
    for c in cases {
        let mut r = http
            .post(format!("{base}/v1/logs"))
            .header("content-type", c.content_type)
            .body(c.body);
        if let Some(k) = c.key {
            r = r.bearer_auth(k);
        }
        if let Some(e) = c.encoding {
            r = r.header("content-encoding", e);
        }
        let r = r.send().await.unwrap();
        assert_eq!(r.status().as_u16(), c.status, "{}", c.what);
        assert_eq!(
            r.headers().get("content-type").unwrap(),
            "application/x-protobuf",
            "{}",
            c.what
        );
        assert!(r.headers().get("retry-after").is_none(), "{}", c.what);
        let st = RpcStatus::decode(r.bytes().await.unwrap()).unwrap();
        assert_eq!(st.code, c.code, "{}: {}", c.what, st.message);
        assert!(!st.message.is_empty(), "{}", c.what);
    }
    let e = LogsServiceClient::connect(format!("http://{}", s.grpc_addr))
        .await
        .unwrap()
        .export(bearer(
            tonic::Request::new(synth::logs_request(1, 1, 2, BASE, 1)),
            GLOBEX_ALL,
        ))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::InvalidArgument);
    assert!(e.message().contains("split"));

    // Errors from routing, outside any handler, are converted too.
    let r = http.get(format!("{base}/v1/traces")).send().await.unwrap();
    assert_eq!(r.status().as_u16(), 405);
    assert_eq!(
        RpcStatus::decode(r.bytes().await.unwrap()).unwrap().code,
        12
    );
    s.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn feasible_size_refusals_are_retryable_and_write_no_wal_record() {
    let d = tempfile::tempdir().unwrap();
    let large = synth::logs_request(2, 1, 200, BASE, 1);
    let bytes = vraxelith_model::convert_logs(&large, 0)
        .unwrap()
        .batch
        .get_array_memory_size();
    let mut cfg = config(d.path(), "");
    cfg.storage.memtable_hard_limit_bytes = bytes;
    cfg.storage.memtable_flush_bytes = bytes;
    let s = vraxelith_server::start(cfg).await.unwrap();
    let mut logs = LogsServiceClient::connect(format!("http://{}", s.grpc_addr))
        .await
        .unwrap();
    logs.export(bearer(
        tonic::Request::new(synth::logs_request(1, 1, 1, BASE, 1)),
        ACME_INGEST,
    ))
    .await
    .unwrap();
    let http = reqwest::Client::new();
    let base = format!("http://{}", s.http_addr);
    // Globex's first batch cannot fit beside Acme's floor, even after a
    // flush. The same batch from Acme only needs existing data to flush.
    for (key, reason) in [(GLOBEX_ALL, "share"), (ACME_INGEST, "capacity")] {
        let r = http
            .post(format!("{base}/v1/logs"))
            .bearer_auth(key)
            .header("content-type", "application/x-protobuf")
            .body(large.encode_to_vec())
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 503);
        assert_eq!(r.headers()["retry-after"], "1");
        let st = RpcStatus::decode(r.bytes().await.unwrap()).unwrap();
        assert_eq!(st.code, 14);
        assert!(st.message.contains(reason), "{}", st.message);
    }
    let e = logs
        .export(bearer(tonic::Request::new(large), GLOBEX_ALL))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::Unavailable);
    assert!(e.message().contains("share"));

    let stats: serde_json::Value = http
        .get(format!("{base}/admin/stats"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["wal_committed_seq"], 1);
    assert_eq!(stats["admission_refusals_by_tenant"]["globex"]["share"], 2);
    assert_eq!(stats["admission_refusals_by_tenant"]["acme"]["capacity"], 1);
    s.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pinned_input_is_retryable_and_tenant_breakdown_is_admin_only() {
    let d = tempfile::tempdir().unwrap();
    let req = synth::logs_request(7, 1, 100, BASE, 1);
    let bytes = vraxelith_model::convert_logs(&req, 0)
        .unwrap()
        .batch
        .get_array_memory_size();
    let mut cfg = config(d.path(), "");
    cfg.storage.memtable_hard_limit_bytes = bytes + bytes / 2;
    cfg.storage.memtable_flush_bytes = cfg.storage.memtable_hard_limit_bytes;
    let server = vraxelith_server::start(cfg).await.unwrap();
    let mut logs = LogsServiceClient::connect(format!("http://{}", server.grpc_addr))
        .await
        .unwrap();
    logs.export(bearer(tonic::Request::new(req.clone()), ACME_INGEST))
        .await
        .unwrap();
    let key = vraxelith_storage::StreamKey::new("acme", vraxelith_model::Signal::Logs);
    let snap = server.engine().snapshot(&key);
    server.engine().flush(true).await.unwrap();
    let http = reqwest::Client::new();
    let base = format!("http://{}", server.http_addr);
    let response = http
        .post(format!("{base}/v1/logs"))
        .bearer_auth(GLOBEX_ALL)
        .header("content-type", "application/x-protobuf")
        .body(req.encode_to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 503);
    assert_eq!(response.headers()["retry-after"], "1");
    let error = logs
        .export(bearer(tonic::Request::new(req.clone()), GLOBEX_ALL))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::Unavailable);
    assert!(error.message().contains("readers"));
    let stats: serde_json::Value = http
        .get(format!("{base}/admin/stats"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["wal_committed_seq"], 1);
    assert_eq!(stats["memtable_bytes"], 0);
    assert_eq!(stats["memtable_retained_bytes_by_tenant"]["acme"], bytes);
    let metrics = http
        .get(format!("{base}/metrics"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    for kind in ["retained", "charged"] {
        assert!(metrics.contains(&format!("vraxelith_engine_memtable_{kind}_bytes {bytes}\n")));
    }
    assert!(!metrics.contains("acme") && !metrics.contains("globex"));
    drop(snap);
    logs.export(bearer(tonic::Request::new(req), GLOBEX_ALL))
        .await
        .unwrap();
    assert_eq!(server.engine().stats().wal_committed_seq, 2);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_query_contention_is_retryable_over_http() {
    use datafusion::execution::memory_pool::MemoryConsumer;

    let d = tempfile::tempdir().unwrap();
    let mut cfg = config(d.path(), "");
    let limit = 128 << 20;
    cfg.query.shared_memory_limit_bytes = limit;
    let server = vraxelith_server::start(cfg).await.unwrap();
    server
        .engine()
        .ingest(
            "acme",
            vraxelith_storage::OtlpRequest::Logs(synth::logs_request(1, 1, 500, BASE, 1)),
        )
        .await
        .unwrap();

    let busy = MemoryConsumer::new("competing query").register(
        server
            .state
            .query
            .session("globex")
            .unwrap()
            .task_ctx()
            .memory_pool(),
    );
    busy.try_grow(limit).unwrap();
    let http = reqwest::Client::new();
    let query = || {
        http.post(format!("http://{}/api/v1/query", server.http_addr))
        .bearer_auth(ACME_QUERY)
        .json(&serde_json::json!({
            "sql": "SELECT count(*) AS n FROM logs a JOIN logs b ON a.service_name = b.service_name"
        }))
    };
    let refused = query().send().await.unwrap();
    assert_eq!(refused.status(), 429);
    assert_eq!(refused.headers()["retry-after"], "1");
    drop(busy);
    let retry = query().send().await.unwrap();
    assert_eq!(retry.status(), 200);
    let result: serde_json::Value = retry.json().await.unwrap();
    assert_eq!(result["rows"][0]["n"], 500 * 500);
    server.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shared_query_limit_reaches_http_without_affecting_ingest() {
    let d = tempfile::tempdir().unwrap();
    let cfg = config(d.path(), "[query]\nshared_memory_limit_bytes = 1");
    let server = vraxelith_server::start(cfg).await.unwrap();
    let base = format!("http://{}", server.http_addr);
    let http = reqwest::Client::new();
    let mut logs = LogsServiceClient::connect(format!("http://{}", server.grpc_addr))
        .await
        .unwrap();
    logs.export(bearer(
        tonic::Request::new(synth::logs_request(1, 1, 500, BASE, 1)),
        ACME_INGEST,
    ))
    .await
    .unwrap();
    let (status, body) = sql(
        &http,
        &base,
        ACME_QUERY,
        "SELECT a.body, b.body AS other FROM logs a
         JOIN logs b ON a.severity_number = b.severity_number",
    )
    .await;
    assert_eq!(status, 400, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("shared query memory"),
        "{body}"
    );
    assert_eq!(sql(&http, &base, ACME_QUERY, "SELECT 1").await.0, 200);
    let stats: serde_json::Value = http
        .get(format!("{base}/admin/stats"))
        .bearer_auth(ADMIN)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(stats["query_memory_limit_bytes"], 1);
    assert_eq!(stats["query_memory_reserved_bytes"], 0);
    server.shutdown().await.unwrap();
}

/// Non-finite metric values through the real HTTP query endpoint. One gauge
/// with a finite value, NaN, +Infinity, -Infinity, a no-recorded-value
/// point (staleness marker, flags bit 0) and an integer point (whose
/// `value_double` is a genuine SQL NULL), plus a literal NULL column.
///
/// JSON contract (`docs/operations.md`, "Query results as JSON"): finite
/// floats are JSON numbers; NaN, +Infinity and -Infinity are the strings
/// "NaN", "Infinity", "-Infinity"; SQL NULLs keep the existing behavior
/// (the key is omitted from the row). The staleness marker is a NULL value
/// with flags & 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_finite_metric_values_round_trip_through_the_http_query_endpoint() {
    use opentelemetry_proto::tonic::collector::metrics::v1::ExportMetricsServiceRequest;
    use opentelemetry_proto::tonic::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric::Data,
        number_data_point::Value,
    };
    let d = tempfile::tempdir().unwrap();
    let (server, _grpc, base) = start(d.path()).await;
    let point = |i: u64, value: Option<Value>, flags: u32| NumberDataPoint {
        time_unix_nano: BASE + i * 1_000_000_000,
        value,
        flags,
        ..Default::default()
    };
    let req = ExportMetricsServiceRequest {
        resource_metrics: vec![ResourceMetrics {
            scope_metrics: vec![ScopeMetrics {
                metrics: vec![Metric {
                    name: "g".into(),
                    data: Some(Data::Gauge(Gauge {
                        data_points: vec![
                            point(1, Some(Value::AsDouble(1.5)), 0),
                            point(2, Some(Value::AsDouble(f64::NAN)), 0),
                            point(3, Some(Value::AsDouble(f64::INFINITY)), 0),
                            point(4, Some(Value::AsDouble(f64::NEG_INFINITY)), 0),
                            point(5, None, 1), // no recorded value
                            point(6, Some(Value::AsInt(7)), 0),
                        ],
                    })),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    };
    let http = reqwest::Client::new();
    let r = http
        .post(format!("{base}/v1/metrics"))
        .bearer_auth(ACME_INGEST)
        .header("content-type", "application/x-protobuf")
        .body(req.encode_to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);

    // Raw text first: what the client actually receives.
    let r = http
        .post(format!("{base}/api/v1/query"))
        .bearer_auth(ACME_QUERY)
        .json(&serde_json::json!({ "sql":
            "SELECT value_double, value_double IS NULL AS is_null, \
             isnan(value_double) AS is_nan, value_int, flags, \
             CAST(NULL AS DOUBLE) AS null_control \
             FROM metrics WHERE metric_name = 'g' ORDER BY timestamp" }))
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 200);
    let text = r.text().await.unwrap();
    eprintln!("HTTP /api/v1/query body: {text}");
    let v: serde_json::Value = serde_json::from_str(&text)
        .unwrap_or_else(|e| panic!("response is not valid JSON ({e}): {text}"));
    let rows = v["rows"].as_array().unwrap();
    assert_eq!(v["row_count"], 6);
    assert_eq!(rows.len(), 6);
    let field = |i: usize, k: &str| rows[i].get(k).cloned();
    // What the database knows: IS NULL only for the two genuine NULLs.
    let is_null: Vec<bool> = rows
        .iter()
        .map(|r| r["is_null"].as_bool().unwrap())
        .collect();
    assert_eq!(is_null, [false, false, false, false, true, true]);
    assert_eq!(field(1, "is_nan"), Some(true.into()));
    // What the client receives.
    assert_eq!(field(0, "value_double"), Some(serde_json::json!(1.5)));
    assert_eq!(field(1, "value_double"), Some("NaN".into()));
    assert_eq!(field(2, "value_double"), Some("Infinity".into()));
    assert_eq!(field(3, "value_double"), Some("-Infinity".into()));
    // Genuine SQL NULLs: key omitted, as before.
    assert_eq!(field(4, "value_double"), None);
    assert_eq!(field(5, "value_double"), None);
    for r in rows {
        assert!(r.get("null_control").is_none(), "{r}");
    }
    // The staleness marker is told apart from the integer point by flags
    // (and value_int).
    assert_eq!(field(4, "flags"), Some(1.into()));
    assert_eq!(field(4, "value_int"), None);
    assert_eq!(field(5, "flags"), Some(0.into()));
    assert_eq!(field(5, "value_int"), Some(7.into()));
    // Unrelated fields keep their JSON types.
    for (i, r) in rows.iter().enumerate().take(4) {
        assert_eq!(r["flags"], 0, "row {i}");
        assert!(r.get("value_int").is_none(), "row {i}");
    }
    server.shutdown().await.unwrap();
}
