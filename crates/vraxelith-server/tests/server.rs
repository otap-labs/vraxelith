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
