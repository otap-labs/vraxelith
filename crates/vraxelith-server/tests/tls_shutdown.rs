//! Graceful shutdown of the HTTPS listener, through the real TLS server.
//!
//! The Tokio runtime stays alive after `ServerHandle::shutdown()` returns,
//! so a connection task that outlives shutdown is observable: it would
//! still answer, still hold its socket, and keep the storage engine (and
//! its data-directory lock) alive. Every wait is bounded.
//!
//! A request is held "active" by sending its headers and part of its body:
//! the OTLP handler waits for the rest, under the client's control.

use std::sync::Arc;
use std::time::{Duration, Instant};

use prost::Message;
use sha2::Digest;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use vraxelith_model::{Signal, synth};
use vraxelith_server::{Config, ServerHandle};
use vraxelith_storage::{Engine, StreamKey};

const BASE: u64 = 1_700_000_000_000_000_000;
const INGEST: &str = "acme-ingest-key-0123456789";
const WAIT: Duration = Duration::from_secs(10);

struct Tls {
    _dir: tempfile::TempDir,
    config: Config,
    connector: TlsConnector,
    /// The same, offering only HTTP/2 (ALPN `h2`).
    h2: TlsConnector,
}

/// A TLS server config (self-signed `localhost`) with `grace`, and a
/// client connector that trusts it.
fn setup(grace: &str) -> Tls {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let d = tempfile::tempdir().unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    std::fs::write(d.path().join("cert.pem"), cert.cert.pem()).unwrap();
    std::fs::write(d.path().join("key.pem"), cert.signing_key.serialize_pem()).unwrap();
    let data = d.path().join("data");
    let text = format!(
        r#"
data_dir = "{data}"
[server]
grpc_addr = "127.0.0.1:0"
http_addr = "127.0.0.1:0"
shutdown_grace = "{grace}"
[storage]
maintenance_interval = "50ms"
[[auth.keys]]
id = "acme-ingest"
sha256 = "{key}"
tenant = "acme"
roles = ["ingest"]
[tls]
cert_path = "{cert}"
key_path = "{pkey}"
"#,
        data = data.display(),
        key = hex::encode(sha2::Sha256::digest(INGEST.as_bytes())),
        cert = d.path().join("cert.pem").display(),
        pkey = d.path().join("key.pem").display(),
    );
    let config = Config::from_toml(&text).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let client = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut h2 = client.clone();
    h2.alpn_protocols = vec![b"h2".to_vec()];
    Tls {
        _dir: d,
        config,
        connector: TlsConnector::from(Arc::new(client)),
        h2: TlsConnector::from(Arc::new(h2)),
    }
}

type TlsStream = tokio_rustls::client::TlsStream<TcpStream>;

async fn connect(t: &Tls, server: &ServerHandle) -> TlsStream {
    connect_with(&t.connector, server).await
}

async fn connect_with(c: &TlsConnector, server: &ServerHandle) -> TlsStream {
    let tcp = TcpStream::connect(server.http_addr).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    tokio::time::timeout(WAIT, c.connect(name, tcp))
        .await
        .expect("TLS handshake")
        .unwrap()
}

/// An OTLP/HTTP logs request of `rows` rows: (head, body).
fn ingest_request(rows: usize) -> (Vec<u8>, Vec<u8>) {
    let body = synth::logs_request(1, 1, rows, BASE, 1_000_000).encode_to_vec();
    let head = format!(
        "POST /v1/logs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {INGEST}\r\n\
         Content-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    (head.into_bytes(), body)
}

const LIVE: &[u8] = b"GET /health/live HTTP/1.1\r\nHost: localhost\r\n\r\n";

/// One HTTP/1.1 response: (status, body). Errors if the connection ends
/// first.
async fn read_response<S: AsyncRead + Unpin>(s: &mut S) -> std::io::Result<(u16, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    let head_end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let status: u16 = head.split_whitespace().nth(1).unwrap().parse().unwrap();
    let len: usize = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().unwrap())
        })
        .unwrap_or(0);
    while buf.len() < head_end + len {
        let n = s.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Ok((status, buf[head_end..head_end + len].to_vec()))
}

/// What a client sees when it tries to use a connection: `Closed` if the
/// server has closed it (EOF or a reset), `Answered` if it still serves,
/// `Open` if nothing happens within the bound.
#[derive(Debug, PartialEq)]
enum Conn {
    Closed,
    Answered(u16),
    Open,
}

async fn probe<S: AsyncRead + AsyncWrite + Unpin>(s: &mut S, request: Option<&[u8]>) -> Conn {
    if let Some(r) = request
        && (s.write_all(r).await.is_err() || s.flush().await.is_err())
    {
        return Conn::Closed;
    }
    match tokio::time::timeout(Duration::from_secs(3), read_response(s)).await {
        Ok(Ok((status, _))) => Conn::Answered(status),
        Ok(Err(_)) => Conn::Closed,
        Err(_) => Conn::Open,
    }
}

/// Whether the server has closed a raw TCP connection (EOF or reset).
async fn tcp_closed(s: &mut TcpStream) -> Conn {
    let mut b = [0u8; 64];
    match tokio::time::timeout(Duration::from_secs(3), s.read(&mut b)).await {
        Ok(Ok(0)) | Ok(Err(_)) => Conn::Closed,
        Ok(Ok(_)) => Conn::Answered(0),
        Err(_) => Conn::Open,
    }
}

/// Opening the data directory with a fresh engine: `Ok` once every holder
/// of the previous engine (and its directory lock) is gone.
async fn reopen(t: &Tls) -> Result<u64, String> {
    match Engine::open(t.config.engine_config().unwrap()).await {
        Ok((e, _)) => {
            let snap = e.snapshot(&StreamKey::new("acme", Signal::Logs));
            let rows = snap.segments.iter().map(|s| s.meta.rows).sum::<u64>()
                + snap.mem.iter().map(|b| b.num_rows() as u64).sum::<u64>();
            e.shutdown().await.unwrap();
            Ok(rows)
        }
        Err(e) => Err(e.to_string()),
    }
}

/// An HTTPS request in progress when shutdown begins completes: shutdown
/// waits for it, the client receives the full response, and its rows are
/// durable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_active_https_request_finishes_within_the_grace_period() {
    let t = setup("10s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let mut c = connect(&t, &server).await;
    let (head, body) = ingest_request(7);
    c.write_all(&head).await.unwrap();
    c.write_all(&body[..body.len() / 2]).await.unwrap();
    c.flush().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    let shutdown = tokio::spawn(server.shutdown());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let waited = !shutdown.is_finished();
    c.write_all(&body[body.len() / 2..]).await.unwrap();
    c.flush().await.unwrap();
    let response = tokio::time::timeout(WAIT, read_response(&mut c)).await;
    let done = tokio::time::timeout(WAIT, shutdown).await;
    let after = probe(&mut c, None).await;
    let rows = reopen(&t).await;
    eprintln!(
        "observed: shutdown still waiting after 500 ms: {waited}; response: {response:?}; \
         shutdown: {:?} after {:?}; connection after: {after:?}; reopen: {rows:?}",
        done.as_ref().map(|r| r.as_ref().map(|x| x.is_ok())),
        started.elapsed()
    );
    assert!(waited, "shutdown waited for the request in progress");
    let (status, _) = response
        .expect("response within bound")
        .expect("full response");
    assert_eq!(status, 200);
    done.expect("shutdown returns").unwrap().unwrap();
    assert_eq!(after, Conn::Closed, "the connection is closed after it");
    assert_eq!(rows, Ok(7), "the request's rows are durable");
}

/// An idle keep-alive HTTPS connection is closed by shutdown: after
/// `shutdown()` returns it serves nothing, and a fresh engine can open the
/// same data directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_keep_alive_connection_is_closed_by_shutdown() {
    let t = setup("10s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let mut c = connect(&t, &server).await;
    assert_eq!(probe(&mut c, Some(LIVE)).await, Conn::Answered(200));

    let started = Instant::now();
    tokio::time::timeout(WAIT, server.shutdown())
        .await
        .expect("shutdown returns")
        .unwrap();
    let took = started.elapsed();
    let after = probe(&mut c, Some(LIVE)).await;
    let reopened = reopen(&t).await;
    eprintln!("observed: shutdown took {took:?}; next request: {after:?}; reopen: {reopened:?}");
    assert_eq!(after, Conn::Closed, "no request is served after shutdown");
    assert!(reopened.is_ok(), "data directory released: {reopened:?}");
}

/// The grace period expires: a request still incomplete and a client that
/// opened TCP but never started TLS are both closed when it ends, shutdown
/// returns then (not before, not at the 10 s handshake timeout), and their
/// tasks release the engine.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unfinished_connections_are_closed_when_the_grace_period_expires() {
    const GRACE: Duration = Duration::from_secs(1);
    let t = setup("1s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let mut held = connect(&t, &server).await;
    let (head, body) = ingest_request(3);
    held.write_all(&head).await.unwrap();
    held.write_all(&body[..body.len() / 2]).await.unwrap();
    held.flush().await.unwrap();
    let mut no_handshake = TcpStream::connect(server.http_addr).await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    tokio::time::timeout(WAIT, server.shutdown())
        .await
        .expect("shutdown returns")
        .unwrap();
    let took = started.elapsed();
    let held_after = probe(&mut held, None).await;
    let raw_after = tcp_closed(&mut no_handshake).await;
    let reopened = reopen(&t).await;
    eprintln!(
        "observed: shutdown took {took:?}; held request: {held_after:?}; \
         TCP without handshake: {raw_after:?}; reopen: {reopened:?}"
    );
    assert!(
        took >= GRACE,
        "shutdown waited for the grace period: {took:?}"
    );
    assert!(took < GRACE + Duration::from_secs(3), "{took:?}");
    assert_eq!(
        held_after,
        Conn::Closed,
        "the held request's connection is closed"
    );
    assert_eq!(
        raw_after,
        Conn::Closed,
        "the handshake-less connection is closed"
    );
    assert!(
        reopened.is_ok(),
        "connection tasks released the engine: {reopened:?}"
    );
}

/// HTTP/2 over TLS (ALPN `h2`): a request stream in progress when shutdown
/// begins completes (hyper runs it on a stream task), then the connection
/// closes, and the engine is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_http2_request_finishes_and_its_connection_closes() {
    use bytes::Bytes;
    use http_body_util::{BodyExt, StreamBody};
    use hyper::body::Frame;

    let t = setup("10s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let tls = connect_with(&t.h2, &server).await;
    assert_eq!(tls.get_ref().1.alpn_protocol(), Some(&b"h2"[..]));
    let (mut sender, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(tls),
    )
    .await
    .unwrap();
    let driver = tokio::spawn(conn);

    let (_, body) = ingest_request(7);
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(2);
    let frames = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|b| (Ok::<_, std::convert::Infallible>(Frame::data(b)), rx))
    });
    let req = hyper::Request::post("https://localhost/v1/logs")
        .header("authorization", format!("Bearer {INGEST}"))
        .header("content-type", "application/x-protobuf")
        .header("content-length", body.len())
        .body(StreamBody::new(Box::pin(frames)))
        .unwrap();
    tx.send(Bytes::copy_from_slice(&body[..body.len() / 2]))
        .await
        .unwrap();
    let response = tokio::spawn(sender.send_request(req));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let shutdown = tokio::spawn(server.shutdown());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let waited = !shutdown.is_finished();
    tx.send(Bytes::copy_from_slice(&body[body.len() / 2..]))
        .await
        .unwrap();
    drop(tx);
    let response = tokio::time::timeout(WAIT, response).await;
    let status = match &response {
        Ok(Ok(Ok(r))) => Some(r.status().as_u16()),
        _ => None,
    };
    if let Ok(Ok(Ok(r))) = response {
        let _ = r.into_body().collect().await;
    }
    let done = tokio::time::timeout(WAIT, shutdown).await;
    let closed = tokio::time::timeout(Duration::from_secs(3), driver)
        .await
        .is_ok();
    let rows = reopen(&t).await;
    eprintln!(
        "observed (h2): shutdown still waiting after 500 ms: {waited}; status: {status:?}; \
         connection closed: {closed}; reopen: {rows:?}"
    );
    assert!(waited, "shutdown waited for the stream in progress");
    assert_eq!(status, Some(200));
    done.expect("shutdown returns").unwrap().unwrap();
    assert!(closed, "the HTTP/2 connection is closed after shutdown");
    assert_eq!(rows, Ok(7));
}
