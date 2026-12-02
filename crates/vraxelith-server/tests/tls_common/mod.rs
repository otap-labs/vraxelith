//! Helpers for the HTTPS shutdown tests: a TLS server config, a raw
//! HTTP/1.1 client over TLS, connection probes and data-directory reopen.

#![allow(dead_code)]

use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use sha2::Digest;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;
use tokio_rustls::rustls;
use vraxelith_model::{Signal, synth};
use vraxelith_server::{Config, ServerHandle};
use vraxelith_storage::{Engine, StreamKey};

pub const BASE: u64 = 1_700_000_000_000_000_000;
pub const INGEST: &str = "acme-ingest-key-0123456789";
pub const WAIT: Duration = Duration::from_secs(10);

pub struct Tls {
    _dir: tempfile::TempDir,
    pub config: Config,
    pub connector: TlsConnector,
    /// The same, offering only HTTP/2 (ALPN `h2`).
    pub h2: TlsConnector,
}

/// A TLS server config (self-signed `localhost`) with `grace`, and a
/// client connector that trusts it.
pub fn setup(grace: &str) -> Tls {
    setup_with(grace, true)
}

/// The same server config without TLS (plaintext HTTP and gRPC).
pub fn setup_plain(grace: &str) -> Tls {
    setup_with(grace, false)
}

fn setup_with(grace: &str, tls: bool) -> Tls {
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
{tls}
"#,
        data = data.display(),
        key = hex::encode(sha2::Sha256::digest(INGEST.as_bytes())),
        tls = if tls {
            format!(
                "[tls]\ncert_path = \"{}\"\nkey_path = \"{}\"",
                d.path().join("cert.pem").display(),
                d.path().join("key.pem").display()
            )
        } else {
            String::new()
        },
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

pub type TlsStream = tokio_rustls::client::TlsStream<TcpStream>;

pub async fn connect(t: &Tls, server: &ServerHandle) -> TlsStream {
    connect_with(&t.connector, server).await
}

pub async fn connect_with(c: &TlsConnector, server: &ServerHandle) -> TlsStream {
    let tcp = TcpStream::connect(server.http_addr).await.unwrap();
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    tokio::time::timeout(WAIT, c.connect(name, tcp))
        .await
        .expect("TLS handshake")
        .unwrap()
}

/// An OTLP/HTTP logs request of `rows` rows: (head, body).
pub fn ingest_request(rows: usize) -> (Vec<u8>, Vec<u8>) {
    let body = synth::logs_request(1, 1, rows, BASE, 1_000_000).encode_to_vec();
    let head = format!(
        "POST /v1/logs HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {INGEST}\r\n\
         Content-Type: application/x-protobuf\r\nContent-Length: {}\r\n\r\n",
        body.len()
    );
    (head.into_bytes(), body)
}

pub const LIVE: &[u8] = b"GET /health/live HTTP/1.1\r\nHost: localhost\r\n\r\n";

/// One HTTP/1.1 response: (status, body). Errors if the connection ends
/// first.
pub async fn read_response<S: AsyncRead + Unpin>(s: &mut S) -> std::io::Result<(u16, Vec<u8>)> {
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
pub enum Conn {
    Closed,
    Answered(u16),
    Open,
}

pub async fn probe<S: AsyncRead + AsyncWrite + Unpin>(s: &mut S, request: Option<&[u8]>) -> Conn {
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
pub async fn tcp_closed(s: &mut TcpStream) -> Conn {
    let mut b = [0u8; 64];
    match tokio::time::timeout(Duration::from_secs(3), s.read(&mut b)).await {
        Ok(Ok(0)) | Ok(Err(_)) => Conn::Closed,
        Ok(Ok(_)) => Conn::Answered(0),
        Err(_) => Conn::Open,
    }
}

/// Opening the data directory with a fresh engine: `Ok` once every holder
/// of the previous engine (and its directory lock) is gone.
pub async fn reopen(t: &Tls) -> Result<u64, String> {
    reopen_info(t).await.map(|(rows, _)| rows)
}

/// `reopen`, also returning how many WAL records the open replayed (0
/// after a clean engine shutdown).
pub async fn reopen_info(t: &Tls) -> Result<(u64, u64), String> {
    match Engine::open(t.config.engine_config().unwrap()).await {
        Ok((e, info)) => {
            let snap = e.snapshot(&StreamKey::new("acme", Signal::Logs));
            let rows = snap.segments.iter().map(|s| s.meta.rows).sum::<u64>()
                + snap.mem.iter().map(|b| b.num_rows() as u64).sum::<u64>();
            e.shutdown().await.unwrap();
            Ok((rows, info.wal_records_replayed))
        }
        Err(e) => Err(e.to_string()),
    }
}
