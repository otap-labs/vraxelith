//! Graceful shutdown of the plaintext HTTP (axum) and gRPC (tonic)
//! listeners, through the real server with the Tokio runtime kept alive
//! after `ServerHandle::shutdown()` returns. Every wait is bounded.
//!
//! A request is held "active" by sending part of its body (HTTP) or of its
//! gRPC message: the server waits for the rest, under the client's control.
//! Failpoints are process-wide, so every test here holds the `fail`
//! scenario lock and they run one at a time.

mod tls_common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, StreamBody};
use hyper::body::Frame;
use prost::Message;
use tls_common::*;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use vraxelith_model::synth;
use vraxelith_server::ServerHandle;

const EXPORT: &str = "/opentelemetry.proto.collector.logs.v1.LogsService/Export";

/// Blocks the first thread that reaches `fp` until released (bounded).
/// `block_in_place` hands the blocked worker's queued tasks to another
/// thread, so the server's own tasks keep running.
struct Gate {
    reached: Arc<AtomicBool>,
    released: Arc<AtomicBool>,
}

impl Gate {
    fn at(fp: &str) -> Gate {
        let (reached, released) = (
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(false)),
        );
        let (r, rel) = (reached.clone(), released.clone());
        let first = AtomicBool::new(true);
        fail::cfg_callback(fp, move || {
            if first.swap(false, SeqCst) {
                r.store(true, SeqCst);
                tokio::task::block_in_place(|| {
                    let t = Instant::now();
                    while !rel.load(SeqCst) && t.elapsed() < Duration::from_secs(30) {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                });
            }
        })
        .unwrap();
        Gate { reached, released }
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.released.store(true, SeqCst);
    }
}

/// A plaintext HTTP/1.1 OTLP logs request of `rows` rows with only half its
/// body sent: (connection, the rest of the body).
async fn held_http(server: &ServerHandle, rows: usize) -> (TcpStream, Vec<u8>) {
    let mut c = TcpStream::connect(server.http_addr).await.unwrap();
    let (head, body) = ingest_request(rows);
    c.write_all(&head).await.unwrap();
    c.write_all(&body[..body.len() / 2]).await.unwrap();
    c.flush().await.unwrap();
    (c, body[body.len() / 2..].to_vec())
}

/// `rows` rows acknowledged over plaintext HTTP before shutdown.
async fn acknowledged_http(server: &ServerHandle, rows: usize) {
    let mut c = TcpStream::connect(server.http_addr).await.unwrap();
    let (head, body) = ingest_request(rows);
    c.write_all(&[head, body].concat()).await.unwrap();
    let (status, _) = tokio::time::timeout(WAIT, read_response(&mut c))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, 200);
}

type GrpcResponse = tokio::task::JoinHandle<hyper::Result<hyper::Response<hyper::body::Incoming>>>;

/// A gRPC `Export` of `rows` rows over HTTP/2 (prior knowledge) with only
/// half its length-prefixed message sent: (sender of the rest, the rest,
/// response, connection driver).
async fn held_grpc(
    server: &ServerHandle,
    rows: usize,
) -> (
    tokio::sync::mpsc::Sender<Bytes>,
    Vec<u8>,
    GrpcResponse,
    tokio::task::JoinHandle<hyper::Result<()>>,
) {
    let tcp = TcpStream::connect(server.grpc_addr).await.unwrap();
    let (mut sender, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(tcp),
    )
    .await
    .unwrap();
    let driver = tokio::spawn(conn);
    let msg = synth::logs_request(1, 1, rows, BASE, 1_000_000).encode_to_vec();
    let mut framed = vec![0u8];
    framed.extend_from_slice(&(msg.len() as u32).to_be_bytes());
    framed.extend_from_slice(&msg);
    let (tx, rx) = tokio::sync::mpsc::channel::<Bytes>(2);
    let frames = futures::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|b| (Ok::<_, std::convert::Infallible>(Frame::data(b)), rx))
    });
    let req = hyper::Request::post(format!("http://{}{EXPORT}", server.grpc_addr))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .header("authorization", format!("Bearer {INGEST}"))
        .body(StreamBody::new(Box::pin(frames)))
        .unwrap();
    tx.send(Bytes::copy_from_slice(&framed[..framed.len() / 2]))
        .await
        .unwrap();
    let response = tokio::spawn(sender.send_request(req));
    (tx, framed[framed.len() / 2..].to_vec(), response, driver)
}

/// The gRPC status of a completed response (`grpc-status`, from the
/// trailers or a trailers-only response).
async fn grpc_status(r: hyper::Response<hyper::body::Incoming>) -> Option<String> {
    let header = r
        .headers()
        .get("grpc-status")
        .map(|v| v.to_str().unwrap().to_string());
    let collected = r.into_body().collect().await.ok()?;
    header.or_else(|| {
        collected
            .trailers()?
            .get("grpc-status")
            .map(|v| v.to_str().unwrap().to_string())
    })
}

fn teardown() {
    fail::remove("conn-read-after-kill");
}

// ---------------------------------------------------------------- HTTP

/// A plaintext HTTP write still in progress when shutdown begins and
/// completed within the grace period receives success; shutdown waits for
/// it; its rows survive reopening.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_write_within_the_grace_period_succeeds() {
    let scenario = fail::FailScenario::setup();
    let t = setup_plain("10s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let (mut c, rest) = held_http(&server, 7).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let shutdown = tokio::spawn(server.shutdown());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let waited = !shutdown.is_finished();
    c.write_all(&rest).await.unwrap();
    let response = tokio::time::timeout(WAIT, read_response(&mut c)).await;
    let done = tokio::time::timeout(WAIT, shutdown).await;
    let rows = reopen(&t).await;
    eprintln!(
        "observed (HTTP within grace): shutdown waited: {waited}; response: {:?}; shutdown: {:?}; reopen: {rows:?}",
        response
            .as_ref()
            .map(|r| r.as_ref().map(|(s, _)| *s).map_err(|e| e.kind())),
        done.as_ref().map(|r| r
            .as_ref()
            .map(|x| x.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))))
    );
    assert!(waited, "shutdown waited for the write in progress");
    assert_eq!(response.unwrap().unwrap().0, 200);
    done.unwrap().unwrap().expect("shutdown succeeds");
    assert_eq!(rows, Ok(7), "acknowledged rows survive reopening");
    scenario.teardown();
}

/// A plaintext HTTP request held past the deadline has its connection
/// closed; shutdown succeeds after about the grace period, and the data
/// directory then opens at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_request_held_past_the_deadline_is_closed() {
    let scenario = fail::FailScenario::setup();
    let t = setup_plain("1s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let (mut c, _rest) = held_http(&server, 3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    let result = tokio::time::timeout(WAIT, server.shutdown())
        .await
        .expect("shutdown returns");
    let took = started.elapsed();
    let reopened = reopen(&t).await;
    let after = probe(&mut c, None).await;
    eprintln!(
        "observed (HTTP held): shutdown {:?} after {took:?}; reopen: {reopened:?}; connection: {after:?}",
        result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))
    );
    result.expect("shutdown succeeds");
    assert_eq!(
        reopened,
        Ok(0),
        "directory free as soon as shutdown returns"
    );
    assert_eq!(after, Conn::Closed, "the held connection is closed");
    assert!(
        took >= Duration::from_secs(1) && took < Duration::from_secs(4),
        "{took:?}"
    );
    scenario.teardown();
}

/// If an HTTP connection task cannot finish after being closed, shutdown
/// fails naming HTTP, after still shutting the engine down (the rows
/// acknowledged before reopen cleanly once the task ends).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn http_cleanup_failure_is_reported_and_the_engine_still_shuts_down() {
    let scenario = fail::FailScenario::setup();
    let t = setup_plain("1s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    acknowledged_http(&server, 4).await;
    let gate = Gate::at("conn-read-after-kill");
    let (_c, _rest) = held_http(&server, 3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let result = tokio::time::timeout(Duration::from_secs(20), server.shutdown())
        .await
        .expect("shutdown returns within its bound");
    let reached = gate.reached.load(SeqCst);
    drop(gate);
    let reopened = reopen_eventually(&t).await;
    eprintln!(
        "observed (HTTP stuck): gate reached: {reached}; shutdown: {:?}; reopen (rows, replayed): {reopened:?}",
        result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))
    );
    teardown();
    let e = format!(
        "{:#}",
        result.expect_err("shutdown reports the stuck HTTP task")
    );
    assert!(e.contains("HTTP: 1 connection(s) still open"), "{e}");
    assert_eq!(reopened, Ok((4, 0)), "engine shut down cleanly");
    scenario.teardown();
}

// ---------------------------------------------------------------- gRPC

/// A gRPC write in progress when shutdown begins and completed within the
/// grace period receives success (grpc-status 0); its rows survive
/// reopening.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_write_within_the_grace_period_succeeds() {
    let scenario = fail::FailScenario::setup();
    let t = setup_plain("10s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let (tx, rest, response, _driver) = held_grpc(&server, 6).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let shutdown = tokio::spawn(server.shutdown());
    tokio::time::sleep(Duration::from_millis(500)).await;
    let waited = !shutdown.is_finished();
    tx.send(Bytes::from(rest)).await.unwrap();
    drop(tx);
    let status = match tokio::time::timeout(WAIT, response).await {
        Ok(Ok(Ok(r))) => Some((r.status().as_u16(), grpc_status(r).await)),
        _ => None,
    };
    let done = tokio::time::timeout(WAIT, shutdown).await;
    let rows = reopen(&t).await;
    eprintln!(
        "observed (gRPC within grace): shutdown waited: {waited}; status: {status:?}; shutdown: {:?}; reopen: {rows:?}",
        done.as_ref().map(|r| r
            .as_ref()
            .map(|x| x.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))))
    );
    assert!(waited, "shutdown waited for the write in progress");
    assert_eq!(status, Some((200, Some("0".to_string()))), "gRPC success");
    done.unwrap().unwrap().expect("shutdown succeeds");
    assert_eq!(rows, Ok(6), "acknowledged rows survive reopening");
    scenario.teardown();
}

/// A gRPC request held past the deadline has its connection closed;
/// shutdown succeeds after about the grace period, and the data directory
/// then opens at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_request_held_past_the_deadline_is_closed() {
    let scenario = fail::FailScenario::setup();
    let t = setup_plain("1s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let (_tx, _rest, _response, driver) = held_grpc(&server, 3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let started = Instant::now();
    let result = tokio::time::timeout(WAIT, server.shutdown())
        .await
        .expect("shutdown returns");
    let took = started.elapsed();
    let reopened = reopen(&t).await;
    let closed = tokio::time::timeout(Duration::from_secs(3), driver)
        .await
        .is_ok();
    eprintln!(
        "observed (gRPC held): shutdown {:?} after {took:?}; reopen: {reopened:?}; connection closed: {closed}",
        result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))
    );
    result.expect("shutdown succeeds");
    assert_eq!(
        reopened,
        Ok(0),
        "directory free as soon as shutdown returns"
    );
    assert!(closed, "the held connection is closed");
    assert!(
        took >= Duration::from_secs(1) && took < Duration::from_secs(4),
        "{took:?}"
    );
    scenario.teardown();
}

/// If a gRPC connection task cannot finish after being closed, shutdown
/// fails naming gRPC, after still shutting the engine down.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grpc_cleanup_failure_is_reported_and_the_engine_still_shuts_down() {
    let scenario = fail::FailScenario::setup();
    let t = setup_plain("1s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    acknowledged_http(&server, 4).await;
    let gate = Gate::at("conn-read-after-kill");
    let (_tx, _rest, _response, _driver) = held_grpc(&server, 3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let result = tokio::time::timeout(Duration::from_secs(20), server.shutdown())
        .await
        .expect("shutdown returns within its bound");
    let reached = gate.reached.load(SeqCst);
    drop(gate);
    let reopened = reopen_eventually(&t).await;
    eprintln!(
        "observed (gRPC stuck): gate reached: {reached}; shutdown: {:?}; reopen (rows, replayed): {reopened:?}",
        result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))
    );
    teardown();
    let e = format!(
        "{:#}",
        result.expect_err("shutdown reports the stuck gRPC task")
    );
    assert!(e.contains("gRPC: 1 connection(s) still open"), "{e}");
    assert_eq!(reopened, Ok((4, 0)), "engine shut down cleanly");
    scenario.teardown();
}

/// `reopen_info`, retried (bounded) until the directory is free.
async fn reopen_eventually(t: &Tls) -> Result<(u64, u64), String> {
    let started = Instant::now();
    loop {
        let r = reopen_info(t).await;
        if r.is_ok() || started.elapsed() > WAIT {
            return r;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
