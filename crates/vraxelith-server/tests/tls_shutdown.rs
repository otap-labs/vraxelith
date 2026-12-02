//! Graceful shutdown of the HTTPS listener, through the real TLS server.
//!
//! The Tokio runtime stays alive after `ServerHandle::shutdown()` returns,
//! so a connection task that outlives shutdown is observable: it would
//! still answer, still hold its socket, and keep the storage engine (and
//! its data-directory lock) alive. Every wait is bounded.
//!
//! A request is held "active" by sending its headers and part of its body:
//! the OTLP handler waits for the rest, under the client's control.

mod tls_common;

use std::time::{Duration, Instant};

use tls_common::*;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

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
