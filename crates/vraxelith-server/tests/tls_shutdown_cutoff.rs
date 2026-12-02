//! The forced HTTPS cutoff, made deterministic with failpoints (a separate
//! test binary: failpoints are process-wide).
//!
//! When the grace period ends, the HTTPS listener aborts the connection and
//! HTTP/2 stream tasks it tracks. Registration and the cutoff take one
//! lock, so an HTTP/2 stream task offered across the cutoff is refused,
//! never left running untracked. `https-child-before-register` pauses that
//! registration; `https-after-cutoff` marks the cutoff. The Tokio runtime
//! stays alive after `shutdown()` returns. The tracker-level regression
//! (`server::tests::a_child_registered_across_the_cutoff_is_refused`)
//! checks the single cutoff directly; these check it through the server.

mod tls_common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::Full;
use tls_common::*;
use vraxelith_server::ServerHandle;

/// Blocks the first thread that reaches `fp` until released (bounded), and
/// records that it was reached. The failpoint runs inside a task on a
/// runtime worker; `block_in_place` hands that worker's queued tasks
/// (including its LIFO slot, which other workers cannot steal) to another
/// thread, so blocking here cannot stall the listener's own tasks.
#[derive(Clone)]
struct Gate {
    reached: Arc<AtomicBool>,
    released: Arc<AtomicBool>,
}

impl Gate {
    fn at(fp: &str) -> Gate {
        let g = Gate {
            reached: Arc::default(),
            released: Arc::default(),
        };
        let (r, rel) = (g.reached.clone(), g.released.clone());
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
        g
    }
    fn release(&self) {
        self.released.store(true, SeqCst);
    }
}

impl Drop for Gate {
    fn drop(&mut self) {
        self.release();
    }
}

/// Sets a flag when `fp` is reached.
fn flag_at(fp: &str) -> Arc<AtomicBool> {
    let f = Arc::new(AtomicBool::new(false));
    let g = f.clone();
    fail::cfg_callback(fp, move || g.store(true, SeqCst)).unwrap();
    f
}

async fn until(flag: &AtomicBool, bound: Duration) -> bool {
    let t = Instant::now();
    while !flag.load(SeqCst) {
        if t.elapsed() > bound {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    true
}

/// An HTTP/2 OTLP logs request of `rows` rows, complete, on a new
/// connection: the response future and the connection driver.
async fn h2_request(
    t: &Tls,
    server: &ServerHandle,
    rows: usize,
) -> (
    tokio::task::JoinHandle<hyper::Result<hyper::Response<hyper::body::Incoming>>>,
    tokio::task::JoinHandle<hyper::Result<()>>,
) {
    let tls = connect_with(&t.h2, server).await;
    let (mut sender, conn) = hyper::client::conn::http2::handshake(
        hyper_util::rt::TokioExecutor::new(),
        hyper_util::rt::TokioIo::new(tls),
    )
    .await
    .unwrap();
    let driver = tokio::spawn(conn);
    let (_, body) = ingest_request(rows);
    let req = hyper::Request::post("https://localhost/v1/logs")
        .header("authorization", format!("Bearer {INGEST}"))
        .header("content-type", "application/x-protobuf")
        .body(Full::new(Bytes::from(body)))
        .unwrap();
    (tokio::spawn(sender.send_request(req)), driver)
}

fn teardown() {
    fail::remove("https-child-before-register");
    fail::remove("https-after-cutoff");
}

/// An HTTP/2 stream whose task registration is paused across the forced
/// cutoff is refused when it resumes: its request never runs. Shutdown
/// returns success only once every tracked task has exited (it is still
/// waiting while the registration is paused), and the data directory then
/// reopens at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_http2_stream_registered_across_the_cutoff_is_refused() {
    let scenario = fail::FailScenario::setup();
    let t = setup("1s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    let register = Gate::at("https-child-before-register");
    let cutoff = flag_at("https-after-cutoff");
    let (response, _driver) = h2_request(&t, &server, 5).await;
    assert!(
        until(&register.reached, WAIT).await,
        "stream registration reached"
    );

    let shutdown = tokio::spawn(server.shutdown());
    assert!(until(&cutoff, WAIT).await, "forced cutoff reached");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let waiting = !shutdown.is_finished();
    register.release();
    let done = tokio::time::timeout(WAIT, shutdown).await;
    let response = tokio::time::timeout(WAIT, response).await;
    let status = match &response {
        Ok(Ok(Ok(r))) => Some(r.status().as_u16()),
        _ => None,
    };
    let reopened = reopen(&t).await;
    eprintln!(
        "observed: shutdown waiting while registration paused: {waiting}; shutdown: {:?}; \
         response status: {status:?}; reopen (rows): {reopened:?}",
        done.as_ref().map(|r| r
            .as_ref()
            .map(|x| x.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"))))
    );
    teardown();
    assert!(
        waiting,
        "shutdown waits for the tracked task blocked in registration"
    );
    done.expect("shutdown returns")
        .unwrap()
        .expect("success once every tracked task has exited");
    assert_eq!(status, None, "the refused stream gets no response");
    assert_eq!(
        reopened,
        Ok(0),
        "directory reopens; the refused request never ran"
    );
    scenario.teardown();
}

/// A tracked task that cannot be stopped (blocked inside registration past
/// the post-abort wait) makes `shutdown()` fail, after it has still shut
/// the engine down: once the task exits, the directory reopens with no
/// WAL to replay and the rows acknowledged before shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_fails_when_tracked_tasks_outlive_the_bounded_wait() {
    let scenario = fail::FailScenario::setup();
    let t = setup("1s");
    let server = vraxelith_server::start(t.config.clone()).await.unwrap();
    // Acknowledged before shutdown, on HTTP/1.1.
    let mut c = connect(&t, &server).await;
    let (head, body) = ingest_request(4);
    tokio::io::AsyncWriteExt::write_all(&mut c, &[head, body].concat())
        .await
        .unwrap();
    let (status, _) = tokio::time::timeout(WAIT, read_response(&mut c))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(status, 200);
    drop(c);

    let register = Gate::at("https-child-before-register");
    let (_response, _driver) = h2_request(&t, &server, 5).await;
    assert!(until(&register.reached, WAIT).await);
    let started = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(15), server.shutdown())
        .await
        .expect("shutdown returns within its bound");
    let took = started.elapsed();
    let message = result.as_ref().map(|_| ()).map_err(|e| format!("{e:#}"));
    register.release();
    let mut reopened = Err(String::new());
    let t0 = Instant::now();
    while t0.elapsed() < WAIT {
        reopened = reopen_info(&t).await;
        if reopened.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    eprintln!(
        "observed: shutdown after {took:?}: {message:?}; reopen (rows, replayed): {reopened:?}"
    );
    teardown();
    let e = message.expect_err("shutdown reports the outstanding task");
    assert!(e.contains("still running"), "{e}");
    assert!(
        took >= Duration::from_secs(6),
        "grace plus the post-abort wait: {took:?}"
    );
    assert_eq!(
        reopened,
        Ok((4, 0)),
        "engine shut down cleanly; the paused request never ran"
    );
    scenario.teardown();
}
