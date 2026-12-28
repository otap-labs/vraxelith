//! Server lifecycle: startup, TLS, graceful shutdown.

use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use vraxelith_query::QueryEngine;
use vraxelith_storage::{Engine, RecoveryInfo};

use crate::auth::Authenticator;
use crate::config::{Config, TlsSection, parse_duration};
use crate::ingest_budget::IngestBudget;
use crate::state::{AppState, ServerMetrics};
use crate::{grpc, http};

pub struct ServerHandle {
    pub grpc_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub state: Arc<AppState>,
    pub recovery: RecoveryInfo,
    shutdown_tx: watch::Sender<Shutdown>,
    servers: Vec<Server>,
    maintenance: JoinHandle<()>,
    grace: Duration,
}

/// The shutdown signal: `None` while serving, then the instant the grace
/// period ends.
type Shutdown = Option<tokio::time::Instant>;

/// A listener task. Each one closes and joins its connections by the
/// deadline plus `ABORT_JOIN`, or fails naming its `transport`.
struct Server {
    transport: &'static str,
    task: JoinHandle<anyhow::Result<()>>,
}

/// After aborting connection tasks at the deadline, how long to wait for
/// them to be dropped (they are cancelled at their next poll).
const ABORT_JOIN: Duration = Duration::from_secs(5);

/// Spawned tasks counted while alive, with their abort handles: the HTTPS
/// listener's connection tasks and the HTTP/2 stream tasks hyper spawns for
/// them, so shutdown can wait for them and, at the deadline, abort them.
///
/// Registration and the forced cutoff (`close_and_abort`) take the same
/// lock: a task is either registered before the cutoff, and then aborted by
/// it, or offered after it and refused (never spawned; its future is
/// dropped, which resets an HTTP/2 stream).
#[derive(Clone)]
struct Tracked {
    live: Arc<watch::Sender<usize>>,
    reg: Arc<parking_lot::Mutex<Registry>>,
}

#[derive(Default)]
struct Registry {
    /// Set by the cutoff; no task is spawned after it.
    closed: bool,
    aborts: Vec<tokio::task::AbortHandle>,
}

/// Decrements the live count when its task ends, however it ends.
struct Live(Arc<watch::Sender<usize>>);

impl Drop for Live {
    fn drop(&mut self) {
        self.0.send_modify(|n| *n -= 1);
    }
}

impl Tracked {
    fn new() -> Self {
        Self {
            live: Arc::new(watch::channel(0).0),
            reg: Arc::default(),
        }
    }

    /// Spawns `f` unless the cutoff has passed; returns whether it did.
    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, f: F) -> bool {
        let mut reg = self.reg.lock();
        if reg.closed {
            return false;
        }
        self.live.send_modify(|n| *n += 1);
        let live = Live(self.live.clone());
        let h = tokio::spawn(async move {
            let _live = live;
            f.await
        });
        reg.aborts.retain(|h| !h.is_finished());
        reg.aborts.push(h.abort_handle());
        true
    }

    fn len(&self) -> usize {
        *self.live.borrow()
    }

    async fn idle(&self) {
        let _ = self.live.subscribe().wait_for(|n| *n == 0).await;
    }

    /// The forced cutoff: refuse every later task and abort every
    /// registered one.
    fn close_and_abort(&self) {
        let mut reg = self.reg.lock();
        reg.closed = true;
        for h in reg.aborts.drain(..) {
            h.abort();
        }
    }
}

impl<F> hyper::rt::Executor<F> for Tracked
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    fn execute(&self, fut: F) {
        #[cfg(feature = "failpoints")]
        fail::fail_point!("https-child-before-register");
        if !self.spawn(async move {
            fut.await;
        }) {
            tracing::debug!("HTTP/2 stream refused: HTTPS connections are being closed");
        }
    }
}

fn load_tls(t: &TlsSection) -> anyhow::Result<(Vec<u8>, Vec<u8>, rustls::ServerConfig)> {
    let cert_pem = std::fs::read(&t.cert_path)
        .with_context(|| format!("reading {}", t.cert_path.display()))?;
    let key_pem =
        std::fs::read(&t.key_path).with_context(|| format!("reading {}", t.key_path.display()))?;
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_slice_iter(&cert_pem)
        .collect::<Result<_, _>>()
        .context("parsing TLS certificate")?;
    anyhow::ensure!(
        !certs.is_empty(),
        "no certificate found in {}",
        t.cert_path.display()
    );
    let key = PrivateKeyDer::from_pem_slice(&key_pem).context("parsing TLS private key")?;
    let mut cfg = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok((cert_pem, key_pem, cfg))
}

/// Connections accepted for axum (plaintext HTTP) and tonic (gRPC), each
/// wrapped so the forced cutoff can close it. Those servers spawn and own
/// their connection tasks, so unlike `Tracked` this cannot abort tasks; it
/// ends them through their I/O: once killed, reads return end of stream and
/// writes fail, and a task waiting on the connection is woken. As in
/// `Tracked`, registration and the cutoff take one lock: a connection
/// accepted after the cutoff starts killed.
#[derive(Clone)]
struct Conns {
    live: Arc<watch::Sender<usize>>,
    reg: Arc<parking_lot::Mutex<ConnRegistry>>,
}

#[derive(Default)]
struct ConnRegistry {
    closed: bool,
    conns: Vec<std::sync::Weak<KillState>>,
}

#[derive(Default)]
struct KillState {
    killed: std::sync::atomic::AtomicBool,
    /// The read and write wakers of the task using the connection.
    wakers: parking_lot::Mutex<[Option<std::task::Waker>; 2]>,
}

impl KillState {
    fn killed(&self) -> bool {
        self.killed.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn kill(&self) {
        self.killed.store(true, std::sync::atomic::Ordering::SeqCst);
        for w in self.wakers.lock().iter_mut() {
            if let Some(w) = w.take() {
                w.wake();
            }
        }
    }

    /// Registers `cx` to be woken by `kill`; returns whether already killed.
    fn watch(&self, slot: usize, cx: &std::task::Context<'_>) -> bool {
        let mut w = self.wakers.lock();
        if !w[slot].as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
            w[slot] = Some(cx.waker().clone());
        }
        self.killed()
    }
}

/// A connection registered in `Conns`.
struct Killable<T> {
    inner: T,
    state: Arc<KillState>,
    _live: Live,
}

impl Conns {
    fn new() -> Self {
        Self {
            live: Arc::new(watch::channel(0).0),
            reg: Arc::default(),
        }
    }

    fn wrap<T>(&self, inner: T) -> Killable<T> {
        let state = Arc::new(KillState::default());
        let mut reg = self.reg.lock();
        if reg.closed {
            state.kill();
        }
        reg.conns.retain(|w| w.strong_count() > 0);
        reg.conns.push(Arc::downgrade(&state));
        self.live.send_modify(|n| *n += 1);
        Killable {
            inner,
            state,
            _live: Live(self.live.clone()),
        }
    }

    fn len(&self) -> usize {
        *self.live.borrow()
    }

    /// The forced cutoff: kill every connection, and any accepted later.
    fn kill_all(&self) {
        let mut reg = self.reg.lock();
        reg.closed = true;
        for w in reg.conns.drain(..) {
            if let Some(s) = w.upgrade() {
                s.kill();
            }
        }
    }
}

impl<T: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for Killable<T> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.state.watch(0, cx) {
            #[cfg(feature = "failpoints")]
            fail::fail_point!("conn-read-after-kill");
            return std::task::Poll::Ready(Ok(()));
        }
        std::pin::Pin::new(&mut this.inner).poll_read(cx, buf)
    }
}

fn killed_error() -> std::io::Error {
    std::io::Error::new(
        std::io::ErrorKind::BrokenPipe,
        "connection closed by shutdown",
    )
}

impl<T: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for Killable<T> {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if this.state.watch(1, cx) {
            return std::task::Poll::Ready(Err(killed_error()));
        }
        std::pin::Pin::new(&mut this.inner).poll_write(cx, buf)
    }

    fn poll_write_vectored(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> std::task::Poll<std::io::Result<usize>> {
        let this = self.get_mut();
        if this.state.watch(1, cx) {
            return std::task::Poll::Ready(Err(killed_error()));
        }
        std::pin::Pin::new(&mut this.inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.state.watch(1, cx) {
            return std::task::Poll::Ready(Err(killed_error()));
        }
        std::pin::Pin::new(&mut this.inner).poll_flush(cx)
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        let this = self.get_mut();
        if this.state.killed() {
            return std::task::Poll::Ready(Ok(()));
        }
        std::pin::Pin::new(&mut this.inner).poll_shutdown(cx)
    }
}

impl<T: tonic::transport::server::Connected> tonic::transport::server::Connected for Killable<T> {
    type ConnectInfo = T::ConnectInfo;

    fn connect_info(&self) -> Self::ConnectInfo {
        self.inner.connect_info()
    }
}

/// axum's listener for plaintext HTTP: its own `TcpListener` accept loop
/// (with its error handling), each connection wrapped in `Killable`.
struct KillableListener {
    inner: TcpListener,
    conns: Conns,
}

impl axum::serve::Listener for KillableListener {
    type Io = Killable<tokio::net::TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (io, addr) = axum::serve::Listener::accept(&mut self.inner).await;
        (self.conns.wrap(io), addr)
    }

    fn local_addr(&self) -> std::io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

/// Runs a server that drains on the shutdown signal and returns once every
/// connection task it spawned has ended (axum's and tonic's graceful
/// shutdown). Until the deadline it drains; then every connection is
/// killed, which ends those tasks; if the server has still not returned
/// `ABORT_JOIN` later, this fails naming `transport`.
async fn drain_or_kill(
    transport: &'static str,
    serve: impl Future<Output = anyhow::Result<()>>,
    conns: Conns,
    rx: watch::Receiver<Shutdown>,
) -> anyhow::Result<()> {
    tokio::pin!(serve);
    let deadline = tokio::select! {
        r = serve.as_mut() => return r,
        d = shutdown_deadline(rx) => d,
    };
    if let Ok(r) = tokio::time::timeout_at(deadline, serve.as_mut()).await {
        return r;
    }
    tracing::warn!(
        connections = conns.len(),
        transport,
        "grace period elapsed: closing connections still open"
    );
    conns.kill_all();
    match tokio::time::timeout(ABORT_JOIN, serve).await {
        Ok(r) => r,
        Err(_) => anyhow::bail!(
            "{transport}: {} connection(s) still open {ABORT_JOIN:?} after they were closed",
            conns.len()
        ),
    }
}

/// Resolves once shutdown begins, with the end of the grace period.
async fn shutdown_deadline(mut rx: watch::Receiver<Shutdown>) -> tokio::time::Instant {
    match rx.wait_for(|v| v.is_some()).await {
        Ok(v) => v.expect("set"),
        // The handle was dropped without `shutdown`: stop now.
        Err(_) => tokio::time::Instant::now(),
    }
}

async fn until_shutdown(rx: watch::Receiver<Shutdown>) {
    shutdown_deadline(rx).await;
}

/// The HTTPS listener. Each connection runs on a tracked task: the TLS
/// handshake (bounded by 10 s), then HTTP/1 or HTTP/2.
///
/// On shutdown it stops accepting and every connection is asked to finish:
/// a handshake in progress is dropped; an established connection shuts down
/// gracefully (requests in progress complete, idle connections close). At
/// the deadline the remaining connection and stream tasks are aborted
/// (their sockets close) and joined, so none outlives `shutdown`.
async fn serve_https(
    listener: TcpListener,
    acceptor: TlsAcceptor,
    router: axum::Router,
    rx: watch::Receiver<Shutdown>,
) -> anyhow::Result<()> {
    let tasks = Tracked::new();
    let deadline = loop {
        tokio::select! {
            d = shutdown_deadline(rx.clone()) => break d,
            accepted = listener.accept() => {
                let (tcp, peer) = match accepted {
                    Ok(a) => a,
                    Err(e) => { tracing::warn!(error = %e, "accept failed"); continue; }
                };
                let svc = hyper_util::service::TowerToHyperService::new(router.clone());
                // Accepting stops before the cutoff, so this is never refused.
                tasks.spawn(serve_https_connection(
                    tcp, peer, acceptor.clone(), svc, tasks.clone(), rx.clone(),
                ));
            }
        }
    };
    drop(listener);
    if tokio::time::timeout_at(deadline, tasks.idle())
        .await
        .is_err()
    {
        tracing::warn!(
            tasks = tasks.len(),
            "grace period elapsed: closing HTTPS connections still open"
        );
        tasks.close_and_abort();
        #[cfg(feature = "failpoints")]
        fail::fail_point!("https-after-cutoff");
        if tokio::time::timeout(ABORT_JOIN, tasks.idle())
            .await
            .is_err()
        {
            anyhow::bail!(
                "{} HTTPS connection task(s) still running {ABORT_JOIN:?} after they were aborted",
                tasks.len()
            );
        }
    }
    Ok(())
}

async fn serve_https_connection(
    tcp: tokio::net::TcpStream,
    peer: SocketAddr,
    acceptor: TlsAcceptor,
    svc: hyper_util::service::TowerToHyperService<axum::Router>,
    executor: Tracked,
    rx: watch::Receiver<Shutdown>,
) {
    let tls = tokio::select! {
        r = tokio::time::timeout(Duration::from_secs(10), acceptor.accept(tcp)) => match r {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => { tracing::debug!(%peer, error = %e, "TLS handshake failed"); return; }
            Err(_) => { tracing::debug!(%peer, "TLS handshake timed out"); return; }
        },
        _ = until_shutdown(rx.clone()) => return,
    };
    let builder = hyper_util::server::conn::auto::Builder::new(executor);
    let conn = builder.serve_connection(hyper_util::rt::TokioIo::new(tls), svc);
    tokio::pin!(conn);
    let r = tokio::select! {
        r = conn.as_mut() => r,
        _ = until_shutdown(rx) => {
            conn.as_mut().graceful_shutdown();
            conn.await
        }
    };
    if let Err(e) = r {
        tracing::debug!(%peer, error = %e, "HTTP connection error");
    }
}

/// Open storage, run recovery, bind listeners, and start serving.
pub async fn start(config: Config) -> anyhow::Result<ServerHandle> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    config.validate()?;
    let auth = Authenticator::from_config(&config.auth)?;
    let tls = config.tls.as_ref().map(load_tls).transpose()?;
    let grace = parse_duration(&config.server.shutdown_grace).map_err(anyhow::Error::msg)?;
    let maintenance_interval =
        parse_duration(&config.storage.maintenance_interval).map_err(anyhow::Error::msg)?;

    let (engine, recovery) = Engine::open(config.engine_config()?)
        .await
        .context("opening storage engine")?;
    let query = QueryEngine::new(engine.clone(), config.query_config()?);
    let grpc_listener = TcpListener::bind(config.server.grpc_addr)
        .await
        .context("binding gRPC address")?;
    let http_listener = TcpListener::bind(config.server.http_addr)
        .await
        .context("binding HTTP address")?;
    let grpc_addr = grpc_listener.local_addr()?;
    let http_addr = http_listener.local_addr()?;

    let ingest_budget = IngestBudget::new(config.ingest_memory_limit());
    let state = Arc::new(AppState {
        config,
        engine: engine.clone(),
        query,
        auth,
        ingest_budget,
        metrics: ServerMetrics::default(),
        started: Instant::now(),
    });
    let maintenance = tokio::spawn(engine.clone().run_maintenance(maintenance_interval));
    let (shutdown_tx, shutdown_rx) = watch::channel::<Shutdown>(None);

    let grpc_task = {
        let mut b = tonic::transport::Server::builder();
        if let Some((cert, key, _)) = &tls {
            b = b.tls_config(
                tonic::transport::ServerTlsConfig::new()
                    .identity(tonic::transport::Identity::from_pem(cert, key)),
            )?;
        }
        let router = b.add_routes(grpc::router(state.clone()));
        let rx = shutdown_rx.clone();
        let conns = Conns::new();
        let c = conns.clone();
        // tonic's incoming stream: accepted connections, wrapped. Accept
        // errors are passed to tonic, which logs them and continues.
        let incoming = futures::stream::unfold((grpc_listener, c), |(l, c)| async move {
            let r = l.accept().await.map(|(tcp, _)| c.wrap(tcp));
            Some((r, (l, c)))
        });
        tokio::spawn(async move {
            let signal = until_shutdown(rx.clone());
            let serve = async move {
                router
                    .serve_with_incoming_shutdown(incoming, signal)
                    .await
                    .context("gRPC server")
            };
            drain_or_kill("gRPC", serve, conns, rx).await
        })
    };

    let http_router = http::router(state.clone());
    let http_task = match tls {
        None => {
            let rx = shutdown_rx.clone();
            let conns = Conns::new();
            let listener = KillableListener {
                inner: http_listener,
                conns: conns.clone(),
            };
            tokio::spawn(async move {
                let signal = until_shutdown(rx.clone());
                let serve = async move {
                    axum::serve(listener, http_router)
                        .with_graceful_shutdown(signal)
                        .await
                        .context("HTTP server")
                };
                drain_or_kill("HTTP", serve, conns, rx).await
            })
        }
        Some((_, _, tls_cfg)) => {
            let acceptor = TlsAcceptor::from(Arc::new(tls_cfg));
            tokio::spawn(serve_https(
                http_listener,
                acceptor,
                http_router,
                shutdown_rx.clone(),
            ))
        }
    };
    let http_transport = if state.config.tls.is_some() {
        "HTTPS"
    } else {
        "HTTP"
    };

    tracing::info!(%grpc_addr, %http_addr, tls = state.config.tls.is_some(), "Vraxelith listening");
    Ok(ServerHandle {
        grpc_addr,
        http_addr,
        state,
        recovery,
        shutdown_tx,
        servers: vec![
            Server {
                transport: "gRPC",
                task: grpc_task,
            },
            Server {
                transport: http_transport,
                task: http_task,
            },
        ],
        maintenance,
        grace,
    })
}

impl ServerHandle {
    pub fn engine(&self) -> &Arc<Engine> {
        &self.state.engine
    }

    /// The in-flight ingest budget shared by both transports. It outlives
    /// the server, so a caller can check that shutdown returned every byte.
    pub fn ingest_budget(&self) -> &Arc<IngestBudget> {
        &self.state.ingest_budget
    }

    /// Stop accepting requests, drain in-flight requests (up to the grace
    /// period), flush buffered data, and close the WAL.
    ///
    /// Connections still open when the grace period ends (HTTP, HTTPS and
    /// gRPC) are closed, and their tasks have ended, before the engine shuts
    /// down. Success means the data directory is free: its lock has been
    /// released (see `vraxelith_storage::DirLockWatch`). A caller must
    /// first drop its clones of [`ServerHandle::engine`] and any snapshot
    /// segments it retains. Otherwise this returns an error naming what did
    /// not stop, after still shutting the engine down.
    pub async fn shutdown(self) -> anyhow::Result<()> {
        tracing::info!("shutting down");
        let ServerHandle {
            state,
            shutdown_tx,
            servers,
            maintenance,
            grace,
            ..
        } = self;
        let deadline = tokio::time::Instant::now() + grace;
        let _ = shutdown_tx.send(Some(deadline));
        // Each listener returns by the deadline plus `ABORT_JOIN`.
        let bound = deadline + ABORT_JOIN + Duration::from_secs(1);
        let results =
            futures::future::join_all(servers.into_iter().map(|s| async move {
                match tokio::time::timeout_at(bound, s.task).await {
                    Ok(Ok(r)) => r,
                    Ok(Err(e)) => Err(anyhow::Error::new(e)
                        .context(format!("{}: listener task failed", s.transport))),
                    Err(_) => Err(anyhow::anyhow!(
                        "{}: listener did not stop after the grace period",
                        s.transport
                    )),
                }
            }))
            .await;
        let mut failures: Vec<String> = results
            .into_iter()
            .filter_map(|r| r.err().map(|e| format!("{e:#}")))
            .collect();
        for e in &failures {
            tracing::error!(error = %e, "connections did not all stop");
        }
        let engine = state.engine.clone();
        let flushed = engine.shutdown().await.context("flushing storage engine");
        maintenance.abort();
        let _ = tokio::time::timeout(ABORT_JOIN, maintenance).await;
        // Success means the directory is free: wait for its lock to be
        // released. Besides the engine, the lock is held by any writer still
        // running and by obsolete segment handles a caller still references
        // (a retained snapshot), which delete their files when dropped.
        let lock = engine.dir_lock_watch();
        drop(engine);
        drop(state);
        let t = tokio::time::Instant::now();
        while !lock.is_released() && t.elapsed() < ABORT_JOIN {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        if !lock.is_released() {
            failures.push(format!(
                "the data directory lock is still held {ABORT_JOIN:?} after shutdown \
                 (an engine reference, a retained snapshot of compacted segments, \
                 or a request handler still holds it)"
            ));
        }
        match (flushed, failures.is_empty()) {
            (Ok(()), true) => {
                tracing::info!("shutdown complete");
                Ok(())
            }
            (Ok(()), false) => Err(anyhow::anyhow!(
                "shutdown incomplete: {}",
                failures.join("; ")
            )),
            (Err(e), true) => Err(e),
            (Err(e), false) => Err(e.context(format!("also: {}", failures.join("; ")))),
        }
    }
}

#[cfg(all(test, feature = "failpoints"))]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};

    /// Registration and the forced cutoff agree: a task registered before
    /// the cutoff is aborted by it, and an HTTP/2 child whose registration
    /// is paused across the cutoff is refused when it resumes (its future
    /// is dropped, never run). Both futures would otherwise run forever, so
    /// the tracker goes idle only if neither is left behind.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_child_registered_across_the_cutoff_is_refused() {
        let scenario = fail::FailScenario::setup();
        let tasks = Tracked::new();
        let before = Arc::new(());
        let b = before.clone();
        assert!(tasks.spawn(async move {
            let _b = b;
            std::future::pending::<()>().await
        }));

        let reached = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let (r, rel) = (reached.clone(), release.clone());
        fail::cfg_callback("https-child-before-register", move || {
            r.store(true, SeqCst);
            let t = std::time::Instant::now();
            while !rel.load(SeqCst) && t.elapsed() < Duration::from_secs(10) {
                std::thread::sleep(Duration::from_millis(2));
            }
        })
        .unwrap();
        let after = Arc::new(());
        let (a, t2, rt) = (
            after.clone(),
            tasks.clone(),
            tokio::runtime::Handle::current(),
        );
        let child = std::thread::spawn(move || {
            let _rt = rt.enter();
            hyper::rt::Executor::execute(&t2, async move {
                let _a = a;
                std::future::pending::<()>().await
            });
        });
        while !reached.load(SeqCst) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        tasks.close_and_abort();
        release.store(true, SeqCst);
        child.join().unwrap();
        fail::remove("https-child-before-register");

        tokio::time::timeout(Duration::from_secs(2), tasks.idle())
            .await
            .expect("no tracked task left running after the cutoff");
        assert_eq!(tasks.len(), 0);
        assert_eq!(Arc::strong_count(&before), 1, "registered task aborted");
        assert_eq!(Arc::strong_count(&after), 1, "late child refused, dropped");
        assert!(!tasks.spawn(async {}), "nothing spawns after the cutoff");
        scenario.teardown();
    }
}
