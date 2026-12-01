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

/// A listener task. `bounded`: it closes and joins every connection task
/// itself by the deadline (the HTTPS listener), so `shutdown` waits for it
/// past the deadline; the others (tonic, axum) are waited for until the
/// deadline only.
struct Server {
    task: JoinHandle<anyhow::Result<()>>,
    bounded: bool,
}

/// After aborting connection tasks at the deadline, how long to wait for
/// them to be dropped (they are cancelled at their next poll).
const ABORT_JOIN: Duration = Duration::from_secs(5);

/// Spawned tasks counted while alive, with their abort handles: the HTTPS
/// listener's connection tasks and the HTTP/2 stream tasks hyper spawns for
/// them, so shutdown can wait for them and, at the deadline, abort them.
#[derive(Clone)]
struct Tracked {
    live: Arc<watch::Sender<usize>>,
    aborts: Arc<parking_lot::Mutex<Vec<tokio::task::AbortHandle>>>,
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
            aborts: Arc::default(),
        }
    }

    fn spawn<F: Future<Output = ()> + Send + 'static>(&self, f: F) {
        self.live.send_modify(|n| *n += 1);
        let live = Live(self.live.clone());
        let h = tokio::spawn(async move {
            let _live = live;
            f.await
        });
        let mut a = self.aborts.lock();
        a.retain(|h| !h.is_finished());
        a.push(h.abort_handle());
    }

    fn len(&self) -> usize {
        *self.live.borrow()
    }

    async fn idle(&self) {
        let _ = self.live.subscribe().wait_for(|n| *n == 0).await;
    }

    fn abort_all(&self) {
        for h in self.aborts.lock().drain(..) {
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
        self.spawn(async move {
            fut.await;
        });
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
            connections = tasks.len(),
            "grace period elapsed: closing HTTPS connections still open"
        );
        tasks.abort_all();
        if tokio::time::timeout(ABORT_JOIN, tasks.idle())
            .await
            .is_err()
        {
            tracing::error!(tasks = tasks.len(), "HTTPS connection tasks did not stop");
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

    let state = Arc::new(AppState {
        config,
        engine: engine.clone(),
        query,
        auth,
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
        tokio::spawn(async move {
            router
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(grpc_listener),
                    until_shutdown(rx),
                )
                .await
                .context("gRPC server")
        })
    };

    let http_router = http::router(state.clone());
    let http_task = match tls {
        None => {
            let rx = shutdown_rx.clone();
            tokio::spawn(async move {
                axum::serve(http_listener, http_router)
                    .with_graceful_shutdown(until_shutdown(rx))
                    .await
                    .context("HTTP server")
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
    let https = state.config.tls.is_some();

    tracing::info!(%grpc_addr, %http_addr, tls = state.config.tls.is_some(), "Vraxelith listening");
    Ok(ServerHandle {
        grpc_addr,
        http_addr,
        state,
        recovery,
        shutdown_tx,
        servers: vec![
            Server {
                task: grpc_task,
                bounded: false,
            },
            Server {
                task: http_task,
                bounded: https,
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

    /// Stop accepting requests, drain in-flight requests (up to the grace
    /// period), flush buffered data, and close the WAL. HTTPS connections
    /// still open when the grace period ends are closed, and their tasks
    /// joined, before the engine shuts down.
    pub async fn shutdown(self) -> anyhow::Result<()> {
        tracing::info!("shutting down");
        let deadline = tokio::time::Instant::now() + self.grace;
        let _ = self.shutdown_tx.send(Some(deadline));
        let (bounded, other): (Vec<_>, Vec<_>) = self.servers.into_iter().partition(|s| s.bounded);
        let other = tokio::time::timeout_at(
            deadline,
            futures::future::join_all(other.into_iter().map(|s| s.task)),
        );
        // A bounded listener returns by the deadline plus `ABORT_JOIN`.
        let bounded = tokio::time::timeout_at(
            deadline + ABORT_JOIN + Duration::from_secs(1),
            futures::future::join_all(bounded.into_iter().map(|s| s.task)),
        );
        let (other, bounded) = tokio::join!(other, bounded);
        for results in [other, bounded] {
            match results {
                Ok(results) => {
                    for r in results {
                        match r {
                            Ok(Ok(())) => {}
                            Ok(Err(e)) => tracing::warn!(error = %e, "server exited with error"),
                            Err(e) => tracing::warn!(error = %e, "server task failed"),
                        }
                    }
                }
                Err(_) => tracing::warn!("grace period elapsed with requests still in flight"),
            }
        }
        self.state
            .engine
            .shutdown()
            .await
            .context("flushing storage engine")?;
        self.maintenance.abort();
        tracing::info!("shutdown complete");
        Ok(())
    }
}
