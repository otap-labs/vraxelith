//! Server lifecycle: startup, TLS, graceful shutdown.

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
    shutdown_tx: watch::Sender<bool>,
    servers: Vec<JoinHandle<anyhow::Result<()>>>,
    maintenance: JoinHandle<()>,
    grace: Duration,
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

async fn until_shutdown(mut rx: watch::Receiver<bool>) {
    let _ = rx.wait_for(|v| *v).await;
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
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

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
            let mut rx = shutdown_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = rx.wait_for(|v| *v) => break,
                        accepted = http_listener.accept() => {
                            let (tcp, peer) = match accepted {
                                Ok(a) => a,
                                Err(e) => { tracing::warn!(error = %e, "accept failed"); continue; }
                            };
                            let acceptor = acceptor.clone();
                            let svc = hyper_util::service::TowerToHyperService::new(http_router.clone());
                            tokio::spawn(async move {
                                let tls = match tokio::time::timeout(Duration::from_secs(10), acceptor.accept(tcp)).await {
                                    Ok(Ok(s)) => s,
                                    Ok(Err(e)) => { tracing::debug!(%peer, error = %e, "TLS handshake failed"); return; }
                                    Err(_) => { tracing::debug!(%peer, "TLS handshake timed out"); return; }
                                };
                                let builder = hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
                                if let Err(e) = builder.serve_connection(hyper_util::rt::TokioIo::new(tls), svc).await {
                                    tracing::debug!(%peer, error = %e, "HTTP connection error");
                                }
                            });
                        }
                    }
                }
                Ok(())
            })
        }
    };

    tracing::info!(%grpc_addr, %http_addr, tls = state.config.tls.is_some(), "Vraxelith listening");
    Ok(ServerHandle {
        grpc_addr,
        http_addr,
        state,
        recovery,
        shutdown_tx,
        servers: vec![grpc_task, http_task],
        maintenance,
        grace,
    })
}

impl ServerHandle {
    pub fn engine(&self) -> &Arc<Engine> {
        &self.state.engine
    }

    /// Stop accepting requests, drain in-flight requests (up to the grace
    /// period), flush buffered data, and close the WAL.
    pub async fn shutdown(self) -> anyhow::Result<()> {
        tracing::info!("shutting down");
        let _ = self.shutdown_tx.send(true);
        let drain = futures::future::join_all(self.servers);
        match tokio::time::timeout(self.grace, drain).await {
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
