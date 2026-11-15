use std::io::Read;
use std::path::PathBuf;

use anyhow::Context;
use clap::{Parser, Subcommand};
use sha2::Digest;
use vraxelith_server::Config;

#[derive(Parser)]
#[command(
    name = "vraxelith",
    version,
    about = "Vraxelith (VRAK-seh-lith): an OpenTelemetry-native telemetry database"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the server.
    Serve {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Validate a configuration file and exit.
    CheckConfig {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Offline integrity check of a data directory (the server must be stopped).
    Verify {
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Generate a random API key and print it with its SHA-256 for the config.
    GenKey,
    /// Print the SHA-256 of an API key read from stdin.
    HashKey,
}

fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Serve { config } => {
            let cfg = Config::load(&config)?;
            vraxelith_server::init_logging(&cfg.logging);
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .thread_name("vraxelith-worker")
                .build()?;
            rt.block_on(serve(cfg))
        }
        Cmd::CheckConfig { config } => {
            let cfg = Config::load(&config)?;
            vraxelith_server::auth::Authenticator::from_config(&cfg.auth)?;
            println!("configuration OK");
            Ok(())
        }
        Cmd::Verify { config } => {
            let cfg = Config::load(&config)?;
            vraxelith_server::init_logging(&cfg.logging);
            let rt = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?;
            rt.block_on(async {
                let (engine, info) = vraxelith_storage::Engine::open(cfg.engine_config()?).await?;
                eprintln!("recovery: {info:?}");
                let report = engine.verify().await?;
                println!("{}", serde_json::to_string_pretty(&report)?);
                engine.shutdown().await?;
                anyhow::ensure!(
                    report.errors.is_empty(),
                    "integrity check found {} errors",
                    report.errors.len()
                );
                Ok(())
            })
        }
        Cmd::GenKey => {
            let mut b = [0u8; 32];
            std::fs::File::open("/dev/urandom")?
                .read_exact(&mut b)
                .context("reading /dev/urandom")?;
            let key = format!("vraxelith_{}", hex::encode(b));
            println!(
                "key:    {key}\nsha256: {}",
                hex::encode(sha2::Sha256::digest(key.as_bytes()))
            );
            Ok(())
        }
        Cmd::HashKey => {
            let mut s = String::new();
            std::io::stdin().read_to_string(&mut s)?;
            println!("{}", hex::encode(sha2::Sha256::digest(s.trim().as_bytes())));
            Ok(())
        }
    }
}

async fn serve(cfg: Config) -> anyhow::Result<()> {
    let handle = vraxelith_server::start(cfg).await?;
    tracing::info!(recovery = ?handle.recovery, "recovery complete");
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = term.recv() => {}
    }
    handle.shutdown().await
}
