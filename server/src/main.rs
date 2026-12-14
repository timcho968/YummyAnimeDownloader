mod adapters;
mod api;
mod config;
mod jobs;
mod ports;

use std::sync::Arc;

use clap::Parser;
use tokio::sync::broadcast;
use tracing_subscriber::prelude::*;

use adapters::http::HttpDownloader;
use adapters::kodik::KodikResolver;
use adapters::media::TransmuxMuxer;
use adapters::probe::HttpProbe;
use adapters::yani::YaniCatalog;
use config::Config;
use jobs::ManagerOptions;
use ports::Adapters;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::parse()
        .validate()
        .map_err(|message| std::io::Error::new(std::io::ErrorKind::InvalidInput, message))?;
    init_tracing();

    let download_dir = config
        .download_dir
        .clone()
        .unwrap_or_else(default_download_dir);
    std::fs::create_dir_all(&download_dir)?;
    let parts = download_dir.join(".parts");
    if parts.exists() {
        std::fs::remove_dir_all(&parts)?;
    }

    let catalog = Arc::new(YaniCatalog::new());
    let adapters = Arc::new(Adapters {
        resolver: Arc::new(KodikResolver::new()),
        downloader: Arc::new(HttpDownloader::new(4)),
        muxer: Arc::new(TransmuxMuxer),
        probe: Arc::new(HttpProbe::new()),
    });

    let (events, _) = broadcast::channel(1024);
    let manager = jobs::spawn(
        adapters,
        ManagerOptions {
            download_dir: download_dir.clone(),
            parallel: config.parallel,
        },
        events.clone(),
    );

    let state = api::AppState {
        manager,
        catalog,
        events,
    };
    let app = api::router(state);

    let listener = tokio::net::TcpListener::bind(("127.0.0.1", config.port)).await?;
    let url = format!("http://127.0.0.1:{}", config.port);
    tracing::info!("YummyAnime Downloader: {url}");
    tracing::info!("Download directory: {}", download_dir.display());
    if let Err(error) = open::that(&url) {
        tracing::warn!("could not open the browser: {error}");
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await?;

    Ok(())
}

fn default_download_dir() -> std::path::PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join("downloads")))
        .unwrap_or_else(|| std::path::PathBuf::from("downloads"))
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let file = tracing_appender::rolling::daily("logs", "app.log");
    let (file, guard) = tracing_appender::non_blocking(file);
    Box::leak(Box::new(guard));

    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(file)
                .with_ansi(false),
        )
        .init();
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutting down");
}
