mod adapters;
mod api;
mod jobs;
mod ports;
mod settings;

use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::sync::broadcast;
use tracing_subscriber::prelude::*;

use adapters::http::HttpDownloader;
use adapters::kodik::KodikResolver;
use adapters::media::TransmuxMuxer;
use adapters::probe::HttpProbe;
use adapters::yani::YaniCatalog;
use ports::Adapters;
use settings::{PARALLEL, PORT};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    init_tracing();

    let download_dir = Arc::new(RwLock::new(settings::load_download_dir()));
    let current_dir = download_dir
        .read()
        .map_err(|_| std::io::Error::other("settings lock poisoned"))?
        .clone();
    std::fs::create_dir_all(&current_dir)?;
    let parts = current_dir.join(".parts");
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
    let manager = jobs::spawn(adapters, download_dir.clone(), PARALLEL, events.clone());

    let state = api::AppState {
        manager,
        catalog,
        events,
        download_dir: download_dir.clone(),
    };
    let app = api::router(state);

    let url = format!("http://127.0.0.1:{PORT}");
    let listener = match tokio::net::TcpListener::bind(("127.0.0.1", PORT)).await {
        Ok(listener) => listener,
        Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {
            if existing_instance(&url).await {
                tracing::info!("already running: {url}");
                let _ = open::that(&url);
                return Ok(());
            }
            return Err(format!("порт {PORT} занят другим приложением").into());
        }
        Err(error) => return Err(error.into()),
    };

    tracing::info!("YummyAnime Downloader: {url}");
    tracing::info!("Download directory: {}", current_dir.display());
    if let Err(error) = open::that(&url) {
        tracing::warn!("could not open the browser: {error}");
    }

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown())
        .await?;

    Ok(())
}

async fn existing_instance(url: &str) -> bool {
    let Ok(client) = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
    else {
        return false;
    };
    match client.get(format!("{url}/api/settings")).send().await {
        Ok(response) if response.status().is_success() => response
            .json::<serde_json::Value>()
            .await
            .map(|value| value.get("download_dir").is_some())
            .unwrap_or(false),
        _ => false,
    }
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
