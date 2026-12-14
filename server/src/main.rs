mod adapters;
mod api;
mod jobs;
mod ports;
mod settings;
mod store;

use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::sync::broadcast;
use tracing_appender::non_blocking::WorkerGuard;
use tracing_appender::rolling::{RollingFileAppender, Rotation};
use tracing_subscriber::fmt::writer::BoxMakeWriter;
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
    if let Err(error) = std::fs::create_dir_all(&current_dir) {
        // Keep the UI reachable: the user can still change the folder in settings.
        tracing::warn!(
            "download directory {} is not available: {error}",
            current_dir.display()
        );
    }

    let catalog = Arc::new(YaniCatalog::new());
    let adapters = Arc::new(Adapters {
        resolver: Arc::new(KodikResolver::new()),
        downloader: Arc::new(HttpDownloader::new(4)),
        muxer: Arc::new(TransmuxMuxer),
        probe: Arc::new(HttpProbe::new()),
    });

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

    // Only the instance that owns the port may touch the job store and parts.
    let restored = store::load();
    store::clean_parts(&current_dir, &restored);

    let (events, _) = broadcast::channel(1024);
    let manager = jobs::spawn(
        adapters,
        download_dir.clone(),
        PARALLEL,
        events.clone(),
        restored,
        Some(store::store_path()),
    );

    let state = api::AppState {
        manager,
        catalog,
        events,
        download_dir: download_dir.clone(),
    };
    let app = api::router(state);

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
    // The first instance may still be cleaning up and not serving yet.
    for _ in 0..10 {
        match client.get(format!("{url}/api/settings")).send().await {
            Ok(response) if response.status().is_success() => {
                return response
                    .json::<serde_json::Value>()
                    .await
                    .map(|value| value.get("download_dir").is_some())
                    .unwrap_or(false);
            }
            _ => tokio::time::sleep(Duration::from_millis(300)).await,
        }
    }
    false
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let (writer, guard) = log_writer();
    if let Some(guard) = guard {
        Box::leak(Box::new(guard));
    }

    tracing_subscriber::registry()
        .with(filter)
        .with(tracing_subscriber::fmt::layer())
        .with(
            tracing_subscriber::fmt::layer()
                .with_writer(writer)
                .with_ansi(false),
        )
        .init();
}

/// File logging is best-effort: a read-only install directory must not stop
/// the app. Try the exe directory, then the temp directory, then stderr.
fn log_writer() -> (BoxMakeWriter, Option<WorkerGuard>) {
    for directory in [
        settings::exe_dir().join("logs"),
        std::env::temp_dir().join("yummy-logs"),
    ] {
        if let Ok(appender) = RollingFileAppender::builder()
            .rotation(Rotation::DAILY)
            .filename_prefix("app.log")
            .build(&directory)
        {
            let (writer, guard) = tracing_appender::non_blocking(appender);
            return (BoxMakeWriter::new(writer), Some(guard));
        }
    }

    eprintln!("file logging is unavailable, using stderr");
    (BoxMakeWriter::new(std::io::stderr), None)
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutting down");
}
