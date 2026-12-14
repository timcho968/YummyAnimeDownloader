use std::path::PathBuf;
use std::sync::{Arc, RwLock};

use axum::body::Body;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path, Query, Request, State};
use axum::http::{header, HeaderMap, Method, StatusCode, Uri};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use rust_embed::RustEmbed;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, oneshot};
use url::Url;
use yummy_core::{Anime, EpisodeNumber, Job, JobId, JobUpdate, Quality, Slug};

use crate::jobs::{Command, SnapshotData};
use crate::ports::{CatalogError, CatalogPort};
use crate::settings;

#[derive(Clone)]
pub struct AppState {
    pub manager: mpsc::Sender<Command>,
    pub catalog: Arc<dyn CatalogPort>,
    pub events: broadcast::Sender<JobUpdate>,
    pub download_dir: Arc<RwLock<PathBuf>>,
}

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/api/anime", get(anime))
        .route("/api/jobs", get(list_jobs).post(create_jobs))
        .route("/api/jobs/{id}/retry", post(retry_job))
        .route("/api/settings", get(get_settings).post(update_settings))
        .route("/ws", get(ws))
        .fallback(static_handler)
        .layer(middleware::from_fn(local_host))
        .with_state(state)
}

/// The app only listens on 127.0.0.1. Rejecting foreign Host headers blocks
/// DNS-rebinding pages from reaching the local API.
async fn local_host(request: Request, next: Next) -> Response {
    if !is_local_host(request.headers()) {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    // A cross-site form can POST without a body; the browser sends Origin.
    if request.method() == Method::POST && !same_origin(request.headers()) {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    next.run(request).await
}

fn is_local_host(headers: &HeaderMap) -> bool {
    let Some(host) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let host = host.to_ascii_lowercase();
    host == format!("127.0.0.1:{}", settings::PORT)
        || host == format!("localhost:{}", settings::PORT)
}

#[derive(Debug, Serialize)]
struct SettingsDto {
    download_dir: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UpdateSettingsRequest {
    download_dir: String,
}

async fn get_settings(State(state): State<AppState>) -> Result<Json<SettingsDto>, ApiError> {
    let dir = state
        .download_dir
        .read()
        .map_err(|_| ApiError::internal("настройки недоступны"))?
        .clone();
    Ok(Json(SettingsDto {
        download_dir: dir.to_string_lossy().into_owned(),
    }))
}

async fn update_settings(
    State(state): State<AppState>,
    Json(request): Json<UpdateSettingsRequest>,
) -> Result<Json<SettingsDto>, ApiError> {
    let raw = request.download_dir.trim();
    if raw.is_empty() {
        return Err(ApiError::bad_request("empty_path", "путь не может быть пустым"));
    }
    let path = PathBuf::from(raw);
    if !path.is_absolute() {
        return Err(ApiError::bad_request(
            "relative_path",
            "нужен абсолютный путь",
        ));
    }
    std::fs::create_dir_all(&path)
        .map_err(|error| ApiError::bad_request("bad_path", error.to_string()))?;
    settings::save_download_dir(&path)
        .map_err(|error| ApiError::internal(format!("не удалось сохранить настройки: {error}")))?;
    *state
        .download_dir
        .write()
        .map_err(|_| ApiError::internal("настройки недоступны"))? = path.clone();

    Ok(Json(SettingsDto {
        download_dir: path.to_string_lossy().into_owned(),
    }))
}

#[derive(Debug, Deserialize)]
struct AnimeQuery {
    url: String,
}

async fn anime(
    State(state): State<AppState>,
    Query(query): Query<AnimeQuery>,
) -> Result<Json<Anime>, ApiError> {
    let slug = slug_from_input(&query.url)?;
    let anime = state
        .catalog
        .anime(&slug)
        .await
        .map_err(ApiError::catalog)?;
    Ok(Json(anime))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateJobsRequest {
    anime_url: String,
    dubbing: String,
    quality: u16,
    episodes: Vec<u16>,
}

#[derive(Debug, Serialize)]
struct CreateJobsResponse {
    ids: Vec<JobId>,
}

async fn create_jobs(
    State(state): State<AppState>,
    Json(request): Json<CreateJobsRequest>,
) -> Result<Json<CreateJobsResponse>, ApiError> {
    let slug = slug_from_input(&request.anime_url)?;
    let anime = state
        .catalog
        .anime(&slug)
        .await
        .map_err(ApiError::catalog)?;
    let quality = Quality::new(request.quality)
        .map_err(|error| ApiError::bad_request("bad_quality", error.to_string()))?;
    if !quality.is_supported() {
        return Err(ApiError::bad_request(
            "bad_quality",
            "поддерживаются только 360p, 480p и 720p",
        ));
    }

    let mut episodes = Vec::with_capacity(request.episodes.len());
    for number in request.episodes {
        let number = EpisodeNumber::new(number)
            .map_err(|error| ApiError::bad_request("bad_episode", error.to_string()))?;
        episodes.push(number);
    }

    let (reply, receiver) = oneshot::channel();
    state
        .manager
        .send(Command::CreateBatch {
            anime,
            dubbing: request.dubbing,
            quality,
            episodes,
            reply,
        })
        .await
        .map_err(|_| ApiError::internal("менеджер загрузок остановлен"))?;

    let ids = receiver
        .await
        .map_err(|_| ApiError::internal("менеджер не ответил"))?
        .map_err(|message| ApiError::bad_request("invalid_selection", message))?;

    Ok(Json(CreateJobsResponse { ids }))
}

async fn list_jobs(State(state): State<AppState>) -> Result<Json<Vec<Job>>, ApiError> {
    let snapshot = snapshot(&state).await?;
    Ok(Json(snapshot.jobs))
}

async fn retry_job(
    State(state): State<AppState>,
    Path(id): Path<u64>,
) -> Result<StatusCode, ApiError> {
    let (reply, receiver) = oneshot::channel();
    state
        .manager
        .send(Command::Retry {
            id: JobId(id),
            reply,
        })
        .await
        .map_err(|_| ApiError::internal("менеджер загрузок остановлен"))?;
    receiver
        .await
        .map_err(|_| ApiError::internal("менеджер не ответил"))?
        .map_err(|message| ApiError::bad_request("retry", message))?;
    Ok(StatusCode::NO_CONTENT)
}

async fn ws(
    ws: WebSocketUpgrade,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Response {
    if !same_origin(&headers) {
        return (StatusCode::FORBIDDEN, "forbidden").into_response();
    }
    ws.on_upgrade(move |socket| handle_socket(socket, state))
}

/// A browser always sends `Origin` on a WebSocket handshake. Reject foreign
/// origins so an arbitrary web page cannot read the local job list.
fn same_origin(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN) else {
        return true;
    };
    let Some(host) = headers.get(header::HOST) else {
        return false;
    };
    let (Ok(origin), Ok(host)) = (origin.to_str(), host.to_str()) else {
        return false;
    };
    let Ok(origin) = Url::parse(origin) else {
        return false;
    };
    let Some(origin_host) = origin.host_str() else {
        return false;
    };
    let authority = match origin.port_or_known_default() {
        Some(port) => format!("{origin_host}:{port}"),
        None => origin_host.to_owned(),
    };
    authority.eq_ignore_ascii_case(host)
}

async fn handle_socket(mut socket: WebSocket, state: AppState) {
    let mut updates = state.events.subscribe();

    if !send_snapshot(&mut socket, &state).await {
        return;
    }

    loop {
        tokio::select! {
            update = updates.recv() => {
                match update {
                    Ok(update) => {
                        let Ok(text) = serde_json::to_string(&update) else { continue; };
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => {
                        if !send_snapshot(&mut socket, &state).await {
                            return;
                        }
                    }
                    Err(broadcast::error::RecvError::Closed) => return,
                }
            }
            message = socket.recv() => {
                match message {
                    None => return,
                    Some(Ok(Message::Close(_))) => return,
                    Some(Err(_)) => return,
                    _ => {}
                }
            }
        }
    }
}

async fn send_snapshot(socket: &mut WebSocket, state: &AppState) -> bool {
    let Ok(snapshot) = snapshot(state).await else {
        return false;
    };
    let Ok(text) = serde_json::to_string(&JobUpdate::Snapshot {
        jobs: snapshot.jobs,
        progress: snapshot.progress,
    }) else {
        return false;
    };
    socket.send(Message::Text(text.into())).await.is_ok()
}

async fn snapshot(state: &AppState) -> Result<SnapshotData, ApiError> {
    let (reply, receiver) = oneshot::channel();
    state
        .manager
        .send(Command::Snapshot { reply })
        .await
        .map_err(|_| ApiError::internal("менеджер загрузок остановлен"))?;
    receiver
        .await
        .map_err(|_| ApiError::internal("менеджер не ответил"))
}

fn slug_from_input(raw: &str) -> Result<Slug, ApiError> {
    let raw = raw.trim();
    if raw.is_empty() {
        return Err(ApiError::bad_request("empty_url", "ссылка пустая"));
    }

    let path = if raw.contains('/') {
        let url = if raw.starts_with("http://") || raw.starts_with("https://") {
            Url::parse(raw)
        } else {
            Url::parse(&format!("https://{raw}"))
        }
        .map_err(|error| ApiError::bad_request("bad_url", error.to_string()))?;
        url.path().to_owned()
    } else {
        raw.to_owned()
    };

    let mut candidate = path.trim_matches('/');
    for prefix in ["catalog/item/", "anime/"] {
        if let Some(rest) = candidate.strip_prefix(prefix) {
            candidate = rest;
            break;
        }
    }
    let candidate = candidate.split('/').next().unwrap_or(candidate);

    Slug::parse(candidate).map_err(|error| ApiError::bad_request("bad_url", error.to_string()))
}

#[derive(Debug)]
pub struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn bad_request(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::BAD_REQUEST,
            code,
            message: message.into(),
        }
    }

    fn internal(message: impl Into<String>) -> Self {
        Self {
            status: StatusCode::INTERNAL_SERVER_ERROR,
            code: "internal",
            message: message.into(),
        }
    }

    fn catalog(error: CatalogError) -> Self {
        let status = match error {
            CatalogError::Http(404) => StatusCode::NOT_FOUND,
            CatalogError::Http(_) | CatalogError::Network(_) | CatalogError::Parse(_) => {
                StatusCode::BAD_GATEWAY
            }
        };
        let message = if matches!(error, CatalogError::Http(404)) {
            "аниме не найдено: проверь ссылку".to_owned()
        } else {
            error.to_string()
        };
        Self {
            status,
            code: "catalog",
            message,
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = serde_json::json!({
            "error": {
                "code": self.code,
                "message": self.message,
            }
        });
        (self.status, Json(body)).into_response()
    }
}

#[derive(RustEmbed)]
#[folder = "../web/dist"]
struct Assets;

#[cfg(test)]
mod tests {
    use super::*;

    fn headers(host: &str, origin: Option<&str>) -> HeaderMap {
        let mut map = HeaderMap::new();
        map.insert(header::HOST, host.parse().unwrap());
        if let Some(origin) = origin {
            map.insert(header::ORIGIN, origin.parse().unwrap());
        }
        map
    }

    #[test]
    fn websocket_origin_must_match_host() {
        assert!(same_origin(&headers(
            "127.0.0.1:28473",
            Some("http://127.0.0.1:28473")
        )));
        assert!(same_origin(&headers("127.0.0.1:28473", None)));
        assert!(!same_origin(&headers(
            "127.0.0.1:28473",
            Some("http://evil.example")
        )));
        assert!(!same_origin(&headers(
            "127.0.0.1:28473",
            Some("http://127.0.0.1:1234")
        )));
    }

    #[test]
    fn host_must_be_loopback() {
        let mut map = HeaderMap::new();
        map.insert(header::HOST, "127.0.0.1:28473".parse().unwrap());
        assert!(is_local_host(&map));

        map.insert(header::HOST, "LOCALHOST:28473".parse().unwrap());
        assert!(is_local_host(&map));

        map.insert(header::HOST, "evil.example:28473".parse().unwrap());
        assert!(!is_local_host(&map));

        map.insert(header::HOST, "127.0.0.1:1234".parse().unwrap());
        assert!(!is_local_host(&map));

        assert!(!is_local_host(&HeaderMap::new()));
    }
}

async fn static_handler(uri: Uri) -> Response {
    let path = uri.path().trim_start_matches('/');
    let path = if path.is_empty() { "index.html" } else { path };
    let Some(content) = Assets::get(path) else {
        return (StatusCode::NOT_FOUND, "not found").into_response();
    };
    let mime = mime_guess::from_path(path).first_or_octet_stream();
    Response::builder()
        .header(header::CONTENT_TYPE, mime.as_ref())
        .body(Body::from(content.data.into_owned()))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}
