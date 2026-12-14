use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;

use futures::StreamExt;
use gloo_net::http::Request;
use gloo_net::websocket::{futures::WebSocket, Message};
use gloo_timers::future::TimeoutFuture;
use leptos::prelude::*;
use serde::Deserialize;
use wasm_bindgen_futures::spawn_local;
use yummy_core::{Anime, EpisodeNumber, Job, JobId, JobState, JobUpdate, WaitReason};

#[derive(Debug, Clone)]
struct ProgressInfo {
    done: u64,
    speed_bps: u64,
    segments_done: u32,
    segments_total: u32,
}

#[derive(Debug, Deserialize)]
struct CreateResponse {
    #[allow(dead_code)]
    ids: Vec<JobId>,
}

fn main() {
    console_error_panic_hook::set_once();
    leptos::mount::mount_to_body(App);
}

#[component]
fn App() -> impl IntoView {
    let url = RwSignal::new(String::new());
    let anime = RwSignal::new(None::<Anime>);
    let status = RwSignal::new(String::new());
    let status_error = RwSignal::new(false);
    let dubbing = RwSignal::new(String::new());
    let quality = RwSignal::new(720u16);
    let selected = RwSignal::new(HashSet::<EpisodeNumber>::new());
    let jobs = RwSignal::new(Vec::<Job>::new());
    let progress = RwSignal::new(HashMap::<JobId, ProgressInfo>::new());
    let range_from = RwSignal::new(String::new());
    let range_to = RwSignal::new(String::new());
    let download_dir = RwSignal::new(String::new());
    let settings_status = RwSignal::new(String::new());
    let settings_error = RwSignal::new(false);
    let creating = RwSignal::new(false);

    spawn_local(async move {
        if let Ok(dir) = fetch_settings().await {
            download_dir.set(dir);
        }
        if let Ok(mut list) = fetch_jobs().await {
            sort_jobs(&mut list);
            jobs.set(list);
        }
        websocket_loop(jobs, progress).await;
    });

    let load_seq = Rc::new(Cell::new(0u64));
    let load = {
        let load_seq = load_seq.clone();
        move |_| {
            let input = url.get();
            let seq = load_seq.get() + 1;
            load_seq.set(seq);
            let load_seq = load_seq.clone();
            spawn_local(async move {
                status_error.set(false);
                status.set("Загрузка...".to_owned());
                match fetch_anime(&input).await {
                    Ok(anime_value) => {
                        // A slower earlier request must not overwrite a newer one.
                        if load_seq.get() != seq {
                            return;
                        }
                        let first_dubbing = anime_value
                            .dubbings
                            .iter()
                            .find(|dubbing| dubbing.available > 0)
                            .or_else(|| anime_value.dubbings.first())
                            .map(|dubbing| dubbing.name.clone())
                            .unwrap_or_default();
                        dubbing.set(first_dubbing);
                        selected.set(HashSet::new());
                        status.set(format!(
                            "Серий доступно: {}",
                            anime_value.episodes.len()
                        ));
                        anime.set(Some(anime_value));
                    }
                    Err(error) => {
                        if load_seq.get() != seq {
                            return;
                        }
                        status_error.set(true);
                        status.set(format!("Ошибка: {error}"));
                    }
                }
            });
        }
    };

    let save_settings = move |_| {
        let value = download_dir.get();
        spawn_local(async move {
            settings_error.set(false);
            settings_status.set("Сохранение...".to_owned());
            match update_settings(&value).await {
                Ok(dir) => {
                    download_dir.set(dir);
                    settings_status.set("Сохранено".to_owned());
                }
                Err(error) => {
                    settings_error.set(true);
                    settings_status.set(format!("Ошибка: {error}"));
                }
            }
        });
    };

    let select_all = move |_| {
        if let Some(anime_value) = anime.get() {
            let current = dubbing.get();
            selected.set(
                anime_value
                    .episodes_for(&current)
                    .map(|episode| episode.number)
                    .collect(),
            );
        }
    };

    let deselect_all = move |_| selected.set(HashSet::new());

    let select_range = move |_| {
        let from = range_from.get().trim().parse::<u16>().ok();
        let to = range_to.get().trim().parse::<u16>().ok();
        if let (Some(from), Some(to), Some(anime_value)) = (from, to, anime.get())
            && from <= to
        {
            let current = dubbing.get();
            let mut picked = HashSet::new();
            for episode in anime_value.episodes_for(&current) {
                if episode.number.get() >= from && episode.number.get() <= to {
                    picked.insert(episode.number);
                }
            }
            selected.set(picked);
        }
    };

    let start_download = move |_| {
        if creating.get() {
            return;
        }
        let Some(anime_value) = anime.get() else {
            return;
        };
        let episodes: Vec<u16> = selected.get().iter().map(|number| number.get()).collect();
        if episodes.is_empty() {
            status_error.set(true);
            status.set("Выберите хотя бы одну серию".to_owned());
            return;
        }
        let slug = anime_value.slug.to_string();
        let current_dubbing = dubbing.get();
        let current_quality = quality.get();

        creating.set(true);
        spawn_local(async move {
            let result =
                create_jobs(&slug, &current_dubbing, current_quality, episodes).await;
            creating.set(false);
            match result {
                Ok(count) => {
                    status_error.set(false);
                    status.set(format!("В очереди: {count}"));
                }
                Err(error) => {
                    status_error.set(true);
                    status.set(format!("Ошибка: {error}"));
                }
            }
        });
    };

    let dubbing_cards = move || {
        let Some(anime_value) = anime.get() else {
            return ().into_any();
        };
        let max_views = anime_value
            .dubbings
            .iter()
            .map(|dubbing| dubbing.views)
            .max()
            .unwrap_or(1)
            .max(1);

        anime_value
            .dubbings
            .iter()
            .map(|info| {
                let name = info.name.clone();
                let select_name = name.clone();
                let active = move || dubbing.get() == name;
                let disabled = info.available == 0;
                let width =
                    format!("width: {:.0}%", info.views as f64 / max_views as f64 * 100.0);
                let badge = format!("{}/{}", info.available, info.total);
                let views = format_views(info.views);

                view! {
                    <button
                        class="dubbing-card"
                        class:selected=active.clone()
                        class:disabled=disabled
                        disabled=disabled
                        on:click=move |_| {
                            dubbing.set(select_name.clone());
                            selected.set(HashSet::new());
                        }
                    >
                        <div class="dubbing-head">
                            <span class="dubbing-name">{info.name.clone()}</span>
                            <span class="dubbing-badge">{badge}</span>
                        </div>
                        <div class="dubbing-meta">{views}</div>
                        <div class="dubbing-bar-container">
                            <div class="dubbing-bar" style=width></div>
                        </div>
                    </button>
                }
            })
            .collect_view()
            .into_any()
    };

    let episode_cards = move || {
        let Some(anime_value) = anime.get() else {
            return ().into_any();
        };
        let current = dubbing.get();
        anime_value
            .episodes_for(&current)
            .map(|episode| {
                let number = episode.number;
                view! {
                    <label
                        class="episode-card"
                        class:selected=move || selected.get().contains(&number)
                    >
                        <input
                            type="checkbox"
                            prop:checked=move || selected.get().contains(&number)
                            on:change=move |_| {
                                selected.update(|set| {
                                    if !set.remove(&number) {
                                        set.insert(number);
                                    }
                                });
                            }
                        />
                        <span class="ep-number">{format!("EP{}", number.get())}</span>
                    </label>
                }
            })
            .collect_view()
            .into_any()
    };

    let jobs_list = move || {
        let list = jobs.get();
        if list.is_empty() {
            return view! { <div class="empty-state">"Задач пока нет"</div> }.into_any();
        }
        let progress_map = progress.get();
        list.into_iter()
            .map(|job| {
                let id = job.id;
                let info = progress_map.get(&id).cloned();
                let (label, label_class) = state_text(&job.state);
                let percent = match &job.state {
                    JobState::Completed { .. } | JobState::Failed { .. } => 100.0,
                    _ => info
                        .as_ref()
                        .filter(|info| info.segments_total > 0)
                        .map(|info| {
                            (info.segments_done as f64 / info.segments_total as f64 * 100.0)
                                .min(100.0)
                        })
                        .unwrap_or(0.0),
                };
                let width = format!("width: {percent:.0}%");
                let bar_class = match &job.state {
                    JobState::Completed { .. } => "progress-bar done",
                    JobState::Failed { .. } => "progress-bar error",
                    JobState::Downloading
                        if info
                            .as_ref()
                            .is_none_or(|info| info.segments_total == 0) =>
                    {
                        "progress-bar indeterminate"
                    }
                    _ => "progress-bar",
                };
                let done_text = match &info {
                    Some(info) => {
                        let mut parts = vec![mb(info.done)];
                        if info.segments_total > 0 {
                            parts.push(format!(
                                "{}/{}",
                                info.segments_done, info.segments_total
                            ));
                        }
                        parts.join(" • ")
                    }
                    None => String::new(),
                };
                let speed_text = info
                    .as_ref()
                    .filter(|info| info.speed_bps > 0)
                    .map(|info| format!("{:.1} MB/s", info.speed_bps as f64 / 1_048_576.0))
                    .unwrap_or_default();
                let extra = match &job.state {
                    JobState::Completed { output, .. } => {
                        Some(view! { <span class="job-output">{output.clone()}</span> }.into_any())
                    }
                    JobState::Failed { error, retryable } => {
                        let job_id = job.id;
                        let retry = *retryable;
                        Some(
                            view! {
                                <div class="job-actions">
                                    <span class="job-error">{error.message.clone()}</span>
                                    {retry.then(|| {
                                        view! {
                                            <button
                                                class="job-retry"
                                                on:click=move |_| {
                                                    spawn_local(async move {
                                                        if let Err(error) = retry_job(job_id).await {
                                                            status_error.set(true);
                                                            status.set(format!("Ошибка: {error}"));
                                                        }
                                                    });
                                                }
                                            >
                                                "Повторить"
                                            </button>
                                        }
                                    })}
                                </div>
                            }
                            .into_any(),
                        )
                    }
                    _ => None,
                };

                view! {
                    <div class="progress-item">
                        <div class="progress-info">
                            <span class="job-title">
                                {format!(
                                    "{} — EP{} • {}",
                                    job.spec.anime_title,
                                    job.spec.episode.get(),
                                    job.spec.quality
                                )}
                            </span>
                            <span class=label_class>{label}</span>
                        </div>
                        <div class="progress-info">
                            <span>{job.spec.dubbing.clone()}</span>
                            <span>{done_text}" "{speed_text}</span>
                        </div>
                        <div class="progress-bar-container">
                            <div class=bar_class style=width></div>
                        </div>
                        {extra}
                    </div>
                }
            })
            .collect_view()
            .into_any()
    };

    view! {
        <div class="container">
            <header>
                <h1>"YummyAnime Downloader"</h1>
                <p class="subtitle">"Kodik • чистый Rust • без ffmpeg"</p>
            </header>

            <section class="settings-section">
                <div class="settings-row">
                    <label>"Папка загрузок:"</label>
                    <input
                        type="text"
                        placeholder="D:\\Anime или /home/user/Anime"
                        prop:value=move || download_dir.get()
                        on:input=move |event| download_dir.set(event_target_value(&event))
                    />
                    <button on:click=save_settings>"Сохранить"</button>
                </div>
                <div
                    class=move || if settings_error.get() { "status error" } else { "status" }
                >
                    {move || settings_status.get()}
                </div>
            </section>

            <section class="search-section">
                <div class="input-group">
                    <input
                        type="text"
                        placeholder="Вставь ссылку на аниме с yummyani.me"
                        prop:value=move || url.get()
                        on:input=move |event| url.set(event_target_value(&event))
                    />
                    <button on:click=load>"Загрузить"</button>
                </div>
                <div
                    class=move || if status_error.get() { "status error" } else { "status" }
                >
                    {move || status.get()}
                </div>
            </section>

            {move || match anime.get() {
                None => ().into_any(),
                Some(anime_value) => {
                    let poster = anime_value
                        .poster
                        .as_ref()
                        .map(|url| url.to_string())
                        .unwrap_or_default();
                    view! {
                        <section class="anime-info">
                            <div class="anime-header">
                                <img id="anime-poster" src=poster alt="" />
                                <div class="anime-meta">
                                    <h2>{anime_value.title.clone()}</h2>
                                    {anime_value.rating.map(|rating| {
                                        view! { <p id="anime-rating">{format!("Рейтинг: {rating:.2}")}</p> }
                                    })}
                                    <p id="anime-desc">{anime_value.description.clone().unwrap_or_default()}</p>
                                </div>
                            </div>
                        </section>
                    }
                    .into_any()
                }
            }}

            {move || match anime.get() {
                None => ().into_any(),
                Some(_) => view! {
                    <section class="episodes-section">
                        <h3>"Серии"</h3>
                        <div class="dubbing-block">
                            <label>"Озвучки"</label>
                            <div class="dubbing-list">{dubbing_cards}</div>
                        </div>
                        <div class="controls">
                            <div class="control-group">
                                <label>"Качество:"</label>
                                <select
                                    prop:value=move || quality.get().to_string()
                                    on:change=move |event| {
                                        if let Ok(value) = event_target_value(&event).parse::<u16>() {
                                            quality.set(value);
                                        }
                                    }
                                >
                                    <option value="720">"720p"</option>
                                    <option value="480">"480p"</option>
                                    <option value="360">"360p"</option>
                                </select>
                            </div>
                            <div class="control-group range-group">
                                <label>"Серии:"</label>
                                <input
                                    type="number"
                                    class="range-input"
                                    placeholder="от"
                                    prop:value=move || range_from.get()
                                    on:input=move |event| range_from.set(event_target_value(&event))
                                />
                                <span class="range-sep">"—"</span>
                                <input
                                    type="number"
                                    class="range-input"
                                    placeholder="до"
                                    prop:value=move || range_to.get()
                                    on:input=move |event| range_to.set(event_target_value(&event))
                                />
                                <button class="range-btn" on:click=select_range>"Выбрать"</button>
                            </div>
                        </div>

                        <div class="episodes-list">{episode_cards}</div>

                        <div class="batch-controls">
                            <button on:click=select_all>"Выбрать все"</button>
                            <button on:click=deselect_all>"Снять все"</button>
                            <button
                                class="download-btn"
                                disabled=move || creating.get()
                                on:click=start_download
                            >
                                "Скачать выбранные"
                            </button>
                        </div>
                    </section>
                }
                .into_any(),
            }}

            <section class="downloads-section">
                <h3>"Загрузки"</h3>
                <div class="progress-list">{jobs_list}</div>
            </section>
        </div>
    }
}

/// Active jobs first (in creation order), then finished history (newest first).
fn sort_jobs(list: &mut Vec<Job>) {
    list.sort_by(|a, b| {
        let a_finished = a.state.is_terminal();
        let b_finished = b.state.is_terminal();
        a_finished.cmp(&b_finished).then_with(|| {
            if a_finished {
                b.id.0.cmp(&a.id.0)
            } else {
                a.id.0.cmp(&b.id.0)
            }
        })
    });
}

fn state_text(state: &JobState) -> (String, &'static str) {
    match state {
        JobState::Queued => ("В очереди".to_owned(), "job-meta"),
        JobState::Resolving => ("Получение ссылок...".to_owned(), "job-meta"),
        JobState::Waiting { reason, .. } => (
            match reason {
                WaitReason::Network => "Ждём сеть...",
                WaitReason::Server | WaitReason::RateLimit => "Повтор...",
                WaitReason::LinksExpired => "Обновляем ссылки...",
            }
            .to_owned(),
            "job-meta",
        ),
        JobState::Ready { selection } => (
            format!("Ссылки: {}", selection.actual),
            "job-meta",
        ),
        JobState::Downloading => ("Скачивание...".to_owned(), "job-meta"),
        JobState::Muxing => ("Склейка...".to_owned(), "job-meta"),
        JobState::Completed { .. } => ("Готово".to_owned(), "status success"),
        JobState::Failed { .. } => ("Ошибка".to_owned(), "job-error"),
    }
}

fn mb(bytes: u64) -> String {
    format!("{:.0} MB", bytes as f64 / 1_048_576.0)
}

fn format_views(views: u64) -> String {
    if views >= 1_000_000 {
        format!("{:.1}M", views as f64 / 1_000_000.0)
    } else if views >= 1_000 {
        format!("{:.1}K", views as f64 / 1_000.0)
    } else {
        views.to_string()
    }
}

async fn fetch_anime(input: &str) -> Result<Anime, String> {
    let encoded = js_sys::encode_uri_component(input);
    let response = Request::get(&format!("/api/anime?url={encoded}"))
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if !response.ok() {
        return Err(http_error(response).await);
    }
    response
        .json::<Anime>()
        .await
        .map_err(|error| error.to_string())
}

async fn fetch_jobs() -> Result<Vec<Job>, String> {
    let response = Request::get("/api/jobs")
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if !response.ok() {
        return Err(http_error(response).await);
    }
    response
        .json::<Vec<Job>>()
        .await
        .map_err(|error| error.to_string())
}

#[derive(Debug, Deserialize)]
struct SettingsResponse {
    download_dir: String,
}

async fn create_jobs(
    anime_url: &str,
    dubbing: &str,
    quality: u16,
    episodes: Vec<u16>,
) -> Result<usize, String> {
    let requested = episodes.len();
    let payload = serde_json::json!({
        "anime_url": anime_url,
        "dubbing": dubbing,
        "quality": quality,
        "episodes": episodes,
    });
    let request = Request::post("/api/jobs")
        .json(&payload)
        .map_err(|error| error.to_string())?;
    let response = request.send().await.map_err(|error| error.to_string())?;
    if !response.ok() {
        return Err(http_error(response).await);
    }
    match response.json::<CreateResponse>().await {
        Ok(created) => Ok(created.ids.len()),
        Err(_) => Ok(requested),
    }
}

async fn retry_job(id: JobId) -> Result<(), String> {
    let response = Request::post(&format!("/api/jobs/{}/retry", id.0))
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if !response.ok() {
        return Err(http_error(response).await);
    }
    Ok(())
}

async fn fetch_settings() -> Result<String, String> {
    let response = Request::get("/api/settings")
        .send()
        .await
        .map_err(|error| error.to_string())?;
    if !response.ok() {
        return Err(http_error(response).await);
    }
    response
        .json::<SettingsResponse>()
        .await
        .map(|settings| settings.download_dir)
        .map_err(|error| error.to_string())
}

async fn update_settings(dir: &str) -> Result<String, String> {
    let payload = serde_json::json!({ "download_dir": dir });
    let request = Request::post("/api/settings")
        .json(&payload)
        .map_err(|error| error.to_string())?;
    let response = request.send().await.map_err(|error| error.to_string())?;
    if !response.ok() {
        return Err(http_error(response).await);
    }
    response
        .json::<SettingsResponse>()
        .await
        .map(|settings| settings.download_dir)
        .map_err(|error| error.to_string())
}

async fn http_error(response: gloo_net::http::Response) -> String {
    let status = response.status();
    if let Ok(value) = response.json::<serde_json::Value>().await
        && let Some(message) = value
            .get("error")
            .and_then(|error| error.get("message"))
            .and_then(|message| message.as_str())
    {
        return message.to_owned();
    }
    format!("HTTP {status}")
}

async fn websocket_loop(
    jobs: RwSignal<Vec<Job>>,
    progress: RwSignal<HashMap<JobId, ProgressInfo>>,
) {
    loop {
        let Some(window) = web_sys::window() else {
            TimeoutFuture::new(2000).await;
            continue;
        };
        let location = window.location();
        let host = location.host().unwrap_or_default();
        let protocol = if location.protocol().unwrap_or_default() == "https:" {
            "wss"
        } else {
            "ws"
        };
        let ws_url = format!("{protocol}://{host}/ws");

        if let Ok(mut socket) = WebSocket::open(&ws_url) {
            while let Some(message) = socket.next().await {
                let Ok(Message::Text(text)) = message else {
                    continue;
                };
                let Ok(update) = serde_json::from_str::<JobUpdate>(&text) else {
                    continue;
                };
                match update {
                    JobUpdate::Snapshot {
                        jobs: mut list,
                        progress: snapshot_progress,
                    } => {
                        sort_jobs(&mut list);
                        let mut map = HashMap::new();
                        for info in snapshot_progress {
                            map.insert(
                                info.id,
                                ProgressInfo {
                                    done: info.done,
                                    speed_bps: info.speed_bps,
                                    segments_done: info.segments_done,
                                    segments_total: info.segments_total,
                                },
                            );
                        }
                        progress.set(map);
                        jobs.set(list);
                    }
                    JobUpdate::State { job } => {
                        jobs.update(|list| {
                            match list.iter_mut().find(|existing| existing.id == job.id) {
                                Some(existing) => *existing = job.clone(),
                                None => list.push(job.clone()),
                            }
                            sort_jobs(list);
                        });
                    }
                    JobUpdate::Progress {
                        id,
                        done,
                        speed_bps,
                        segments_done,
                        segments_total,
                    } => {
                        progress.update(|map| {
                            map.insert(
                                id,
                                ProgressInfo {
                                    done,
                                    speed_bps,
                                    segments_done,
                                    segments_total,
                                },
                            );
                        });
                    }
                }
            }
        }

        TimeoutFuture::new(2000).await;
    }
}
