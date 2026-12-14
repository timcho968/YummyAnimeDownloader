use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use async_trait::async_trait;
use reqwest::Client;
use serde::de::DeserializeOwned;
use serde::Deserialize;
use url::Url;
use yummy_core::{Anime, DubbingInfo, Episode, EpisodeNumber, Slug};

use crate::ports::{CatalogError, CatalogPort};

const BASE_URL: &str = "https://api.yani.tv";
const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

pub struct YaniCatalog {
    client: Client,
}

impl YaniCatalog {
    pub fn new() -> Self {
        let client = Client::builder()
            .user_agent(USER_AGENT)
            .timeout(Duration::from_secs(20))
            .build()
            .expect("reqwest client");
        Self { client }
    }

    async fn get<T: DeserializeOwned>(&self, url: String) -> Result<T, CatalogError> {
        let response = self
            .client
            .get(url)
            .header("Accept", "application/json")
            .header("Lang", "ru")
            .send()
            .await
            .map_err(|error| CatalogError::Network(error.to_string()))?;
        let status = response.status();
        if !status.is_success() {
            return Err(CatalogError::Http(status.as_u16()));
        }
        response
            .json::<T>()
            .await
            .map_err(|error| CatalogError::Parse(error.to_string()))
    }
}

impl Default for YaniCatalog {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl CatalogPort for YaniCatalog {
    async fn anime(&self, slug: &Slug) -> Result<Anime, CatalogError> {
        let url = format!("{BASE_URL}/anime/{slug}");
        let envelope: AnimeEnvelope = self.get(url).await?;
        let raw = envelope.response;

        let videos: VideosEnvelope = self
            .get(format!("{BASE_URL}/anime/{}/videos", raw.anime_id))
            .await?;

        #[derive(Default)]
        struct Agg {
            views: u64,
            kodik: bool,
        }

        let mut grouped: HashMap<String, BTreeMap<u16, Agg>> = HashMap::new();
        let mut episodes = Vec::new();

        for video in videos.response {
            let Ok(number) = EpisodeNumber::parse(&video.number) else {
                continue;
            };
            let dubbing = video.data.dubbing;
            let entry = grouped
                .entry(dubbing.clone())
                .or_default()
                .entry(number.get())
                .or_default();
            entry.views = entry.views.max(video.views.unwrap_or(0));

            if video.data.player.to_lowercase().contains("kodik")
                && !entry.kodik
                && let Some(iframe) = absolute_url(&video.iframe_url)
            {
                entry.kodik = true;
                episodes.push(Episode {
                    number,
                    dubbing,
                    iframe,
                });
            }
        }

        let mut dubbings = Vec::with_capacity(grouped.len());
        for (name, entries) in grouped {
            let total = entries.len() as u32;
            let available = entries.values().filter(|entry| entry.kodik).count() as u32;
            let views = entries.values().map(|entry| entry.views).sum();
            dubbings.push(DubbingInfo {
                name,
                available,
                total,
                views,
            });
        }
        dubbings.sort_by(|a, b| b.views.cmp(&a.views).then(a.name.cmp(&b.name)));
        episodes.sort_by(|a, b| a.dubbing.cmp(&b.dubbing).then(a.number.cmp(&b.number)));

        Ok(Anime {
            slug: slug.clone(),
            title: raw.title,
            poster: raw.poster.and_then(|poster| poster.fullsize).and_then(|url| absolute_url(&url)),
            rating: raw.rating.and_then(|rating| rating.average).map(|value| value as f32),
            description: raw.description,
            episodes,
            dubbings,
        })
    }
}

fn absolute_url(raw: &str) -> Option<Url> {
    let normalized = if raw.starts_with("//") {
        format!("https:{raw}")
    } else {
        raw.to_owned()
    };
    Url::parse(&normalized).ok()
}

#[derive(Debug, Deserialize)]
struct AnimeEnvelope {
    response: RawAnime,
}

#[derive(Debug, Deserialize)]
struct RawAnime {
    anime_id: u32,
    title: String,
    description: Option<String>,
    poster: Option<RawPoster>,
    rating: Option<RawRating>,
}

#[derive(Debug, Deserialize)]
struct RawPoster {
    fullsize: Option<String>,
}

#[derive(Debug, Deserialize)]
struct RawRating {
    average: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct VideosEnvelope {
    response: Vec<RawVideo>,
}

#[derive(Debug, Deserialize)]
struct RawVideo {
    number: String,
    iframe_url: String,
    #[serde(default)]
    views: Option<u64>,
    data: RawVideoData,
}

#[derive(Debug, Deserialize)]
struct RawVideoData {
    player: String,
    dubbing: String,
}
