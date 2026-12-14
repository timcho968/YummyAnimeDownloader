use serde::{Deserialize, Serialize};
use url::Url;

use crate::ids::{EpisodeNumber, Slug};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Episode {
    pub number: EpisodeNumber,
    pub dubbing: String,
    pub iframe: Url,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Anime {
    pub slug: Slug,
    pub title: String,
    pub poster: Option<Url>,
    pub rating: Option<f32>,
    pub description: Option<String>,
    pub episodes: Vec<Episode>,
    /// All dubbings of this anime, best (most viewed) first.
    pub dubbings: Vec<DubbingInfo>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DubbingInfo {
    pub name: String,
    /// Episodes available on a supported player.
    pub available: u32,
    /// Every unique episode of this dubbing, including unsupported players.
    pub total: u32,
    pub views: u64,
}

impl Anime {
    pub fn episodes_for<'a>(&'a self, dubbing: &'a str) -> impl Iterator<Item = &'a Episode> + 'a {
        self.episodes
            .iter()
            .filter(move |episode| episode.dubbing == dubbing)
    }
}
