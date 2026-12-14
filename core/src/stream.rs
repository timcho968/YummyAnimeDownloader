use serde::{Deserialize, Serialize};
use url::Url;

use crate::ids::Quality;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamKind {
    Hls,
}

#[derive(Debug, Clone)]
pub struct Stream {
    pub quality: Quality,
    pub kind: StreamKind,
    pub url: Url,
    pub headers: Vec<(String, String)>,
}

/// Non-empty set of streams for one episode, sorted by quality (best first).
#[derive(Debug, Clone)]
pub struct StreamSet(Vec<Stream>);

impl StreamSet {
    pub fn new(mut streams: Vec<Stream>) -> Result<Self, EmptyStreamSet> {
        streams.sort_by(|a, b| b.quality.cmp(&a.quality));
        streams.dedup_by(|a, b| a.quality == b.quality);
        if streams.is_empty() {
            return Err(EmptyStreamSet);
        }
        Ok(Self(streams))
    }

    pub fn best(&self) -> &Stream {
        &self.0[0]
    }

    pub fn lowest(&self) -> &Stream {
        &self.0[self.0.len() - 1]
    }

    pub fn get(&self, quality: Quality) -> Option<&Stream> {
        self.0.iter().find(|stream| stream.quality == quality)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Stream> {
        self.0.iter()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Exact quality, otherwise the best one below it, otherwise the lowest available.
    pub fn choose(&self, asked: Quality) -> Selection {
        let actual = self
            .get(asked)
            .or_else(|| self.iter().find(|stream| stream.quality < asked))
            .unwrap_or_else(|| self.lowest())
            .quality;
        Selection { asked, actual }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    pub asked: Quality,
    pub actual: Quality,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("stream set must not be empty")]
pub struct EmptyStreamSet;

#[cfg(test)]
mod tests {
    use super::*;

    fn stream(height: u16) -> Stream {
        Stream {
            quality: Quality::new(height).unwrap(),
            kind: StreamKind::Hls,
            url: Url::parse(&format!("https://example.test/{height}.m3u8")).unwrap(),
            headers: Vec::new(),
        }
    }

    #[test]
    fn rejects_empty() {
        assert!(StreamSet::new(Vec::new()).is_err());
    }

    #[test]
    fn sorts_and_dedupes() {
        let set = StreamSet::new(vec![stream(360), stream(720), stream(480), stream(720)]).unwrap();
        let qualities: Vec<u16> = set.iter().map(|s| s.quality.height()).collect();
        assert_eq!(qualities, vec![720, 480, 360]);
    }

    #[test]
    fn chooses_exact_below_or_lowest() {
        let set = StreamSet::new(vec![stream(360), stream(480), stream(720)]).unwrap();
        assert_eq!(set.choose(Quality::P480).actual, Quality::P480);
        assert_eq!(set.choose(Quality::P1080).actual, Quality::P720);
        assert_eq!(set.choose(Quality::new(500).unwrap()).actual, Quality::P480);
    }
}
