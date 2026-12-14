use serde::{Deserialize, Serialize};
use url::Url;

use crate::ids::Quality;

#[derive(Debug, Clone)]
pub struct Stream {
    pub quality: Quality,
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

    pub fn get(&self, quality: Quality) -> Option<&Stream> {
        self.0.iter().find(|stream| stream.quality == quality)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Stream> {
        self.0.iter()
    }
}

/// The quality the user asked for. Kept as a named struct because it is part of
/// the persisted `Ready` state shape; fallbacks were removed, so it is exact.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Selection {
    pub asked: Quality,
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
    fn gets_exact_quality_only() {
        let set = StreamSet::new(vec![stream(360), stream(480), stream(720)]).unwrap();
        assert!(set.get(Quality::P480).is_some());
        assert!(set.get(Quality::P720).is_some());
        assert!(set.get(Quality::new(1440).unwrap()).is_none());
        assert!(set.get(Quality::new(500).unwrap()).is_none());
    }
}
