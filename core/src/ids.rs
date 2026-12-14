use std::fmt;
use std::num::NonZeroU16;

use serde::{Deserialize, Serialize};

/// Stable identifier of a download job. In-memory only, so a counter is enough.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(pub u64);

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// Anime slug as used by api.yani.tv: lowercase ascii, digits and hyphens.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Slug(String);

impl Slug {
    pub fn parse(raw: &str) -> Result<Self, InvalidSlug> {
        let raw = raw.trim();
        let valid = !raw.is_empty()
            && raw.len() <= 120
            && raw
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-');
        if valid {
            Ok(Self(raw.to_owned()))
        } else {
            Err(InvalidSlug(raw.to_owned()))
        }
    }
}

impl TryFrom<String> for Slug {
    type Error = InvalidSlug;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::parse(&value)
    }
}

impl From<Slug> for String {
    fn from(value: Slug) -> Self {
        value.0
    }
}

impl fmt::Display for Slug {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid anime slug: {0:?}")]
pub struct InvalidSlug(String);

impl InvalidSlug {
    pub fn input(&self) -> &str {
        &self.0
    }
}

/// Video quality expressed as frame height. Invariant: 144..=4320.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u16", into = "u16")]
pub struct Quality(u16);

impl Quality {
    pub const P360: Self = Self(360);
    pub const P480: Self = Self(480);
    pub const P720: Self = Self(720);

    /// Kodik only serves these three. The type range stays wider so old
    /// `jobs.json` files with other heights still deserialize.
    pub const SUPPORTED: [Self; 3] = [Self::P720, Self::P480, Self::P360];

    pub fn is_supported(self) -> bool {
        Self::SUPPORTED.contains(&self)
    }

    pub fn new(height: u16) -> Result<Self, InvalidQuality> {
        if (144..=4320).contains(&height) {
            Ok(Self(height))
        } else {
            Err(InvalidQuality(height))
        }
    }

    pub fn parse(raw: &str) -> Result<Self, InvalidQuality> {
        let raw = raw.trim();
        let digits = raw.strip_suffix('p').unwrap_or(raw);
        let height = digits.parse::<u16>().map_err(|_| InvalidQuality(0))?;
        Self::new(height)
    }

    pub fn height(self) -> u16 {
        self.0
    }
}

impl TryFrom<u16> for Quality {
    type Error = InvalidQuality;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Quality> for u16 {
    fn from(value: Quality) -> Self {
        value.0
    }
}

impl fmt::Display for Quality {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}p", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid quality: {0}")]
pub struct InvalidQuality(pub u16);

/// Episode number. Zero is rejected, so "EP0" cannot appear by accident.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u16", into = "u16")]
pub struct EpisodeNumber(NonZeroU16);

impl EpisodeNumber {
    pub fn new(value: u16) -> Result<Self, InvalidEpisode> {
        NonZeroU16::new(value)
            .map(Self)
            .ok_or(InvalidEpisode(value))
    }

    pub fn parse(raw: &str) -> Result<Self, InvalidEpisode> {
        let value = raw
            .trim()
            .parse::<u16>()
            .map_err(|_| InvalidEpisode(0))?;
        Self::new(value)
    }

    pub fn get(self) -> u16 {
        self.0.get()
    }
}

impl TryFrom<u16> for EpisodeNumber {
    type Error = InvalidEpisode;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<EpisodeNumber> for u16 {
    fn from(value: EpisodeNumber) -> Self {
        value.0.get()
    }
}

impl fmt::Display for EpisodeNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("invalid episode number: {0}")]
pub struct InvalidEpisode(pub u16);

/// Byte count. Kept distinct from raw integers so "done" and "total" cannot be swapped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Bytes(pub u64);

impl Bytes {
    pub fn get(self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_kodik_qualities_are_supported() {
        for quality in Quality::SUPPORTED {
            assert!(quality.is_supported(), "{quality} must be supported");
        }
        assert!(!Quality::new(1080).unwrap().is_supported());
        assert!(!Quality::new(144).unwrap().is_supported());
    }
}




