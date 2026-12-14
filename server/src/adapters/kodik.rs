use std::time::Duration;

use async_trait::async_trait;
use base64::Engine;
use regex::Regex;
use serde_json::Value;
use url::Url;
use yummy_core::{Quality, Stream, StreamKind, StreamSet};

use crate::ports::{ResolveError, ResolverPort};

const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";
const DEFAULT_REFERER: &str = "https://yummyani.me/";

pub struct KodikResolver {
    client: reqwest::Client,
}

impl KodikResolver {
    pub fn new() -> Self {
        let jar = std::sync::Arc::new(reqwest::cookie::Jar::default());
        let client = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .cookie_provider(jar)
            .timeout(Duration::from_secs(25))
            .build()
            .expect("reqwest client");
        Self { client }
    }
}

impl Default for KodikResolver {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl ResolverPort for KodikResolver {
    async fn resolve(&self, iframe: &Url) -> Result<StreamSet, ResolveError> {
        let player_url = normalize_player_url(iframe.as_str());

        let response = self
            .client
            .get(player_url.clone())
            .header("User-Agent", USER_AGENT)
            .header("Referer", DEFAULT_REFERER)
            .header(
                "Accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            )
            .header("Accept-Language", "ru-RU,ru;q=0.9,en-US;q=0.8,en;q=0.7")
            .send()
            .await
            .map_err(|error| ResolveError::Network(error.to_string()))?;

        let status = response.status();
        if !status.is_success() {
            return Err(ResolveError::Http(status.as_u16()));
        }
        let html = response
            .text()
            .await
            .map_err(|error| ResolveError::Network(error.to_string()))?;

        let config = parse_player_page(&html)?;
        let form = [
            ("d", config.domain.as_str()),
            ("d_sign", config.d_sign.as_str()),
            ("pd", config.pd.as_str()),
            ("pd_sign", config.pd_sign.as_str()),
            ("ref", config.referer.as_str()),
            ("ref_sign", config.ref_sign.as_str()),
            ("type", config.kind.as_str()),
            ("hash", config.hash.as_str()),
            ("id", config.id.as_str()),
            ("bad_user", "false"),
            ("cdn_is_working", "true"),
        ];

        let origin = format!("https://{}", config.pd);
        let response = self
            .client
            .post(format!("https://{}/ftor", config.pd))
            .header("User-Agent", USER_AGENT)
            .header("Referer", &player_url)
            .header("Origin", origin)
            .header("X-Requested-With", "XMLHttpRequest")
            .header("Accept", "application/json, text/javascript, */*; q=0.01")
            .form(&form)
            .send()
            .await
            .map_err(|error| ResolveError::Network(error.to_string()))?;

        let status = response.status();
        if !status.is_success() {
            return Err(ResolveError::Http(status.as_u16()));
        }
        let data: Value = response
            .json()
            .await
            .map_err(|error| ResolveError::Parse(error.to_string()))?;

        let links = decode_links(&data);
        if links.is_empty() {
            return Err(ResolveError::NoStreams);
        }

        let mut streams = Vec::new();
        for (quality, raw_url) in links {
            let url = match Url::parse(&raw_url) {
                Ok(url) => url,
                Err(_) => continue,
            };
            streams.push(Stream {
                quality,
                kind: StreamKind::Hls,
                url,
                headers: vec![
                    ("Referer".to_owned(), DEFAULT_REFERER.to_owned()),
                    ("User-Agent".to_owned(), USER_AGENT.to_owned()),
                ],
            });
        }

        StreamSet::new(streams).map_err(|_| ResolveError::NoStreams)
    }
}

fn normalize_player_url(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("//") {
        format!("https://{rest}")
    } else {
        raw.to_owned()
    }
}

#[derive(Debug)]
struct PlayerConfig {
    domain: String,
    d_sign: String,
    pd: String,
    pd_sign: String,
    referer: String,
    ref_sign: String,
    kind: String,
    hash: String,
    id: String,
}

fn parse_player_page(html: &str) -> Result<PlayerConfig, ResolveError> {
    let config = PlayerConfig {
        domain: var(html, "domain").unwrap_or_default(),
        d_sign: var(html, "d_sign").unwrap_or_default(),
        pd: var(html, "pd").unwrap_or_default(),
        pd_sign: var(html, "pd_sign").unwrap_or_default(),
        referer: var(html, "ref").unwrap_or_default(),
        ref_sign: var(html, "ref_sign").unwrap_or_default(),
        kind: vinfo(html, "type").unwrap_or_default(),
        hash: vinfo(html, "hash").unwrap_or_default(),
        id: vinfo(html, "id").unwrap_or_default(),
    };

    let missing: Vec<&str> = [
        ("domain", &config.domain),
        ("d_sign", &config.d_sign),
        ("pd", &config.pd),
        ("pd_sign", &config.pd_sign),
        ("ref", &config.referer),
        ("ref_sign", &config.ref_sign),
        ("vInfo.type", &config.kind),
        ("vInfo.hash", &config.hash),
        ("vInfo.id", &config.id),
    ]
    .into_iter()
    .filter(|(_, value)| value.is_empty())
    .map(|(name, _)| name)
    .collect();

    if !missing.is_empty() {
        return Err(ResolveError::Parse(format!(
            "нет полей: {}",
            missing.join(", ")
        )));
    }
    Ok(config)
}

fn var(html: &str, name: &str) -> Option<String> {
    let pattern = format!(
        r#"var\s+{}\s*=\s*["']([^"']*)["']"#,
        regex::escape(name)
    );
    Regex::new(&pattern)
        .ok()?
        .captures(html)?
        .get(1)
        .map(|value| value.as_str().to_owned())
}

fn vinfo(html: &str, name: &str) -> Option<String> {
    let pattern = format!(
        r#"vInfo\.{}\s*=\s*["']([^"']*)["']"#,
        regex::escape(name)
    );
    Regex::new(&pattern)
        .ok()?
        .captures(html)?
        .get(1)
        .map(|value| value.as_str().to_owned())
}

fn decode_links(data: &Value) -> Vec<(Quality, String)> {
    let mut links = Vec::new();

    if let Some(map) = data.get("links").and_then(Value::as_object) {
        for (raw_quality, items) in map {
            let Ok(quality) = Quality::parse(raw_quality) else {
                continue;
            };
            let Some(items) = items.as_array() else {
                continue;
            };
            for item in items {
                let Some(src) = item.get("src").and_then(Value::as_str) else {
                    continue;
                };
                let url = normalize_media_url(&decode_src(src));
                if url.starts_with("http") {
                    links.push((quality, url));
                    break;
                }
            }
        }
    }

    if links.is_empty()
        && let (Some(link), Some(default)) = (
            data.get("link").and_then(Value::as_str),
            data.get("default").and_then(Value::as_u64),
        )
        && let Ok(quality) = Quality::new(default as u16)
    {
        links.push((quality, normalize_media_url(link)));
    }

    links
}

fn normalize_media_url(raw: &str) -> String {
    if let Some(rest) = raw.strip_prefix("//") {
        format!("https://{rest}")
    } else {
        raw.to_owned()
    }
}

/// Kodik obfuscates each link with a Caesar shift of the base64 text (+18 on
/// letters); undoing it and decoding base64 yields the m3u8 URL.
fn decode_src(src: &str) -> String {
    if src.is_empty() {
        return String::new();
    }
    if src.contains("//") {
        return src.to_owned();
    }
    let shifted: String = src
        .chars()
        .map(|ch| {
            if ch.is_ascii_lowercase() {
                (((ch as u8 - b'a' + 18) % 26) + b'a') as char
            } else if ch.is_ascii_uppercase() {
                (((ch as u8 - b'A' + 18) % 26) + b'A') as char
            } else {
                ch
            }
        })
        .collect();

    let mut padded = shifted;
    while padded.len() % 4 != 0 {
        padded.push('=');
    }
    base64::engine::general_purpose::STANDARD
        .decode(padded)
        .ok()
        .and_then(|bytes| String::from_utf8(bytes).ok())
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    const PAGE: &str = include_str!("../../tests/fixtures/kodik_page.html");
    const FTOR: &str = include_str!("../../tests/fixtures/kodik_ftor.json");

    #[test]
    fn parses_player_page_fixture() {
        let config = parse_player_page(PAGE).expect("page must parse");
        assert!(!config.pd.is_empty());
        assert_eq!(config.kind, "seria");
        assert!(!config.hash.is_empty());
        assert!(!config.id.is_empty());
    }

    #[test]
    fn decodes_all_qualities_from_fixture() {
        let data: Value = serde_json::from_str(FTOR).expect("json");
        let links = decode_links(&data);
        let qualities: Vec<u16> = links.iter().map(|(quality, _)| quality.height()).collect();
        assert_eq!(qualities, vec![360, 480, 720]);
        for (_, url) in links {
            assert!(url.starts_with("https://"));
            assert!(url.contains(".m3u8"));
        }
    }

    #[test]
    fn rejects_page_without_configuration() {
        assert!(parse_player_page("<html></html>").is_err());
    }
}
