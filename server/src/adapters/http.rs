use std::collections::HashMap;
use std::path::Path;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use futures::StreamExt;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use reqwest::Client;
use url::Url;
use yummy_core::{SegmentCursor, Stream};

use crate::ports::{
    DownloadError, DownloadFailure, DownloadRequest, DownloaderPort,
    ProgressEvent, ProgressSink,
};

pub struct HttpDownloader {
    client: Client,
    concurrency: usize,
}

impl HttpDownloader {
    pub fn new(concurrency: u8) -> Self {
        let client = Client::builder()
            .timeout(Duration::from_secs(60))
            .connect_timeout(Duration::from_secs(15))
            .build()
            .expect("reqwest client");
        Self {
            client,
            concurrency: usize::from(concurrency.max(1)),
        }
    }
}

#[async_trait]
impl DownloaderPort for HttpDownloader {
    async fn download(
        &self,
        request: DownloadRequest<'_>,
        progress: &dyn ProgressSink,
    ) -> Result<SegmentCursor, DownloadFailure> {
        let headers = header_map(request.stream);

        let playlist = match self
            .client
            .get(request.stream.url.clone())
            .headers(headers.clone())
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                return Err(DownloadFailure {
                    error: DownloadError::Network(error.to_string()),
                    resume: request.resume.unwrap_or_else(|| SegmentCursor::new(0)),
                });
            }
        };

        let status = playlist.status();
        if matches!(status.as_u16(), 403 | 404 | 410) {
            return Err(DownloadFailure {
                error: DownloadError::LinksExpired,
                resume: request.resume.unwrap_or_else(|| SegmentCursor::new(0)),
            });
        }
        if !status.is_success() {
            return Err(DownloadFailure {
                error: DownloadError::Http(status.as_u16()),
                resume: request.resume.unwrap_or_else(|| SegmentCursor::new(0)),
            });
        }

        let base = playlist.url().clone();
        let text = match playlist.text().await {
            Ok(text) => text,
            Err(error) => {
                return Err(DownloadFailure {
                    error: DownloadError::Network(error.to_string()),
                    resume: request.resume.unwrap_or_else(|| SegmentCursor::new(0)),
                });
            }
        };

        let segments = match parse_media_playlist(&base, &text) {
            Ok(segments) => segments,
            Err(error) => {
                return Err(DownloadFailure {
                    error,
                    resume: request.resume.unwrap_or_else(|| SegmentCursor::new(0)),
                });
            }
        };

        let total = segments.len() as u32;
        let saved = read_cursor(&request.parts_dir).await;
        // The on-disk cursor is newer than the manager's copy: it is written
        // after every finished segment, so a restart can resume from it.
        let mut cursor = match (saved, request.resume) {
            (Some(saved), _) if saved.total() == total => saved,
            (_, Some(resume)) if resume.total() == total => resume,
            _ => SegmentCursor::new(total),
        };

        if let Err(error) = tokio::fs::create_dir_all(&request.parts_dir).await {
            return Err(DownloadFailure {
                error: io_error(error),
                resume: cursor,
            });
        }

        // The cursor lives only in memory; a segment file can disappear or be
        // truncated by an antivirus/disk issue. Never trust it blindly.
        let sizes = segment_sizes(&request.parts_dir).await;
        for index in 0..cursor.total() {
            if cursor.is_done(index) && !sizes.get(&index).is_some_and(|size| *size > 0) {
                cursor.unmark(index);
            }
        }
        let mut downloaded: u64 = (0..cursor.total())
            .filter(|index| cursor.is_done(*index))
            .filter_map(|index| sizes.get(&index).copied())
            .sum();
        let missing = cursor.missing();
        progress.update(ProgressEvent {
            done: downloaded,
            speed_bps: 0,
            segments_done: cursor.done_count(),
            segments_total: cursor.total(),
        });

        if missing.is_empty() {
            return Ok(cursor);
        }

        let mut stream = futures::stream::iter(missing.into_iter().map(|index| {
            let client = self.client.clone();
            let headers = headers.clone();
            let url = segments[index as usize].clone();
            let path = request.parts_dir.join(format!("seg-{index:05}.ts"));
            async move {
                let result = download_segment(&client, &url, &headers, &path).await;
                (index, result)
            }
        }))
        .buffer_unordered(self.concurrency);

        let mut last_bytes = downloaded;
        let mut last_report = Instant::now();

        while let Some((index, result)) = stream.next().await {
            match result {
                Ok(size) => {
                    cursor.mark(index);
                    write_cursor(&request.parts_dir, &cursor).await;
                    downloaded += size;
                    let now = Instant::now();
                    if now.duration_since(last_report) >= Duration::from_millis(400) {
                        let elapsed = now.duration_since(last_report).as_secs_f64();
                        let speed = if elapsed > 0.0 {
                            ((downloaded - last_bytes) as f64 / elapsed) as u64
                        } else {
                            0
                        };
                        last_bytes = downloaded;
                        last_report = now;
                        progress.update(ProgressEvent {
                            done: downloaded,
                            speed_bps: speed,
                            segments_done: cursor.done_count(),
                            segments_total: cursor.total(),
                        });
                    }
                }
                Err(error) => {
                    return Err(DownloadFailure {
                        error,
                        resume: cursor,
                    });
                }
            }
        }

        progress.update(ProgressEvent {
            done: downloaded,
            speed_bps: 0,
            segments_done: cursor.done_count(),
            segments_total: cursor.total(),
        });

        Ok(cursor)
    }
}

async fn download_segment(
    client: &Client,
    url: &Url,
    headers: &HeaderMap,
    path: &Path,
) -> Result<u64, DownloadError> {
    let response = client
        .get(url.clone())
        .headers(headers.clone())
        .send()
        .await
        .map_err(|error| DownloadError::Network(error.to_string()))?;

    let status = response.status();
    if matches!(status.as_u16(), 403 | 404 | 410) {
        return Err(DownloadError::LinksExpired);
    }
    if !status.is_success() {
        return Err(DownloadError::Http(status.as_u16()));
    }

    let expected = response.content_length();
    let encoded = response
        .headers()
        .contains_key(reqwest::header::CONTENT_ENCODING);
    let data = response
        .bytes()
        .await
        .map_err(|error| DownloadError::Network(error.to_string()))?;
    if data.is_empty() {
        return Err(DownloadError::Incomplete("пустой сегмент".to_owned()));
    }
    if !encoded
        && let Some(expected) = expected
        && data.len() as u64 != expected
    {
        return Err(DownloadError::Incomplete(format!(
            "получено {} из {} байт",
            data.len(),
            expected
        )));
    }

    let temp = path.with_file_name(format!(
        "{}.part",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("segment.ts")
    ));
    if let Err(error) = tokio::fs::write(&temp, &data).await {
        return Err(io_error(error));
    }
    if let Err(error) = tokio::fs::rename(&temp, path).await {
        return Err(io_error(error));
    }
    Ok(data.len() as u64)
}

fn io_error(error: std::io::Error) -> DownloadError {
    DownloadError::Io {
        kind: error.kind(),
        message: error.to_string(),
    }
}

const CURSOR_FILE: &str = "cursor.json";

async fn read_cursor(dir: &Path) -> Option<SegmentCursor> {
    let text = tokio::fs::read_to_string(dir.join(CURSOR_FILE))
        .await
        .ok()?;
    serde_json::from_str(text.trim_start_matches('\u{feff}')).ok()
}

async fn write_cursor(dir: &Path, cursor: &SegmentCursor) {
    let Ok(json) = serde_json::to_vec(cursor) else {
        return;
    };
    let temp = dir.join("cursor.json.tmp");
    if tokio::fs::write(&temp, json).await.is_err() {
        return;
    }
    let _ = tokio::fs::rename(&temp, dir.join(CURSOR_FILE)).await;
}

/// Sizes of already written segments, keyed by index.
async fn segment_sizes(dir: &Path) -> HashMap<u32, u64> {
    let mut sizes = HashMap::new();
    let Ok(mut entries) = tokio::fs::read_dir(dir).await else {
        return sizes;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        let Some(index) = name
            .to_str()
            .and_then(|name| name.strip_prefix("seg-"))
            .and_then(|name| name.strip_suffix(".ts"))
            .and_then(|name| name.parse::<u32>().ok())
        else {
            continue;
        };
        if let Ok(metadata) = entry.metadata().await {
            sizes.insert(index, metadata.len());
        }
    }
    sizes
}

fn header_map(stream: &Stream) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (name, value) in &stream.headers {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            map.insert(name, value);
        }
    }
    map
}

fn parse_media_playlist(base: &Url, text: &str) -> Result<Vec<Url>, DownloadError> {
    if text.contains("#EXT-X-STREAM-INF") {
        return Err(DownloadError::Unsupported(
            "master playlist вместо media playlist".to_owned(),
        ));
    }

    let mut segments = Vec::new();
    for line in text.lines().map(str::trim) {
        if line.is_empty() {
            continue;
        }
        if line.starts_with("#EXT-X-KEY")
            || line.starts_with("#EXT-X-MAP")
            || line.starts_with("#EXT-X-BYTERANGE")
        {
            return Err(DownloadError::Unsupported(line.to_owned()));
        }
        if line.starts_with('#') {
            continue;
        }
        let url = base
            .join(line)
            .map_err(|error| DownloadError::Parse(error.to_string()))?;
        segments.push(url);
    }

    if segments.is_empty() {
        return Err(DownloadError::Parse("в плейлисте нет сегментов".to_owned()));
    }
    Ok(segments)
}

#[cfg(test)]
mod tests {
    use super::*;
    use yummy_core::Quality;

    fn base() -> Url {
        Url::parse("https://cdn.test/path/playlist.m3u8").unwrap()
    }

    #[test]
    fn parses_media_playlist() {
        let segments = parse_media_playlist(
            &base(),
            "#EXTM3U\n#EXTINF:6,\n./a.ts\n#EXTINF:6,\n../b.ts\n#EXT-X-ENDLIST\n",
        )
        .unwrap();
        assert_eq!(segments.len(), 2);
        assert_eq!(segments[0].as_str(), "https://cdn.test/path/a.ts");
        assert_eq!(segments[1].as_str(), "https://cdn.test/b.ts");
    }

    #[test]
    fn rejects_unsupported_playlists() {
        for playlist in [
            "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1\nv.m3u8\n",
            "#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"k\"\nseg.ts\n",
            "#EXTM3U\n#EXT-X-MAP:URI=\"init.mp4\"\nseg.m4s\n",
            "#EXTM3U\n#EXT-X-BYTERANGE:100@0\nseg.ts\n",
            "#EXTM3U\n",
        ] {
            assert!(parse_media_playlist(&base(), playlist).is_err());
        }
    }

    #[test]
    fn headers_are_forwarded() {
        let stream = Stream {
            quality: Quality::P720,
            url: base(),
            headers: vec![("Referer".into(), "https://yummyani.me/".into())],
        };
        let map = header_map(&stream);
        assert_eq!(map.get("referer").unwrap(), "https://yummyani.me/");
    }
}

#[cfg(test)]
mod resume_tests {
    use super::*;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    use yummy_core::Quality;

    struct NoProgress;

    impl ProgressSink for NoProgress {
        fn update(&self, _: ProgressEvent) {}
    }

    fn stream(server: &MockServer) -> Stream {
        Stream {
            quality: Quality::P720,
            url: Url::parse(&format!("{}/playlist.m3u8", server.uri())).unwrap(),
            headers: Vec::new(),
        }
    }

    async fn mount(server: &MockServer, fail: Option<usize>) {
        let mut playlist = String::from("#EXTM3U\n");
        for index in 0..4 {
            playlist.push_str(&format!("#EXTINF:1,\n{}/seg/{index}.ts\n", server.uri()));
            let route = format!("/seg/{index}.ts");
            let response = if fail == Some(index) {
                ResponseTemplate::new(500)
            } else {
                ResponseTemplate::new(200).set_body_bytes(vec![7u8; 32])
            };
            Mock::given(method("GET"))
                .and(path(route))
                .respond_with(response)
                .mount(server)
                .await;
        }
        playlist.push_str("#EXT-X-ENDLIST\n");
        Mock::given(method("GET"))
            .and(path("/playlist.m3u8"))
            .respond_with(ResponseTemplate::new(200).set_body_string(playlist))
            .mount(server)
            .await;
    }

    #[tokio::test]
    async fn resumes_after_server_error() {
        let dir = tempfile::tempdir().unwrap();
        let first = MockServer::start().await;
        mount(&first, Some(2)).await;

        let downloader = HttpDownloader::new(1);
        let failure = downloader
            .download(
                DownloadRequest {
                    stream: &stream(&first),
                    parts_dir: dir.path().to_path_buf(),
                    resume: None,
                },
                &NoProgress,
            )
            .await
            .expect_err("segment 2 returns 500");

        assert!(failure.resume.is_done(0));
        assert!(failure.resume.is_done(1));
        assert!(!failure.resume.is_done(2));

        let second = MockServer::start().await;
        mount(&second, None).await;
        let outcome = downloader
            .download(
                DownloadRequest {
                    stream: &stream(&second),
                    parts_dir: dir.path().to_path_buf(),
                    resume: Some(failure.resume),
                },
                &NoProgress,
            )
            .await
            .expect("resume completes");

        assert!(outcome.is_complete());
        for index in 0..4 {
            assert!(dir.path().join(format!("seg-{index:05}.ts")).exists());
        }
    }

    #[tokio::test]
    async fn resumes_missing_segments_instead_of_trusting_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;
        mount(&server, None).await;

        let mut cursor = SegmentCursor::new(4);
        for index in 0..4 {
            cursor.mark(index);
        }
        std::fs::write(dir.path().join("seg-00000.ts"), vec![7u8; 32]).unwrap();
        // seg-1 is missing and seg-2 is empty: both must be downloaded again.
        std::fs::write(dir.path().join("seg-00002.ts"), Vec::<u8>::new()).unwrap();
        std::fs::write(dir.path().join("seg-00003.ts"), vec![7u8; 32]).unwrap();

        let downloader = HttpDownloader::new(1);
        let outcome = downloader
            .download(
                DownloadRequest {
                    stream: &stream(&server),
                    parts_dir: dir.path().to_path_buf(),
                    resume: Some(cursor),
                },
                &NoProgress,
            )
            .await
            .expect("resume completes");

        assert!(outcome.is_complete());
        for index in 0..4 {
            let path = dir.path().join(format!("seg-{index:05}.ts"));
            let size = std::fs::metadata(path).expect("segment must exist").len();
            assert_eq!(size, 32, "segment {index} must be re-downloaded");
        }
    }

    #[tokio::test]
    async fn resumes_from_the_cursor_file_without_a_manager_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let server = MockServer::start().await;

        let mut playlist = String::from("#EXTM3U\n");
        for index in 0..4 {
            playlist.push_str(&format!("#EXTINF:1,\n{}/seg/{index}.ts\n", server.uri()));
        }
        playlist.push_str("#EXT-X-ENDLIST\n");
        Mock::given(method("GET"))
            .and(path("/playlist.m3u8"))
            .respond_with(ResponseTemplate::new(200).set_body_string(playlist))
            .mount(&server)
            .await;
        // Segments 0 and 1 are already on disk: requesting them would 404.
        for index in [2, 3] {
            Mock::given(method("GET"))
                .and(path(format!("/seg/{index}.ts")))
                .respond_with(ResponseTemplate::new(200).set_body_bytes(vec![7u8; 32]))
                .mount(&server)
                .await;
        }
        std::fs::write(dir.path().join("seg-00000.ts"), vec![7u8; 32]).unwrap();
        std::fs::write(dir.path().join("seg-00001.ts"), vec![7u8; 32]).unwrap();
        let mut cursor = SegmentCursor::new(4);
        cursor.mark(0);
        cursor.mark(1);
        write_cursor(dir.path(), &cursor).await;

        let downloader = HttpDownloader::new(1);
        let outcome = downloader
            .download(
                DownloadRequest {
                    stream: &stream(&server),
                    parts_dir: dir.path().to_path_buf(),
                    resume: None,
                },
                &NoProgress,
            )
            .await
            .expect("cursor file must be used");

        assert!(outcome.is_complete());
        for index in 0..4 {
            assert!(dir.path().join(format!("seg-{index:05}.ts")).exists());
        }
    }

    #[tokio::test]
    async fn gone_playlist_means_expired_links() {
        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/playlist.m3u8"))
            .respond_with(ResponseTemplate::new(410))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let downloader = HttpDownloader::new(1);
        let failure = downloader
            .download(
                DownloadRequest {
                    stream: &stream(&server),
                    parts_dir: dir.path().to_path_buf(),
                    resume: None,
                },
                &NoProgress,
            )
            .await
            .expect_err("410 must be treated as expired links");

        assert!(matches!(failure.error, DownloadError::LinksExpired));
    }

    #[tokio::test]
    async fn gone_segment_means_expired_links() {
        let server = MockServer::start().await;
        let playlist = format!(
            "#EXTM3U\n#EXTINF:1,\n{}/seg/0.ts\n#EXT-X-ENDLIST\n",
            server.uri()
        );
        Mock::given(method("GET"))
            .and(path("/playlist.m3u8"))
            .respond_with(ResponseTemplate::new(200).set_body_string(playlist))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/seg/0.ts"))
            .respond_with(ResponseTemplate::new(410))
            .mount(&server)
            .await;

        let dir = tempfile::tempdir().unwrap();
        let downloader = HttpDownloader::new(1);
        let failure = downloader
            .download(
                DownloadRequest {
                    stream: &stream(&server),
                    parts_dir: dir.path().to_path_buf(),
                    resume: None,
                },
                &NoProgress,
            )
            .await
            .expect_err("410 must be treated as expired links");

        assert!(matches!(failure.error, DownloadError::LinksExpired));
    }

    #[tokio::test]
    async fn rejects_truncated_segment() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0u8; 1024];
            let _ = socket.read(&mut request).await;
            let _ = socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\n")
                .await;
            let _ = socket.write_all(&[0u8; 32]).await;
            let _ = socket.shutdown().await;
        });

        let dir = tempfile::tempdir().unwrap();
        let url = Url::parse(&format!("http://{address}/seg.ts")).unwrap();
        let path = dir.path().join("seg.ts");
        let error = download_segment(
            &reqwest::Client::new(),
            &url,
            &reqwest::header::HeaderMap::new(),
            &path,
        )
        .await
        .expect_err("truncated body must be rejected");

        assert!(matches!(
            error,
            DownloadError::Incomplete(_) | DownloadError::Network(_)
        ));
        assert!(!path.exists());
    }
}
