use std::io::ErrorKind;
use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use url::Url;
use yummy_core::{
    Anime, Bytes, ErrorCode, JobId, SegmentCursor, Slug, Stream, StreamSet, WaitReason,
};

#[async_trait]
pub trait CatalogPort: Send + Sync {
    async fn anime(&self, slug: &Slug) -> Result<Anime, CatalogError>;
}

#[async_trait]
pub trait ResolverPort: Send + Sync {
    async fn resolve(&self, iframe: &Url) -> Result<StreamSet, ResolveError>;
}

#[async_trait]
pub trait DownloaderPort: Send + Sync {
    async fn download(
        &self,
        request: DownloadRequest<'_>,
        progress: &dyn ProgressSink,
    ) -> Result<SegmentCursor, DownloadFailure>;
}

pub struct DownloadRequest<'a> {
    pub stream: &'a Stream,
    pub parts_dir: PathBuf,
    pub resume: Option<SegmentCursor>,
}

#[derive(Debug)]
pub struct DownloadFailure {
    pub error: DownloadError,
    pub resume: SegmentCursor,
}

pub trait ProgressSink: Send + Sync {
    fn update(&self, progress: ProgressEvent);
}

#[derive(Debug, Clone, Copy)]
pub struct ProgressEvent {
    pub done: u64,
    pub speed_bps: u64,
    pub segments_done: u32,
    pub segments_total: u32,
}

#[async_trait]
pub trait MediaPort: Send + Sync {
    async fn mux(&self, request: MuxRequest) -> Result<Bytes, MuxError>;
}

#[derive(Debug, Clone)]
pub struct MuxRequest {
    pub job_id: JobId,
    pub segments_dir: PathBuf,
    pub output: PathBuf,
    pub total_segments: Option<u32>,
}

#[async_trait]
pub trait ProbePort: Send + Sync {
    async fn online(&self, url: &str, headers: &[(String, String)]) -> bool;
}

pub struct Adapters {
    pub resolver: Arc<dyn ResolverPort>,
    pub downloader: Arc<dyn DownloaderPort>,
    pub muxer: Arc<dyn MediaPort>,
    pub probe: Arc<dyn ProbePort>,
}

#[derive(Debug, thiserror::Error)]
pub enum CatalogError {
    #[error("сеть: {0}")]
    Network(String),
    #[error("HTTP {0}")]
    Http(u16),
    #[error("формат ответа: {0}")]
    Parse(String),
}

#[derive(Debug, thiserror::Error)]
pub enum ResolveError {
    #[error("сеть: {0}")]
    Network(String),
    #[error("HTTP {0}")]
    Http(u16),
    #[error("формат плеера: {0}")]
    Parse(String),
    #[error("плеер не вернул ссылки")]
    NoStreams,
}

#[derive(Debug, thiserror::Error)]
pub enum DownloadError {
    #[error("сеть: {0}")]
    Network(String),
    #[error("HTTP {0}")]
    Http(u16),
    #[error("ссылки устарели")]
    LinksExpired,
    #[error("неподдерживаемый плейлист: {0}")]
    Unsupported(String),
    #[error("ошибка диска: {message}")]
    Io { kind: ErrorKind, message: String },
    #[error("битый плейлист: {0}")]
    Parse(String),
    #[error("загрузка неполная: {0}")]
    Incomplete(String),
}

#[derive(Debug, thiserror::Error)]
pub enum MuxError {
    #[error("неподдерживаемый кодек: {0}")]
    Unsupported(String),
    #[error("битые данные: {0}")]
    Corrupt(String),
    #[error("ошибка диска: {message}")]
    Io { kind: ErrorKind, message: String },
}

/// What went wrong, independent of the stage that failed.
///
/// Adapters only classify; one policy table below decides whether it is
/// transient and which wait reason applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Failure {
    Network,
    Incomplete,
    Server,
    RateLimit,
    LinksExpired,
    Disk(ErrorKind),
    Unsupported,
    Corrupt,
    Permanent(ErrorCode),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Policy {
    pub code: ErrorCode,
    pub wait: Option<WaitReason>,
    /// For terminal failures: offer a manual retry (e.g. a disconnected drive).
    pub retryable: bool,
}

pub fn policy(failure: Failure) -> Policy {
    match failure {
        Failure::Network => Policy {
            code: ErrorCode::Network,
            wait: Some(WaitReason::Network),
            retryable: false,
        },
        Failure::Incomplete => Policy {
            code: ErrorCode::Network,
            wait: Some(WaitReason::Server),
            retryable: false,
        },
        Failure::Server => Policy {
            code: ErrorCode::Http,
            wait: Some(WaitReason::Server),
            retryable: false,
        },
        Failure::RateLimit => Policy {
            code: ErrorCode::Http,
            wait: Some(WaitReason::RateLimit),
            retryable: false,
        },
        Failure::LinksExpired => Policy {
            code: ErrorCode::Http,
            wait: Some(WaitReason::LinksExpired),
            retryable: false,
        },
        // A missing directory or denied permission will not fix itself, but the
        // user may plug the drive back in and press Retry.
        Failure::Disk(kind)
            if matches!(kind, ErrorKind::NotFound | ErrorKind::PermissionDenied) =>
        {
            Policy {
                code: ErrorCode::Io,
                wait: None,
                retryable: true,
            }
        }
        Failure::Disk(_) => Policy {
            code: ErrorCode::Io,
            wait: Some(WaitReason::Server),
            retryable: false,
        },
        Failure::Unsupported => Policy {
            code: ErrorCode::Unsupported,
            wait: None,
            retryable: false,
        },
        Failure::Corrupt => Policy {
            code: ErrorCode::Parse,
            wait: None,
            retryable: false,
        },
        Failure::Permanent(code) => Policy {
            code,
            wait: None,
            retryable: false,
        },
    }
}

fn http_failure(status: u16, code: ErrorCode) -> Failure {
    match status {
        408 | 425 => Failure::Server,
        429 => Failure::RateLimit,
        500..=599 => Failure::Server,
        _ => Failure::Permanent(code),
    }
}

impl ResolveError {
    pub fn failure(&self) -> Failure {
        match self {
            Self::Network(_) => Failure::Network,
            Self::Http(status) => http_failure(*status, ErrorCode::Http),
            Self::Parse(_) | Self::NoStreams => Failure::Corrupt,
        }
    }
}

impl DownloadError {
    pub fn failure(&self) -> Failure {
        match self {
            Self::Network(_) => Failure::Network,
            Self::Http(status) => http_failure(*status, ErrorCode::Http),
            Self::LinksExpired => Failure::LinksExpired,
            Self::Unsupported(_) => Failure::Unsupported,
            Self::Io { kind, .. } => Failure::Disk(*kind),
            Self::Parse(_) => Failure::Corrupt,
            Self::Incomplete(_) => Failure::Incomplete,
        }
    }
}

impl MuxError {
    pub fn failure(&self) -> Failure {
        match self {
            Self::Unsupported(_) => Failure::Unsupported,
            Self::Corrupt(_) => Failure::Corrupt,
            Self::Io { kind, .. } => Failure::Disk(*kind),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transient_failures_wait_and_permanent_do_not() {
        assert_eq!(
            policy(DownloadError::Network("x".into()).failure()).wait,
            Some(WaitReason::Network)
        );
        assert_eq!(
            policy(DownloadError::Http(503).failure()).wait,
            Some(WaitReason::Server)
        );
        assert_eq!(
            policy(DownloadError::Http(429).failure()).wait,
            Some(WaitReason::RateLimit)
        );
        assert_eq!(
            policy(DownloadError::LinksExpired.failure()).wait,
            Some(WaitReason::LinksExpired)
        );
        assert_eq!(
            policy(
                DownloadError::Io {
                    kind: ErrorKind::PermissionDenied,
                    message: "no".into(),
                }
                .failure()
            )
            .wait,
            None
        );
        assert_eq!(
            policy(
                DownloadError::Io {
                    kind: ErrorKind::Other,
                    message: "locked".into(),
                }
                .failure()
            )
            .wait,
            Some(WaitReason::Server)
        );
        assert_eq!(
            policy(DownloadError::Unsupported("x".into()).failure()).wait,
            None
        );
    }

    #[test]
    fn request_timeouts_are_retried() {
        for status in [408, 425] {
            assert_eq!(
                policy(DownloadError::Http(status).failure()).wait,
                Some(WaitReason::Server)
            );
        }
    }
}
