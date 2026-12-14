use std::path::PathBuf;
use std::sync::Arc;

use async_trait::async_trait;
use url::Url;
use yummy_core::{Anime, Bytes, SegmentCursor, Slug, Stream, StreamSet};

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
    ) -> Result<DownloadOutcome, DownloadFailure>;
}

pub struct DownloadRequest<'a> {
    pub stream: &'a Stream,
    pub parts_dir: PathBuf,
    pub resume: Option<SegmentCursor>,
}

#[derive(Debug, Clone)]
pub struct DownloadOutcome {
    pub resume: SegmentCursor,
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
    pub total: Option<u64>,
    pub speed_bps: u64,
    pub segments_done: u32,
    pub segments_total: u32,
}

#[async_trait]
pub trait MediaPort: Send + Sync {
    async fn mux(&self, request: MuxRequest) -> Result<Muxed, MuxError>;
}

#[derive(Debug, Clone)]
pub struct MuxRequest {
    pub segments_dir: PathBuf,
    pub output: PathBuf,
}

#[derive(Debug, Clone, Copy)]
pub struct Muxed {
    pub bytes: Bytes,
}

#[async_trait]
pub trait ProbePort: Send + Sync {
    async fn online(&self) -> bool;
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
    #[error("ошибка диска: {0}")]
    Io(String),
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
    #[error("ошибка диска: {0}")]
    Io(String),
}
