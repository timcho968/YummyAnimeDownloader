use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::mpsc;

use yummy_core::{
    ErrorCode, Job, JobError, JobEvent, JobId, JobSpec, JobState, SafeRelPath,
    SegmentCursor, Stage, StreamSet, WaitReason, sanitize_component,
};

use super::Command;
use crate::ports::{
    Adapters, DownloadError, DownloadFailure, DownloadRequest, MuxError, MuxRequest, ProgressEvent,
    ProgressSink, ResolveError,
};

pub async fn run(
    job: Job,
    adapters: Arc<Adapters>,
    tx: mpsc::Sender<Command>,
    download_dir: PathBuf,
) {
    match job.state {
        JobState::Queued => {
            if !emit(&tx, job.id, JobEvent::Start, None, None).await {
                return;
            }
            resolve(job, adapters, tx, download_dir).await;
        }
        JobState::Resolving => resolve(job, adapters, tx, download_dir).await,
        JobState::Ready { .. } | JobState::Downloading => {
            let Some(streams) = job.streams.clone() else {
                fail(&tx, job.id, Stage::Download, "нет ссылок для загрузки").await;
                return;
            };
            download(job, streams, adapters, tx, download_dir).await;
        }
        JobState::Muxing => mux(job, adapters, tx, download_dir).await,
        _ => {}
    }
}

async fn resolve(
    job: Job,
    adapters: Arc<Adapters>,
    tx: mpsc::Sender<Command>,
    download_dir: PathBuf,
) {
    match adapters.resolver.resolve(&job.spec.iframe).await {
        Ok(streams) => {
            let selection = streams.choose(job.spec.quality);
            if !emit(
                &tx,
                job.id,
                JobEvent::Resolved(selection),
                Some(streams.clone()),
                job.resume.clone(),
            )
            .await
            {
                return;
            }
            download(job, streams, adapters, tx, download_dir).await;
        }
        Err(error) => {
            let (wait, job_error) = classify_resolve(error);
            match wait {
                Some(reason) => {
                    emit(
                        &tx,
                        job.id,
                        JobEvent::Wait {
                            stage: Stage::Resolve,
                            reason,
                        },
                        None,
                        job.resume.clone(),
                    )
                    .await;
                }
                None => {
                    emit(&tx, job.id, JobEvent::Fail(job_error), None, None).await;
                }
            }
        }
    }
}

async fn download(
    job: Job,
    streams: StreamSet,
    adapters: Arc<Adapters>,
    tx: mpsc::Sender<Command>,
    download_dir: PathBuf,
) {
    let selection = streams.choose(job.spec.quality);
    let Some(stream) = streams.get(selection.actual) else {
        fail(&tx, job.id, Stage::Download, "нет потока выбранного качества").await;
        return;
    };

    if !matches!(job.state, JobState::Downloading)
        && !emit(&tx, job.id, JobEvent::DownloadStarted, Some(streams.clone()), None).await
    {
        return;
    }

    let sink = Sink {
        tx: tx.clone(),
        id: job.id,
    };
    let request = DownloadRequest {
        stream,
        parts_dir: parts_dir(&download_dir, job.id),
        resume: job.resume.clone(),
    };

    match adapters.downloader.download(request, &sink).await {
        Ok(outcome) => {
            if !emit(
                &tx,
                job.id,
                JobEvent::DownloadFinished,
                Some(streams),
                Some(outcome.resume),
            )
            .await
            {
                return;
            }
            mux(job, adapters, tx, download_dir).await;
        }
        Err(DownloadFailure { error, resume }) => {
            let (wait, job_error) = classify_download(error);
            match wait {
                Some(reason) => {
                    emit(
                        &tx,
                        job.id,
                        JobEvent::Wait {
                            stage: Stage::Download,
                            reason,
                        },
                        None,
                        Some(resume),
                    )
                    .await;
                }
                None => {
                    emit(&tx, job.id, JobEvent::Fail(job_error), None, None).await;
                }
            }
        }
    }
}

async fn mux(
    job: Job,
    adapters: Arc<Adapters>,
    tx: mpsc::Sender<Command>,
    download_dir: PathBuf,
) {
    let output_rel = output_path(&job.spec);
    let request = MuxRequest {
        segments_dir: parts_dir(&download_dir, job.id),
        output: download_dir.join(output_rel.as_path()),
    };

    match adapters.muxer.mux(request).await {
        Ok(muxed) => {
            emit(
                &tx,
                job.id,
                JobEvent::MuxFinished {
                    output: output_rel.to_string(),
                    bytes: muxed.bytes,
                },
                None,
                None,
            )
            .await;
        }
        Err(error) => {
            let code = match error {
                MuxError::Unsupported(_) => ErrorCode::Unsupported,
                MuxError::Io(_) => ErrorCode::Io,
                MuxError::Corrupt(_) => ErrorCode::Parse,
            };
            emit(
                &tx,
                job.id,
                JobEvent::Fail(JobError::new(Stage::Mux, code, error.to_string())),
                None,
                None,
            )
            .await;
        }
    }
}

async fn emit(
    tx: &mpsc::Sender<Command>,
    id: JobId,
    event: JobEvent,
    streams: Option<StreamSet>,
    resume: Option<SegmentCursor>,
) -> bool {
    tx.send(Command::Event {
        id,
        event,
        streams,
        resume,
    })
    .await
    .is_ok()
}

async fn fail(tx: &mpsc::Sender<Command>, id: JobId, stage: Stage, message: &str) {
    let _ = tx
        .send(Command::Event {
            id,
            event: JobEvent::Fail(JobError::new(stage, ErrorCode::Internal, message)),
            streams: None,
            resume: None,
        })
        .await;
}

fn classify_resolve(error: ResolveError) -> (Option<WaitReason>, JobError) {
    let (code, wait) = match &error {
        ResolveError::Network(_) => (ErrorCode::Network, Some(WaitReason::Network)),
        ResolveError::Http(status) if *status == 429 => (ErrorCode::Http, Some(WaitReason::RateLimit)),
        ResolveError::Http(status) if *status >= 500 => (ErrorCode::Http, Some(WaitReason::Server)),
        ResolveError::Http(_) => (ErrorCode::Http, None),
        ResolveError::Parse(_) => (ErrorCode::Parse, None),
        ResolveError::NoStreams => (ErrorCode::Parse, None),
    };
    (wait, JobError::new(Stage::Resolve, code, error.to_string()))
}

fn classify_download(error: DownloadError) -> (Option<WaitReason>, JobError) {
    let (code, wait) = match &error {
        DownloadError::Network(_) => (ErrorCode::Network, Some(WaitReason::Network)),
        DownloadError::Http(status) if *status == 429 => (ErrorCode::Http, Some(WaitReason::RateLimit)),
        DownloadError::Http(status) if *status >= 500 => (ErrorCode::Http, Some(WaitReason::Server)),
        DownloadError::Http(_) => (ErrorCode::Http, None),
        DownloadError::LinksExpired => (ErrorCode::Http, Some(WaitReason::LinksExpired)),
        DownloadError::Incomplete(_) => (ErrorCode::Network, Some(WaitReason::Server)),
        DownloadError::Unsupported(_) => (ErrorCode::Unsupported, None),
        DownloadError::Io(_) => (ErrorCode::Io, None),
        DownloadError::Parse(_) => (ErrorCode::Parse, None),
    };
    (wait, JobError::new(Stage::Download, code, error.to_string()))
}

pub fn parts_dir(download_dir: &std::path::Path, id: JobId) -> PathBuf {
    download_dir.join(".parts").join(id.to_string())
}

pub fn output_path(spec: &JobSpec) -> SafeRelPath {
    let title = sanitize_component(&spec.anime_title, 120);
    let dubbing = sanitize_component(&spec.dubbing, 60);
    let file = format!("EP{:02}.mp4", spec.episode.get());
    SafeRelPath::parse(&format!("{title}/{dubbing}/{file}"))
        .unwrap_or_else(|_| SafeRelPath::parse(&format!("job-{}.mp4", spec.episode.get())).expect("static path"))
}

struct Sink {
    tx: mpsc::Sender<Command>,
    id: JobId,
}

impl ProgressSink for Sink {
    fn update(&self, progress: ProgressEvent) {
        let _ = self.tx.try_send(Command::Progress {
            id: self.id,
            done: progress.done,
            total: progress.total,
            speed_bps: progress.speed_bps,
            segments_done: progress.segments_done,
            segments_total: progress.segments_total,
        });
    }
}
