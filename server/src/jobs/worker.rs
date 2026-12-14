use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::mpsc;

use yummy_core::{
    ErrorCode, Job, JobError, JobEvent, JobId, JobSpec, JobState, SafeRelPath, SegmentCursor,
    Selection, Stage, StreamSet, WaitReason, sanitize_component,
};

use super::Command;
use crate::ports::{
    Adapters, DownloadFailure, DownloadRequest, Failure, MuxRequest, ProgressEvent, ProgressSink,
    policy,
};

pub async fn run(job: Job, adapters: Arc<Adapters>, tx: mpsc::Sender<Command>) {
    match job.state {
        JobState::Queued => {
            if !emit(&tx, job.id, JobEvent::Start, None, None).await {
                return;
            }
            resolve(job, adapters, tx).await;
        }
        JobState::Resolving => resolve(job, adapters, tx).await,
        JobState::Ready { .. } | JobState::Downloading => {
            let Some(streams) = job.streams.clone() else {
                fail(&tx, job.id, Stage::Download, "нет ссылок для загрузки").await;
                return;
            };
            download(job, streams, adapters, tx).await;
        }
        JobState::Muxing => mux(job, adapters, tx).await,
        _ => {}
    }
}

async fn resolve(job: Job, adapters: Arc<Adapters>, tx: mpsc::Sender<Command>) {
    match adapters.resolver.resolve(&job.spec.iframe).await {
        Ok(streams) => {
            let Some(stream) = streams.get(job.spec.quality) else {
                let available = streams
                    .iter()
                    .map(|stream| stream.quality.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                let _ = emit(
                    &tx,
                    job.id,
                    JobEvent::Fail {
                        error: JobError::new(
                            Stage::Resolve,
                            ErrorCode::Unsupported,
                            format!(
                                "качество {} недоступно (есть: {available})",
                                job.spec.quality
                            ),
                        ),
                        retryable: false,
                    },
                    None,
                    None,
                )
                .await;
                return;
            };
            let selection = Selection {
                asked: job.spec.quality,
                actual: stream.quality,
            };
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
            download(job, streams, adapters, tx).await;
        }
        Err(error) => {
            let (selected, job_error) = classify(error.failure(), Stage::Resolve, &error);
            match selected.wait {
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
                    emit(
                        &tx,
                        job.id,
                        JobEvent::Fail {
                            error: job_error,
                            retryable: selected.retryable,
                        },
                        None,
                        None,
                    )
                    .await;
                }
            }
        }
    }
}

async fn download(job: Job, streams: StreamSet, adapters: Arc<Adapters>, tx: mpsc::Sender<Command>) {
    let Some(stream) = streams.get(job.spec.quality) else {
        fail(
            &tx,
            job.id,
            Stage::Download,
            "нет потока запрошенного качества",
        )
        .await;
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
        parts_dir: parts_dir(&job.spec.download_dir, job.id),
        resume: job.resume.clone(),
    };

    match adapters.downloader.download(request, &sink).await {
        Ok(resume) => {
            if !emit(
                &tx,
                job.id,
                JobEvent::DownloadFinished,
                Some(streams),
                Some(resume.clone()),
            )
            .await
            {
                return;
            }
            let mut job = job;
            job.resume = Some(resume);
            mux(job, adapters, tx).await;
        }
        Err(DownloadFailure { error, resume }) => {
            let (selected, job_error) = classify(error.failure(), Stage::Download, &error);
            match selected.wait {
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
                    emit(
                        &tx,
                        job.id,
                        JobEvent::Fail {
                            error: job_error,
                            retryable: selected.retryable,
                        },
                        None,
                        None,
                    )
                    .await;
                }
            }
        }
    }
}

async fn mux(job: Job, adapters: Arc<Adapters>, tx: mpsc::Sender<Command>) {
    let output_rel = output_path(&job.spec, job.id);
    let segments_dir = parts_dir(&job.spec.download_dir, job.id);
    let request = MuxRequest {
        segments_dir: segments_dir.clone(),
        output: job.spec.download_dir.join(output_rel.as_path()),
        total_segments: job.resume.as_ref().map(|cursor| cursor.total()),
    };

    match adapters.muxer.mux(request).await {
        Ok(bytes) => {
            // The manager persists Completed and only then removes the
            // segments; a crash during cleanup must not turn into a re-download.
            emit(
                &tx,
                job.id,
                JobEvent::MuxFinished {
                    output: output_rel.to_string(),
                    bytes,
                },
                None,
                None,
            )
            .await;
        }
        Err(error) => {
            let failure = error.failure();
            // A locked output file (player or antivirus) is the common mux I/O
            // case: retry briefly even when the OS reports it as denied.
            let selected = if matches!(failure, Failure::Disk(_)) {
                crate::ports::Policy {
                    code: ErrorCode::Io,
                    wait: Some(WaitReason::Server),
                    retryable: false,
                }
            } else {
                policy(failure)
            };
            if let Some(reason) = selected.wait {
                // A locked output file or a short disk hiccup: retry the mux
                // with the same segments instead of killing the job.
                emit(
                    &tx,
                    job.id,
                    JobEvent::Wait {
                        stage: Stage::Mux,
                        reason,
                    },
                    None,
                    job.resume.clone(),
                )
                .await;
            } else {
                emit(
                    &tx,
                    job.id,
                    JobEvent::Fail {
                        error: JobError::new(Stage::Mux, selected.code, error.to_string()),
                        retryable: selected.retryable,
                    },
                    None,
                    None,
                )
                .await;
            }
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
            event: JobEvent::Fail {
                error: JobError::new(stage, ErrorCode::Internal, message),
                retryable: false,
            },
            streams: None,
            resume: None,
        })
        .await;
}

fn classify(
    failure: Failure,
    stage: Stage,
    error: impl std::fmt::Display,
) -> (crate::ports::Policy, JobError) {
    let selected = policy(failure);
    (
        selected,
        JobError::new(stage, selected.code, error.to_string()),
    )
}

pub fn parts_dir(download_dir: &std::path::Path, id: JobId) -> PathBuf {
    download_dir.join(".parts").join(id.to_string())
}

pub fn output_path(spec: &JobSpec, id: JobId) -> SafeRelPath {
    let title = sanitize_component(&spec.anime_title, 120);
    let dubbing = sanitize_component(&spec.dubbing, 60);
    let file = format!("EP{:02} {}.mp4", spec.episode.get(), spec.quality);
    SafeRelPath::parse(&format!("{title}/{dubbing}/{file}")).unwrap_or_else(|_| {
        // Include the job id: two different anime must never share this file.
        SafeRelPath::parse(&format!(
            "job-{id}-EP{:02}-{}.mp4",
            spec.episode.get(),
            spec.quality
        ))
        .expect("static path")
    })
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
            speed_bps: progress.speed_bps,
            segments_done: progress.segments_done,
            segments_total: progress.segments_total,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use url::Url;
    use yummy_core::{Bytes, JobSpec, JobState, Quality, Stream, StreamSet, WaitReason};

    use crate::ports::{
        DownloadError, DownloadFailure, DownloadRequest, DownloaderPort, MediaPort, MuxError,
        MuxRequest, ProbePort, ProgressSink, ResolveError, ResolverPort,
    };

    struct Only360;
    struct StubDownloader;
    struct StubMuxer;
    struct StubProbe;

    #[async_trait]
    impl ResolverPort for Only360 {
        async fn resolve(&self, _: &Url) -> Result<StreamSet, ResolveError> {
            Ok(StreamSet::new(vec![Stream {
                quality: Quality::P360,
                url: Url::parse("https://cdn.example/360.m3u8").unwrap(),
                headers: Vec::new(),
            }])
            .unwrap())
        }
    }

    #[async_trait]
    impl DownloaderPort for StubDownloader {
        async fn download(
            &self,
            _: DownloadRequest<'_>,
            _: &dyn ProgressSink,
        ) -> Result<SegmentCursor, DownloadFailure> {
            Err(DownloadFailure {
                error: DownloadError::Network("unused".to_owned()),
                resume: SegmentCursor::new(0),
            })
        }
    }

    #[async_trait]
    impl MediaPort for StubMuxer {
        async fn mux(&self, _: MuxRequest) -> Result<Bytes, MuxError> {
            Err(MuxError::Corrupt("unused".to_owned()))
        }
    }

    #[async_trait]
    impl ProbePort for StubProbe {
        async fn online(&self, _: &str, _: &[(String, String)]) -> bool {
            false
        }
    }

    fn job(quality: Quality) -> Job {
        let mut job = Job::new(
            JobId(1),
            JobSpec {
                anime_title: "Test".to_owned(),
                episode: yummy_core::EpisodeNumber::new(1).unwrap(),
                dubbing: "d".to_owned(),
                quality,
                iframe: Url::parse("https://kodik.example/episode/1").unwrap(),
                download_dir: PathBuf::from("."),
            },
        );
        job.state = JobState::Resolving;
        job
    }

    struct IoMuxer;

    #[async_trait]
    impl MediaPort for IoMuxer {
        async fn mux(&self, _: MuxRequest) -> Result<Bytes, MuxError> {
            Err(MuxError::Io {
                kind: std::io::ErrorKind::Other,
                message: "locked".to_owned(),
            })
        }
    }

    #[test]
    fn io_errors_are_retried() {
        for (error, expected) in [
            (
                DownloadError::Io {
                    kind: std::io::ErrorKind::Other,
                    message: "disk".to_owned(),
                },
                Some(WaitReason::Server),
            ),
            (
                DownloadError::Io {
                    kind: std::io::ErrorKind::PermissionDenied,
                    message: "no".to_owned(),
                },
                None,
            ),
            (
                DownloadError::Network("net".to_owned()),
                Some(WaitReason::Network),
            ),
            (DownloadError::Unsupported("x".to_owned()), None),
        ] {
            assert_eq!(crate::ports::policy(error.failure()).wait, expected);
        }
    }

    #[tokio::test]
    async fn mux_io_waits_instead_of_failing() {
        let adapters = Arc::new(Adapters {
            resolver: Arc::new(Only360),
            downloader: Arc::new(StubDownloader),
            muxer: Arc::new(IoMuxer),
            probe: Arc::new(StubProbe),
        });
        let (tx, mut rx) = mpsc::channel(4);

        mux(job(Quality::P720), adapters, tx).await;

        match rx.recv().await.expect("event") {
            Command::Event {
                event:
                    JobEvent::Wait {
                        stage: Stage::Mux,
                        reason: WaitReason::Server,
                    },
                ..
            } => {}
            _ => panic!("expected a mux wait"),
        }
    }

    #[tokio::test]
    async fn missing_quality_fails_instead_of_falling_back() {
        let adapters = Arc::new(Adapters {
            resolver: Arc::new(Only360),
            downloader: Arc::new(StubDownloader),
            muxer: Arc::new(StubMuxer),
            probe: Arc::new(StubProbe),
        });
        let (tx, mut rx) = mpsc::channel(4);

        resolve(job(Quality::P720), adapters, tx).await;

        let command = rx.recv().await.expect("event");
        match command {
            Command::Event {
                event: JobEvent::Fail { error, retryable },
                ..
            } => {
                assert_eq!(error.code, ErrorCode::Unsupported);
                assert!(!retryable);
                assert!(error.message.contains("720p"));
            }
            _ => panic!("expected a failure event"),
        }
    }
}
