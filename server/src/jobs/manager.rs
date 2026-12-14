use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, Semaphore};
use tokio::time::sleep;

use yummy_core::{
    Anime, EpisodeNumber, ErrorCode, Job, JobError, JobEvent, JobId, JobSpec, JobState, JobUpdate,
    ProgressInfo, Quality, Stage, WaitReason,
};

use super::worker;
use super::{Command, SnapshotData};
use crate::parts;
use crate::ports::Adapters;
use crate::store;

const MAX_RETRIES: u32 = 10;
/// Network waits are not backoff-limited, but they must not loop forever.
const MAX_NETWORK_ATTEMPTS: u32 = 30;

pub fn spawn(
    adapters: Arc<Adapters>,
    download_dir: Arc<RwLock<PathBuf>>,
    parallel: u8,
    events: broadcast::Sender<JobUpdate>,
    restored: Vec<Job>,
    store: Option<PathBuf>,
) -> mpsc::Sender<Command> {
    let (tx, rx) = mpsc::channel(1024);
    tokio::spawn(run(
        adapters,
        download_dir,
        parallel,
        events,
        tx.clone(),
        rx,
        restored,
        store,
    ));
    tx
}

async fn run(
    adapters: Arc<Adapters>,
    download_dir: Arc<RwLock<PathBuf>>,
    parallel: u8,
    events: broadcast::Sender<JobUpdate>,
    tx: mpsc::Sender<Command>,
    mut rx: mpsc::Receiver<Command>,
    restored: Vec<Job>,
    store: Option<PathBuf>,
) {
    let mut jobs = BTreeMap::new();
    let mut highest = 0;
    for job in restored {
        highest = highest.max(job.id.0);
        jobs.insert(job.id, job);
    }

    let mut manager = Manager {
        jobs,
        next_id: initial_job_id().max(highest.saturating_add(1)),
        semaphore: Arc::new(Semaphore::new(usize::from(parallel))),
        adapters,
        download_dir,
        events,
        tx,
        probing: BTreeMap::new(),
        next_probe: 0,
        progress: BTreeMap::new(),
        store,
        persist_warned: false,
    };
    manager.persist();

    let resumed: Vec<Job> = manager
        .jobs
        .values()
        .filter(|job| matches!(job.state, JobState::Queued | JobState::Muxing))
        .cloned()
        .collect();
    for job in resumed {
        manager.spawn_worker(job);
    }

    while let Some(command) = rx.recv().await {
        manager.handle(command).await;
    }
}

struct Manager {
    jobs: BTreeMap<JobId, Job>,
    next_id: u64,
    semaphore: Arc<Semaphore>,
    adapters: Arc<Adapters>,
    download_dir: Arc<RwLock<PathBuf>>,
    events: broadcast::Sender<JobUpdate>,
    tx: mpsc::Sender<Command>,
    /// Active probe per job, with a generation token so a stale probe cannot
    /// wake a job after a manual retry.
    probing: BTreeMap<JobId, u64>,
    next_probe: u64,
    progress: BTreeMap<JobId, ProgressInfo>,
    store: Option<PathBuf>,
    persist_warned: bool,
}

impl Manager {
    async fn handle(&mut self, command: Command) {
        match command {
            Command::CreateBatch {
                anime,
                dubbing,
                quality,
                episodes,
                reply,
            } => {
                self.create_batch(anime, dubbing, quality, episodes, reply);
            }
            Command::Snapshot { reply } => {
                let snapshot = SnapshotData {
                    jobs: self.jobs.values().cloned().collect(),
                    progress: self.progress.values().cloned().collect(),
                };
                let _ = reply.send(snapshot);
            }
            Command::Event {
                id,
                event,
                streams,
                resume,
            } => {
                self.apply_event(id, event, streams, resume);
            }
            Command::Progress {
                id,
                done,
                speed_bps,
                segments_done,
                segments_total,
            } => {
                let info = ProgressInfo {
                    id,
                    done,
                    speed_bps,
                    segments_done,
                    segments_total,
                };
                self.progress.insert(id, info);
                let _ = self.events.send(JobUpdate::Progress {
                    id,
                    done,
                    speed_bps,
                    segments_done,
                    segments_total,
                });
            }
            Command::Wake { id } => {
                self.wake(id);
            }
            Command::Retry { id, reply } => {
                let result = self.retry(id);
                let _ = reply.send(result);
            }
            Command::NetworkUp { id, token } => {
                if self.probing.get(&id) == Some(&token) {
                    self.probing.remove(&id);
                    self.wake(id);
                }
            }
        }
    }

    fn create_batch(
        &mut self,
        anime: Anime,
        dubbing: String,
        quality: Quality,
        mut episodes: Vec<EpisodeNumber>,
        reply: tokio::sync::oneshot::Sender<Result<Vec<JobId>, String>>,
    ) {
        if episodes.is_empty() {
            let _ = reply.send(Err("выберите хотя бы одну серию".to_owned()));
            return;
        }
        episodes.sort();
        episodes.dedup();

        let Ok(download_dir) = self.download_dir.read().map(|dir| dir.clone()) else {
            let _ = reply.send(Err("настройки недоступны".to_owned()));
            return;
        };

        let mut chosen = Vec::with_capacity(episodes.len());
        for number in episodes {
            match anime
                .episodes_for(&dubbing)
                .find(|episode| episode.number == number)
            {
                Some(episode) => chosen.push(episode.clone()),
                None => {
                    let _ = reply.send(Err(format!("серия {number} не найдена")));
                    return;
                }
            }
        }

        let mut ids = Vec::with_capacity(chosen.len());
        for episode in chosen {
            if let Some(existing) = self.jobs.values().find(|job| {
                !job.state.is_terminal()
                    && job.spec.iframe == episode.iframe
                    && job.spec.quality == quality
            }) {
                ids.push(existing.id);
                continue;
            }

            self.next_id += 1;
            let id = JobId(self.next_id);
            let spec = JobSpec {
                anime_title: anime.title.clone(),
                episode: episode.number,
                dubbing: dubbing.clone(),
                quality,
                iframe: episode.iframe,
                download_dir: download_dir.clone(),
            };
            let job = Job::new(id, spec);
            self.jobs.insert(id, job.clone());
            ids.push(id);
            self.broadcast(job.clone());
            self.spawn_worker(job);
        }

        self.persist();
        let _ = reply.send(Ok(ids));
    }

    fn apply_event(
        &mut self,
        id: JobId,
        event: JobEvent,
        streams: Option<yummy_core::StreamSet>,
        resume: Option<yummy_core::SegmentCursor>,
    ) {
        let Some(job) = self.jobs.get_mut(&id) else {
            return;
        };
        if job.state.is_terminal() {
            tracing::warn!("ignoring late event for terminal job {id}");
            return;
        }

        let previous = job.state.clone();
        let reset_resolve = matches!(&event, JobEvent::Resolved(_));
        let reset_download = matches!(&event, JobEvent::DownloadFinished);
        match previous.clone().advance(event) {
            Ok(next) => {
                let mut next = next;
                // A failed attempt that still downloaded new segments is making
                // progress, so it must not eat the retry budget.
                let progressed = resume.as_ref().is_some_and(|new| match &job.resume {
                    Some(old) => new.done_count() > old.done_count(),
                    None => new.done_count() > 0,
                });
                if progressed {
                    job.download_attempts = 0;
                    job.link_attempts = 0;
                    job.network_attempts = 0;
                }
                if reset_resolve {
                    job.resolve_attempts = 0;
                    job.network_attempts = 0;
                }
                if reset_download {
                    job.download_attempts = 0;
                    job.link_attempts = 0;
                    job.network_attempts = 0;
                }
                if let JobState::Waiting { stage, reason } = &next {
                    if *reason == WaitReason::Network {
                        job.network_attempts = job.network_attempts.saturating_add(1);
                        if job.network_attempts > MAX_NETWORK_ATTEMPTS {
                            next = JobState::Failed {
                                error: JobError::new(
                                    *stage,
                                    ErrorCode::Http,
                                    "сеть недоступна слишком долго",
                                ),
                                retryable: true,
                            };
                        }
                    } else {
                        let counter = match reason {
                            WaitReason::LinksExpired => &mut job.link_attempts,
                            _ => match stage {
                                Stage::Resolve => &mut job.resolve_attempts,
                                Stage::Download | Stage::Mux => &mut job.download_attempts,
                            },
                        };
                        *counter = counter.saturating_add(1);
                        if *counter > MAX_RETRIES {
                            next = JobState::Failed {
                                error: JobError::new(
                                    *stage,
                                    ErrorCode::Http,
                                    "лимит автоматических попыток исчерпан",
                                ),
                                retryable: true,
                            };
                        }
                    }
                }

                job.state = next;
                if streams.is_some() {
                    job.streams = streams;
                }
                if resume.is_some() {
                    job.resume = resume;
                }
                let completed_parts = matches!(&job.state, JobState::Completed { .. }).then(|| {
                    (
                        parts::parts_dir(&job.spec.download_dir, id),
                        job.spec.download_dir.clone(),
                    )
                });
                let wait_reason = match &job.state {
                    JobState::Waiting { reason, .. } => Some(*reason),
                    _ => None,
                };
                let snapshot = job.clone();
                self.broadcast(snapshot);
                if let Some(reason) = wait_reason {
                    self.schedule(id, reason);
                }
                self.persist();
                if let Some((parts_dir, download_dir)) = completed_parts {
                    // Completed is persisted already; a crash during cleanup is
                    // handled by the startup cleaner.
                    tokio::spawn(async move {
                        if let Err(error) = tokio::fs::remove_dir_all(&parts_dir).await {
                            // Windows can report "not empty" for a moment when an
                            // antivirus still holds a deleted segment handle.
                            tracing::warn!("could not remove {}: {error}", parts_dir.display());
                        }
                        parts::remove_empty_root(&download_dir);
                    });
                }
            }
            Err(error) => {
                let stage = stage_of(&previous);
                job.state = JobState::Failed {
                    error: JobError::new(
                        stage,
                        ErrorCode::Internal,
                        format!("недопустимый переход: {error}"),
                    ),
                    retryable: false,
                };
                let snapshot = job.clone();
                self.broadcast(snapshot);
                self.persist();
            }
        }
    }

    fn retry(&mut self, id: JobId) -> Result<(), String> {
        let Some(job) = self.jobs.get_mut(&id) else {
            return Err("задача не найдена".to_owned());
        };
        if !matches!(job.state, JobState::Failed { retryable: true, .. }) {
            return Err("эту задачу нельзя повторить".to_owned());
        }
        // Mux only needs the segments that are already on disk. Re-resolving
        // would make the retry depend on Kodik for no reason.
        let retry_mux = matches!(
            &job.state,
            JobState::Failed { error, .. } if error.stage == Stage::Mux
        ) && job.resume.is_some()
            && parts::parts_dir(&job.spec.download_dir, id).exists();
        job.state = if retry_mux {
            JobState::Muxing
        } else {
            JobState::Queued
        };
        job.resolve_attempts = 0;
        job.download_attempts = 0;
        job.link_attempts = 0;
        job.network_attempts = 0;
        self.probing.remove(&id);
        let snapshot = job.clone();
        self.broadcast(snapshot.clone());
        self.spawn_worker(snapshot);
        self.persist();
        Ok(())
    }

    fn wake(&mut self, id: JobId) {
        let Some(job) = self.jobs.get(&id) else {
            return;
        };
        if !matches!(job.state, JobState::Waiting { .. }) {
            return;
        }
        let mut job = job.clone();
        match job.state.clone().advance(JobEvent::Wake) {
            Ok(next) => {
                job.state = next;
                self.jobs.insert(id, job.clone());
                self.broadcast(job.clone());
                self.spawn_worker(job);
                self.persist();
            }
            Err(error) => {
                let stage = stage_of(&job.state);
                job.state = JobState::Failed {
                    error: JobError::new(
                        stage,
                        ErrorCode::Internal,
                        format!("недопустимый Wake: {error}"),
                    ),
                    retryable: false,
                };
                self.jobs.insert(id, job.clone());
                self.broadcast(job);
                self.persist();
            }
        }
    }

    fn schedule(&mut self, id: JobId, reason: WaitReason) {
        match reason {
            WaitReason::Network => self.start_probe(id),
            WaitReason::Server => self.wake_after(id, 5),
            WaitReason::RateLimit => self.wake_after(id, 30),
            WaitReason::LinksExpired => self.wake_after(id, 1),
        }
    }

    fn wake_after(&self, id: JobId, seconds: u64) {
        let tx = self.tx.clone();
        tokio::spawn(async move {
            sleep(Duration::from_secs(seconds)).await;
            let _ = tx.send(Command::Wake { id }).await;
        });
    }

    fn start_probe(&mut self, id: JobId) {
        if self.probing.contains_key(&id) {
            return;
        }
        let Some((url, headers)) = self.probe_target(id) else {
            return;
        };
        let token = self.next_probe;
        self.next_probe += 1;
        self.probing.insert(id, token);
        let probe = self.adapters.probe.clone();
        let tx = self.tx.clone();
        tokio::spawn(async move {
            sleep(Duration::from_secs(2)).await;
            loop {
                if probe.online(&url, &headers).await {
                    let _ = tx.send(Command::NetworkUp { id, token }).await;
                    break;
                }
                sleep(Duration::from_secs(5)).await;
            }
        });
    }

    /// Probe the URL of the stage that is actually waiting: the selected stream
    /// for downloads, the Kodik iframe for resolution.
    fn probe_target(&self, id: JobId) -> Option<(String, Vec<(String, String)>)> {
        let job = self.jobs.get(&id)?;
        if matches!(
            job.state,
            JobState::Waiting {
                stage: Stage::Download,
                ..
            }
        ) && let Some(streams) = &job.streams
            && let Some(stream) = streams.get(job.spec.quality)
        {
            return Some((stream.url.to_string(), stream.headers.clone()));
        }
        Some((job.spec.iframe.to_string(), Vec::new()))
    }

    fn broadcast(&self, job: Job) {
        let _ = self.events.send(JobUpdate::State { job });
    }

    fn persist(&mut self) {
        let Some(path) = self.store.clone() else {
            return;
        };
        match store::save_to(&path, self.jobs.values()) {
            Ok(()) => self.persist_warned = false,
            Err(error) => {
                if !self.persist_warned {
                    self.persist_warned = true;
                    tracing::warn!("could not save {}: {error}", path.display());
                }
            }
        }
    }

    fn spawn_worker(&self, job: Job) {
        let adapters = self.adapters.clone();
        let tx = self.tx.clone();
        let semaphore = self.semaphore.clone();
        tokio::spawn(async move {
            let Ok(_permit) = semaphore.acquire_owned().await else {
                return;
            };
            worker::run(job, adapters, tx).await;
        });
    }
}

/// Start ids from the wall clock so a fresh server session never reuses ids
/// from a browser page that stayed open across the restart.
fn initial_job_id() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos() as u64)
        .unwrap_or(1)
}

fn stage_of(state: &JobState) -> Stage {
    match state {
        JobState::Ready { .. } | JobState::Downloading => Stage::Download,
        JobState::Muxing => Stage::Mux,
        _ => Stage::Resolve,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use url::Url;
    use yummy_core::{
        Anime, Bytes, DubbingInfo, Episode, EpisodeNumber, JobState, Quality, SegmentCursor,
        Selection, Slug, Stream, StreamSet,
    };

    use crate::ports::{
        DownloadError, DownloadFailure, DownloadRequest, DownloaderPort, MediaPort, MuxError,
        MuxRequest, ProbePort, ProgressSink, ResolveError, ResolverPort,
    };

    struct FakeResolver;
    struct FakeDownloader;
    struct FakeMuxer;
    struct FakeProbe;

    #[async_trait]
    impl ResolverPort for FakeResolver {
        async fn resolve(&self, _: &Url) -> Result<yummy_core::StreamSet, ResolveError> {
            Err(ResolveError::Parse("fake".to_owned()))
        }
    }

    #[async_trait]
    impl DownloaderPort for FakeDownloader {
        async fn download(
            &self,
            _: DownloadRequest<'_>,
            _: &dyn ProgressSink,
        ) -> Result<SegmentCursor, DownloadFailure> {
            Err(DownloadFailure {
                error: DownloadError::Network("fake".to_owned()),
                resume: SegmentCursor::new(0),
            })
        }
    }

    #[async_trait]
    impl MediaPort for FakeMuxer {
        async fn mux(&self, _: MuxRequest) -> Result<Bytes, MuxError> {
            Err(MuxError::Corrupt("fake".to_owned()))
        }
    }

    #[async_trait]
    impl ProbePort for FakeProbe {
        async fn online(&self, _: &str, _: &[(String, String)]) -> bool {
            false
        }
    }

    fn manager() -> Manager {
        let (tx, _) = mpsc::channel(16);
        let (events, _) = broadcast::channel(16);
        Manager {
            jobs: BTreeMap::new(),
            next_id: 0,
            semaphore: Arc::new(Semaphore::new(1)),
            adapters: Arc::new(Adapters {
                resolver: Arc::new(FakeResolver),
                downloader: Arc::new(FakeDownloader),
                muxer: Arc::new(FakeMuxer),
                probe: Arc::new(FakeProbe),
            }),
            download_dir: Arc::new(RwLock::new(PathBuf::from("."))),
            events,
            tx,
            probing: BTreeMap::new(),
            next_probe: 0,
            progress: BTreeMap::new(),
            store: None,
            persist_warned: false,
        }
    }

    fn spec() -> JobSpec {
        JobSpec {
            anime_title: "Test".to_owned(),
            episode: EpisodeNumber::new(1).unwrap(),
            dubbing: "d".to_owned(),
            quality: Quality::P720,
            iframe: Url::parse("https://kodik.example/episode/1").unwrap(),
            download_dir: PathBuf::from("."),
        }
    }

    fn anime() -> Anime {
        Anime {
            slug: Slug::parse("test").unwrap(),
            title: "Test".to_owned(),
            poster: None,
            rating: None,
            description: None,
            episodes: vec![Episode {
                number: EpisodeNumber::new(1).unwrap(),
                dubbing: "d".to_owned(),
                iframe: spec().iframe,
            }],
            dubbings: vec![DubbingInfo {
                name: "d".to_owned(),
                available: 1,
                total: 1,
                views: 1,
            }],
        }
    }

    #[tokio::test]
    async fn manual_retry_requeues_retryable_failure() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Failed {
            error: JobError::new(Stage::Download, ErrorCode::Http, "limit"),
            retryable: true,
        };
        manager.jobs.insert(job.id, job);

        assert!(manager.retry(JobId(1)).is_ok());
        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert!(matches!(job.state, JobState::Queued));
        assert_eq!(job.resolve_attempts, 0);
        assert_eq!(job.download_attempts, 0);
        assert_eq!(job.link_attempts, 0);
        assert_eq!(job.network_attempts, 0);
    }

    #[tokio::test]
    async fn manual_retry_rejects_non_retryable_failure() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Failed {
            error: JobError::new(Stage::Resolve, ErrorCode::Parse, "bad"),
            retryable: false,
        };
        manager.jobs.insert(job.id, job);

        assert!(manager.retry(JobId(1)).is_err());
    }

    #[tokio::test]
    async fn manual_retry_of_mux_failure_goes_to_muxing() {
        let mut manager = manager();
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(parts::parts_dir(dir.path(), JobId(1))).unwrap();

        let mut job = Job::new(JobId(1), spec());
        job.spec.download_dir = dir.path().to_path_buf();
        job.state = JobState::Failed {
            error: JobError::new(Stage::Mux, ErrorCode::Io, "locked"),
            retryable: true,
        };
        job.resume = Some(SegmentCursor::new(3));
        manager.jobs.insert(job.id, job);

        assert!(manager.retry(JobId(1)).is_ok());
        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert!(matches!(job.state, JobState::Muxing));

        // Without segments on disk there is nothing to mux: full retry instead.
        let mut job = Job::new(JobId(2), spec());
        job.state = JobState::Failed {
            error: JobError::new(Stage::Mux, ErrorCode::Io, "locked"),
            retryable: true,
        };
        job.resume = Some(SegmentCursor::new(3));
        manager.jobs.insert(job.id, job);

        assert!(manager.retry(JobId(2)).is_ok());
        assert!(matches!(
            manager.jobs.get(&JobId(2)).unwrap().state,
            JobState::Queued
        ));
    }

    #[tokio::test]
    async fn completing_a_job_removes_its_parts() {
        let mut manager = manager();
        let dir = tempfile::tempdir().unwrap();
        let parts_dir = parts::parts_dir(dir.path(), JobId(1));
        std::fs::create_dir_all(&parts_dir).unwrap();

        let mut job = Job::new(JobId(1), spec());
        job.spec.download_dir = dir.path().to_path_buf();
        job.state = JobState::Muxing;
        manager.jobs.insert(job.id, job);

        manager.apply_event(
            JobId(1),
            JobEvent::MuxFinished {
                output: "x/EP01.mp4".to_owned(),
                bytes: Bytes(1),
            },
            None,
            None,
        );
        // Cleanup is spawned after Completed is persisted.
        sleep(Duration::from_millis(100)).await;

        assert!(!parts_dir.exists());
        assert!(!parts::parts_root(dir.path()).exists());
    }

    #[tokio::test]
    async fn snapshot_carries_progress() {
        let mut manager = manager();
        let job = Job::new(JobId(1), spec());
        manager.jobs.insert(job.id, job);

        manager
            .handle(Command::Progress {
                id: JobId(1),
                done: 42,
                speed_bps: 7,
                segments_done: 2,
                segments_total: 5,
            })
            .await;

        let (reply, receiver) = tokio::sync::oneshot::channel();
        manager.handle(Command::Snapshot { reply }).await;
        let snapshot = receiver.await.unwrap();

        assert_eq!(snapshot.jobs.len(), 1);
        assert_eq!(snapshot.progress.len(), 1);
        assert_eq!(snapshot.progress[0].done, 42);
        assert_eq!(snapshot.progress[0].segments_done, 2);
        assert_eq!(snapshot.progress[0].segments_total, 5);
    }

    #[tokio::test]
    async fn create_batch_deduplicates_active_episode() {
        let mut manager = manager();
        let (reply, _) = tokio::sync::oneshot::channel();
        manager.create_batch(
            anime(),
            "d".to_owned(),
            Quality::P720,
            vec![EpisodeNumber::new(1).unwrap()],
            reply,
        );
        assert_eq!(manager.jobs.len(), 1);

        let (reply, _) = tokio::sync::oneshot::channel();
        manager.create_batch(
            anime(),
            "d".to_owned(),
            Quality::P360,
            vec![EpisodeNumber::new(1).unwrap()],
            reply,
        );
        assert_eq!(manager.jobs.len(), 2, "different quality is a separate file");

        let (reply, _) = tokio::sync::oneshot::channel();
        manager.create_batch(
            anime(),
            "d".to_owned(),
            Quality::P360,
            vec![EpisodeNumber::new(1).unwrap()],
            reply,
        );
        assert_eq!(manager.jobs.len(), 2, "same quality is deduplicated");
    }

    #[tokio::test]
    async fn successful_stage_resets_retry_budget() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Resolving;
        job.resolve_attempts = 9;
        job.network_attempts = 9;
        manager.jobs.insert(job.id, job);

        manager.apply_event(
            JobId(1),
            JobEvent::Resolved(Selection {
                asked: Quality::P720,
            }),
            None,
            Some(SegmentCursor::new(3)),
        );

        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert!(matches!(job.state, JobState::Ready { .. }));
        assert_eq!(job.resolve_attempts, 0);
        assert_eq!(job.download_attempts, 0);
        assert_eq!(job.link_attempts, 0);
        assert_eq!(job.network_attempts, 0);
    }

    #[tokio::test]
    async fn links_expired_is_capped_across_resolves() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Downloading;
        manager.jobs.insert(job.id, job);

        for _ in 0..MAX_RETRIES {
            manager.apply_event(
                JobId(1),
                JobEvent::Wait {
                    stage: Stage::Download,
                    reason: WaitReason::LinksExpired,
                },
                None,
                Some(SegmentCursor::new(3)),
            );
            assert!(matches!(
                manager.jobs.get(&JobId(1)).unwrap().state,
                JobState::Waiting { .. }
            ));
            manager.wake(JobId(1));
            manager.apply_event(
                JobId(1),
                JobEvent::Resolved(Selection {
                    asked: Quality::P720,
                }),
                None,
                Some(SegmentCursor::new(3)),
            );
            manager.apply_event(JobId(1), JobEvent::DownloadStarted, None, None);
        }

        manager.apply_event(
            JobId(1),
            JobEvent::Wait {
                stage: Stage::Download,
                reason: WaitReason::LinksExpired,
            },
            None,
            Some(SegmentCursor::new(3)),
        );

        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert!(matches!(
            job.state,
            JobState::Failed {
                retryable: true,
                ..
            }
        ));
        assert_eq!(job.link_attempts, MAX_RETRIES + 1);
    }

    #[tokio::test]
    async fn segment_progress_resets_retry_budget() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Downloading;
        job.download_attempts = 9;
        job.network_attempts = 29;
        let mut cursor = SegmentCursor::new(5);
        cursor.mark(0);
        job.resume = Some(cursor);
        manager.jobs.insert(job.id, job);

        let mut unchanged = SegmentCursor::new(5);
        unchanged.mark(0);
        manager.apply_event(
            JobId(1),
            JobEvent::Wait {
                stage: Stage::Download,
                reason: WaitReason::Server,
            },
            None,
            Some(unchanged),
        );
        assert_eq!(
            manager.jobs.get(&JobId(1)).unwrap().download_attempts,
            10,
            "no progress means the attempt is counted"
        );

        manager.wake(JobId(1));
        let mut cursor = SegmentCursor::new(5);
        cursor.mark(0);
        cursor.mark(1);
        manager.apply_event(
            JobId(1),
            JobEvent::Wait {
                stage: Stage::Download,
                reason: WaitReason::Server,
            },
            None,
            Some(cursor),
        );

        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert!(matches!(job.state, JobState::Waiting { .. }));
        assert_eq!(job.download_attempts, 1, "progress resets the budget");
        assert_eq!(job.network_attempts, 0);
    }

    #[tokio::test]
    async fn playlist_size_change_alone_does_not_reset_budget() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Downloading;
        job.download_attempts = 9;
        let mut resume = SegmentCursor::new(5);
        resume.mark(0);
        job.resume = Some(resume);
        manager.jobs.insert(job.id, job);

        let mut changed = SegmentCursor::new(6);
        changed.mark(0);
        manager.apply_event(
            JobId(1),
            JobEvent::Wait {
                stage: Stage::Download,
                reason: WaitReason::Server,
            },
            None,
            Some(changed),
        );

        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert_eq!(
            job.download_attempts, 10,
            "a playlist size change alone is not progress"
        );
        assert!(matches!(job.state, JobState::Waiting { .. }));
    }

    #[tokio::test]
    async fn network_waits_are_capped() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Downloading;
        job.network_attempts = MAX_NETWORK_ATTEMPTS;
        manager.jobs.insert(job.id, job);

        manager.apply_event(
            JobId(1),
            JobEvent::Wait {
                stage: Stage::Download,
                reason: WaitReason::Network,
            },
            None,
            Some(SegmentCursor::new(3)),
        );

        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert!(matches!(
            job.state,
            JobState::Failed {
                retryable: true,
                ..
            }
        ));
        assert_eq!(job.network_attempts, MAX_NETWORK_ATTEMPTS + 1);

        assert!(manager.retry(JobId(1)).is_ok());
        assert_eq!(manager.jobs.get(&JobId(1)).unwrap().network_attempts, 0);
    }

    #[tokio::test]
    async fn stale_probe_cannot_wake_a_job() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Waiting {
            stage: Stage::Download,
            reason: WaitReason::Network,
        };
        manager.jobs.insert(job.id, job);
        manager.probing.insert(JobId(1), 7);

        manager
            .handle(Command::NetworkUp {
                id: JobId(1),
                token: 6,
            })
            .await;
        assert!(manager.probing.contains_key(&JobId(1)));
        assert!(matches!(
            manager.jobs.get(&JobId(1)).unwrap().state,
            JobState::Waiting { .. }
        ));

        manager
            .handle(Command::NetworkUp {
                id: JobId(1),
                token: 7,
            })
            .await;
        assert!(!manager.probing.contains_key(&JobId(1)));
        assert!(matches!(
            manager.jobs.get(&JobId(1)).unwrap().state,
            JobState::Downloading
        ));
    }

    #[tokio::test]
    async fn probe_target_follows_the_waiting_stage() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        let stream = Stream {
            quality: Quality::P720,
            url: Url::parse("https://cdn.example/720.m3u8").unwrap(),
            headers: vec![("Referer".to_owned(), "https://kodik.example/".to_owned())],
        };
        job.streams = Some(StreamSet::new(vec![stream]).unwrap());

        job.state = JobState::Waiting {
            stage: Stage::Resolve,
            reason: WaitReason::Network,
        };
        manager.jobs.insert(job.id, job);

        let (url, headers) = manager.probe_target(JobId(1)).unwrap();
        assert_eq!(url, "https://kodik.example/episode/1");
        assert!(headers.is_empty());

        manager.jobs.get_mut(&JobId(1)).unwrap().state = JobState::Waiting {
            stage: Stage::Download,
            reason: WaitReason::Network,
        };
        let (url, headers) = manager.probe_target(JobId(1)).unwrap();
        assert_eq!(url, "https://cdn.example/720.m3u8");
        assert_eq!(headers.len(), 1);
        assert_eq!(headers[0].0, "Referer");
    }

    #[tokio::test]
    async fn exhausts_retries_and_allows_manual_retry() {
        let mut manager = manager();
        let mut job = Job::new(JobId(1), spec());
        job.state = JobState::Downloading;
        manager.jobs.insert(job.id, job);

        for _ in 0..MAX_RETRIES {
            manager.apply_event(
                JobId(1),
                JobEvent::Wait {
                    stage: Stage::Download,
                    reason: WaitReason::Server,
                },
                None,
                Some(SegmentCursor::new(3)),
            );
            assert!(matches!(
                manager.jobs.get(&JobId(1)).unwrap().state,
                JobState::Waiting { .. }
            ));
            manager.wake(JobId(1));
        }

        manager.apply_event(
            JobId(1),
            JobEvent::Wait {
                stage: Stage::Download,
                reason: WaitReason::Server,
            },
            None,
            Some(SegmentCursor::new(3)),
        );
        let job = manager.jobs.get(&JobId(1)).unwrap();
        assert!(matches!(
            job.state,
            JobState::Failed {
                retryable: true,
                ..
            }
        ));

        assert!(manager.retry(JobId(1)).is_ok());
        assert!(matches!(
            manager.jobs.get(&JobId(1)).unwrap().state,
            JobState::Queued
        ));
    }
}
