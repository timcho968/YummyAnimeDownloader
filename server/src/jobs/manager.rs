use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tokio::sync::{broadcast, mpsc, Semaphore};
use tokio::time::sleep;

use yummy_core::{
    Anime, EpisodeNumber, ErrorCode, Job, JobError, JobEvent, JobId, JobSpec, JobState, JobUpdate,
    Quality, Stage, WaitReason,
};

use super::worker;
use super::Command;
use crate::ports::Adapters;

pub fn spawn(
    adapters: Arc<Adapters>,
    download_dir: Arc<RwLock<PathBuf>>,
    parallel: u8,
    events: broadcast::Sender<JobUpdate>,
) -> mpsc::Sender<Command> {
    let (tx, rx) = mpsc::channel(1024);
    tokio::spawn(run(adapters, download_dir, parallel, events, tx.clone(), rx));
    tx
}

async fn run(
    adapters: Arc<Adapters>,
    download_dir: Arc<RwLock<PathBuf>>,
    parallel: u8,
    events: broadcast::Sender<JobUpdate>,
    tx: mpsc::Sender<Command>,
    mut rx: mpsc::Receiver<Command>,
) {
    let mut manager = Manager {
        jobs: BTreeMap::new(),
        next_id: 0,
        semaphore: Arc::new(Semaphore::new(usize::from(parallel))),
        adapters,
        download_dir,
        events,
        tx,
        probe_active: false,
    };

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
    probe_active: bool,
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
                let jobs = self.jobs.values().cloned().collect();
                let _ = reply.send(jobs);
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
            Command::NetworkUp => {
                self.probe_active = false;
                let ids: Vec<JobId> = self
                    .jobs
                    .iter()
                    .filter(|(_, job)| {
                        matches!(
                            job.state,
                            JobState::Waiting {
                                reason: WaitReason::Network,
                                ..
                            }
                        )
                    })
                    .map(|(id, _)| *id)
                    .collect();
                for id in ids {
                    let _ = self.tx.try_send(Command::Wake { id });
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

        let previous = job.state.clone();
        match previous.clone().advance(event) {
            Ok(next) => {
                let wait_reason = match &next {
                    JobState::Waiting { reason, .. } => Some(*reason),
                    _ => None,
                };
                job.state = next;
                if streams.is_some() {
                    job.streams = streams;
                }
                if resume.is_some() {
                    job.resume = resume;
                }
                let snapshot = job.clone();
                self.broadcast(snapshot);
                if let Some(reason) = wait_reason {
                    self.schedule(id, reason);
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
                };
                let snapshot = job.clone();
                self.broadcast(snapshot);
            }
        }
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
            }
            Err(error) => {
                let stage = stage_of(&job.state);
                job.state = JobState::Failed {
                    error: JobError::new(
                        stage,
                        ErrorCode::Internal,
                        format!("недопустимый Wake: {error}"),
                    ),
                };
                self.jobs.insert(id, job.clone());
                self.broadcast(job);
            }
        }
    }

    fn schedule(&mut self, id: JobId, reason: WaitReason) {
        match reason {
            WaitReason::Network => self.start_probe(),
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

    fn start_probe(&mut self) {
        if self.probe_active {
            return;
        }
        self.probe_active = true;
        let probe = self.adapters.probe.clone();
        let tx = self.tx.clone();
        tokio::spawn(async move {
            loop {
                if probe.online().await {
                    let _ = tx.send(Command::NetworkUp).await;
                    break;
                }
                sleep(Duration::from_secs(5)).await;
            }
        });
    }

    fn broadcast(&self, job: Job) {
        let _ = self.events.send(JobUpdate::State { job });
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

fn stage_of(state: &JobState) -> Stage {
    match state {
        JobState::Ready { .. } | JobState::Downloading => Stage::Download,
        JobState::Muxing => Stage::Mux,
        _ => Stage::Resolve,
    }
}
