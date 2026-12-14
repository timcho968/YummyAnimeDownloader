use std::collections::BTreeSet;
use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use crate::ids::{Bytes, EpisodeNumber, JobId, Quality};
use crate::stream::Selection;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobSpec {
    pub anime_title: String,
    pub episode: EpisodeNumber,
    pub dubbing: String,
    pub quality: Quality,
    pub iframe: url::Url,
    /// Pinned when the job is created, so changing the global setting does not
    /// move a running download.
    #[serde(skip)]
    pub download_dir: PathBuf,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: JobId,
    pub spec: JobSpec,
    pub state: JobState,
    #[serde(skip)]
    pub streams: Option<crate::stream::StreamSet>,
    #[serde(skip)]
    pub resume: Option<SegmentCursor>,
    /// Automatic retry counters per stage. Reset by successful stages and manual retry.
    #[serde(skip)]
    pub resolve_attempts: u32,
    #[serde(skip)]
    pub download_attempts: u32,
    #[serde(skip)]
    pub link_attempts: u32,
    #[serde(skip)]
    pub network_attempts: u32,
}

impl Job {
    pub fn new(id: JobId, spec: JobSpec) -> Self {
        Self {
            id,
            spec,
            state: JobState::Queued,
            streams: None,
            resume: None,
            resolve_attempts: 0,
            download_attempts: 0,
            link_attempts: 0,
            network_attempts: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Resolving,
    Waiting {
        stage: Stage,
        reason: WaitReason,
    },
    Ready {
        selection: Selection,
    },
    Downloading,
    Muxing,
    Completed {
        output: String,
        bytes: Bytes,
    },
    /// Terminal. `retryable` is true when automatic attempts were exhausted,
    /// so the UI offers a manual retry.
    Failed {
        error: JobError,
        /// True when automatic attempts were exhausted and a manual retry is allowed.
        retryable: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Stage {
    Resolve,
    Download,
    Mux,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WaitReason {
    Network,
    Server,
    RateLimit,
    LinksExpired,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobError {
    pub stage: Stage,
    pub code: ErrorCode,
    pub message: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    Network,
    Http,
    Parse,
    Unsupported,
    Io,
    Internal,
}

impl JobError {
    pub fn new(stage: Stage, code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            stage,
            code,
            message: message.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentCursor {
    done: BTreeSet<u32>,
    total: u32,
}

impl SegmentCursor {
    pub fn new(total: u32) -> Self {
        Self {
            done: BTreeSet::new(),
            total,
        }
    }

    pub fn total(&self) -> u32 {
        self.total
    }

    pub fn done_count(&self) -> u32 {
        self.done.len() as u32
    }

    pub fn is_done(&self, index: u32) -> bool {
        self.done.contains(&index)
    }

    /// Returns true if the segment was newly marked.
    pub fn mark(&mut self, index: u32) -> bool {
        index < self.total && self.done.insert(index)
    }

    /// Returns true when the segment was marked as done and is now forgotten.
    pub fn unmark(&mut self, index: u32) -> bool {
        self.done.remove(&index)
    }

    pub fn missing(&self) -> Vec<u32> {
        (0..self.total)
            .filter(|index| !self.done.contains(index))
            .collect()
    }

    pub fn is_complete(&self) -> bool {
        self.done_count() == self.total
    }
}

#[derive(Debug, Clone)]
pub enum JobEvent {
    Start,
    Resolved(Selection),
    DownloadStarted,
    DownloadFinished,
    MuxFinished { output: String, bytes: Bytes },
    Wait {
        stage: Stage,
        reason: WaitReason,
    },
    Wake,
    Fail {
        error: JobError,
        retryable: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StateKind {
    Queued,
    Resolving,
    Waiting,
    Ready,
    Downloading,
    Muxing,
    Completed,
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    Start,
    Resolved,
    DownloadStarted,
    DownloadFinished,
    MuxFinished,
    Wait,
    Wake,
    Fail,
}

impl JobState {
    pub fn kind(&self) -> StateKind {
        match self {
            Self::Queued => StateKind::Queued,
            Self::Resolving => StateKind::Resolving,
            Self::Waiting { .. } => StateKind::Waiting,
            Self::Ready { .. } => StateKind::Ready,
            Self::Downloading => StateKind::Downloading,
            Self::Muxing => StateKind::Muxing,
            Self::Completed { .. } => StateKind::Completed,
            Self::Failed { .. } => StateKind::Failed,
        }
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed { .. } | Self::Failed { .. })
    }

    /// The only way to change a job state. Any other combination is an error,
    /// so an illegal transition can never be applied silently.
    pub fn advance(self, event: JobEvent) -> Result<Self, TransitionError> {
        let event_kind = event.kind();
        let from = self.kind();

        let next = match (self, event) {
            (Self::Queued, JobEvent::Start) => Self::Resolving,

            (Self::Resolving, JobEvent::Resolved(selection)) => {
                Self::Ready { selection }
            }

            (Self::Ready { .. }, JobEvent::DownloadStarted) => Self::Downloading,

            (Self::Downloading, JobEvent::DownloadFinished) => Self::Muxing,

            (Self::Muxing, JobEvent::MuxFinished { output, bytes }) => {
                Self::Completed { output, bytes }
            }

            (
                Self::Resolving | Self::Downloading | Self::Muxing,
                JobEvent::Wait { stage, reason },
            ) => Self::Waiting { stage, reason },

            (
                Self::Waiting { stage, reason },
                JobEvent::Wake,
            ) => {
                if reason == WaitReason::LinksExpired {
                    Self::Resolving
                } else {
                    match stage {
                        Stage::Resolve => Self::Resolving,
                        Stage::Download => Self::Downloading,
                        Stage::Mux => Self::Muxing,
                    }
                }
            }

            (
                Self::Queued
                | Self::Resolving
                | Self::Waiting { .. }
                | Self::Ready { .. }
                | Self::Downloading
                | Self::Muxing,
                JobEvent::Fail { error, retryable },
            ) => Self::Failed { error, retryable },

            (Self::Completed { .. } | Self::Failed { .. }, _) => {
                return Err(TransitionError { from, event: event_kind });
            }

            _ => return Err(TransitionError { from, event: event_kind }),
        };

        Ok(next)
    }
}

impl JobEvent {
    pub fn kind(&self) -> EventKind {
        match self {
            Self::Start => EventKind::Start,
            Self::Resolved(_) => EventKind::Resolved,
            Self::DownloadStarted => EventKind::DownloadStarted,
            Self::DownloadFinished => EventKind::DownloadFinished,
            Self::MuxFinished { .. } => EventKind::MuxFinished,
            Self::Wait { .. } => EventKind::Wait,
            Self::Wake => EventKind::Wake,
            Self::Fail { .. } => EventKind::Fail,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("illegal transition: {from:?} + {event:?}")]
pub struct TransitionError {
    pub from: StateKind,
    pub event: EventKind,
}


#[cfg(test)]
mod tests {
    use super::*;

    fn selection() -> Selection {
        Selection {
            asked: Quality::P720,
            actual: Quality::P480,
        }
    }

    fn error() -> JobError {
        JobError::new(Stage::Download, ErrorCode::Network, "offline")
    }

    #[test]
    fn happy_path() {
        let state = JobState::Queued
            .advance(JobEvent::Start)
            .unwrap()
            .advance(JobEvent::Resolved(selection()))
            .unwrap()
            .advance(JobEvent::DownloadStarted)
            .unwrap()
            .advance(JobEvent::DownloadFinished)
            .unwrap()
            .advance(JobEvent::MuxFinished {
                output: "a/EP01.mp4".into(),
                bytes: Bytes(10),
            })
            .unwrap();

        assert!(matches!(state, JobState::Completed { .. }));
    }

    #[test]
    fn terminal_states_reject_everything() {
        let completed = JobState::Completed {
            output: "a.mp4".into(),
            bytes: Bytes(1),
        };
        for event in [
            JobEvent::Start,
            JobEvent::Resolved(selection()),
            JobEvent::Wake,
            JobEvent::Fail {
                error: error(),
                retryable: false,
            },
        ] {
            assert!(completed.clone().advance(event).is_err());
        }

        let failed = JobState::Failed {
            error: error(),
            retryable: false,
        };
        assert!(failed.advance(JobEvent::Start).is_err());
    }

    #[test]
    fn wake_returns_to_stage() {
        let waiting = JobState::Waiting {
            stage: Stage::Download,
            reason: WaitReason::Network,
        };
        assert!(matches!(
            waiting.advance(JobEvent::Wake).unwrap(),
            JobState::Downloading
        ));
    }

    #[test]
    fn expired_links_always_re_resolve() {
        for stage in [Stage::Download, Stage::Mux, Stage::Resolve] {
            let waiting = JobState::Waiting {
                stage,
                reason: WaitReason::LinksExpired,
            };
            assert!(matches!(
                waiting.advance(JobEvent::Wake).unwrap(),
                JobState::Resolving
            ));
        }
    }

    #[test]
    fn unmark_forgets_a_finished_segment() {
        let mut cursor = SegmentCursor::new(3);
        assert!(cursor.mark(1));
        assert!(cursor.is_done(1));
        assert!(cursor.unmark(1));
        assert!(!cursor.is_done(1));
        assert!(!cursor.unmark(1));
        assert_eq!(cursor.done_count(), 0);
    }

    #[test]
    fn retryable_failure_keeps_flag() {
        let state = JobState::Downloading
            .advance(JobEvent::Fail {
                error: error(),
                retryable: true,
            })
            .unwrap();
        assert!(matches!(
            state,
            JobState::Failed {
                retryable: true,
                ..
            }
        ));
    }

    #[test]
    fn cannot_start_from_ready() {
        assert!(
            JobState::Ready {
                selection: selection()
            }
            .advance(JobEvent::Start)
            .is_err()
        );
    }
}
