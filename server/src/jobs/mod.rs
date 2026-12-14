use tokio::sync::oneshot;

use yummy_core::{
    Anime, EpisodeNumber, Job, JobEvent, JobId, Quality, SegmentCursor, StreamSet,
};

pub mod manager;
pub mod worker;

pub use manager::spawn;

/// Every mutation of a job goes through this channel, so there is exactly one
/// owner of the job table.
pub enum Command {
    CreateBatch {
        anime: Anime,
        dubbing: String,
        quality: Quality,
        episodes: Vec<EpisodeNumber>,
        reply: oneshot::Sender<Result<Vec<JobId>, String>>,
    },
    Snapshot {
        reply: oneshot::Sender<Vec<Job>>,
    },
    Event {
        id: JobId,
        event: JobEvent,
        streams: Option<StreamSet>,
        resume: Option<SegmentCursor>,
    },
    Progress {
        id: JobId,
        done: u64,
        speed_bps: u64,
        segments_done: u32,
        segments_total: u32,
    },
    Wake {
        id: JobId,
    },
    Retry {
        id: JobId,
        reply: oneshot::Sender<Result<(), String>>,
    },
    NetworkUp {
        id: JobId,
        token: u64,
    },
}
