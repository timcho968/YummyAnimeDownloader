use serde::{Deserialize, Serialize};

use crate::ids::JobId;
use crate::job::Job;

/// Last known download progress of one job.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProgressInfo {
    pub id: JobId,
    pub done: u64,
    pub speed_bps: u64,
    pub segments_done: u32,
    pub segments_total: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobUpdate {
    /// Full state sent on WebSocket connect, so the client never misses updates.
    /// Progress is included so a reconnecting tab does not have to keep its own
    /// stale copy.
    Snapshot {
        jobs: Vec<Job>,
        #[serde(default)]
        progress: Vec<ProgressInfo>,
    },
    State {
        job: Job,
    },
    Progress {
        id: JobId,
        done: u64,
        speed_bps: u64,
        segments_done: u32,
        segments_total: u32,
    },
}
