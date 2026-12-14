use serde::{Deserialize, Serialize};

use crate::ids::JobId;
use crate::job::Job;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobUpdate {
    /// Full state sent on WebSocket connect, so the client never misses updates.
    Snapshot { jobs: Vec<Job> },
    State { job: Job },
    Progress {
        id: JobId,
        done: u64,
        total: Option<u64>,
        speed_bps: u64,
        segments_done: u32,
        segments_total: u32,
    },
}
