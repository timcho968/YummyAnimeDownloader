use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use yummy_core::{Job, JobId, JobState};

use crate::parts;
use crate::settings;

const STORE_FILE: &str = "jobs.json";
const STORE_VERSION: u32 = 1;
/// Keep the UI responsive: the job list is re-rendered on every progress tick.
const MAX_TERMINAL_JOBS: usize = 100;

#[derive(Debug, Serialize, Deserialize)]
struct StoreFile {
    version: u32,
    jobs: Vec<StoredJob>,
}

#[derive(Debug, Serialize, Deserialize)]
struct StoredJob {
    #[serde(flatten)]
    job: Job,
    download_dir: PathBuf,
}

pub(crate) fn store_path() -> PathBuf {
    settings::exe_dir().join(STORE_FILE)
}

pub fn load() -> Vec<Job> {
    load_from(&store_path())
}

fn load_from(path: &Path) -> Vec<Job> {
    let Ok(text) = fs::read_to_string(path) else {
        return Vec::new();
    };
    let text = text.trim_start_matches('\u{feff}');
    let stored = match serde_json::from_str::<StoreFile>(text) {
        Ok(file) => file.jobs,
        // Stores written before the version field was a bare array.
        Err(_) => match serde_json::from_str::<Vec<StoredJob>>(text) {
            Ok(jobs) => jobs,
            Err(_) => {
                tracing::warn!("{} is unreadable, starting with no jobs", path.display());
                return Vec::new();
            }
        },
    };

    let jobs: Vec<Job> = stored
        .into_iter()
        .map(|stored| {
            let mut job = stored.job;
            job.spec.download_dir = stored.download_dir;
            // The cursor file is the single source of truth for resume state.
            let parts_dir = parts::parts_dir(&job.spec.download_dir, job.id);
            job.resume = parts::read_cursor(&parts_dir);
            job.streams = None;
            job.state = restored_state(&job, &parts_dir);
            job
        })
        .collect();
    trim_terminal(jobs, MAX_TERMINAL_JOBS)
}

/// Drop the oldest finished jobs, keeping every unfinished one.
fn trim_terminal(mut jobs: Vec<Job>, cap: usize) -> Vec<Job> {
    let finished = jobs.iter().filter(|job| job.state.is_terminal()).count();
    if finished <= cap {
        return jobs;
    }

    jobs.sort_by_key(|job| job.id.0);
    let mut to_drop = finished - cap;
    jobs.retain(|job| {
        if to_drop > 0 && job.state.is_terminal() {
            to_drop -= 1;
            false
        } else {
            true
        }
    });
    jobs
}

fn restored_state(job: &Job, parts_dir: &Path) -> JobState {
    match &job.state {
        JobState::Completed { .. } | JobState::Failed { .. } => job.state.clone(),
        // Muxing only needs the segments: keep it if they are still there.
        JobState::Muxing if job.resume.is_some() && parts_dir.exists() => JobState::Muxing,
        _ => JobState::Queued,
    }
}

pub(crate) fn save_to<'a>(
    path: &Path,
    jobs: impl Iterator<Item = &'a Job>,
) -> Result<(), String> {
    let stored: Vec<StoredJob> = jobs
        .map(|job| StoredJob {
            job: job.clone(),
            download_dir: job.spec.download_dir.clone(),
        })
        .collect();
    let file = StoreFile {
        version: STORE_VERSION,
        jobs: stored,
    };
    let json = serde_json::to_string_pretty(&file).map_err(|error| error.to_string())?;
    let temp = path.with_extension("json.tmp");
    fs::write(&temp, json).map_err(|error| error.to_string())?;
    fs::rename(&temp, path).map_err(|error| error.to_string())
}

/// Remove `.parts/<id>` directories that no restorable job needs. Runs after
/// the port is bound, so a second instance can never touch a running job.
pub fn clean_parts(current: &Path, jobs: &[Job]) {
    let keep: BTreeSet<JobId> = jobs
        .iter()
        .filter(|job| keeps_parts(job))
        .map(|job| job.id)
        .collect();
    let mut dirs: BTreeSet<PathBuf> = jobs
        .iter()
        .map(|job| job.spec.download_dir.clone())
        .collect();
    dirs.insert(current.to_path_buf());

    for dir in dirs {
        let root = parts::parts_root(&dir);
        let Ok(entries) = fs::read_dir(&root) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            let Ok(id) = name.parse::<u64>() else {
                continue;
            };
            if keep.contains(&JobId(id)) {
                continue;
            }
            if let Err(error) = fs::remove_dir_all(entry.path()) {
                tracing::warn!("could not remove {}: {error}", entry.path().display());
            }
        }
        parts::remove_empty_root(&dir);
    }
}

fn keeps_parts(job: &Job) -> bool {
    match &job.state {
        JobState::Completed { .. } => false,
        JobState::Failed { retryable, .. } => *retryable,
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use url::Url;
    use yummy_core::{
        Bytes, EpisodeNumber, ErrorCode, JobError, JobSpec, Quality, SegmentCursor, Stage,
    };

    fn spec(dir: &Path) -> JobSpec {
        JobSpec {
            anime_title: "Test".to_owned(),
            episode: EpisodeNumber::new(1).unwrap(),
            dubbing: "d".to_owned(),
            quality: Quality::P720,
            iframe: Url::parse("https://kodik.example/episode/1").unwrap(),
            download_dir: dir.to_path_buf(),
        }
    }

    #[test]
    fn round_trips_jobs_and_resume() {
        let dir = tempfile::tempdir().unwrap();
        let mut job = Job::new(JobId(7), spec(dir.path()));
        job.state = JobState::Downloading;
        let mut cursor = SegmentCursor::new(4);
        cursor.mark(0);
        cursor.mark(2);
        let parts_dir = parts::parts_dir(dir.path(), JobId(7));
        std::fs::create_dir_all(&parts_dir).unwrap();
        std::fs::write(
            parts::cursor_path(&parts_dir),
            serde_json::to_vec(&cursor).unwrap(),
        )
        .unwrap();

        let path = dir.path().join("jobs.json");
        save_to(&path, std::iter::once(&job)).unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        assert!(text.contains("\"version\": 1"));
        let loaded = load_from(&path);

        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].id, JobId(7));
        assert_eq!(loaded[0].spec.download_dir, dir.path());
        assert!(matches!(loaded[0].state, JobState::Queued));
        let resume = loaded[0].resume.as_ref().unwrap();
        assert_eq!(resume.done_count(), 2);
        assert_eq!(resume.total(), 4);
    }

    #[test]
    fn loads_a_legacy_bare_array() {
        let dir = tempfile::tempdir().unwrap();
        let job = Job::new(JobId(1), spec(dir.path()));
        let stored = vec![StoredJob {
            job,
            download_dir: dir.path().to_path_buf(),
        }];
        let path = dir.path().join("jobs.json");
        std::fs::write(&path, serde_json::to_string(&stored).unwrap()).unwrap();

        assert_eq!(load_from(&path).len(), 1);
    }

    #[test]
    fn terminal_states_survive_a_restart() {
        let dir = tempfile::tempdir().unwrap();
        let mut completed = Job::new(JobId(1), spec(dir.path()));
        completed.state = JobState::Completed {
            output: "a/EP01 720p.mp4".to_owned(),
            bytes: Bytes(10),
        };

        let path = dir.path().join("jobs.json");
        save_to(&path, std::iter::once(&completed)).unwrap();
        let loaded = load_from(&path);
        assert!(matches!(
            loaded[0].state,
            JobState::Completed { bytes: Bytes(10), .. }
        ));
    }

    #[test]
    fn muxing_needs_segments_and_a_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let mut job = Job::new(JobId(1), spec(dir.path()));
        job.state = JobState::Muxing;
        job.resume = Some(SegmentCursor::new(2));
        let parts_dir = parts::parts_dir(dir.path(), job.id);

        // No parts dir yet: full retry.
        assert!(matches!(restored_state(&job, &parts_dir), JobState::Queued));

        std::fs::create_dir_all(&parts_dir).unwrap();
        assert!(matches!(restored_state(&job, &parts_dir), JobState::Muxing));

        job.resume = None;
        assert!(matches!(restored_state(&job, &parts_dir), JobState::Queued));
    }

    #[test]
    fn clean_parts_keeps_only_needed_dirs() {
        let dir = tempfile::tempdir().unwrap();
        let mut active = Job::new(JobId(1), spec(dir.path()));
        active.state = JobState::Downloading;
        let mut done = Job::new(JobId(2), spec(dir.path()));
        done.state = JobState::Completed {
            output: "x".to_owned(),
            bytes: Bytes(1),
        };
        for id in [1, 2] {
            std::fs::create_dir_all(parts::parts_dir(dir.path(), JobId(id))).unwrap();
        }

        clean_parts(dir.path(), &[active, done]);

        assert!(parts::parts_dir(dir.path(), JobId(1)).exists());
        assert!(!parts::parts_dir(dir.path(), JobId(2)).exists());
    }

    #[test]
    fn old_terminal_history_is_trimmed() {
        let dir = tempfile::tempdir().unwrap();
        let mut jobs = Vec::new();
        for id in 1..=3 {
            let mut job = Job::new(JobId(id), spec(dir.path()));
            job.state = JobState::Completed {
                output: format!("{id}.mp4"),
                bytes: Bytes(1),
            };
            jobs.push(job);
        }
        let mut active = Job::new(JobId(4), spec(dir.path()));
        active.state = JobState::Downloading;
        jobs.push(active);

        let ids: Vec<u64> = trim_terminal(jobs, 2).iter().map(|job| job.id.0).collect();

        assert_eq!(ids, vec![2, 3, 4], "the oldest finished job must be dropped");
    }

    #[test]
    fn clean_parts_keeps_retryable_failures() {
        let dir = tempfile::tempdir().unwrap();
        let mut retryable = Job::new(JobId(1), spec(dir.path()));
        retryable.state = JobState::Failed {
            error: JobError::new(Stage::Mux, ErrorCode::Io, "locked"),
            retryable: true,
        };
        let mut permanent = Job::new(JobId(2), spec(dir.path()));
        permanent.state = JobState::Failed {
            error: JobError::new(Stage::Resolve, ErrorCode::Parse, "bad"),
            retryable: false,
        };
        for id in [1, 2] {
            std::fs::create_dir_all(parts::parts_dir(dir.path(), JobId(id))).unwrap();
        }

        clean_parts(dir.path(), &[retryable, permanent]);

        assert!(parts::parts_dir(dir.path(), JobId(1)).exists());
        assert!(!parts::parts_dir(dir.path(), JobId(2)).exists());
    }

    #[test]
    fn clean_parts_visits_old_download_dirs() {
        let first = tempfile::tempdir().unwrap();
        let second = tempfile::tempdir().unwrap();
        let job = Job::new(JobId(1), spec(first.path()));
        std::fs::create_dir_all(parts::parts_dir(first.path(), JobId(1))).unwrap();
        std::fs::create_dir_all(parts::parts_dir(second.path(), JobId(9))).unwrap();

        clean_parts(second.path(), &[job]);

        assert!(parts::parts_dir(first.path(), JobId(1)).exists());
        assert!(!parts::parts_dir(second.path(), JobId(9)).exists());
    }
}
