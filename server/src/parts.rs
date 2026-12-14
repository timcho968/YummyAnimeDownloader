use std::path::{Path, PathBuf};

use yummy_core::{JobId, JobSpec, SafeRelPath, SegmentCursor, sanitize_component};

const PARTS_DIR: &str = ".parts";
const CURSOR_FILE: &str = "cursor.json";
const CURSOR_TEMP: &str = "cursor.json.tmp";
const MUX_TEMP: &str = "output.mp4.part";

pub fn parts_root(download_dir: &Path) -> PathBuf {
    download_dir.join(PARTS_DIR)
}

pub fn parts_dir(download_dir: &Path, id: JobId) -> PathBuf {
    parts_root(download_dir).join(id.to_string())
}

pub fn segment_path(parts: &Path, index: u32) -> PathBuf {
    parts.join(format!("seg-{index:05}.ts"))
}

pub fn segment_index(name: &str) -> Option<u32> {
    name.strip_prefix("seg-")?
        .strip_suffix(".ts")?
        .parse()
        .ok()
}

pub fn cursor_path(parts: &Path) -> PathBuf {
    parts.join(CURSOR_FILE)
}

pub fn cursor_temp(parts: &Path) -> PathBuf {
    parts.join(CURSOR_TEMP)
}

pub fn mux_temp(parts: &Path) -> PathBuf {
    parts.join(MUX_TEMP)
}

/// The cursor is rewritten after every segment; a restart resumes from it.
pub fn read_cursor(parts: &Path) -> Option<SegmentCursor> {
    let text = std::fs::read_to_string(cursor_path(parts)).ok()?;
    serde_json::from_str(text.trim_start_matches('\u{feff}')).ok()
}

/// Only removes the directory when it is empty; other jobs keep it alive.
pub fn remove_empty_root(download_dir: &Path) {
    let _ = std::fs::remove_dir(parts_root(download_dir));
}

/// Remove a per-job parts dir. Windows can report "not empty" for a moment
/// after all files were deleted while an antivirus still holds a handle, so
/// retry briefly instead of leaving an empty directory behind.
pub async fn remove_dir(path: &Path) -> bool {
    for attempt in 0..5 {
        match tokio::fs::remove_dir_all(path).await {
            Ok(()) => return true,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return true,
            Err(error) => {
                if attempt == 4 {
                    tracing::warn!("could not remove {}: {error}", path.display());
                    return false;
                }
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            }
        }
    }
    false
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_names_round_trip() {
        let parts = Path::new("/tmp/parts");
        assert_eq!(
            segment_path(parts, 42),
            Path::new("/tmp/parts/seg-00042.ts")
        );
        assert_eq!(segment_index("seg-00042.ts"), Some(42));
        assert_eq!(segment_index("seg-42.ts"), Some(42));
        assert_eq!(segment_index("cursor.json"), None);
        assert_eq!(segment_index("seg-x.ts"), None);
    }

    #[tokio::test]
    async fn removes_a_parts_dir() {
        let dir = tempfile::tempdir().unwrap();
        let parts = parts_dir(dir.path(), JobId(1));
        std::fs::create_dir_all(&parts).unwrap();
        std::fs::write(parts.join("seg-00000.ts"), b"x").unwrap();

        assert!(remove_dir(&parts).await);
        assert!(!parts.exists());
        // A missing directory is also a success.
        assert!(remove_dir(&parts).await);
    }

    #[test]
    fn empty_root_is_only_removed_when_empty() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(parts_dir(dir.path(), JobId(1))).unwrap();
        remove_empty_root(dir.path());
        assert!(parts_root(dir.path()).exists());

        std::fs::remove_dir(parts_dir(dir.path(), JobId(1))).unwrap();
        remove_empty_root(dir.path());
        assert!(!parts_root(dir.path()).exists());
    }
}
