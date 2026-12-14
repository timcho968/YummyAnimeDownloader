use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub const PORT: u16 = 28473;
pub const PARALLEL: u8 = 4;

#[derive(Debug, Serialize, Deserialize)]
struct ConfigFile {
    download_dir: String,
}

fn exe_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

pub fn config_path() -> PathBuf {
    exe_dir().join("config.json")
}

pub fn default_download_dir() -> PathBuf {
    exe_dir().join("downloads")
}

pub fn load_download_dir() -> PathBuf {
    if let Ok(text) = fs::read_to_string(config_path())
        && let Ok(config) = serde_json::from_str::<ConfigFile>(&text)
        && !config.download_dir.trim().is_empty()
    {
        return PathBuf::from(config.download_dir);
    }
    default_download_dir()
}

pub fn save_download_dir(dir: &Path) -> Result<(), String> {
    let config = ConfigFile {
        download_dir: dir.to_string_lossy().into_owned(),
    };
    let json = serde_json::to_string_pretty(&config).map_err(|error| error.to_string())?;
    fs::write(config_path(), json).map_err(|error| error.to_string())
}
