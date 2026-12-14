use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

pub const PORT: u16 = 28473;
pub const PARALLEL: u8 = 4;

#[derive(Debug, Serialize, Deserialize)]
struct ConfigFile {
    download_dir: String,
}

pub(crate) fn exe_dir() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

fn config_path() -> PathBuf {
    exe_dir().join("config.json")
}

fn default_download_dir() -> PathBuf {
    exe_dir().join("downloads")
}

pub fn load_download_dir() -> PathBuf {
    if let Ok(text) = fs::read_to_string(config_path())
        // Notepad may prepend a BOM when the user edits the file by hand.
        && let Ok(config) = serde_json::from_str::<ConfigFile>(text.trim_start_matches('\u{feff}'))
    {
        let configured = PathBuf::from(config.download_dir.trim());
        // A relative path would depend on the working directory; use the default.
        if configured.is_absolute() {
            return configured;
        }
    }
    default_download_dir()
}

pub fn save_download_dir(dir: &Path) -> Result<(), String> {
    let config = ConfigFile {
        download_dir: dir.to_string_lossy().into_owned(),
    };
    let json = serde_json::to_string_pretty(&config).map_err(|error| error.to_string())?;
    let path = config_path();
    let temp = path.with_extension("json.tmp");
    fs::write(&temp, json).map_err(|error| error.to_string())?;
    // Never delete the old config before the new one is in place: if the
    // rename fails, the previous settings must survive.
    fs::rename(&temp, &path).map_err(|error| format!("не удалось заменить config.json: {error}"))?;
    Ok(())
}
