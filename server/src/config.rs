use std::path::PathBuf;

use clap::Parser;

#[derive(Debug, Clone, Parser)]
#[command(name = "yummy", version, about = "YummyAnime downloader")]
pub struct Config {
    /// Where finished files are written. Defaults to `downloads` next to the executable.
    #[arg(long)]
    pub download_dir: Option<PathBuf>,

    /// HTTP port of the local server.
    #[arg(long, default_value_t = 8000)]
    pub port: u16,

    /// How many episodes are processed at the same time.
    #[arg(long, default_value_t = 4)]
    pub parallel: u8,
}

impl Config {
    pub fn validate(self) -> Result<Self, String> {
        if !(1..=16).contains(&self.parallel) {
            return Err(format!(
                "--parallel must be between 1 and 16, got {}",
                self.parallel
            ));
        }
        if self.port == 0 {
            return Err("--port must not be 0".to_owned());
        }
        Ok(self)
    }
}
