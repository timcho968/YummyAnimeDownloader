use std::fmt;
use std::path::{Component, Path, PathBuf};

const MAX_COMPONENT_BYTES: usize = 200;

const RESERVED_NAMES: &[&str] = &[
    "CON", "PRN", "AUX", "NUL", "COM1", "COM2", "COM3", "COM4", "COM5", "COM6", "COM7", "COM8",
    "COM9", "LPT1", "LPT2", "LPT3", "LPT4", "LPT5", "LPT6", "LPT7", "LPT8", "LPT9",
];

/// Relative path that is safe to append to the download directory on both
/// Windows and Linux: no traversal, no absolute paths, no reserved names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SafeRelPath(PathBuf);

impl SafeRelPath {
    pub fn parse(raw: &str) -> Result<Self, PathError> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err(PathError::Empty);
        }
        let path = Path::new(raw);
        if path.is_absolute() {
            return Err(PathError::Absolute(raw.to_owned()));
        }

        let mut out = PathBuf::new();
        for component in path.components() {
            match component {
                Component::Normal(value) => {
                    let value = value.to_str().ok_or(PathError::NonUtf8)?;
                    validate_component(value)?;
                    out.push(value);
                }
                _ => return Err(PathError::Traversal(raw.to_owned())),
            }
        }

        if out.as_os_str().is_empty() {
            return Err(PathError::Empty);
        }
        Ok(Self(out))
    }

    pub fn as_path(&self) -> &Path {
        &self.0
    }

    pub fn into_path_buf(self) -> PathBuf {
        self.0
    }

    /// Extend the path with already-validated components (e.g. file name).
    pub fn with_file_name(&self, name: &str) -> Result<Self, PathError> {
        validate_component(name)?;
        let mut out = self.0.clone();
        out.push(name);
        Ok(Self(out))
    }
}

impl fmt::Display for SafeRelPath {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let parts: Vec<String> = self
            .0
            .components()
            .filter_map(|component| component.as_os_str().to_str().map(str::to_owned))
            .collect();
        f.write_str(&parts.join("/"))
    }
}

fn validate_component(value: &str) -> Result<(), PathError> {
    if value.is_empty() {
        return Err(PathError::Empty);
    }
    if value.len() > MAX_COMPONENT_BYTES {
        return Err(PathError::TooLong(value.to_owned()));
    }
    if value.chars().any(|c| c.is_control()) {
        return Err(PathError::InvalidChars(value.to_owned()));
    }
    if value.chars().any(|c| matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*' | '/' | '\\')) {
        return Err(PathError::InvalidChars(value.to_owned()));
    }
    if value.ends_with('.') || value.ends_with(' ') {
        return Err(PathError::InvalidChars(value.to_owned()));
    }
    if value == "." || value == ".." {
        return Err(PathError::Traversal(value.to_owned()));
    }

    let stem = value.split('.').next().unwrap_or(value);
    if RESERVED_NAMES
        .iter()
        .any(|reserved| stem.eq_ignore_ascii_case(reserved))
    {
        return Err(PathError::Reserved(value.to_owned()));
    }

    Ok(())
}

/// Turn an arbitrary title into a single safe path component.
pub fn sanitize_component(raw: &str, max_bytes: usize) -> String {
    let mut cleaned: String = raw
        .chars()
        .map(|c| {
            if c.is_control() || matches!(c, '<' | '>' | ':' | '"' | '|' | '?' | '*' | '/' | '\\') {
                '_'
            } else {
                c
            }
        })
        .collect();

    while cleaned.ends_with('.') || cleaned.ends_with(' ') {
        cleaned.pop();
    }
    cleaned = cleaned.trim().to_owned();

    if cleaned.is_empty() {
        return "untitled".to_owned();
    }

    let stem = cleaned.split('.').next().unwrap_or(&cleaned);
    if RESERVED_NAMES
        .iter()
        .any(|reserved| stem.eq_ignore_ascii_case(reserved))
    {
        cleaned.insert(0, '_');
    }

    truncate_bytes(&cleaned, max_bytes)
}

fn truncate_bytes(value: &str, max_bytes: usize) -> String {
    if value.len() <= max_bytes {
        return value.to_owned();
    }
    let mut end = max_bytes;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value[..end].trim_end().to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PathError {
    #[error("path is empty")]
    Empty,
    #[error("absolute paths are not allowed: {0}")]
    Absolute(String),
    #[error("path traversal is not allowed: {0}")]
    Traversal(String),
    #[error("path is not valid utf-8")]
    NonUtf8,
    #[error("invalid characters in path component: {0}")]
    InvalidChars(String),
    #[error("reserved file name: {0}")]
    Reserved(String),
    #[error("path component is too long: {0}")]
    TooLong(String),
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_normal_relative_path() {
        let path = SafeRelPath::parse("Аниме/Озвучка/EP01.mp4").unwrap();
        assert_eq!(path.to_string(), "Аниме/Озвучка/EP01.mp4");
    }

    #[test]
    fn rejects_traversal_and_absolute() {
        for bad in ["../etc/passwd", "a/../../b", "/etc/passwd", "C:\\Windows\\x"] {
            assert!(SafeRelPath::parse(bad).is_err(), "{bad} must be rejected");
        }
    }

    #[test]
    fn rejects_reserved_and_invalid() {
        for bad in ["CON", "aux.txt", "a:b", "a?b", "trailing."] {
            assert!(SafeRelPath::parse(bad).is_err(), "{bad} must be rejected");
        }
    }

    #[test]
    fn sanitizes_titles() {
        assert_eq!(sanitize_component("Магическая битва / 2", 200), "Магическая битва _ 2");
        assert_eq!(sanitize_component("  ...  ", 200), "untitled");
        assert_eq!(sanitize_component("CON", 200), "_CON");
    }

    #[test]
    fn truncates_on_char_boundary() {
        let long = "я".repeat(300);
        let result = sanitize_component(&long, 200);
        assert!(result.len() <= 200);
        assert!(result.is_char_boundary(result.len()));
    }
}
