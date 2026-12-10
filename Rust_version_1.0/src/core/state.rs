use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

const STATE_DIR: &str = ".jinwoo_state";

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResumableUploadState {
    pub provider: String,
    pub file_path: String,
    pub file_size: u64,
    pub file_modified_secs: u64,
    pub session_uri: String,
    pub bytes_uploaded: u64,
    #[serde(default)]
    pub folder_id: Option<String>,
}

impl ResumableUploadState {
    pub fn state_file_for(provider: &str, file_path: &Path) -> PathBuf {
        let name = file_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("upload");
        let sanitized: String = name
            .chars()
            .map(|c| if c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_' { c } else { '_' })
            .collect();
        // Include lightweight hash of full path to avoid collisions across folders
        let mut hash: u64 = 0xcbf29ce484222325;
        for b in file_path.to_string_lossy().as_bytes() {
            hash ^= *b as u64;
            hash = hash.wrapping_mul(0x100000001b3);
        }
        PathBuf::from(STATE_DIR).join(format!("{}_{}_{:016x}.state.json", provider, sanitized, hash))
    }

    pub fn load(state_path: &Path) -> Option<Self> {
        let raw = std::fs::read_to_string(state_path).ok()?;
        serde_json::from_str(&raw).ok()
    }

    pub fn save(&self, state_path: &Path) -> anyhow::Result<()> {
        if let Some(parent) = state_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = state_path.with_extension("json.tmp");
        let json = serde_json::to_string_pretty(self)?;
        std::fs::write(&tmp, json)?;
        std::fs::rename(&tmp, state_path)?;
        Ok(())
    }

    pub fn clear(state_path: &Path) {
        let _ = std::fs::remove_file(state_path);
    }

    pub fn file_modified_secs(path: &Path) -> u64 {
        std::fs::metadata(path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|d| d.as_secs())
            .unwrap_or(0)
    }
}
