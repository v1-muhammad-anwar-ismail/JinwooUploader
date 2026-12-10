use chrono::Local;
use serde::{Deserialize, Serialize};
use std::path::Path;
use tokio::sync::Mutex;

pub const HISTORY_FILE: &str = "upload_history.json";

static HISTORY_LOCK: Mutex<()> = Mutex::const_new(());

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UploadRecord {
    pub timestamp: String,
    pub file_name: String,
    pub file_size_bytes: u64,
    pub provider: String,
    pub result_url: String,
    pub status: String, // "berhasil" | "gagal"
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

pub async fn load_history(path: &Path) -> anyhow::Result<Vec<UploadRecord>> {
    let _guard = HISTORY_LOCK.lock().await;
    load_history_unlocked(path)
}

fn load_history_unlocked(path: &Path) -> anyhow::Result<Vec<UploadRecord>> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let raw = std::fs::read_to_string(path)?;
    if raw.trim().is_empty() {
        return Ok(Vec::new());
    }
    let records: Vec<UploadRecord> = serde_json::from_str(&raw).unwrap_or_default();
    Ok(records)
}

pub async fn save_record(
    path: &Path,
    file_name: &str,
    file_size_bytes: u64,
    provider: &str,
    result_url: &str,
    status: &str,
    error: Option<String>,
) -> anyhow::Result<()> {
    let _guard = HISTORY_LOCK.lock().await;
    let mut records = load_history_unlocked(path).unwrap_or_default();
    records.push(UploadRecord {
        timestamp: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        file_name: file_name.to_string(),
        file_size_bytes,
        provider: provider.to_string(),
        result_url: result_url.to_string(),
        status: status.to_string(),
        error,
    });
    let json = serde_json::to_string_pretty(&records)?;
    std::fs::write(path, json)?;
    Ok(())
}
