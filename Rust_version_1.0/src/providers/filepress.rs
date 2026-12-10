use crate::config::AppConfig;
use crate::core::http::HttpClients;
use crate::providers::gdrive::extract_file_id_from_url;
use serde::Deserialize;
use std::path::Path;

pub const DEFAULT_FILEPRESS_BASE: &str = "https://filebee.live";

#[derive(Debug, Clone)]
pub struct FilePressSubmitResult {
    pub filepress_id: String,
    pub filepress_url: String,
}

#[derive(Debug, Deserialize)]
struct AddFileResp {
    #[serde(default)]
    status: bool,
    #[serde(default, rename = "statusText")]
    status_text: String,
    #[serde(default)]
    error: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    data: Option<AddFileData>,
}

#[derive(Debug, Deserialize)]
struct AddFileData {
    #[serde(default)]
    _id: String,
}

pub fn derive_filepress_base(cfg: &AppConfig) -> String {
    cfg.get_key("FilePressBaseUrl")
        .unwrap_or_else(|| DEFAULT_FILEPRESS_BASE.to_string())
        .trim_end_matches('/')
        .to_string()
}

fn parse_quality_from_filename(name: &str) -> Option<u32> {
    let low = name.to_ascii_lowercase();
    for (pat, val) in [("2160p", 2160), ("1080p", 1080), ("720p", 720), ("480p", 480), ("360p", 360)] {
        if low.contains(pat) {
            return Some(val);
        }
    }
    None
}

fn is_archive_filename(name: &str) -> bool {
    matches!(
        Path::new(name)
            .extension()
            .and_then(|e| e.to_str())
            .map(|e| e.to_ascii_lowercase())
            .as_deref(),
        Some("rar" | "zip" | "7z" | "tar" | "gz")
    )
}

/// Submits a public Google Drive file ID to FilePress (`POST {base}/api/v1/file/add`), returning the
/// FilePress share URL for Episode or Batch Download Links.
pub async fn add_file_only(
    clients: &HttpClients,
    cfg: &AppConfig,
    gdrive_url: &str,
    file_name_hint: &str,
    auto_upload_to_stream: bool,
) -> anyhow::Result<FilePressSubmitResult> {
    let fp_base = derive_filepress_base(cfg);
    let fp_key = cfg
        .get_key("FilePress")
        .ok_or_else(|| anyhow::anyhow!("API Key untuk FilePress belum dikonfigurasi"))?;
    let gdrive_id = extract_file_id_from_url(gdrive_url)
        .ok_or_else(|| anyhow::anyhow!("Gagal mengekstrak File ID Google Drive dari: {}", gdrive_url))?;
    let (id, url) =
        submit_file_add(&clients.control, &fp_base, &fp_key, &gdrive_id, file_name_hint, auto_upload_to_stream)
            .await?;
    Ok(FilePressSubmitResult {
        filepress_id: id,
        filepress_url: url,
    })
}

async fn submit_file_add(
    client: &reqwest::Client,
    fp_base: &str,
    fp_key: &str,
    gdrive_id: &str,
    file_name_hint: &str,
    auto_upload_to_stream: bool,
) -> anyhow::Result<(String, String)> {
    let base_trimmed = fp_base.trim_end_matches('/');
    let add_url = format!("{}/api/v1/file/add", base_trimmed);
    let mut payload = serde_json::json!({
        "key": fp_key,
        "id": gdrive_id,
        "isAutoUploadToStream": auto_upload_to_stream,
    });
    if !is_archive_filename(file_name_hint)
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert("genre".to_string(), serde_json::json!("tv"));
        if let Some(q) = parse_quality_from_filename(file_name_hint) {
            obj.insert("quality".to_string(), serde_json::json!(q));
        }
    }

    let resp = client
        .post(&add_url)
        .header("Accept", "application/json")
        .header("Content-Type", "application/json")
        .json(&payload)
        .send()
        .await?;

    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("FilePress /api/v1/file/add HTTP {}: {}", status, text);
    }

    let parsed: AddFileResp = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON FilePress /api/v1/file/add: {} ({})", e, text))?;
    if !parsed.status {
        let reason = [&parsed.error, &parsed.message, &parsed.status_text]
            .into_iter()
            .find(|s| !s.trim().is_empty())
            .cloned()
            .unwrap_or(text);
        anyhow::bail!("FilePress menolak /api/v1/file/add: {}", reason);
    }
    let data = parsed
        .data
        .ok_or_else(|| anyhow::anyhow!("FilePress tidak mengembalikan field `data` (_id)"))?;
    if data._id.trim().is_empty() {
        anyhow::bail!("FilePress mengembalikan `_id` kosong");
    }

    let id = data._id.trim().to_string();
    let url = format!("{}/file/{}", base_trimmed, id);
    Ok((id, url))
}
