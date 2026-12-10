use crate::config::AppConfig;
use crate::core::http::HttpClients;
use crate::providers::gdrive::extract_file_id_from_url;
use crate::providers::is_server_outage_status;
use serde::Deserialize;

pub const DEFAULT_GDSHARE_BASE: &str = "https://gdshare.org";

#[derive(Debug, Deserialize)]
struct GDShareResp {
    #[serde(default)]
    status: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    data: Option<GDShareData>,
}

#[derive(Debug, Deserialize)]
struct GDShareData {
    #[serde(default)]
    slug: String,
    #[serde(default)]
    url: String,
}

pub fn derive_gdshare_base(cfg: &AppConfig) -> String {
    cfg.get_key("GDShareBaseUrl")
        .unwrap_or_else(|| DEFAULT_GDSHARE_BASE.to_string())
        .trim_end_matches('/')
        .to_string()
}

/// Shares a public Google Drive file via `POST https://gdshare.org/api/file`
/// without cookies or API keys, returning `https://gdshare.org/file/<slug>`.
pub async fn remote_from_gdrive(
    clients: &HttpClients,
    cfg: &AppConfig,
    gdrive_url: &str,
    file_name_override: Option<&str>,
) -> anyhow::Result<String> {
    let base = derive_gdshare_base(cfg);
    remote_from_gdrive_with_base(clients, &base, gdrive_url, file_name_override).await
}

pub async fn remote_from_gdrive_with_base(
    clients: &HttpClients,
    base_url: &str,
    gdrive_url: &str,
    file_name_override: Option<&str>,
) -> anyhow::Result<String> {
    let file_id = extract_file_id_from_url(gdrive_url)
        .ok_or_else(|| anyhow::anyhow!("Gagal mengekstrak File ID Google Drive dari: {}", gdrive_url))?;
    let base_trimmed = base_url.trim_end_matches('/');
    let endpoint = format!("{}/api/file", base_trimmed);

    let mut payload = serde_json::json!({ "file_id": file_id });
    if let Some(name) = file_name_override.map(str::trim).filter(|s| !s.is_empty())
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert("file_name".to_string(), serde_json::json!(name));
    }

    let resp = clients
        .stateless
        .post(&endpoint)
        .header("Accept", "application/json")
        .header("Content-Type", "application/json")
        .json(&payload)
        .send()
        .await?;

    let status = resp.status();
    let text = resp.text().await?;
    if is_server_outage_status(status) {
        anyhow::bail!("Server GDShare sedang gangguan/timeout (HTTP {})", status);
    }
    if !status.is_success() {
        anyhow::bail!("GDShare HTTP {}: {}", status, text);
    }

    let parsed: GDShareResp = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON GDShare: {} ({})", e, text))?;
    if !parsed.status.eq_ignore_ascii_case("ok") {
        let msg = if parsed.message.trim().is_empty() {
            text
        } else {
            parsed.message
        };
        anyhow::bail!("GDShare menolak request: {}", msg);
    }

    let data = parsed
        .data
        .ok_or_else(|| anyhow::anyhow!("GDShare tidak mengembalikan data link"))?;
    let raw_url = data.url.trim();
    if raw_url.starts_with("http://") || raw_url.starts_with("https://") {
        return Ok(raw_url.to_string());
    }
    let slug = data.slug.trim();
    if !slug.is_empty() {
        return Ok(format!("{}/file/{}", base_trimmed, slug));
    }
    anyhow::bail!("GDShare mengembalikan slug/url kosong")
}
