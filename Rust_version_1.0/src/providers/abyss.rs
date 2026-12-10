use crate::config::AppConfig;
use crate::core::http::{HttpClients, send_with_stall_watchdog};
use crate::core::multipart::build_streaming_multipart_body;
use crate::providers::gdrive::extract_file_id_from_url;
use indicatif::ProgressBar;
use regex::Regex;
use serde::Deserialize;
use std::path::Path;
use std::time::Duration;

const DEFAULT_HYDRAX_API_BASE: &str = "https://api.hydrax.net";

#[derive(Debug, Deserialize)]
struct HydraxUploadResp {
    #[serde(default)]
    status: bool,
    #[serde(default)]
    slug: String,
    #[serde(default)]
    msg: String,
}

#[derive(Debug, Deserialize)]
struct HydraxRemoteResp {
    #[serde(default)]
    status: bool,
    #[serde(default)]
    slug: String,
    #[serde(default)]
    #[allow(dead_code)]
    status_video: String,
    #[serde(default)]
    msg: String,
}

pub fn format_player_url(slug_or_url: &str, embed_base: &str) -> String {
    if slug_or_url.starts_with("http") && slug_or_url.contains("abyssplayer.com/") {
        return slug_or_url.to_string();
    }
    let slug = slug_or_url
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(slug_or_url);
    format!("{}/{}", embed_base.trim_end_matches('/'), slug)
}

/// Official direct upload to Abyss / Hydrax (`POST http://up.hydrax.net/{api_key}`).
/// Used as a reliable fallback when dashboard Remote Drive session cookie is missing or fails.
pub async fn upload_abyss_direct(
    clients: &HttpClients,
    cfg: &AppConfig,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<String> {
    let api_key = cfg
        .get_key("Hydrax")
        .or_else(|| cfg.get_key("Abyss"))
        .ok_or_else(|| anyhow::anyhow!("API Key Hydrax/Abyss belum dikonfigurasi"))?;

    let upload_url = format!("http://up.hydrax.net/{}", api_key);
    let stall_timeout = Duration::from_secs(cfg.upload_settings.stall_timeout_secs.max(30));

    let (body, content_type, content_len) = build_streaming_multipart_body(
        file_path,
        "file",
        file_name,
        file_size,
        &[],
        pb.cloned(),
        stall_timeout,
    )
    .await?;

    let req = clients
        .upload
        .post(&upload_url)
        .header("Content-Type", content_type)
        .header("Content-Length", content_len.to_string())
        .body(body);

    let resp = send_with_stall_watchdog(req, content_len, pb, stall_timeout).await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("Hydrax/Abyss HTTP {}: {}", status, text);
    }

    let parsed: HydraxUploadResp = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON Hydrax/Abyss: {} (raw: {})", e, text))?;
    if !parsed.status || parsed.slug.is_empty() {
        anyhow::bail!("Upload ditolak Hydrax/Abyss: {} ({})", parsed.msg, text);
    }

    Ok(format_player_url(&parsed.slug, &cfg.embed_domains.abyss))
}

/// Official Abyss/Hydrax Remote Drive API:
/// `GET https://api.hydrax.net/{api_key}/drive/{Google-Drive-Id}`
/// Returns `{ "status": true, "slug": "...", "status_video": "Ready" }` and formats
/// `https://player.abyssplayer.com/{slug}`.
/// Also falls back to custom `AbyssRemoteEndpoint` + cookie only if no `Hydrax`/`Abyss` API key is set.
pub async fn remote_drive_via_dashboard(
    clients: &HttpClients,
    cfg: &AppConfig,
    gdrive_url: &str,
) -> anyhow::Result<String> {
    if let Some(api_key) = cfg.get_key("Hydrax").or_else(|| cfg.get_key("Abyss")) {
        return remote_drive_with_base(
            clients,
            DEFAULT_HYDRAX_API_BASE,
            &api_key,
            &cfg.embed_domains.abyss,
            gdrive_url,
        )
        .await;
    }

    let cookie = cfg.web_sessions.abyss_cookie.trim();
    if let Some(endpoint) = cfg.get_key("AbyssRemoteEndpoint")
        && !cookie.is_empty()
    {
        let resp = clients
            .control
            .post(&endpoint)
            .header("Cookie", cookie)
            .header("Referer", "https://abyss.to/dashboard/upload")
            .form(&[("links", gdrive_url), ("url", gdrive_url)])
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await?;
        if !status.is_success() {
            anyhow::bail!("Abyss Remote Drive gagal (HTTP {}): {}", status, text);
        }

        if let Some(slug) = extract_slug_from_response(&text) {
            return Ok(format_player_url(&slug, &cfg.embed_domains.abyss));
        }
        anyhow::bail!("Gagal mengekstrak slug Abyss dari respon Remote Drive: {}", text);
    }

    anyhow::bail!("API Key `Hydrax` (untuk Abyss Remote Drive `api.hydrax.net`) belum dikonfigurasi.")
}

pub async fn remote_drive_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    embed_base: &str,
    gdrive_url: &str,
) -> anyhow::Result<String> {
    let drive_id = extract_file_id_from_url(gdrive_url).ok_or_else(|| {
        anyhow::anyhow!("Gagal mengekstrak Google-Drive-Id dari URL: {}", gdrive_url)
    })?;

    let req_url = format!(
        "{}/{}/drive/{}",
        api_base.trim_end_matches('/'),
        api_key.trim(),
        drive_id
    );

    let resp = clients.control.get(&req_url).send().await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("Abyss/Hydrax Remote Drive HTTP {}: {}", status, text);
    }

    let parsed: HydraxRemoteResp = serde_json::from_str(&text).map_err(|e| {
        anyhow::anyhow!("Gagal parse JSON Abyss/Hydrax Remote Drive: {} (raw: {})", e, text)
    })?;

    if !parsed.status || parsed.slug.trim().is_empty() {
        anyhow::bail!(
            "Abyss/Hydrax Remote Drive ditolak: {} (raw: {})",
            parsed.msg,
            text
        );
    }

    Ok(format_player_url(parsed.slug.trim(), embed_base))
}

fn extract_slug_from_response(text: &str) -> Option<String> {
    if let Ok(v) = serde_json::from_str::<serde_json::Value>(text) {
        for key in ["slug", "id", "code"] {
            if let Some(s) = v.get(key).and_then(|x| x.as_str())
                && !s.is_empty()
            {
                return Some(s.to_string());
            }
        }
    }
    let re = Regex::new(r"abyssplayer\.com/([A-Za-z0-9_-]+)").ok()?;
    re.captures(text)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_string())
}
