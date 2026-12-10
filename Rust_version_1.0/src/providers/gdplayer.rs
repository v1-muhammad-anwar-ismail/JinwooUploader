use crate::config::AppConfig;
use crate::core::http::HttpClients;
use crate::providers::gdrive::extract_file_id_from_url;
use crate::providers::is_server_outage_status;
use regex::Regex;
use serde_json::Value;

pub const DEFAULT_GDPLAYER_BASE: &str = "https://gdplayer.vip";

pub fn derive_gdplayer_base(cfg: &AppConfig) -> String {
    if let Some(ov) = cfg.get_key("GDPlayerBaseUrl") {
        return ov.trim_end_matches('/').to_string();
    }
    let configured = cfg.embed_domains.gdplayer.trim();
    if !configured.is_empty() {
        return configured.trim_end_matches('/').to_string();
    }
    DEFAULT_GDPLAYER_BASE.to_string()
}

/// Calls GDPlayer (`POST https://gdplayer.vip/api/video`) as the ultimate emergency
/// fallback using a Google Drive URL/ID, returning an embeddable FHD player URL.
pub async fn remote_from_gdrive(
    clients: &HttpClients,
    cfg: &AppConfig,
    gdrive_url: &str,
) -> anyhow::Result<String> {
    let base = derive_gdplayer_base(cfg);
    let domains = cfg.get_key("GDPlayerDomains");
    let ad_url = cfg.get_key("GDPlayerAdUrl");
    remote_from_gdrive_with_base(
        clients,
        &base,
        gdrive_url,
        domains.as_deref(),
        ad_url.as_deref(),
    )
    .await
}

pub async fn remote_from_gdrive_with_base(
    clients: &HttpClients,
    base_url: &str,
    gdrive_url: &str,
    domains: Option<&str>,
    ad_url: Option<&str>,
) -> anyhow::Result<String> {
    let file_id = extract_file_id_from_url(gdrive_url)
        .ok_or_else(|| anyhow::anyhow!("Gagal mengekstrak File ID Google Drive dari: {}", gdrive_url))?;
    let base_trimmed = base_url.trim_end_matches('/');
    let endpoint = format!("{}/api/video", base_trimmed);

    let mut json_payload = serde_json::json!({ "file_id": file_id });
    if let Some(dom) = domains.map(str::trim).filter(|s| !s.is_empty())
        && let Some(obj) = json_payload.as_object_mut()
    {
        obj.insert("domains".to_string(), serde_json::json!(dom));
    }
    if let Some(ad) = ad_url.map(str::trim).filter(|s| !s.is_empty())
        && let Some(obj) = json_payload.as_object_mut()
    {
        obj.insert("ad_url".to_string(), serde_json::json!(ad));
    }

    let resp = clients
        .stateless
        .post(&endpoint)
        .header("Accept", "application/json")
        .header("Content-Type", "application/json")
        .json(&json_payload)
        .send()
        .await?;

    let mut status = resp.status();
    let mut text = resp.text().await?;

    // Retry once as application/x-www-form-urlencoded if endpoint rejects JSON body
    if status.as_u16() == 400 || status.as_u16() == 415 || status.as_u16() == 422 {
        let low = text.to_ascii_lowercase();
        if low.contains("file_id") || low.contains("form") || status.as_u16() == 415 {
            let mut form_params = vec![("file_id", file_id.as_str())];
            if let Some(dom) = domains.map(str::trim).filter(|s| !s.is_empty()) {
                form_params.push(("domains", dom));
            }
            if let Some(ad) = ad_url.map(str::trim).filter(|s| !s.is_empty()) {
                form_params.push(("ad_url", ad));
            }
            let retry_resp = clients
                .stateless
                .post(&endpoint)
                .header("Accept", "application/json")
                .form(&form_params)
                .send()
                .await?;
            status = retry_resp.status();
            text = retry_resp.text().await?;
        }
    }

    if is_server_outage_status(status) {
        anyhow::bail!("Server GDPlayer sedang gangguan/timeout (HTTP {})", status);
    }
    if !status.is_success() {
        anyhow::bail!("GDPlayer HTTP {}: {}", status, text);
    }

    parse_gdplayer_response(&text, base_trimmed)
}

pub fn parse_gdplayer_response(raw_text: &str, base_url: &str) -> anyhow::Result<String> {
    let val: Value = serde_json::from_str(raw_text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON GDPlayer: {} ({})", e, raw_text))?;

    if let Some(ok) = val.get("success").and_then(|v| v.as_bool())
        && !ok
    {
        let msg = extract_error_msg(&val, raw_text);
        anyhow::bail!("GDPlayer menolak request: {}", msg);
    }
    if let Some(st) = val.get("status") {
        let rejected = match st {
            Value::Bool(b) => !*b,
            Value::String(s) => {
                let low = s.trim().to_ascii_lowercase();
                low == "error" || low == "fail" || low == "failed" || low == "false"
            }
            Value::Number(n) => n.as_i64().is_some_and(|code| code >= 400 || code == 0),
            _ => false,
        };
        if rejected {
            let msg = extract_error_msg(&val, raw_text);
            anyhow::bail!("GDPlayer menolak request: {}", msg);
        }
    }

    let candidates = [val.get("data"), Some(&val)];
    for container in candidates.into_iter().flatten() {
        for key in ["embed_url", "embedUrl", "player_url", "url", "link"] {
            if let Some(s) = container.get(key).and_then(|v| v.as_str()) {
                let trimmed = s.trim();
                if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                    return Ok(trimmed.to_string());
                }
            }
        }
        for key in ["embed", "embed_code", "iframe"] {
            if let Some(s) = container.get(key).and_then(|v| v.as_str()) {
                if let Some(src) = extract_iframe_src(s) {
                    return Ok(src);
                }
                let trimmed = s.trim();
                if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                    return Ok(trimmed.to_string());
                }
            }
        }
        if let Some(slug) = container.get("slug").and_then(|v| v.as_str()) {
            let trimmed = slug.trim().trim_matches('/');
            if !trimmed.is_empty() {
                if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
                    return Ok(trimmed.to_string());
                }
                return Ok(format!("{}/embed/{}", base_url.trim_end_matches('/'), trimmed));
            }
        }
    }

    anyhow::bail!("GDPlayer tidak mengembalikan URL embed/slug ({})", raw_text)
}

fn extract_error_msg(val: &Value, raw_fallback: &str) -> String {
    for key in ["message", "error", "msg"] {
        if let Some(s) = val.get(key).and_then(|v| v.as_str())
            && !s.trim().is_empty()
        {
            return s.trim().to_string();
        }
    }
    raw_fallback.to_string()
}

fn extract_iframe_src(html: &str) -> Option<String> {
    let re = Regex::new(r#"(?i)src\s*=\s*["'](https?://[^"'\s>]+)["']"#).ok()?;
    re.captures(html)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().trim().to_string())
}

