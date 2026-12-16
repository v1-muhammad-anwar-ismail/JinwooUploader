use crate::config::{AppConfig, EmbedDomains, UploadSettings};
use crate::core::http::{HttpClients, send_with_upload_watchdog, should_skip_full_reupload};
use crate::core::multipart::build_streaming_multipart_body;
use indicatif::ProgressBar;
use serde::Deserialize;
use std::path::Path;
use std::time::Duration;

#[derive(Debug, Deserialize)]
struct ByseServerResp {
    status: i32,
    #[serde(default)]
    result: String,
}

#[derive(Debug, Deserialize)]
struct ByseUploadResp {
    status: i32,
    #[serde(default)]
    files: Vec<ByseFile>,
}

#[derive(Debug, Deserialize)]
struct ByseFile {
    #[serde(default)]
    filecode: String,
}

#[derive(Debug, Deserialize)]
struct ByseDomainResp {
    #[serde(default, alias = "embed_domain")]
    new_domain: String,
    #[serde(default)]
    status: i32,
}

pub async fn resolve_embed_base(
    clients: &HttpClients,
    api_key: &str,
    domains: &EmbedDomains,
) -> String {
    if !domains.byse.trim().is_empty() {
        return domains.byse.trim_end_matches('/').to_string();
    }
    if let Ok(resp) = clients
        .control
        .get(format!("https://api.byse.sx/get/domain?key={}", api_key))
        .send()
        .await
        && let Ok(parsed) = resp.json::<ByseDomainResp>().await
        && parsed.status == 200
        && !parsed.new_domain.is_empty()
    {
        let dom = parsed.new_domain.trim_end_matches('/');
        if dom.starts_with("http") {
            return format!("{}/e", dom);
        }
        return format!("https://{}/e", dom);
    }
    "https://bysewihe.com/e".to_string()
}

pub fn format_embed_url(base_or_url: &str, embed_base: &str) -> String {
    if base_or_url.contains("/e/") {
        return base_or_url.to_string();
    }
    let code = base_or_url
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(base_or_url);
    format!("{}/{}", embed_base.trim_end_matches('/'), code)
}

pub async fn upload_byse(
    clients: &HttpClients,
    cfg: &AppConfig,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<String> {
    let api_key = cfg
        .get_key("Byse")
        .ok_or_else(|| anyhow::anyhow!("API Key untuk Byse belum dikonfigurasi"))?;
    let api_base = cfg
        .get_key("ByseApiBase")
        .unwrap_or_else(|| "https://api.byse.sx".to_string());

    upload_byse_with_base(
        clients,
        &api_base,
        &api_key,
        &cfg.embed_domains,
        &cfg.upload_settings,
        file_path,
        file_name,
        file_size,
        pb,
    )
    .await
}

pub async fn upload_byse_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    domains: &EmbedDomains,
    settings: &UploadSettings,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<String> {
    let retries = settings.max_retries_per_chunk.max(1).min(5);
    let stall_timeout = Duration::from_secs(settings.stall_timeout_secs.max(30));
    let min_speed_bps = settings.min_upload_speed_kbps.saturating_mul(1024);
    let low_speed_window = Duration::from_secs(settings.low_speed_window_secs);

    let mut last_err = None;
    for attempt in 1..=retries {
        if let Some(bar) = pb {
            bar.set_position(0);
        }

        match try_upload_byse_once(
            clients,
            api_base,
            api_key,
            domains,
            file_path,
            file_name,
            file_size,
            pb,
            stall_timeout,
            min_speed_bps,
            low_speed_window,
        )
        .await
        {
            Ok(url) => return Ok(url),
            Err(e) => {
                let switch_now = should_skip_full_reupload(&e, pb, file_size);
                last_err = Some(e);
                if switch_now {
                    break;
                }
                if attempt < retries {
                    let wait = Duration::from_secs(2u64.pow(attempt.min(4)));
                    tokio::time::sleep(wait).await;
                }
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Upload Byse gagal")))
}

async fn try_upload_byse_once(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    domains: &EmbedDomains,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
    stall_timeout: Duration,
    min_speed_bps: u64,
    low_speed_window: Duration,
) -> anyhow::Result<String> {
    let server_url = format!(
        "{}/upload/server?key={}",
        api_base.trim_end_matches('/'),
        url::form_urlencoded::byte_serialize(api_key.as_bytes()).collect::<String>()
    );
    let server_resp: ByseServerResp = clients
        .control
        .get(&server_url)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;

    if server_resp.status != 200 || server_resp.result.is_empty() {
        anyhow::bail!("Byse server endpoint menolak request (status {})", server_resp.status);
    }

    let params = vec![("key".to_string(), api_key.to_string())];
    let (body, content_type, content_len) = build_streaming_multipart_body(
        file_path,
        "file",
        file_name,
        file_size,
        &params,
        pb.cloned(),
        stall_timeout,
    )
    .await?;

    let req = clients
        .upload
        .post(&server_resp.result)
        .header("Content-Type", content_type)
        .header("Content-Length", content_len.to_string())
        .body(body);

    let resp = send_with_upload_watchdog(
        req,
        content_len,
        pb,
        stall_timeout,
        min_speed_bps,
        low_speed_window,
    )
    .await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("Byse HTTP {}: {}", status, text);
    }

    let parsed: ByseUploadResp = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON Byse: {} (raw: {})", e, text))?;

    let code = parsed
        .files
        .first()
        .map(|f| f.filecode.trim().to_string())
        .filter(|c| !c.is_empty())
        .ok_or_else(|| anyhow::anyhow!("Byse tidak mengembalikan filecode (status {})", parsed.status))?;

    let embed_base = resolve_embed_base(clients, api_key, domains).await;
    Ok(format!("{}/{}", embed_base.trim_end_matches('/'), code))
}
