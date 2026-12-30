use crate::config::{AppConfig, EmbedDomains, UploadSettings};
use crate::core::http::{
    HttpClients, is_provider_switch_abort, run_future_with_upload_watchdog,
};
use crate::core::multipart::{ChunkProgressTracker, stream_bytes_with_tracker};
use bytes::Bytes;
use console::style;
use indicatif::ProgressBar;
use reqwest::Body;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{
    Mutex, OnceLock,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::task::JoinSet;

pub const BYSE_API_V2_BASE: &str = "https://api.byse.sx/v2";
pub const DEFAULT_BYSE_EMBED: &str = "https://byselapuix.com/e";
const DOMAIN_SYNC_TTL: Duration = Duration::from_secs(24 * 60 * 60);
const BYSE_PART_TIMEOUT: Duration = Duration::from_secs(10 * 60);
const BYSE_STATE_POLL_TIMEOUT: Duration = Duration::from_secs(180);

static DOMAIN_SYNC_CACHE: OnceLock<Mutex<HashMap<String, (Instant, String)>>> = OnceLock::new();

#[derive(Debug, Clone, Deserialize)]
pub struct ByseAccountDomain {
    #[serde(default)]
    pub domain: String,
    #[serde(default)]
    pub own: bool,
    #[serde(default)]
    pub previous_domain: Option<String>,
    #[serde(default)]
    pub watch_url: Option<String>,
    #[serde(default)]
    pub embed_url: String,
}

#[derive(Debug, Deserialize)]
struct ByseDataEnvelope<T> {
    data: Option<T>,
    error: Option<ByseApiError>,
}

#[derive(Debug, Deserialize)]
struct ByseApiError {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    field: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ByseStartUploadData {
    #[serde(default)]
    id: String,
    part_size: u64,
    #[serde(default)]
    parts: u64,
    #[serde(default = "default_parts_at_once")]
    parts_at_once: usize,
    part_url: String,
    state_url: String,
}

fn default_parts_at_once() -> usize {
    3
}

#[derive(Debug, Deserialize)]
struct ByseStateResp {
    #[serde(default)]
    state: String,
    #[serde(default)]
    file_code: Option<String>,
    #[serde(default)]
    error: Option<String>,
}

/// Normalizes configured `ByseApiBase` values so both `https://api.byse.sx`
/// and `https://api.byse.sx/v2` route cleanly to v2, while preserving local mock URLs.
pub fn normalize_byse_api_base(raw: &str) -> String {
    let trimmed = raw.trim().trim_end_matches('/');
    if trimmed.is_empty() {
        return BYSE_API_V2_BASE.to_string();
    }
    if trimmed.eq_ignore_ascii_case("https://api.byse.sx")
        || trimmed.eq_ignore_ascii_case("http://api.byse.sx")
    {
        return format!("{}/v2", trimmed);
    }
    trimmed.to_string()
}

fn extract_embed_base(dom: &ByseAccountDomain) -> Option<String> {
    let raw_embed = dom.embed_url.trim();
    if let Some(pos) = raw_embed.find("/e") {
        let candidate = raw_embed[..pos + 2].trim_end_matches('/');
        if candidate.starts_with("http") {
            return Some(candidate.to_string());
        }
    }
    let host = dom.domain.trim().trim_end_matches('/');
    if !host.is_empty() {
        if host.starts_with("http") {
            return Some(format!("{}/e", host));
        }
        return Some(format!("https://{}/e", host));
    }
    None
}

fn parse_byse_error(text: &str, status: reqwest::StatusCode) -> String {
    if let Ok(env) = serde_json::from_str::<ByseDataEnvelope<serde_json::Value>>(text)
        && let Some(err) = env.error
    {
        let mut msg = if err.code.is_empty() {
            err.message
        } else if err.message.is_empty() {
            err.code
        } else {
            format!("{}: {}", err.code, err.message)
        };
        if let Some(field) = err.field.as_deref().filter(|s| !s.is_empty()) {
            msg.push_str(&format!(" [field={}]", field));
        }
        return msg;
    }
    let preview: String = text.trim().chars().take(240).collect();
    if preview.is_empty() {
        format!("HTTP {}", status)
    } else {
        format!("HTTP {}: {}", status, preview)
    }
}

/// Fetches the account's current active link/embed domain from Byse API v2 (`GET /account/domain`).
pub async fn fetch_account_domain_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
) -> anyhow::Result<ByseAccountDomain> {
    let base = normalize_byse_api_base(api_base);
    let url = format!("{}/account/domain", base);
    let resp = clients
        .control
        .get(&url)
        .header("Authorization", format!("Bearer {}", api_key.trim()))
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!(
            "Byse v2 /account/domain gagal ({}): {}",
            status,
            parse_byse_error(&text, status)
        );
    }
    let env: ByseDataEnvelope<ByseAccountDomain> = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON /account/domain Byse: {} ({})", e, text))?;
    if let Some(err) = env.error {
        anyhow::bail!("Byse v2 /account/domain error: {} ({})", err.code, err.message);
    }
    env.data
        .ok_or_else(|| anyhow::anyhow!("Byse v2 /account/domain tidak mengembalikan data"))
}

/// Queries Byse `/v2/account/domain` at most once every 24h per `(api_base, api_key)` and
/// persists any rotated embed domain (e.g. `https://byselapuix.com/e`) to `cfg.embed_domains.byse`
/// and `config.json`.
pub async fn sync_byse_embed_domain(clients: &HttpClients, cfg: &mut AppConfig) -> Option<String> {
    let api_key = cfg.get_key("Byse")?;
    let api_base = cfg
        .get_key("ByseApiBase")
        .map(|b| normalize_byse_api_base(&b))
        .unwrap_or_else(|| BYSE_API_V2_BASE.to_string());
    let cache_key = format!("{}|{}", api_base, api_key);
    let cache = DOMAIN_SYNC_CACHE.get_or_init(|| Mutex::new(HashMap::new()));

    if let Ok(guard) = cache.lock()
        && let Some((ts, cached_base)) = guard.get(&cache_key)
        && ts.elapsed() < DOMAIN_SYNC_TTL
    {
        if !cfg
            .embed_domains
            .byse
            .trim_end_matches('/')
            .eq_ignore_ascii_case(cached_base)
        {
            cfg.embed_domains.byse = cached_base.clone();
            if let Some(path) = cfg.active_config_path() {
                let _ = cfg.save_to(&path);
            }
        }
        return Some(cached_base.clone());
    }

    let dom = fetch_account_domain_with_base(clients, &api_base, &api_key)
        .await
        .ok()?;
    let active_base = extract_embed_base(&dom)?;

    if let Ok(mut guard) = cache.lock() {
        guard.insert(cache_key, (Instant::now(), active_base.clone()));
    }

    let old_base = cfg.embed_domains.byse.trim().trim_end_matches('/').to_string();
    if !old_base.eq_ignore_ascii_case(&active_base) {
        cfg.embed_domains.byse = active_base.clone();
        if let Some(path) = cfg.active_config_path() {
            let _ = cfg.save_to(&path);
        }
        println!(
            "  {} Domain embed Byse diperbarui otomatis (API v2): {} -> {}",
            style("✓").green().bold(),
            style(&old_base).dim(),
            style(&active_base).green()
        );
    }

    Some(active_base)
}

pub async fn resolve_embed_base(
    clients: &HttpClients,
    api_key: &str,
    domains: &EmbedDomains,
) -> String {
    resolve_embed_base_with_base(clients, BYSE_API_V2_BASE, api_key, domains).await
}

pub async fn resolve_embed_base_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    domains: &EmbedDomains,
) -> String {
    if !domains.byse.trim().is_empty() {
        return domains.byse.trim_end_matches('/').to_string();
    }
    if let Ok(dom) = fetch_account_domain_with_base(clients, api_base, api_key).await
        && let Some(base) = extract_embed_base(&dom)
    {
        return base;
    }
    DEFAULT_BYSE_EMBED.to_string()
}

pub fn format_embed_url(base_or_url: &str, embed_base: &str) -> String {
    format_embed_url_with_previous(base_or_url, embed_base, None)
}

pub fn format_embed_url_with_previous(
    base_or_url: &str,
    embed_base: &str,
    previous_domain: Option<&str>,
) -> String {
    let trimmed = base_or_url.trim();
    if trimmed.contains("/e/") {
        if let Some(prev) = previous_domain.map(str::trim).filter(|s| !s.is_empty())
            && trimmed
                .to_ascii_lowercase()
                .contains(&format!("//{}/e/", prev.to_ascii_lowercase()))
        {
            let code = trimmed
                .trim_end_matches('/')
                .rsplit('/')
                .next()
                .unwrap_or(trimmed);
            return format!("{}/{}", embed_base.trim_end_matches('/'), code);
        }
        return trimmed.to_string();
    }
    let code = trimmed
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(trimmed);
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
        .map(|b| normalize_byse_api_base(&b))
        .unwrap_or_else(|| BYSE_API_V2_BASE.to_string());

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

#[allow(clippy::too_many_arguments)]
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
    let retries = settings.max_retries_per_chunk.clamp(1, 5);
    let stall_timeout = Duration::from_secs(settings.stall_timeout_secs.max(30));
    let min_speed_bps = settings.min_upload_speed_kbps.saturating_mul(1024);
    let low_speed_window = Duration::from_secs(settings.low_speed_window_secs);
    let normalized_base = normalize_byse_api_base(api_base);

    let mut last_err = None;
    for attempt in 1..=retries {
        if let Some(bar) = pb {
            bar.set_position(0);
        }

        match try_upload_byse_once(
            clients,
            &normalized_base,
            api_key,
            domains,
            settings,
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
                // Stop retrying at session level on client/auth/quota 4xx errors or 100%-sent single-part >= 1 MiB failures
                let non_retryable = e.downcast_ref::<ByseNonRetryableError>().is_some()
                    || is_provider_switch_abort(&e);
                last_err = Some(e);
                if non_retryable || attempt >= retries {
                    break;
                }
                let wait = Duration::from_secs(2u64.pow(attempt.min(4)));
                tokio::time::sleep(wait).await;
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Upload Byse gagal")))
}

#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct ByseNonRetryableError(String);

async fn start_upload_v2(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    file_name: &str,
    file_size: u64,
) -> anyhow::Result<ByseStartUploadData> {
    let url = format!("{}/uploads", api_base.trim_end_matches('/'));
    let resp = clients
        .control
        .post(&url)
        .header("Authorization", format!("Bearer {}", api_key.trim()))
        .json(&serde_json::json!({
            "file_name": file_name,
            "size_bytes": file_size,
        }))
        .send()
        .await?;

    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let msg = format!(
            "Byse v2 POST /uploads ditolak ({}): {}",
            status,
            parse_byse_error(&text, status)
        );
        if status.as_u16() == 429 || status.is_server_error() {
            anyhow::bail!("{}", msg);
        }
        return Err(anyhow::Error::new(ByseNonRetryableError(msg)));
    }

    let parsed: ByseDataEnvelope<ByseStartUploadData> = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON Byse /uploads: {} (raw: {})", e, text))?;
    if let Some(err) = parsed.error {
        return Err(anyhow::Error::new(ByseNonRetryableError(format!(
            "Byse /uploads error {}: {}",
            err.code, err.message
        ))));
    }
    let data = parsed
        .data
        .ok_or_else(|| anyhow::anyhow!("Byse /uploads tidak mengembalikan field `data`"))?;
    if data.part_size == 0 || data.part_url.trim().is_empty() || data.state_url.trim().is_empty() {
        anyhow::bail!(
            "Metadata Byse /uploads tidak lengkap (part_size={}, id={})",
            data.part_size,
            data.id
        );
    }
    Ok(data)
}

#[allow(clippy::too_many_arguments)]
async fn try_upload_byse_once(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    domains: &EmbedDomains,
    settings: &UploadSettings,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
    stall_timeout: Duration,
    min_speed_bps: u64,
    low_speed_window: Duration,
) -> anyhow::Result<String> {
    let upload = start_upload_v2(clients, api_base, api_key, file_name, file_size).await?;

    let total_parts = if file_size == 0 {
        0
    } else if upload.parts > 0 {
        upload.parts
    } else {
        file_size.div_ceil(upload.part_size)
    };
    let max_part_retries = settings.max_retries_per_chunk.clamp(2, 8);
    let concurrency = upload.parts_at_once.clamp(1, 3);

    if total_parts > 0 {
        let tracker = ChunkProgressTracker::new(pb.cloned(), 0, file_size);
        let confirmed_bytes = AtomicU64::new(0);
        let upload_fut = upload_byse_parts_concurrent(
            clients,
            &upload,
            file_path,
            file_size,
            total_parts,
            concurrency,
            max_part_retries,
            &tracker,
            &confirmed_bytes,
        );

        let early_code = run_future_with_upload_watchdog(
            upload_fut,
            file_size,
            pb,
            stall_timeout,
            min_speed_bps,
            low_speed_window,
        )
        .await?;

        if let Some(code) = early_code {
            let embed_base = resolve_embed_base_with_base(clients, api_base, api_key, domains).await;
            return Ok(format!("{}/{}", embed_base.trim_end_matches('/'), code));
        }
    }

    if let Some(bar) = pb {
        bar.set_position(file_size);
    }

    let file_code = poll_byse_upload_state(clients, &upload.state_url, api_base).await?;
    let embed_base = resolve_embed_base_with_base(clients, api_base, api_key, domains).await;
    Ok(format!("{}/{}", embed_base.trim_end_matches('/'), file_code))
}

#[allow(clippy::too_many_arguments)]
async fn upload_byse_parts_concurrent(
    clients: &HttpClients,
    upload: &ByseStartUploadData,
    file_path: &Path,
    file_size: u64,
    total_parts: u64,
    concurrency: usize,
    max_part_retries: u32,
    tracker: &ChunkProgressTracker,
    confirmed_bytes: &AtomicU64,
) -> anyhow::Result<Option<String>> {
    let mut next_part: u64 = 0;
    let mut join_set: JoinSet<anyhow::Result<(u64, usize, Option<String>)>> = JoinSet::new();

    loop {
        while next_part < total_parts && join_set.len() < concurrency {
            let part_num = next_part;
            next_part += 1;
            let start = part_num.saturating_mul(upload.part_size);
            let len = file_size.saturating_sub(start).min(upload.part_size) as usize;
            if len == 0 {
                continue;
            }
            let c = clients.clone();
            let p_url = upload.part_url.replace("{n}", &part_num.to_string());
            let s_url = upload.state_url.clone();
            let f_path = file_path.to_path_buf();
            let tr = tracker.clone();
            join_set.spawn(async move {
                upload_single_byse_part(
                    c,
                    p_url,
                    s_url,
                    f_path,
                    file_size,
                    total_parts,
                    part_num,
                    start,
                    len,
                    max_part_retries,
                    tr,
                )
                .await
            });
        }

        let Some(joined) = join_set.join_next().await else {
            break;
        };
        let (part_num, len, done_code) = joined
            .map_err(|je| anyhow::anyhow!("Task part upload Byse v2 terhenti: {}", je))??;
        let new_total = confirmed_bytes.fetch_add(len as u64, Ordering::SeqCst) + len as u64;
        tracker.finish_lane_and_set_base(part_num, new_total);
        if let Some(code) = done_code {
            join_set.abort_all();
            return Ok(Some(code));
        }
    }

    Ok(None)
}

#[allow(clippy::too_many_arguments)]
async fn upload_single_byse_part(
    clients: HttpClients,
    part_url: String,
    state_url: String,
    file_path: PathBuf,
    file_size: u64,
    total_parts: u64,
    part_num: u64,
    start: u64,
    len: usize,
    max_part_retries: u32,
    tracker: ChunkProgressTracker,
) -> anyhow::Result<(u64, usize, Option<String>)> {
    let mut file = tokio::fs::File::open(&file_path).await?;
    file.seek(std::io::SeekFrom::Start(start)).await?;
    let mut buf = vec![0u8; len];
    file.read_exact(&mut buf).await?;
    let part_bytes = Bytes::from(buf);

    let single_large_post = total_parts == 1 && file_size >= 1024 * 1024;
    let effective_retries = if single_large_post {
        1
    } else {
        max_part_retries.max(1)
    };
    let mut last_err: Option<anyhow::Error> = None;

    for attempt in 1..=effective_retries {
        tracker.set_lane_sent(part_num, 0);
        let body_stream =
            stream_bytes_with_tracker(part_bytes.clone(), part_num, tracker.clone(), 64 * 1024);

        let send_res = clients
            .upload
            .post(&part_url)
            .header("Content-Type", "application/octet-stream")
            .header("Content-Length", len.to_string())
            .timeout(BYSE_PART_TIMEOUT)
            .body(Body::wrap_stream(body_stream))
            .send()
            .await;

        match send_res {
            Ok(resp) => {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                if status.is_success() {
                    return Ok((part_num, len, None));
                }

                let code_u16 = status.as_u16();
                if matches!(code_u16, 400 | 404 | 409) {
                    if code_u16 == 409
                        && let Ok(st) = fetch_byse_state_once(&clients, &state_url).await
                    {
                        if st.state == "done"
                            && let Some(fc) = st.file_code.filter(|s| !s.trim().is_empty())
                        {
                            return Ok((part_num, len, Some(fc)));
                        }
                        if st.state == "failed" {
                            return Err(anyhow::Error::new(ByseNonRetryableError(format!(
                                "Byse upload part {} gagal ({}): {}",
                                part_num,
                                code_u16,
                                st.error.unwrap_or_else(|| "failed".to_string())
                            ))));
                        }
                    }
                    return Err(anyhow::Error::new(ByseNonRetryableError(format!(
                        "Byse part {} ditolak ({}): {}",
                        part_num,
                        status,
                        parse_byse_error(&text, status)
                    ))));
                }

                let msg = format!(
                    "Byse part {} HTTP {}: {}",
                    part_num,
                    status,
                    parse_byse_error(&text, status)
                );
                if single_large_post {
                    return Err(anyhow::Error::new(ByseNonRetryableError(msg)));
                }
                if code_u16 != 429 && !status.is_server_error() {
                    return Err(anyhow::Error::new(ByseNonRetryableError(msg)));
                }
                last_err = Some(anyhow::anyhow!("{}", msg));
            }
            Err(e) => {
                last_err = Some(anyhow::anyhow!("Byse part {} gagal kirim: {:#}", part_num, e));
                if single_large_post {
                    return Err(anyhow::Error::new(ByseNonRetryableError(
                        last_err.unwrap().to_string(),
                    )));
                }
            }
        }

        if attempt < effective_retries {
            let wait_secs = if part_url.contains("127.0.0.1") {
                0
            } else {
                2u64.pow(attempt.min(4))
            };
            if wait_secs > 0 {
                tokio::time::sleep(Duration::from_secs(wait_secs)).await;
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Byse part {} gagal dikirim", part_num)))
}

async fn fetch_byse_state_once(clients: &HttpClients, state_url: &str) -> anyhow::Result<ByseStateResp> {
    let resp = clients.control.get(state_url).send().await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!(
            "Byse state_url HTTP {}: {}",
            status,
            parse_byse_error(&text, status)
        );
    }
    if let Ok(env) = serde_json::from_str::<ByseDataEnvelope<ByseStateResp>>(&text)
        && let Some(data) = env.data
    {
        return Ok(data);
    }
    let direct: ByseStateResp = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse state Byse: {} (raw: {})", e, text))?;
    Ok(direct)
}

async fn poll_byse_upload_state(
    clients: &HttpClients,
    state_url: &str,
    api_base: &str,
) -> anyhow::Result<String> {
    let started = Instant::now();
    let poll_wait = if api_base.contains("127.0.0.1") || state_url.contains("127.0.0.1") {
        Duration::from_millis(25)
    } else {
        Duration::from_secs(2)
    };

    loop {
        match fetch_byse_state_once(clients, state_url).await {
            Ok(st) => {
                let state_low = st.state.trim().to_ascii_lowercase();
                if state_low == "done" {
                    let code = st
                        .file_code
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| {
                            anyhow::anyhow!("Byse state done tetapi file_code kosong")
                        })?;
                    return Ok(code.to_string());
                }
                if state_low == "failed" {
                    return Err(anyhow::Error::new(ByseNonRetryableError(format!(
                        "Byse menolak file setelah upload ({})",
                        st.error.unwrap_or_else(|| "failed".to_string())
                    ))));
                }
            }
            Err(e) => {
                if started.elapsed() >= BYSE_STATE_POLL_TIMEOUT {
                    return Err(e);
                }
            }
        }

        if started.elapsed() >= BYSE_STATE_POLL_TIMEOUT {
            anyhow::bail!("Timeout menunggu Byse state_url selesai");
        }
        tokio::time::sleep(poll_wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::TcpListener;

    async fn read_req(stream: &mut tokio::net::TcpStream) -> (String, String, Vec<u8>) {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        let mut hdr_end = None;
        loop {
            let n = stream.read(&mut tmp).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
            if hdr_end.is_none()
                && let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n")
            {
                hdr_end = Some(pos + 4);
                break;
            }
        }
        let header_end = hdr_end.unwrap_or(buf.len());
        let hdr_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
        let first_line = hdr_str.lines().next().unwrap_or("").to_string();
        let content_len = hdr_str
            .lines()
            .find_map(|l| {
                let (k, v) = l.split_once(':')?;
                if k.trim().eq_ignore_ascii_case("content-length") {
                    v.trim().parse::<usize>().ok()
                } else {
                    None
                }
            })
            .unwrap_or(0);
        while buf.len() < header_end + content_len {
            let n = stream.read(&mut tmp).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
        (first_line, hdr_str, buf[header_end..].to_vec())
    }

    fn http_json(status: &str, body: &str) -> Vec<u8> {
        format!(
            "HTTP/1.1 {}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
            status,
            body.len(),
            body
        )
        .into_bytes()
    }

    #[test]
    fn test_normalize_byse_api_base_and_extract_embed_domain() {
        assert_eq!(normalize_byse_api_base(""), "https://api.byse.sx/v2");
        assert_eq!(normalize_byse_api_base("https://api.byse.sx"), "https://api.byse.sx/v2");
        assert_eq!(normalize_byse_api_base("https://api.byse.sx/v2/"), "https://api.byse.sx/v2");
        assert_eq!(normalize_byse_api_base("http://127.0.0.1:9999/byse/"), "http://127.0.0.1:9999/byse");

        let dom = ByseAccountDomain {
            domain: "byselapuix.com".to_string(),
            own: false,
            previous_domain: Some("bysewihe.com".to_string()),
            watch_url: Some("https://byselapuix.com/d/{code}".to_string()),
            embed_url: "https://byselapuix.com/e/{code}".to_string(),
        };
        assert_eq!(extract_embed_base(&dom).as_deref(), Some("https://byselapuix.com/e"));
        assert_eq!(
            format_embed_url_with_previous(
                "https://bysewihe.com/e/dtv7vamzfdbf",
                "https://byselapuix.com/e",
                Some("bysewihe.com")
            ),
            "https://byselapuix.com/e/dtv7vamzfdbf"
        );
    }

    #[tokio::test]
    async fn test_byse_v2_multipart_retry_state_poll_and_domain_sync() {
        use std::sync::Arc;
        use std::sync::atomic::AtomicUsize;

        let dir = std::env::temp_dir().join(format!("jinwoo_byse_v2_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let file_path = dir.join("episode_v2.mp4");
        let payload = b"0123456789ABCDEFGH"; // 18 bytes -> part_size 10 -> 2 parts
        std::fs::write(&file_path, payload).unwrap();
        let cfg_path = dir.join("config.json");

        let part1_hits = Arc::new(AtomicUsize::new(0));
        let state_hits = Arc::new(AtomicUsize::new(0));
        let received_parts: Arc<Mutex<HashMap<u64, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{}", addr);

        let base_srv = base.clone();
        let p1_srv = Arc::clone(&part1_hits);
        let st_srv = Arc::clone(&state_hits);
        let parts_srv = Arc::clone(&received_parts);

        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let b = base_srv.clone();
                let p1 = Arc::clone(&p1_srv);
                let st = Arc::clone(&st_srv);
                let pts = Arc::clone(&parts_srv);
                tokio::spawn(async move {
                    let (first_line, headers, body) = read_req(&mut stream).await;
                    let hdr_low = headers.to_ascii_lowercase();
                    let resp = if first_line.starts_with("GET /account/domain") {
                        assert!(
                            hdr_low.contains("authorization: bearer v2_test_key"),
                            "Missing Bearer token: {}",
                            headers
                        );
                        http_json(
                            "200 OK",
                            r#"{"data":{"domain":"byselapuix.com","own":false,"previous_domain":"bysewihe.com","watch_url":"https://byselapuix.com/d/{code}","embed_url":"https://byselapuix.com/e/{code}"}}"#,
                        )
                    } else if first_line.starts_with("POST /uploads") {
                        assert!(hdr_low.contains("authorization: bearer v2_test_key"));
                        let body_s = String::from_utf8_lossy(&body);
                        assert!(body_s.contains("\"file_name\":\"episode_v2.mp4\""));
                        assert!(body_s.contains("\"size_bytes\":18"));
                        http_json(
                            "201 Created",
                            &format!(
                                r#"{{"data":{{"id":"up_v2_1","part_size":10,"parts":2,"parts_at_once":2,"part_url":"{}/up/part?u=up_v2_1&n={{n}}","state_url":"{}/up/state?u=up_v2_1","cancel_url":"{}/up/cancel?u=up_v2_1"}}}}"#,
                                b, b, b
                            ),
                        )
                    } else if first_line.starts_with("POST /up/part?u=up_v2_1&n=0") {
                        pts.lock().unwrap().insert(0, body);
                        http_json("200 OK", r#"{"ok":true}"#)
                    } else if first_line.starts_with("POST /up/part?u=up_v2_1&n=1") {
                        let attempt = p1.fetch_add(1, Ordering::SeqCst) + 1;
                        if attempt == 1 {
                            http_json("503 Service Unavailable", r#"{"error":{"code":"busy","message":"retry"}}"#)
                        } else {
                            pts.lock().unwrap().insert(1, body);
                            http_json("200 OK", r#"{"ok":true}"#)
                        }
                    } else if first_line.starts_with("GET /up/state?u=up_v2_1") {
                        let hit = st.fetch_add(1, Ordering::SeqCst) + 1;
                        if hit == 1 {
                            http_json("200 OK", r#"{"state":"receiving","parts":2,"received":[[0,1]]}"#)
                        } else {
                            http_json("200 OK", r#"{"state":"done","file_code":"V2MULTI99"}"#)
                        }
                    } else if first_line.starts_with("POST /bad400/uploads") {
                        http_json(
                            "422 Unprocessable Entity",
                            r#"{"error":{"code":"file_too_big","message":"too large"}}"#,
                        )
                    } else {
                        http_json("404 Not Found", r#"{}"#)
                    };
                    let _ = stream.write_all(&resp).await;
                });
            }
        });

        let mut cfg = AppConfig::default();
        cfg.embed_domains.byse = "https://bysewihe.com/e".to_string();
        cfg.save_to(&cfg_path).unwrap();
        cfg = AppConfig::load_from(&cfg_path).unwrap();
        cfg.upload_settings.force_ipv4 = false;
        cfg.set_key("Byse", "v2_test_key");
        cfg.set_key("ByseApiBase", &base);

        let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();

        // 1. Daily domain sync updates old `bysewihe.com` -> active `byselapuix.com` and persists to config.json
        let synced = sync_byse_embed_domain(&clients, &mut cfg).await;
        assert_eq!(synced.as_deref(), Some("https://byselapuix.com/e"));
        assert_eq!(cfg.embed_domains.byse, "https://byselapuix.com/e");
        let reloaded = AppConfig::load_from(&cfg_path).unwrap();
        assert_eq!(reloaded.embed_domains.byse, "https://byselapuix.com/e");

        // 2. Concurrent part upload retries part 1 once on 503, polls state until done, builds embed URL
        let embed_url = upload_byse(&clients, &cfg, &file_path, "episode_v2.mp4", 18, None)
            .await
            .unwrap();
        assert_eq!(embed_url, "https://byselapuix.com/e/V2MULTI99");
        assert_eq!(part1_hits.load(Ordering::SeqCst), 2);
        assert_eq!(state_hits.load(Ordering::SeqCst), 2);
        let guard = received_parts.lock().unwrap();
        assert_eq!(guard.get(&0).unwrap().as_slice(), b"0123456789");
        assert_eq!(guard.get(&1).unwrap().as_slice(), b"ABCDEFGH");

        // 3. Non-retryable 4xx on POST /uploads stops immediately
        let err = upload_byse_with_base(
            &clients,
            &format!("{}/bad400", base),
            "v2_test_key",
            &cfg.embed_domains,
            &cfg.upload_settings,
            &file_path,
            "episode_v2.mp4",
            18,
            None,
        )
        .await
        .unwrap_err();
        assert!(err.to_string().contains("file_too_big"), "got: {}", err);

        srv.abort();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
