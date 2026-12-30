use crate::config::{AppConfig, EmbedDomains, UploadSettings};
use crate::core::http::{HttpClients, run_future_with_upload_watchdog};
use crate::core::multipart::{ChunkProgressTracker, stream_bytes_with_tracker};
use crate::core::state::ResumableUploadState;
use crate::providers::mirrored::{MirrorHostEntry, MirrorHostStatus};
use crate::providers::{byse, is_server_outage_status, vidara, voe};
use bytes::Bytes;
use chrono::{DateTime, Datelike, FixedOffset, Timelike};
use console::style;
use indicatif::{ProgressBar, ProgressStyle};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::task::JoinSet;
use uuid::Uuid;

pub const DEFAULT_MUX_API_BASE: &str = "https://api.mirroruploadx.com";
pub const MUX_MAX_BYTES: u64 = 5_368_709_120; // 5 GiB
pub const MUX_MIRRORED_MAX_BYTES: u64 = 1_073_741_824; // 1 GiB
pub const MUX_ZINCDRIVE_MAX_BYTES: u64 = 4_294_967_296; // 4 GiB
const MUX_UPLOAD_LANES: usize = 3;
const MUX_CHUNK_TIMEOUT: Duration = Duration::from_secs(10 * 60);

#[derive(Debug, thiserror::Error)]
#[error("MirrorUploadX tidak tersedia / batas tercapai ({code}): {message}")]
pub struct MuxFailoverError {
    pub code: String,
    pub message: String,
    pub is_quota: bool,
    pub is_auth: bool,
}

pub fn is_mux_failover_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<MuxFailoverError>().is_some()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MuxRole {
    Mp4,
    Mkv,
    Batch,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MuxDashboardFile {
    pub id: String,
    pub name: String,
    #[serde(default)]
    pub size_bytes: u64,
    #[serde(default)]
    pub mime_type: String,
    #[serde(default)]
    pub created_at: String,
    #[serde(default)]
    pub job_status: String,
    #[serde(default)]
    pub share_slug: Option<String>,
    #[serde(default)]
    pub mirror_count: u64,
    #[serde(default)]
    pub mirror_total: u64,
}

#[derive(Debug, Clone)]
pub struct MuxDashboardTopEntry {
    pub account_name: String,
    pub api_key: String,
    pub file: MuxDashboardFile,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FilesListData {
    #[serde(default)]
    items: Vec<MuxDashboardFile>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MuxQuotaLimits {
    #[serde(default)]
    pub max_file_bytes: u64,
    #[serde(default)]
    pub max_daily_files: u64,
    #[serde(default)]
    pub max_concurrent_uploads: u64,
    #[serde(default)]
    pub max_mirrors_per_file: u64,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MuxQuotaUsage {
    #[serde(default)]
    pub files_today: u64,
    #[serde(default)]
    pub active_uploads: u64,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MuxQuotaRemaining {
    #[serde(default)]
    pub files_today: u64,
    #[serde(default)]
    pub concurrent_uploads: u64,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct MuxUploadQuotaData {
    #[serde(default)]
    pub limits: MuxQuotaLimits,
    #[serde(default)]
    pub usage: MuxQuotaUsage,
    #[serde(default)]
    pub remaining: MuxQuotaRemaining,
    #[serde(default)]
    pub next_file_slot_at: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileMirrorsData {
    #[serde(default)]
    file_id: String,
    #[serde(default)]
    job_status: String,
    #[serde(default)]
    share_slug: Option<String>,
    #[serde(default)]
    mirrors: Vec<FileMirrorEntry>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct FileMirrorEntry {
    #[serde(default)]
    provider_slug: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MuxUploadResult {
    pub file_id: String,
    pub upload_job_id: String,
    pub share_url: String,
    pub job_status: String,
    pub hosts: HashMap<String, MirrorHostEntry>,
    pub mirrored_to_url: Option<String>,
    pub api_base: String,
    pub api_key: String,
}

#[derive(Debug, Deserialize)]
struct MuxEnvelope<T> {
    #[serde(default)]
    success: bool,
    #[serde(default)]
    data: Option<T>,
    #[serde(default)]
    error: Option<MuxApiErrorBody>,
}

#[derive(Debug, Deserialize)]
struct MuxApiErrorBody {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
    #[serde(default)]
    retryable: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SessionStatusData {
    #[serde(default)]
    session_id: String,
    #[serde(default)]
    chunk_size: u64,
    #[serde(default)]
    uploaded_bytes: u64,
    #[serde(default)]
    declared_size: u64,
    #[serde(default)]
    max_chunks_ahead: Option<u64>,
    #[serde(default)]
    received_ahead: Vec<u64>,
    #[serde(default)]
    status: String,
    #[allow(dead_code)]
    #[serde(default)]
    expires_at: Option<String>,
    #[serde(default)]
    file_id: Option<String>,
    #[allow(dead_code)]
    #[serde(default)]
    finalizable: bool,
    #[serde(default)]
    distribution: Option<DistributionStartData>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DistributionStartData {
    #[serde(default)]
    started: Option<bool>,
    #[serde(default)]
    upload_job_id: Option<String>,
    #[serde(default)]
    share_slug: Option<String>,
    #[serde(default)]
    error: Option<DistributionStartError>,
}

#[derive(Debug, Clone, Deserialize)]
struct DistributionStartError {
    #[serde(default)]
    code: String,
    #[serde(default)]
    message: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MirrorTasksJobData {
    #[allow(dead_code)]
    #[serde(default)]
    upload_job_id: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    terminal: bool,
    #[serde(default)]
    share_slug: Option<String>,
    #[serde(default)]
    share_url: Option<String>,
    #[serde(default)]
    tasks: Vec<MirrorTaskItem>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct MirrorTaskItem {
    #[serde(default)]
    provider_slug: String,
    #[allow(dead_code)]
    #[serde(default)]
    provider: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    attempts: u32,
    #[serde(default)]
    mirror_url: Option<String>,
    #[serde(default)]
    error_code: Option<String>,
    #[serde(default)]
    error_message: Option<String>,
}

pub fn derive_mux_api_base(cfg: &AppConfig) -> String {
    cfg.get_key("MirrorUploadXApiBase")
        .unwrap_or_else(|| DEFAULT_MUX_API_BASE.to_string())
        .trim_end_matches('/')
        .to_string()
}

pub fn derive_mux_site_base(api_base: &str) -> String {
    let trimmed = api_base.trim_end_matches('/');
    if let Some(rest) = trimmed.strip_prefix("https://api.") {
        return format!("https://{}", rest);
    }
    if let Some(rest) = trimmed.strip_prefix("http://api.") {
        return format!("http://{}", rest);
    }
    trimmed.to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MuxKeyEntry {
    pub name: String,
    pub api_key: String,
    pub is_backup: bool,
}

fn push_mux_key_parts(
    entries: &mut Vec<MuxKeyEntry>,
    name: &str,
    raw: &str,
    is_backup: bool,
) {
    for part in raw.split(',') {
        let t = part.trim();
        if !t.is_empty() && !entries.iter().any(|e| e.api_key == t) {
            entries.push(MuxKeyEntry {
                name: name.to_string(),
                api_key: t.to_string(),
                is_backup,
            });
        }
    }
}

fn trailing_account_number(name: &str) -> Option<u64> {
    let trimmed = name.trim();
    let digit_start = trimmed
        .char_indices()
        .rev()
        .take_while(|&(_, c)| c.is_ascii_digit())
        .last()
        .map(|(idx, _)| idx)?;
    trimmed[digit_start..].parse::<u64>().ok()
}

/// Discovers all configured MirrorUploadX account keys in priority order:
/// 1. `MirrorUploadX` (`is_backup = false`)
/// 2. `MirrorUploadXBackup` (`is_backup = true`)
/// 3. Any additional dynamic backup keys in `config.json` (e.g. `MirrorUploaderXBackup_3`,
///    `MirrorUploadXBackup_2`, etc.) ordered by account number then naturally (`is_backup = true`).
pub fn derive_mux_key_entries(cfg: &AppConfig) -> Vec<MuxKeyEntry> {
    let mut entries: Vec<MuxKeyEntry> = Vec::new();
    for (key_name, is_backup) in [("MirrorUploadX", false), ("MirrorUploadXBackup", true)] {
        if let Some(raw) = cfg.get_key(key_name) {
            push_mux_key_parts(&mut entries, key_name, &raw, is_backup);
        }
    }

    let mut extras: Vec<(&String, &String)> = cfg
        .api_keys
        .iter()
        .filter(|(k, v)| {
            !k.eq_ignore_ascii_case("MirrorUploadX")
                && !k.eq_ignore_ascii_case("MirrorUploadXBackup")
                && AppConfig::is_mux_account_entry(k, v)
        })
        .collect();
    extras.sort_by(|a, b| {
        let num_a = trailing_account_number(a.0).unwrap_or(u64::MAX);
        let num_b = trailing_account_number(b.0).unwrap_or(u64::MAX);
        num_a
            .cmp(&num_b)
            .then_with(|| crate::orchestrator::natural_str_cmp(a.0, b.0))
    });
    for (k, v) in extras {
        push_mux_key_parts(&mut entries, k, v, true);
    }
    entries
}

pub fn derive_mux_keys(cfg: &AppConfig) -> Vec<String> {
    derive_mux_key_entries(cfg)
        .into_iter()
        .map(|e| e.api_key)
        .collect()
}

pub fn derive_mux_keys_labeled(cfg: &AppConfig) -> Vec<(String, bool)> {
    derive_mux_key_entries(cfg)
        .into_iter()
        .map(|e| (e.api_key, e.is_backup))
        .collect()
}

pub fn mime_for_filename(name: &str) -> Option<&'static str> {
    let ext = Path::new(name)
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())?;
    match ext.as_str() {
        "mp4" => Some("video/mp4"),
        "mkv" => Some("video/x-matroska"),
        "webm" => Some("video/webm"),
        "avi" => Some("video/x-msvideo"),
        "mov" => Some("video/quicktime"),
        "rar" => Some("application/vnd.rar"),
        "zip" => Some("application/zip"),
        "7z" => Some("application/x-7z-compressed"),
        "tar" => Some("application/x-tar"),
        "gz" => Some("application/gzip"),
        _ => None,
    }
}

pub fn provider_slugs_for_role(role: MuxRole, file_size: u64) -> Vec<&'static str> {
    let mut slugs = match role {
        MuxRole::Mp4 => vec![
            "byse-sx",
            "vidara",
            "streamorigin",
            "earnvids",
            "voe-sx",
            "google-drive",
            "freedl",
            "megaup",
            "pixeldrain",
            "dropcube",
            "odinfile",
            "uploadg",
            "filester",
        ],
        MuxRole::Mkv => vec![
            "vidara",
            "streamorigin",
            "byse-sx",
            "earnvids",
            "voe-sx",
            "google-drive",
            "freedl",
            "megaup",
            "pixeldrain",
            "dropcube",
            "odinfile",
            "uploadg",
            "filester",
        ],
        MuxRole::Batch => {
            let mut batch = vec![
                "google-drive",
                "freedl",
                "megaup",
                "pixeldrain",
                "dropcube",
                "odinfile",
                "uploadg",
                "filester",
            ];
            if file_size <= MUX_ZINCDRIVE_MAX_BYTES {
                batch.push("zincdrive");
            }
            batch
        }
    };

    if file_size <= MUX_MIRRORED_MAX_BYTES {
        slugs.push("mirroredto");
    }
    slugs
}

/// Returns provider slugs tailored per MirrorUploadX account:
/// - Primary (`is_backup = false`): keeps full host list including `dropcube`, `filester`, `megaup`.
/// - Backup (`is_backup = true`): omits `dropcube`, `filester`, and `megaup` since those are not configured/connected on backup.
pub fn provider_slugs_for_account(role: MuxRole, file_size: u64, is_backup: bool) -> Vec<&'static str> {
    let mut slugs = provider_slugs_for_role(role, file_size);
    if is_backup {
        slugs.retain(|s| !matches!(*s, "dropcube" | "filester" | "megaup"));
    }
    slugs
}

pub fn normalize_mux_slug(slug: &str) -> String {
    let low = slug.trim().to_ascii_lowercase();
    match low.as_str() {
        "byse-sx" | "byse" => "byse".to_string(),
        "vidara" | "vidaraso" => "vidara".to_string(),
        "streamorigin" | "stream origin" => "streamorigin".to_string(),
        "uqload" => "uqload".to_string(),
        "earnvids" | "vidhide" => "earnvids".to_string(),
        "voe-sx" | "voesx" | "voe" => "voe".to_string(),
        "google-drive" | "googledrive" => "googledrive".to_string(),
        "mirroredto" | "mirrored.to" => "mirroredto".to_string(),
        _ => low,
    }
}

pub fn format_streamorigin_embed_url(url_or_code: &str, domains: &EmbedDomains) -> String {
    let trimmed = url_or_code.trim();
    if trimmed.contains("/e/") {
        return trimmed.to_string();
    }
    let code = trimmed
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(trimmed);
    format!("{}/{}", domains.streamorigin.trim_end_matches('/'), code)
}

pub fn format_uqload_embed_url(url_or_code: &str, domains: &EmbedDomains) -> String {
    let trimmed = url_or_code.trim();
    if trimmed.contains("/embed-") && trimmed.ends_with(".html") {
        return trimmed.to_string();
    }
    let last_seg = trimmed
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(trimmed);
    let clean_code = last_seg
        .strip_suffix(".html")
        .unwrap_or(last_seg)
        .strip_prefix("embed-")
        .unwrap_or(last_seg.strip_suffix(".html").unwrap_or(last_seg));
    let base = domains.uqload.trim_end_matches('/');
    if base.ends_with("/embed-") {
        format!("{}{}.html", base, clean_code)
    } else {
        format!("{}/embed-{}.html", base, clean_code)
    }
}

pub fn format_earnvids_embed_url(url_or_code: &str, domains: &EmbedDomains) -> String {
    let trimmed = url_or_code.trim();
    if trimmed.contains("/embed/") {
        return trimmed.to_string();
    }
    let last_seg = trimmed
        .trim_end_matches('/')
        .rsplit('/')
        .next()
        .unwrap_or(trimmed);
    let code = last_seg.strip_suffix(".html").unwrap_or(last_seg);
    format!("{}/{}", domains.earnvids.trim_end_matches('/'), code)
}

pub fn format_video_embed_url(provider: &str, url_or_code: &str, domains: &EmbedDomains) -> String {
    match provider.to_ascii_lowercase().as_str() {
        "byse" => byse::format_embed_url(url_or_code, &domains.byse),
        "vidara" => vidara::format_embed_url(url_or_code, domains),
        "streamorigin" => format_streamorigin_embed_url(url_or_code, domains),
        "uqload" => format_uqload_embed_url(url_or_code, domains),
        "earnvids" => format_earnvids_embed_url(url_or_code, domains),
        "voe" => voe::format_embed_url(url_or_code, domains),
        _ => url_or_code.trim().to_string(),
    }
}

pub async fn upload_and_mirror(
    clients: &HttpClients,
    cfg: &AppConfig,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    role: MuxRole,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<MuxUploadResult> {
    let mut tried = HashSet::new();
    upload_and_mirror_with_tracking(
        clients,
        cfg,
        file_path,
        file_name,
        file_size,
        role,
        pb,
        &mut tried,
        &[],
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn upload_and_mirror_with_tracking(
    clients: &HttpClients,
    cfg: &AppConfig,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    role: MuxRole,
    pb: Option<&ProgressBar>,
    tried_keys: &mut HashSet<String>,
    extra_entries: &[MuxKeyEntry],
) -> anyhow::Result<MuxUploadResult> {
    let mut all_entries = derive_mux_key_entries(cfg);
    for extra in extra_entries {
        if !extra.api_key.trim().is_empty()
            && !all_entries.iter().any(|e| e.api_key == extra.api_key)
        {
            all_entries.push(extra.clone());
        }
    }
    if all_entries.is_empty() {
        return Err(anyhow::Error::new(MuxFailoverError {
            code: "NO_API_KEY".to_string(),
            message: "API Key `MirrorUploadX` belum dikonfigurasi".to_string(),
            is_quota: false,
            is_auth: true,
        }));
    }
    let entries: Vec<MuxKeyEntry> = all_entries
        .into_iter()
        .filter(|e| !tried_keys.contains(&e.api_key))
        .collect();
    if entries.is_empty() {
        return Err(anyhow::Error::new(MuxFailoverError {
            code: "ALL_KEYS_EXHAUSTED".to_string(),
            message: "Semua akun MirrorUploadX yang terpasang sudah habis kuota / ditolak".to_string(),
            is_quota: true,
            is_auth: false,
        }));
    }
    if file_size > MUX_MAX_BYTES {
        return Err(anyhow::Error::new(MuxFailoverError {
            code: "FILE_TOO_LARGE".to_string(),
            message: format!(
                "Ukuran file ({:.2} GiB) melebihi batas 5 GiB MirrorUploadX",
                file_size as f64 / 1073741824.0
            ),
            is_quota: true,
            is_auth: false,
        }));
    }

    let api_base = derive_mux_api_base(cfg);
    let total_keys = entries.len();
    let mut last_err: Option<anyhow::Error> = None;

    for (idx, entry) in entries.iter().enumerate() {
        tried_keys.insert(entry.api_key.clone());
        let slugs = provider_slugs_for_account(role, file_size, entry.is_backup);
        if let Some(bar) = pb {
            bar.set_position(0);
        }
        match upload_and_mirror_with_base(
            clients,
            &api_base,
            &entry.api_key,
            &cfg.upload_settings,
            file_path,
            file_name,
            file_size,
            role,
            &slugs,
            pb,
        )
        .await
        {
            Ok(res) => return Ok(res),
            Err(e) => {
                let try_next_key = e
                    .downcast_ref::<MuxFailoverError>()
                    .is_some_and(|fe| {
                        let code_up = fe.code.to_ascii_uppercase();
                        fe.is_quota
                            || fe.is_auth
                            || code_up == "RATE_LIMITED"
                            || code_up == "NETWORK"
                            || code_up == "MUX_UNAVAILABLE"
                            || code_up.starts_with("HTTP_5")
                    });
                let is_quota_or_auth = e
                    .downcast_ref::<MuxFailoverError>()
                    .is_some_and(|fe| fe.is_quota || fe.is_auth);
                last_err = Some(e);
                if try_next_key && idx + 1 < total_keys {
                    if let Some(bar) = pb {
                        let reason_msg = if is_quota_or_auth {
                            "penuh/ditolak"
                        } else {
                            "gagal sementara"
                        };
                        bar.println(format!(
                            "  ⚠ Akun {} {}, mencoba {}...",
                            entry.name, reason_msg, entries[idx + 1].name
                        ));
                    }
                    continue;
                }
                break;
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("Upload MirrorUploadX gagal")))
}

#[allow(clippy::too_many_arguments)]
pub async fn upload_and_mirror_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    settings: &UploadSettings,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    role: MuxRole,
    provider_slugs: &[&str],
    pb: Option<&ProgressBar>,
) -> anyhow::Result<MuxUploadResult> {
    if file_size == 0 {
        anyhow::bail!("File kosong (0 byte): {}", file_name);
    }
    if file_size > MUX_MAX_BYTES {
        return Err(anyhow::Error::new(MuxFailoverError {
            code: "FILE_TOO_LARGE".to_string(),
            message: format!("Ukuran {} melebihi batas 5 GiB MirrorUploadX", file_name),
            is_quota: true,
            is_auth: false,
        }));
    }

    let base_trimmed = api_base.trim_end_matches('/');
    let state_path = ResumableUploadState::state_file_for("mirroruploadx", file_path);
    let mtime = ResumableUploadState::file_modified_secs(file_path);
    let key_tag: String = api_key.chars().take(16).collect();

    let mut session_id = String::new();
    let mut chunk_size: u64 = 0;
    let mut uploaded_bytes: u64 = 0;
    let mut max_chunks_ahead: u64 = 0;
    let mut received_ahead: Vec<u64> = Vec::new();
    let mut completing_dist: Option<(String, Option<DistributionStartData>)> = None;

    // 1. Check resumable state from an earlier interrupted run of this exact file & API key prefix
    if let Some(saved) = ResumableUploadState::load(&state_path)
        && saved.file_size == file_size
        && saved.file_modified_secs == mtime
        && saved.folder_id.as_deref() == Some(key_tag.as_str())
    {
        let existing_id = saved
            .session_uri
            .rsplit('/')
            .next()
            .unwrap_or("")
            .trim()
            .to_string();
        if !existing_id.is_empty() {
            match fetch_session_status(clients, base_trimmed, api_key, &existing_id).await {
                Ok(s) if !is_session_dead(&s.status) && s.declared_size == file_size => {
                    if let Some(fid) = s.file_id.clone() {
                        completing_dist = Some((fid, s.distribution));
                        session_id = existing_id;
                    } else {
                        session_id = existing_id;
                        chunk_size = if s.chunk_size > 0 { s.chunk_size } else { 8 * 1024 * 1024 };
                        uploaded_bytes = s.uploaded_bytes;
                        max_chunks_ahead = s.max_chunks_ahead.unwrap_or(0);
                        received_ahead = s.received_ahead;
                        if let Some(bar) = pb {
                            bar.set_position(uploaded_bytes);
                            bar.set_message("Resume MUX");
                        }
                    }
                }
                Ok(_) => ResumableUploadState::clear(&state_path),
                Err(_) => ResumableUploadState::clear(&state_path),
            }
        }
    }

    // 2. Open fresh session if no open resume session exists
    if session_id.is_empty() && completing_dist.is_none() {
        let created = create_upload_session(
            clients,
            base_trimmed,
            api_key,
            file_name,
            file_size,
            provider_slugs,
        )
        .await?;
        session_id = created.session_id;
        chunk_size = created.chunk_size.max(5 * 1024 * 1024);
        uploaded_bytes = created.uploaded_bytes;
        max_chunks_ahead = created.max_chunks_ahead.unwrap_or(0);
        received_ahead = created.received_ahead;

        let init_state = ResumableUploadState {
            provider: "mirroruploadx".to_string(),
            file_path: file_path.to_string_lossy().to_string(),
            file_size,
            file_modified_secs: mtime,
            session_uri: format!("{}/api/v1/upload-sessions/{}", base_trimmed, session_id),
            bytes_uploaded: uploaded_bytes,
            folder_id: Some(key_tag.clone()),
        };
        let _ = init_state.save(&state_path);
    }

    // 3. Send missing chunks with bounded parallel lanes (`LANES = 3` when `maxChunksAhead >= 1`)
    //    protected by shared byte-level ProgressBar + aggregate stall/low-speed watchdog + resync.
    let (file_id, dist_opt) = if let Some(done) = completing_dist {
        done
    } else {
        let confirmed = uploaded_bytes;
        let ahead_set: HashSet<u64> = received_ahead.into_iter().collect();
        let stall_timeout = Duration::from_secs(settings.stall_timeout_secs.max(30));
        let min_speed_bps = settings.min_upload_speed_kbps.saturating_mul(1024);
        let low_speed_window = Duration::from_secs(settings.low_speed_window_secs);
        let max_retries = settings.max_retries_per_chunk.max(3).min(8);

        let chunk_fut = upload_mux_chunks_concurrent(
            clients,
            base_trimmed,
            api_key,
            &session_id,
            file_path,
            file_size,
            chunk_size,
            confirmed,
            ahead_set,
            max_chunks_ahead,
            max_retries,
            &state_path,
            &key_tag,
            pb,
        );

        let completed_reply = run_future_with_upload_watchdog(
            chunk_fut,
            file_size,
            pb,
            stall_timeout,
            min_speed_bps,
            low_speed_window,
        )
        .await?;

        if let Some(bar) = pb {
            bar.set_position(file_size);
        }

        if let Some(done) = completed_reply {
            done
        } else {
            let fin = complete_upload_session(clients, base_trimmed, api_key, &session_id).await?;
            let fid = fin
                .file_id
                .ok_or_else(|| anyhow::anyhow!("MirrorUploadX complete tidak mengembalikan fileId"))?;
            (fid, fin.distribution)
        }
    };

    ResumableUploadState::clear(&state_path);

    // 4. Inspect distribution start info
    let dist = dist_opt.ok_or_else(|| MuxFailoverError {
        code: "NO_DISTRIBUTION".to_string(),
        message: "Server MirrorUploadX tidak memulai distribusi".to_string(),
        is_quota: false,
        is_auth: false,
    })?;
    if dist.started == Some(false) {
        let err = dist.error.unwrap_or(DistributionStartError {
            code: "DISTRIBUTION_FAILED".to_string(),
            message: "Distribusi MirrorUploadX ditolak".to_string(),
        });
        return Err(anyhow::Error::new(MuxFailoverError {
            code: err.code,
            message: err.message,
            is_quota: false,
            is_auth: false,
        }));
    }

    let job_id = dist
        .upload_job_id
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| anyhow::anyhow!("MirrorUploadX tidak mengembalikan uploadJobId"))?;
    let site_base = derive_mux_site_base(base_trimmed);
    let initial_share_url = dist
        .share_slug
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| format!("{}/f/{}", site_base, s))
        .unwrap_or_else(|| format!("{}/f/{}", site_base, job_id));

    if let Some(bar) = pb {
        bar.set_position(file_size);
        bar.finish_with_message("Upload selesai");
    }

    // 5. Poll /api/v1/mirror-tasks/{uploadJobId} until settled or bounded timeout
    let (hosts, final_share_url, job_status, mirrored_to_url) = poll_mirror_tasks(
        clients,
        base_trimmed,
        &site_base,
        api_key,
        &job_id,
        &initial_share_url,
        role,
        provider_slugs,
        settings,
        pb.is_some(),
    )
    .await?;

    Ok(MuxUploadResult {
        file_id,
        upload_job_id: job_id,
        share_url: final_share_url,
        job_status,
        hosts,
        mirrored_to_url,
        api_base: base_trimmed.to_string(),
        api_key: api_key.to_string(),
    })
}

pub const MUX_STREAM_HOSTS: &[&str] = &[
    "vidara",
    "streamorigin",
    "byse",
    "earnvids",
    "voe",
];

pub fn mux_needed_streams(role: MuxRole) -> usize {
    match role {
        MuxRole::Mkv => 3,
        MuxRole::Mp4 => 2,
        MuxRole::Batch => 0,
    }
}

pub fn count_mux_stream_successes(hosts: &HashMap<String, MirrorHostEntry>) -> usize {
    MUX_STREAM_HOSTS
        .iter()
        .filter(|&&k| {
            hosts
                .get(k)
                .map(|e| e.status == MirrorHostStatus::Success && e.direct_or_fetch_url.is_some())
                .unwrap_or(false)
        })
        .count()
}

/// Maps raw MirrorUploadX per-host task status strings into `MirrorHostStatus`.
/// Terminal unavailable/rejected states (e.g. `provider_unavailable`, `rate_limited`,
/// `credentials_required`, `skipped`) are treated as `Failed` so polling never stalls on them.
pub fn map_mux_task_status(raw_status: &str) -> MirrorHostStatus {
    match raw_status.trim().to_ascii_lowercase().as_str() {
        "succeeded" | "completed" | "success" => MirrorHostStatus::Success,
        "retrying" => MirrorHostStatus::Retrying,
        "queued" | "pending" | "processing" | "running" | "distributing" | "uploading"
        | "in_progress" => MirrorHostStatus::Pending,
        _ => MirrorHostStatus::Failed,
    }
}

fn merge_mux_mirror_entry(
    hosts: &mut HashMap<String, MirrorHostEntry>,
    provider_slug: &str,
    raw_status: &str,
    raw_url: Option<&str>,
) -> bool {
    let canon = normalize_mux_slug(provider_slug);
    let mstatus = map_mux_task_status(raw_status);
    let url_clean = raw_url
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| s.to_string());

    let was_ok = hosts
        .get(&canon)
        .map(|cur| cur.status == MirrorHostStatus::Success && cur.direct_or_fetch_url.is_some())
        .unwrap_or(false);
    let newly_succeeded = !was_ok && mstatus == MirrorHostStatus::Success && url_clean.is_some();
    if !was_ok || mstatus == MirrorHostStatus::Success {
        hosts.insert(
            canon.clone(),
            MirrorHostEntry {
                host_name: canon,
                status: mstatus,
                direct_or_fetch_url: url_clean,
            },
        );
    }
    newly_succeeded
}

/// Fetches real-time upload limits, usage, remaining slots, and `nextFileSlotAt`
/// from `GET /api/v1/upload-sessions/quota`.
pub async fn fetch_mux_upload_quota_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
) -> anyhow::Result<MuxUploadQuotaData> {
    let url = format!("{}/api/v1/upload-sessions/quota", api_base.trim_end_matches('/'));
    let resp = clients
        .control
        .get(&url)
        .header("x-api-key", api_key)
        .timeout(Duration::from_secs(10))
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let err_body = parse_mux_error_envelope(&text, status);
        anyhow::bail!(
            "HTTP {}: {} ({})",
            status.as_u16(),
            err_body.code,
            err_body.message
        );
    }
    let parsed: MuxEnvelope<MuxUploadQuotaData> = serde_json::from_str(&text)
        .map_err(|e| anyhow::anyhow!("Gagal parse JSON quota MUX: {} ({})", e, text))?;
    parsed
        .data
        .filter(|_| parsed.success)
        .ok_or_else(|| anyhow::anyhow!("Data kuota MirrorUploadX kosong"))
}

/// Fetches real-time `/upload-sessions/quota` statuses for all configured MirrorUploadX keys in priority order.
pub async fn fetch_all_mux_account_quotas(
    clients: &HttpClients,
    cfg: &AppConfig,
) -> Vec<(String, Result<MuxUploadQuotaData, String>)> {
    let api_base = derive_mux_api_base(cfg);
    let entries = derive_mux_key_entries(cfg);
    let mut results = Vec::with_capacity(entries.len());
    for entry in entries {
        let res = fetch_mux_upload_quota_with_base(clients, &api_base, &entry.api_key)
            .await
            .map_err(|e| e.to_string());
        results.push((entry.name, res));
    }
    results
}

/// Converts an RFC3339/ISO-8601 UTC timestamp (e.g. `2026-12-30T04:07:47.915Z`)
/// into Indonesian WIB (`UTC+7`) display, e.g. `30 Des 11:07:47 WIB`.
pub fn format_utc_iso_to_wib(raw_iso: &str) -> Option<String> {
    let dt = DateTime::parse_from_rfc3339(raw_iso.trim()).ok()?;
    let wib_offset = FixedOffset::east_opt(7 * 3600)?;
    let wib = dt.with_timezone(&wib_offset);
    let month_id = match wib.month() {
        1 => "Jan",
        2 => "Feb",
        3 => "Mar",
        4 => "Apr",
        5 => "Mei",
        6 => "Jun",
        7 => "Jul",
        8 => "Agu",
        9 => "Sep",
        10 => "Okt",
        11 => "Nov",
        12 => "Des",
        _ => return None,
    };
    Some(format!(
        "{:02} {} {:02}:{:02}:{:02} WIB",
        wib.day(),
        month_id,
        wib.hour(),
        wib.minute(),
        wib.second()
    ))
}

/// Formats one MirrorUploadX account's real-time quota status cleanly for display & testing.
pub fn format_mux_quota_summary(account_name: &str, quota: &MuxUploadQuotaData) -> String {
    let used_part = if quota.usage.active_uploads > 0 {
        format!(
            "terpakai {} + {} aktif",
            quota.usage.files_today, quota.usage.active_uploads
        )
    } else {
        format!("terpakai {}", quota.usage.files_today)
    };
    let next_wib = quota
        .next_file_slot_at
        .as_deref()
        .and_then(format_utc_iso_to_wib);

    if quota.remaining.files_today == 0 {
        if let Some(wib) = next_wib {
            format!(
                "{}: PENUH 0/{} ({}) | slot berikutnya {}",
                account_name, quota.limits.max_daily_files, used_part, wib
            )
        } else {
            format!(
                "{}: PENUH 0/{} ({})",
                account_name, quota.limits.max_daily_files, used_part
            )
        }
    } else if let Some(wib) = next_wib {
        format!(
            "{}: sisa {}/{} ({}) | slot +1 terbuka {}",
            account_name,
            quota.remaining.files_today,
            quota.limits.max_daily_files,
            used_part,
            wib
        )
    } else {
        format!(
            "{}: sisa {}/{} ({})",
            account_name, quota.remaining.files_today, quota.limits.max_daily_files, used_part
        )
    }
}

/// Fetches the newest `limit` files shown on a MirrorUploadX account's dashboard (`/api/v1/files`).
pub async fn fetch_mux_dashboard_top_files_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    limit: usize,
) -> anyhow::Result<Vec<MuxDashboardFile>> {
    let url = format!(
        "{}/api/v1/files?limit={}",
        api_base.trim_end_matches('/'),
        limit.max(1)
    );
    let resp = clients
        .control
        .get(&url)
        .header("x-api-key", api_key)
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!("GET /api/v1/files HTTP {}: {}", status, text);
    }
    let parsed: MuxEnvelope<FilesListData> = serde_json::from_str(&text)?;
    if !parsed.success {
        anyhow::bail!("MirrorUploadX /files gagal: {}", text);
    }
    Ok(parsed.data.map(|d| d.items).unwrap_or_default())
}

/// Fetches the top `limit` newest completed/active dashboard files across configured MirrorUploadX keys.
pub async fn fetch_mux_dashboard_top_files(
    clients: &HttpClients,
    cfg: &AppConfig,
    limit: usize,
) -> Vec<MuxDashboardTopEntry> {
    let api_base = derive_mux_api_base(cfg);
    let entries = derive_mux_key_entries(cfg);
    let mut combined: Vec<MuxDashboardTopEntry> = Vec::new();
    let mut seen_ids: HashSet<String> = HashSet::new();

    for entry in entries {
        if let Ok(items) =
            fetch_mux_dashboard_top_files_with_base(clients, &api_base, &entry.api_key, limit).await
        {
            for file in items {
                let job_low = file.job_status.trim().to_ascii_lowercase();
                if matches!(
                    job_low.as_str(),
                    "failed" | "cancelled" | "quarantined" | "expired" | "deleted"
                ) {
                    continue;
                }
                if seen_ids.insert(file.id.clone()) {
                    combined.push(MuxDashboardTopEntry {
                        account_name: entry.name.clone(),
                        api_key: entry.api_key.clone(),
                        file,
                    });
                }
            }
        }
    }

    combined.sort_by(|a, b| b.file.created_at.cmp(&a.file.created_at));
    combined.truncate(limit);
    combined
}

/// Fetches mirrors & share URL of an existing MirrorUploadX file (`/api/v1/files/{id}/mirrors`)
/// so a previously uploaded file can be reused cleanly without re-uploading bytes.
pub async fn fetch_existing_file_mirrors_with_base(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    file_id: &str,
    fallback_share_slug: Option<&str>,
) -> anyhow::Result<MuxUploadResult> {
    let base_trimmed = api_base.trim_end_matches('/');
    let url = format!("{}/api/v1/files/{}/mirrors", base_trimmed, file_id);
    let resp = clients
        .control
        .get(&url)
        .header("x-api-key", api_key)
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        anyhow::bail!("GET /api/v1/files/{}/mirrors HTTP {}: {}", file_id, status, text);
    }
    let parsed: MuxEnvelope<FileMirrorsData> = serde_json::from_str(&text)?;
    let data = parsed
        .data
        .filter(|_| parsed.success)
        .ok_or_else(|| anyhow::anyhow!("Data mirrors kosong untuk file {}", file_id))?;

    let mut hosts = HashMap::new();
    for m in &data.mirrors {
        merge_mux_mirror_entry(
            &mut hosts,
            &m.provider_slug,
            &m.status,
            m.url.as_deref(),
        );
    }
    let mirrored_to_url = hosts
        .get("mirroredto")
        .filter(|e| e.status == MirrorHostStatus::Success)
        .and_then(|e| e.direct_or_fetch_url.clone());

    let site_base = derive_mux_site_base(base_trimmed);
    let slug = data
        .share_slug
        .as_deref()
        .or(fallback_share_slug)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(file_id);
    let share_url = format!("{}/f/{}", site_base, slug);

    Ok(MuxUploadResult {
        file_id: if data.file_id.is_empty() {
            file_id.to_string()
        } else {
            data.file_id
        },
        upload_job_id: file_id.to_string(),
        share_url,
        job_status: if data.job_status.is_empty() {
            "completed".to_string()
        } else {
            data.job_status
        },
        hosts,
        mirrored_to_url,
        api_base: base_trimmed.to_string(),
        api_key: api_key.to_string(),
    })
}

/// Performs a single non-blocking GET check against `/api/v1/mirror-tasks/{job_id}` and merges any
/// newly completed host URLs into `hosts`. Returns `true` if at least one new `Success` URL arrived.
pub async fn refresh_mux_hosts_into(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    job_id: &str,
    hosts: &mut HashMap<String, MirrorHostEntry>,
) -> bool {
    let url = format!("{}/api/v1/mirror-tasks/{}", api_base.trim_end_matches('/'), job_id);
    let Ok(resp) = clients
        .control
        .get(&url)
        .header("x-api-key", api_key)
        .send()
        .await
    else {
        return false;
    };
    if !resp.status().is_success() {
        return false;
    }
    let Ok(text) = resp.text().await else {
        return false;
    };
    let Ok(parsed) = serde_json::from_str::<MuxEnvelope<MirrorTasksJobData>>(&text) else {
        return false;
    };
    let Some(job) = parsed.data.filter(|_| parsed.success) else {
        return false;
    };

    let mut newly_succeeded = false;
    for t in &job.tasks {
        if merge_mux_mirror_entry(hosts, &t.provider_slug, &t.status, t.mirror_url.as_deref()) {
            newly_succeeded = true;
        }
    }
    newly_succeeded
}

#[allow(clippy::too_many_arguments)]
async fn poll_mirror_tasks(
    clients: &HttpClients,
    api_base: &str,
    site_base: &str,
    api_key: &str,
    job_id: &str,
    fallback_share_url: &str,
    role: MuxRole,
    requested_slugs: &[&str],
    settings: &UploadSettings,
    show_live_progress: bool,
) -> anyhow::Result<(
    HashMap<String, MirrorHostEntry>,
    String,
    String,
    Option<String>,
)> {
    let poll_url = format!("{}/api/v1/mirror-tasks/{}", api_base, job_id);
    let interval = Duration::from_secs(settings.mux_poll_interval_secs.max(2));
    let base_timeout = Duration::from_secs(settings.mux_poll_timeout_secs.max(45));
    let extended_timeout = Duration::from_secs(
        settings
            .mux_poll_timeout_secs
            .saturating_mul(2)
            .max(360),
    );
    let start = Instant::now();
    let mut consecutive_outages = 0u32;
    let mut extended_notice_printed = false;

    let mut latest_hosts: HashMap<String, MirrorHostEntry> = HashMap::new();
    let mut latest_share = fallback_share_url.to_string();
    let mut latest_status = "distributing".to_string();
    let mut latest_mirrored_url: Option<String> = None;
    let mut reported_states: HashMap<String, String> = HashMap::new();
    let mut saw_worker_activity = false;
    let mut last_ok_count = 0usize;
    let mut last_fail_count = 0usize;
    let mut last_pending_names: Vec<String> = Vec::new();

    let spinner = if show_live_progress {
        let sp = ProgressBar::new_spinner();
        if let Ok(st) = ProgressStyle::with_template("  {spinner:.cyan} {msg}") {
            sp.set_style(st);
        }
        sp.set_message(format!(
            "Menunggu mirror MirrorUploadX ({} host) -> {}...",
            requested_slugs.len(),
            fallback_share_url
        ));
        sp.enable_steady_tick(Duration::from_millis(120));
        Some(sp)
    } else {
        None
    };

    loop {
        match clients
            .control
            .get(&poll_url)
            .header("x-api-key", api_key)
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                let text = resp.text().await.unwrap_or_default();
                if is_server_outage_status(status) || status.as_u16() == 429 {
                    consecutive_outages += 1;
                    if let Some(ref sp) = spinner {
                        sp.set_message(format!(
                            "MirrorUploadX HTTP {} (percobaan {}/5) — mencoba ulang...",
                            status.as_u16(),
                            consecutive_outages
                        ));
                    }
                    if consecutive_outages >= 5 {
                        if let Some(sp) = spinner {
                            sp.finish_and_clear();
                        }
                        if !latest_hosts.is_empty() {
                            return Ok((
                                latest_hosts,
                                latest_share,
                                latest_status,
                                latest_mirrored_url,
                            ));
                        }
                        return Err(anyhow::Error::new(MuxFailoverError {
                            code: format!("HTTP_{}", status.as_u16()),
                            message: format!(
                                "Server MirrorUploadX sedang gangguan saat polling (HTTP {})",
                                status
                            ),
                            is_quota: false,
                            is_auth: false,
                        }));
                    }
                    let backoff = Duration::from_secs((1u64 << consecutive_outages.min(4)).min(15));
                    tokio::time::sleep(backoff).await;
                    continue;
                }

                if let Ok(parsed) = serde_json::from_str::<MuxEnvelope<MirrorTasksJobData>>(&text)
                    && parsed.success
                    && let Some(job) = parsed.data
                {
                    consecutive_outages = 0;
                    if let Some(su) = job.share_url.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                        latest_share = su.to_string();
                    } else if let Some(slug) = job.share_slug.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
                        latest_share = format!("{}/f/{}", site_base, slug);
                    }
                    if !job.status.trim().is_empty() {
                        latest_status = job.status.clone();
                    }

                    let mut new_hosts = HashMap::new();
                    let mut ok_count = 0usize;
                    let mut fail_count = 0usize;
                    let mut pending_names: Vec<String> = Vec::new();

                    for t in &job.tasks {
                        let canon = normalize_mux_slug(&t.provider_slug);
                        let mstatus = map_mux_task_status(&t.status);
                        match mstatus {
                            MirrorHostStatus::Success => ok_count += 1,
                            MirrorHostStatus::Failed => fail_count += 1,
                            MirrorHostStatus::Retrying | MirrorHostStatus::Pending => {
                                pending_names.push(canon.clone());
                            }
                        }
                        if t.attempts > 0
                            || matches!(
                                mstatus,
                                MirrorHostStatus::Success
                                    | MirrorHostStatus::Failed
                                    | MirrorHostStatus::Retrying
                            )
                        {
                            saw_worker_activity = true;
                        }

                        if let Some(ref sp) = spinner {
                            let state_key = match mstatus {
                                MirrorHostStatus::Success => "succeeded",
                                MirrorHostStatus::Failed => "failed",
                                MirrorHostStatus::Retrying => "retrying",
                                MirrorHostStatus::Pending => "pending",
                            };
                            let should_log = state_key != "pending"
                                && reported_states.get(&canon).map(String::as_str) != Some(state_key);
                            if should_log {
                                reported_states.insert(canon.clone(), state_key.to_string());
                                let reason = t
                                    .error_code
                                    .as_deref()
                                    .map(str::trim)
                                    .filter(|s| !s.is_empty())
                                    .or_else(|| {
                                        t.error_message
                                            .as_deref()
                                            .map(str::trim)
                                            .filter(|s| !s.is_empty())
                                    });
                                match mstatus {
                                    MirrorHostStatus::Success => {
                                        sp.println(format!(
                                            "    {} {} -> {}",
                                            style("✓ [MUX]").green().bold(),
                                            style(&canon).white(),
                                            style("SUKSES").green()
                                        ));
                                    }
                                    MirrorHostStatus::Failed => {
                                        let suffix = reason
                                            .map(|r| format!(" ({})", r))
                                            .unwrap_or_default();
                                        sp.println(format!(
                                            "    {} {} -> {}{}",
                                            style("✗ [MUX]").yellow().bold(),
                                            style(&canon).white(),
                                            style("GAGAL").yellow(),
                                            style(suffix).dim()
                                        ));
                                    }
                                    MirrorHostStatus::Retrying => {
                                        let suffix = reason
                                            .map(|r| format!(" ({})", r))
                                            .unwrap_or_default();
                                        sp.println(format!(
                                            "    {} {} -> {}{}",
                                            style("↻ [MUX]").cyan(),
                                            style(&canon).white(),
                                            style("RETRY").cyan(),
                                            style(suffix).dim()
                                        ));
                                    }
                                    MirrorHostStatus::Pending => {}
                                }
                            }
                        }

                        let url_clean = t
                            .mirror_url
                            .as_deref()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .map(|s| s.to_string());
                        if canon == "mirroredto" && mstatus == MirrorHostStatus::Success && url_clean.is_some() {
                            latest_mirrored_url = url_clean.clone();
                        }
                        new_hosts.insert(
                            canon.clone(),
                            MirrorHostEntry {
                                host_name: canon,
                                status: mstatus,
                                direct_or_fetch_url: url_clean,
                            },
                        );
                    }
                    latest_hosts = new_hosts;
                    last_ok_count = ok_count;
                    last_fail_count = fail_count;
                    last_pending_names = pending_names.clone();

                    let elapsed = start.elapsed();
                    if let Some(ref sp) = spinner {
                        let preview = if pending_names.is_empty() {
                            "-".to_string()
                        } else if pending_names.len() > 4 {
                            format!("{}, +{}", pending_names[..4].join(", "), pending_names.len() - 4)
                        } else {
                            pending_names.join(", ")
                        };
                        sp.set_message(format!(
                            "Mirroring {}s | Sukses: {} | Gagal: {} | Proses ({}): {}",
                            elapsed.as_secs(),
                            ok_count,
                            fail_count,
                            pending_names.len(),
                            preview
                        ));
                    }

                    if job.terminal || is_mux_poll_satisfied(&latest_hosts, role, requested_slugs, elapsed) {
                        if let Some(sp) = spinner {
                            sp.finish_and_clear();
                        }
                        return Ok((
                            latest_hosts,
                            latest_share,
                            latest_status,
                            latest_mirrored_url,
                        ));
                    }
                } else if status.as_u16() == 401 || status.as_u16() == 403 {
                    if let Some(sp) = spinner {
                        sp.finish_and_clear();
                    }
                    return Err(anyhow::Error::new(MuxFailoverError {
                        code: format!("HTTP_{}", status.as_u16()),
                        message: format!("API Key MirrorUploadX ditolak (HTTP {})", status),
                        is_quota: false,
                        is_auth: true,
                    }));
                } else {
                    // Non-JSON error (e.g. HTML 503 page)
                    consecutive_outages += 1;
                    if consecutive_outages >= 5 {
                        if let Some(sp) = spinner {
                            sp.finish_and_clear();
                        }
                        if !latest_hosts.is_empty() {
                            return Ok((
                                latest_hosts,
                                latest_share,
                                latest_status,
                                latest_mirrored_url,
                            ));
                        }
                        return Err(anyhow::Error::new(MuxFailoverError {
                            code: format!("HTTP_{}", status.as_u16()),
                            message: "Server MirrorUploadX mengembalikan respon tidak valid".to_string(),
                            is_quota: false,
                            is_auth: false,
                        }));
                    }
                }
            }
            Err(e) => {
                consecutive_outages += 1;
                if let Some(ref sp) = spinner {
                    sp.set_message(format!(
                        "Koneksi polling terganggu (percobaan {}/5): {}",
                        consecutive_outages, e
                    ));
                }
                if consecutive_outages >= 5 {
                    if let Some(sp) = spinner {
                        sp.finish_and_clear();
                    }
                    if !latest_hosts.is_empty() {
                        return Ok((
                            latest_hosts,
                            latest_share,
                            latest_status,
                            latest_mirrored_url,
                        ));
                    }
                    return Err(anyhow::Error::new(MuxFailoverError {
                        code: "NETWORK".to_string(),
                        message: format!("Gagal menghubungi MirrorUploadX: {}", e),
                        is_quota: false,
                        is_auth: false,
                    }));
                }
            }
        }

        let elapsed = start.elapsed();
        if elapsed >= base_timeout {
            let need_gdrive = requested_slugs.contains(&"google-drive")
                && !is_settled(&latest_hosts, "googledrive");
            let needed_streams = mux_needed_streams(role);
            let need_streams = needed_streams > 0
                && count_mux_stream_successes(&latest_hosts) < needed_streams;
            let can_extend = base_timeout >= Duration::from_secs(60)
                && saw_worker_activity
                && (need_gdrive || need_streams)
                && elapsed < extended_timeout;

            if can_extend {
                if !extended_notice_printed {
                    extended_notice_printed = true;
                    if let Some(ref sp) = spinner {
                        sp.println(format!(
                            "    {} MirrorUploadX masih mendistribusikan ({} sukses, {} proses) — memperpanjang tunggu maks {}s agar tidak fallback ke Google Drive...",
                            style("⏳ [MUX]").cyan().bold(),
                            last_ok_count,
                            last_pending_names.len(),
                            extended_timeout.as_secs()
                        ));
                    }
                }
            } else {
                if let Some(ref sp) = spinner {
                    if !saw_worker_activity && last_ok_count == 0 && last_fail_count == 0 && !last_pending_names.is_empty() {
                        sp.println(format!(
                            "    {} Antrian MirrorUploadX masih belum diproses worker setelah {}s ({} queued) — lanjut fallback agar antrean tidak macet.",
                            style("ℹ [MUX]").yellow().bold(),
                            elapsed.as_secs(),
                            last_pending_names.len()
                        ));
                    } else if !last_pending_names.is_empty() {
                        sp.println(format!(
                            "    {} Ringkasan MirrorUploadX ({}s): {} sukses, {} gagal, {} masih antri ({})",
                            style("ℹ [MUX]").cyan(),
                            elapsed.as_secs(),
                            last_ok_count,
                            last_fail_count,
                            last_pending_names.len(),
                            last_pending_names.join(", ")
                        ));
                    }
                }
                if let Some(sp) = spinner {
                    sp.finish_and_clear();
                }
                return Ok((
                    latest_hosts,
                    latest_share,
                    latest_status,
                    latest_mirrored_url,
                ));
            }
        }

        tokio::time::sleep(interval).await;
    }
}

fn is_settled(hosts: &HashMap<String, MirrorHostEntry>, canonical: &str) -> bool {
    matches!(
        hosts.get(canonical).map(|e| &e.status),
        Some(MirrorHostStatus::Success | MirrorHostStatus::Failed)
    )
}

/// Checks whether a host is settled, also treating slugs omitted from a non-empty `job.tasks`
/// response (for example, `byse-sx` skipped by MirrorUploadX while in `maintenance`) as settled
/// so polling does not stall waiting on tasks the server never created.
fn is_settled_or_omitted(hosts: &HashMap<String, MirrorHostEntry>, canonical: &str) -> bool {
    match hosts.get(canonical).map(|e| &e.status) {
        Some(MirrorHostStatus::Success | MirrorHostStatus::Failed) => true,
        Some(MirrorHostStatus::Pending | MirrorHostStatus::Retrying) => false,
        None => !hosts.is_empty(),
    }
}

fn is_mux_poll_satisfied(
    hosts: &HashMap<String, MirrorHostEntry>,
    role: MuxRole,
    requested_slugs: &[&str],
    elapsed: Duration,
) -> bool {
    let want = |slug: &str| requested_slugs.contains(&slug);

    // 1. Always wait for google-drive to settle when requested
    if want("google-drive") && !is_settled(hosts, "googledrive") {
        return false;
    }

    // 2. For Episode MP4/MKV:
    //    - Server 1 (MP4) & Server 4 (MKV) prioritize `byse-sx`. Wait up to 120s for `byse-sx`
    //      while it is still Pending/Retrying; stop waiting immediately once `byse` succeeds, fails,
    //      or was omitted (e.g. maintenance).
    //    - Require enough streaming hosts (`3` MKV / `2` MP4).
    //    - If `byse` or `vidara` did not succeed (`byse` settled as Failed, or `vidara` missing), allow
    //      up to 60s for `mirroredto` when requested (`<= 1 GiB`) so Stage 2 can rescue from Mirrored.to.
    if matches!(role, MuxRole::Mp4 | MuxRole::Mkv) {
        if want("byse-sx")
            && elapsed < Duration::from_secs(120)
            && !is_settled_or_omitted(hosts, "byse")
        {
            return false;
        }

        let byse_ok = hosts.get("byse").map(|e| &e.status) == Some(&MirrorHostStatus::Success);
        let needed_streams = mux_needed_streams(role);
        let stream_ok_count = MUX_STREAM_HOSTS
            .iter()
            .filter(|&&k| hosts.get(k).map(|e| &e.status) == Some(&MirrorHostStatus::Success))
            .count();

        if stream_ok_count < needed_streams {
            for slug in [
                "byse-sx",
                "vidara",
                "streamorigin",
                "earnvids",
                "voe-sx",
            ] {
                if want(slug) && !is_settled_or_omitted(hosts, &normalize_mux_slug(slug)) {
                    return false;
                }
            }

            let vidara_ok = hosts.get("vidara").map(|e| &e.status) == Some(&MirrorHostStatus::Success);
            if want("mirroredto")
                && (!vidara_ok || (!byse_ok && hosts.contains_key("byse")))
                && !is_settled_or_omitted(hosts, "mirroredto")
                && elapsed < Duration::from_secs(60)
            {
                return false;
            }
        } else {
            if elapsed < Duration::from_secs(40) {
                for slug in ["vidara", "streamorigin"] {
                    if want(slug) && !is_settled_or_omitted(hosts, &normalize_mux_slug(slug)) {
                        return false;
                    }
                }
            }
            if !byse_ok
                && hosts.contains_key("byse")
                && want("mirroredto")
                && !is_settled_or_omitted(hosts, "mirroredto")
                && elapsed < Duration::from_secs(60)
            {
                return false;
            }
        }
    } else {
        // For Batch: if mirroredto was requested (<= 1 GiB), wait for mirroredto up to 45s alongside drive
        if want("mirroredto") && !is_settled_or_omitted(hosts, "mirroredto") && elapsed < Duration::from_secs(45) {
            return false;
        }
    }

    // 3. Wait up to 45s for `pixeldrain` (Download Link #2) if still Pending,
    //    and give remaining hosts up to 25s before continuing.
    if want("pixeldrain")
        && elapsed < Duration::from_secs(45)
        && !is_settled_or_omitted(hosts, "pixeldrain")
    {
        return false;
    }
    if elapsed < Duration::from_secs(25) {
        for slug in requested_slugs {
            if !is_settled_or_omitted(hosts, &normalize_mux_slug(slug)) {
                return false;
            }
        }
    }

    true
}

enum MuxChunkOutcome {
    Reply(SessionStatusData),
    CompletedByResync(SessionStatusData),
    NoDataAdvanced,
    Resync(String),
}

fn is_mux_resync_code(code: &str) -> bool {
    matches!(
        code,
        "CHUNK_OFFSET_CONFLICT" | "CHUNK_MISALIGNED" | "CHUNK_OUT_OF_WINDOW" | "CHUNK_WINDOW_EXCEEDED"
    )
}

fn compute_progress_base(
    confirmed: u64,
    ahead_set: &HashSet<u64>,
    chunk_size: u64,
    file_size: u64,
) -> u64 {
    let mut base = confirmed;
    for &s in ahead_set {
        if s >= confirmed && s < file_size {
            base = base.saturating_add(chunk_size.min(file_size - s));
        }
    }
    base.min(file_size)
}

fn advance_confirmed_prefix(
    confirmed: &mut u64,
    ahead_set: &mut HashSet<u64>,
    chunk_size: u64,
    file_size: u64,
) {
    while ahead_set.contains(confirmed) && *confirmed < file_size {
        let step = chunk_size.min(file_size - *confirmed);
        ahead_set.remove(confirmed);
        *confirmed += step;
    }
}

fn next_mux_chunk_start(
    confirmed: u64,
    file_size: u64,
    chunk_size: u64,
    window: u64,
    parallel: bool,
    ahead_set: &HashSet<u64>,
    in_flight: &HashSet<u64>,
) -> Option<u64> {
    if confirmed >= file_size {
        return None;
    }
    if !parallel {
        return if in_flight.is_empty() {
            Some(confirmed)
        } else {
            None
        };
    }
    if in_flight.len() >= MUX_UPLOAD_LANES {
        return None;
    }
    let max_offset = confirmed.saturating_add(window.saturating_mul(chunk_size));
    let mut s = confirmed;
    while s < file_size && s <= max_offset {
        if !ahead_set.contains(&s) && !in_flight.contains(&s) {
            return Some(s);
        }
        s = s.saturating_add(chunk_size);
    }
    None
}

#[allow(clippy::too_many_arguments)]
async fn upload_single_mux_chunk_with_retries(
    clients: HttpClients,
    base_trimmed: String,
    api_key: String,
    session_id: String,
    file_path: std::path::PathBuf,
    file_size: u64,
    start: u64,
    len: usize,
    max_retries: u32,
    tracker: ChunkProgressTracker,
) -> anyhow::Result<(u64, usize, MuxChunkOutcome)> {
    let mut file = tokio::fs::File::open(&file_path).await?;
    file.seek(std::io::SeekFrom::Start(start)).await?;
    let mut buf = vec![0u8; len];
    file.read_exact(&mut buf).await?;
    let chunk_bytes = Bytes::from(buf);
    let url = format!("{}/api/v1/upload-sessions/{}/chunks", base_trimmed, session_id);
    let mut last_chunk_err: Option<anyhow::Error> = None;

    for attempt in 1..=max_retries {
        tracker.set_lane_sent(start, 0);
        let body_stream =
            stream_bytes_with_tracker(chunk_bytes.clone(), start, tracker.clone(), 64 * 1024);

        let send_res = clients
            .upload
            .patch(&url)
            .header("x-api-key", &api_key)
            .header("upload-offset", start.to_string())
            .header("content-type", "application/offset+octet-stream")
            .header("content-length", len.to_string())
            .timeout(MUX_CHUNK_TIMEOUT)
            .body(reqwest::Body::wrap_stream(body_stream))
            .send()
            .await;

        let mut retry_after_wait: Option<u64> = None;

        match send_res {
            Ok(resp) => {
                let status = resp.status();
                let retry_after = parse_retry_after(resp.headers());
                let text = resp.text().await.unwrap_or_default();

                if status.is_success() {
                    let parsed: MuxEnvelope<SessionStatusData> =
                        serde_json::from_str(&text).map_err(|e| {
                            anyhow::anyhow!("Gagal parse respon chunk MUX: {} ({})", e, text)
                        })?;
                    if !parsed.success {
                        let err_body = parsed.error.unwrap_or(MuxApiErrorBody {
                            code: "MUX_CHUNK_ERROR".to_string(),
                            message: text.clone(),
                            retryable: false,
                        });
                        let classified = classify_mux_error(status, &err_body, retry_after);
                        if !classified.retryable || attempt >= max_retries {
                            return Err(classified.err);
                        }
                        retry_after_wait = retry_after;
                        last_chunk_err = Some(classified.err);
                    } else if let Some(data) = parsed.data {
                        return Ok((start, len, MuxChunkOutcome::Reply(data)));
                    } else {
                        return Ok((start, len, MuxChunkOutcome::NoDataAdvanced));
                    }
                } else {
                    let parsed_err = parse_mux_error_envelope(&text, status);
                    if is_mux_resync_code(&parsed_err.code) {
                        return Ok((start, len, MuxChunkOutcome::Resync(parsed_err.code)));
                    }
                    let classified = classify_mux_error(status, &parsed_err, retry_after);
                    // Only abort immediately on non-retryable client/auth/quota errors; retry transient 5xx (502/503/504) & 429!
                    if !classified.retryable {
                        return Err(classified.err);
                    }
                    retry_after_wait = retry_after;
                    last_chunk_err = Some(classified.err);
                }
            }
            Err(e) => {
                last_chunk_err = Some(anyhow::anyhow!("HTTP request error: {}", e));
            }
        }

        if attempt < max_retries {
            let wait_secs = retry_after_wait
                .unwrap_or_else(|| (1u64 << attempt.min(4)).min(20))
                .min(20);
            tokio::time::sleep(Duration::from_secs(wait_secs)).await;
            if let Ok(s) = fetch_session_status(&clients, &base_trimmed, &api_key, &session_id).await
                && (s.file_id.is_some()
                    || s.uploaded_bytes >= start + len as u64
                    || s.received_ahead.contains(&start)
                    || (file_size > 0 && s.uploaded_bytes >= file_size))
            {
                return Ok((start, len, MuxChunkOutcome::CompletedByResync(s)));
            }
        }
    }

    Err(last_chunk_err.unwrap_or_else(|| {
        anyhow::Error::new(MuxFailoverError {
            code: "MUX_UPLOAD_FAILED".to_string(),
            message: format!("Chunk upload MUX gagal di offset {}", start),
            is_quota: false,
            is_auth: false,
        })
    }))
}

#[allow(clippy::too_many_arguments)]
async fn upload_mux_chunks_concurrent(
    clients: &HttpClients,
    base_trimmed: &str,
    api_key: &str,
    session_id: &str,
    file_path: &Path,
    file_size: u64,
    chunk_size: u64,
    mut confirmed: u64,
    mut ahead_set: HashSet<u64>,
    max_chunks_ahead: u64,
    max_retries: u32,
    state_path: &Path,
    key_tag: &str,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<Option<(String, Option<DistributionStartData>)>> {
    let mtime = ResumableUploadState::file_modified_secs(file_path);
    let mut window = max_chunks_ahead;
    let mut forced_sequential = false;
    let mut first_reply_seen = confirmed > 0;
    let mut in_flight: HashSet<u64> = HashSet::new();
    let mut join_set: JoinSet<anyhow::Result<(u64, usize, MuxChunkOutcome)>> = JoinSet::new();

    advance_confirmed_prefix(&mut confirmed, &mut ahead_set, chunk_size, file_size);
    let tracker = ChunkProgressTracker::new(
        pb.cloned(),
        compute_progress_base(confirmed, &ahead_set, chunk_size, file_size),
        file_size,
    );
    let mut last_saved_confirmed = confirmed;

    loop {
        let parallel =
            first_reply_seen && !forced_sequential && window >= 1 && confirmed % chunk_size == 0;
        while let Some(start) = next_mux_chunk_start(
            confirmed,
            file_size,
            chunk_size,
            window,
            parallel,
            &ahead_set,
            &in_flight,
        ) {
            let len = chunk_size.min(file_size - start) as usize;
            in_flight.insert(start);
            tracker.set_lane_sent(start, 0);
            let fut = upload_single_mux_chunk_with_retries(
                clients.clone(),
                base_trimmed.to_string(),
                api_key.to_string(),
                session_id.to_string(),
                file_path.to_path_buf(),
                file_size,
                start,
                len,
                max_retries,
                tracker.clone(),
            );
            join_set.spawn(fut);
            if !first_reply_seen {
                break;
            }
        }

        if in_flight.is_empty() {
            let s = fetch_session_status(clients, base_trimmed, api_key, session_id).await?;
            confirmed = s.uploaded_bytes;
            ahead_set = s.received_ahead.into_iter().collect();
            advance_confirmed_prefix(&mut confirmed, &mut ahead_set, chunk_size, file_size);
            if let Some(w) = s.max_chunks_ahead {
                window = w;
            }
            if let Some(fid) = s.file_id {
                return Ok(Some((fid, s.distribution)));
            }
            if s.finalizable || confirmed >= file_size {
                return Ok(None);
            }
            tracker.reset_base(compute_progress_base(
                confirmed,
                &ahead_set,
                chunk_size,
                file_size,
            ));
            continue;
        }

        let Some(joined) = join_set.join_next().await else {
            break;
        };
        let (start, len, outcome) = joined.map_err(|je| {
            anyhow::anyhow!("Task chunk upload MUX terhenti: {}", je)
        })??;
        in_flight.remove(&start);
        first_reply_seen = true;

        match outcome {
            MuxChunkOutcome::Reply(data) => {
                if let Some(w) = data.max_chunks_ahead {
                    window = w;
                }
                if let Some(fid) = data.file_id {
                    return Ok(Some((fid, data.distribution)));
                }
                let prev_confirmed = confirmed;
                confirmed = confirmed.max(data.uploaded_bytes);
                for o in data.received_ahead {
                    if o >= confirmed {
                        ahead_set.insert(o);
                    }
                }
                if start == prev_confirmed && confirmed == prev_confirmed {
                    confirmed = confirmed.max(start + len as u64);
                } else if start >= confirmed {
                    ahead_set.insert(start);
                }
                advance_confirmed_prefix(&mut confirmed, &mut ahead_set, chunk_size, file_size);
                ahead_set.retain(|&o| o >= confirmed);
                tracker.finish_lane_and_set_base(
                    start,
                    compute_progress_base(confirmed, &ahead_set, chunk_size, file_size),
                );
            }
            MuxChunkOutcome::CompletedByResync(s) => {
                if let Some(fid) = s.file_id {
                    return Ok(Some((fid, s.distribution)));
                }
                confirmed = confirmed.max(s.uploaded_bytes);
                for o in s.received_ahead {
                    if o >= confirmed {
                        ahead_set.insert(o);
                    }
                }
                if start >= confirmed {
                    ahead_set.insert(start);
                }
                advance_confirmed_prefix(&mut confirmed, &mut ahead_set, chunk_size, file_size);
                ahead_set.retain(|&o| o >= confirmed);
                tracker.finish_lane_and_set_base(
                    start,
                    compute_progress_base(confirmed, &ahead_set, chunk_size, file_size),
                );
            }
            MuxChunkOutcome::NoDataAdvanced => {
                if start >= confirmed {
                    ahead_set.insert(start);
                }
                advance_confirmed_prefix(&mut confirmed, &mut ahead_set, chunk_size, file_size);
                ahead_set.retain(|&o| o >= confirmed);
                tracker.finish_lane_and_set_base(
                    start,
                    compute_progress_base(confirmed, &ahead_set, chunk_size, file_size),
                );
            }
            MuxChunkOutcome::Resync(code) => {
                if code != "CHUNK_OFFSET_CONFLICT" {
                    forced_sequential = true;
                }
                join_set.abort_all();
                while join_set.join_next().await.is_some() {}
                in_flight.clear();
                let s = fetch_session_status(clients, base_trimmed, api_key, session_id).await?;
                if let Some(fid) = s.file_id {
                    return Ok(Some((fid, s.distribution)));
                }
                confirmed = s.uploaded_bytes;
                ahead_set = s.received_ahead.into_iter().collect();
                if let Some(w) = s.max_chunks_ahead {
                    window = w;
                }
                advance_confirmed_prefix(&mut confirmed, &mut ahead_set, chunk_size, file_size);
                ahead_set.retain(|&o| o >= confirmed);
                tracker.reset_base(compute_progress_base(
                    confirmed,
                    &ahead_set,
                    chunk_size,
                    file_size,
                ));
            }
        }

        if confirmed > last_saved_confirmed {
            last_saved_confirmed = confirmed;
            let st = ResumableUploadState {
                provider: "mirroruploadx".to_string(),
                file_path: file_path.to_string_lossy().to_string(),
                file_size,
                file_modified_secs: mtime,
                session_uri: format!("{}/api/v1/upload-sessions/{}", base_trimmed, session_id),
                bytes_uploaded: confirmed.min(file_size),
                folder_id: Some(key_tag.to_string()),
            };
            let _ = st.save(state_path);
        }

        if confirmed >= file_size && in_flight.is_empty() {
            return Ok(None);
        }
    }

    Ok(None)
}

async fn create_upload_session(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    file_name: &str,
    file_size: u64,
    provider_slugs: &[&str],
) -> anyhow::Result<SessionStatusData> {
    let url = format!("{}/api/v1/upload-sessions", api_base);
    let mut payload = serde_json::json!({
        "filename": file_name,
        "sizeBytes": file_size,
        "idempotencyKey": Uuid::new_v4().to_string(),
        "distribution": {
            "providerSlugs": provider_slugs,
        }
    });
    if let Some(mime) = mime_for_filename(file_name)
        && let Some(obj) = payload.as_object_mut()
    {
        obj.insert("mimeType".to_string(), serde_json::json!(mime));
    }

    let mut last_err: Option<anyhow::Error> = None;
    for attempt in 1..=4u32 {
        let resp = match clients
            .control
            .post(&url)
            .header("x-api-key", api_key)
            .header("content-type", "application/json")
            .json(&payload)
            .send()
            .await
        {
            Ok(r) => r,
            Err(e) => {
                last_err = Some(anyhow::Error::new(MuxFailoverError {
                    code: "NETWORK".to_string(),
                    message: format!("Gagal menghubungi MirrorUploadX: {}", e),
                    is_quota: false,
                    is_auth: false,
                }));
                if attempt < 4 {
                    tokio::time::sleep(Duration::from_secs(2u64.pow(attempt - 1))).await;
                    continue;
                }
                break;
            }
        };

        let status = resp.status();
        let retry_after = parse_retry_after(resp.headers());
        let text = resp.text().await.unwrap_or_default();

        if status.is_success() {
            let parsed: MuxEnvelope<SessionStatusData> = serde_json::from_str(&text)
                .map_err(|e| anyhow::anyhow!("Gagal parse JSON create session MUX: {} ({})", e, text))?;
            if parsed.success
                && let Some(data) = parsed.data
            {
                return Ok(data);
            }
            let err_body = parsed.error.unwrap_or(MuxApiErrorBody {
                code: "MUX_CREATE_ERROR".to_string(),
                message: text,
                retryable: false,
            });
            return Err(classify_mux_error(status, &err_body, retry_after).err);
        }

        let err_body = parse_mux_error_envelope(&text, status);
        let classified = classify_mux_error(status, &err_body, retry_after);
        if !classified.retryable || attempt >= 4 {
            return Err(classified.err);
        }
        last_err = Some(classified.err);
        tokio::time::sleep(Duration::from_secs(retry_after.unwrap_or(2u64.pow(attempt - 1)).min(20))).await;
    }

    Err(last_err.unwrap_or_else(|| {
        anyhow::Error::new(MuxFailoverError {
            code: "MUX_UNAVAILABLE".to_string(),
            message: "Gagal membuka upload session MirrorUploadX".to_string(),
            is_quota: false,
            is_auth: false,
        })
    }))
}

async fn fetch_session_status(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    session_id: &str,
) -> anyhow::Result<SessionStatusData> {
    let url = format!("{}/api/v1/upload-sessions/{}", api_base, session_id);
    let resp = clients
        .control
        .get(&url)
        .header("x-api-key", api_key)
        .send()
        .await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("GET upload-sessions/{} HTTP {}: {}", session_id, status, text);
    }
    let parsed: MuxEnvelope<SessionStatusData> = serde_json::from_str(&text)?;
    if !parsed.success {
        anyhow::bail!("MUX session error: {}", text);
    }
    parsed
        .data
        .ok_or_else(|| anyhow::anyhow!("MUX session data kosong"))
}

async fn complete_upload_session(
    clients: &HttpClients,
    api_base: &str,
    api_key: &str,
    session_id: &str,
) -> anyhow::Result<SessionStatusData> {
    let url = format!("{}/api/v1/upload-sessions/{}/complete", api_base, session_id);
    let mut last_err: Option<anyhow::Error> = None;

    for attempt in 1..=4u32 {
        match clients
            .control
            .post(&url)
            .header("x-api-key", api_key)
            .send()
            .await
        {
            Ok(resp) => {
                let status = resp.status();
                let retry_after = parse_retry_after(resp.headers());
                let text = resp.text().await.unwrap_or_default();
                if status.is_success() {
                    let parsed: MuxEnvelope<SessionStatusData> = serde_json::from_str(&text)?;
                    return parsed
                        .data
                        .ok_or_else(|| anyhow::anyhow!("MUX complete data kosong"));
                }
                let err_body = parse_mux_error_envelope(&text, status);
                let classified = classify_mux_error(status, &err_body, retry_after);
                if !classified.retryable || attempt >= 4 {
                    return Err(classified.err);
                }
                last_err = Some(classified.err);
            }
            Err(e) => {
                last_err = Some(anyhow::anyhow!("POST complete error: {}", e));
                if attempt >= 4 {
                    break;
                }
            }
        }

        let wait_secs = (1u64 << attempt.min(3)).min(15);
        tokio::time::sleep(Duration::from_secs(wait_secs)).await;
        if let Ok(s) = fetch_session_status(clients, api_base, api_key, session_id).await
            && s.file_id.is_some()
        {
            return Ok(s);
        }
    }

    Err(last_err.unwrap_or_else(|| {
        anyhow::Error::new(MuxFailoverError {
            code: "MUX_COMPLETE_FAILED".to_string(),
            message: "Gagal menyelesaikan sesi upload MirrorUploadX".to_string(),
            is_quota: false,
            is_auth: false,
        })
    }))
}

fn is_session_dead(status: &str) -> bool {
    matches!(status.to_ascii_lowercase().as_str(), "aborted" | "expired")
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

fn parse_mux_error_envelope(raw: &str, status: reqwest::StatusCode) -> MuxApiErrorBody {
    if let Ok(parsed) = serde_json::from_str::<MuxEnvelope<serde_json::Value>>(raw)
        && let Some(err) = parsed.error
    {
        return err;
    }
    MuxApiErrorBody {
        code: format!("HTTP_{}", status.as_u16()),
        message: if raw.trim().starts_with('<') {
            format!("Server MirrorUploadX tidak merespon normal (HTTP {})", status.as_u16())
        } else {
            raw.trim().chars().take(240).collect()
        },
        retryable: is_server_outage_status(status) || status.as_u16() == 429,
    }
}

struct ClassifiedMuxError {
    err: anyhow::Error,
    retryable: bool,
}

fn classify_mux_error(
    status: reqwest::StatusCode,
    body: &MuxApiErrorBody,
    _retry_after: Option<u64>,
) -> ClassifiedMuxError {
    let code_up = body.code.to_ascii_uppercase();
    let is_auth = status.as_u16() == 401
        || status.as_u16() == 403
        || matches!(
            code_up.as_str(),
            "UNAUTHORIZED" | "INVALID_API_KEY" | "EMAIL_NOT_VERIFIED" | "ACCOUNT_INACTIVE" | "INSUFFICIENT_SCOPE"
        );
    let is_quota = status.as_u16() == 409
        || code_up == "QUOTA_EXCEEDED"
        || code_up == "FILE_TOO_LARGE";
    let retryable = !is_auth && !is_quota && (body.retryable || is_server_outage_status(status) || status.as_u16() == 429);

    let err = if is_auth || is_quota || is_server_outage_status(status) {
        anyhow::Error::new(MuxFailoverError {
            code: body.code.clone(),
            message: body.message.clone(),
            is_quota,
            is_auth,
        })
    } else {
        anyhow::anyhow!("MirrorUploadX ({}): {}", body.code, body.message)
    };
    ClassifiedMuxError { err, retryable }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_entry(status: MirrorHostStatus) -> MirrorHostEntry {
        MirrorHostEntry {
            host_name: String::new(),
            status,
            direct_or_fetch_url: None,
        }
    }

    #[test]
    fn test_mux_poll_satisfied_mkv_waits_for_fallbacks_when_vidara_fails() {
        let slugs = provider_slugs_for_role(MuxRole::Mkv, 400 * 1024 * 1024);
        let mut hosts = HashMap::from([
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Failed)),
            ("byse".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("mirroredto".to_string(), mk_entry(MirrorHostStatus::Pending)),
            ("earnvids".to_string(), mk_entry(MirrorHostStatus::Pending)),
            ("voe".to_string(), mk_entry(MirrorHostStatus::Pending)),
        ]);

        // Only 2 of 3 MKV streaming servers succeeded and mirroredto is still pending -> keep polling
        assert!(!is_mux_poll_satisfied(&hosts, MuxRole::Mkv, &slugs, Duration::from_secs(30)));

        // Once fallback stream (earnvids) + mirroredto settle, MKV polling finishes cleanly
        // even if slow secondary hosts like filester are still pending after 25s
        hosts.insert("earnvids".to_string(), mk_entry(MirrorHostStatus::Success));
        hosts.insert("voe".to_string(), mk_entry(MirrorHostStatus::Failed));
        hosts.insert("mirroredto".to_string(), mk_entry(MirrorHostStatus::Success));
        assert!(is_mux_poll_satisfied(&hosts, MuxRole::Mkv, &slugs, Duration::from_secs(30)));
    }

    #[test]
    fn test_mux_poll_satisfied_mkv_finishes_fast_once_top3_and_gdrive_done() {
        let slugs = provider_slugs_for_role(MuxRole::Mkv, 400 * 1024 * 1024);
        let hosts = HashMap::from([
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("byse".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("earnvids".to_string(), mk_entry(MirrorHostStatus::Pending)),
            ("filester".to_string(), mk_entry(MirrorHostStatus::Pending)),
        ]);

        // Inside 25s grace period: give secondary mirrors a short window
        assert!(!is_mux_poll_satisfied(&hosts, MuxRole::Mkv, &slugs, Duration::from_secs(10)));
        // After 25s: top-3 MKV streams + google-drive are already ready -> finish cleanly
        assert!(is_mux_poll_satisfied(&hosts, MuxRole::Mkv, &slugs, Duration::from_secs(26)));
    }

    #[test]
    fn test_map_mux_task_status_treats_provider_unavailable_as_failed() {
        assert_eq!(map_mux_task_status("succeeded"), MirrorHostStatus::Success);
        assert_eq!(map_mux_task_status("retrying"), MirrorHostStatus::Retrying);
        assert_eq!(map_mux_task_status("queued"), MirrorHostStatus::Pending);
        assert_eq!(map_mux_task_status("processing"), MirrorHostStatus::Pending);
        assert_eq!(map_mux_task_status("provider_unavailable"), MirrorHostStatus::Failed);
        assert_eq!(map_mux_task_status("rate_limited"), MirrorHostStatus::Failed);
        assert_eq!(map_mux_task_status("credentials_required"), MirrorHostStatus::Failed);
    }

    #[test]
    fn test_mux_poll_satisfied_mkv_skips_mirrored_and_slow_vidara_once_3_streams_and_gdrive_ready() {
        let slugs = provider_slugs_for_role(MuxRole::Mkv, 400 * 1024 * 1024);
        assert!(!slugs.contains(&"uqload"));
        // Case A: Vidara failed (e.g. provider_unavailable), but 3 streams + GDrive already succeeded
        let hosts_vidara_failed = HashMap::from([
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Failed)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("byse".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("earnvids".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("mirroredto".to_string(), mk_entry(MirrorHostStatus::Pending)),
        ]);
        // Never wait on mirroredto when 3 streams + GDrive already succeeded
        assert!(is_mux_poll_satisfied(
            &hosts_vidara_failed,
            MuxRole::Mkv,
            &slugs,
            Duration::from_secs(26)
        ));

        // Case B: Vidara hung/pending while 3 streams + GDrive already succeeded -> short 40s cap only
        let hosts_vidara_hung = HashMap::from([
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Retrying)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("byse".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("voe".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
        ]);
        assert!(!is_mux_poll_satisfied(
            &hosts_vidara_hung,
            MuxRole::Mkv,
            &slugs,
            Duration::from_secs(30)
        ));
        assert!(is_mux_poll_satisfied(
            &hosts_vidara_hung,
            MuxRole::Mkv,
            &slugs,
            Duration::from_secs(41)
        ));

        // Case C: `byse-sx` omitted by MirrorUploadX (maintenance) + `earnvids` failed -> `voe` settles cleanly before 40s
        let hosts_byse_maintenance = HashMap::from([
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("earnvids".to_string(), mk_entry(MirrorHostStatus::Failed)),
            ("voe".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
        ]);
        assert!(is_mux_poll_satisfied(
            &hosts_byse_maintenance,
            MuxRole::Mkv,
            &slugs,
            Duration::from_secs(26)
        ));
    }

    #[test]
    fn test_mux_poll_satisfied_waits_120s_for_byse_and_45s_for_pixeldrain() {
        let slugs = provider_slugs_for_role(MuxRole::Mp4, 400 * 1024 * 1024);
        assert!(slugs.contains(&"pixeldrain"));

        // Case A: Byse still Pending while other streams & gdrive & pixeldrain are Success -> wait up to 120s
        let hosts_byse_pending = HashMap::from([
            ("byse".to_string(), mk_entry(MirrorHostStatus::Pending)),
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("earnvids".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("pixeldrain".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("mirroredto".to_string(), mk_entry(MirrorHostStatus::Success)),
        ]);
        assert!(!is_mux_poll_satisfied(
            &hosts_byse_pending,
            MuxRole::Mp4,
            &slugs,
            Duration::from_secs(60)
        ));
        assert!(!is_mux_poll_satisfied(
            &hosts_byse_pending,
            MuxRole::Mp4,
            &slugs,
            Duration::from_secs(119)
        ));
        assert!(is_mux_poll_satisfied(
            &hosts_byse_pending,
            MuxRole::Mp4,
            &slugs,
            Duration::from_secs(120)
        ));

        // Case B: Byse failed on MirrorUploadX -> keep waiting up to 60s for Mirrored.to so Byse rescue can check it
        let hosts_byse_failed_mirrored_pending = HashMap::from([
            ("byse".to_string(), mk_entry(MirrorHostStatus::Failed)),
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("earnvids".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("pixeldrain".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("mirroredto".to_string(), mk_entry(MirrorHostStatus::Pending)),
        ]);
        assert!(!is_mux_poll_satisfied(
            &hosts_byse_failed_mirrored_pending,
            MuxRole::Mp4,
            &slugs,
            Duration::from_secs(30)
        ));
        assert!(is_mux_poll_satisfied(
            &hosts_byse_failed_mirrored_pending,
            MuxRole::Mp4,
            &slugs,
            Duration::from_secs(60)
        ));

        // Case C: Byse & streams & gdrive ready, Pixeldrain still Pending -> wait up to 45s
        let hosts_pixeldrain_pending = HashMap::from([
            ("byse".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("vidara".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("streamorigin".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("earnvids".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("pixeldrain".to_string(), mk_entry(MirrorHostStatus::Pending)),
            ("googledrive".to_string(), mk_entry(MirrorHostStatus::Success)),
            ("mirroredto".to_string(), mk_entry(MirrorHostStatus::Success)),
        ]);
        assert!(!is_mux_poll_satisfied(
            &hosts_pixeldrain_pending,
            MuxRole::Mp4,
            &slugs,
            Duration::from_secs(40)
        ));
        assert!(is_mux_poll_satisfied(
            &hosts_pixeldrain_pending,
            MuxRole::Mp4,
            &slugs,
            Duration::from_secs(45)
        ));
    }

    #[test]
    fn test_format_mux_quota_summary_and_wib_conversion() {
        assert_eq!(
            format_utc_iso_to_wib("2026-12-30T04:07:47.915Z").as_deref(),
            Some("30 Des 11:07:47 WIB")
        );
        // Cross-day UTC -> WIB check (18:30 UTC Dec 30 = 01:30 WIB Dec 31)
        assert_eq!(
            format_utc_iso_to_wib("2026-12-30T18:30:05Z").as_deref(),
            Some("31 Des 01:30:05 WIB")
        );

        let full_quota = MuxUploadQuotaData {
            limits: MuxQuotaLimits {
                max_file_bytes: 5_368_709_120,
                max_daily_files: 100,
                max_concurrent_uploads: 10,
                max_mirrors_per_file: 50,
            },
            usage: MuxQuotaUsage {
                files_today: 100,
                active_uploads: 0,
            },
            remaining: MuxQuotaRemaining {
                files_today: 0,
                concurrent_uploads: 10,
            },
            next_file_slot_at: Some("2026-12-30T04:07:47.915Z".to_string()),
        };
        assert_eq!(
            format_mux_quota_summary("MirrorUploadX", &full_quota),
            "MirrorUploadX: PENUH 0/100 (terpakai 100) | slot berikutnya 30 Des 11:07:47 WIB"
        );

        let backup_quota = MuxUploadQuotaData {
            limits: full_quota.limits.clone(),
            usage: MuxQuotaUsage {
                files_today: 7,
                active_uploads: 1,
            },
            remaining: MuxQuotaRemaining {
                files_today: 92,
                concurrent_uploads: 9,
            },
            next_file_slot_at: None,
        };
        assert_eq!(
            format_mux_quota_summary("MirrorUploadXBackup", &backup_quota),
            "MirrorUploadXBackup: sisa 92/100 (terpakai 7 + 1 aktif)"
        );
    }
}
