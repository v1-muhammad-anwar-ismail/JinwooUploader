use crate::config::{AppConfig, UploadSettings};
use crate::core::http::{HttpClients, send_with_stall_watchdog};
use crate::core::multipart::build_file_chunk_body;
use crate::core::state::ResumableUploadState;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use indicatif::ProgressBar;
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

const TOKEN_FILE: &str = "gdrive_token.json";

#[derive(Debug, thiserror::Error)]
#[error("Token Google Drive kedaluwarsa/dicabut ({0}). Login ulang browser diperlukan.")]
pub struct TokenAuthExpiredError(pub String);

#[derive(Debug, thiserror::Error)]
#[error("Google Drive API HTTP {status}: {body}")]
struct DriveHttpStatusError {
    status: u16,
    body: String,
}

pub fn is_token_auth_expired(err: &anyhow::Error) -> bool {
    err.downcast_ref::<TokenAuthExpiredError>().is_some()
        || err
            .downcast_ref::<DriveHttpStatusError>()
            .is_some_and(|e| e.status == 401)
}

#[derive(Debug, Clone)]
pub struct GDriveEndpoints {
    pub api_base: String,
    pub upload_base: String,
    pub oauth_token_url: String,
}

impl Default for GDriveEndpoints {
    fn default() -> Self {
        Self {
            api_base: "https://www.googleapis.com".to_string(),
            upload_base: "https://www.googleapis.com".to_string(),
            oauth_token_url: "https://oauth2.googleapis.com/token".to_string(),
        }
    }
}

#[derive(Debug, Deserialize)]
struct ClientSecretWrapper {
    installed: Option<OAuthClientConfig>,
    web: Option<OAuthClientConfig>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct OAuthClientConfig {
    pub client_id: String,
    pub client_secret: String,
    #[serde(default = "default_auth_uri")]
    pub auth_uri: String,
    #[serde(default = "default_token_uri")]
    pub token_uri: String,
    #[serde(default)]
    pub redirect_uris: Vec<String>,
}

fn default_auth_uri() -> String {
    "https://accounts.google.com/o/oauth2/auth".to_string()
}
fn default_token_uri() -> String {
    "https://oauth2.googleapis.com/token".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OAuthToken {
    pub access_token: String,
    #[serde(default = "default_bearer")]
    pub token_type: String,
    #[serde(default)]
    pub refresh_token: String,
    #[serde(default)]
    pub expiry: Option<DateTime<Utc>>,
    #[serde(default)]
    pub expires_in: Option<i64>,
}

fn default_bearer() -> String {
    "Bearer".to_string()
}

#[derive(Debug, Deserialize)]
struct RefreshTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<i64>,
    #[serde(default)]
    token_type: Option<String>,
    #[serde(default)]
    refresh_token: Option<String>,
}

pub fn extract_file_id_from_url(drive_url: &str) -> Option<String> {
    let re = Regex::new(r"(?:/d/|id=)([a-zA-Z0-9_-]{10,})").ok()?;
    re.captures(drive_url)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_string())
}

pub fn resolve_existing_path_from(raw: &str, cwd: &Path) -> PathBuf {
    let direct = PathBuf::from(raw);
    if direct.exists() {
        return direct;
    }

    // Support Windows-style backslashes in config.json (e.g. `Key Drive API\client_secret.json`) on Linux/Unix
    let slash_normalized = raw.replace('\\', "/");
    let raw_path = Path::new(&slash_normalized);
    if raw_path.exists() {
        return raw_path.to_path_buf();
    }

    if !raw_path.is_absolute() {
        for base in [cwd, &cwd.join(".."), &cwd.join("..").join("Go_version_1.0")] {
            let cand = base.join(raw_path);
            if cand.exists() {
                return cand;
            }
        }
    }

    // Also probe relocated Key Drive API folders when config contains an outdated path
    if let Some(fname) = raw.rsplit(['/', '\\']).next().filter(|s| !s.is_empty()) {
        let candidates = [
            cwd.join(fname),
            cwd.join("Key Drive API").join(fname),
            cwd.join("..").join(fname),
            cwd.join("..").join("Key Drive API").join(fname),
            cwd.join("..").join("Go_version_1.0").join(fname),
            cwd.join("..")
                .join("Go_version_1.0")
                .join("Key Drive API")
                .join(fname),
        ];
        for cand in candidates {
            if cand.exists() {
                return cand;
            }
        }
    }

    direct
}

fn resolve_existing_path(raw: &str) -> PathBuf {
    resolve_existing_path_from(raw, Path::new("."))
}

fn load_oauth_client(credentials_path: &str) -> anyhow::Result<OAuthClientConfig> {
    let path = resolve_existing_path(credentials_path);
    let raw = std::fs::read_to_string(&path).map_err(|e| {
        anyhow::anyhow!("Gagal membaca credentials Google Drive '{}': {}", path.display(), e)
    })?;
    let wrapper: ClientSecretWrapper = serde_json::from_str(&raw)?;
    wrapper
        .installed
        .or(wrapper.web)
        .ok_or_else(|| anyhow::anyhow!("Format credentials Google Drive tidak valid (missing installed/web)"))
}

fn token_paths() -> (PathBuf, Option<PathBuf>) {
    let local = PathBuf::from(TOKEN_FILE);
    let legacy = PathBuf::from("..").join("Go_version_1.0").join(TOKEN_FILE);
    if local.exists() {
        (local, None)
    } else if legacy.exists() {
        (local, Some(legacy))
    } else {
        (local, None)
    }
}

fn load_token() -> Option<(OAuthToken, PathBuf)> {
    let (local, legacy) = token_paths();
    let read_path = if local.exists() {
        local.clone()
    } else if let Some(leg) = legacy {
        leg
    } else {
        return None;
    };
    let raw = std::fs::read_to_string(&read_path).ok()?;
    let tok: OAuthToken = serde_json::from_str(&raw).ok()?;
    Some((tok, local))
}

fn save_token(path: &Path, tok: &OAuthToken) {
    if let Ok(json) = serde_json::to_string_pretty(tok) {
        let _ = std::fs::write(path, json);
    }
}

fn token_needs_refresh(tok: &OAuthToken) -> bool {
    if tok.access_token.trim().is_empty() {
        return true;
    }
    match tok.expiry {
        Some(exp) => exp <= Utc::now() + ChronoDuration::minutes(5),
        None => false,
    }
}

pub async fn get_valid_access_token(
    clients: &HttpClients,
    oauth_cfg: &OAuthClientConfig,
    token_url_override: Option<&str>,
    force_refresh: bool,
) -> anyhow::Result<String> {
    let (mut tok, save_path) = load_token().ok_or_else(|| {
        anyhow::Error::new(TokenAuthExpiredError(
            "gdrive_token.json belum ditemukan".to_string(),
        ))
    })?;

    if !force_refresh && !token_needs_refresh(&tok) {
        return Ok(tok.access_token);
    }

    if tok.refresh_token.trim().is_empty() {
        let _ = std::fs::remove_file(&save_path);
        return Err(anyhow::Error::new(TokenAuthExpiredError(
            "Refresh token Google Drive kosong".to_string(),
        )));
    }

    let token_url = token_url_override.unwrap_or(&oauth_cfg.token_uri);
    let resp = clients
        .control
        .post(token_url)
        .form(&[
            ("client_id", oauth_cfg.client_id.as_str()),
            ("client_secret", oauth_cfg.client_secret.as_str()),
            ("refresh_token", tok.refresh_token.as_str()),
            ("grant_type", "refresh_token"),
        ])
        .send()
        .await?;

    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        if text.contains("invalid_grant") || status.as_u16() == 401 {
            let _ = std::fs::remove_file(&save_path);
            return Err(anyhow::Error::new(TokenAuthExpiredError(format!(
                "HTTP {} ({})",
                status, text
            ))));
        }
        anyhow::bail!("Gagal refresh OAuth2 token Google Drive ({}): {}", status, text);
    }

    let refreshed: RefreshTokenResponse = serde_json::from_str(&text)?;
    tok.access_token = refreshed.access_token.clone();
    if let Some(rt) = refreshed.refresh_token
        && !rt.is_empty()
    {
        tok.refresh_token = rt;
    }
    if let Some(tt) = refreshed.token_type {
        tok.token_type = tt;
    }
    if let Some(secs) = refreshed.expires_in {
        tok.expires_in = Some(secs);
        tok.expiry = Some(Utc::now() + ChronoDuration::seconds(secs));
    }
    save_token(&save_path, &tok);
    Ok(tok.access_token)
}

fn prompt_redirect_input(auth_url: &str, pb: Option<&ProgressBar>) -> anyhow::Result<String> {
    let run_prompt = || -> anyhow::Result<String> {
        println!("\n=== LOGIN GOOGLE DRIVE DIPERLUKAN ===");
        println!("Buka URL berikut di browser, izinkan akses, lalu salin URL redirect http://localhost?... :");
        println!("{}\n", auth_url);

        #[cfg(windows)]
        {
            let _ = std::process::Command::new("rundll32")
                .args(["url.dll,FileProtocolHandler", auth_url])
                .spawn();
        }
        #[cfg(all(unix, not(target_os = "macos")))]
        {
            use std::process::Stdio;
            let _ = std::process::Command::new("xdg-open")
                .arg(auth_url)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }
        #[cfg(target_os = "macos")]
        {
            use std::process::Stdio;
            let _ = std::process::Command::new("open")
                .arg(auth_url)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn();
        }

        let redirect_input: String = dialoguer::Input::new()
            .with_prompt("Paste URL redirect (atau parameter code) dari browser")
            .interact_text()?;
        Ok(redirect_input)
    };

    match pb {
        Some(bar) => bar.suspend(run_prompt),
        None => run_prompt(),
    }
}

/// Interactive browser OAuth login if `gdrive_token.json` is missing or expired.
pub async fn interactive_login(clients: &HttpClients, credentials_path: &str) -> anyhow::Result<OAuthToken> {
    interactive_login_with_pb(clients, credentials_path, None).await
}

pub async fn interactive_login_with_pb(
    clients: &HttpClients,
    credentials_path: &str,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<OAuthToken> {
    let oauth_cfg = load_oauth_client(credentials_path)?;
    let redirect_uri = "http://localhost";
    let auth_url = format!(
        "{}?client_id={}&redirect_uri={}&response_type=code&scope={}&access_type=offline&prompt=consent",
        oauth_cfg.auth_uri,
        url::form_urlencoded::byte_serialize(oauth_cfg.client_id.as_bytes()).collect::<String>(),
        url::form_urlencoded::byte_serialize(redirect_uri.as_bytes()).collect::<String>(),
        url::form_urlencoded::byte_serialize(b"https://www.googleapis.com/auth/drive.file").collect::<String>(),
    );

    let redirect_input = prompt_redirect_input(&auth_url, pb)?;

    let code = extract_code_from_redirect(&redirect_input)
        .ok_or_else(|| anyhow::anyhow!("Gagal mengekstrak authorization code dari input Anda"))?;

    let resp = clients
        .control
        .post(&oauth_cfg.token_uri)
        .form(&[
            ("code", code.as_str()),
            ("client_id", oauth_cfg.client_id.as_str()),
            ("client_secret", oauth_cfg.client_secret.as_str()),
            ("redirect_uri", redirect_uri),
            ("grant_type", "authorization_code"),
        ])
        .send()
        .await?;

    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("Gagal menukar authorization code ({}): {}", status, text);
    }

    #[derive(Deserialize)]
    struct ExchangeResp {
        access_token: String,
        #[serde(default)]
        refresh_token: String,
        #[serde(default)]
        token_type: Option<String>,
        #[serde(default)]
        expires_in: Option<i64>,
    }

    let ex: ExchangeResp = serde_json::from_str(&text)?;
    let tok = OAuthToken {
        access_token: ex.access_token,
        token_type: ex.token_type.unwrap_or_else(|| "Bearer".to_string()),
        refresh_token: ex.refresh_token,
        expires_in: ex.expires_in,
        expiry: ex.expires_in.map(|s| Utc::now() + ChronoDuration::seconds(s)),
    };
    save_token(Path::new(TOKEN_FILE), &tok);
    Ok(tok)
}

fn extract_code_from_redirect(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if !trimmed.contains("code=") && !trimmed.starts_with("http") {
        return (!trimmed.is_empty()).then(|| trimmed.to_string());
    }
    if let Ok(parsed) = url::Url::parse(trimmed) {
        for (k, v) in parsed.query_pairs() {
            if k == "code" {
                return Some(v.into_owned());
            }
        }
    }
    let re = Regex::new(r"code=([^&\s]+)").ok()?;
    re.captures(trimmed)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().to_string())
}

pub async fn ensure_public_permission(
    clients: &HttpClients,
    api_base: &str,
    access_token: &str,
    file_id: &str,
) -> anyhow::Result<()> {
    let url = format!("{}/drive/v3/files/{}/permissions", api_base.trim_end_matches('/'), file_id);
    let resp = clients
        .control
        .post(&url)
        .bearer_auth(access_token)
        .json(&serde_json::json!({
            "type": "anyone",
            "role": "reader"
        }))
        .send()
        .await?;

    if !resp.status().is_success() {
        let st = resp.status();
        let body = resp.text().await.unwrap_or_default();
        anyhow::bail!("Google Drive menolak pengubahan permission ({}): {}", st, body);
    }
    Ok(())
}

async fn get_or_create_folder(
    clients: &HttpClients,
    api_base: &str,
    access_token: &str,
    folder_name: &str,
) -> anyhow::Result<String> {
    let query = format!(
        "name='{}' and mimeType='application/vnd.google-apps.folder' and trashed=false",
        folder_name.replace('\'', "\\'")
    );
    let req_url = format!(
        "{}/drive/v3/files?q={}&fields=files(id,name)",
        api_base.trim_end_matches('/'),
        url::form_urlencoded::byte_serialize(query.as_bytes()).collect::<String>()
    );

    let resp = clients
        .control
        .get(&req_url)
        .bearer_auth(access_token)
        .send()
        .await?;

    let status = resp.status();
    let body = resp.text().await?;
    if !status.is_success() {
        return Err(anyhow::Error::new(DriveHttpStatusError {
            status: status.as_u16(),
            body,
        }));
    }

    #[derive(Deserialize)]
    struct ListResp {
        #[serde(default)]
        files: Vec<FileItem>,
    }
    #[derive(Deserialize)]
    struct FileItem {
        id: String,
    }

    let list: ListResp = serde_json::from_str(&body)?;
    if let Some(first) = list.files.first() {
        return Ok(first.id.clone());
    }

    let create_url = format!("{}/drive/v3/files", api_base.trim_end_matches('/'));
    let resp_create = clients
        .control
        .post(&create_url)
        .bearer_auth(access_token)
        .json(&serde_json::json!({
            "name": folder_name,
            "mimeType": "application/vnd.google-apps.folder"
        }))
        .send()
        .await?;

    let c_status = resp_create.status();
    let c_body = resp_create.text().await?;
    if !c_status.is_success() {
        return Err(anyhow::Error::new(DriveHttpStatusError {
            status: c_status.as_u16(),
            body: c_body,
        }));
    }

    let created: FileItem = serde_json::from_str(&c_body)?;
    Ok(created.id)
}

/// Uploads a file to Google Drive using TRUE chunked resumable upload (default 32 MiB chunks)
/// with persistent `.jinwoo_state` recovery, HTTP `308` offset reconciliation, automatic OAuth
/// token refresh across multi-hour runs, and automatic `anyone/reader` public sharing.
async fn ensure_token_or_relogin(
    clients: &HttpClients,
    credentials_path: &str,
    oauth_cfg: &OAuthClientConfig,
    pb: Option<&ProgressBar>,
    force_refresh: bool,
) -> anyhow::Result<String> {
    match get_valid_access_token(clients, oauth_cfg, None, force_refresh).await {
        Ok(tok) => Ok(tok),
        Err(e) if is_token_auth_expired(&e) => {
            let notice = format!(
                "\n[GDrive] Token kedaluwarsa/invalid ({}). Membuka login browser...",
                e
            );
            match pb {
                Some(bar) => bar.suspend(|| println!("{}", notice)),
                None => println!("{}", notice),
            }
            let _ = std::fs::remove_file(TOKEN_FILE);
            let new_tok = interactive_login_with_pb(clients, credentials_path, pb).await?;
            Ok(new_tok.access_token)
        }
        Err(e) => Err(e),
    }
}

/// Validates / refreshes the cached Google Drive OAuth session upfront (before an unattended
/// Auto/Sleep run starts), launching interactive browser login if the token is missing or expired.
pub async fn ensure_valid_session(clients: &HttpClients, cfg: &AppConfig) -> anyhow::Result<()> {
    let Some(credentials_path) = cfg.get_key("GoogleDrive") else {
        return Ok(());
    };
    let oauth_cfg = load_oauth_client(&credentials_path)?;
    let _ = ensure_token_or_relogin(clients, &credentials_path, &oauth_cfg, None, false).await?;
    Ok(())
}

pub async fn upload_google_drive(
    clients: &HttpClients,
    cfg: &AppConfig,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<String> {
    let credentials_path = cfg
        .get_key("GoogleDrive")
        .ok_or_else(|| anyhow::anyhow!("Konfigurasi GoogleDrive (path credentials.json) belum diisi"))?;

    let oauth_cfg = load_oauth_client(&credentials_path)?;
    // Validate/refresh cached token upfront; automatically launch interactive login
    // in the browser when missing, empty, or expired/revoked (invalid_grant).
    let _ = ensure_token_or_relogin(clients, &credentials_path, &oauth_cfg, pb, false).await?;

    upload_google_drive_with_endpoints(
        clients,
        &oauth_cfg,
        &GDriveEndpoints::default(),
        &cfg.upload_settings,
        file_path,
        file_name,
        file_size,
        pb,
        |force| {
            let clients = clients.clone();
            let oauth_cfg = oauth_cfg.clone();
            let creds = credentials_path.clone();
            let pb_owned = pb.cloned();
            async move {
                ensure_token_or_relogin(&clients, &creds, &oauth_cfg, pb_owned.as_ref(), force).await
            }
        },
    )
    .await
}

/// Core chunked resumable uploader, parameterized over endpoints and token provider so it can be
/// unit/integration-tested deterministically against a local mock server with simulated disconnects.
pub async fn upload_google_drive_with_endpoints<F, Fut>(
    clients: &HttpClients,
    _oauth_cfg: &OAuthClientConfig,
    endpoints: &GDriveEndpoints,
    settings: &UploadSettings,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
    get_token: F,
) -> anyhow::Result<String>
where
    F: Fn(bool) -> Fut,
    Fut: std::future::Future<Output = anyhow::Result<String>>,
{
    let state_path = ResumableUploadState::state_file_for("gdrive", file_path);
    let mod_secs = ResumableUploadState::file_modified_secs(file_path);

    let mut token = get_token(false).await?;
    let mut session_uri: Option<String> = None;
    let mut offset: u64 = 0;

    // 1. Attempt recovery from previous interrupted session if file hasn't changed
    if let Some(saved) = ResumableUploadState::load(&state_path)
        && saved.file_size == file_size
        && saved.file_modified_secs == mod_secs
        && !saved.session_uri.is_empty()
    {
        match probe_resumable_offset(clients, &saved.session_uri, file_size, &token).await {
            Ok(ProbeOutcome::ResumeAt(srv_off)) => {
                session_uri = Some(saved.session_uri);
                offset = srv_off;
                if let Some(bar) = pb {
                    bar.set_position(offset);
                }
            }
            Ok(ProbeOutcome::AlreadyCompleted(file_id)) => {
                ResumableUploadState::clear(&state_path);
                let _ = ensure_public_permission(clients, &endpoints.api_base, &token, &file_id).await;
                return Ok(format!("https://drive.google.com/file/d/{}/view", file_id));
            }
            Ok(ProbeOutcome::SessionExpired) | Err(_) => {
                ResumableUploadState::clear(&state_path);
            }
        }
    }

    // 2. Initiate new resumable session if needed (re-auth + retry once on 401)
    let session_uri = match session_uri {
        Some(u) => u,
        None => {
            let mut auth_try = 0u8;
            loop {
                let folder_id = match get_or_create_folder(
                    clients,
                    &endpoints.api_base,
                    &token,
                    &settings.gdrive_folder_name,
                )
                .await
                {
                    Ok(id) => id,
                    Err(e) if is_token_auth_expired(&e) && auth_try == 0 => {
                        auth_try += 1;
                        token = get_token(true).await?;
                        continue;
                    }
                    Err(e) => return Err(e),
                };

                let init_url = format!(
                    "{}/upload/drive/v3/files?uploadType=resumable",
                    endpoints.upload_base.trim_end_matches('/')
                );

                let resp_init = clients
                    .control
                    .post(&init_url)
                    .bearer_auth(&token)
                    .header("X-Upload-Content-Type", "application/octet-stream")
                    .header("X-Upload-Content-Length", file_size.to_string())
                    .json(&serde_json::json!({
                        "name": file_name,
                        "parents": [folder_id]
                    }))
                    .send()
                    .await?;

                if resp_init.status().as_u16() == 401 && auth_try == 0 {
                    auth_try += 1;
                    token = get_token(true).await?;
                    continue;
                }

                if !resp_init.status().is_success() {
                    let st = resp_init.status();
                    let b = resp_init.text().await.unwrap_or_default();
                    anyhow::bail!("Google Drive menolak inisiasi resumable ({}): {}", st, b);
                }

                let uri = resp_init
                    .headers()
                    .get(reqwest::header::LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| anyhow::anyhow!("Header Location session URI Google Drive kosong"))?
                    .to_string();

                let state = ResumableUploadState {
                    provider: "gdrive".to_string(),
                    file_path: file_path.to_string_lossy().into_owned(),
                    file_size,
                    file_modified_secs: mod_secs,
                    session_uri: uri.clone(),
                    bytes_uploaded: 0,
                    folder_id: Some(folder_id),
                };
                let _ = state.save(&state_path);
                break uri;
            }
        }
    };

    // Google Drive requires chunk sizes to be multiples of 256 KiB (except final chunk).
    let chunk_size = (settings.chunk_size_mb.max(1) * 4) * 256 * 1024;
    let stall_timeout = Duration::from_secs(settings.stall_timeout_secs.max(30));
    let max_retries = settings.max_retries_per_chunk.max(3);

    // 3. Chunked upload loop
    let mut consecutive_failures: u32 = 0;
    let mut force_refresh = false;
    let file_id = loop {
        // Handle 0-byte edge case cleanly
        let current_len = if file_size == 0 {
            0
        } else {
            chunk_size.min(file_size - offset)
        };

        token = get_token(force_refresh).await?;
        force_refresh = false;
        if let Some(bar) = pb {
            bar.set_position(offset);
        }

        let body = build_file_chunk_body(
            file_path,
            offset,
            current_len,
            pb.cloned(),
            stall_timeout,
        )
        .await?;

        let mut req = clients
            .upload
            .put(&session_uri)
            .bearer_auth(&token)
            .header("Content-Type", "application/octet-stream")
            .header("Content-Length", current_len.to_string())
            .body(body);

        if file_size > 0 {
            let end = offset + current_len - 1;
            req = req.header(
                "Content-Range",
                format!("bytes {}-{}/{}", offset, end, file_size),
            );
        }

        let send_res = send_with_stall_watchdog(req, offset + current_len, pb, stall_timeout).await;
        match send_res {
            Ok(resp) => {
                let status = resp.status();
                let code = status.as_u16();
                if code == 200 || code == 201 {
                    let body_text = resp.text().await.unwrap_or_default();
                    let val: serde_json::Value = serde_json::from_str(&body_text).map_err(|e| {
                        anyhow::anyhow!("Upload selesai namun gagal parse respon JSON Drive: {} ({})", e, body_text)
                    })?;
                    let id = val
                        .get("id")
                        .and_then(|v| v.as_str())
                        .ok_or_else(|| anyhow::anyhow!("ID file Google Drive tidak ditemukan di respon: {}", body_text))?
                        .to_string();
                    break id;
                } else if code == 308 {
                    consecutive_failures = 0;
                    let next_off = parse_range_header(resp.headers())
                        .map(|last| last + 1)
                        .unwrap_or(offset + current_len);
                    offset = next_off.min(file_size);
                    let _ = ResumableUploadState {
                        provider: "gdrive".to_string(),
                        file_path: file_path.to_string_lossy().into_owned(),
                        file_size,
                        file_modified_secs: mod_secs,
                        session_uri: session_uri.clone(),
                        bytes_uploaded: offset,
                        folder_id: None,
                    }
                    .save(&state_path);
                    continue;
                } else if code == 401 {
                    // Refresh OAuth token and retry same offset
                    consecutive_failures += 1;
                    if consecutive_failures > max_retries {
                        anyhow::bail!("Google Drive 401 berulang kali di offset {}", offset);
                    }
                    force_refresh = true;
                    continue;
                } else if code == 404 || code == 410 {
                    ResumableUploadState::clear(&state_path);
                    anyhow::bail!("Session URI Google Drive kedaluwarsa (HTTP {}); jalankan ulang upload.", code);
                } else if code == 429 || (500..600).contains(&code) {
                    consecutive_failures += 1;
                    if consecutive_failures > max_retries {
                        let txt = resp.text().await.unwrap_or_default();
                        anyhow::bail!("Google Drive gagal permanen di offset {} (HTTP {}): {}", offset, code, txt);
                    }
                } else {
                    let txt = resp.text().await.unwrap_or_default();
                    anyhow::bail!("Google Drive menolak chunk di offset {} (HTTP {}): {}", offset, code, txt);
                }
            }
            Err(e) => {
                consecutive_failures += 1;
                if consecutive_failures > max_retries {
                    anyhow::bail!(
                        "Koneksi Google Drive terputus melebihi batas retry ({}x) di offset {}: {}",
                        max_retries,
                        offset,
                        e
                    );
                }
            }
        }

        // Exponential backoff + offset reconciliation via `Content-Range: bytes */total`
        let wait_secs = (2u64.pow(consecutive_failures.min(5))).min(60);
        tokio::time::sleep(Duration::from_secs(wait_secs)).await;
        if let Ok(ProbeOutcome::ResumeAt(srv_off)) =
            probe_resumable_offset(clients, &session_uri, file_size, &token).await
        {
            offset = srv_off;
        }
    };

    ResumableUploadState::clear(&state_path);
    if let Err(e) = ensure_public_permission(clients, &endpoints.api_base, &token, &file_id).await {
        eprintln!("⚠️ Peringatan: Gagal set permission publik Google Drive ({}): {}", file_id, e);
    }

    Ok(format!("https://drive.google.com/file/d/{}/view", file_id))
}

enum ProbeOutcome {
    ResumeAt(u64),
    AlreadyCompleted(String),
    SessionExpired,
}

async fn probe_resumable_offset(
    clients: &HttpClients,
    session_uri: &str,
    file_size: u64,
    token: &str,
) -> anyhow::Result<ProbeOutcome> {
    let resp = clients
        .control
        .put(session_uri)
        .bearer_auth(token)
        .header("Content-Length", "0")
        .header("Content-Range", format!("bytes */{}", file_size))
        .send()
        .await?;

    let code = resp.status().as_u16();
    if code == 308 {
        let next = parse_range_header(resp.headers())
            .map(|last| last + 1)
            .unwrap_or(0);
        return Ok(ProbeOutcome::ResumeAt(next.min(file_size)));
    }
    if code == 200 || code == 201 {
        let txt = resp.text().await.unwrap_or_default();
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(&txt)
            && let Some(id) = v.get("id").and_then(|x| x.as_str())
        {
            return Ok(ProbeOutcome::AlreadyCompleted(id.to_string()));
        }
    }
    if code == 404 || code == 410 {
        return Ok(ProbeOutcome::SessionExpired);
    }
    anyhow::bail!("Probe offset mengembalikan HTTP {}", code)
}

fn parse_range_header(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let range_val = headers.get(reqwest::header::RANGE)?.to_str().ok()?;
    // Expected: "bytes=0-1234567"
    let dash_part = range_val.split('-').nth(1)?;
    dash_part.trim().parse::<u64>().ok()
}
