use crate::config::{AppConfig, CONFIG_FILE};
use crate::core::http::HttpClients;
use crate::providers::gdrive::extract_file_id_from_url;
pub use crate::providers::{
    extract_cookie_value, is_cloudflare_challenge_html, is_server_outage_status,
    looks_like_cookie_string, upsert_cookie_value,
};
use regex::Regex;
use reqwest::header::SET_COOKIE;
use serde::Deserialize;
use std::path::Path;

const DEFAULT_ACEFILE_BASE: &str = "https://acefile.co";
const SESSION_PROBE_GDRIVE_ID: &str = "jinwoo_probe_000000000";

#[derive(Debug, thiserror::Error)]
#[error("Sesi / cookie Acefile kedaluwarsa atau ditolak: {0}")]
pub struct AcefileCookieInvalidError(pub String);

pub fn is_acefile_cookie_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<AcefileCookieInvalidError>().is_some()
}

pub fn print_acefile_cookie_guide() {
    use console::style;

    println!(
        "\n{}",
        style("=== PANDUAN MENGAMBIL acefile_cookie BARU ===").cyan().bold()
    );
    println!("  1. Buka {} di browser (Chrome/Edge) dan pastikan sudah login.", style("https://acefile.co/upload/remote").green());
    println!("  2. Tekan {} (DevTools) -> buka tab {} -> tekan {} untuk reload.", style("F12").cyan().bold(), style("Network").cyan().bold(), style("F5").cyan().bold());
    println!("  3. Klik request paling atas ({} / {}), lalu lihat bagian {}.", style("remote").cyan(), style("acefile.co").cyan(), style("Headers -> Request Headers").cyan().bold());
    println!("  4. Salin seluruh isi baris {} (pastikan memuat {}, {}, dan {} jika ada).", style("Cookie:").yellow().bold(), style("ps_sess=").green(), style("ace_csrf=").green(), style("cf_clearance=").green());
    println!(
        "  {} Catatan: cookie {} bersifat HttpOnly (tidak selalu tampil di document.cookie), jadi paling aman salin dari tab Network -> Request Headers -> Cookie:",
        style("ℹ").cyan(),
        style("ps_sess").cyan()
    );
    println!(
        "{}",
        style("============================================").cyan().bold()
    );
}

#[derive(Debug, Deserialize)]
struct AcefileRemoteResp {
    #[serde(default)]
    error: i64,
    #[serde(default)]
    link: String,
    #[serde(default)]
    msg: String,
    #[serde(default)]
    token: String,
}

fn is_acefile_auth_redirect_url(url: &str) -> bool {
    let low = url.to_ascii_lowercase();
    low.contains("/login")
        || low.contains("/signin")
        || low.contains("/altlogin")
        || low.contains("altlogin/")
        || low.contains("/auth/")
        || low.contains("account.acefile.")
}

fn is_acefile_login_html(lower_html: &str) -> bool {
    is_cloudflare_challenge_html(lower_html)
        || lower_html.contains("name=\"password\"")
        || lower_html.contains("/auth/login")
        || lower_html.contains("sign in")
        || lower_html.contains("gb_login_btn")
        || lower_html.contains("altlogin/login")
        || lower_html.contains("login rclone")
        || lower_html.contains("the action you have requested is not allowed")
}

fn is_acefile_auth_msg(msg: &str) -> bool {
    let msg_low = msg.to_ascii_lowercase();
    if msg_low.contains("file not found") {
        return false;
    }
    msg_low.contains("login")
        || msg_low.contains("session")
        || msg_low.contains("csrf")
        || msg_low.contains("token")
        || msg_low.contains("expired")
        || msg_low.contains("auth")
        || msg_low.contains("cookie")
        || msg_low.contains("forbidden")
        || msg_low.contains("not allowed")
        || msg.trim().is_empty()
}

fn extract_fresh_csrf(headers: &reqwest::header::HeaderMap, html: &str) -> Option<String> {
    for val in headers.get_all(SET_COOKIE) {
        if let Ok(s) = val.to_str()
            && let Some(first_pair) = s.split(';').next()
            && let Some((k, v)) = first_pair.trim().split_once('=')
            && k.trim().eq_ignore_ascii_case("ace_csrf")
        {
            let token = v.trim();
            if !token.is_empty() {
                return Some(token.to_string());
            }
        }
    }

    let re = Regex::new(r#"(?i)csrf_hash\s*=\s*["']([A-Za-z0-9._-]+)["']"#).ok()?;
    re.captures(html)
        .and_then(|c| c.get(1))
        .map(|m| m.as_str().trim().to_string())
        .filter(|s| !s.is_empty())
}

fn derive_remote_urls(cfg: &AppConfig) -> (String, String, String) {
    let post_endpoint = cfg
        .get_key("AcefileRemoteEndpoint")
        .unwrap_or_else(|| format!("{}/upload/process_remote_upload", DEFAULT_ACEFILE_BASE));
    let base = if let Some(pos) = post_endpoint.find("/upload/") {
        post_endpoint[..pos].trim_end_matches('/').to_string()
    } else if let Ok(parsed) = url::Url::parse(&post_endpoint) {
        format!(
            "{}://{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or("acefile.co")
        )
    } else {
        DEFAULT_ACEFILE_BASE.to_string()
    };
    let remote_page_url = format!("{}/upload/remote", base);
    (base, remote_page_url, post_endpoint)
}

/// Verifies `web_sessions.acefile_cookie` against both `GET /upload/remote` and a harmless
/// `POST /upload/process_remote_upload` probe before an unattended Auto/Sleep queue starts.
pub async fn verify_acefile_session(clients: &HttpClients, cfg: &AppConfig) -> anyhow::Result<()> {
    let (_base, remote_page_url, post_endpoint) = derive_remote_urls(cfg);
    verify_acefile_session_with_endpoints(clients, cfg, &remote_page_url, Some(&post_endpoint))
        .await
        .map(|_| ())
}

/// Verifies `web_sessions.acefile_cookie` and automatically persists any rotated `ace_csrf` token.
pub async fn verify_and_refresh_acefile_session(
    clients: &HttpClients,
    cfg: &mut AppConfig,
) -> anyhow::Result<bool> {
    let (_base, remote_page_url, post_endpoint) = derive_remote_urls(cfg);
    let refreshed_cookie = verify_acefile_session_with_endpoints(
        clients,
        cfg,
        &remote_page_url,
        Some(&post_endpoint),
    )
    .await?;

    if let Some(updated_cookie) = refreshed_cookie {
        let save_path = cfg
            .loaded_config_path
            .clone()
            .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
        let _ = cfg.save_acefile_cookie(&save_path, &updated_cookie);
        cfg.web_sessions.acefile_cookie = updated_cookie;
        return Ok(true);
    }

    Ok(false)
}

pub async fn verify_acefile_session_with_url(
    clients: &HttpClients,
    cfg: &AppConfig,
    remote_page_url: &str,
) -> anyhow::Result<()> {
    verify_acefile_session_with_endpoints(clients, cfg, remote_page_url, None)
        .await
        .map(|_| ())
}

pub async fn verify_acefile_session_with_endpoints(
    clients: &HttpClients,
    cfg: &AppConfig,
    remote_page_url: &str,
    remote_post_endpoint: Option<&str>,
) -> anyhow::Result<Option<String>> {
    let raw_cookie = cfg.web_sessions.acefile_cookie.trim();
    if raw_cookie.is_empty() {
        return Err(anyhow::Error::new(AcefileCookieInvalidError(
            "`web_sessions.acefile_cookie` masih kosong".to_string(),
        )));
    }
    let orig_ctoken = extract_cookie_value(raw_cookie, "ace_csrf").ok_or_else(|| {
        anyhow::Error::new(AcefileCookieInvalidError(
            "Cookie `ace_csrf` tidak ditemukan di `acefile_cookie`".to_string(),
        ))
    })?;
    if extract_cookie_value(raw_cookie, "ps_sess").is_none() {
        return Err(anyhow::Error::new(AcefileCookieInvalidError(
            "Cookie `ps_sess` tidak ditemukan di `acefile_cookie` (pastikan salin dari DevTools Network -> Request Headers -> Cookie)".to_string(),
        )));
    }

    let (mut effective_cookie, mut effective_ctoken, mut updated) =
        check_remote_page(&clients.stateless, remote_page_url, raw_cookie, &orig_ctoken).await?;

    if let Some(post_url) = remote_post_endpoint {
        let base_url = remote_page_url
            .split("/upload/")
            .next()
            .unwrap_or(DEFAULT_ACEFILE_BASE)
            .trim_end_matches('/');
        let probe_res = send_remote_post_raw(
            &clients.stateless,
            post_url,
            base_url,
            &effective_cookie,
            SESSION_PROBE_GDRIVE_ID,
            &effective_ctoken,
        )
        .await?;

        match probe_res {
            RemotePostOutcome::Ok(_, maybe_next_token) | RemotePostOutcome::NonAuthRemoteError(_, maybe_next_token) => {
                if let Some(next_tok) = maybe_next_token
                    && !next_tok.is_empty()
                    && next_tok != effective_ctoken
                {
                    effective_ctoken = next_tok;
                    effective_cookie = upsert_cookie_value(&effective_cookie, "ace_csrf", &effective_ctoken);
                    updated = true;
                }
            }
            RemotePostOutcome::CsrfOrAuthRetryable(reason) => {
                return Err(anyhow::Error::new(AcefileCookieInvalidError(reason)));
            }
            RemotePostOutcome::CookieInvalid(reason) => {
                return Err(anyhow::Error::new(AcefileCookieInvalidError(reason)));
            }
            RemotePostOutcome::FatalHttp(msg) => {
                anyhow::bail!("{}", msg);
            }
        }
    }

    if updated {
        Ok(Some(effective_cookie))
    } else {
        Ok(None)
    }
}

async fn check_remote_page(
    client: &reqwest::Client,
    remote_page_url: &str,
    cookie: &str,
    orig_ctoken: &str,
) -> anyhow::Result<(String, String, bool)> {
    let resp = client
        .get(remote_page_url)
        .header("Cookie", cookie)
        .send()
        .await?;
    let status = resp.status();
    let final_url = resp.url().to_string();
    let headers = resp.headers().clone();
    let html = resp.text().await?;
    let low = html.to_ascii_lowercase();

    if is_server_outage_status(status) {
        anyhow::bail!("Server Acefile sedang gangguan/timeout (HTTP {})", status);
    }
    if is_acefile_auth_redirect_url(&final_url) {
        return Err(anyhow::Error::new(AcefileCookieInvalidError(format!(
            "Acefile mengarahkan ke halaman login ({}) — `ps_sess` kedaluwarsa",
            final_url
        ))));
    }
    if status.as_u16() == 401 || status.as_u16() == 403 {
        let hint = if low.contains("cloudflare") || low.contains("just a moment") {
            "Cloudflare challenge / cf_clearance kedaluwarsa"
        } else {
            "HTTP 401/403 ditolak server"
        };
        return Err(anyhow::Error::new(AcefileCookieInvalidError(hint.to_string())));
    }
    if !status.is_success() {
        anyhow::bail!("Gagal mengecek halaman remote Acefile (HTTP {})", status);
    }

    if is_cloudflare_challenge_html(&low) || !low.contains("process_remote_upload") {
        return Err(anyhow::Error::new(AcefileCookieInvalidError(
            "Sesi login Acefile tidak aktif pada halaman /upload/remote (dialihkan ke halaman login)".to_string(),
        )));
    }

    if let Some(fresh_csrf) = extract_fresh_csrf(&headers, &html)
        && fresh_csrf != orig_ctoken
    {
        let refreshed_cookie = upsert_cookie_value(cookie, "ace_csrf", &fresh_csrf);
        return Ok((refreshed_cookie, fresh_csrf, true));
    }

    Ok((cookie.to_string(), orig_ctoken.to_string(), false))
}

enum RemotePostOutcome {
    Ok(String, Option<String>),
    NonAuthRemoteError(String, Option<String>),
    CsrfOrAuthRetryable(String),
    CookieInvalid(String),
    FatalHttp(String),
}

async fn send_remote_post_raw(
    client: &reqwest::Client,
    endpoint_url: &str,
    base_trimmed: &str,
    cookie: &str,
    file_id: &str,
    ctoken: &str,
) -> anyhow::Result<RemotePostOutcome> {
    let resp = client
        .post(endpoint_url)
        .header("Cookie", cookie)
        .header("Origin", base_trimmed)
        .header("Referer", format!("{}/upload/remote", base_trimmed))
        .header("X-Requested-With", "XMLHttpRequest")
        .form(&[
            ("rkey", "false"),
            ("id", file_id),
            ("ctoken", ctoken),
        ])
        .send()
        .await?;

    let status = resp.status();
    let final_url = resp.url().to_string();
    let headers = resp.headers().clone();
    let text = resp.text().await?;
    let lower = text.to_ascii_lowercase();

    let next_cookie_csrf = extract_fresh_csrf(&headers, &text);

    if is_server_outage_status(status) {
        return Ok(RemotePostOutcome::FatalHttp(format!(
            "Server Acefile sedang gangguan/timeout (HTTP {})",
            status
        )));
    }
    if is_acefile_auth_redirect_url(&final_url) {
        return Ok(RemotePostOutcome::CookieInvalid(format!(
            "Acefile mengarahkan ke halaman login ({}) — `ps_sess` kedaluwarsa",
            final_url
        )));
    }

    if !status.is_success() {
        if status.as_u16() == 403 && lower.contains("the action you have requested is not allowed") {
            return Ok(RemotePostOutcome::CsrfOrAuthRetryable(
                "CSRF token `ace_csrf` ditolak / kedaluwarsa (HTTP 403)".to_string(),
            ));
        }
        if status.as_u16() == 401 || status.as_u16() == 403 {
            let reason = if lower.contains("cloudflare") || lower.contains("just a moment") {
                "Proteksi Cloudflare / cf_clearance kedaluwarsa (HTTP 403)"
            } else {
                "Sesi Acefile ditolak server (HTTP 401/403)"
            };
            return Ok(RemotePostOutcome::CookieInvalid(reason.to_string()));
        }
        return Ok(RemotePostOutcome::FatalHttp(format!(
            "Acefile remote gagal (HTTP {}): {}",
            status, text
        )));
    }

    if let Ok(parsed) = serde_json::from_str::<AcefileRemoteResp>(&text) {
        let next_tok = if !parsed.token.trim().is_empty() {
            Some(parsed.token.trim().to_string())
        } else {
            next_cookie_csrf
        };
        if parsed.error == 0 && !parsed.link.trim().is_empty() {
            return Ok(RemotePostOutcome::Ok(parsed.link.trim().to_string(), next_tok));
        }
        let msg_low = parsed.msg.to_ascii_lowercase();
        if msg_low.contains("csrf") || msg_low.contains("token") {
            return Ok(RemotePostOutcome::CsrfOrAuthRetryable(format!(
                "error={}: {}",
                parsed.error, parsed.msg
            )));
        }
        if is_acefile_auth_msg(&parsed.msg) {
            return Ok(RemotePostOutcome::CookieInvalid(format!(
                "error={}: {}",
                parsed.error, parsed.msg
            )));
        }
        return Ok(RemotePostOutcome::NonAuthRemoteError(
            format!(
                "Acefile menolak remote upload (error={}): {}",
                parsed.error, parsed.msg
            ),
            next_tok,
        ));
    }

    if let Some(url) = extract_acefile_url(&text) {
        return Ok(RemotePostOutcome::Ok(url, next_cookie_csrf));
    }

    if is_acefile_login_html(&lower) || lower.contains("login") || lower.contains("<html") {
        return Ok(RemotePostOutcome::CookieInvalid(
            "Respon Acefile berupa HTML login/Cloudflare (cookie kedaluwarsa)".to_string(),
        ));
    }

    Ok(RemotePostOutcome::FatalHttp(format!(
        "Respon Acefile tidak mengandung JSON/URL acefile.co/f/...: {}",
        text
    )))
}

/// Remotes a public Google Drive file into Acefile using `POST https://acefile.co/upload/process_remote_upload`
/// with form payload `rkey=false&id={gdrive_file_id}&ctoken={ace_csrf}` and cookie `web_sessions.acefile_cookie`.
/// Note: Because Acefile uses Cloudflare (`cf_clearance`) and 2-hour `ace_csrf` tokens,
/// CSRF mismatches automatically retry via `GET /upload/remote` while dead sessions return `AcefileCookieInvalidError`.
pub async fn remote_from_gdrive(
    clients: &HttpClients,
    cfg: &AppConfig,
    gdrive_url: &str,
) -> anyhow::Result<String> {
    let cookie = cfg.web_sessions.acefile_cookie.trim();
    if cookie.is_empty() {
        return Err(anyhow::Error::new(AcefileCookieInvalidError(
            "Session cookie `web_sessions.acefile_cookie` belum dikonfigurasi".to_string(),
        )));
    }

    let (base, _remote_page, endpoint) = derive_remote_urls(cfg);
    remote_from_gdrive_with_endpoint(clients, &endpoint, &base, cookie, gdrive_url).await
}

pub async fn remote_from_gdrive_with_refresh(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    gdrive_url: &str,
) -> anyhow::Result<String> {
    let cookie = cfg.web_sessions.acefile_cookie.trim().to_string();
    if cookie.is_empty() {
        return Err(anyhow::Error::new(AcefileCookieInvalidError(
            "Session cookie `web_sessions.acefile_cookie` belum dikonfigurasi".to_string(),
        )));
    }

    let (base, _remote_page, endpoint) = derive_remote_urls(cfg);
    let (link, updated_cookie) =
        remote_from_gdrive_with_endpoint_and_cookie(clients, &endpoint, &base, &cookie, gdrive_url)
            .await?;
    if let Some(new_cookie) = updated_cookie {
        let save_path = cfg
            .loaded_config_path
            .clone()
            .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
        let _ = cfg.save_acefile_cookie(&save_path, &new_cookie);
        cfg.web_sessions.acefile_cookie = new_cookie;
    }
    Ok(link)
}

pub async fn remote_from_gdrive_with_endpoint(
    clients: &HttpClients,
    endpoint_url: &str,
    base_url: &str,
    cookie: &str,
    gdrive_url: &str,
) -> anyhow::Result<String> {
    remote_from_gdrive_with_endpoint_and_cookie(clients, endpoint_url, base_url, cookie, gdrive_url)
        .await
        .map(|(url, _)| url)
}

async fn remote_from_gdrive_with_endpoint_and_cookie(
    clients: &HttpClients,
    endpoint_url: &str,
    base_url: &str,
    cookie: &str,
    gdrive_url: &str,
) -> anyhow::Result<(String, Option<String>)> {
    let file_id = extract_file_id_from_url(gdrive_url)
        .ok_or_else(|| anyhow::anyhow!("Gagal mengekstrak File ID Google Drive dari: {}", gdrive_url))?;

    let ctoken = extract_cookie_value(cookie, "ace_csrf").ok_or_else(|| {
        anyhow::Error::new(AcefileCookieInvalidError(
            "Cookie `ace_csrf` tidak ditemukan pada `web_sessions.acefile_cookie` (dibutuhkan sebagai parameter `ctoken`)".to_string(),
        ))
    })?;

    let base_trimmed = base_url.trim_end_matches('/');
    let remote_page_url = format!("{}/upload/remote", base_trimmed);

    let first = send_remote_post_raw(
        &clients.stateless,
        endpoint_url,
        base_trimmed,
        cookie,
        &file_id,
        &ctoken,
    )
    .await?;

    match first {
        RemotePostOutcome::Ok(url, next_tok) => {
            let rotated = next_tok
                .filter(|t| !t.is_empty() && t != &ctoken)
                .map(|t| upsert_cookie_value(cookie, "ace_csrf", &t));
            Ok((url, rotated))
        }
        RemotePostOutcome::CsrfOrAuthRetryable(reason) => {
            // Try refreshing `ace_csrf` using `ps_sess` before declaring the cookie expired.
            if let Ok((refreshed_cookie, fresh_ctoken, changed)) =
                check_remote_page(&clients.stateless, &remote_page_url, cookie, &ctoken).await
                && (changed || fresh_ctoken != ctoken)
            {
                let retry = send_remote_post_raw(
                    &clients.stateless,
                    endpoint_url,
                    base_trimmed,
                    &refreshed_cookie,
                    &file_id,
                    &fresh_ctoken,
                )
                .await?;
                return match retry {
                    RemotePostOutcome::Ok(url, next_tok) => {
                        let final_tok = next_tok
                            .filter(|t| !t.is_empty())
                            .unwrap_or(fresh_ctoken);
                        let final_cookie = upsert_cookie_value(&refreshed_cookie, "ace_csrf", &final_tok);
                        Ok((url, Some(final_cookie)))
                    }
                    RemotePostOutcome::NonAuthRemoteError(msg, _) => anyhow::bail!("{}", msg),
                    RemotePostOutcome::CsrfOrAuthRetryable(r2)
                    | RemotePostOutcome::CookieInvalid(r2) => {
                        Err(anyhow::Error::new(AcefileCookieInvalidError(r2)))
                    }
                    RemotePostOutcome::FatalHttp(msg) => anyhow::bail!("{}", msg),
                };
            }
            Err(anyhow::Error::new(AcefileCookieInvalidError(reason)))
        }
        RemotePostOutcome::NonAuthRemoteError(msg, _) => anyhow::bail!("{}", msg),
        RemotePostOutcome::CookieInvalid(reason) => Err(anyhow::Error::new(AcefileCookieInvalidError(reason))),
        RemotePostOutcome::FatalHttp(msg) => anyhow::bail!("{}", msg),
    }
}

pub fn extract_acefile_url(text: &str) -> Option<String> {
    let normalized = text.replace(r"\/", "/");
    let re = Regex::new(r#"https?://(?:www\.)?acefile\.co/f/[A-Za-z0-9]+(?:/[A-Za-z0-9._-]+)?"#).ok()?;
    re.find(&normalized).map(|m| m.as_str().to_string())
}
