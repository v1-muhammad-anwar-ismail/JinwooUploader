pub mod abyss;
pub mod acefile;
pub mod byse;
pub mod filepress;
pub mod gdrive;
pub mod gdplayer;
pub mod gdshare;
pub mod mirrored;
pub mod mirroruploadx;
pub mod ouo;
pub mod vidara;
pub mod voe;

use reqwest::header::SET_COOKIE;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HostKind {
    Byse,
    Vidara,
    StreamOrigin,
    Uqload,
    EarnVids,
    Voe,
    GdPlayer,
    GoogleDrive,
    Abyss,
    Mirrored,
    MirrorUploadX,
    Acefile,
    FilePress,
    GdShare,
}

impl HostKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            HostKind::Byse => "byse",
            HostKind::Vidara => "vidara",
            HostKind::StreamOrigin => "streamorigin",
            HostKind::Uqload => "uqload",
            HostKind::EarnVids => "earnvids",
            HostKind::Voe => "voe",
            HostKind::GdPlayer => "gdplayer",
            HostKind::GoogleDrive => "googledrive",
            HostKind::Abyss => "abyss",
            HostKind::Mirrored => "mirrored.to",
            HostKind::MirrorUploadX => "mirroruploadx",
            HostKind::Acefile => "acefile",
            HostKind::FilePress => "filepress",
            HostKind::GdShare => "gdshare",
        }
    }
}

pub fn looks_like_cookie_string(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.starts_with("http://")
        || trimmed.starts_with("https://")
    {
        return false;
    }
    trimmed.contains("ace_csrf=")
        || trimmed.contains("ps_sess=")
        || trimmed.contains("laravel_session=")
        || trimmed.contains("XSRF-TOKEN=")
        || (trimmed.contains('=') && trimmed.contains(';'))
}

pub fn extract_cookie_value(cookie_header: &str, name: &str) -> Option<String> {
    for part in cookie_header.split(';') {
        if let Some((k, v)) = part.trim().split_once('=')
            && k.trim().eq_ignore_ascii_case(name)
        {
            let val = v.trim();
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

pub fn upsert_cookie_value(cookie_header: &str, name: &str, new_value: &str) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut replaced = false;
    for raw_part in cookie_header.split(';') {
        let part = raw_part.trim();
        if part.is_empty() {
            continue;
        }
        if let Some((k, _)) = part.split_once('=')
            && k.trim().eq_ignore_ascii_case(name)
        {
            if !replaced {
                parts.push(format!("{}={}", k.trim(), new_value.trim()));
                replaced = true;
            }
            continue;
        }
        parts.push(part.to_string());
    }
    if !replaced {
        parts.push(format!("{}={}", name.trim(), new_value.trim()));
    }
    parts.join("; ")
}

pub fn apply_set_cookies(headers: &reqwest::header::HeaderMap, cookie_header: &str, names: &[&str]) -> (String, bool) {
    let mut updated = cookie_header.to_string();
    let mut changed = false;
    for val in headers.get_all(SET_COOKIE) {
        if let Ok(s) = val.to_str()
            && let Some(first_pair) = s.split(';').next()
            && let Some((k, v)) = first_pair.trim().split_once('=')
        {
            let key_trimmed = k.trim();
            let val_trimmed = v.trim();
            if !val_trimmed.is_empty()
                && names.iter().any(|n| n.eq_ignore_ascii_case(key_trimmed))
                && extract_cookie_value(&updated, key_trimmed).as_deref() != Some(val_trimmed)
            {
                updated = upsert_cookie_value(&updated, key_trimmed, val_trimmed);
                changed = true;
            }
        }
    }
    (updated, changed)
}

pub fn is_cloudflare_challenge_html(lower_html: &str) -> bool {
    lower_html.contains("just a moment")
        || lower_html.contains("cf-browser-verification")
        || lower_html.contains("cf-challenge")
        || lower_html.contains("attention required! | cloudflare")
        || lower_html.contains("checking your browser before accessing")
}

pub fn is_server_outage_status(status: reqwest::StatusCode) -> bool {
    status.as_u16() >= 520 || status.is_server_error()
}
