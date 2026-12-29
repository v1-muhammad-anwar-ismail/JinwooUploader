use crate::config::AppConfig;
use crate::core::http::{HttpClients, send_with_stall_watchdog};
use crate::core::multipart::build_streaming_multipart_body;
use console::style;
use indicatif::ProgressBar;
use regex::Regex;
use scraper::{Html, Selector};
use serde::Deserialize;
use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

pub const MIRRORED_MAX_BYTES: u64 = 1024 * 1024 * 1024; // 1024 MiB (1 GB)
pub const MIRRORED_BYSE_MAX_BYTES: u64 = 500 * 1024 * 1024; // 500 MiB

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MirrorHostStatus {
    Success,
    Failed,
    Retrying,
    Pending,
}

#[derive(Debug, Clone)]
pub struct MirrorHostEntry {
    pub host_name: String,
    pub status: MirrorHostStatus,
    pub direct_or_fetch_url: Option<String>,
}

#[derive(Debug, Clone)]
pub struct MirroredUploadResult {
    pub mirror_url: String,
    pub upload_id: String,
    pub byse_skipped_due_to_limit: bool,
}

#[derive(Debug, Deserialize)]
struct InfoResp {
    status: serde_json::Value,
    message: InfoMessage,
}

#[derive(Debug, Deserialize)]
struct InfoMessage {
    upload_id: String,
    file_upload_url: String,
    #[serde(default)]
    max_filesize: Option<f64>,
    #[serde(default)]
    user_mirrors: Vec<Vec<serde_json::Value>>,
    #[serde(default)]
    default_mirrors: Vec<Vec<serde_json::Value>>,
}

#[derive(Debug, Deserialize)]
struct UploadStepResp {
    status: serde_json::Value,
    #[serde(default)]
    message: String,
}

#[derive(Debug, Deserialize)]
struct FinishResp {
    status: serde_json::Value,
    message: FinishMessage,
}

#[derive(Debug, Deserialize)]
struct FinishMessage {
    #[serde(default)]
    file_id: String,
    #[serde(default)]
    full_url: String,
}

fn is_status_true(v: &serde_json::Value) -> bool {
    match v {
        serde_json::Value::Bool(b) => *b,
        serde_json::Value::Number(n) => n.as_i64() == Some(1),
        serde_json::Value::String(s) => s == "true" || s == "1",
        _ => false,
    }
}

pub fn derive_mirrored_base(cfg: &AppConfig) -> String {
    cfg.get_key("MirroredBaseUrl")
        .unwrap_or_else(|| "https://www.mirrored.to".to_string())
        .trim_end_matches('/')
        .to_string()
}

pub async fn upload_mirrored(
    clients: &HttpClients,
    cfg: &AppConfig,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    pb: Option<&ProgressBar>,
) -> anyhow::Result<MirroredUploadResult> {
    let api_key = cfg
        .get_key("Mirrored.to")
        .ok_or_else(|| anyhow::anyhow!("API Key untuk Mirrored.to belum dikonfigurasi"))?;
    let base_url = derive_mirrored_base(cfg);

    if file_size > MIRRORED_MAX_BYTES {
        anyhow::bail!(
            "Ukuran file ({:.2} MB) melebihi batas maksimal Mirrored.to (1024 MB).",
            file_size as f64 / (1024.0 * 1024.0)
        );
    }

    // 1. get_upload_info
    let get_info_url = format!("{}/api/v1/get_upload_info", base_url);
    let info_resp = clients
        .control
        .post(&get_info_url)
        .form(&[("api_key", api_key.as_str())])
        .send()
        .await?;

    let info_text = info_resp.text().await?;
    let info: InfoResp = serde_json::from_str(&info_text).map_err(|_| {
        anyhow::anyhow!("Mirrored.to get_upload_info gagal: {}", info_text)
    })?;

    if !is_status_true(&info.status) {
        anyhow::bail!("Mirrored.to menolak get_upload_info: {}", info_text);
    }

    let file_mb = file_size as f64 / (1024.0 * 1024.0);
    if let Some(max_mb) = info.message.max_filesize
        && file_mb > max_mb
    {
        anyhow::bail!(
            "Ukuran file {:.2} MB melebihi max_filesize akun Mirrored.to ({:.0} MB).",
            file_mb,
            max_mb
        );
    }

    let raw_mirrors = if !info.message.user_mirrors.is_empty() {
        &info.message.user_mirrors
    } else {
        &info.message.default_mirrors
    };

    let mut mirror_names = Vec::new();
    let mut byse_skipped_due_to_limit = file_size > MIRRORED_BYSE_MAX_BYTES;

    for m in raw_mirrors {
        if let Some(name) = m.first().and_then(|v| v.as_str()) {
            let max_host_mb = m.get(1).and_then(|v| v.as_f64()).unwrap_or(1024.0);
            let lower = name.to_ascii_lowercase();
            if lower.contains("byse") && file_mb > max_host_mb.min(500.0) {
                byse_skipped_due_to_limit = true;
                continue;
            }
            if file_mb <= max_host_mb {
                mirror_names.push(name.to_string());
            }
        }
    }

    if mirror_names.is_empty() {
        mirror_names.push("megaupnet".to_string());
    }
    let mirrors_param = mirror_names.join(",");

    let upload_url = if info.message.file_upload_url.starts_with("http") {
        info.message.file_upload_url
    } else {
        format!("{}/api/v1/api_file_upload", base_url)
    };
    let upload_id = info.message.upload_id;

    // 2. Upload file stream
    let stall_timeout = Duration::from_secs(cfg.upload_settings.stall_timeout_secs.max(30));
    let params = vec![
        ("api_key".to_string(), api_key.clone()),
        ("upload_id".to_string(), upload_id.clone()),
    ];
    let (body, content_type, content_len) = build_streaming_multipart_body(
        file_path,
        "Filedata",
        file_name,
        file_size,
        &params,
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

    let resp_up = send_with_stall_watchdog(req, content_len, pb, stall_timeout).await?;
    let up_status = resp_up.status();
    let up_text = resp_up.text().await?;
    if !up_status.is_success() {
        anyhow::bail!("Mirrored.to upload HTTP {}: {}", up_status, up_text);
    }

    let up_parsed: UploadStepResp = serde_json::from_str(&up_text)
        .map_err(|e| anyhow::anyhow!("Gagal parse upload Mirrored.to: {} ({})", e, up_text))?;
    if !is_status_true(&up_parsed.status) {
        anyhow::bail!("Mirrored.to menolak file upload: {}", up_parsed.message);
    }

    // 3. finish_upload
    let finish_url = format!("{}/api/v1/finish_upload", base_url);
    let resp_fin = clients
        .control
        .post(&finish_url)
        .form(&[
            ("api_key", api_key.as_str()),
            ("upload_id", upload_id.as_str()),
            ("mirrors", mirrors_param.as_str()),
        ])
        .send()
        .await?;

    let fin_text = resp_fin.text().await?;
    let fin_parsed: FinishResp = serde_json::from_str(&fin_text)
        .map_err(|e| anyhow::anyhow!("Gagal parse finish_upload Mirrored.to: {} ({})", e, fin_text))?;
    if !is_status_true(&fin_parsed.status) {
        anyhow::bail!("Mirrored.to finish_upload ditolak: {}", fin_text);
    }

    let full_url = if fin_parsed.message.full_url.is_empty() {
        format!("{}/files/{}", base_url, fin_parsed.message.file_id)
    } else {
        fin_parsed.message.full_url
    };

    Ok(MirroredUploadResult {
        mirror_url: full_url,
        upload_id,
        byse_skipped_due_to_limit,
    })
}

/// Checks whether the `mirstatus.php` response signals all mirror jobs have finished (`<div id="done">1</div>`).
pub fn is_mirror_status_done(html: &str) -> bool {
    let doc = Html::parse_document(html);
    if let Ok(sel) = Selector::parse("#done")
        && let Some(el) = doc.select(&sel).next()
    {
        return el.text().collect::<String>().trim() == "1";
    }
    false
}

fn identify_mirror_host(signals: &str) -> Option<&'static str> {
    let lower = signals.to_ascii_lowercase();
    for tok in lower.split(|c: char| !c.is_ascii_alphanumeric()) {
        if tok.is_empty() {
            continue;
        }
        if tok.starts_with("byse") {
            return Some("byse");
        }
        if tok.starts_with("vidara") {
            return Some("vidara");
        }
        if tok == "voe" || tok == "voesx" || tok == "voeupload" {
            return Some("voe");
        }
        if tok == "googledrive" || tok == "gdrive" || tok == "drive" {
            return Some("googledrive");
        }
    }
    None
}

/// Parses Mirrored.to status page HTML into normalized host entries (`Success`/`Berhasil`,
/// `Failed`/`Gagal`, `Retrying`/`Coba lagi`).
/// Supports real `mirstatus.php` rows (`<img alt="VoeSx">`, `onclick="showStatus(...&hname=...)"`,
/// `<a href="/getlink/...">`, `Status_Success.png` / `Status_Failed.png`) as well as plain HTML tables.
pub fn parse_mirror_status_html(html: &str) -> HashMap<String, MirrorHostEntry> {
    let doc = Html::parse_document(html);
    let mut results = HashMap::new();

    // Only match actual table rows (`table tr`), never generic Bootstrap `.row` layout wrappers
    // which often contain the anime filename (e.g. `REDRIVER` containing substring `drive`).
    let tr_sel = match Selector::parse("table tr") {
        Ok(s) => s,
        Err(_) => return results,
    };
    let host_td_sel = Selector::parse(r#"td[data-label="Host"]"#).ok();
    let status_td_sel = Selector::parse(r#"td[data-label="Upload Status"]"#).ok();
    let td_sel = Selector::parse("td").ok();
    let img_sel = Selector::parse("img").ok();
    let a_sel = Selector::parse("a[href]").ok();
    let onclick_sel = Selector::parse("[onclick]").ok();
    let hname_re = Regex::new(r"hname=([A-Za-z0-9_-]+)").ok();

    for row in doc.select(&tr_sel) {
        // Ignore header-only rows (`<thead><tr><th>...`) that have no `<td>` cells
        let tds: Vec<_> = match td_sel {
            Some(ref sel) => row.select(sel).collect(),
            None => Vec::new(),
        };
        if tds.is_empty() {
            continue;
        }

        // Collect strong host signals from `td[data-label="Host"]`, `hname=` in onclick,
        // or (for simplified test tables) strictly the first `<td>` cell — never scan filename/input cells.
        let mut host_signals = String::new();
        if let Some(ref osel) = onclick_sel
            && let Some(ref re) = hname_re
        {
            for el in row.select(osel) {
                if let Some(oc) = el.value().attr("onclick")
                    && let Some(cap) = re.captures(oc).and_then(|c| c.get(1))
                {
                    host_signals.push(' ');
                    host_signals.push_str(cap.as_str());
                }
            }
        }
        if let Some(ref sel) = host_td_sel
            && let Some(td) = row.select(sel).next()
        {
            host_signals.push(' ');
            host_signals.push_str(&td.text().collect::<Vec<_>>().join(" "));
            if let Some(ref isel) = img_sel {
                for img in td.select(isel) {
                    if let Some(alt) = img.value().attr("alt") {
                        host_signals.push(' ');
                        host_signals.push_str(alt);
                    }
                    if let Some(src) = img.value().attr("src")
                        && let Some(img_name) = src.rsplit('/').next()
                    {
                        host_signals.push(' ');
                        host_signals.push_str(img_name);
                    }
                }
            }
        } else if host_signals.trim().is_empty()
            && let Some(first_td) = tds.first()
        {
            host_signals.push_str(&first_td.text().collect::<Vec<_>>().join(" "));
            if let Some(ref isel) = img_sel {
                for img in first_td.select(isel) {
                    if let Some(alt) = img.value().attr("alt") {
                        host_signals.push(' ');
                        host_signals.push_str(alt);
                    }
                }
            }
        }

        let Some(host) = identify_mirror_host(&host_signals) else {
            continue;
        };

        let mut status_signals = String::new();
        if let Some(ref sel) = status_td_sel
            && let Some(td) = row.select(sel).next()
        {
            status_signals.push(' ');
            status_signals.push_str(&td.text().collect::<Vec<_>>().join(" "));
            if let Some(ref isel) = img_sel {
                for img in td.select(isel) {
                    if let Some(alt) = img.value().attr("alt") {
                        status_signals.push(' ');
                        status_signals.push_str(alt);
                    }
                    if let Some(src) = img.value().attr("src") {
                        status_signals.push(' ');
                        status_signals.push_str(src);
                    }
                }
            }
        } else if let Some(last_td) = tds.last() {
            status_signals.push_str(&last_td.text().collect::<Vec<_>>().join(" "));
            if let Some(ref isel) = img_sel {
                for img in last_td.select(isel) {
                    if let Some(alt) = img.value().attr("alt") {
                        status_signals.push(' ');
                        status_signals.push_str(alt);
                    }
                }
            }
        }
        let status_lower = status_signals.to_ascii_lowercase();

        let status = if status_lower.contains("berhasil")
            || status_lower.contains("success")
        {
            MirrorHostStatus::Success
        } else if status_lower.contains("gagal")
            || status_lower.contains("failed")
            || status_lower.contains("error")
        {
            MirrorHostStatus::Failed
        } else if status_lower.contains("coba lagi") || status_lower.contains("retry") {
            MirrorHostStatus::Retrying
        } else {
            MirrorHostStatus::Pending
        };

        let mut link = None;
        if let Some(ref sel) = a_sel {
            for a in row.select(sel) {
                if let Some(href) = a.value().attr("href")
                    && !href.starts_with("javascript:")
                    && !href.contains("mirrored.to/files/")
                    && (href.starts_with("/getlink/")
                        || href.starts_with("/downlink/")
                        || href.starts_with("http"))
                {
                    link = Some(href.to_string());
                    break;
                }
            }
        }

        results.insert(
            host.to_string(),
            MirrorHostEntry {
                host_name: host.to_string(),
                status,
                direct_or_fetch_url: link,
            },
        );
    }

    results
}

/// Extracts the intermediate download-links page URL (`<a id="download-link" href=".../files/{id}/?hash=...&dl=0">`)
/// shown on Mirrored.to landing pages (`..._links`) before `mirstats.php` AJAX polling begins.
pub fn extract_download_links_page_url(html: &str, origin_base: &str) -> Option<String> {
    let doc = Html::parse_document(html);
    if let Ok(sel) = Selector::parse("a#download-link[href]")
        && let Some(el) = doc.select(&sel).next()
        && let Some(href) = el.value().attr("href")
        && !href.trim().is_empty()
    {
        return Some(normalize_mirrored_url(href.trim(), origin_base));
    }
    let re = Regex::new(
        r#"["']((?:https?://(?:www\.)?mirrored\.to)?/files/[A-Za-z0-9]+/\?hash=[^"'\s]+)["']"#,
    )
    .ok()?;
    re.captures(html)
        .and_then(|c| c.get(1))
        .map(|m| normalize_mirrored_url(m.as_str().trim(), origin_base))
}

/// Extracts the embedded `mirstats.php` (or legacy `mirstatus`) AJAX status endpoint URL from HTML.
pub fn extract_ajax_status_url(html: &str, origin_base: &str) -> Option<String> {
    let re = Regex::new(
        r#"["'`]((?:https?://(?:www\.)?mirrored\.to)?/?mirstat(?:s|us)(?:\.php)?\?[^"'`]+)["'`]"#,
    )
    .ok()?;
    re.captures(html)
        .and_then(|c| c.get(1))
        .map(|m| normalize_mirrored_url(m.as_str().trim(), origin_base))
}

#[derive(Debug, Clone)]
pub struct MirrorPollPlan<'a> {
    /// Streaming host priority order (e.g. `["byse", "vidara", "voe"]` for MP4,
    /// `["vidara", "byse", "voe"]` for MKV). Lower-priority reserve hosts like `voe`
    /// are only waited on when all higher-priority hosts failed or were not uploaded.
    pub server_priority: &'a [&'a str],
    /// Hosts expected to appear in this Mirrored job (e.g. excluding `"byse"` if > 500 MB).
    pub expected_hosts: &'a [&'a str],
    /// Host needed for Download/Remote flows (usually `Some("googledrive")`).
    pub download_host: Option<&'a str>,
}

#[derive(Debug, Clone, Default)]
pub struct MirrorPollOptions {
    /// For MKV (`server_priority = ["vidara", "byse", "voe"]`): if `byse` is `Success` for at least
    /// this duration AND `googledrive` is `Success` while `vidara` is still `Pending`/`Retrying`,
    /// finish polling early so Server 2 switches to `byse`.
    pub mkv_byse_fallback_after: Option<Duration>,
    pub max_timeout_override: Option<Duration>,
    pub poll_interval_override: Option<Duration>,
    /// When `true` and the status table has already loaded (`!latest_parsed.is_empty()`),
    /// an expected priority host missing from the table (e.g. `byse` for > 500 MB files)
    /// is treated as absent/failed immediately instead of waiting for timeout.
    pub treat_absent_after_table_load_as_failed: bool,
}

/// Evaluates whether the polling loop can stop early without waiting on reserve hosts like `voe`.
pub fn is_poll_plan_satisfied(
    latest_parsed: &HashMap<String, MirrorHostEntry>,
    done_flag: bool,
    plan: &MirrorPollPlan<'_>,
) -> bool {
    is_poll_plan_satisfied_with_options(
        latest_parsed,
        done_flag,
        plan,
        &MirrorPollOptions::default(),
        None,
    )
}

/// Same as `is_poll_plan_satisfied`, additionally supporting MKV's time-bounded `Byse` grace switch
/// when `vidara` remains `Pending`/`Retrying` after both `byse` and `googledrive` have succeeded.
pub fn is_poll_plan_satisfied_with_timing(
    latest_parsed: &HashMap<String, MirrorHostEntry>,
    done_flag: bool,
    plan: &MirrorPollPlan<'_>,
    mkv_byse_fallback_after: Option<Duration>,
    byse_ready_elapsed: Option<Duration>,
) -> bool {
    let opts = MirrorPollOptions {
        mkv_byse_fallback_after,
        ..MirrorPollOptions::default()
    };
    is_poll_plan_satisfied_with_options(latest_parsed, done_flag, plan, &opts, byse_ready_elapsed)
}

pub fn is_poll_plan_satisfied_with_options(
    latest_parsed: &HashMap<String, MirrorHostEntry>,
    done_flag: bool,
    plan: &MirrorPollPlan<'_>,
    options: &MirrorPollOptions,
    byse_ready_elapsed: Option<Duration>,
) -> bool {
    if done_flag {
        return true;
    }
    if latest_parsed.is_empty() {
        return false;
    }

    // 1. Wait for download_host (e.g. GoogleDrive) if expected or present in table.
    if let Some(dl) = plan.download_host {
        let dl_expected = plan.expected_hosts.contains(&dl);
        match latest_parsed.get(dl) {
            Some(e) if matches!(e.status, MirrorHostStatus::Success | MirrorHostStatus::Failed) => {}
            Some(_) => return false, // still Pending or Retrying
            None if dl_expected => return false,
            None => {}
        }
    }

    if plan.server_priority.is_empty() {
        return true;
    }

    // 1b. MKV rule: if Byse is Success and >= 30s elapsed while Vidara is still Pending/Retrying
    //     AND GoogleDrive is already Success, accept Byse immediately for Server 2.
    if let (Some(grace), Some(elapsed)) = (options.mkv_byse_fallback_after, byse_ready_elapsed)
        && elapsed >= grace
        && matches!(
            latest_parsed.get("googledrive"),
            Some(gd) if gd.status == MirrorHostStatus::Success
        )
        && matches!(
            latest_parsed.get("byse"),
            Some(b) if b.status == MirrorHostStatus::Success
        )
        && matches!(
            latest_parsed.get("vidara"),
            Some(v) if matches!(v.status, MirrorHostStatus::Pending | MirrorHostStatus::Retrying)
        )
    {
        return true;
    }

    // 2. Walk streaming server priorities from highest to lowest:
    //    - If a host is Success: we already have the best streaming link -> done!
    //    - If an expected/present host is Pending/Retrying: wait for it before falling back!
    //    - If absent after table load and `treat_absent_after_table_load_as_failed`: treat as failed.
    let mut saw_any_priority = false;
    for host in plan.server_priority {
        let is_expected = plan.expected_hosts.contains(host);
        match latest_parsed.get(*host) {
            Some(e) => {
                saw_any_priority = true;
                match e.status {
                    MirrorHostStatus::Success => return true,
                    MirrorHostStatus::Pending | MirrorHostStatus::Retrying => return false,
                    MirrorHostStatus::Failed => continue,
                }
            }
            None if is_expected => {
                if options.treat_absent_after_table_load_as_failed {
                    saw_any_priority = true;
                    continue;
                }
                return false;
            }
            None => continue,
        }
    }

    saw_any_priority
}

/// Polls Mirrored.to (following landing page -> `a#download-link` -> `mirstats.php` AJAX table)
/// until `<div id="done">1</div>` or target hosts settle, then resolves `/getlink/...` / `/downlink/...` links.
pub async fn poll_and_extract_mirror_links(
    clients: &HttpClients,
    cfg: &AppConfig,
    mirror_url: &str,
    required_hosts: &[&str],
) -> anyhow::Result<HashMap<String, MirrorHostEntry>> {
    let plan = MirrorPollPlan {
        server_priority: required_hosts,
        expected_hosts: required_hosts,
        download_host: required_hosts.iter().copied().find(|h| *h == "googledrive"),
    };
    let origin_base = derive_mirrored_base(cfg);
    poll_and_extract_mirror_links_with_plan(
        clients,
        cfg,
        &origin_base,
        mirror_url,
        &plan,
    )
    .await
}

pub async fn poll_and_extract_mirror_links_with_origin(
    clients: &HttpClients,
    cfg: &AppConfig,
    origin_base: &str,
    mirror_url: &str,
    required_hosts: &[&str],
) -> anyhow::Result<HashMap<String, MirrorHostEntry>> {
    let plan = MirrorPollPlan {
        server_priority: required_hosts,
        expected_hosts: required_hosts,
        download_host: required_hosts.iter().copied().find(|h| *h == "googledrive"),
    };
    poll_and_extract_mirror_links_with_plan(clients, cfg, origin_base, mirror_url, &plan).await
}

pub async fn poll_and_extract_mirror_links_with_plan(
    clients: &HttpClients,
    cfg: &AppConfig,
    origin_base: &str,
    mirror_url: &str,
    plan: &MirrorPollPlan<'_>,
) -> anyhow::Result<HashMap<String, MirrorHostEntry>> {
    poll_and_extract_mirror_links_with_options(
        clients,
        cfg,
        origin_base,
        mirror_url,
        plan,
        &MirrorPollOptions::default(),
    )
    .await
}

pub async fn poll_and_extract_mirror_links_with_options(
    clients: &HttpClients,
    cfg: &AppConfig,
    origin_base: &str,
    mirror_url: &str,
    plan: &MirrorPollPlan<'_>,
    options: &MirrorPollOptions,
) -> anyhow::Result<HashMap<String, MirrorHostEntry>> {
    let timeout = options
        .max_timeout_override
        .unwrap_or_else(|| Duration::from_secs(cfg.upload_settings.mirrored_poll_timeout_secs.max(30)));
    let interval = options
        .poll_interval_override
        .unwrap_or_else(|| Duration::from_secs(cfg.upload_settings.mirrored_poll_interval_secs.max(5)));
    let started = tokio::time::Instant::now();
    let mut byse_success_since: Option<tokio::time::Instant> = None;
    let cookie = cfg.web_sessions.mirrored_cookie.trim();

    let mut page_referer = mirror_url.to_string();
    let mut cached_ajax_url: Option<String> = None;
    let mut latest_parsed: HashMap<String, MirrorHostEntry> = HashMap::new();
    let mut attempt: u32 = 0;
    let display_hosts = ["byse", "vidara", "voe", "googledrive"];

    loop {
        attempt += 1;

        let status_html = if let Some(ref ajax_url) = cached_ajax_url {
            match fetch_mirrored_html(clients, ajax_url, Some(&page_referer), true, cookie).await {
                Ok(h) => h,
                Err(e) => {
                    println!(
                        "  [Mirror Poll #{}, {}s] Gagal sementara ambil mirstats: {}",
                        attempt,
                        started.elapsed().as_secs(),
                        e
                    );
                    if started.elapsed() >= timeout {
                        break;
                    }
                    tokio::time::sleep(interval).await;
                    continue;
                }
            }
        } else {
            let landing_html = match fetch_mirrored_html(clients, mirror_url, None, false, cookie).await {
                Ok(h) => h,
                Err(e) => {
                    println!(
                        "  [Mirror Poll #{}, {}s] Gagal sementara buka halaman mirror: {}",
                        attempt,
                        started.elapsed().as_secs(),
                        e
                    );
                    if started.elapsed() >= timeout {
                        break;
                    }
                    tokio::time::sleep(interval).await;
                    continue;
                }
            };

            if let Some(ajax_url) = extract_ajax_status_url(&landing_html, origin_base) {
                cached_ajax_url = Some(ajax_url.clone());
                match fetch_mirrored_html(clients, &ajax_url, Some(&page_referer), true, cookie).await {
                    Ok(h) => h,
                    Err(e) => {
                        println!("  [Mirror Poll #{}] Gagal ambil mirstats awal: {}", attempt, e);
                        String::new()
                    }
                }
            } else if let Some(dl_page_url) = extract_download_links_page_url(&landing_html, origin_base) {
                page_referer = dl_page_url.clone();
                match fetch_mirrored_html(clients, &dl_page_url, Some(mirror_url), false, cookie).await {
                    Ok(dl_html) => {
                        if let Some(ajax_url) = extract_ajax_status_url(&dl_html, origin_base) {
                            cached_ajax_url = Some(ajax_url.clone());
                            fetch_mirrored_html(clients, &ajax_url, Some(&page_referer), true, cookie)
                                .await
                                .unwrap_or_default()
                        } else {
                            println!(
                                "  [Mirror Poll #{}] URL mirstats.php tidak ditemukan pada halaman {}",
                                attempt, dl_page_url
                            );
                            dl_html
                        }
                    }
                    Err(e) => {
                        println!("  [Mirror Poll #{}] Gagal buka halaman link: {}", attempt, e);
                        String::new()
                    }
                }
            } else {
                landing_html
            }
        };

        let parsed = parse_mirror_status_html(&status_html);
        if !parsed.is_empty() {
            latest_parsed = parsed;
        }

        let done_flag = is_mirror_status_done(&status_html);
        let summary: Vec<String> = display_hosts
            .iter()
            .filter_map(|h| {
                latest_parsed.get(*h).map(|e| {
                    let host_s = style(*h).cyan().bold();
                    let st_s = match e.status {
                        MirrorHostStatus::Success => style("Success").green().bold(),
                        MirrorHostStatus::Failed => style("Failed").red().bold(),
                        MirrorHostStatus::Retrying => style("Retrying").yellow(),
                        MirrorHostStatus::Pending => style("Pending").yellow(),
                    };
                    format!("{}:{}", host_s, st_s)
                })
            })
            .collect();
        println!(
            "  {} {} done={} | {}",
            style(format!("[Mirror Poll #{}, {}s]", attempt, started.elapsed().as_secs())).cyan(),
            style("status").dim(),
            if done_flag {
                style("true").green()
            } else {
                style("false").yellow()
            },
            if summary.is_empty() {
                style("menunggu tabel host...".to_string()).dim().to_string()
            } else {
                summary.join(", ")
            }
        );

        if matches!(
            latest_parsed.get("byse"),
            Some(e) if e.status == MirrorHostStatus::Success
        ) {
            byse_success_since.get_or_insert_with(tokio::time::Instant::now);
        } else {
            byse_success_since = None;
        }
        let byse_ready_elapsed = byse_success_since.map(|t| t.elapsed());

        let satisfied = is_poll_plan_satisfied_with_options(
            &latest_parsed,
            done_flag,
            plan,
            options,
            byse_ready_elapsed,
        );
        if satisfied {
            if !done_flag
                && let (Some(grace), Some(elapsed)) = (options.mkv_byse_fallback_after, byse_ready_elapsed)
                && elapsed >= grace
                && matches!(
                    latest_parsed.get("vidara"),
                    Some(v) if matches!(v.status, MirrorHostStatus::Pending | MirrorHostStatus::Retrying)
                )
            {
                println!(
                    "  {} {}",
                    style("[Mirror Poll]").cyan().bold(),
                    style("Byse & GoogleDrive sudah berhasil dan Vidara masih Pending >=30s; memilih Byse untuk Server 2.").yellow()
                );
            } else if !done_flag
                && plan.server_priority.contains(&"voe")
                && let Some(voe_entry) = latest_parsed.get("voe")
                && matches!(voe_entry.status, MirrorHostStatus::Pending | MirrorHostStatus::Retrying)
            {
                println!(
                    "  {} {}",
                    style("[Mirror Poll]").cyan().bold(),
                    style("Host utama & GoogleDrive sudah siap; melewati penantian Voe (cadangan).").green()
                );
            }
            break;
        }

        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            break;
        }

        tokio::time::sleep(interval.min(remaining)).await;
    }

    // Resolve intermediate `/getlink/...` or `/downlink/...` links once after polling settles
    for entry in latest_parsed.values_mut() {
        if entry.status == MirrorHostStatus::Success
            && let Some(raw_link) = entry.direct_or_fetch_url.clone()
            && (raw_link.contains("/getlink/") || raw_link.contains("/downlink/"))
        {
            let full_dl = normalize_mirrored_url(&raw_link, origin_base);
            match resolve_downlink_page(clients, cfg, origin_base, &full_dl, &page_referer).await {
                Ok(resolved) => {
                    println!(
                        "  {} {} -> {}",
                        style("[Mirror Link]").cyan(),
                        style(&entry.host_name).cyan().bold(),
                        style(&resolved).green()
                    );
                    entry.direct_or_fetch_url = Some(resolved);
                }
                Err(e) => {
                    println!(
                        "  {} Gagal resolve {}: {}",
                        style("[Mirror Link]").yellow(),
                        style(&entry.host_name).cyan(),
                        e
                    );
                }
            }
        }
    }

    Ok(latest_parsed)
}

async fn fetch_mirrored_html(
    clients: &HttpClients,
    url: &str,
    referer: Option<&str>,
    xhr: bool,
    cookie: &str,
) -> anyhow::Result<String> {
    let mut req = clients.control.get(url);
    if let Some(r) = referer {
        req = req.header("Referer", r);
    }
    if xhr {
        req = req.header("X-Requested-With", "XMLHttpRequest");
    }
    if !cookie.is_empty() {
        req = req.header("Cookie", cookie);
    }
    let resp = req.send().await?;
    let status = resp.status();
    let text = resp.text().await?;
    if !status.is_success() {
        anyhow::bail!("HTTP {} dari {}", status, url);
    }
    Ok(text)
}

fn normalize_mirrored_url(raw: &str, origin_base: &str) -> String {
    let base = origin_base.trim_end_matches('/');
    if raw.starts_with("http") {
        raw.to_string()
    } else if raw.starts_with('/') {
        format!("{}{}", base, raw)
    } else {
        format!("{}/{}", base, raw)
    }
}

async fn resolve_downlink_page(
    clients: &HttpClients,
    cfg: &AppConfig,
    origin_base: &str,
    start_url: &str,
    referer: &str,
) -> anyhow::Result<String> {
    let mut current_url = start_url.to_string();
    let mut current_ref = referer.to_string();

    for _ in 0..4 {
        let mut req = clients.control.get(&current_url).header("Referer", &current_ref);
        if !cfg.web_sessions.mirrored_cookie.trim().is_empty() {
            req = req.header("Cookie", cfg.web_sessions.mirrored_cookie.trim());
        }
        let resp = req.send().await?;
        let final_url = resp.url().to_string();
        if !final_url.starts_with(origin_base) && !final_url.contains("mirrored.to") {
            return Ok(final_url);
        }

        let html = resp.text().await?;
        if let Some(ext) = extract_external_target_url(&html, origin_base) {
            return Ok(ext);
        }
        if let Some(next_hop) = extract_next_mirrored_hop(&html, origin_base, &current_url) {
            current_ref = current_url;
            current_url = next_hop;
            continue;
        }
        break;
    }

    anyhow::bail!("Belum bisa mengekstrak target URL dari {}", start_url)
}

fn extract_external_target_url(html: &str, origin_base: &str) -> Option<String> {
    let doc = Html::parse_document(html);
    if let Ok(sel) = Selector::parse(".highlight a[href], .col-sm a[href], a[href]") {
        for el in doc.select(&sel) {
            if let Some(href) = el.value().attr("href")
                && href.starts_with("http")
                && !href.starts_with(origin_base)
                && !href.contains("mirrored.to")
                && !href.contains("w3.org")
                && !href.contains("cloudflare")
                && !href.contains("x.com/mirrorcreator")
            {
                return Some(href.to_string());
            }
        }
    }
    if let Ok(sel) = Selector::parse(".code_wrap code") {
        for el in doc.select(&sel) {
            let txt = el.text().collect::<String>().trim().to_string();
            if txt.starts_with("http") && !txt.contains("mirrored.to") {
                return Some(txt);
            }
        }
    }
    if let Ok(re) = Regex::new(
        r#"(?:window\.location(?:\.href)?\s*=\s*|url=)["']?(https?://(?!www\.mirrored\.to)[^\s"'<>]+)"#,
    ) && let Some(cap) = re.captures(html).and_then(|c| c.get(1))
    {
        return Some(cap.as_str().to_string());
    }
    None
}

fn extract_next_mirrored_hop(html: &str, origin_base: &str, current_url: &str) -> Option<String> {
    let doc = Html::parse_document(html);
    if let Ok(sel) = Selector::parse("a[href]") {
        for el in doc.select(&sel) {
            if let Some(href) = el.value().attr("href")
                && (href.contains("/downlink/") || href.contains("/getlink/"))
            {
                let full = normalize_mirrored_url(href, origin_base);
                if full != current_url {
                    return Some(full);
                }
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_mir(status: MirrorHostStatus) -> MirrorHostEntry {
        MirrorHostEntry {
            host_name: "mock".to_string(),
            status,
            direct_or_fetch_url: None,
        }
    }

    #[test]
    fn test_poll_plan_byse_absent_large_vs_pending_small() {
        let plan = MirrorPollPlan {
            server_priority: &["byse"],
            expected_hosts: &["byse"],
            download_host: None,
        };
        let table_without_byse = HashMap::from([
            ("vidara".to_string(), mk_mir(MirrorHostStatus::Success)),
            ("filemoon".to_string(), mk_mir(MirrorHostStatus::Pending)),
        ]);

        // <= 500 MB (treat_absent_after_table_load_as_failed = false): keep waiting up to 120s for Byse row
        let opts_small = MirrorPollOptions {
            treat_absent_after_table_load_as_failed: false,
            ..MirrorPollOptions::default()
        };
        assert!(!is_poll_plan_satisfied_with_options(
            &table_without_byse,
            false,
            &plan,
            &opts_small,
            None
        ));

        // > 500 MB (treat_absent_after_table_load_as_failed = true): stop immediately once status table loaded
        let opts_large = MirrorPollOptions {
            treat_absent_after_table_load_as_failed: true,
            ..MirrorPollOptions::default()
        };
        assert!(is_poll_plan_satisfied_with_options(
            &table_without_byse,
            false,
            &plan,
            &opts_large,
            None
        ));

        // <= 500 MB when Byse IS present as Pending: keep waiting until Success or Failed (or 120s timeout)
        let table_byse_pending = HashMap::from([
            ("byse".to_string(), mk_mir(MirrorHostStatus::Pending)),
            ("vidara".to_string(), mk_mir(MirrorHostStatus::Success)),
        ]);
        assert!(!is_poll_plan_satisfied_with_options(
            &table_byse_pending,
            false,
            &plan,
            &opts_small,
            None
        ));

        let table_byse_failed = HashMap::from([
            ("byse".to_string(), mk_mir(MirrorHostStatus::Failed)),
            ("vidara".to_string(), mk_mir(MirrorHostStatus::Success)),
        ]);
        assert!(is_poll_plan_satisfied_with_options(
            &table_byse_failed,
            false,
            &plan,
            &opts_small,
            None
        ));
    }
}
