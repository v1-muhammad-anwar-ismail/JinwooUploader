use crate::config::{AppConfig, CONFIG_FILE, WebSessionField};
use crate::core::http::{HttpClients, is_provider_switch_abort};
use crate::core::power::SleepGuard;
use crate::core::state::ResumableUploadState;
use crate::history::{HISTORY_FILE, load_history, save_record};
use crate::manifest::{
    DownloadGroupEntry, DownloadLinkItem, EpisodeManifest, StreamingServerEntry,
};
use crate::parser::{ParsedMediaMeta, format_human_size, parse_media_identifier};
use crate::providers::{
    abyss, acefile, byse, filepress, gdrive, gdplayer, gdshare, mirrored, mirroruploadx, ouo,
    vidara, voe,
};
use chrono::Local;
use console::style;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use regex::Regex;
use std::cmp::Ordering as CmpOrdering;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DriveCopyProvider {
    Acefile,
}

impl DriveCopyProvider {
    pub const ALL: [DriveCopyProvider; 1] = [Self::Acefile];

    pub fn display_name(self) -> &'static str {
        match self {
            Self::Acefile => "Acefile",
        }
    }

    pub fn session_field(self) -> WebSessionField {
        match self {
            Self::Acefile => WebSessionField::Acefile,
        }
    }

    pub fn print_cookie_guide(self) {
        match self {
            Self::Acefile => acefile::print_acefile_cookie_guide(),
        }
    }

    pub fn is_cookie_error(self, err: &anyhow::Error) -> bool {
        match self {
            Self::Acefile => acefile::is_acefile_cookie_error(err),
        }
    }

    pub async fn verify_and_refresh(
        self,
        clients: &HttpClients,
        cfg: &mut AppConfig,
    ) -> anyhow::Result<bool> {
        match self {
            Self::Acefile => acefile::verify_and_refresh_acefile_session(clients, cfg).await,
        }
    }

    pub async fn remote_from_gdrive(
        self,
        clients: &HttpClients,
        cfg: &mut AppConfig,
        gdrive_url: &str,
    ) -> anyhow::Result<String> {
        match self {
            Self::Acefile => acefile::remote_from_gdrive_with_refresh(clients, cfg, gdrive_url).await,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PendingAcefileItem {
    pub download_group_index: usize,
    pub file_name: String,
    pub file_size: u64,
    pub gdrive_url: String,
}

#[derive(Debug, Clone)]
pub struct PendingDriveCopyItem {
    pub provider: DriveCopyProvider,
    pub download_group_index: usize,
    pub file_name: String,
    pub file_size: u64,
    pub gdrive_url: String,
    pub needs_cookie_update: bool,
}

#[derive(Debug)]
pub struct WorkflowExecutionResult {
    pub manifest: EpisodeManifest,
    pub pending_drive_copies: Vec<PendingDriveCopyItem>,
    pub cookie_updated: bool,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct DriveCopyLinkOptions<'a> {
    pub include_filepress: bool,
    pub pre_filepress_url: Option<&'a str>,
}

#[derive(Debug, Clone, Default)]
pub struct StreamingResolveOutcome {
    pub server: Option<(String, String)>,
    pub filepress_url: Option<String>,
}

fn download_link_rank(provider: &str) -> u8 {
    match provider.to_ascii_lowercase().as_str() {
        "mirror" | "mirroruploadx" => 0,
        "pixeldrain" => 1,
        "googledrive" => 2,
        "acefile" => 3,
        "filepress" => 4,
        "gdshare" => 5,
        _ => u8::MAX,
    }
}

/// Orders download links canonically:
/// - Episode: Mirror -> Pixeldrain -> Acefile -> FilePress -> GDShare
/// - Batch: Mirror (or GoogleDrive if > 5 GiB) -> Pixeldrain -> Acefile -> FilePress -> GDShare
pub fn sort_download_links(links: &mut [DownloadLinkItem]) {
    links.sort_by_key(|item| download_link_rank(&item.provider));
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FolderMediaRole {
    Mp4,
    Mkv,
    Any,
}

pub fn detect_folder_role(dir: &Path) -> FolderMediaRole {
    let Some(name) = dir.file_name().and_then(|s| s.to_str()) else {
        return FolderMediaRole::Any;
    };
    let tokens: Vec<&str> = name
        .split(['_', '-', '.', ' '])
        .filter(|t| !t.is_empty())
        .collect();
    for &tok in tokens.iter().rev() {
        if tok.eq_ignore_ascii_case("mp4") || tok.eq_ignore_ascii_case("hardsub") {
            return FolderMediaRole::Mp4;
        }
        if tok.eq_ignore_ascii_case("mkv") || tok.eq_ignore_ascii_case("softsub") {
            return FolderMediaRole::Mkv;
        }
    }
    FolderMediaRole::Any
}

pub(crate) fn natural_str_cmp(a: &str, b: &str) -> CmpOrdering {
    let mut ai = a.char_indices().peekable();
    let mut bi = b.char_indices().peekable();

    while let (Some(&(ia, ca)), Some(&(ib, cb))) = (ai.peek(), bi.peek()) {
        if ca.is_ascii_digit() && cb.is_ascii_digit() {
            let mut ea = ia;
            while let Some(&(pos, ch)) = ai.peek() {
                if ch.is_ascii_digit() {
                    ea = pos + ch.len_utf8();
                    ai.next();
                } else {
                    break;
                }
            }
            let mut eb = ib;
            while let Some(&(pos, ch)) = bi.peek() {
                if ch.is_ascii_digit() {
                    eb = pos + ch.len_utf8();
                    bi.next();
                } else {
                    break;
                }
            }
            let na: u64 = a[ia..ea].parse().unwrap_or(0);
            let nb: u64 = b[ib..eb].parse().unwrap_or(0);
            if na != nb {
                return na.cmp(&nb);
            }
            let len_ord = (ea - ia).cmp(&(eb - ib));
            if len_ord != CmpOrdering::Equal {
                return len_ord;
            }
        } else {
            let la = ca.to_ascii_lowercase();
            let lb = cb.to_ascii_lowercase();
            if la != lb {
                return la.cmp(&lb);
            }
            ai.next();
            bi.next();
        }
    }
    a.len().cmp(&b.len())
}

fn natural_path_cmp(a: &Path, b: &Path) -> CmpOrdering {
    let sa = a.file_name().and_then(|s| s.to_str()).unwrap_or("");
    let sb = b.file_name().and_then(|s| s.to_str()).unwrap_or("");
    natural_str_cmp(sa, sb)
}

fn matches_role_filter(path: &Path, role: FolderMediaRole, video_only: bool) -> bool {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    if video_only && ext != "mp4" && ext != "mkv" {
        return false;
    }
    match role {
        FolderMediaRole::Any => true,
        FolderMediaRole::Mp4 => {
            if video_only {
                ext == "mp4"
            } else {
                ext == "mp4" || parse_media_identifier(&path.to_string_lossy()).format == "Mp4"
            }
        }
        FolderMediaRole::Mkv => {
            if video_only {
                ext == "mkv"
            } else {
                ext == "mkv" || parse_media_identifier(&path.to_string_lossy()).format == "Mkv"
            }
        }
    }
}

fn collect_media_recursive(
    dir: &Path,
    inherited_role: FolderMediaRole,
    video_only: bool,
    out: &mut Vec<PathBuf>,
) {
    let local_role = detect_folder_role(dir);
    let effective_role = if local_role != FolderMediaRole::Any {
        local_role
    } else {
        inherited_role
    };

    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };

    let mut files = Vec::new();
    let mut subdirs = Vec::new();
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_file() {
            files.push(p);
        } else if p.is_dir() {
            subdirs.push(p);
        }
    }

    files.sort_by(|a, b| natural_path_cmp(a, b));
    subdirs.sort_by(|a, b| natural_path_cmp(a, b));

    let role_matched: Vec<PathBuf> = files
        .iter()
        .filter(|p| matches_role_filter(p, effective_role, video_only))
        .cloned()
        .collect();

    if !role_matched.is_empty() {
        out.extend(role_matched);
    } else if effective_role != FolderMediaRole::Any {
        // Fallback: if an `_Mp4`/`_Mkv` folder happens to hold other valid files, include them cleanly
        for p in files {
            if !video_only || is_supported_episode_video(&p) {
                out.push(p);
            }
        }
    }

    for sub in subdirs {
        collect_media_recursive(&sub, effective_role, video_only, out);
    }
}

fn sort_folder_discovered_files(paths: &mut [PathBuf]) {
    paths.sort_by(|a, b| {
        let ma = parse_media_meta_with_folder_context(a, None);
        let mb = parse_media_meta_with_folder_context(b, None);
        let title_ord = natural_str_cmp(&ma.clean_title, &mb.clean_title);
        if title_ord != CmpOrdering::Equal {
            return title_ord;
        }
        // Within the same episode/range, place Mp4 before Mkv
        let rank = |fmt: &str| -> u8 {
            if fmt.eq_ignore_ascii_case("Mp4") {
                0
            } else if fmt.eq_ignore_ascii_case("Mkv") {
                1
            } else {
                2
            }
        };
        rank(&ma.format)
            .cmp(&rank(&mb.format))
            .then_with(|| natural_path_cmp(a, b))
    });
}

/// Scans a list of selected folders recursively (including `_Mp4` / `_Mkv` folders or parent
/// anime folders) in natural numeric episode order.
pub fn expand_folder_video_inputs(folders: &[PathBuf]) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for dir in folders {
        if dir.is_dir() {
            collect_media_recursive(dir, FolderMediaRole::Any, true, &mut out);
        } else if dir.is_file() && is_supported_episode_video(dir) {
            out.push(dir.clone());
        }
    }
    sort_folder_discovered_files(&mut out);
    out
}

pub fn expand_folder_any_inputs(folders: &[PathBuf]) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for dir in folders {
        if dir.is_dir() {
            collect_media_recursive(dir, FolderMediaRole::Any, false, &mut out);
        } else if dir.is_file() {
            out.push(dir.clone());
        }
    }
    sort_folder_discovered_files(&mut out);
    out
}

#[derive(Debug, Clone)]
pub struct EpisodeJobInput {
    pub title_override: Option<String>,
    pub mp4_path: Option<PathBuf>,
    pub mkv_path: Option<PathBuf>,
    pub allow_interactive_fallback: bool,
}

#[derive(Debug, Clone)]
pub struct BatchJobInput {
    pub title_override: Option<String>,
    pub files: Vec<PathBuf>,
    pub allow_interactive_fallback: bool,
}

#[derive(Debug, Clone)]
pub struct BatchGroupJob {
    pub title_override: Option<String>,
    pub mp4_path: Option<PathBuf>,
    pub mkv_path: Option<PathBuf>,
    pub extra_files: Vec<PathBuf>,
    pub allow_interactive_fallback: bool,
}

#[derive(Debug)]
pub struct EpisodeQueueItemResult {
    pub index: usize,
    pub label: String,
    pub outcome: anyhow::Result<EpisodeManifest>,
}

/// Parses one raw CLI input line containing either an unquoted path (possibly with spaces),
/// multiple quoted paths dragged together (`"a.mp4" "b.mkv"`), `file://` URIs, or directories
/// (scanned recursively with `_Mp4` / `_Mkv` role awareness) containing `.mp4`/`.mkv` files.
pub fn expand_dragged_video_inputs(raw: &str) -> Vec<PathBuf> {
    let candidates = collect_drag_candidates(raw);
    let mut out = Vec::new();
    for p in candidates {
        if p.is_file() {
            if is_supported_episode_video(&p) {
                out.push(p);
            }
        } else if p.is_dir() {
            collect_media_recursive(&p, FolderMediaRole::Any, true, &mut out);
        }
    }
    out
}

/// Parses multi-drag inputs for Batch mode (accepts any existing file, or files scanned recursively in folders).
pub fn expand_dragged_any_files(raw: &str) -> Vec<PathBuf> {
    let candidates = collect_drag_candidates(raw);
    let mut out = Vec::new();
    for p in candidates {
        if p.is_file() {
            out.push(p);
        } else if p.is_dir() {
            collect_media_recursive(&p, FolderMediaRole::Any, false, &mut out);
        }
    }
    out
}

fn collect_drag_candidates(raw: &str) -> Vec<PathBuf> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }

    if !trimmed.contains('"')
        && !trimmed.contains('\'')
        && !trimmed.starts_with("file://")
        && Path::new(trimmed).exists()
    {
        return vec![PathBuf::from(trimmed)];
    }

    split_quoted_tokens(trimmed)
        .into_iter()
        .map(|tok| decode_drag_token_to_path(&tok))
        .collect()
}

fn decode_drag_token_to_path(token: &str) -> PathBuf {
    let t = token.trim();
    if t.starts_with("file://")
        && let Ok(parsed) = url::Url::parse(t)
        && let Ok(fp) = parsed.to_file_path()
    {
        return fp;
    }
    PathBuf::from(t)
}

fn split_quoted_tokens(input: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut cur = String::new();
    let mut quote: Option<char> = None;
    let mut chars = input.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some(q) if ch == q => {
                quote = None;
                // Handle POSIX `'\''` concatenated apostrophe escaping inside single quotes
                if cfg!(unix) && q == '\'' && chars.peek() == Some(&'\\') {
                    let mut look = chars.clone();
                    look.next();
                    if look.next() == Some('\'') {
                        chars.next();
                        chars.next();
                        cur.push('\'');
                        quote = Some('\'');
                        continue;
                    }
                }
                if !cur.trim().is_empty() {
                    tokens.push(cur.trim().to_string());
                }
                cur.clear();
            }
            Some(_) => cur.push(ch),
            #[cfg(unix)]
            None if ch == '\\' => {
                if let Some(escaped) = chars.next() {
                    cur.push(escaped);
                }
            }
            None if ch == '"' || ch == '\'' => {
                if !cur.trim().is_empty() {
                    tokens.push(cur.trim().to_string());
                }
                cur.clear();
                quote = Some(ch);
            }
            None if ch.is_whitespace() => {
                if !cur.trim().is_empty() {
                    tokens.push(cur.trim().to_string());
                }
                cur.clear();
            }
            None => cur.push(ch),
        }
    }
    if !cur.trim().is_empty() {
        tokens.push(cur.trim().to_string());
    }
    tokens
}

fn is_supported_episode_video(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(|ext| ext.eq_ignore_ascii_case("mp4") || ext.eq_ignore_ascii_case("mkv"))
        .unwrap_or(false)
}

fn compact_tag_label(spaced: &str) -> String {
    spaced.chars().filter(|c| !c.is_whitespace()).collect()
}

fn has_explicit_media_tags(stem: &str) -> (bool, bool, bool) {
    let has_res = Regex::new(r"(?i)(?:^|[_\-\s.])(2160p|4k|1080p|720p|480p|360p)(?:$|[_\-\s.])")
        .ok()
        .is_some_and(|re| re.is_match(stem));
    let mut has_dub = false;
    let mut has_sub = false;
    for tok in stem.split(['_', '-', ' ']) {
        let low = tok.to_ascii_lowercase();
        if low.starts_with("dub") || low == "multidub" || low == "dualaudio" {
            has_dub = true;
        }
        if low.starts_with("sub") || low == "multisub" || low == "nosub" || low == "raw" {
            has_sub = true;
        }
    }
    (has_res, has_dub, has_sub)
}

fn extract_episode_only_token(clean_title: &str) -> Option<String> {
    let re = Regex::new(r"(?i)^(?:ep(?:isode)?[_\-\s]*|e)?0*(\d{1,4})(?:[_\-\s]*(?:end|final|tam?at))?$").ok()?;
    let caps = re.captures(clean_title.trim())?;
    let digits = caps.get(1)?.as_str();
    let num: u32 = digits.parse().ok()?;
    Some(format!("{:02}", num))
}

fn strip_folder_range_tokens(folder_clean: &str) -> String {
    let range_re = Regex::new(r"^\d{1,4}-\d{1,4}$").ok();
    let tokens: Vec<&str> = folder_clean
        .split(['_', ' '])
        .filter(|tok| {
            if tok.is_empty() {
                return false;
            }
            if let Some(ref re) = range_re
                && re.is_match(tok)
            {
                return false;
            }
            let low = tok.to_ascii_lowercase();
            low != "hardsub" && low != "softsub"
        })
        .collect();
    if tokens.is_empty() {
        folder_clean.to_string()
    } else {
        tokens.join("_")
    }
}

fn url_has_media_filename(raw_url: &str) -> bool {
    let Ok(u) = url::Url::parse(raw_url) else {
        return false;
    };
    let Some(last) = u.path_segments().and_then(|mut s| s.next_back()) else {
        return false;
    };
    let stripped = last.strip_suffix("_links").unwrap_or(last);
    let Some((_, ext)) = stripped.rsplit_once('.') else {
        return false;
    };
    matches!(
        ext.to_ascii_lowercase().as_str(),
        "mp4" | "mkv" | "webm" | "avi" | "mov" | "m4v" | "rar" | "zip" | "7z" | "tar" | "gz"
    )
}

/// Parses media metadata from `path`'s local filename (or a descriptive Mirrored.to URL
/// ending in a media/archive filename + `_links`), never letting opaque short slug URLs like
/// `https://mirroruploadx.com/f/<id>` overwrite the real file title/format. Inherits series
/// prefix, resolution, dub, and sub tags from tagged parent folders when missing.
pub fn parse_media_meta_with_folder_context(path: &Path, mirror_url: Option<&str>) -> ParsedMediaMeta {
    let file_name = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("episode.mp4");
    let mut meta = match mirror_url {
        Some(murl) if url_has_media_filename(murl) => parse_media_identifier(murl),
        _ => parse_media_identifier(file_name),
    };

    let stem = file_name
        .rsplit_once('.')
        .map(|(s, _)| s)
        .unwrap_or(file_name);
    let (has_res, has_dub, has_sub) = has_explicit_media_tags(stem);

    // Inspect nearest tagged parent folder (up to 2 levels up)
    let tagged_folder = path.ancestors().skip(1).take(2).find_map(|anc| {
        let fname = anc.file_name()?.to_str()?;
        let role = detect_folder_role(anc);
        let (fr, fd, fs) = has_explicit_media_tags(fname);
        if role != FolderMediaRole::Any || fr || fd || fs {
            Some((fname.to_string(), fr, fd, fs))
        } else {
            None
        }
    });

    if let Some((folder_name, f_res, f_dub, f_sub)) = tagged_folder {
        let fmeta = parse_media_identifier(&format!("{}.mp4", folder_name));
        let mut label_changed = false;
        if !has_res && f_res {
            meta.resolution = fmeta.resolution;
        }
        if !has_dub && f_dub {
            meta.dub = fmeta.dub;
            label_changed = true;
        }
        if !has_sub && f_sub {
            meta.sub = fmeta.sub;
            label_changed = true;
        }
        if label_changed {
            meta.download_label = format!(
                "{} - {}",
                compact_tag_label(&meta.dub),
                compact_tag_label(&meta.sub)
            );
        }
        if let Some(ep_tok) = extract_episode_only_token(&meta.clean_title) {
            let series_base = strip_folder_range_tokens(&fmeta.clean_title);
            if !series_base.is_empty() {
                meta.clean_title = format!("{}_{}", series_base, ep_tok);
            }
        }
    }

    meta
}

fn normalized_episode_pair_key(path: &Path) -> String {
    let meta = parse_media_meta_with_folder_context(path, None);
    let res_low = meta.resolution.to_ascii_lowercase();
    meta.clean_title
        .split(['_', '-', ' '])
        .filter(|tok| {
            let low = tok.to_ascii_lowercase();
            !low.is_empty()
                && low != res_low
                && !low.starts_with("dub")
                && !low.starts_with("sub")
                && low != "multisub"
                && low != "multidub"
                && low != "hardsub"
                && low != "softsub"
                && low != "mp4"
                && low != "mkv"
                && low != "rar"
                && low != "zip"
                && low != "7z"
        })
        .map(|t| {
            let low = t.to_ascii_lowercase();
            if low.chars().all(|c| c.is_ascii_digit()) {
                low.parse::<u64>().map(|n| n.to_string()).unwrap_or(low)
            } else {
                low
            }
        })
        .collect::<Vec<_>>()
        .join("_")
}

/// Pairs an unlimited list of `.mp4` and `.mkv` files by episode key while preserving arrival order.
/// When both `.mkv` and `.mp4` exist for an episode, `run_episode_workflow` processes `MKV -> MP4` sequentially.
pub fn pair_episode_files(files: &[PathBuf], allow_interactive_fallback: bool) -> Vec<EpisodeJobInput> {
    let mut keys: Vec<String> = Vec::new();
    let mut jobs: Vec<EpisodeJobInput> = Vec::new();

    for path in files {
        let ext = path
            .extension()
            .and_then(|e| e.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        let is_mp4 = ext == "mp4";
        let is_mkv = ext == "mkv";
        if !is_mp4 && !is_mkv {
            continue;
        }

        let key = normalized_episode_pair_key(path);
        let matched_idx = keys.iter().enumerate().find_map(|(i, k)| {
            if *k != key {
                return None;
            }
            if is_mp4 && jobs[i].mp4_path.is_none() {
                Some(i)
            } else if is_mkv && jobs[i].mkv_path.is_none() {
                Some(i)
            } else {
                None
            }
        });

        match matched_idx {
            Some(idx) => {
                if is_mp4 {
                    jobs[idx].mp4_path = Some(path.clone());
                } else {
                    jobs[idx].mkv_path = Some(path.clone());
                }
            }
            None => {
                keys.push(key);
                jobs.push(EpisodeJobInput {
                    title_override: None,
                    mp4_path: is_mp4.then(|| path.clone()),
                    mkv_path: is_mkv.then(|| path.clone()),
                    allow_interactive_fallback,
                });
            }
        }
    }

    jobs
}

/// Pairs unlimited batch files (e.g. `..._Mkv.rar` + `..._Mp4.rar`) by normalized title/range key,
/// so each pair completes MKV -> MP4 and emits its own JSON/MD immediately without waiting for other batches.
pub fn pair_batch_files(files: &[PathBuf], allow_interactive_fallback: bool) -> Vec<BatchGroupJob> {
    let mut keys: Vec<String> = Vec::new();
    let mut jobs: Vec<BatchGroupJob> = Vec::new();

    for path in files {
        let name = path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("batch_file");
        let parsed = parse_media_identifier(name);
        let key = normalized_episode_pair_key(path);
        let is_mp4 = parsed.format.eq_ignore_ascii_case("Mp4");
        let is_mkv = parsed.format.eq_ignore_ascii_case("Mkv");

        let matched_idx = keys.iter().enumerate().find_map(|(i, k)| {
            if *k != key {
                return None;
            }
            if is_mp4 {
                jobs[i].mp4_path.is_none().then_some(i)
            } else if is_mkv {
                jobs[i].mkv_path.is_none().then_some(i)
            } else {
                Some(i)
            }
        });

        match matched_idx {
            Some(idx) => {
                if is_mp4 {
                    jobs[idx].mp4_path = Some(path.clone());
                } else if is_mkv {
                    jobs[idx].mkv_path = Some(path.clone());
                } else {
                    jobs[idx].extra_files.push(path.clone());
                }
            }
            None => {
                keys.push(key);
                jobs.push(BatchGroupJob {
                    title_override: None,
                    mp4_path: is_mp4.then(|| path.clone()),
                    mkv_path: is_mkv.then(|| path.clone()),
                    extra_files: if !is_mp4 && !is_mkv {
                        vec![path.clone()]
                    } else {
                        Vec::new()
                    },
                    allow_interactive_fallback,
                });
            }
        }
    }

    jobs
}

pub fn episode_job_label(job: &EpisodeJobInput, fallback_idx: usize) -> String {
    job.mp4_path
        .as_ref()
        .or(job.mkv_path.as_ref())
        .map(|p| parse_media_meta_with_folder_context(p, None).clean_title)
        .unwrap_or_else(|| format!("Episode_{}", fallback_idx))
}

pub fn batch_job_label(job: &BatchGroupJob, fallback_idx: usize) -> String {
    if let Some(ref ov) = job.title_override {
        return ov.clone();
    }
    job.mp4_path
        .as_ref()
        .or(job.mkv_path.as_ref())
        .or(job.extra_files.first())
        .map(|p| parse_media_meta_with_folder_context(p, None).clean_title)
        .unwrap_or_else(|| format!("Batch_{}", fallback_idx))
}

fn print_job_banner(kind: &str, idx: usize, total: usize, label: &str, flow_hint: &str) {
    println!(
        "\n{}\n{} {} {}\n{}",
        style("============================================================").cyan(),
        style(format!("[{} {}/{}]", kind, idx, total)).cyan().bold(),
        style(label).white().bold(),
        style(flow_hint).green(),
        style("============================================================").cyan()
    );
}

pub fn print_episode_banner(ep_no: usize, total: usize, label: &str) {
    print_job_banner("Episode", ep_no, total, label, "(MKV -> MP4)");
}

pub fn print_batch_banner(batch_no: usize, total: usize, label: &str) {
    print_job_banner("Batch", batch_no, total, label, "(MirrorUploadX + GDrive + Acefile + FilePress + GDShare)");
}

/// Executes an unlimited queue of episodes strictly in alternating order:
/// Episode 1 (MKV -> MP4) -> Episode 2 (MKV -> MP4) -> ... until all episodes finish.
pub async fn run_episode_queue(
    cfg: &AppConfig,
    jobs: Vec<EpisodeJobInput>,
) -> Vec<EpisodeQueueItemResult> {
    let total = jobs.len();
    let mut results = Vec::with_capacity(total);

    for (idx, job) in jobs.into_iter().enumerate() {
        let ep_no = idx + 1;
        let label = episode_job_label(&job, ep_no);
        print_episode_banner(ep_no, total, &label);

        let outcome = run_episode_workflow(cfg, job).await;
        results.push(EpisodeQueueItemResult {
            index: ep_no,
            label,
            outcome,
        });
    }

    results
}

/// Builds a full-terminal-width progress bar style (`{wide_bar}`) with cyan provider prefix
/// and bright green percentage (`{percent:>3.green.bold}%`).
pub fn build_upload_progress_style() -> anyhow::Result<ProgressStyle> {
    let style = ProgressStyle::with_template(
        "{spinner:.cyan.bold} {prefix:.cyan.bold} [{wide_bar:.green/white}] {percent:>3.green.bold}% | {bytes}/{total_bytes} ({bytes_per_sec}, ETA {eta}) {msg}",
    )?
    .tick_chars("⠋⠙⠹⠸⠼⠴⠦⠧⠇⠏ ")
    .progress_chars("█▓░");
    Ok(style)
}

fn new_progress_bar(mp: &MultiProgress, label: &str, total_bytes: u64) -> ProgressBar {
    let pb = mp.add(ProgressBar::new(total_bytes));
    let style = build_upload_progress_style().unwrap_or_else(|_| ProgressStyle::default_bar());
    pb.set_style(style);
    pb.set_prefix(format!("{:<14}", label));
    pb.enable_steady_tick(std::time::Duration::from_millis(120));
    pb
}

struct PreparedMediaSource {
    file_path: PathBuf,
    file_name: String,
    file_size: u64,
    parsed: ParsedMediaMeta,
    mirror_url: Option<String>,
    mirror_hosts: HashMap<String, mirrored::MirrorHostEntry>,
    byse_skipped: bool,
    used_mirror_upload_x: bool,
    mux_job_ctx: Option<(String, String, String)>,
    gdrive_was_pending: bool,
    gdrive_url: Option<String>,
}

async fn rescue_hosts_from_mux_mirrored(
    clients: &HttpClients,
    cfg: &AppConfig,
    mirrored_to_url: &str,
    file_size: u64,
    want_byse: bool,
    want_vidara: bool,
    need_streams: bool,
    mirror_hosts: &mut HashMap<String, mirrored::MirrorHostEntry>,
    warnings: &mut Vec<String>,
) {
    let need_gdrive = mirror_hosts
        .get("googledrive")
        .map(|e| e.status != mirrored::MirrorHostStatus::Success)
        .unwrap_or(true);
    if !want_byse && !want_vidara && !need_gdrive {
        return;
    }

    let mut priority_hosts: Vec<&'static str> = Vec::new();
    let mut expected_hosts: Vec<&'static str> = Vec::new();
    if want_byse {
        priority_hosts.push("byse");
        expected_hosts.push("byse");
    }
    if want_vidara {
        priority_hosts.push("vidara");
        expected_hosts.push("vidara");
    }
    if need_gdrive {
        expected_hosts.push("googledrive");
    }

    let (timeout_secs, interval_secs) = if want_byse {
        (
            cfg.upload_settings.mirrored_poll_timeout_secs.max(2).min(120),
            cfg.upload_settings.mirrored_poll_interval_secs.max(1).min(5),
        )
    } else if !need_streams && !need_gdrive {
        (12, 4)
    } else {
        (60, 6)
    };

    let mut target_parts: Vec<&'static str> = Vec::new();
    if want_byse {
        target_parts.push("Byse");
    }
    if want_vidara {
        target_parts.push("Vidara");
    }
    if need_gdrive {
        target_parts.push("Google Drive");
    }
    let target_label = target_parts.join(" & ");
    println!(
        "  {} Mengecek {} via {} (maks {}s{})...",
        style("[MUX->Mirrored]").cyan().bold(),
        style(&target_label).cyan(),
        style(mirrored_to_url).green(),
        timeout_secs,
        if want_byse && file_size > mirrored::MIRRORED_BYSE_MAX_BYTES {
            ", >500 MB berhenti cepat jika Byse absen"
        } else {
            ""
        }
    );

    let plan = mirrored::MirrorPollPlan {
        server_priority: &priority_hosts,
        expected_hosts: &expected_hosts,
        download_host: need_gdrive.then_some("googledrive"),
    };
    let opts = mirrored::MirrorPollOptions {
        mkv_byse_fallback_after: None,
        max_timeout_override: Some(Duration::from_secs(timeout_secs)),
        poll_interval_override: Some(Duration::from_secs(interval_secs)),
        treat_absent_after_table_load_as_failed: want_byse
            && file_size > mirrored::MIRRORED_BYSE_MAX_BYTES,
    };
    let origin_base = mirrored::derive_mirrored_base(cfg);
    match mirrored::poll_and_extract_mirror_links_with_options(
        clients,
        cfg,
        &origin_base,
        mirrored_to_url,
        &plan,
        &opts,
    )
    .await
    {
        Ok(extracted) => {
            for (k, entry) in extracted {
                if entry.status == mirrored::MirrorHostStatus::Success
                    && entry.direct_or_fetch_url.is_some()
                    && mirror_hosts
                        .get(&k)
                        .map(|cur| cur.status != mirrored::MirrorHostStatus::Success)
                        .unwrap_or(true)
                {
                    mirror_hosts.insert(k, entry);
                }
            }
        }
        Err(e) => {
            warnings.push(format!(
                "Ekstrak {} via Mirrored.to ({}) gagal: {}",
                target_label, mirrored_to_url, e
            ));
        }
    }
}

async fn maybe_rescue_mux_hosts_from_mirrored(
    clients: &HttpClients,
    cfg: &AppConfig,
    mux_role: mirroruploadx::MuxRole,
    file_size: u64,
    mirrored_to_url: Option<&str>,
    mirror_hosts: &mut HashMap<String, mirrored::MirrorHostEntry>,
    warnings: &mut Vec<String>,
) {
    let Some(m_to_url) = mirrored_to_url else {
        return;
    };
    let need_gdrive = mirror_hosts
        .get("googledrive")
        .map(|e| e.status != mirrored::MirrorHostStatus::Success)
        .unwrap_or(true);
    let is_stream_role = matches!(mux_role, mirroruploadx::MuxRole::Mp4 | mirroruploadx::MuxRole::Mkv);
    if !is_stream_role && !need_gdrive {
        return;
    }
    let needed_streams = mirroruploadx::mux_needed_streams(mux_role);
    let need_streams =
        needed_streams > 0 && mirroruploadx::count_mux_stream_successes(mirror_hosts) < needed_streams;
    let byse_missing = is_stream_role
        && mirror_hosts
            .get("byse")
            .map(|e| e.status != mirrored::MirrorHostStatus::Success)
            .unwrap_or(true);
    let vidara_missing = is_stream_role
        && mirror_hosts
            .get("vidara")
            .map(|e| e.status != mirrored::MirrorHostStatus::Success)
            .unwrap_or(true);

    if byse_missing || vidara_missing || need_gdrive {
        rescue_hosts_from_mux_mirrored(
            clients,
            cfg,
            m_to_url,
            file_size,
            byse_missing,
            vidara_missing,
            need_streams,
            mirror_hosts,
            warnings,
        )
        .await;
    }
}

pub const MIRRORED_FALLBACK_NOTICE: &str =
    "Sistem akan melanjutkan proses upload ke provider Mirrored.to! Pastikan setup Host Favorit Anda di Mirrored.to sudah benar!";
pub const MUX_CONNECTIONS_URL: &str = "https://mirroruploadx.com/id/connections";
pub const MUX_MONETIZATION_URL: &str = "https://mirroruploadx.com/id/monetization";
pub const MUX_DASHBOARD_URL: &str = "https://mirroruploadx.com/id/dashboard";
const MUX_SETUP_STREAM_HOSTS: &str = "Byse, Vidara, Stream Origin, EarnVids, Voe.sx";
const MUX_SETUP_DOWNLOAD_HOSTS: &str =
    "Google Drive (OAuth), FreeDL, Pixeldrain, UploadG, ZincDrive (Batch <= 4 GiB), Mirrored.to (<= 1 GiB)";
const MUX_SETUP_OPTIONAL_HOSTS: &str = "OdinFile, Filester, MegaUp";

/// Builds the plain-text MirrorUploadX account setup checklist (Koneksi hosts & Ouo.io Monetisasi).
pub fn format_mux_account_setup_guide() -> String {
    format!(
        "Panduan Setup Akun MirrorUploadX Baru:\n\
         - Halaman Koneksi ({}):\n\
           * Stream (wajib): {} (Byse otomatis dilewati MUX jika maintenance)\n\
           * Download/Mirror (wajib): {}\n\
           * Guest/Opsional: {} (Dropcube otomatis guest upload & tidak ada di halaman Koneksi)\n\
         - Halaman Monetisasi ({}):\n\
           * WAJIB aktifkan & isi API Key Ouo.io untuk monetisasi shortlink!",
        MUX_CONNECTIONS_URL,
        MUX_SETUP_STREAM_HOSTS,
        MUX_SETUP_DOWNLOAD_HOSTS,
        MUX_SETUP_OPTIONAL_HOSTS,
        MUX_MONETIZATION_URL
    )
}

/// Displays the MirrorUploadX Koneksi host checklist and Ouo.io Monetisasi reminder in the CLI.
pub fn print_mux_account_setup_guide() {
    println!(
        "\n  {} {}",
        style("[Checklist Setup Akun MirrorUploadX Baru]").cyan().bold(),
        style(MUX_CONNECTIONS_URL).underlined()
    );
    println!(
        "    • {} -> wajib hubungkan:",
        style("Koneksi Host").white().bold()
    );
    println!(
        "      - Stream: {} {}",
        style(MUX_SETUP_STREAM_HOSTS).green(),
        style("(Byse otomatis dilewati MUX saat maintenance)").dim()
    );
    println!(
        "      - Download/Mirror: {}",
        style(MUX_SETUP_DOWNLOAD_HOSTS).green()
    );
    println!(
        "      - Guest/Opsional: {} {}",
        style(MUX_SETUP_OPTIONAL_HOSTS).dim(),
        style("(Dropcube otomatis guest upload — tidak tampil di /id/connections)").cyan()
    );
    println!(
        "    {} {} -> {}",
        style("⚠").yellow().bold(),
        style(format!("Monetisasi ({})", MUX_MONETIZATION_URL))
            .yellow()
            .bold(),
        style("WAJIB aktifkan & isi API Key Ouo.io!").yellow().bold()
    );
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MuxFailoverPromptDecision {
    AddAccount {
        provider_name: String,
        api_key: String,
    },
    FallbackToMirrored,
}

fn prompt_cli_mux_failover(
    file_name: &str,
    tried_names: &[String],
    err: &anyhow::Error,
    file_size: u64,
) -> MuxFailoverPromptDecision {
    println!(
        "\n{} File: {}",
        style("[MirrorUploadX Habis Kuota / Failover]").yellow().bold(),
        style(file_name).cyan()
    );
    println!("  Alasan: {}", style(err).red());
    if !tried_names.is_empty() {
        println!("  Akun dicoba: {}", style(tried_names.join(", ")).dim());
    }
    println!(
        "  {} Tambahkan Nama Provider & API Key akun MirrorUploadX baru untuk melanjutkan upload.",
        style("ℹ").cyan()
    );
    print_mux_account_setup_guide();
    println!();

    loop {
        let name_input: String = dialoguer::Input::new()
            .with_prompt("Nama Provider MirrorUploadX baru (misal: MirrorUploaderXBackup_3, Enter untuk kosongkan)")
            .allow_empty(true)
            .interact_text()
            .unwrap_or_default();
        let clean_name = name_input.trim().to_string();

        let key_input: String = if clean_name.is_empty() {
            String::new()
        } else {
            dialoguer::Input::new()
                .with_prompt(format!(
                    "API KEY akun MirrorUploadX baru untuk '{}' (Enter untuk kosongkan)",
                    clean_name
                ))
                .allow_empty(true)
                .interact_text()
                .unwrap_or_default()
        };
        let clean_key = key_input.trim().to_string();

        if !clean_name.is_empty() && !clean_key.is_empty() {
            if clean_name.eq_ignore_ascii_case("MirrorUploadXApiBase") {
                println!(
                    "  {} '{}' adalah key URL endpoint, bukan nama akun. Gunakan nama seperti MirrorUploaderXBackup_3.",
                    style("⚠").yellow().bold(),
                    clean_name
                );
                continue;
            }
            return MuxFailoverPromptDecision::AddAccount {
                provider_name: clean_name,
                api_key: clean_key,
            };
        }

        println!(
            "\n  {} {}",
            style("⚠").yellow().bold(),
            style(MIRRORED_FALLBACK_NOTICE).yellow().bold()
        );
        if file_size > mirrored::MIRRORED_MAX_BYTES {
            println!(
                "  {} Catatan: ukuran file ({}) melebihi batas 1024 MB Mirrored.to, sehingga setelah konfirmasi sistem akan fallback ke Google Drive / Direct API.",
                style("ℹ").cyan(),
                format_human_size(file_size)
            );
        }

        let confirm_opts = [
            "Ya, lanjutkan proses upload ke Mirrored.to",
            "Tidak, input Nama Provider & API Key MirrorUploadX baru",
        ];
        let sel = dialoguer::Select::new()
            .with_prompt("Yakin lanjut fallback ke Mirrored.to?")
            .items(&confirm_opts)
            .default(0)
            .interact()
            .unwrap_or(0);
        if sel == 0 {
            return MuxFailoverPromptDecision::FallbackToMirrored;
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn attempt_mux_upload_with_failover_prompt<F>(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    mp: &MultiProgress,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    role_label: &str,
    mux_role: mirroruploadx::MuxRole,
    allow_interactive_fallback: bool,
    skip_mux_prompt: &mut bool,
    mut prompt_fn: F,
) -> anyhow::Result<mirroruploadx::MuxUploadResult>
where
    F: FnMut(&str, &[String], &anyhow::Error, u64) -> MuxFailoverPromptDecision,
{
    let mut tried_keys: HashSet<String> = HashSet::new();
    let mut extra_entries: Vec<mirroruploadx::MuxKeyEntry> = Vec::new();

    loop {
        let pb = new_progress_bar(mp, &format!("[MUX {}]", role_label), file_size);
        match mirroruploadx::upload_and_mirror_with_tracking(
            clients,
            cfg,
            file_path,
            file_name,
            file_size,
            mux_role,
            Some(&pb),
            &mut tried_keys,
            &extra_entries,
        )
        .await
        {
            Ok(res) => {
                if !pb.is_finished() {
                    pb.finish_with_message("Upload selesai");
                }
                return Ok(res);
            }
            Err(e) => {
                let is_too_large = e
                    .downcast_ref::<mirroruploadx::MuxFailoverError>()
                    .is_some_and(|fe| fe.code == "FILE_TOO_LARGE");
                if is_too_large {
                    if !pb.is_finished() {
                        pb.abandon_with_message("Melebihi batas 5 GiB");
                    }
                    return Err(e);
                }

                // Check if user edited `config.json` externally mid-run with a new key
                let synced = cfg.sync_mux_keys_from_disk();
                let has_untried_key = mirroruploadx::derive_mux_key_entries(cfg)
                    .into_iter()
                    .any(|entry| !tried_keys.contains(&entry.api_key));
                if !synced.is_empty() && has_untried_key {
                    pb.finish_and_clear();
                    println!(
                        "  {} Terdeteksi akun MirrorUploadX baru di {} ({}) — melanjutkan upload...",
                        style("🔄").cyan().bold(),
                        CONFIG_FILE,
                        synced.join(", ")
                    );
                    continue;
                }

                if !allow_interactive_fallback || *skip_mux_prompt {
                    if !pb.is_finished() {
                        pb.abandon_with_message("Failover ke Mirrored.to");
                    }
                    return Err(e);
                }

                pb.finish_and_clear();
                drop(pb);

                let tried_names: Vec<String> = mirroruploadx::derive_mux_key_entries(cfg)
                    .into_iter()
                    .chain(extra_entries.iter().cloned())
                    .filter(|entry| tried_keys.contains(&entry.api_key))
                    .map(|entry| entry.name)
                    .collect();

                match prompt_fn(file_name, &tried_names, &e, file_size) {
                    MuxFailoverPromptDecision::AddAccount {
                        provider_name,
                        api_key,
                    } => {
                        let clean_name = provider_name.trim().to_string();
                        let clean_key = api_key.trim().to_string();
                        if clean_name.is_empty() || clean_key.is_empty() {
                            *skip_mux_prompt = true;
                            return Err(e);
                        }
                        let save_path = cfg
                            .active_config_path()
                            .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
                        if let Err(se) = cfg.save_api_key(&save_path, &clean_name, &clean_key) {
                            cfg.set_key(&clean_name, &clean_key);
                            println!(
                                "  {} Gagal menyimpan '{}' ke {}: {}",
                                style("⚠").yellow(),
                                clean_name,
                                save_path.display(),
                                se
                            );
                        } else {
                            println!(
                                "  {} Akun '{}' tersimpan ke {}! Melanjutkan proses upload...",
                                style("✓").green().bold(),
                                clean_name,
                                save_path.display()
                            );
                        }
                        if !AppConfig::is_mux_account_entry(&clean_name, &clean_key) {
                            extra_entries.push(mirroruploadx::MuxKeyEntry {
                                name: clean_name,
                                api_key: clean_key,
                                is_backup: true,
                            });
                        }
                        continue;
                    }
                    MuxFailoverPromptDecision::FallbackToMirrored => {
                        *skip_mux_prompt = true;
                        return Err(e);
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
pub enum MuxDashboardDuplicateCase {
    BothTopSameTitle {
        title: String,
        files: [mirroruploadx::MuxDashboardTopEntry; 2],
    },
    TopOneMatchesTitle {
        title: String,
        top_entry: mirroruploadx::MuxDashboardTopEntry,
        top_format: String,
        remaining_format: Option<String>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MuxDashboardDuplicateDecision {
    UseExistingAndContinue,
    ReuploadAll,
    SkipEpisode,
}

#[derive(Debug, Clone)]
pub struct MuxEpisodeReusePlan {
    pub skip_entire_episode: bool,
    pub upload_mkv: bool,
    pub upload_mp4: bool,
    pub reused_mkv: Option<mirroruploadx::MuxUploadResult>,
    pub reused_mp4: Option<mirroruploadx::MuxUploadResult>,
}

impl Default for MuxEpisodeReusePlan {
    fn default() -> Self {
        Self {
            skip_entire_episode: false,
            upload_mkv: true,
            upload_mp4: true,
            reused_mkv: None,
            reused_mp4: None,
        }
    }
}

fn derive_job_clean_title(
    mkv_path: Option<&Path>,
    mp4_path: Option<&Path>,
    title_override: Option<&str>,
) -> Option<String> {
    if let Some(ov) = title_override.map(str::trim).filter(|s| !s.is_empty()) {
        return Some(ov.to_string());
    }
    mkv_path
        .or(mp4_path)
        .map(|p| parse_media_meta_with_folder_context(p, None).clean_title)
}

/// Inspects the top 2 files on MirrorUploadX Dashboard (`https://mirroruploadx.com/id/dashboard`):
/// 1) If the top 2 files share the same base title (`clean_title`) and it matches `target_title`,
///    returns `BothTopSameTitle`.
/// 2) If the top 2 files have different names (or only 1 exists), checks ONLY the top-1 file;
///    if its base title matches `target_title`, checks its format (`Mkv`/`Mp4`) and identifies any
///    remaining format left to upload.
pub fn inspect_mux_dashboard_for_job(
    top2: &[mirroruploadx::MuxDashboardTopEntry],
    target_title: &str,
    has_mkv: bool,
    has_mp4: bool,
) -> Option<MuxDashboardDuplicateCase> {
    let first = top2.first()?;
    let meta0 = parse_media_identifier(&first.file.name);

    if top2.len() >= 2 {
        let meta1 = parse_media_identifier(&top2[1].file.name);
        if meta0.clean_title.eq_ignore_ascii_case(&meta1.clean_title) {
            if meta0.clean_title.eq_ignore_ascii_case(target_title) {
                return Some(MuxDashboardDuplicateCase::BothTopSameTitle {
                    title: meta0.clean_title,
                    files: [top2[0].clone(), top2[1].clone()],
                });
            }
            return None;
        }
    }

    if !meta0.clean_title.eq_ignore_ascii_case(target_title) {
        return None;
    }

    let remaining_format = if meta0.format.eq_ignore_ascii_case("Mkv") && has_mp4 {
        Some("Mp4".to_string())
    } else if meta0.format.eq_ignore_ascii_case("Mp4") && has_mkv {
        Some("Mkv".to_string())
    } else {
        None
    };

    Some(MuxDashboardDuplicateCase::TopOneMatchesTitle {
        title: meta0.clean_title,
        top_entry: first.clone(),
        top_format: meta0.format,
        remaining_format,
    })
}

fn format_dashboard_entry_summary(entry: &mirroruploadx::MuxDashboardTopEntry) -> String {
    let slug = entry.file.share_slug.as_deref().unwrap_or("-");
    let url = if slug != "-" {
        format!("https://mirroruploadx.com/f/{}", slug)
    } else {
        entry.file.id.clone()
    };
    format!(
        "{} ({}, {}, status: {}, {})",
        entry.file.name,
        format_human_size(entry.file.size_bytes),
        entry.account_name,
        entry.file.job_status,
        url
    )
}

pub fn prompt_cli_mux_dashboard_duplicate(
    case: &MuxDashboardDuplicateCase,
) -> MuxDashboardDuplicateDecision {
    match case {
        MuxDashboardDuplicateCase::BothTopSameTitle { title, files } => {
            println!(
                "\n{} File yang akan diupload ({}) sudah ada 2 file paling atas di MirrorUploadX ({}):",
                style("[Deteksi Dashboard MirrorUploadX]").yellow().bold(),
                style(title).cyan().bold(),
                style(MUX_DASHBOARD_URL).underlined()
            );
            for (idx, f) in files.iter().enumerate() {
                println!("  {}. {}", idx + 1, style(format_dashboard_entry_summary(f)).dim());
            }
            println!(
                "  {} Silakan cek halaman {} apakah '{}' benar-benar sudah terupload!",
                style("ℹ").cyan(),
                style(MUX_DASHBOARD_URL).cyan(),
                style(title).white().bold()
            );
            loop {
                let raw: String = dialoguer::Input::new()
                    .with_prompt(
                        "Sudah benar-benar terupload di MirrorUploadX? (Enter = Ya sudah ada, lanjut proses berikutnya | n/N = Upload file tersebut)",
                    )
                    .allow_empty(true)
                    .interact_text()
                    .unwrap_or_default();
                let t = raw.trim();
                if t.is_empty() || t.eq_ignore_ascii_case("y") || t.eq_ignore_ascii_case("ya") {
                    return MuxDashboardDuplicateDecision::UseExistingAndContinue;
                }
                if t.eq_ignore_ascii_case("n") || t.eq_ignore_ascii_case("no") || t.eq_ignore_ascii_case("tidak") {
                    return MuxDashboardDuplicateDecision::ReuploadAll;
                }
                println!("  {} Tekan Enter / 'y' atau ketik 'n'.", style("⚠").yellow());
            }
        }
        MuxDashboardDuplicateCase::TopOneMatchesTitle {
            title,
            top_entry,
            top_format,
            remaining_format,
        } => {
            println!(
                "\n{} File {} (versi {}) sudah ada di file paling atas MirrorUploadX ({}):",
                style("[Deteksi Dashboard MirrorUploadX]").yellow().bold(),
                style(title).cyan().bold(),
                style(top_format).green().bold(),
                style(MUX_DASHBOARD_URL).underlined()
            );
            println!("  • {}", style(format_dashboard_entry_summary(top_entry)).dim());

            if let Some(rem) = remaining_format {
                let prompt = format!(
                    "Apakah lanjut upload file \"{}\" versi {}? (Enter/Y = Ya, pakai {} yg ada & lanjut upload {} | R = Upload ulang Mkv & Mp4 | n/N = Batal/lewati)",
                    title, rem, top_format, rem
                );
                loop {
                    let raw: String = dialoguer::Input::new()
                        .with_prompt(&prompt)
                        .allow_empty(true)
                        .interact_text()
                        .unwrap_or_default();
                    let t = raw.trim();
                    if t.is_empty() || t.eq_ignore_ascii_case("y") || t.eq_ignore_ascii_case("ya") {
                        return MuxDashboardDuplicateDecision::UseExistingAndContinue;
                    }
                    if t.eq_ignore_ascii_case("r") || t.eq_ignore_ascii_case("reupload") {
                        return MuxDashboardDuplicateDecision::ReuploadAll;
                    }
                    if t.eq_ignore_ascii_case("n") || t.eq_ignore_ascii_case("no") || t.eq_ignore_ascii_case("tidak") {
                        return MuxDashboardDuplicateDecision::SkipEpisode;
                    }
                    println!("  {} Tekan Enter / 'y', ketik 'r', atau ketik 'n'.", style("⚠").yellow());
                }
            } else {
                println!(
                    "  {} Silakan cek halaman {} apakah '{}' benar-benar sudah terupload!",
                    style("ℹ").cyan(),
                    style(MUX_DASHBOARD_URL).cyan(),
                    style(title).white().bold()
                );
                loop {
                    let raw: String = dialoguer::Input::new()
                        .with_prompt(
                            "Sudah benar-benar terupload di MirrorUploadX? (Enter = Ya sudah ada, lanjut proses berikutnya | n/N = Upload file tersebut)",
                        )
                        .allow_empty(true)
                        .interact_text()
                        .unwrap_or_default();
                    let t = raw.trim();
                    if t.is_empty() || t.eq_ignore_ascii_case("y") || t.eq_ignore_ascii_case("ya") {
                        return MuxDashboardDuplicateDecision::UseExistingAndContinue;
                    }
                    if t.eq_ignore_ascii_case("n") || t.eq_ignore_ascii_case("no") || t.eq_ignore_ascii_case("tidak") {
                        return MuxDashboardDuplicateDecision::ReuploadAll;
                    }
                    println!("  {} Tekan Enter / 'y' atau ketik 'n'.", style("⚠").yellow());
                }
            }
        }
    }
}

pub async fn resolve_mux_dashboard_reuse_plan_with_prompt<F>(
    clients: &HttpClients,
    cfg: &AppConfig,
    mkv_path: Option<&Path>,
    mp4_path: Option<&Path>,
    title_override: Option<&str>,
    mut prompt_fn: F,
) -> MuxEpisodeReusePlan
where
    F: FnMut(&MuxDashboardDuplicateCase) -> MuxDashboardDuplicateDecision,
{
    if mirroruploadx::derive_mux_keys(cfg).is_empty() {
        return MuxEpisodeReusePlan::default();
    }
    let Some(target_title) = derive_job_clean_title(mkv_path, mp4_path, title_override) else {
        return MuxEpisodeReusePlan::default();
    };
    let top2 = mirroruploadx::fetch_mux_dashboard_top_files(clients, cfg, 2).await;
    let Some(dup_case) =
        inspect_mux_dashboard_for_job(&top2, &target_title, mkv_path.is_some(), mp4_path.is_some())
    else {
        return MuxEpisodeReusePlan::default();
    };

    let decision = prompt_fn(&dup_case);
    match decision {
        MuxDashboardDuplicateDecision::ReuploadAll => MuxEpisodeReusePlan::default(),
        MuxDashboardDuplicateDecision::SkipEpisode => MuxEpisodeReusePlan {
            skip_entire_episode: true,
            ..Default::default()
        },
        MuxDashboardDuplicateDecision::UseExistingAndContinue => {
            let api_base = mirroruploadx::derive_mux_api_base(cfg);
            let mut plan = MuxEpisodeReusePlan::default();

            let matched_entries: Vec<&mirroruploadx::MuxDashboardTopEntry> = match &dup_case {
                MuxDashboardDuplicateCase::BothTopSameTitle { files, .. } => files.iter().collect(),
                MuxDashboardDuplicateCase::TopOneMatchesTitle { top_entry, .. } => vec![top_entry],
            };

            for entry in matched_entries {
                let fmt = parse_media_identifier(&entry.file.name).format;
                let fetched = mirroruploadx::fetch_existing_file_mirrors_with_base(
                    clients,
                    &api_base,
                    &entry.api_key,
                    &entry.file.id,
                    entry.file.share_slug.as_deref(),
                )
                .await;
                if let Ok(mux_res) = fetched {
                    if fmt.eq_ignore_ascii_case("Mkv") && plan.reused_mkv.is_none() {
                        plan.reused_mkv = Some(mux_res);
                        plan.upload_mkv = false;
                    } else if fmt.eq_ignore_ascii_case("Mp4") && plan.reused_mp4.is_none() {
                        plan.reused_mp4 = Some(mux_res);
                        plan.upload_mp4 = false;
                    }
                }
            }

            if let Some(p) = mkv_path
                && !plan.upload_mkv
            {
                ResumableUploadState::clear(&ResumableUploadState::state_file_for("mirroruploadx", p));
            }
            if let Some(p) = mp4_path
                && !plan.upload_mp4
            {
                ResumableUploadState::clear(&ResumableUploadState::state_file_for("mirroruploadx", p));
            }

            // On BothTopSameTitle (or single-file verification) where user confirmed upload already exists,
            // never upload missing files automatically; if nothing could be fetched, skip cleanly.
            if matches!(dup_case, MuxDashboardDuplicateCase::BothTopSameTitle { .. }) {
                plan.upload_mkv = false;
                plan.upload_mp4 = false;
                if plan.reused_mkv.is_none() && plan.reused_mp4.is_none() {
                    plan.skip_entire_episode = true;
                }
            } else if let MuxDashboardDuplicateCase::TopOneMatchesTitle {
                remaining_format: None,
                ..
            } = dup_case
            {
                plan.upload_mkv = false;
                plan.upload_mp4 = false;
                if plan.reused_mkv.is_none() && plan.reused_mp4.is_none() {
                    plan.skip_entire_episode = true;
                }
            }

            plan
        }
    }
}

pub async fn resolve_mux_dashboard_reuse_plan_cli(
    clients: &HttpClients,
    cfg: &AppConfig,
    mkv_path: Option<&Path>,
    mp4_path: Option<&Path>,
    title_override: Option<&str>,
) -> MuxEpisodeReusePlan {
    resolve_mux_dashboard_reuse_plan_with_prompt(
        clients,
        cfg,
        mkv_path,
        mp4_path,
        title_override,
        prompt_cli_mux_dashboard_duplicate,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn prepare_media_source_with_reuse(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    mp: &MultiProgress,
    hist_path: &Path,
    file_path: &Path,
    role_label: &str,
    mux_role: mirroruploadx::MuxRole,
    allow_interactive_fallback: bool,
    skip_mux_prompt: &mut bool,
    pre_resolved_mux: Option<mirroruploadx::MuxUploadResult>,
    warnings: &mut Vec<String>,
) -> anyhow::Result<PreparedMediaSource> {
    let meta_fs = std::fs::metadata(file_path)?;
    let file_size = meta_fs.len();
    let default_name = match mux_role {
        mirroruploadx::MuxRole::Mkv => "episode.mkv",
        mirroruploadx::MuxRole::Mp4 => "episode.mp4",
        mirroruploadx::MuxRole::Batch => "batch_archive.rar",
    };
    let file_name = file_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or(default_name)
        .to_string();

    let mut mirror_url: Option<String> = None;
    let mut mirror_hosts: HashMap<String, mirrored::MirrorHostEntry> = HashMap::new();
    let mut byse_skipped = file_size > mirrored::MIRRORED_BYSE_MAX_BYTES;
    let mut used_mirror_upload_x = false;
    let mut mux_job_ctx: Option<(String, String, String)> = None;
    let mut gdrive_was_pending = false;

    let synced_mux = cfg.sync_mux_keys_from_disk();
    if !synced_mux.is_empty() {
        println!(
            "  {} Terdeteksi akun MirrorUploadX baru di {}: {}",
            style("🔄").cyan().bold(),
            CONFIG_FILE,
            synced_mux.join(", ")
        );
    }

    // 1. Primary path: Reuse dashboard result OR upload to MirrorUploadX (up to 5 GiB)
    let has_mux_key = !mirroruploadx::derive_mux_keys(cfg).is_empty();
    if let Some(res) = pre_resolved_mux {
        used_mirror_upload_x = true;
        byse_skipped = false;
        mirror_url = Some(res.share_url.clone());
        mirror_hosts = res.hosts;
        mux_job_ctx = Some((res.api_base, res.api_key, res.upload_job_id));
        println!(
            "  {} MirrorUploadX {} pakai link Dashboard -> {} (hemat {} kuota upload!)",
            style("[MUX Reuse]").green().bold(),
            role_label,
            style(&res.share_url).green(),
            format_human_size(file_size)
        );
        maybe_rescue_mux_hosts_from_mirrored(
            clients,
            cfg,
            mux_role,
            file_size,
            res.mirrored_to_url.as_deref(),
            &mut mirror_hosts,
            warnings,
        )
        .await;
    } else if has_mux_key && file_size <= mirroruploadx::MUX_MAX_BYTES {
        match attempt_mux_upload_with_failover_prompt(
            clients,
            cfg,
            mp,
            file_path,
            &file_name,
            file_size,
            role_label,
            mux_role,
            allow_interactive_fallback,
            skip_mux_prompt,
            prompt_cli_mux_failover,
        )
        .await
        {
            Ok(res) => {
                used_mirror_upload_x = true;
                byse_skipped = false; // MirrorUploadX Byse accepts files > 500 MB
                mirror_url = Some(res.share_url.clone());
                mirror_hosts = res.hosts;
                mux_job_ctx = Some((res.api_base, res.api_key, res.upload_job_id));
                let _ = save_record(
                    hist_path,
                    &file_name,
                    file_size,
                    "MirrorUploadX",
                    &res.share_url,
                    "berhasil",
                    None,
                )
                .await;

                println!(
                    "  {} MirrorUploadX {} siap -> {}",
                    style("[MUX Link]").green().bold(),
                    role_label,
                    style(&res.share_url).green()
                );

                // If Byse / Vidara (or GoogleDrive) was missing in MUX and `mirroredto` exists,
                // check Mirrored.to (up to 120s for Byse when eligible, immediate stop if Failed / absent > 500 MB).
                maybe_rescue_mux_hosts_from_mirrored(
                    clients,
                    cfg,
                    mux_role,
                    file_size,
                    res.mirrored_to_url.as_deref(),
                    &mut mirror_hosts,
                    warnings,
                )
                .await;

                gdrive_was_pending = false;
            }
            Err(e) => {
                warnings.push(format!(
                    "MirrorUploadX {} gagal ({}); beralih ke fallback Mirrored.to / Direct API.",
                    role_label, e
                ));
                let _ = save_record(
                    hist_path,
                    &file_name,
                    file_size,
                    "MirrorUploadX",
                    "",
                    "gagal",
                    Some(e.to_string()),
                )
                .await;
            }
        }
    } else if has_mux_key && file_size > mirroruploadx::MUX_MAX_BYTES {
        warnings.push(format!(
            "{} ({}) > 5 GiB (batas MirrorUploadX); langsung fallback Google Drive / API host.",
            role_label,
            format_human_size(file_size)
        ));
    }

    // 2. Fallback path: Mirrored.to (when MirrorUploadX is unavailable / down / quota exhausted / unconfigured)
    if !used_mirror_upload_x
        && file_size <= mirrored::MIRRORED_MAX_BYTES
        && cfg.get_key("Mirrored.to").is_some()
    {
        let pb = new_progress_bar(mp, &format!("[Mirror {}]", role_label), file_size);
        match mirrored::upload_mirrored(clients, cfg, file_path, &file_name, file_size, Some(&pb)).await {
            Ok(res) => {
                pb.finish_with_message("Selesai");
                byse_skipped =
                    res.byse_skipped_due_to_limit || file_size > mirrored::MIRRORED_BYSE_MAX_BYTES;
                mirror_url = Some(res.mirror_url.clone());
                let _ = save_record(
                    hist_path,
                    &file_name,
                    file_size,
                    "Mirrored.to",
                    &res.mirror_url,
                    "berhasil",
                    None,
                )
                .await;

                println!(
                    "Menunggu status {} ({}) untuk {}...",
                    style("Mirrored.to").cyan().bold(),
                    role_label,
                    style(&res.mirror_url).green()
                );
                let server_priority: &[&str] = match mux_role {
                    mirroruploadx::MuxRole::Mkv => &["vidara", "byse", "voe"],
                    mirroruploadx::MuxRole::Mp4 => &["byse", "vidara", "voe"],
                    mirroruploadx::MuxRole::Batch => &[],
                };
                match poll_mirror_for_role(
                    clients,
                    cfg,
                    &res.mirror_url,
                    server_priority,
                    byse_skipped,
                    None,
                )
                .await
                {
                    Ok(hosts) => {
                        gdrive_was_pending = !matches!(
                            hosts.get("googledrive").map(|e| &e.status),
                            Some(mirrored::MirrorHostStatus::Success | mirrored::MirrorHostStatus::Failed)
                        );
                        mirror_hosts = hosts;
                    }
                    Err(e) => {
                        gdrive_was_pending = true;
                        warnings.push(format!(
                            "Gagal polling status Mirrored.to {} ({}); beralih ke fallback direct API: {}",
                            role_label, res.mirror_url, e
                        ));
                    }
                }
            }
            Err(e) => {
                pb.abandon_with_message("Gagal");
                warnings.push(format!("Upload Mirrored.to {} gagal: {}", role_label, e));
                let _ = save_record(
                    hist_path,
                    &file_name,
                    file_size,
                    "Mirrored.to",
                    "",
                    "gagal",
                    Some(e.to_string()),
                )
                .await;
            }
        }
    } else if !used_mirror_upload_x && file_size > mirrored::MIRRORED_MAX_BYTES && !has_mux_key {
        warnings.push(format!(
            "{} ({}) > 1024 MB; melewati Mirrored.to dan langsung upload ke API host.",
            role_label,
            format_human_size(file_size)
        ));
    }

    let parsed = parse_media_meta_with_folder_context(
        file_path,
        if used_mirror_upload_x {
            None
        } else {
            mirror_url.as_deref()
        },
    );
    let gdrive_url = resolve_or_upload_gdrive(
        clients,
        cfg,
        mp,
        file_path,
        &file_name,
        file_size,
        &mirror_hosts,
        warnings,
    )
    .await;

    Ok(PreparedMediaSource {
        file_path: file_path.to_path_buf(),
        file_name,
        file_size,
        parsed,
        mirror_url,
        mirror_hosts,
        byse_skipped,
        used_mirror_upload_x,
        mux_job_ctx,
        gdrive_was_pending,
        gdrive_url,
    })
}

async fn maybe_refresh_mux_hosts_before_slot(
    clients: &HttpClients,
    prep: &mut PreparedMediaSource,
    chain: &[&str],
    used_providers: &HashSet<String>,
) {
    let has_cached = chain.iter().any(|&h| {
        !used_providers.contains(h)
            && !(prep.byse_skipped && h == "byse")
            && prep
                .mirror_hosts
                .get(h)
                .map(|e| e.status == mirrored::MirrorHostStatus::Success && e.direct_or_fetch_url.is_some())
                .unwrap_or(false)
    });
    if !has_cached
        && let Some((ref api_base, ref api_key, ref job_id)) = prep.mux_job_ctx
    {
        let _ = mirroruploadx::refresh_mux_hosts_into(
            clients,
            api_base,
            api_key,
            job_id,
            &mut prep.mirror_hosts,
        )
        .await;
    }
}

async fn lookup_latest_history_url(
    hist_path: &Path,
    file_name: &str,
    file_size: u64,
    provider_name: &str,
) -> Option<String> {
    let records = load_history(hist_path).await.ok()?;
    records
        .into_iter()
        .rev()
        .find(|r| {
            r.status.eq_ignore_ascii_case("berhasil")
                && r.file_name == file_name
                && (file_size == 0 || r.file_size_bytes == file_size)
                && r.provider.eq_ignore_ascii_case(provider_name)
                && !r.result_url.trim().is_empty()
        })
        .map(|r| r.result_url)
}

async fn preload_history_download_links(
    clients: &HttpClients,
    hist_path: &Path,
    ouo_key: Option<&str>,
    file_name: &str,
    file_size: u64,
    items: &mut Vec<DownloadLinkItem>,
    warnings: &mut Vec<String>,
) {
    for provider in ["Pixeldrain", "Acefile", "FilePress", "GDShare"] {
        if has_download_provider(items, provider) {
            continue;
        }
        if let Some(raw_url) = lookup_latest_history_url(hist_path, file_name, file_size, provider).await {
            let short = shorten_or_warn(clients, ouo_key, &raw_url, warnings).await;
            println!(
                "  {} {} -> {} (reuse histori)",
                style(format!("[{} Link]", provider)).cyan().bold(),
                style(file_name).cyan(),
                style(&raw_url).green()
            );
            items.push(DownloadLinkItem {
                provider: provider.to_string(),
                url: short,
                raw_url,
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn append_pixeldrain_from_mux_hosts(
    clients: &HttpClients,
    hist_path: &Path,
    ouo_key: Option<&str>,
    prep: &mut PreparedMediaSource,
    items: &mut Vec<DownloadLinkItem>,
    warnings: &mut Vec<String>,
) {
    if has_download_provider(items, "Pixeldrain") || !prep.used_mirror_upload_x {
        return;
    }
    let pd_ready = prep
        .mirror_hosts
        .get("pixeldrain")
        .is_some_and(|e| {
            e.status == mirrored::MirrorHostStatus::Success && e.direct_or_fetch_url.is_some()
        });
    if !pd_ready
        && let Some((ref api_base, ref api_key, ref job_id)) = prep.mux_job_ctx
    {
        let _ = mirroruploadx::refresh_mux_hosts_into(
            clients,
            api_base,
            api_key,
            job_id,
            &mut prep.mirror_hosts,
        )
        .await;
    }
    if let Some(entry) = prep.mirror_hosts.get("pixeldrain")
        && entry.status == mirrored::MirrorHostStatus::Success
        && let Some(raw_pd) = entry
            .direct_or_fetch_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        println!(
            "  {} {} -> {}",
            style("[Pixeldrain Link]").cyan().bold(),
            style(&prep.file_name).cyan(),
            style(raw_pd).green()
        );
        append_resolved_download_link(
            clients,
            hist_path,
            ouo_key,
            &prep.file_name,
            prep.file_size,
            "Pixeldrain",
            raw_pd.to_string(),
            items,
            warnings,
        )
        .await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn build_episode_download_group(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    hist_path: &Path,
    ouo_key: Option<&str>,
    prep: &mut PreparedMediaSource,
    options: DriveCopyLinkOptions<'_>,
    reuse_history: bool,
    allow_interactive_fallback: bool,
    skipped_prompts: &mut HashSet<DriveCopyProvider>,
    raw_pending_copies: &mut Vec<(DriveCopyProvider, String, String, u64, String, bool)>,
    cookie_updated: &mut bool,
    warnings: &mut Vec<String>,
) -> DownloadGroupEntry {
    let mut dl_items = Vec::new();
    if let Some(raw_m) = &prep.mirror_url {
        let short = shorten_or_warn(clients, ouo_key, raw_m, warnings).await;
        dl_items.push(DownloadLinkItem {
            provider: "Mirror".to_string(),
            url: short,
            raw_url: raw_m.clone(),
        });
    }
    append_pixeldrain_from_mux_hosts(clients, hist_path, ouo_key, prep, &mut dl_items, warnings)
        .await;
    if reuse_history {
        preload_history_download_links(
            clients,
            hist_path,
            ouo_key,
            &prep.file_name,
            prep.file_size,
            &mut dl_items,
            warnings,
        )
        .await;
    }
    if let Some(gd_url) = &prep.gdrive_url {
        let (new_items, pending_for_file, updated) = resolve_all_drive_copy_links(
            clients,
            cfg,
            hist_path,
            ouo_key,
            gd_url,
            &prep.file_name,
            prep.file_size,
            &prep.parsed.format,
            &dl_items,
            options,
            allow_interactive_fallback,
            skipped_prompts,
            warnings,
        )
        .await;
        if updated {
            *cookie_updated = true;
        }
        dl_items.extend(new_items);
        raw_pending_copies.extend(pending_for_file);
    }
    sort_download_links(&mut dl_items);

    DownloadGroupEntry {
        resolution: prep.parsed.resolution.clone(),
        format: prep.parsed.format.clone(),
        size: format_human_size(prep.file_size),
        size_bytes: prep.file_size,
        dub: prep.parsed.dub.clone(),
        sub: prep.parsed.sub.clone(),
        dub_sub_label: prep.parsed.download_label.clone(),
        links: dl_items,
    }
}

pub async fn run_episode_workflow(
    cfg: &AppConfig,
    job: EpisodeJobInput,
) -> anyhow::Result<EpisodeManifest> {
    let mut local_cfg = cfg.clone();
    run_episode_workflow_interactive(&mut local_cfg, job)
        .await
        .map(|r| r.manifest)
}

pub async fn run_episode_workflow_interactive(
    cfg: &mut AppConfig,
    job: EpisodeJobInput,
) -> anyhow::Result<WorkflowExecutionResult> {
    run_episode_workflow_interactive_with_history(cfg, job, Path::new(HISTORY_FILE)).await
}

pub async fn run_episode_workflow_interactive_with_history(
    cfg: &mut AppConfig,
    job: EpisodeJobInput,
    hist_path: &Path,
) -> anyhow::Result<WorkflowExecutionResult> {
    let clients = HttpClients::new(&cfg.upload_settings)?;
    run_episode_workflow_interactive_with_clients(&clients, cfg, job, hist_path).await
}

pub async fn run_episode_workflow_interactive_with_clients(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    job: EpisodeJobInput,
    hist_path: &Path,
) -> anyhow::Result<WorkflowExecutionResult> {
    run_episode_workflow_interactive_with_reuse(
        clients,
        cfg,
        job,
        hist_path,
        MuxEpisodeReusePlan::default(),
    )
    .await
}

pub async fn run_episode_workflow_interactive_with_reuse(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    job: EpisodeJobInput,
    hist_path: &Path,
    mut reuse_plan: MuxEpisodeReusePlan,
) -> anyhow::Result<WorkflowExecutionResult> {
    let _sleep_guard = SleepGuard::acquire();
    let clients = clients.clone();
    let mp = MultiProgress::new();
    let ouo_key = cfg.get_key("Ouo.io");

    let mut servers = Vec::new();
    let mut downloads = Vec::new();
    let mut warnings = Vec::new();
    let mut cookie_updated = false;
    let mut raw_pending_copies: Vec<(DriveCopyProvider, String, String, u64, String, bool)> =
        Vec::new();
    let mut skipped_prompts: HashSet<DriveCopyProvider> = HashSet::new();

    let mut derived_title: Option<String> = job.title_override.clone();
    let mut mp4_mirror_url: Option<String> = None;
    let mut mp4_gdrive_url: Option<String> = None;
    let mut mp4_gdrive_was_pending = false;
    let mut mp4_used_mux = false;
    let mut mp4_file_name: Option<String> = None;
    let mut mp4_file_size: u64 = 0;
    let mut mp4_dub_sub: Option<(String, String)> = None;
    let mut mp4_has_server_1 = false;
    let mut mp4_has_server_3 = false;
    let mut mp4_download_group_idx: Option<usize> = None;
    let mut use_6_server_mux_mode = true;
    let mut skip_mux_prompt = false;

    // =========================================================
    // TAHAP 1: PROCESS MKV TERLEBIH DAHULU
    // - Mode MirrorUploadX (Server 4-6 MKV): Server 4 (Vidara->...), Server 5 (StreamOrigin->...), Server 6 (Byse->Vidara->StreamOrigin->EarnVids->Voe->...)
    // - Mode Fallback Mirrored.to (Server 1-3 total): Server 2 (Vidara->Byse->Voe->GDPlayer)
    // =========================================================
    let reused_mkv_mux = reuse_plan.reused_mkv.take();
    if cfg.get_key("Byse").is_some() {
        byse::sync_byse_embed_domain(&clients, cfg).await;
    }
    if let Some(mkv_path) = &job.mkv_path
        && (reuse_plan.upload_mkv || reused_mkv_mux.is_some())
    {
        let mkv_was_reused = reused_mkv_mux.is_some();
        let mut mkv_prep = prepare_media_source_with_reuse(
            &clients,
            cfg,
            &mp,
            hist_path,
            mkv_path,
            "MKV",
            mirroruploadx::MuxRole::Mkv,
            job.allow_interactive_fallback,
            &mut skip_mux_prompt,
            reused_mkv_mux,
            &mut warnings,
        )
        .await?;

        if !mkv_prep.used_mirror_upload_x {
            use_6_server_mux_mode = false;
        }

        if derived_title.is_none() {
            derived_title = Some(mkv_prep.parsed.clean_title.clone());
        }

        let mut mkv_used: HashSet<String> = HashSet::new();
        let mut mkv_direct_attempted: HashSet<String> = HashSet::new();

        if use_6_server_mux_mode {
            for (srv_label, chain) in [
                ("Server 4", SERVER_4_MUX_CHAIN),
                ("Server 5", SERVER_5_MUX_CHAIN),
                ("Server 6", SERVER_6_MUX_CHAIN),
            ] {
                maybe_refresh_mux_hosts_before_slot(&clients, &mut mkv_prep, chain, &mkv_used).await;
                let outcome = resolve_server_with_chain(
                    srv_label,
                    chain,
                    &clients,
                    cfg,
                    &mp,
                    &mkv_prep.file_path,
                    &mkv_prep.file_name,
                    mkv_prep.file_size,
                    mkv_prep.byse_skipped,
                    &mkv_prep.mirror_hosts,
                    mkv_prep.gdrive_url.as_deref(),
                    &mut mkv_used,
                    &mut mkv_direct_attempted,
                    &mut warnings,
                )
                .await;

                if let Some((prov, embed_url)) = outcome.server {
                    record_streaming_server_hit(
                        hist_path,
                        &mkv_prep.file_name,
                        mkv_prep.file_size,
                        srv_label,
                        &mkv_prep.parsed.dub,
                        &mkv_prep.parsed.sub,
                        prov,
                        embed_url,
                        &mut servers,
                    )
                    .await;
                }
            }
        } else {
            let s2_out = resolve_server_with_chain(
                "Server 2",
                LEGACY_S2_CHAIN,
                &clients,
                cfg,
                &mp,
                &mkv_prep.file_path,
                &mkv_prep.file_name,
                mkv_prep.file_size,
                mkv_prep.byse_skipped,
                &mkv_prep.mirror_hosts,
                mkv_prep.gdrive_url.as_deref(),
                &mut mkv_used,
                &mut mkv_direct_attempted,
                &mut warnings,
            )
            .await;

            if let Some((prov, embed_url)) = s2_out.server {
                record_streaming_server_hit(
                    hist_path,
                    &mkv_prep.file_name,
                    mkv_prep.file_size,
                    "Server 2",
                    &mkv_prep.parsed.dub,
                    &mkv_prep.parsed.sub,
                    prov,
                    embed_url,
                    &mut servers,
                )
                .await;
            }
        }

        let mkv_group = build_episode_download_group(
            &clients,
            cfg,
            hist_path,
            ouo_key.as_deref(),
            &mut mkv_prep,
            DriveCopyLinkOptions {
                include_filepress: true,
                pre_filepress_url: None,
            },
            mkv_was_reused,
            job.allow_interactive_fallback,
            &mut skipped_prompts,
            &mut raw_pending_copies,
            &mut cookie_updated,
            &mut warnings,
        )
        .await;
        downloads.push(mkv_group);
    }

    // =========================================================
    // TAHAP 2: PROCESS MP4
    // - Mode MirrorUploadX (Server 1-3 MP4): Server 1 (Byse->...), Server 2 (Vidara->...), Server 3 (Hydrax)
    // - Mode Fallback Mirrored.to (Server 1-3 total): Server 1 (Byse->Vidara->Voe->GDPlayer), Server 3 (Hydrax)
    // =========================================================
    let reused_mp4_mux = reuse_plan.reused_mp4.take();
    if let Some(mp4_path) = &job.mp4_path
        && (reuse_plan.upload_mp4 || reused_mp4_mux.is_some())
    {
        let mp4_was_reused = reused_mp4_mux.is_some();
        let mut mp4_prep = prepare_media_source_with_reuse(
            &clients,
            cfg,
            &mp,
            hist_path,
            mp4_path,
            "MP4",
            mirroruploadx::MuxRole::Mp4,
            job.allow_interactive_fallback,
            &mut skip_mux_prompt,
            reused_mp4_mux,
            &mut warnings,
        )
        .await?;

        let mp4_is_mux = use_6_server_mux_mode && mp4_prep.used_mirror_upload_x;
        mp4_used_mux = mp4_prep.used_mirror_upload_x;

        if derived_title.is_none() {
            derived_title = Some(mp4_prep.parsed.clean_title.clone());
        }
        mp4_mirror_url = mp4_prep.mirror_url.clone();
        mp4_gdrive_url = mp4_prep.gdrive_url.clone();
        mp4_gdrive_was_pending = mp4_prep.gdrive_was_pending;
        mp4_file_name = Some(mp4_prep.file_name.clone());
        mp4_file_size = mp4_prep.file_size;
        mp4_dub_sub = Some((mp4_prep.parsed.dub.clone(), mp4_prep.parsed.sub.clone()));

        let mut mp4_used: HashSet<String> = HashSet::new();
        let mut mp4_direct_attempted: HashSet<String> = HashSet::new();

        let s1_chain = if mp4_is_mux {
            SERVER_1_MUX_CHAIN
        } else {
            LEGACY_S1_CHAIN
        };
        maybe_refresh_mux_hosts_before_slot(&clients, &mut mp4_prep, s1_chain, &mp4_used).await;
        let s1_out = resolve_server_with_chain(
            "Server 1",
            s1_chain,
            &clients,
            cfg,
            &mp,
            &mp4_prep.file_path,
            &mp4_prep.file_name,
            mp4_prep.file_size,
            mp4_prep.byse_skipped,
            &mp4_prep.mirror_hosts,
            mp4_prep.gdrive_url.as_deref(),
            &mut mp4_used,
            &mut mp4_direct_attempted,
            &mut warnings,
        )
        .await;

        if let Some((prov, embed_url)) = s1_out.server {
            mp4_has_server_1 = true;
            record_streaming_server_hit(
                hist_path,
                &mp4_prep.file_name,
                mp4_prep.file_size,
                "Server 1",
                &mp4_prep.parsed.dub,
                &mp4_prep.parsed.sub,
                prov,
                embed_url,
                &mut servers,
            )
            .await;
        }

        if mp4_is_mux {
            maybe_refresh_mux_hosts_before_slot(&clients, &mut mp4_prep, SERVER_2_MUX_CHAIN, &mp4_used).await;
            let s2_out = resolve_server_with_chain(
                "Server 2",
                SERVER_2_MUX_CHAIN,
                &clients,
                cfg,
                &mp,
                &mp4_prep.file_path,
                &mp4_prep.file_name,
                mp4_prep.file_size,
                mp4_prep.byse_skipped,
                &mp4_prep.mirror_hosts,
                mp4_prep.gdrive_url.as_deref(),
                &mut mp4_used,
                &mut mp4_direct_attempted,
                &mut warnings,
            )
            .await;

            if let Some((prov, embed_url)) = s2_out.server {
                record_streaming_server_hit(
                    hist_path,
                    &mp4_prep.file_name,
                    mp4_prep.file_size,
                    "Server 2",
                    &mp4_prep.parsed.dub,
                    &mp4_prep.parsed.sub,
                    prov,
                    embed_url,
                    &mut servers,
                )
                .await;
            }
        }

        let s3_url = if mp4_was_reused {
            if let Some(hist_abyss) =
                lookup_latest_history_url(hist_path, &mp4_prep.file_name, mp4_prep.file_size, "abyss")
                    .await
            {
                Some(hist_abyss)
            } else {
                resolve_server_3_abyss(
                    &clients,
                    cfg,
                    &mp,
                    &mp4_prep.file_path,
                    &mp4_prep.file_name,
                    mp4_prep.file_size,
                    mp4_prep.gdrive_url.as_deref(),
                    &mut warnings,
                )
                .await
            }
        } else {
            resolve_server_3_abyss(
                &clients,
                cfg,
                &mp,
                &mp4_prep.file_path,
                &mp4_prep.file_name,
                mp4_prep.file_size,
                mp4_prep.gdrive_url.as_deref(),
                &mut warnings,
            )
            .await
        };

        if let Some(url) = s3_url {
            mp4_has_server_3 = true;
            record_streaming_server_hit(
                hist_path,
                &mp4_prep.file_name,
                mp4_prep.file_size,
                "Server 3",
                &mp4_prep.parsed.dub,
                &mp4_prep.parsed.sub,
                "abyss".to_string(),
                url,
                &mut servers,
            )
            .await;
        }

        let mp4_group = build_episode_download_group(
            &clients,
            cfg,
            hist_path,
            ouo_key.as_deref(),
            &mut mp4_prep,
            DriveCopyLinkOptions {
                include_filepress: true,
                pre_filepress_url: None,
            },
            mp4_was_reused,
            job.allow_interactive_fallback,
            &mut skipped_prompts,
            &mut raw_pending_copies,
            &mut cookie_updated,
            &mut warnings,
        )
        .await;
        downloads.push(mp4_group);
        mp4_download_group_idx = Some(downloads.len() - 1);
    }

    // Pre-save re-check for MP4 Mirrored.to GoogleDrive if it was still Pending after MP4 polling
    // (fallback mode) and direct GDrive upload didn't supply a URL. Bounded to max 60 seconds.
    if !mp4_used_mux
        && mp4_gdrive_url.is_none()
        && mp4_gdrive_was_pending
        && let Some(ref murl) = mp4_mirror_url
    {
        println!(
            "\n{} Google Drive pada Mirror MP4 masih Pending; mengecek ulang {} (maks 60s) sebelum menyimpan file...",
            style("[Pre-Save Check]").cyan().bold(),
            style(murl).green()
        );
        if let Some(resolved_gd) = recheck_pending_mirror_gdrive(&clients, cfg, murl).await {
            println!(
                "  {} Google Drive Mirror MP4 kini Berhasil: {}",
                style("[Pre-Save Check]").green().bold(),
                style(&resolved_gd).green()
            );
            let mp4_name = mp4_file_name.as_deref().unwrap_or("episode.mp4");
            let _ = save_record(
                hist_path,
                mp4_name,
                mp4_file_size,
                "GoogleDrive",
                &resolved_gd,
                "berhasil",
                None,
            )
            .await;

            if !mp4_has_server_3
                && let Some((ref dub, ref sub)) = mp4_dub_sub
            {
                match abyss::remote_drive_via_dashboard(&clients, cfg, &resolved_gd).await {
                    Ok(s3_url) => {
                        record_streaming_server_hit(
                            hist_path,
                            mp4_name,
                            mp4_file_size,
                            "Server 3",
                            dub,
                            sub,
                            "abyss".to_string(),
                            s3_url,
                            &mut servers,
                        )
                        .await;
                    }
                    Err(e) => {
                        warnings.push(format!(
                            "Abyss/Hydrax Remote Drive pasca re-check MP4 gagal: {}",
                            e
                        ));
                    }
                }
            }

            if !mp4_has_server_1
                && let Some((ref dub, ref sub)) = mp4_dub_sub
                && let Some((prov, s1_url)) = try_gdplayer_server_embed(
                    &clients,
                    cfg,
                    Some(resolved_gd.as_str()),
                    mp4_name,
                    "Server 1",
                    &mut warnings,
                )
                .await
            {
                record_streaming_server_hit(
                    hist_path,
                    mp4_name,
                    mp4_file_size,
                    "Server 1",
                    dub,
                    sub,
                    prov,
                    s1_url,
                    &mut servers,
                )
                .await;
            }

            if let Some(idx) = mp4_download_group_idx
                && let Some(mp4_group) = downloads.get_mut(idx)
            {
                let (new_items, pending_for_file, updated) = resolve_all_drive_copy_links(
                    &clients,
                    cfg,
                    hist_path,
                    ouo_key.as_deref(),
                    &resolved_gd,
                    mp4_name,
                    mp4_file_size,
                    &mp4_group.format,
                    &mp4_group.links,
                    DriveCopyLinkOptions {
                        include_filepress: true,
                        pre_filepress_url: None,
                    },
                    job.allow_interactive_fallback,
                    &mut skipped_prompts,
                    &mut warnings,
                )
                .await;
                if updated {
                    cookie_updated = true;
                }
                mp4_group.links.extend(new_items);
                sort_download_links(&mut mp4_group.links);
                raw_pending_copies.extend(pending_for_file);
            }
        }
    }

    // Order servers cleanly: Server 1 .. Server 6
    servers.sort_by(|a, b| natural_str_cmp(&a.server, &b.server));
    // Order downloads with Mkv first, then Mp4
    downloads.sort_by(|a, b| a.format.cmp(&b.format));

    let mut pending_drive_copies = map_pending_drive_copies_after_sort(&downloads, raw_pending_copies);

    let mut manifest = EpisodeManifest {
        mode: "episode".to_string(),
        generated_at: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        title: derived_title.unwrap_or_else(|| "JinwooStream_Episode".to_string()),
        streaming_servers: servers,
        download_links: downloads,
        warnings,
    };

    // If user refreshed any cookie mid-episode (e.g., on MKV), backfill MP4 immediately!
    if cookie_updated && !pending_drive_copies.is_empty() {
        convert_pending_drive_copies_for_manifest(
            &clients,
            cfg,
            &mut manifest,
            &mut pending_drive_copies,
        )
        .await;
    }

    Ok(WorkflowExecutionResult {
        manifest,
        pending_drive_copies,
        cookie_updated,
    })
}

fn map_pending_drive_copies_after_sort(
    downloads: &[DownloadGroupEntry],
    raw: Vec<(DriveCopyProvider, String, String, u64, String, bool)>,
) -> Vec<PendingDriveCopyItem> {
    raw.into_iter()
        .filter_map(|(provider, fmt, file_name, file_size, gdrive_url, needs_cookie_update)| {
            downloads
                .iter()
                .position(|g| {
                    g.format == fmt
                        && !g
                            .links
                            .iter()
                            .any(|l| l.provider.eq_ignore_ascii_case(provider.display_name()))
                })
                .map(|idx| PendingDriveCopyItem {
                    provider,
                    download_group_index: idx,
                    file_name,
                    file_size,
                    gdrive_url,
                    needs_cookie_update,
                })
        })
        .collect()
}

async fn upload_single_batch_file(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    mp: &MultiProgress,
    hist_path: &Path,
    ouo_key: Option<&str>,
    file_path: &Path,
    bar_label: &str,
    allow_interactive_fallback: bool,
    skip_mux_prompt: &mut bool,
    pre_resolved_mux: Option<mirroruploadx::MuxUploadResult>,
    skipped_prompts: &mut HashSet<DriveCopyProvider>,
    warnings: &mut Vec<String>,
) -> anyhow::Result<(
    String,
    DownloadGroupEntry,
    Vec<(DriveCopyProvider, String, String, u64, String, bool)>,
    bool,
)> {
    let role_tag = bar_label
        .trim_matches(|c| c == '[' || c == ']')
        .split_whitespace()
        .last()
        .unwrap_or("Batch");
    let was_reused = pre_resolved_mux.is_some();
    let mut prep = prepare_media_source_with_reuse(
        clients,
        cfg,
        mp,
        hist_path,
        file_path,
        role_tag,
        mirroruploadx::MuxRole::Batch,
        allow_interactive_fallback,
        skip_mux_prompt,
        pre_resolved_mux,
        warnings,
    )
    .await?;

    let mut items = Vec::new();
    let mut pending_for_file = Vec::new();
    let mut cookie_updated = false;

    if let Some(raw_m) = &prep.mirror_url {
        let short = shorten_or_warn(clients, ouo_key, raw_m, warnings).await;
        items.push(DownloadLinkItem {
            provider: "Mirror".to_string(),
            url: short,
            raw_url: raw_m.clone(),
        });
    }
    append_pixeldrain_from_mux_hosts(clients, hist_path, ouo_key, &mut prep, &mut items, warnings)
        .await;
    if was_reused {
        preload_history_download_links(
            clients,
            hist_path,
            ouo_key,
            &prep.file_name,
            prep.file_size,
            &mut items,
            warnings,
        )
        .await;
    }

    if let Some(raw_gd) = &prep.gdrive_url {
        // Record GoogleDrive directly in Download Links only when MirrorUploadX/Mirrored wasn't produced
        // (e.g. rare > 5 GiB batch), matching Download Preset: Mirror -> Pixeldrain -> Acefile -> FilePress -> GDShare.
        if prep.mirror_url.is_none() {
            let short_gd = shorten_or_warn(clients, ouo_key, raw_gd, warnings).await;
            items.push(DownloadLinkItem {
                provider: "GoogleDrive".to_string(),
                url: short_gd,
                raw_url: raw_gd.clone(),
            });
        }

        let (copy_items, copy_pending, updated) = resolve_all_drive_copy_links(
            clients,
            cfg,
            hist_path,
            ouo_key,
            raw_gd,
            &prep.file_name,
            prep.file_size,
            &prep.parsed.format,
            &items,
            DriveCopyLinkOptions {
                include_filepress: true,
                pre_filepress_url: None,
            },
            allow_interactive_fallback,
            skipped_prompts,
            warnings,
        )
        .await;
        if updated {
            cookie_updated = true;
        }
        items.extend(copy_items);
        pending_for_file.extend(copy_pending);
    }
    sort_download_links(&mut items);

    let entry = DownloadGroupEntry {
        resolution: prep.parsed.resolution.clone(),
        format: prep.parsed.format.clone(),
        size: format_human_size(prep.file_size),
        size_bytes: prep.file_size,
        dub: prep.parsed.dub.clone(),
        sub: prep.parsed.sub.clone(),
        dub_sub_label: prep.parsed.download_label.clone(),
        links: items,
    };
    Ok((prep.parsed.clean_title, entry, pending_for_file, cookie_updated))
}

/// Executes one paired batch package (`MKV` -> `MP4` + any extra files) and returns a per-package
/// `EpisodeManifest` right away so the caller can save JSON before moving to the next batch range.
pub async fn run_batch_group_workflow(
    cfg: &AppConfig,
    job: BatchGroupJob,
) -> anyhow::Result<EpisodeManifest> {
    let mut local_cfg = cfg.clone();
    run_batch_group_workflow_interactive(&mut local_cfg, job)
        .await
        .map(|r| r.manifest)
}

pub async fn run_batch_group_workflow_interactive(
    cfg: &mut AppConfig,
    job: BatchGroupJob,
) -> anyhow::Result<WorkflowExecutionResult> {
    run_batch_group_workflow_interactive_with_reuse(cfg, job, MuxEpisodeReusePlan::default()).await
}

pub async fn run_batch_group_workflow_interactive_with_reuse(
    cfg: &mut AppConfig,
    job: BatchGroupJob,
    mut reuse_plan: MuxEpisodeReusePlan,
) -> anyhow::Result<WorkflowExecutionResult> {
    let _sleep_guard = SleepGuard::acquire();
    let clients = HttpClients::new(&cfg.upload_settings)?;
    let mp = MultiProgress::new();
    let hist_path = Path::new(HISTORY_FILE);
    let ouo_key = cfg.get_key("Ouo.io");

    let mut downloads = Vec::new();
    let mut warnings = Vec::new();
    let mut derived_title = job.title_override.clone();
    let mut cookie_updated = false;
    let mut raw_pending_copies: Vec<(DriveCopyProvider, String, String, u64, String, bool)> =
        Vec::new();
    let mut skipped_prompts: HashSet<DriveCopyProvider> = HashSet::new();
    let mut skip_mux_prompt = false;

    let reused_mkv = reuse_plan.reused_mkv.take();
    let reused_mp4 = reuse_plan.reused_mp4.take();
    if cfg.get_key("Byse").is_some() {
        byse::sync_byse_embed_domain(&clients, cfg).await;
    }

    let mut ordered: Vec<(&str, PathBuf, Option<mirroruploadx::MuxUploadResult>)> = Vec::new();
    if let Some(mkv_path) = job.mkv_path
        && (reuse_plan.upload_mkv || reused_mkv.is_some())
    {
        ordered.push(("[GDrive MKV]", mkv_path, reused_mkv));
    }
    if let Some(mp4_path) = job.mp4_path
        && (reuse_plan.upload_mp4 || reused_mp4.is_some())
    {
        ordered.push(("[GDrive MP4]", mp4_path, reused_mp4));
    }
    for extra in job.extra_files {
        ordered.push(("[GDrive Batch]", extra, None));
    }

    for (bar_label, file_path, pre_resolved) in ordered {
        let (clean_title, entry, pending_for_file, updated) = upload_single_batch_file(
            &clients,
            cfg,
            &mp,
            hist_path,
            ouo_key.as_deref(),
            &file_path,
            bar_label,
            job.allow_interactive_fallback,
            &mut skip_mux_prompt,
            pre_resolved,
            &mut skipped_prompts,
            &mut warnings,
        )
        .await?;
        if updated {
            cookie_updated = true;
        }
        if derived_title.is_none() {
            derived_title = Some(clean_title);
        }
        raw_pending_copies.extend(pending_for_file);
        downloads.push(entry);
    }

    downloads.sort_by(|a, b| a.format.cmp(&b.format));
    let mut pending_drive_copies = map_pending_drive_copies_after_sort(&downloads, raw_pending_copies);

    let mut manifest = EpisodeManifest {
        mode: "batch".to_string(),
        generated_at: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        title: derived_title.unwrap_or_else(|| "JinwooStream_Batch".to_string()),
        streaming_servers: Vec::new(),
        download_links: downloads,
        warnings,
    };

    if cookie_updated && !pending_drive_copies.is_empty() {
        convert_pending_drive_copies_for_manifest(
            &clients,
            cfg,
            &mut manifest,
            &mut pending_drive_copies,
        )
        .await;
    }

    Ok(WorkflowExecutionResult {
        manifest,
        pending_drive_copies,
        cookie_updated,
    })
}

pub async fn run_batch_workflow(
    cfg: &AppConfig,
    job: BatchJobInput,
) -> anyhow::Result<EpisodeManifest> {
    let mut local_cfg = cfg.clone();
    let clients = HttpClients::new(&local_cfg.upload_settings)?;
    let _sleep_guard = SleepGuard::acquire();
    let mp = MultiProgress::new();
    let hist_path = Path::new(HISTORY_FILE);
    let ouo_key = local_cfg.get_key("Ouo.io");

    let mut downloads = Vec::new();
    let mut warnings = Vec::new();
    let mut derived_title = job.title_override.clone();
    let mut skipped_prompts: HashSet<DriveCopyProvider> = HashSet::new();
    let mut skip_mux_prompt = false;

    for file_path in &job.files {
        let (clean_title, entry, _, _) = upload_single_batch_file(
            &clients,
            &mut local_cfg,
            &mp,
            hist_path,
            ouo_key.as_deref(),
            file_path,
            "[GDrive Batch]",
            job.allow_interactive_fallback,
            &mut skip_mux_prompt,
            None,
            &mut skipped_prompts,
            &mut warnings,
        )
        .await?;
        if derived_title.is_none() {
            derived_title = Some(clean_title);
        }
        downloads.push(entry);
    }

    downloads.sort_by(|a, b| a.format.cmp(&b.format));

    Ok(EpisodeManifest {
        mode: "batch".to_string(),
        generated_at: Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
        title: derived_title.unwrap_or_else(|| "JinwooStream_Batch".to_string()),
        streaming_servers: Vec::new(),
        download_links: downloads,
        warnings,
    })
}

pub const SERVER_1_MUX_CHAIN: &[&str] = &[
    "byse",
    "vidara",
    "streamorigin",
    "earnvids",
    "voe",
    "gdplayer",
];
pub const SERVER_2_MUX_CHAIN: &[&str] = &[
    "vidara",
    "byse",
    "streamorigin",
    "earnvids",
    "voe",
    "gdplayer",
];
pub const SERVER_4_MUX_CHAIN: &[&str] = &[
    "byse",
    "vidara",
    "streamorigin",
    "earnvids",
    "voe",
    "gdplayer",
];
pub const SERVER_5_MUX_CHAIN: &[&str] = &[
    "streamorigin",
    "byse",
    "vidara",
    "earnvids",
    "voe",
    "gdplayer",
];
pub const SERVER_6_MUX_CHAIN: &[&str] = &[
    "vidara",
    "byse",
    "streamorigin",
    "earnvids",
    "voe",
    "gdplayer",
];
pub const LEGACY_S1_CHAIN: &[&str] = &["byse", "vidara", "voe", "gdplayer"];
pub const LEGACY_S2_CHAIN: &[&str] = &["vidara", "byse", "voe", "gdplayer"];

pub fn select_mirror_host_in_order(
    order: &[&str],
    skip_byse: bool,
    mirror_hosts: &HashMap<String, mirrored::MirrorHostEntry>,
    domains: &crate::config::EmbedDomains,
) -> Option<(String, String)> {
    select_unused_mirror_host_in_order(order, skip_byse, mirror_hosts, domains, &HashSet::new())
}

pub fn select_unused_mirror_host_in_order(
    order: &[&str],
    skip_byse: bool,
    mirror_hosts: &HashMap<String, mirrored::MirrorHostEntry>,
    domains: &crate::config::EmbedDomains,
    used_providers: &HashSet<String>,
) -> Option<(String, String)> {
    for &host in order {
        if host == "gdplayer" || used_providers.contains(host) {
            continue;
        }
        if host == "byse" && skip_byse {
            continue;
        }
        if let Some(entry) = mirror_hosts.get(host)
            && entry.status == mirrored::MirrorHostStatus::Success
            && let Some(url) = &entry.direct_or_fetch_url
        {
            let formatted = mirroruploadx::format_video_embed_url(host, url, domains);
            return Some((host.to_string(), formatted));
        }
    }
    None
}

async fn try_direct_provider_once(
    clients: &HttpClients,
    cfg: &AppConfig,
    mp: &MultiProgress,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    provider_canonical: &str,
    bar_label: &str,
    warnings: &mut Vec<String>,
) -> Option<String> {
    let key_name = match provider_canonical {
        "byse" => "Byse",
        "vidara" => "Vidara",
        "voe" => "Voe",
        _ => return None,
    };
    if cfg.get_key(key_name).is_none() {
        return None;
    }
    let pb = new_progress_bar(mp, bar_label, file_size);
    let res = match provider_canonical {
        "byse" => byse::upload_byse(clients, cfg, file_path, file_name, file_size, Some(&pb)).await,
        "vidara" => {
            vidara::upload_vidara(clients, cfg, file_path, file_name, file_size, Some(&pb)).await
        }
        "voe" => voe::upload_voe(clients, cfg, file_path, file_name, file_size, Some(&pb)).await,
        _ => return None,
    };
    match res {
        Ok(url) => {
            pb.finish_with_message("Selesai");
            Some(url)
        }
        Err(e) => {
            if is_provider_switch_abort(&e) {
                pb.abandon_with_message("Lambat/Stuck -> Pindah Host");
                let _ = mp.println(format!(
                    "  {} {}: {}",
                    style("[Auto Switch]").yellow().bold(),
                    style(key_name).cyan(),
                    e
                ));
            } else {
                pb.abandon_with_message("Gagal");
            }
            warnings.push(format!(
                "Direct upload {} gagal ({}): {}",
                key_name, file_name, e
            ));
            None
        }
    }
}

async fn try_gdplayer_server_embed(
    clients: &HttpClients,
    cfg: &AppConfig,
    gdrive_url: Option<&str>,
    file_name: &str,
    server_label: &str,
    warnings: &mut Vec<String>,
) -> Option<(String, String)> {
    let gd_url = gdrive_url?;
    match gdplayer::remote_from_gdrive(clients, cfg, gd_url).await {
        Ok(embed_url) => {
            println!(
                "  {} Fallback terakhir GDPlayer siap -> {}",
                style(format!("[{} GDPlayer]", server_label)).green().bold(),
                style(&embed_url).green()
            );
            Some(("gdplayer".to_string(), embed_url))
        }
        Err(e) => {
            warnings.push(format!(
                "Fallback terakhir GDPlayer ({}) gagal untuk {}: {}",
                server_label, file_name, e
            ));
            None
        }
    }
}

/// Unified slot resolver honoring a server's ordered fallback chain:
/// 1) Pick first unused `Success` host from MirrorUploadX / Mirrored.to in chain order.
/// 2) If none remain, try unused Direct API hosts (`byse`, `vidara`, `voe`) in chain order.
/// 3) Finally, invoke `gdplayer` (`https://gdplayer.vip/api/video`) if listed & unused.
#[allow(clippy::too_many_arguments)]
pub async fn resolve_server_with_chain(
    server_label: &str,
    chain: &[&str],
    clients: &HttpClients,
    cfg: &AppConfig,
    mp: &MultiProgress,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    byse_skipped: bool,
    mirror_hosts: &HashMap<String, mirrored::MirrorHostEntry>,
    gdrive_url: Option<&str>,
    used_providers: &mut HashSet<String>,
    direct_attempted: &mut HashSet<String>,
    warnings: &mut Vec<String>,
) -> StreamingResolveOutcome {
    let mut out = StreamingResolveOutcome::default();

    // Pass 1: Mirror / MirrorUploadX hosts
    if let Some((prov, url)) = select_unused_mirror_host_in_order(
        chain,
        byse_skipped,
        mirror_hosts,
        &cfg.embed_domains,
        used_providers,
    ) {
        used_providers.insert(prov.clone());
        out.server = Some((prov, url));
        return out;
    }

    // Pass 2: Direct API uploads (byse, vidara, voe) in chain order
    for &host in chain {
        if !matches!(host, "byse" | "vidara" | "voe")
            || used_providers.contains(host)
            || direct_attempted.contains(host)
        {
            continue;
        }
        direct_attempted.insert(host.to_string());
        let bar_label = format!("[{} Direct]", host);
        if let Some(url) = try_direct_provider_once(
            clients,
            cfg,
            mp,
            file_path,
            file_name,
            file_size,
            host,
            &bar_label,
            warnings,
        )
        .await
        {
            used_providers.insert(host.to_string());
            out.server = Some((host.to_string(), url));
            return out;
        }
    }

    // Pass 3: Ultimate emergency fallback — GDPlayer
    if chain.contains(&"gdplayer")
        && !used_providers.contains("gdplayer")
        && let Some((prov, url)) =
            try_gdplayer_server_embed(clients, cfg, gdrive_url, file_name, server_label, warnings)
                .await
    {
        used_providers.insert(prov.clone());
        out.server = Some((prov, url));
        return out;
    }

    warnings.push(format!(
        "{} gagal menemukan host tersedia untuk {}",
        server_label, file_name
    ));
    out
}

#[allow(clippy::too_many_arguments)]
async fn record_streaming_server_hit(
    hist_path: &Path,
    file_name: &str,
    file_size: u64,
    server_label: &str,
    dub: &str,
    sub: &str,
    provider: String,
    embed_url: String,
    servers: &mut Vec<StreamingServerEntry>,
) {
    let _ = save_record(
        hist_path,
        file_name,
        file_size,
        &provider,
        &embed_url,
        "berhasil",
        None,
    )
    .await;
    servers.push(StreamingServerEntry {
        server: server_label.to_string(),
        dub: dub.to_string(),
        sub: sub.to_string(),
        provider,
        url: embed_url,
    });
}

/// Legacy / Server 1 wrapper (.mp4 fallback order: Byse -> Vidara -> Voe -> GDPlayer).
#[allow(clippy::too_many_arguments)]
pub async fn resolve_server_1(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    mp: &MultiProgress,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    byse_skipped: bool,
    mirror_hosts: &HashMap<String, mirrored::MirrorHostEntry>,
    gdrive_url: Option<&str>,
    warnings: &mut Vec<String>,
) -> StreamingResolveOutcome {
    let mut used = HashSet::new();
    let mut attempted = HashSet::new();
    resolve_server_with_chain(
        "Server 1",
        LEGACY_S1_CHAIN,
        clients,
        cfg,
        mp,
        file_path,
        file_name,
        file_size,
        byse_skipped,
        mirror_hosts,
        gdrive_url,
        &mut used,
        &mut attempted,
        warnings,
    )
    .await
}

/// Legacy / Server 2 wrapper (.mkv fallback order: Vidara -> Byse -> Voe -> GDPlayer).
#[allow(clippy::too_many_arguments)]
pub async fn resolve_server_2(
    clients: &HttpClients,
    cfg: &AppConfig,
    mp: &MultiProgress,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    byse_skipped: bool,
    mirror_hosts: &HashMap<String, mirrored::MirrorHostEntry>,
    gdrive_url: Option<&str>,
    warnings: &mut Vec<String>,
) -> StreamingResolveOutcome {
    let mut used = HashSet::new();
    let mut attempted = HashSet::new();
    resolve_server_with_chain(
        "Server 2",
        LEGACY_S2_CHAIN,
        clients,
        cfg,
        mp,
        file_path,
        file_name,
        file_size,
        byse_skipped,
        mirror_hosts,
        gdrive_url,
        &mut used,
        &mut attempted,
        warnings,
    )
    .await
}

async fn resolve_or_upload_gdrive(
    clients: &HttpClients,
    cfg: &AppConfig,
    mp: &MultiProgress,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    mirror_hosts: &HashMap<String, mirrored::MirrorHostEntry>,
    warnings: &mut Vec<String>,
) -> Option<String> {
    if let Some(entry) = mirror_hosts.get("googledrive")
        && entry.status == mirrored::MirrorHostStatus::Success
        && let Some(url) = &entry.direct_or_fetch_url
    {
        return Some(url.clone());
    }

    if cfg.get_key("GoogleDrive").is_some() {
        let pb = new_progress_bar(mp, "[GDrive]", file_size);
        match gdrive::upload_google_drive(clients, cfg, file_path, file_name, file_size, Some(&pb)).await {
            Ok(url) => {
                pb.finish_with_message("Selesai");
                return Some(url);
            }
            Err(e) => {
                pb.abandon_with_message("Gagal");
                warnings.push(format!("GoogleDrive upload gagal: {}", e));
            }
        }
    }
    None
}

async fn resolve_server_3_abyss(
    clients: &HttpClients,
    cfg: &AppConfig,
    mp: &MultiProgress,
    file_path: &Path,
    file_name: &str,
    file_size: u64,
    gdrive_url: Option<&str>,
    warnings: &mut Vec<String>,
) -> Option<String> {
    if let Some(gd) = gdrive_url {
        match abyss::remote_drive_via_dashboard(clients, cfg, gd).await {
            Ok(url) => return Some(url),
            Err(e) => warnings.push(format!("Abyss/Hydrax Remote Drive gagal ({}), mencoba direct upload up.hydrax.net...", e)),
        }
    }

    if cfg.get_key("Hydrax").is_some() || cfg.get_key("Abyss").is_some() {
        let pb = new_progress_bar(mp, "[Abyss Direct]", file_size);
        match abyss::upload_abyss_direct(clients, cfg, file_path, file_name, file_size, Some(&pb)).await {
            Ok(url) => {
                pb.finish_with_message("Selesai");
                return Some(url);
            }
            Err(e) => {
                pb.abandon_with_message("Gagal");
                warnings.push(format!("Abyss direct upload gagal: {}", e));
            }
        }
    }

    None
}

pub fn prompt_and_save_web_session_cookie(
    cfg: &mut AppConfig,
    field: WebSessionField,
    prompt_text: &str,
) -> bool {
    let input: String = dialoguer::Input::new()
        .with_prompt(prompt_text)
        .allow_empty(true)
        .interact_text()
        .unwrap_or_default();
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return false;
    }
    let save_path = cfg
        .active_config_path()
        .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
    if let Err(e) = cfg.save_web_session_cookie(&save_path, field, trimmed) {
        field.set(&mut cfg.web_sessions, trimmed.to_string());
        println!(
            "  {} Gagal menyimpan {} ke {}: {}",
            style("⚠").yellow(),
            field.config_key(),
            save_path.display(),
            e
        );
    } else {
        println!(
            "  {} {} baru tersimpan ke {}",
            style("✓").green().bold(),
            field.config_key(),
            save_path.display()
        );
    }
    true
}

pub fn prompt_and_save_acefile_cookie(cfg: &mut AppConfig, prompt_text: &str) -> bool {
    prompt_and_save_web_session_cookie(cfg, WebSessionField::Acefile, prompt_text)
}

fn print_mux_quota_lines(statuses: &[(String, Result<mirroruploadx::MuxUploadQuotaData, String>)]) {
    for (name, res) in statuses {
        match res {
            Ok(q) => {
                let summary = mirroruploadx::format_mux_quota_summary(name, q);
                if q.remaining.files_today > 0 {
                    println!("    {} {}", style("✓").green().bold(), style(summary).green());
                } else {
                    println!("    {} {}", style("⚠").yellow().bold(), style(summary).yellow());
                }
            }
            Err(e) => {
                println!(
                    "    {} {}: gagal cek kuota real-time ({})",
                    style("⚠").yellow().bold(),
                    style(name).cyan(),
                    e
                );
            }
        }
    }
}

/// Fetches & displays real-time `/upload-sessions/quota` statuses for Manual mode.
pub async fn print_mux_quota_summary(cfg: &AppConfig) {
    let mux_entries = mirroruploadx::derive_mux_key_entries(cfg);
    if mux_entries.is_empty() {
        return;
    }
    let Ok(clients) = HttpClients::new(&cfg.upload_settings) else {
        return;
    };
    let names: Vec<&str> = mux_entries.iter().map(|e| e.name.as_str()).collect();
    println!(
        "\n{}",
        style("=== PEMERIKSAAN KUOTA MIRRORUPLOADX ===").cyan().bold()
    );
    println!(
        "  {} Akun MirrorUploadX siap ({}): {}",
        style("•").cyan(),
        mux_entries.len(),
        style(names.join(" -> ")).green()
    );
    let statuses = mirroruploadx::fetch_all_mux_account_quotas(&clients, cfg).await;
    print_mux_quota_lines(&statuses);
}

/// Validates Google Drive token & Drive-copy session cookies (`Acefile`)
/// upfront before starting an unattended Auto/Sleep upload queue.
pub async fn preflight_before_auto_queue(cfg: &mut AppConfig, check_gdrive: bool) -> anyhow::Result<()> {
    let clients = HttpClients::new(&cfg.upload_settings)?;
    preflight_before_auto_queue_with_clients(&clients, cfg, check_gdrive)
        .await
        .map(|_| ())
}

pub async fn preflight_before_auto_queue_with_clients(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    check_gdrive: bool,
) -> anyhow::Result<Vec<(String, Result<mirroruploadx::MuxUploadQuotaData, String>)>> {
    println!(
        "\n{}",
        style("=== PEMERIKSAAN SESI SEBELUM MODE OTOMATIS (TINGGAL TIDUR) ===").cyan().bold()
    );

    let mux_entries = mirroruploadx::derive_mux_key_entries(cfg);
    let mux_quotas = if !mux_entries.is_empty() {
        let names: Vec<&str> = mux_entries.iter().map(|e| e.name.as_str()).collect();
        println!(
            "  {} Akun MirrorUploadX siap ({}): {}",
            style("•").cyan(),
            mux_entries.len(),
            style(names.join(" -> ")).green()
        );
        let statuses = mirroruploadx::fetch_all_mux_account_quotas(clients, cfg).await;
        print_mux_quota_lines(&statuses);
        statuses
    } else {
        Vec::new()
    };

    if cfg.get_key("Mirrored.to").is_some() {
        println!(
            "  {} Mirrored.to siap (mode baca link rescue + API Key fallback aktif).",
            style("•").cyan()
        );
    } else {
        println!(
            "  {} Mirrored.to siap (mode baca link rescue publik).",
            style("•").cyan()
        );
    }

    if cfg.get_key("Byse").is_some() {
        println!("  {} Memeriksa domain embed aktif Byse (API v2)...", style("•").cyan());
        if let Some(active_byse) = byse::sync_byse_embed_domain(clients, cfg).await {
            println!(
                "    {} Domain embed Byse aktif: {}",
                style("✓").green().bold(),
                style(active_byse).green()
            );
        } else {
            println!(
                "    {} Domain embed Byse memakai konfigurasi lokal: {}",
                style("•").cyan(),
                style(&cfg.embed_domains.byse).dim()
            );
        }
    }

    if check_gdrive || cfg.get_key("GoogleDrive").is_some() {
        println!("  {} Memeriksa token Google Drive...", style("•").cyan());
        match gdrive::ensure_valid_session(clients, cfg).await {
            Ok(()) => println!("    {} Token Google Drive aktif.", style("✓").green().bold()),
            Err(e) => println!("    {} Pemeriksaan Google Drive: {}", style("⚠").yellow(), e),
        }
    }

    for provider in DriveCopyProvider::ALL {
        let field = provider.session_field();
        let _ = cfg.sync_web_session_from_disk(field);
        let name = provider.display_name();
        let cookie_key = field.config_key();

        if field.get(&cfg.web_sessions).is_empty() {
            println!(
                "  {} Cookie `{}` belum diisi di config.json (opsional untuk {}).",
                style("ℹ").cyan(),
                cookie_key,
                name
            );
            provider.print_cookie_guide();
            let prompt = format!(
                "Paste {} sekarang (atau Enter untuk lewati {} pada antrean ini)",
                cookie_key, name
            );
            if !prompt_and_save_web_session_cookie(cfg, field, &prompt) {
                println!(
                    "    {} Melanjutkan tanpa {}.",
                    style("•").dim(),
                    name
                );
                continue;
            }
        }

        println!("  {} Memeriksa sesi cookie {}...", style("•").cyan(), name);
        match provider.verify_and_refresh(clients, cfg).await {
            Ok(refreshed) => {
                if refreshed {
                    println!(
                        "    {} Sesi {} aktif (token/cookie disegarkan otomatis ke config.json)!",
                        style("✓").green().bold(),
                        name
                    );
                } else {
                    println!("    {} Sesi {} terverifikasi aktif!", style("✓").green().bold(), name);
                }
            }
            Err(e) if provider.is_cookie_error(&e) => {
                println!(
                    "    {} {}",
                    style(format!("⚠ Cookie {} perlu diperbarui:", name)).yellow().bold(),
                    e
                );
                provider.print_cookie_guide();
                loop {
                    let prompt = format!(
                        "Paste {} baru (atau Enter untuk lanjut Mode Tidur tanpa {})",
                        cookie_key, name
                    );
                    if !prompt_and_save_web_session_cookie(cfg, field, &prompt) {
                        println!(
                            "  {} Melanjutkan Mode Otomatis tanpa {}.",
                            style("ℹ").cyan(),
                            name
                        );
                        break;
                    }
                    match provider.verify_and_refresh(clients, cfg).await {
                        Ok(_) => {
                            println!(
                                "    {} Sesi {} terverifikasi aktif! Aman untuk ditinggal tidur.",
                                style("✅").green().bold(),
                                name
                            );
                            break;
                        }
                        Err(e2) if provider.is_cookie_error(&e2) => {
                            println!(
                                "    {} Cookie masih ditolak ({}). Coba paste ulang atau Enter untuk lewati.",
                                style("⚠").yellow(),
                                e2
                            );
                        }
                        Err(e2) => {
                            println!(
                                "    {} {} sedang gangguan ({}) — lanjut dengan provider lain.",
                                style("⚠").yellow(),
                                name,
                                e2
                            );
                            break;
                        }
                    }
                }
            }
            Err(e) => {
                println!(
                    "    {} {} tidak dapat dijangkau/gangguan ({}) — antrean tetap berjalan dengan provider lain yang aktif.",
                    style("⚠").yellow(),
                    name,
                    e
                );
            }
        }
    }

    Ok(mux_quotas)
}

/// Converts any previously-unconverted Google Drive links inside `manifest` using the current
/// `cfg.web_sessions.acefile_cookie` (legacy Acefile-only wrapper kept for compatibility).
pub async fn convert_pending_acefile_for_manifest(
    clients: &HttpClients,
    cfg: &AppConfig,
    manifest: &mut EpisodeManifest,
    pending: &mut Vec<PendingAcefileItem>,
) -> usize {
    convert_pending_acefile_for_manifest_with_history(
        clients,
        cfg,
        manifest,
        pending,
        Some(Path::new(HISTORY_FILE)),
    )
    .await
}

pub async fn convert_pending_acefile_for_manifest_with_history(
    clients: &HttpClients,
    cfg: &AppConfig,
    manifest: &mut EpisodeManifest,
    pending: &mut Vec<PendingAcefileItem>,
    hist_path: Option<&Path>,
) -> usize {
    if pending.is_empty() {
        return 0;
    }
    let mut mapped: Vec<PendingDriveCopyItem> = pending
        .drain(..)
        .map(|p| PendingDriveCopyItem {
            provider: DriveCopyProvider::Acefile,
            download_group_index: p.download_group_index,
            file_name: p.file_name,
            file_size: p.file_size,
            gdrive_url: p.gdrive_url,
            needs_cookie_update: true,
        })
        .collect();
    let converted =
        convert_pending_drive_copies_for_manifest_with_history(clients, cfg, manifest, &mut mapped, hist_path)
            .await;
    *pending = mapped
        .into_iter()
        .map(|m| PendingAcefileItem {
            download_group_index: m.download_group_index,
            file_name: m.file_name,
            file_size: m.file_size,
            gdrive_url: m.gdrive_url,
        })
        .collect();
    converted
}

pub async fn convert_pending_drive_copies_for_manifest(
    clients: &HttpClients,
    cfg: &AppConfig,
    manifest: &mut EpisodeManifest,
    pending: &mut Vec<PendingDriveCopyItem>,
) -> usize {
    convert_pending_drive_copies_for_manifest_with_history(
        clients,
        cfg,
        manifest,
        pending,
        Some(Path::new(HISTORY_FILE)),
    )
    .await
}

pub async fn convert_pending_drive_copies_for_manifest_with_history(
    clients: &HttpClients,
    cfg: &AppConfig,
    manifest: &mut EpisodeManifest,
    pending: &mut Vec<PendingDriveCopyItem>,
    hist_path: Option<&Path>,
) -> usize {
    if pending.is_empty() {
        return 0;
    }
    let ouo_key = cfg.get_key("Ouo.io");
    let mut local_cfg = cfg.clone();
    let mut converted_count = 0usize;
    let mut remaining = Vec::new();

    for mut item in pending.drain(..) {
        let pname = item.provider.display_name();
        let already_present = manifest
            .download_links
            .get(item.download_group_index)
            .is_some_and(|g| {
                g.links
                    .iter()
                    .any(|l| l.provider.eq_ignore_ascii_case(pname))
            });
        if already_present {
            continue;
        }
        if item.provider.session_field().get(&local_cfg.web_sessions).is_empty() {
            remaining.push(item);
            continue;
        }

        match item
            .provider
            .remote_from_gdrive(clients, &mut local_cfg, &item.gdrive_url)
            .await
        {
            Ok(raw_link) => {
                let short = shorten_or_warn(
                    clients,
                    ouo_key.as_deref(),
                    &raw_link,
                    &mut manifest.warnings,
                )
                .await;
                if let Some(group) = manifest.download_links.get_mut(item.download_group_index) {
                    group.links.push(DownloadLinkItem {
                        provider: pname.to_string(),
                        url: short.clone(),
                        raw_url: raw_link.clone(),
                    });
                    sort_download_links(&mut group.links);
                }
                if let Some(hp) = hist_path {
                    let _ = save_record(
                        hp,
                        &item.file_name,
                        item.file_size,
                        pname,
                        &raw_link,
                        "berhasil",
                        None,
                    )
                    .await;
                }
                println!(
                    "  {} {} -> {} ({})",
                    style(format!("[{} Backfill]", pname)).green().bold(),
                    style(&item.file_name).cyan(),
                    style(&raw_link).green(),
                    style(&short).green()
                );
                let stale_prefix = format!("{} remote otomatis", pname);
                manifest.warnings.retain(|w| {
                    !(w.contains(&stale_prefix) && w.contains(&item.file_name))
                });
                converted_count += 1;
            }
            Err(e) => {
                item.needs_cookie_update = item.provider.is_cookie_error(&e);
                manifest.warnings.push(format!(
                    "{} backfill gagal untuk {}: {}",
                    pname, item.file_name, e
                ));
                remaining.push(item);
            }
        }
    }

    *pending = remaining;
    converted_count
}

fn has_download_provider(links: &[DownloadLinkItem], provider_name: &str) -> bool {
    links
        .iter()
        .any(|l| l.provider.eq_ignore_ascii_case(provider_name))
}

#[allow(clippy::too_many_arguments)]
async fn append_resolved_download_link(
    clients: &HttpClients,
    hist_path: &Path,
    ouo_key: Option<&str>,
    file_name: &str,
    file_size: u64,
    provider_name: &str,
    raw_url: String,
    items: &mut Vec<DownloadLinkItem>,
    warnings: &mut Vec<String>,
) {
    let short = shorten_or_warn(clients, ouo_key, &raw_url, warnings).await;
    let _ = save_record(
        hist_path,
        file_name,
        file_size,
        provider_name,
        &raw_url,
        "berhasil",
        None,
    )
    .await;
    items.push(DownloadLinkItem {
        provider: provider_name.to_string(),
        url: short,
        raw_url,
    });
}

#[allow(clippy::too_many_arguments)]
async fn resolve_cookie_provider_into_links(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    hist_path: &Path,
    ouo_key: Option<&str>,
    provider: DriveCopyProvider,
    gdrive_url: &str,
    file_name: &str,
    file_size: u64,
    format: &str,
    allow_interactive_fallback: bool,
    skipped_prompts: &mut HashSet<DriveCopyProvider>,
    items: &mut Vec<DownloadLinkItem>,
    pending: &mut Vec<(DriveCopyProvider, String, String, u64, String, bool)>,
    cookie_updated: &mut bool,
    warnings: &mut Vec<String>,
) {
    let pname = provider.display_name();
    let (maybe_url, updated, needs_cookie) = resolve_one_drive_copy_link(
        clients,
        cfg,
        provider,
        gdrive_url,
        file_name,
        allow_interactive_fallback,
        skipped_prompts,
        warnings,
    )
    .await;
    if updated {
        *cookie_updated = true;
    }
    if let Some(raw_url) = maybe_url {
        append_resolved_download_link(
            clients,
            hist_path,
            ouo_key,
            file_name,
            file_size,
            pname,
            raw_url,
            items,
            warnings,
        )
        .await;
    } else if needs_cookie || !provider.session_field().get(&cfg.web_sessions).is_empty() {
        pending.push((
            provider,
            format.to_string(),
            file_name.to_string(),
            file_size,
            gdrive_url.to_string(),
            needs_cookie,
        ));
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn resolve_all_drive_copy_links(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    hist_path: &Path,
    ouo_key: Option<&str>,
    gdrive_url: &str,
    file_name: &str,
    file_size: u64,
    format: &str,
    existing_links: &[DownloadLinkItem],
    options: DriveCopyLinkOptions<'_>,
    allow_interactive_fallback: bool,
    skipped_prompts: &mut HashSet<DriveCopyProvider>,
    warnings: &mut Vec<String>,
) -> (
    Vec<DownloadLinkItem>,
    Vec<(DriveCopyProvider, String, String, u64, String, bool)>,
    bool,
) {
    let mut items = Vec::new();
    let mut pending = Vec::new();
    let mut cookie_updated = false;

    // 1. Acefile
    if !has_download_provider(existing_links, DriveCopyProvider::Acefile.display_name()) {
        resolve_cookie_provider_into_links(
            clients,
            cfg,
            hist_path,
            ouo_key,
            DriveCopyProvider::Acefile,
            gdrive_url,
            file_name,
            file_size,
            format,
            allow_interactive_fallback,
            skipped_prompts,
            &mut items,
            &mut pending,
            &mut cookie_updated,
            warnings,
        )
        .await;
    }

    // 2. FilePress (Episode & Batch)
    if options.include_filepress && !has_download_provider(existing_links, "FilePress") {
        let pre = options
            .pre_filepress_url
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(url) = pre {
            println!(
                "  {} {} -> {} (reuse)",
                style("[FilePress Link]").cyan().bold(),
                style(file_name).cyan(),
                style(url).green()
            );
            append_resolved_download_link(
                clients,
                hist_path,
                ouo_key,
                file_name,
                file_size,
                "FilePress",
                url.to_string(),
                &mut items,
                warnings,
            )
            .await;
        } else if cfg.get_key("FilePress").is_some() {
            match filepress::add_file_only(clients, cfg, gdrive_url, file_name, false).await {
                Ok(res) => {
                    println!(
                        "  {} {} -> {}",
                        style("[FilePress Link]").cyan().bold(),
                        style(file_name).cyan(),
                        style(&res.filepress_url).green()
                    );
                    append_resolved_download_link(
                        clients,
                        hist_path,
                        ouo_key,
                        file_name,
                        file_size,
                        "FilePress",
                        res.filepress_url,
                        &mut items,
                        warnings,
                    )
                    .await;
                }
                Err(e) => {
                    println!(
                        "  {} {} gagal: {}",
                        style("[FilePress Dilewati]").yellow().bold(),
                        style(file_name).cyan(),
                        e
                    );
                    warnings.push(format!("FilePress remote gagal untuk {}: {}", file_name, e));
                }
            }
        }
    }

    // 3. GDShare (keyless/cookieless)
    if !has_download_provider(existing_links, "GDShare") {
        match gdshare::remote_from_gdrive(clients, cfg, gdrive_url, Some(file_name)).await {
            Ok(raw_url) => {
                println!(
                    "  {} {} -> {}",
                    style("[GDShare Link]").cyan().bold(),
                    style(file_name).cyan(),
                    style(&raw_url).green()
                );
                append_resolved_download_link(
                    clients,
                    hist_path,
                    ouo_key,
                    file_name,
                    file_size,
                    "GDShare",
                    raw_url,
                    &mut items,
                    warnings,
                )
                .await;
            }
            Err(e) => {
                println!(
                    "  {} {} gagal: {}",
                    style("[GDShare Dilewati]").yellow().bold(),
                    style(file_name).cyan(),
                    e
                );
                warnings.push(format!("GDShare remote gagal untuk {}: {}", file_name, e));
            }
        }
    }

    sort_download_links(&mut items);
    (items, pending, cookie_updated)
}

#[allow(clippy::too_many_arguments)]
async fn resolve_one_drive_copy_link(
    clients: &HttpClients,
    cfg: &mut AppConfig,
    provider: DriveCopyProvider,
    gdrive_url: &str,
    file_name: &str,
    allow_interactive_fallback: bool,
    skipped_prompts: &mut HashSet<DriveCopyProvider>,
    warnings: &mut Vec<String>,
) -> (Option<String>, bool, bool) {
    let field = provider.session_field();
    let pname = provider.display_name();
    let cookie_key = field.config_key();
    let mut cookie_updated = false;

    if cfg.sync_web_session_from_disk(field) {
        cookie_updated = true;
        println!(
            "  {} Terdeteksi {} baru di {} — memakai cookie terbaru untuk {}.",
            style("🔄").cyan().bold(),
            cookie_key,
            CONFIG_FILE,
            style(file_name).cyan()
        );
    }

    if field.get(&cfg.web_sessions).is_empty() {
        if !allow_interactive_fallback || skipped_prompts.contains(&provider) {
            return (None, cookie_updated, false);
        }
        println!(
            "\n{} {} belum dikonfigurasi untuk {} (File: {}).",
            style(format!("[{} Cookie Kosong]", pname)).yellow().bold(),
            cookie_key,
            pname,
            style(file_name).cyan()
        );
        provider.print_cookie_guide();
        let prompt = format!(
            "Paste {} (atau Enter untuk lewati {} pada antrean ini)",
            cookie_key, pname
        );
        if !prompt_and_save_web_session_cookie(cfg, field, &prompt) {
            skipped_prompts.insert(provider);
            return (None, cookie_updated, false);
        }
        cookie_updated = true;
    }

    let err = match provider.remote_from_gdrive(clients, cfg, gdrive_url).await {
        Ok(url) => {
            println!(
                "  {} {} -> {}",
                style(format!("[{} Link]", pname)).cyan().bold(),
                style(file_name).cyan(),
                style(&url).green()
            );
            return (Some(url), cookie_updated, false);
        }
        Err(e) => {
            warnings.push(format!("{} remote otomatis dilewati/gagal untuk {}: {}", pname, file_name, e));
            e
        }
    };

    let is_cookie_err = provider.is_cookie_error(&err);
    if !allow_interactive_fallback || !is_cookie_err || skipped_prompts.contains(&provider) {
        println!(
            "  {} {} gagal ({}): {} — lanjut provider berikutnya.",
            style(format!("[{} Dilewati]", pname)).yellow().bold(),
            style(file_name).cyan(),
            err,
            if is_cookie_err { "perlu update cookie" } else { "server/gangguan" }
        );
        return (None, cookie_updated, is_cookie_err);
    }

    println!(
        "\n{} File: {}",
        style(format!("[{} Remote Gagal]", pname)).yellow().bold(),
        style(file_name).cyan()
    );
    println!("  Alasan: {}", style(&err).red());
    provider.print_cookie_guide();
    println!(
        "  Link {} Anda: {}",
        style("Google Drive").cyan().bold(),
        style(gdrive_url).green()
    );

    loop {
        let prompt = format!(
            "Paste {} baru (atau paste URL {} manual, Enter untuk lewati)",
            cookie_key, pname
        );
        let input: String = dialoguer::Input::new()
            .with_prompt(prompt)
            .allow_empty(true)
            .interact_text()
            .unwrap_or_default();
        let trimmed = input.trim();
        if trimmed.is_empty() {
            skipped_prompts.insert(provider);
            return (None, cookie_updated, true);
        }

        if acefile::looks_like_cookie_string(trimmed) {
            cookie_updated = true;
            let save_path = cfg
                .active_config_path()
                .unwrap_or_else(|| Path::new(CONFIG_FILE).to_path_buf());
            if let Err(se) = cfg.save_web_session_cookie(&save_path, field, trimmed) {
                field.set(&mut cfg.web_sessions, trimmed.to_string());
                println!(
                    "  {} Gagal menyimpan {} ke {}: {}",
                    style("⚠").yellow(),
                    cookie_key,
                    save_path.display(),
                    se
                );
            } else {
                println!(
                    "  {} {} baru tersimpan ke {}! Mengeksekusi konversi {} sekarang...",
                    style("✓").green().bold(),
                    cookie_key,
                    save_path.display(),
                    pname
                );
            }

            match provider.remote_from_gdrive(clients, cfg, gdrive_url).await {
                Ok(url) => {
                    println!(
                        "  {} {} -> {}",
                        style(format!("[{} Link]", pname)).cyan().bold(),
                        style(file_name).cyan(),
                        style(&url).green()
                    );
                    let stale_prefix = format!("{} remote otomatis", pname);
                    warnings.retain(|w| !(w.contains(&stale_prefix) && w.contains(file_name)));
                    return (Some(url), true, false);
                }
                Err(retry_err) => {
                    if !provider.is_cookie_error(&retry_err) {
                        println!(
                            "  {} {} masih gagal (kemungkinan gangguan server: {}). Melanjutkan.",
                            style("⚠").yellow().bold(),
                            pname,
                            retry_err
                        );
                        return (None, cookie_updated, false);
                    }
                    println!(
                        "  {} Cookie masih gagal: {}. Silakan paste cookie valid atau tekan Enter untuk lewati.",
                        style("❌").red().bold(),
                        retry_err
                    );
                    continue;
                }
            }
        } else {
            return (Some(trimmed.to_string()), cookie_updated, false);
        }
    }
}

async fn poll_mirror_for_role(
    clients: &HttpClients,
    cfg: &AppConfig,
    mirror_url: &str,
    server_priority: &[&str],
    byse_skipped: bool,
    mkv_byse_fallback_after: Option<Duration>,
) -> anyhow::Result<HashMap<String, mirrored::MirrorHostEntry>> {
    let expected: &[&str] = if byse_skipped {
        &["vidara", "googledrive"]
    } else {
        &["byse", "vidara", "googledrive"]
    };
    let plan = mirrored::MirrorPollPlan {
        server_priority,
        expected_hosts: expected,
        download_host: Some("googledrive"),
    };
    let options = mirrored::MirrorPollOptions {
        mkv_byse_fallback_after,
        max_timeout_override: None,
        poll_interval_override: None,
        treat_absent_after_table_load_as_failed: false,
    };
    let origin_base = mirrored::derive_mirrored_base(cfg);
    mirrored::poll_and_extract_mirror_links_with_options(
        clients,
        cfg,
        &origin_base,
        mirror_url,
        &plan,
        &options,
    )
    .await
}

/// Re-checks MP4's Mirrored.to URL for at most 60s (`10s` interval) when `googledrive`
/// was still Pending after the initial MP4 poll, returning its resolved Google Drive URL if ready.
pub async fn recheck_pending_mirror_gdrive(
    clients: &HttpClients,
    cfg: &AppConfig,
    mirror_url: &str,
) -> Option<String> {
    let origin_base = mirrored::derive_mirrored_base(cfg);
    recheck_pending_mirror_gdrive_with_origin(clients, cfg, &origin_base, mirror_url)
        .await
}

pub async fn recheck_pending_mirror_gdrive_with_origin(
    clients: &HttpClients,
    cfg: &AppConfig,
    origin_base: &str,
    mirror_url: &str,
) -> Option<String> {
    let plan = mirrored::MirrorPollPlan {
        server_priority: &[],
        expected_hosts: &["googledrive"],
        download_host: Some("googledrive"),
    };
    let options = mirrored::MirrorPollOptions {
        mkv_byse_fallback_after: None,
        max_timeout_override: Some(Duration::from_secs(60)),
        poll_interval_override: Some(Duration::from_secs(10)),
        treat_absent_after_table_load_as_failed: false,
    };
    match mirrored::poll_and_extract_mirror_links_with_options(
        clients,
        cfg,
        origin_base,
        mirror_url,
        &plan,
        &options,
    )
    .await
    {
        Ok(hosts) => hosts
            .get("googledrive")
            .filter(|e| e.status == mirrored::MirrorHostStatus::Success)
            .and_then(|e| e.direct_or_fetch_url.clone()),
        Err(_) => None,
    }
}

async fn shorten_or_warn(
    clients: &HttpClients,
    ouo_key: Option<&str>,
    raw_url: &str,
    warnings: &mut Vec<String>,
) -> String {
    match ouo_key {
        Some(key) => match ouo::shorten_url(clients, key, raw_url).await {
            Ok(short) => short,
            Err(e) => {
                println!(
                    "  {} Ouo.io gagal untuk {} ({}); memakai link raw.",
                    style("[Ouo Warn]").yellow().bold(),
                    style(raw_url).dim(),
                    e
                );
                warnings.push(format!("Gagal memendekkan ke ouo.io ({}): {}", raw_url, e));
                raw_url.to_string()
            }
        },
        None => {
            warnings.push("API Key Ouo.io belum diisi; URL dikembalikan dalam bentuk raw.".to_string());
            raw_url.to_string()
        }
    }
}
