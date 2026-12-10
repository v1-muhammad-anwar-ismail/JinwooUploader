use regex::Regex;
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParsedMediaMeta {
    pub raw_name: String,
    pub clean_title: String,
    pub resolution: String,
    pub format: String, // "Mp4", "Mkv", "Zip", etc.
    pub dub: String,    // e.g. "Dub JP" or "Dub JP EN"
    pub sub: String,    // e.g. "Sub ID", "Sub ID EN", "Multi Sub"
    pub download_label: String, // e.g. "DubJP - SubID" or "Dub JP EN - Sub ID EN"
}

/// Formats byte size into human-readable MB or GB.
/// Uses GB once size reaches 1024 MB (1 GiB), otherwise MB.
pub fn format_human_size(bytes: u64) -> String {
    const MIB: f64 = 1024.0 * 1024.0;
    const GIB: f64 = 1024.0 * 1024.0 * 1024.0;

    let mb = bytes as f64 / MIB;
    if mb >= 1024.0 {
        let gb = bytes as f64 / GIB;
        format!("{} GB", trim_decimal(gb))
    } else {
        format!("{} MB", trim_decimal(mb))
    }
}

fn trim_decimal(val: f64) -> String {
    let s = format!("{:.2}", val);
    let s = s.trim_end_matches('0').trim_end_matches('.');
    s.to_string()
}

/// Parses either a local file path/name OR a Mirrored.to URL ending in `.mp4_links` / `.mkv_links`.
pub fn parse_media_identifier(input: &str) -> ParsedMediaMeta {
    // Extract filename part if input is a URL or path
    let raw_name = if input.starts_with("http://") || input.starts_with("https://") {
        url::Url::parse(input)
            .ok()
            .and_then(|u| {
                u.path_segments()
                    .and_then(|mut segs| segs.next_back().map(|s| s.to_string()))
            })
            .unwrap_or_else(|| input.to_string())
    } else {
        Path::new(input)
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or(input)
            .to_string()
    };

    // Remove trailing `_links` from mirrored.to URLs (e.g., `.mp4_links` -> `.mp4`)
    let stripped = raw_name.strip_suffix("_links").unwrap_or(&raw_name);

    let (stem, format) = match stripped.rsplit_once('.') {
        Some((s, ext)) => (s.to_string(), resolve_media_format(s, ext)),
        None => (stripped.to_string(), "Mp4".to_string()),
    };

    let resolution = extract_resolution(&stem).unwrap_or_else(|| "1080p".to_string());
    let (dub_server, dub_compact) = extract_dub(&stem);
    let (sub_server, sub_compact) = extract_sub(&stem);

    let download_label = format!("{} - {}", dub_compact, sub_compact);

    // Build clean title by stripping resolution/dub/sub and container marker tokens
    let mut title_tokens = Vec::new();
    for tok in stem.split(['_', ' ']) {
        if tok.is_empty() {
            continue;
        }
        let low = tok.to_ascii_lowercase();
        if low == resolution.to_ascii_lowercase()
            || low.starts_with("dub")
            || low.starts_with("sub")
            || low == "multisub"
            || low == "multidub"
            || low == "mp4"
            || low == "mkv"
        {
            continue;
        }
        title_tokens.push(tok);
    }
    let clean_title = if title_tokens.is_empty() {
        stem.clone()
    } else {
        title_tokens.join("_")
    };

    ParsedMediaMeta {
        raw_name,
        clean_title,
        resolution,
        format,
        dub: dub_server,
        sub: sub_server,
        download_label,
    }
}

fn resolve_media_format(stem: &str, ext: &str) -> String {
    let ext_low = ext.to_ascii_lowercase();
    if matches!(ext_low.as_str(), "rar" | "zip" | "7z" | "tar" | "gz") {
        let tokens: Vec<&str> = stem
            .split(['_', '-', '.', ' '])
            .filter(|t| !t.is_empty())
            .collect();
        for &tok in tokens.iter().rev() {
            if tok.eq_ignore_ascii_case("mp4") || tok.eq_ignore_ascii_case("hardsub") {
                return "Mp4".to_string();
            }
            if tok.eq_ignore_ascii_case("mkv") || tok.eq_ignore_ascii_case("softsub") {
                return "Mkv".to_string();
            }
        }
    }
    title_case_ext(ext)
}

fn title_case_ext(ext: &str) -> String {
    let low = ext.to_ascii_lowercase();
    let mut chars = low.chars();
    match chars.next() {
        Some(c) => format!("{}{}", c.to_ascii_uppercase(), chars.as_str()),
        None => "Mp4".to_string(),
    }
}

fn extract_resolution(stem: &str) -> Option<String> {
    let re = Regex::new(r"(?i)(?:^|[_\-\s.])(2160p|4k|1080p|720p|480p|360p)(?:$|[_\-\s.])").ok()?;
    re.captures(stem)
        .and_then(|c| c.get(1))
        .map(|m| {
            let s = m.as_str();
            if s.eq_ignore_ascii_case("4k") {
                "4K".to_string()
            } else {
                s.to_ascii_lowercase()
            }
        })
}

fn extract_dub(stem: &str) -> (String, String) {
    for tok in stem.split(['_', '-', ' ']) {
        if tok.eq_ignore_ascii_case("MultiDub") || tok.eq_ignore_ascii_case("DualAudio") {
            return ("Multi Dub".to_string(), "MultiDub".to_string());
        }
        if let Some(rest) = strip_prefix_ci(tok, "Dub") {
            let codes = split_lang_codes(rest);
            if codes.is_empty() {
                return ("Dub JP".to_string(), "DubJP".to_string());
            }
            let spaced = format!("Dub {}", codes.join(" "));
            let compact = format!("Dub{}", codes.join(""));
            return (spaced, compact);
        }
    }
    ("Dub JP".to_string(), "DubJP".to_string())
}

fn extract_sub(stem: &str) -> (String, String) {
    for tok in stem.split(['_', '-', ' ']) {
        if tok.eq_ignore_ascii_case("MultiSub") {
            return ("Multi Sub".to_string(), "MultiSub".to_string());
        }
        if tok.eq_ignore_ascii_case("NoSub") || tok.eq_ignore_ascii_case("Raw") {
            return ("No Sub".to_string(), "NoSub".to_string());
        }
        if let Some(rest) = strip_prefix_ci(tok, "Sub") {
            let codes = split_lang_codes(rest);
            if codes.is_empty() {
                return ("Sub ID".to_string(), "SubID".to_string());
            }
            let spaced = format!("Sub {}", codes.join(" "));
            let compact = format!("Sub{}", codes.join(""));
            return (spaced, compact);
        }
    }
    ("Sub ID".to_string(), "SubID".to_string())
}

fn strip_prefix_ci<'a>(s: &'a str, prefix: &str) -> Option<&'a str> {
    if s.len() >= prefix.len() && s[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&s[prefix.len()..])
    } else {
        None
    }
}

/// Splits concatenated 2-letter language codes such as `"JPEN"` -> `["JP", "EN"]`,
/// `"ID"` -> `["ID"]`, `"IDEN"` -> `["ID", "EN"]`.
fn split_lang_codes(raw: &str) -> Vec<String> {
    let clean: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphabetic())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if clean.is_empty() {
        return Vec::new();
    }
    if clean.len() % 2 == 0 {
        clean
            .as_bytes()
            .chunks(2)
            .map(|c| String::from_utf8_lossy(c).to_string())
            .collect()
    } else {
        vec![clean]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_mp4_mirrored_url() {
        let url = "https://www.mirrored.to/files/0933F3F4/JinwooStream_AOASHI_S2_08_1080p_DubJP_SubID.mp4_links";
        let meta = parse_media_identifier(url);
        assert_eq!(meta.resolution, "1080p");
        assert_eq!(meta.format, "Mp4");
        assert_eq!(meta.dub, "Dub JP");
        assert_eq!(meta.sub, "Sub ID");
        assert_eq!(meta.download_label, "DubJP - SubID");
    }

    #[test]
    fn test_parse_mkv_multidub_multisub_mirrored_url() {
        let url = "https://www.mirrored.to/files/BB64985A/JinwooStream_KILLLAKILL_Special_1080p_DubJPEN_SubIDEN.mkv_links";
        let meta = parse_media_identifier(url);
        assert_eq!(meta.resolution, "1080p");
        assert_eq!(meta.format, "Mkv");
        assert_eq!(meta.dub, "Dub JP EN");
        assert_eq!(meta.sub, "Sub ID EN");
        assert_eq!(meta.download_label, "DubJPEN - SubIDEN");
    }

    #[test]
    fn test_format_human_size() {
        assert_eq!(format_human_size(264 * 1024 * 1024), "264 MB");
        assert_eq!(
            format_human_size((267.55 * 1024.0 * 1024.0) as u64),
            "267.55 MB"
        );
        assert_eq!(
            format_human_size((1.5 * 1024.0 * 1024.0 * 1024.0) as u64),
            "1.5 GB"
        );
        assert_eq!(
            format_human_size(250 * 1024 * 1024 * 1024),
            "250 GB"
        );
    }
}
