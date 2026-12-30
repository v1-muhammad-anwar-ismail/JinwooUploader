use indicatif::MultiProgress;
use jinwoo_uploader::config::{AppConfig, EmbedDomains, UploadSettings};
use jinwoo_uploader::core::http::HttpClients;
use jinwoo_uploader::history::{HISTORY_FILE, save_record};
use jinwoo_uploader::manifest::{DownloadGroupEntry, DownloadLinkItem, EpisodeManifest};
use jinwoo_uploader::orchestrator::{
    DriveCopyLinkOptions, DriveCopyProvider, EpisodeJobInput, LEGACY_S1_CHAIN, LEGACY_S2_CHAIN,
    MIRRORED_FALLBACK_NOTICE, MUX_CONNECTIONS_URL, MUX_DASHBOARD_URL, MUX_MONETIZATION_URL,
    MuxDashboardDuplicateCase, MuxDashboardDuplicateDecision, MuxFailoverPromptDecision,
    PendingDriveCopyItem, SERVER_1_MUX_CHAIN, SERVER_2_MUX_CHAIN, SERVER_4_MUX_CHAIN,
    SERVER_5_MUX_CHAIN, SERVER_6_MUX_CHAIN, attempt_mux_upload_with_failover_prompt,
    convert_pending_drive_copies_for_manifest_with_history, format_mux_account_setup_guide,
    inspect_mux_dashboard_for_job, parse_media_meta_with_folder_context,
    resolve_all_drive_copy_links, resolve_mux_dashboard_reuse_plan_with_prompt, resolve_server_1,
    resolve_server_2, resolve_server_with_chain, run_episode_workflow_interactive_with_clients,
    run_episode_workflow_interactive_with_reuse, sort_download_links,
};
use jinwoo_uploader::providers::filepress::add_file_only;
use jinwoo_uploader::providers::gdplayer::remote_from_gdrive_with_base as gdplayer_remote_with_base;
use jinwoo_uploader::providers::gdshare::remote_from_gdrive_with_base;
use jinwoo_uploader::providers::mirrored::{MirrorHostEntry, MirrorHostStatus};
use jinwoo_uploader::providers::mirroruploadx::{
    MuxDashboardFile, MuxDashboardTopEntry, MuxRole, derive_mux_key_entries,
    format_video_embed_url, is_mux_failover_error, provider_slugs_for_account,
    provider_slugs_for_role, upload_and_mirror, upload_and_mirror_with_base,
};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

struct TempDirGuard(PathBuf);

impl TempDirGuard {
    fn new(prefix: &str) -> Self {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!("{}_{}", prefix, uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> (String, String, Vec<u8>) {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 8192];
    let header_end;
    loop {
        let n = stream.read(&mut tmp).await.unwrap();
        assert!(n > 0, "client closed unexpectedly");
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            header_end = pos + 4;
            break;
        }
    }

    let header_str = String::from_utf8_lossy(&buf[..header_end]).to_string();
    let first_line = header_str.lines().next().unwrap_or("").to_string();
    let content_length = header_str
        .lines()
        .find_map(|l| {
            let lower = l.to_ascii_lowercase();
            lower
                .strip_prefix("content-length:")
                .and_then(|v| v.trim().parse::<usize>().ok())
        })
        .unwrap_or(0);

    while buf.len() < header_end + content_length {
        let n = stream.read(&mut tmp).await.unwrap();
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }

    let body = buf[header_end..(header_end + content_length).min(buf.len())].to_vec();
    (first_line, header_str, body)
}

fn http_json(status_line: &str, json: &str) -> Vec<u8> {
    format!(
        "HTTP/1.1 {}\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
        status_line,
        json.len(),
        json
    )
    .into_bytes()
}

#[test]
fn test_default_upload_speed_watchdog_settings_are_150kbps_over_60s() {
    let settings = UploadSettings::default();
    assert!(settings.force_ipv4, "default force_ipv4 should prioritize IPv4");
    assert_eq!(settings.min_upload_speed_kbps, 150);
    assert_eq!(settings.low_speed_window_secs, 60);
}

#[tokio::test]
async fn test_filepress_add_file_only_video_vs_archive_payload() {
    let seen_payloads: Arc<Mutex<Vec<serde_json::Value>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_srv = Arc::clone(&seen_payloads);
    let seq = Arc::new(AtomicUsize::new(0));
    let seq_srv = Arc::clone(&seq);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let seen_ref = Arc::clone(&seen_srv);
            let seq_ref = Arc::clone(&seq_srv);
            tokio::spawn(async move {
                let (first_line, _, body) = read_http_request(&mut stream).await;
                let resp = if first_line.starts_with("POST /api/v1/file/add") {
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    seen_ref.lock().unwrap().push(v);
                    let n = seq_ref.fetch_add(1, Ordering::SeqCst) + 1;
                    http_json(
                        "200 OK",
                        &format!(r#"{{"status":true,"data":{{"_id":"fpDoc{}","name":"item","size":"123"}}}}"#, n),
                    )
                } else {
                    http_json("404 Not Found", r#"{"error":"unexpected endpoint"}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&settings).unwrap();
    let mut cfg = AppConfig::default();
    cfg.set_key("FilePress", "fp_key_123");
    cfg.set_key("FilePressBaseUrl", &base);

    // 1. Episode video (.mp4) keeps genre="tv" & parsed quality=1080 with isAutoUploadToStream=false
    let ep_res = add_file_only(
        &clients,
        &cfg,
        "https://drive.google.com/file/d/1GDriveEpVid111/view",
        "Anime_S2_01_1080p.mp4",
        false,
    )
    .await
    .unwrap();
    assert_eq!(ep_res.filepress_url, format!("{}/file/fpDoc1", base));

    // 2. Batch archive (.rar and .zip) omits video-only `genre`/`quality` fields
    let rar_res = add_file_only(
        &clients,
        &cfg,
        "https://drive.google.com/file/d/1GDriveBatchRar222/view",
        "Anime_Batch_01-06_1080p_Mkv.rar",
        false,
    )
    .await
    .unwrap();
    assert_eq!(rar_res.filepress_url, format!("{}/file/fpDoc2", base));

    let zip_res = add_file_only(
        &clients,
        &cfg,
        "https://drive.google.com/file/d/1GDriveBatchZip333/view",
        "Anime_Batch_01-06_Mp4.zip",
        false,
    )
    .await
    .unwrap();
    assert_eq!(zip_res.filepress_url, format!("{}/file/fpDoc3", base));

    let payloads = seen_payloads.lock().unwrap();
    assert_eq!(payloads.len(), 3);
    assert_eq!(payloads[0]["key"], "fp_key_123");
    assert_eq!(payloads[0]["id"], "1GDriveEpVid111");
    assert_eq!(payloads[0]["isAutoUploadToStream"], false);
    assert_eq!(payloads[0]["genre"], "tv");
    assert_eq!(payloads[0]["quality"], 1080);

    for arch in [&payloads[1], &payloads[2]] {
        assert_eq!(arch["key"], "fp_key_123");
        assert_eq!(arch["isAutoUploadToStream"], false);
        assert!(arch.get("genre").is_none(), "archive payload must omit video genre: {}", arch);
        assert!(arch.get("quality").is_none(), "archive payload must omit video quality: {}", arch);
    }

    srv.abort();
}

#[tokio::test]
async fn test_gdshare_and_gdplayer_and_mux_embed_formatting() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let gdp_calls = Arc::new(AtomicUsize::new(0));
    let gdp_calls_srv = Arc::clone(&gdp_calls);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let g_ref = Arc::clone(&gdp_calls_srv);
            tokio::spawn(async move {
                let (first_line, headers, body) = read_http_request(&mut stream).await;
                let resp = if first_line.starts_with("POST /api/file") {
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(v["file_id"], "1GdShareTest998877");
                    assert_eq!(v["file_name"], "Test_Ep.mkv");
                    http_json(
                        "200 OK",
                        r#"{"status":"ok","data":{"slug":"gdSlug777","url":"https://gdshare.org/file/gdSlug777"}}"#,
                    )
                } else if first_line.starts_with("POST /api/video") {
                    let body_str = String::from_utf8_lossy(&body);
                    if body_str.contains("1GdPlayerJsonOk") {
                        http_json(
                            "200 OK",
                            r#"{"success":true,"embed_url":"https://gdplayer.vip/embed/GDP_JSON1"}"#,
                        )
                    } else if body_str.contains("1GdPlayerFormOk") {
                        let c = g_ref.fetch_add(1, Ordering::SeqCst) + 1;
                        let hdr_low = headers.to_ascii_lowercase();
                        if c == 1 && hdr_low.contains("application/json") {
                            http_json(
                                "422 Unprocessable Entity",
                                r#"{"success":false,"message":"file_id form field required"}"#,
                            )
                        } else {
                            assert!(body_str.contains("file_id=1GdPlayerFormOk"));
                            http_json(
                                "200 OK",
                                r#"{"status":"ok","data":{"slug":"GDP_SLUG_2"}}"#,
                            )
                        }
                    } else {
                        http_json(
                            "200 OK",
                            r#"{"success":false,"message":"File is private or trashed"}"#,
                        )
                    }
                } else {
                    http_json("404 Not Found", r#"{"error":"not found"}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&settings).unwrap();

    // 1. GDShare keyless remote copy
    let gd_out = remote_from_gdrive_with_base(
        &clients,
        &base,
        "https://drive.google.com/file/d/1GdShareTest998877/view",
        Some("Test_Ep.mkv"),
    )
    .await
    .unwrap();
    assert_eq!(gd_out, "https://gdshare.org/file/gdSlug777");

    // 2. GDPlayer JSON + 422 form-urlencoded retry + rejection handling
    let gdp_json = gdplayer_remote_with_base(
        &clients,
        &base,
        "https://drive.google.com/file/d/1GdPlayerJsonOk/view",
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(gdp_json, "https://gdplayer.vip/embed/GDP_JSON1");

    let gdp_form = gdplayer_remote_with_base(
        &clients,
        &base,
        "https://drive.google.com/file/d/1GdPlayerFormOk/view",
        None,
        None,
    )
    .await
    .unwrap();
    assert_eq!(gdp_form, format!("{}/embed/GDP_SLUG_2", base));
    assert_eq!(gdp_calls.load(Ordering::SeqCst), 2);

    let err = gdplayer_remote_with_base(
        &clients,
        &base,
        "https://drive.google.com/file/d/1GdPlayerRejected/view",
        None,
        None,
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("File is private or trashed"), "got: {}", err);

    // 3. MirrorUploadX & Streaming Provider embed URL formatting
    let domains = EmbedDomains::default();
    assert_eq!(
        format_video_embed_url("byse", "https://byse.sx/d/BYSECODE1", &domains),
        "https://byselapuix.com/e/BYSECODE1"
    );
    assert_eq!(
        format_video_embed_url("vidara", "https://vidara.so/v/VIDCODE1", &domains),
        "https://vidaraa.cc/e/VIDCODE1"
    );
    assert_eq!(
        format_video_embed_url("vidara", "https://vidara.so/e/VIDCODE1", &domains),
        "https://vidara.so/e/VIDCODE1"
    );
    assert_eq!(
        format_video_embed_url("streamorigin", "https://embedorigin.cc/e/k7ujkf7pldpa", &domains),
        "https://embedorigin.cc/e/k7ujkf7pldpa"
    );
    assert_eq!(
        format_video_embed_url("uqload", "https://uqload.vc/rva859t5tttg.html", &domains),
        "https://uqload.vc/embed-rva859t5tttg.html"
    );
    assert_eq!(
        format_video_embed_url("earnvids", "https://earnvids.com/xjmgrg88i4ay", &domains),
        "https://morencius.com/embed/xjmgrg88i4ay"
    );
    assert_eq!(
        format_video_embed_url("voe", "https://voe.sx/VOECODE1", &domains),
        "https://voe.sx/e/VOECODE1"
    );

    srv.abort();
}

#[tokio::test]
async fn test_server_chains_mux_dedup_and_gdplayer_last_resort() {
    let guard = TempDirGuard::new("jinwoo_srv_routing");
    let media_file = guard.0.join("Episode.mp4");
    std::fs::write(&media_file, b"tiny-test-media").unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let b = base_srv.clone();
            tokio::spawn(async move {
                let (first_line, headers, _body) = read_http_request(&mut stream).await;
                let resp = if first_line.starts_with("POST /byse/uploads") {
                    assert!(headers.to_ascii_lowercase().contains("authorization: bearer byse_test"));
                    http_json(
                        "201 Created",
                        &format!(
                            r#"{{"data":{{"id":"byse_dir_1","part_size":1024,"parts":1,"parts_at_once":1,"part_url":"{}/byse_up?u=byse_dir_1&n={{n}}","state_url":"{}/byse_state?u=byse_dir_1"}}}}"#,
                            b, b
                        ),
                    )
                } else if first_line.starts_with("POST /byse_up") {
                    http_json("200 OK", r#"{"ok":true}"#)
                } else if first_line.starts_with("GET /byse_state") {
                    http_json("200 OK", r#"{"state":"done","file_code":"BYSE_DIRECT"}"#)
                } else if first_line.starts_with("GET /vidara/upload/server?") {
                    http_json(
                        "200 OK",
                        &format!(r#"{{"status":200,"result":{{"upload_server":"{}/vidara_up"}}}}"#, b),
                    )
                } else if first_line.starts_with("POST /vidara_up") {
                    http_json("200 OK", r#"{"status":200,"filecode":"VID_DIRECT"}"#)
                } else if first_line.starts_with("GET /api/upload/server?") {
                    http_json("200 OK", &format!(r#"{{"success":true,"result":"{}/voe_upload"}}"#, b))
                } else if first_line.starts_with("POST /voe_upload") {
                    http_json("200 OK", r#"{"file":{"file_code":"VOE_DIRECT"}}"#)
                } else if first_line.starts_with("POST /api/video") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"embed_url":"https://gdplayer.vip/embed/GDP_EMERGENCY"}"#,
                    )
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_test_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.set_key("Byse", "byse_test");
    cfg.set_key("ByseApiBase", &format!("{}/byse", base));
    cfg.set_key("Vidara", "vidara_test");
    cfg.set_key("VidaraApiBase", &format!("{}/vidara", base));
    cfg.set_key("Voe", "voe_test");
    cfg.set_key("VoeApiBase", &base);
    cfg.set_key("GDPlayerBaseUrl", &base);

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let mp = MultiProgress::new();
    let mk = |status: MirrorHostStatus, url: Option<&str>| MirrorHostEntry {
        host_name: String::new(),
        status,
        direct_or_fetch_url: url.map(|s| s.to_string()),
    };

    let hosts_all_ok = HashMap::from([
        ("byse".to_string(), mk(MirrorHostStatus::Success, Some("https://bysewihe.com/e/BYSE1"))),
        ("vidara".to_string(), mk(MirrorHostStatus::Success, Some("https://vidaraa.cc/e/VID1"))),
        ("streamorigin".to_string(), mk(MirrorHostStatus::Success, Some("https://embedorigin.cc/e/SO1"))),
        ("uqload".to_string(), mk(MirrorHostStatus::Success, Some("https://uqload.vc/embed-UQ1.html"))),
        ("earnvids".to_string(), mk(MirrorHostStatus::Success, Some("https://morencius.com/embed/EV1"))),
        ("voe".to_string(), mk(MirrorHostStatus::Success, Some("https://voe.sx/e/VOE_MIR"))),
    ]);
    let hosts_voe_only = HashMap::from([
        ("byse".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("vidara".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("voe".to_string(), mk(MirrorHostStatus::Success, Some("https://voe.sx/e/VOE_MIR"))),
    ]);
    let hosts_byse_only = HashMap::from([
        ("byse".to_string(), mk(MirrorHostStatus::Success, Some("https://bysewihe.com/e/BYSE1"))),
        ("vidara".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("voe".to_string(), mk(MirrorHostStatus::Success, Some("https://voe.sx/e/VOE_MIR"))),
    ]);
    let hosts_all_failed = HashMap::from([
        ("byse".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("vidara".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("streamorigin".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("uqload".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("earnvids".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("voe".to_string(), mk(MirrorHostStatus::Failed, None)),
    ]);

    let mut warnings = Vec::new();

    // --- Legacy Server 1 (MP4): Mirror Byse (<= 500 MB) -> Mirror Vidara -> Mirror Voe -> Direct Byse -> Direct Vidara -> Direct Voe -> GDPlayer ---
    let s1_m_byse = resolve_server_1(
        &clients, &mut cfg, &mp, &media_file, "Episode.mp4", 15, false, &hosts_all_ok, None, &mut warnings,
    ).await;
    assert_eq!(s1_m_byse.server, Some(("byse".to_string(), "https://bysewihe.com/e/BYSE1".to_string())));

    let s1_m_vid = resolve_server_1(
        &clients, &mut cfg, &mp, &media_file, "Episode.mp4", 15, true, &hosts_all_ok, None, &mut warnings,
    ).await;
    assert_eq!(s1_m_vid.server, Some(("vidara".to_string(), "https://vidaraa.cc/e/VID1".to_string())));

    let s1_m_voe = resolve_server_1(
        &clients, &mut cfg, &mp, &media_file, "Episode.mp4", 15, false, &hosts_voe_only, None, &mut warnings,
    ).await;
    assert_eq!(s1_m_voe.server, Some(("voe".to_string(), "https://voe.sx/e/VOE_MIR".to_string())));

    let s1_d_byse = resolve_server_1(
        &clients, &mut cfg, &mp, &media_file, "Episode.mp4", 15, false, &hosts_all_failed, None, &mut warnings,
    ).await;
    assert_eq!(s1_d_byse.server, Some(("byse".to_string(), "https://byselapuix.com/e/BYSE_DIRECT".to_string())));

    cfg.api_keys.remove("Byse");
    let s1_d_vid = resolve_server_1(
        &clients, &mut cfg, &mp, &media_file, "Episode.mp4", 15, false, &hosts_all_failed, None, &mut warnings,
    ).await;
    assert_eq!(s1_d_vid.server, Some(("vidara".to_string(), "https://vidaraa.cc/e/VID_DIRECT".to_string())));

    cfg.api_keys.remove("Vidara");
    let s1_d_voe = resolve_server_1(
        &clients, &mut cfg, &mp, &media_file, "Episode.mp4", 15, false, &hosts_all_failed, None, &mut warnings,
    ).await;
    assert_eq!(s1_d_voe.server, Some(("voe".to_string(), "https://voe.sx/e/VOE_DIRECT".to_string())));

    // All 6 failed -> GDPlayer last resort
    cfg.api_keys.remove("Voe");
    let s1_gdp = resolve_server_1(
        &clients, &mut cfg, &mp, &media_file, "Episode.mp4", 15, false, &hosts_all_failed,
        Some("https://drive.google.com/file/d/1GdpMockFileId9988/view"), &mut warnings,
    ).await;
    assert_eq!(s1_gdp.server, Some(("gdplayer".to_string(), "https://gdplayer.vip/embed/GDP_EMERGENCY".to_string())));

    // --- Legacy Server 2 (MKV): Mirror Vidara -> Mirror Byse (<= 500 MB) -> Mirror Voe -> Direct Vidara -> Direct Byse -> Direct Voe -> GDPlayer ---
    cfg.set_key("Byse", "byse_test");
    cfg.set_key("Vidara", "vidara_test");
    cfg.set_key("Voe", "voe_test");

    let s2_m_vid = resolve_server_2(
        &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false, &hosts_all_ok, None, &mut warnings,
    ).await;
    assert_eq!(s2_m_vid.server, Some(("vidara".to_string(), "https://vidaraa.cc/e/VID1".to_string())));

    let s2_m_byse = resolve_server_2(
        &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false, &hosts_byse_only, None, &mut warnings,
    ).await;
    assert_eq!(s2_m_byse.server, Some(("byse".to_string(), "https://bysewihe.com/e/BYSE1".to_string())));

    let s2_m_voe = resolve_server_2(
        &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, true, &hosts_byse_only, None, &mut warnings,
    ).await;
    assert_eq!(s2_m_voe.server, Some(("voe".to_string(), "https://voe.sx/e/VOE_MIR".to_string())));

    let s2_d_vid = resolve_server_2(
        &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false, &hosts_all_failed, None, &mut warnings,
    ).await;
    assert_eq!(s2_d_vid.server, Some(("vidara".to_string(), "https://vidaraa.cc/e/VID_DIRECT".to_string())));

    cfg.api_keys.remove("Vidara");
    let s2_d_byse = resolve_server_2(
        &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false, &hosts_all_failed, None, &mut warnings,
    ).await;
    assert_eq!(s2_d_byse.server, Some(("byse".to_string(), "https://byselapuix.com/e/BYSE_DIRECT".to_string())));

    cfg.api_keys.remove("Byse");
    let s2_d_voe = resolve_server_2(
        &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false, &hosts_all_failed, None, &mut warnings,
    ).await;
    assert_eq!(s2_d_voe.server, Some(("voe".to_string(), "https://voe.sx/e/VOE_DIRECT".to_string())));

    // --- MUX Mode exact chains + deduplication ---
    assert_eq!(LEGACY_S1_CHAIN, &["byse", "vidara", "voe", "gdplayer"]);
    assert_eq!(LEGACY_S2_CHAIN, &["vidara", "byse", "voe", "gdplayer"]);

    let mut mp4_used = HashSet::new();
    let mut mp4_attempted = HashSet::new();
    let s1_mux = resolve_server_with_chain(
        "Server 1", SERVER_1_MUX_CHAIN, &clients, &cfg, &mp, &media_file, "Episode.mp4", 15, false,
        &hosts_all_ok, None, &mut mp4_used, &mut mp4_attempted, &mut warnings,
    ).await;
    assert_eq!(s1_mux.server, Some(("byse".to_string(), "https://bysewihe.com/e/BYSE1".to_string())));

    // Server 2 skips `byse` (already used in Server 1) -> picks `vidara`; when `vidara` & `streamorigin` fail -> `earnvids` (ignoring `uqload`) -> `voe`
    for chain in [
        SERVER_1_MUX_CHAIN,
        SERVER_2_MUX_CHAIN,
        SERVER_4_MUX_CHAIN,
        SERVER_5_MUX_CHAIN,
        SERVER_6_MUX_CHAIN,
    ] {
        assert!(!chain.contains(&"uqload"), "uqload must be removed from MUX chain: {:?}", chain);
    }

    let s2_mux = resolve_server_with_chain(
        "Server 2", SERVER_2_MUX_CHAIN, &clients, &cfg, &mp, &media_file, "Episode.mp4", 15, false,
        &hosts_all_ok, None, &mut mp4_used, &mut mp4_attempted, &mut warnings,
    ).await;
    assert_eq!(s2_mux.server, Some(("vidara".to_string(), "https://vidaraa.cc/e/VID1".to_string())));

    let hosts_fallback_mp4 = HashMap::from([
        ("byse".to_string(), mk(MirrorHostStatus::Success, Some("https://bysewihe.com/e/BYSE1"))),
        ("vidara".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("streamorigin".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("uqload".to_string(), mk(MirrorHostStatus::Success, Some("https://uqload.vc/embed-UQ1.html"))),
        ("earnvids".to_string(), mk(MirrorHostStatus::Success, Some("https://morencius.com/embed/EV1"))),
        ("voe".to_string(), mk(MirrorHostStatus::Success, Some("https://voe.sx/e/VOE_MIR"))),
    ]);
    let mut used_ev = HashSet::from(["byse".to_string()]);
    let mut att_ev = HashSet::new();
    let s2_ev = resolve_server_with_chain(
        "Server 2", SERVER_2_MUX_CHAIN, &clients, &cfg, &mp, &media_file, "Episode.mp4", 15, false,
        &hosts_fallback_mp4, None, &mut used_ev, &mut att_ev, &mut warnings,
    ).await;
    assert_eq!(s2_ev.server, Some(("earnvids".to_string(), "https://morencius.com/embed/EV1".to_string())));

    // When `earnvids` fails (e.g. daily upload limit), Server 6 falls back to long-retention `voe`
    let hosts_mkv_earnvids_failed = HashMap::from([
        ("vidara".to_string(), mk(MirrorHostStatus::Success, Some("https://vidaraa.cc/e/VID1"))),
        ("streamorigin".to_string(), mk(MirrorHostStatus::Success, Some("https://embedorigin.cc/e/SO1"))),
        ("earnvids".to_string(), mk(MirrorHostStatus::Failed, None)),
        ("voe".to_string(), mk(MirrorHostStatus::Success, Some("https://voe.sx/e/VOE_MIR"))),
    ]);
    let mut used_s6 = HashSet::from(["vidara".to_string(), "byse".to_string(), "streamorigin".to_string()]);
    let mut att_s6 = HashSet::new();
    let s6_voe = resolve_server_with_chain(
        "Server 6", SERVER_6_MUX_CHAIN, &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false,
        &hosts_mkv_earnvids_failed, None, &mut used_s6, &mut att_s6, &mut warnings,
    ).await;
    assert_eq!(s6_voe.server, Some(("voe".to_string(), "https://voe.sx/e/VOE_MIR".to_string())));

    // MKV Servers 4 -> 5 -> 6 deduplication: Byse -> Stream Origin -> Vidara
    let mut mkv_used = HashSet::new();
    let mut mkv_attempted = HashSet::new();
    let s4_mux = resolve_server_with_chain(
        "Server 4", SERVER_4_MUX_CHAIN, &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false,
        &hosts_all_ok, None, &mut mkv_used, &mut mkv_attempted, &mut warnings,
    ).await;
    assert_eq!(s4_mux.server, Some(("byse".to_string(), "https://bysewihe.com/e/BYSE1".to_string())));

    let s5_mux = resolve_server_with_chain(
        "Server 5", SERVER_5_MUX_CHAIN, &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false,
        &hosts_all_ok, None, &mut mkv_used, &mut mkv_attempted, &mut warnings,
    ).await;
    assert_eq!(s5_mux.server, Some(("streamorigin".to_string(), "https://embedorigin.cc/e/SO1".to_string())));

    let s6_mux = resolve_server_with_chain(
        "Server 6", SERVER_6_MUX_CHAIN, &clients, &cfg, &mp, &media_file, "Episode.mkv", 15, false,
        &hosts_all_ok, None, &mut mkv_used, &mut mkv_attempted, &mut warnings,
    ).await;
    assert_eq!(s6_mux.server, Some(("vidara".to_string(), "https://vidaraa.cc/e/VID1".to_string())));

    srv.abort();
}

#[tokio::test]
async fn test_episode_and_batch_download_link_order_and_backfill_sort() {
    let guard = TempDirGuard::new("jinwoo_dl_order");
    let hist_path = guard.0.join("history.json");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let fp_add_calls = Arc::new(AtomicUsize::new(0));
    let fp_add_srv = Arc::clone(&fp_add_calls);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let fp_calls = Arc::clone(&fp_add_srv);
            tokio::spawn(async move {
                let (first_line, _headers, _body) = read_http_request(&mut stream).await;
                let resp = if first_line.starts_with("POST /ace") {
                    http_json("200 OK", r#"{"error":0,"link":"https://acefile.co/f/112233/ace-ok","msg":"operation success"}"#)
                } else if first_line.starts_with("POST /api/v1/file/add") {
                    fp_calls.fetch_add(1, Ordering::SeqCst);
                    http_json("200 OK", r#"{"status":true,"data":{"_id":"fpNew","name":"x","size":"1"}}"#)
                } else if first_line.starts_with("POST /api/file") {
                    http_json(
                        "200 OK",
                        r#"{"status":"ok","data":{"slug":"gd01","url":"https://gdshare.org/file/gd01"}}"#,
                    )
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_test_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace", base));
    cfg.set_key("FilePress", "fp_key");
    cfg.set_key("FilePressBaseUrl", &base);
    cfg.set_key("GDShareBaseUrl", &base);
    cfg.web_sessions.acefile_cookie = "ps_sess=ACE_OK; ace_csrf=CSRF_ACE".to_string();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let mut skipped = HashSet::new();
    let mut warnings = Vec::new();

    // 1. Episode link resolution reuses pre_filepress_url and produces exact canonical order:
    // Mirror -> Acefile -> FilePress -> GDShare
    let mut ep_links = vec![DownloadLinkItem {
        provider: "Mirror".to_string(),
        url: "https://mirroruploadx.com/f/M1".to_string(),
        raw_url: "https://mirroruploadx.com/f/M1".to_string(),
    }];
    let fp_pre = format!("{}/file/fpReused", base);
    let (new_ep, _, _) = resolve_all_drive_copy_links(
        &clients,
        &mut cfg,
        &hist_path,
        None,
        "https://drive.google.com/file/d/1GDriveMockFileId7766/view",
        "Ep01.mkv",
        1024,
        "Mkv",
        &ep_links,
        DriveCopyLinkOptions {
            include_filepress: true,
            pre_filepress_url: Some(&fp_pre),
        },
        false,
        &mut skipped,
        &mut warnings,
    )
    .await;
    ep_links.extend(new_ep);
    sort_download_links(&mut ep_links);
    let ep_names: Vec<&str> = ep_links.iter().map(|i| i.provider.as_str()).collect();
    assert_eq!(ep_names, vec!["Mirror", "Acefile", "FilePress", "GDShare"]);
    assert_eq!(
        fp_add_calls.load(Ordering::SeqCst),
        0,
        "Episode must reuse pre_filepress_url without calling /api/v1/file/add again"
    );

    // 1b. Episode when Mirror succeeded early (`pre_filepress_url: None`) still calls FilePress /add
    let (new_ep_add, _, _) = resolve_all_drive_copy_links(
        &clients,
        &mut cfg,
        &hist_path,
        None,
        "https://drive.google.com/file/d/1GDriveMockFileId7766/view",
        "Ep01.mp4",
        1024,
        "Mp4",
        &[],
        DriveCopyLinkOptions {
            include_filepress: true,
            pre_filepress_url: None,
        },
        false,
        &mut skipped,
        &mut warnings,
    )
    .await;
    let ep_add_names: Vec<&str> = new_ep_add.iter().map(|i| i.provider.as_str()).collect();
    assert_eq!(ep_add_names, vec!["Acefile", "FilePress", "GDShare"]);
    assert_eq!(fp_add_calls.load(Ordering::SeqCst), 1);

    // 2. Batch link resolution without Mirror produces GoogleDrive -> Acefile -> FilePress -> GDShare
    let mut batch_links = vec![DownloadLinkItem {
        provider: "GoogleDrive".to_string(),
        url: "https://drive.google.com/file/d/1GDriveMockFileId7766/view".to_string(),
        raw_url: "https://drive.google.com/file/d/1GDriveMockFileId7766/view".to_string(),
    }];
    let (new_batch, _, _) = resolve_all_drive_copy_links(
        &clients,
        &mut cfg,
        &hist_path,
        None,
        "https://drive.google.com/file/d/1GDriveMockFileId7766/view",
        "Batch.rar",
        2048,
        "Rar",
        &batch_links,
        DriveCopyLinkOptions {
            include_filepress: true,
            pre_filepress_url: None,
        },
        false,
        &mut skipped,
        &mut warnings,
    )
    .await;
    batch_links.extend(new_batch.clone());
    sort_download_links(&mut batch_links);
    let batch_names: Vec<&str> = batch_links.iter().map(|i| i.provider.as_str()).collect();
    assert_eq!(batch_names, vec!["GoogleDrive", "Acefile", "FilePress", "GDShare"]);

    // 2b. Batch with MirrorUploadX produces Mirror -> Acefile -> FilePress -> GDShare
    let mut batch_mux_links = vec![DownloadLinkItem {
        provider: "Mirror".to_string(),
        url: "https://mirroruploadx.com/f/BATCH1".to_string(),
        raw_url: "https://mirroruploadx.com/f/BATCH1".to_string(),
    }];
    batch_mux_links.extend(new_batch);
    sort_download_links(&mut batch_mux_links);
    let batch_mux_names: Vec<&str> = batch_mux_links.iter().map(|i| i.provider.as_str()).collect();
    assert_eq!(batch_mux_names, vec!["Mirror", "Acefile", "FilePress", "GDShare"]);

    // 2c. Episode/Batch with MirrorUploadX Pixeldrain produces canonical order:
    // Mirror -> Pixeldrain -> Acefile -> FilePress -> GDShare
    let mut px_links = vec![
        DownloadLinkItem {
            provider: "GDShare".to_string(),
            url: "https://gdshare.org/file/g1".to_string(),
            raw_url: "https://gdshare.org/file/g1".to_string(),
        },
        DownloadLinkItem {
            provider: "Acefile".to_string(),
            url: "https://acefile.co/f/a1".to_string(),
            raw_url: "https://acefile.co/f/a1".to_string(),
        },
        DownloadLinkItem {
            provider: "Pixeldrain".to_string(),
            url: "https://ouo.io/px1".to_string(),
            raw_url: "https://pixeldrain.com/u/px1".to_string(),
        },
        DownloadLinkItem {
            provider: "FilePress".to_string(),
            url: "https://filebee.live/file/fp1".to_string(),
            raw_url: "https://filebee.live/file/fp1".to_string(),
        },
        DownloadLinkItem {
            provider: "Mirror".to_string(),
            url: "https://mirroruploadx.com/f/m1".to_string(),
            raw_url: "https://mirroruploadx.com/f/m1".to_string(),
        },
    ];
    sort_download_links(&mut px_links);
    let px_names: Vec<&str> = px_links.iter().map(|i| i.provider.as_str()).collect();
    assert_eq!(
        px_names,
        vec!["Mirror", "Pixeldrain", "Acefile", "FilePress", "GDShare"]
    );

    // 3. Backfill inserts missing Acefile into exact canonical position
    let mut manifest = EpisodeManifest {
        mode: "episode".to_string(),
        generated_at: "2026-12-08 14:00:00".to_string(),
        title: "Test".to_string(),
        streaming_servers: vec![],
        download_links: vec![DownloadGroupEntry {
            resolution: "1080p".to_string(),
            format: "Mkv".to_string(),
            size: "1 KB".to_string(),
            size_bytes: 1024,
            dub: "Sub JP".to_string(),
            sub: "Sub ID".to_string(),
            dub_sub_label: "DubJP".to_string(),
            links: vec![
                DownloadLinkItem {
                    provider: "Mirror".to_string(),
                    url: "https://m".to_string(),
                    raw_url: "https://m".to_string(),
                },
                DownloadLinkItem {
                    provider: "FilePress".to_string(),
                    url: "https://fp".to_string(),
                    raw_url: "https://fp".to_string(),
                },
                DownloadLinkItem {
                    provider: "GDShare".to_string(),
                    url: "https://gds".to_string(),
                    raw_url: "https://gds".to_string(),
                },
            ],
        }],
        warnings: vec![],
    };
    let mut pending = vec![
        PendingDriveCopyItem {
            provider: DriveCopyProvider::Acefile,
            download_group_index: 0,
            file_name: "Ep01.mkv".to_string(),
            file_size: 1024,
            gdrive_url: "https://drive.google.com/file/d/1GDriveMockFileId7766/view".to_string(),
            needs_cookie_update: true,
        },
    ];
    let converted = convert_pending_drive_copies_for_manifest_with_history(
        &clients,
        &cfg,
        &mut manifest,
        &mut pending,
        Some(&hist_path),
    )
    .await;
    assert_eq!(converted, 1);
    assert!(pending.is_empty());
    let sorted_names: Vec<&str> = manifest.download_links[0]
        .links
        .iter()
        .map(|l| l.provider.as_str())
        .collect();
    assert_eq!(sorted_names, vec!["Mirror", "Acefile", "FilePress", "GDShare"]);

    srv.abort();
}

#[tokio::test]
async fn test_ouo_uses_non_browser_api_user_agent_and_retries_dropped_sockets() {
    use jinwoo_uploader::providers::ouo::shorten_url_with_base;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let ouo_calls = Arc::new(AtomicUsize::new(0));
    let ouo_calls_srv = Arc::clone(&ouo_calls);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let ouo_hits = Arc::clone(&ouo_calls_srv);
            tokio::spawn(async move {
                let (first_line, headers, _body) = read_http_request(&mut stream).await;
                if first_line.starts_with("GET /api/ouokey?s=") {
                    let hdr_low = headers.to_ascii_lowercase();
                    assert!(
                        hdr_low.contains("user-agent: jinwoouploader/2.0"),
                        "Ouo.io must send API User-Agent to avoid Cloudflare Mozilla tarpit, got:\n{}",
                        headers
                    );
                    assert!(
                        hdr_low.contains("connection: close"),
                        "Ouo.io must close socket cleanly per attempt to avoid stale anycast pooling:\n{}",
                        headers
                    );
                    assert!(!hdr_low.contains("mozilla/5.0"));
                    let n = ouo_hits.fetch_add(1, Ordering::SeqCst) + 1;
                    if n <= 2 {
                        drop(stream);
                        return;
                    }
                    let body = "https://ouo.io/Fast01";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    )
                    .into_bytes();
                    let _ = stream.write_all(&resp).await;
                    return;
                }
                let _ = stream.write_all(&http_json("404 Not Found", r#"{}"#)).await;
            });
        }
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&settings).unwrap();

    let short = shorten_url_with_base(&clients, &base, "ouokey", "https://gdshare.org/file/YHD6")
        .await
        .unwrap();
    assert_eq!(short, "https://ouo.io/Fast01");
    assert_eq!(ouo_calls.load(Ordering::SeqCst), 3);

    srv.abort();
}

#[tokio::test]
async fn test_paired_mkv_before_mp4_routing_and_download_order() {
    let guard = TempDirGuard::new("jinwoo_paired_routing");
    let hist_path = guard.0.join("history.json");
    let mp4_path = guard.0.join("JinwooStream_Pipe_01_1080p_DubJP_SubID.mp4");
    let mkv_path = guard.0.join("JinwooStream_Pipe_01_1080p_DubJP_MultiSub.mkv");
    std::fs::write(&mp4_path, b"mock-mp4-data-bytes").unwrap();
    std::fs::write(&mkv_path, b"mock-mkv-data-bytes!").unwrap();

    let events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let fp_stream_flags: Arc<Mutex<Vec<bool>>> = Arc::new(Mutex::new(Vec::new()));
    let mirror_seq = Arc::new(AtomicUsize::new(0));

    let ev_srv = Arc::clone(&events);
    let fp_flags_srv = Arc::clone(&fp_stream_flags);
    let mseq_srv = Arc::clone(&mirror_seq);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let ev = Arc::clone(&ev_srv);
            let fp_flags = Arc::clone(&fp_flags_srv);
            let mseq = Arc::clone(&mseq_srv);
            let b = base_srv.clone();
            tokio::spawn(async move {
                let (first_line, _, body) = read_http_request(&mut stream).await;
                let body_str = String::from_utf8_lossy(&body);
                let resp = if first_line.starts_with("POST /api/v1/get_upload_info") {
                    let n = mseq.fetch_add(1, Ordering::SeqCst) + 1;
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"status":1,"message":{{"upload_id":"UP{}","file_upload_url":"{}/api/v1/api_file_upload","default_mirrors":[[{{"byse":true}},{{"vidara":true}},{{"googledrive":true}}]]}}}}"#,
                            n, b
                        ),
                    )
                } else if first_line.starts_with("POST /api/v1/api_file_upload") {
                    if body_str.contains(".mp4") {
                        ev.lock().unwrap().push("mirror_upload:MP4".to_string());
                    } else if body_str.contains(".mkv") {
                        ev.lock().unwrap().push("mirror_upload:MKV".to_string());
                    }
                    http_json("200 OK", r#"{"status":1,"message":"ok"}"#)
                } else if first_line.starts_with("POST /api/v1/finish_upload") {
                    if body_str.contains("UP1") {
                        http_json(
                            "200 OK",
                            &format!(
                                r#"{{"status":1,"message":{{"file_id":"MKVMIR2","full_url":"{}/files/MKVMIR2/Ep01.mkv_links"}}}}"#,
                                b
                            ),
                        )
                    } else {
                        http_json(
                            "200 OK",
                            &format!(
                                r#"{{"status":1,"message":{{"file_id":"MP4MIR1","full_url":"{}/files/MP4MIR1/Ep01.mp4_links"}}}}"#,
                                b
                            ),
                        )
                    }
                } else if first_line.starts_with("GET /files/MP4MIR1/Ep01.mp4_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/MP4MIR1/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/MP4MIR1/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=MP4MIR1", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=MP4MIR1") {
                    let html = r#"<div id="done">1</div><table><tbody>
                        <tr><td data-label="Host"><img alt="ByseSx"/></td><td data-label="File Link"><a href="/getlink/MP4MIR1/1">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                        <tr><td data-label="Host"><img alt="VidaraSo"/></td><td data-label="File Link"><a href="/getlink/MP4MIR1/2">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                        <tr><td data-label="Host"><img alt="GoogleDrive"/></td><td data-label="File Link"><a href="/getlink/MP4MIR1/3">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/MP4MIR1/1") {
                    let html = r#"<div class="highlight"><a href="https://bysewihe.com/e/MP4_BYSE">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/MP4MIR1/2") {
                    let html = r#"<div class="highlight"><a href="https://vidaraa.cc/e/MP4_VID">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/MP4MIR1/3") {
                    let html = r#"<div class="highlight"><a href="https://drive.google.com/file/d/1Mp4PipeDriveId9988/view">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/MKVMIR2/Ep01.mkv_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/MKVMIR2/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/MKVMIR2/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=MKVMIR2", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=MKVMIR2") {
                    let html = r#"<div id="done">1</div><table><tbody>
                        <tr><td data-label="Host"><img alt="ByseSx"/></td><td data-label="File Link"><a href="/getlink/MKVMIR2/1">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                        <tr><td data-label="Host"><img alt="VidaraSo"/></td><td data-label="File Link"><a href="/getlink/MKVMIR2/2">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                        <tr><td data-label="Host"><img alt="GoogleDrive"/></td><td data-label="File Link"><a href="/getlink/MKVMIR2/3">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/MKVMIR2/1") {
                    let html = r#"<div class="highlight"><a href="https://bysewihe.com/e/MKV_BYSE">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/MKVMIR2/2") {
                    let html = r#"<div class="highlight"><a href="https://vidaraa.cc/e/MKV_VID">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/MKVMIR2/3") {
                    let html = r#"<div class="highlight"><a href="https://drive.google.com/file/d/1MkvPipeDriveId9988/view">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("POST /api/v1/file/add") {
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    fp_flags.lock().unwrap().push(v["isAutoUploadToStream"].as_bool().unwrap_or(true));
                    let gid = v["id"].as_str().unwrap_or("");
                    if gid == "1Mp4PipeDriveId9988" {
                        ev.lock().unwrap().push("filepress_add:MP4".to_string());
                        http_json("200 OK", r#"{"status":true,"data":{"_id":"fpMp4Pipe","name":"JinwooStream_Pipe_01_1080p_DubJP_SubID.mp4","size":"19"}}"#)
                    } else {
                        ev.lock().unwrap().push("filepress_add:MKV".to_string());
                        http_json("200 OK", r#"{"status":true,"data":{"_id":"fpMkvPipe","name":"JinwooStream_Pipe_01_1080p_DubJP_MultiSub.mkv","size":"20"}}"#)
                    }
                } else if first_line.starts_with("POST /ace") {
                    http_json("200 OK", r#"{"error":0,"link":"https://acefile.co/f/pipe01/ok"}"#)
                } else if first_line.starts_with("POST /api/file") {
                    http_json("200 OK", r#"{"status":"ok","data":{"slug":"pipe01","url":"https://gdshare.org/file/pipe01"}}"#)
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_test_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.upload_settings.mirrored_poll_interval_secs = 5;
    cfg.set_key("Mirrored.to", "mir_key");
    cfg.set_key("MirroredBaseUrl", &base);
    cfg.set_key("FilePress", "fp_key");
    cfg.set_key("FilePressBaseUrl", &base);
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace", base));
    cfg.set_key("GDShareBaseUrl", &base);
    cfg.web_sessions.acefile_cookie = "ps_sess=ACE; ace_csrf=CSRF".to_string();

    let job = EpisodeJobInput {
        mp4_path: Some(mp4_path),
        mkv_path: Some(mkv_path),
        title_override: None,
        allow_interactive_fallback: false,
    };

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let res = run_episode_workflow_interactive_with_clients(&clients, &mut cfg, job, &hist_path)
        .await
        .unwrap();

    // 1. Execution order is cleanly MKV -> MP4
    {
        let evs = events.lock().unwrap();
        let pos_mkv_mir = evs.iter().position(|e| e == "mirror_upload:MKV").unwrap();
        let pos_mkv_fp = evs.iter().position(|e| e == "filepress_add:MKV").unwrap();
        let pos_mp4_mir = evs.iter().position(|e| e == "mirror_upload:MP4").unwrap();
        assert!(pos_mkv_mir < pos_mkv_fp && pos_mkv_fp < pos_mp4_mir, "Unexpected order: {:?}", *evs);
    }

    // 2. FilePress is strictly used for Download Links (isAutoUploadToStream=false), never streaming
    {
        let flags = fp_stream_flags.lock().unwrap();
        assert_eq!(*flags, vec![false, false]);
    }

    // 3. Fallback Mirrored.to mode uses Legacy 3-Server layout: Server 1 (byse MP4) & Server 2 (vidara MKV)
    assert_eq!(res.manifest.streaming_servers.len(), 2);
    assert_eq!(res.manifest.streaming_servers[0].server, "Server 1");
    assert_eq!(res.manifest.streaming_servers[0].provider, "byse");
    assert_eq!(res.manifest.streaming_servers[0].url, "https://bysewihe.com/e/MP4_BYSE");
    assert_eq!(res.manifest.streaming_servers[1].server, "Server 2");
    assert_eq!(res.manifest.streaming_servers[1].provider, "vidara");
    assert_eq!(res.manifest.streaming_servers[1].url, "https://vidaraa.cc/e/MKV_VID");

    assert_eq!(res.manifest.download_links.len(), 2);
    assert_eq!(res.manifest.download_links[0].format, "Mkv");
    assert_eq!(res.manifest.download_links[1].format, "Mp4");
    for grp in &res.manifest.download_links {
        let names: Vec<&str> = grp.links.iter().map(|l| l.provider.as_str()).collect();
        assert_eq!(names, vec!["Mirror", "Acefile", "FilePress", "GDShare"]);
    }

    srv.abort();
}

#[tokio::test]
async fn test_mirroruploadx_resumable_polling_rescue_6_server_episode_and_failover() {
    // 1. Verify provider_slugs_for_role enforces Mirrored.to <= 1 GiB and ZincDrive <= 4 GiB Batch
    let slugs_mp4_small = provider_slugs_for_role(MuxRole::Mp4, 400 * 1024 * 1024);
    assert!(slugs_mp4_small.contains(&"mirroredto"));
    assert!(slugs_mp4_small.contains(&"byse-sx"));
    assert!(slugs_mp4_small.contains(&"vidara"));
    assert!(slugs_mp4_small.contains(&"streamorigin"));
    assert!(slugs_mp4_small.contains(&"earnvids"));
    assert!(slugs_mp4_small.contains(&"voe-sx"));
    assert!(!slugs_mp4_small.contains(&"uqload"));
    assert!(slugs_mp4_small.contains(&"google-drive"));
    // Primary keeps dropcube, filester, megaup
    assert!(slugs_mp4_small.contains(&"dropcube"));
    assert!(slugs_mp4_small.contains(&"filester"));
    assert!(slugs_mp4_small.contains(&"megaup"));

    // Backup omits dropcube, filester, megaup while preserving active hosts
    let slugs_mp4_backup = provider_slugs_for_account(MuxRole::Mp4, 400 * 1024 * 1024, true);
    assert!(slugs_mp4_backup.contains(&"byse-sx"));
    assert!(slugs_mp4_backup.contains(&"vidara"));
    assert!(slugs_mp4_backup.contains(&"mirroredto"));
    assert!(!slugs_mp4_backup.contains(&"dropcube"));
    assert!(!slugs_mp4_backup.contains(&"filester"));
    assert!(!slugs_mp4_backup.contains(&"megaup"));

    let slugs_mp4_large = provider_slugs_for_role(MuxRole::Mp4, 2 * 1024 * 1024 * 1024);
    assert!(!slugs_mp4_large.contains(&"mirroredto"));
    assert!(slugs_mp4_large.contains(&"byse-sx"));

    let slugs_batch_2gb = provider_slugs_for_role(MuxRole::Batch, 2 * 1024 * 1024 * 1024);
    assert!(!slugs_batch_2gb.contains(&"mirroredto"));
    assert!(slugs_batch_2gb.contains(&"google-drive"));
    assert!(slugs_batch_2gb.contains(&"zincdrive"));

    let slugs_batch_4_5gb = provider_slugs_for_role(MuxRole::Batch, 4_800_000_000);
    assert!(!slugs_batch_4_5gb.contains(&"zincdrive"));
    assert!(slugs_batch_4_5gb.contains(&"google-drive"));

    // 2. Full E2E MUX episode workflow (Servers 1,2,4,5,6 + Mirrored.to Vidara rescue + Download order) + Batch MUX + Outage Failover
    let guard = TempDirGuard::new("jinwoo_mux_e2e");
    let hist_path = guard.0.join("history.json");
    let uid_tag = uuid::Uuid::new_v4().simple().to_string();
    let mp4_path = guard.0.join(format!("JinwooStream_MUXE2E_{}_01_1080p_DubJP_SubID.mp4", uid_tag));
    let mkv_path = guard.0.join(format!("JinwooStream_MUXE2E_{}_01_1080p_DubJP_MultiSub.mkv", uid_tag));
    let rar_path = guard.0.join(format!("JinwooStream_MUXE2E_{}_01-06_1080p_Mkv.rar", uid_tag));
    std::fs::write(&mp4_path, b"mux-mp4-chunked-18b").unwrap();
    std::fs::write(&mkv_path, b"mux-mkv-chunked-19by").unwrap();
    std::fs::write(&rar_path, b"mux-rar-chunked-17b").unwrap();

    let mux_sess_seq = Arc::new(AtomicUsize::new(0));
    let mux_poll_mp4 = Arc::new(AtomicUsize::new(0));
    let mux_events: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let backup_slugs_seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let failover_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sess_seq_srv = Arc::clone(&mux_sess_seq);
    let poll_mp4_srv = Arc::clone(&mux_poll_mp4);
    let mux_ev_srv = Arc::clone(&mux_events);
    let backup_slugs_srv = Arc::clone(&backup_slugs_seen);
    let failover_srv = Arc::clone(&failover_mode);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let seq_s = Arc::clone(&sess_seq_srv);
            let p_mp4 = Arc::clone(&poll_mp4_srv);
            let m_ev = Arc::clone(&mux_ev_srv);
            let b_slugs = Arc::clone(&backup_slugs_srv);
            let fo = Arc::clone(&failover_srv);
            let b = base_srv.clone();
            tokio::spawn(async move {
                let (first_line, headers, body) = read_http_request(&mut stream).await;
                let hdr_low = headers.to_ascii_lowercase();
                let body_str = String::from_utf8_lossy(&body);
                let resp = if first_line.starts_with("POST /api/v1/upload-sessions") && !first_line.contains("/complete") && !first_line.contains("/chunks") {
                    if fo.load(Ordering::SeqCst) && !hdr_low.contains("x-api-key: mux_backup_test") {
                        http_json(
                            "409 Conflict",
                            r#"{"success":false,"error":{"code":"QUOTA_EXCEEDED","message":"Daily 100/100 exhausted","retryable":false}}"#,
                        )
                    } else {
                        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        if hdr_low.contains("x-api-key: mux_backup_test") {
                            let list: Vec<String> = v["distribution"]["providerSlugs"]
                                .as_array()
                                .unwrap()
                                .iter()
                                .filter_map(|x| x.as_str().map(str::to_string))
                                .collect();
                            *b_slugs.lock().unwrap() = list;
                        }
                        let fname = v["filename"].as_str().unwrap_or("");
                        let size_bytes = v["sizeBytes"].as_u64().unwrap_or(0);
                        let _n = seq_s.fetch_add(1, Ordering::SeqCst) + 1;
                        let sid = if fname.ends_with(".mp4") {
                            m_ev.lock().unwrap().push("mux_upload:MP4".to_string());
                            "sess_mp4"
                        } else if fname.ends_with(".mkv") {
                            m_ev.lock().unwrap().push("mux_upload:MKV".to_string());
                            "sess_mkv"
                        } else {
                            m_ev.lock().unwrap().push("mux_upload:BATCH".to_string());
                            "sess_batch"
                        };
                        http_json(
                            "201 Created",
                            &format!(
                                r#"{{"success":true,"data":{{"sessionId":"{}","chunkSize":8,"uploadedBytes":0,"declaredSize":{},"status":"uploading"}}}}"#,
                                sid, size_bytes
                            ),
                        )
                    }
                } else if first_line.starts_with("PATCH /api/v1/upload-sessions/") && first_line.contains("/chunks") {
                    let offset: u64 = headers
                        .lines()
                        .find_map(|l| {
                            let low = l.to_ascii_lowercase();
                            low.strip_prefix("upload-offset:").and_then(|v| v.trim().parse().ok())
                        })
                        .unwrap_or(0);
                    let new_off = offset + body.len() as u64;
                    let sid = if first_line.contains("sess_mp4") {
                        "sess_mp4"
                    } else if first_line.contains("sess_mkv") {
                        "sess_mkv"
                    } else {
                        "sess_batch"
                    };
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"sessionId":"{}","uploadedBytes":{},"status":"uploading"}}}}"#,
                            sid, new_off
                        ),
                    )
                } else if first_line.starts_with("POST /api/v1/upload-sessions/") && first_line.contains("/complete") {
                    let (fid, jid, slug) = if first_line.contains("sess_mp4") {
                        ("file_mp4", "job_mp4", "SH_MP4")
                    } else if first_line.contains("sess_mkv") {
                        ("file_mkv", "job_mkv", "SH_MKV")
                    } else {
                        ("file_batch", "job_batch", "SH_BATCH")
                    };
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"fileId":"{}","status":"completed","distribution":{{"started":true,"uploadJobId":"{}","shareSlug":"{}"}}}}}}"#,
                            fid, jid, slug
                        ),
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/job_mp4") {
                    let hit = p_mp4.fetch_add(1, Ordering::SeqCst) + 1;
                    if hit == 1 {
                        // Transient 503 outage during poll must recover seamlessly
                        http_json("503 Service Unavailable", r#"{"success":false,"error":{"code":"TEMP_UNAVAILABLE","message":"busy","retryable":true}}"#)
                    } else {
                        http_json(
                            "200 OK",
                            &format!(
                                r#"{{"success":true,"data":{{"uploadJobId":"job_mp4","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/MUXMP4","tasks":[
                                    {{"providerSlug":"byse","status":"succeeded","mirrorUrl":"https://byse.sx/d/MUXBYSE1"}},
                                    {{"providerSlug":"vidara","status":"failed","errorCode":"UPLOAD_UNCONFIRMED"}},
                                    {{"providerSlug":"mirroredto","status":"succeeded","mirrorUrl":"{}/files/RESCUEMP4/Ep01.mp4_links"}},
                                    {{"providerSlug":"streamorigin","status":"succeeded","mirrorUrl":"https://embedorigin.cc/e/MUXSOMP4"}},
                                    {{"providerSlug":"earnvids","status":"succeeded","mirrorUrl":"https://earnvids.com/EVMP4"}},
                                    {{"providerSlug":"voe","status":"succeeded","mirrorUrl":"https://voe.sx/VOEMP4"}},
                                    {{"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1MuxMp4DriveId/view"}}
                                ]}}}}"#,
                                b
                            ),
                        )
                    }
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/job_mkv") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"uploadJobId":"job_mkv","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/MUXMKV","tasks":[
                            {"providerSlug":"vidara","status":"succeeded","mirrorUrl":"https://vidara.so/e/MUXVIDMKV"},
                            {"providerSlug":"streamorigin","status":"succeeded","mirrorUrl":"https://embedorigin.cc/e/MUXSOMKV"},
                            {"providerSlug":"byse","status":"succeeded","mirrorUrl":"https://byse.sx/d/MUXBYSEMKV"},
                            {"providerSlug":"earnvids","status":"succeeded","mirrorUrl":"https://earnvids.com/EVMKV"},
                            {"providerSlug":"voe","status":"succeeded","mirrorUrl":"https://voe.sx/VOEMKV"},
                            {"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1MuxMkvDriveId/view"}
                        ]}}"#,
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/job_batch") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"uploadJobId":"job_batch","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/MUXBATCH","tasks":[
                            {"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1MuxBatchDriveId/view"},
                            {"providerSlug":"zincdrive","status":"succeeded","mirrorUrl":"https://zincdrive.com/f/ZD1"}
                        ]}}"#,
                    )
                } else if first_line.starts_with("GET /files/RESCUEMP4/Ep01.mp4_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/RESCUEMP4/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/RESCUEMP4/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=RESCUEMP4", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=RESCUEMP4") {
                    let html = r#"<div id="done">1</div><table><tbody>
                        <tr><td data-label="Host"><img alt="VidaraSo"/></td><td data-label="File Link"><a href="/getlink/RESCUEMP4/1">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/RESCUEMP4/1") {
                    let html = r#"<div class="highlight"><a href="https://vidaraa.cc/e/RESCUED_VID_MP4">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("POST /api/v1/get_upload_info") {
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"status":1,"message":{{"upload_id":"MIR_FO","file_upload_url":"{}/api/v1/api_file_upload","default_mirrors":[[{{"byse":true}},{{"vidara":true}},{{"googledrive":true}}]]}}}}"#,
                            b
                        ),
                    )
                } else if first_line.starts_with("POST /api/v1/api_file_upload") {
                    http_json("200 OK", r#"{"status":1,"message":"ok"}"#)
                } else if first_line.starts_with("POST /api/v1/finish_upload") {
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"status":1,"message":{{"file_id":"FO_MIR1","full_url":"{}/files/FO_MIR1/Ep01.mp4_links"}}}}"#,
                            b
                        ),
                    )
                } else if first_line.starts_with("GET /files/FO_MIR1/Ep01.mp4_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/FO_MIR1/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/FO_MIR1/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=FO_MIR1", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=FO_MIR1") {
                    let html = r#"<div id="done">1</div><table><tbody>
                        <tr><td data-label="Host"><img alt="ByseSx"/></td><td data-label="File Link"><a href="/getlink/FO_MIR1/1">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                        <tr><td data-label="Host"><img alt="GoogleDrive"/></td><td data-label="File Link"><a href="/getlink/FO_MIR1/2">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/FO_MIR1/1") {
                    let html = r#"<div class="highlight"><a href="https://bysewihe.com/e/FO_BYSE">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/FO_MIR1/2") {
                    let html = r#"<div class="highlight"><a href="https://drive.google.com/file/d/1FoDriveId/view">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("POST /api/v1/file/add") {
                    let _ = body_str;
                    http_json("200 OK", r#"{"status":true,"data":{"_id":"fpMux01","name":"mux","size":"18"}}"#)
                } else if first_line.starts_with("POST /ace") {
                    http_json("200 OK", r#"{"error":0,"link":"https://acefile.co/f/mux01/ok"}"#)
                } else if first_line.starts_with("POST /api/file") {
                    http_json("200 OK", r#"{"status":"ok","data":{"slug":"muxgd","url":"https://gdshare.org/file/muxgd"}}"#)
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_test_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.upload_settings.mux_poll_interval_secs = 2;
    cfg.upload_settings.mux_poll_timeout_secs = 45;
    cfg.upload_settings.mirrored_poll_interval_secs = 2;
    cfg.set_key("MirrorUploadX", "mux_primary_test");
    cfg.set_key("MirrorUploadXApiBase", &base);
    cfg.set_key("Mirrored.to", "mir_key");
    cfg.set_key("MirroredBaseUrl", &base);
    cfg.set_key("FilePress", "fp_key");
    cfg.set_key("FilePressBaseUrl", &base);
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace", base));
    cfg.set_key("GDShareBaseUrl", &base);
    cfg.web_sessions.acefile_cookie = "ps_sess=ACE; ace_csrf=CSRF".to_string();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();

    // A. Full Episode Workflow in MirrorUploadX Mode (Servers 1,2 MP4 + Servers 4,5,6 MKV + Vidara rescue via Mirrored.to)
    // Verify opaque MirrorUploadX slug URLs never overwrite parsed anime title or format
    let hundred_path = Path::new("Anime").join("JinwooStream_HUNDRED_07-12_1080p_DubJP_SubID_Mp4.rar");
    let meta_opaque_slug = parse_media_meta_with_folder_context(
        &hundred_path,
        Some("https://mirroruploadx.com/f/uqzsnt3qp968"),
    );
    assert_eq!(meta_opaque_slug.clean_title, "JinwooStream_HUNDRED_07-12");
    assert_eq!(meta_opaque_slug.format, "Mp4");

    let job = EpisodeJobInput {
        mp4_path: Some(mp4_path.clone()),
        mkv_path: Some(mkv_path),
        title_override: None,
        allow_interactive_fallback: false,
    };
    let res = run_episode_workflow_interactive_with_clients(&clients, &mut cfg, job, &hist_path)
        .await
        .unwrap();

    // Verify MKV executes BEFORE MP4 in MirrorUploadX mode
    {
        let evs = mux_events.lock().unwrap();
        let pos_mkv = evs.iter().position(|e| e == "mux_upload:MKV").unwrap();
        let pos_mp4 = evs.iter().position(|e| e == "mux_upload:MP4").unwrap();
        assert!(pos_mkv < pos_mp4, "Expected MKV before MP4 in MUX flow, got: {:?}", *evs);
    }

    let expected_title = format!("JinwooStream_MUXE2E_{}_01", uid_tag);
    assert_eq!(res.manifest.title, expected_title);
    let stem = res.manifest.suggested_file_stem();
    assert!(
        stem.starts_with(&format!("{}_", expected_title)),
        "JSON filename stem must start with real episode title, got: {}",
        stem
    );
    assert!(!stem.contains("MUXMP4"));

    // MP4 gets Server 1 (byse) & Server 2 (vidara rescued via Mirrored.to!); MKV gets Server 4 (byse), Server 5 (streamorigin), Server 6 (vidara)
    assert_eq!(res.manifest.streaming_servers.len(), 5);
    assert_eq!(res.manifest.streaming_servers[0].server, "Server 1");
    assert_eq!(res.manifest.streaming_servers[0].provider, "byse");
    assert_eq!(res.manifest.streaming_servers[0].url, "https://byselapuix.com/e/MUXBYSE1");
    assert_eq!(res.manifest.streaming_servers[1].server, "Server 2");
    assert_eq!(res.manifest.streaming_servers[1].provider, "vidara");
    assert_eq!(res.manifest.streaming_servers[1].url, "https://vidaraa.cc/e/RESCUED_VID_MP4");
    assert_eq!(res.manifest.streaming_servers[2].server, "Server 4");
    assert_eq!(res.manifest.streaming_servers[2].provider, "byse");
    assert_eq!(res.manifest.streaming_servers[2].url, "https://byselapuix.com/e/MUXBYSEMKV");
    assert_eq!(res.manifest.streaming_servers[3].server, "Server 5");
    assert_eq!(res.manifest.streaming_servers[3].provider, "streamorigin");
    assert_eq!(res.manifest.streaming_servers[3].url, "https://embedorigin.cc/e/MUXSOMKV");
    assert_eq!(res.manifest.streaming_servers[4].server, "Server 6");
    assert_eq!(res.manifest.streaming_servers[4].provider, "vidara");
    assert_eq!(res.manifest.streaming_servers[4].url, "https://vidara.so/e/MUXVIDMKV");

    assert_eq!(res.manifest.download_links.len(), 2);
    assert_eq!(res.manifest.download_links[0].format, "Mkv");
    assert_eq!(res.manifest.download_links[1].format, "Mp4");
    for grp in &res.manifest.download_links {
        let names: Vec<&str> = grp.links.iter().map(|l| l.provider.as_str()).collect();
        assert_eq!(names, vec!["Mirror", "Acefile", "FilePress", "GDShare"]);
        assert!(grp.links[0].url.starts_with("https://mirroruploadx.com/f/MUX"));
    }

    // B. Batch MirrorUploadX upload extracts GoogleDrive & share_url cleanly
    let rar_size = rar_path.metadata().unwrap().len();
    let batch_res = upload_and_mirror_with_base(
        &clients,
        &base,
        "mux_primary_test",
        &cfg.upload_settings,
        &rar_path,
        rar_path.file_name().unwrap().to_str().unwrap(),
        rar_size,
        MuxRole::Batch,
        &provider_slugs_for_role(MuxRole::Batch, rar_size),
        None,
    )
    .await
    .unwrap();
    assert_eq!(batch_res.share_url, "https://mirroruploadx.com/f/MUXBATCH");
    assert_eq!(
        batch_res.hosts.get("googledrive").and_then(|e| e.direct_or_fetch_url.as_deref()),
        Some("https://drive.google.com/file/d/1MuxBatchDriveId/view")
    );

    // C. Quota Exhausted on primary rotates to MirrorUploadXBackup (without dropcube/filester/megaup),
    //    and if backup is absent/exhausted triggers automatic Mirrored.to Legacy 3-Server Failover Mode
    failover_mode.store(true, Ordering::SeqCst);
    cfg.set_key("MirrorUploadXBackup", "mux_backup_test");
    let mp4_size = mp4_path.metadata().unwrap().len();
    let backup_ok = upload_and_mirror(
        &clients,
        &cfg,
        &mp4_path,
        "backup_probe.mp4",
        mp4_size,
        MuxRole::Mp4,
        None,
    )
    .await
    .unwrap();
    assert_eq!(backup_ok.share_url, "https://mirroruploadx.com/f/MUXMP4");
    {
        let seen = backup_slugs_seen.lock().unwrap();
        assert!(seen.contains(&"byse-sx".to_string()));
        assert!(!seen.contains(&"dropcube".to_string()));
        assert!(!seen.contains(&"filester".to_string()));
        assert!(!seen.contains(&"megaup".to_string()));
    }
    cfg.api_keys.remove("MirrorUploadXBackup");

    let fo_err_probe = upload_and_mirror_with_base(
        &clients,
        &base,
        "mux_primary_test",
        &cfg.upload_settings,
        &mp4_path,
        "probe.mp4",
        18,
        MuxRole::Mp4,
        &["byse"],
        None,
    )
    .await
    .unwrap_err();
    assert!(is_mux_failover_error(&fo_err_probe));

    let fo_job = EpisodeJobInput {
        mp4_path: Some(mp4_path),
        mkv_path: None,
        title_override: Some("MuxFailoverTest".to_string()),
        allow_interactive_fallback: false,
    };
    let fo_res = run_episode_workflow_interactive_with_clients(&clients, &mut cfg, fo_job, &hist_path)
        .await
        .unwrap();
    assert_eq!(fo_res.manifest.streaming_servers.len(), 1);
    assert_eq!(fo_res.manifest.streaming_servers[0].server, "Server 1");
    assert_eq!(fo_res.manifest.streaming_servers[0].url, "https://bysewihe.com/e/FO_BYSE");
    assert!(fo_res.manifest.warnings.iter().any(|w| w.contains("MirrorUploadX") && w.contains("Mirrored.to")));

    srv.abort();
}

#[tokio::test]
async fn test_mkv_vidara_unavailable_and_single_post_no_reupload_after_payload() {
    use indicatif::ProgressBar;
    use jinwoo_uploader::providers::byse::upload_byse_with_base;

    let guard = TempDirGuard::new("jinwoo_mux_vidara_fail_and_no_reupload");
    let mkv_path = guard.0.join("JinwooStream_PSYCHOJO_11_1080p_DubJP_MultiSub.mkv");
    std::fs::write(&mkv_path, vec![0x33u8; 64]).unwrap();
    let big_file = guard.0.join("payload_1mib.mp4");
    std::fs::write(&big_file, vec![0x7Au8; 1024 * 1024 + 4096]).unwrap();
    let hist_path = guard.0.join("hist.json");

    let gdrive_or_direct_hits = Arc::new(AtomicUsize::new(0));
    let byse_direct_hits = Arc::new(AtomicUsize::new(0));
    let g_hits = Arc::clone(&gdrive_or_direct_hits);
    let b_hits = Arc::clone(&byse_direct_hits);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let b = base_srv.clone();
            let gh = Arc::clone(&g_hits);
            let bh = Arc::clone(&b_hits);
            tokio::spawn(async move {
                let (first_line, _, _) = read_http_request(&mut stream).await;
                let resp = if first_line.starts_with("POST /api/v1/upload-sessions") && !first_line.contains("/complete") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"sessionId":"s_mkv_unavail","chunkSize":5242880,"uploadedBytes":0,"maxChunksAhead":0,"receivedAhead":[],"status":"open"}}"#,
                    )
                } else if first_line.starts_with("PATCH /api/v1/upload-sessions/s_mkv_unavail/chunks") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"sessionId":"s_mkv_unavail","uploadedBytes":64,"fileId":"f_mkv_u","status":"completed","distribution":{"started":true,"uploadJobId":"j_mkv_u","shareSlug":"MKVU"}}}"#,
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/j_mkv_u") {
                    // Vidara failed with "provider_unavailable" + Mirrored.to ALSO failed Vidara,
                    // while streamorigin, byse, earnvids & google-drive all succeeded.
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"uploadJobId":"j_mkv_u","status":"partially_completed","terminal":false,"shareUrl":"https://mirroruploadx.com/f/MKVU","tasks":[
                                {{"providerSlug":"vidara","status":"provider_unavailable","errorCode":"PROVIDER_UNAVAILABLE"}},
                                {{"providerSlug":"streamorigin","status":"succeeded","mirrorUrl":"https://embedorigin.cc/e/SO_OK"}},
                                {{"providerSlug":"byse-sx","status":"succeeded","mirrorUrl":"https://byse.sx/d/BYSE_OK"}},
                                {{"providerSlug":"earnvids","status":"succeeded","mirrorUrl":"https://morencius.com/file/EV_OK"}},
                                {{"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1MuxMkvOkId/view"}},
                                {{"providerSlug":"mirroredto","status":"succeeded","mirrorUrl":"{}/files/MIRFAIL/ep.mkv_links"}},
                                {{"providerSlug":"freedl","status":"queued"}}
                            ]}}}}"#,
                            b
                        ),
                    )
                } else if first_line.starts_with("GET /files/MIRFAIL/ep.mkv_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/MIRFAIL/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/MIRFAIL/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=MIRFAIL", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=MIRFAIL") {
                    let html = r#"<div id="done">1</div><table><tbody>
                        <tr><td data-label="Host"><img alt="VidaraSo"/></td><td data-label="File Link"></td><td data-label="Upload Status"><span class="id_Failed">Failed</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("POST /api/v1/file/add") {
                    http_json("200 OK", r#"{"status":true,"data":{"_id":"fpU1","name":"mkv","size":"64"}}"#)
                } else if first_line.starts_with("POST /ace") {
                    http_json("200 OK", r#"{"error":0,"link":"https://acefile.co/f/u1/ok"}"#)
                } else if first_line.starts_with("POST /api/file") {
                    http_json("200 OK", r#"{"status":"ok","data":{"slug":"gdu1","url":"https://gdshare.org/file/gdu1"}}"#)
                } else if first_line.starts_with("POST /uploads") {
                    http_json(
                        "201 Created",
                        &format!(
                            r#"{{"data":{{"id":"byse_reup_1","part_size":2097152,"parts":1,"parts_at_once":1,"part_url":"{}/byse_fail_after_100?n={{n}}","state_url":"{}/byse_fail_state"}}}}"#,
                            b, b
                        ),
                    )
                } else if first_line.starts_with("POST /byse_fail_after_100") {
                    bh.fetch_add(1, Ordering::SeqCst);
                    http_json("500 Internal Server Error", r#"{"error":{"code":"internal","message":"post-100-fail"}}"#)
                } else {
                    gh.fetch_add(1, Ordering::SeqCst);
                    http_json("500 Internal Server Error", r#"{"unexpected":true}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_test_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.upload_settings.mux_poll_interval_secs = 1;
    cfg.upload_settings.mux_poll_timeout_secs = 2;
    cfg.upload_settings.mirrored_poll_interval_secs = 1;
    cfg.set_key("MirrorUploadX", "mux_primary_test");
    cfg.set_key("MirrorUploadXApiBase", &base);
    cfg.set_key("Mirrored.to", "mir_key");
    cfg.set_key("MirroredBaseUrl", &base);
    cfg.set_key("FilePress", "fp_key");
    cfg.set_key("FilePressBaseUrl", &base);
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace", base));
    cfg.set_key("GDShareBaseUrl", &base);
    cfg.web_sessions.acefile_cookie = "ps_sess=ACE; ace_csrf=CSRF".to_string();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let job = EpisodeJobInput {
        mp4_path: None,
        mkv_path: Some(mkv_path),
        title_override: Some("VidaraUnavailableMkvTest".to_string()),
        allow_interactive_fallback: false,
    };
    let res = run_episode_workflow_interactive_with_clients(&clients, &mut cfg, job, &hist_path)
        .await
        .unwrap();

    // Zero fallback calls to GoogleDrive / direct uploads because MUX succeeded with 3 MKV streams + GDrive
    assert_eq!(gdrive_or_direct_hits.load(Ordering::SeqCst), 0);
    assert_eq!(res.manifest.streaming_servers.len(), 3);
    assert_eq!(res.manifest.streaming_servers[0].provider, "byse");
    assert_eq!(res.manifest.streaming_servers[1].provider, "streamorigin");
    assert_eq!(res.manifest.streaming_servers[2].provider, "earnvids");
    assert_eq!(res.manifest.streaming_servers[2].url, "https://morencius.com/embed/EV_OK");

    // Verify single-POST direct upload (>1 MiB) does NOT re-upload from 0% when server errors after 100% sent
    let mut direct_settings = UploadSettings::default();
    direct_settings.force_ipv4 = false;
    direct_settings.max_retries_per_chunk = 5;
    let pb = ProgressBar::hidden();
    let big_size = big_file.metadata().unwrap().len();
    pb.set_length(big_size);
    let err = upload_byse_with_base(
        &clients,
        &base,
        "byse_reup",
        &EmbedDomains::default(),
        &direct_settings,
        &big_file,
        "payload_1mib.mp4",
        big_size,
        Some(&pb),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("500"));
    assert_eq!(
        byse_direct_hits.load(Ordering::SeqCst),
        1,
        "Must NOT re-upload 100%-sent direct upload multiple times"
    );

    srv.abort();
}

#[tokio::test]
async fn test_dynamic_mux_backup_keys_interactive_failover_add_and_mirrored_validation() {
    let guard = TempDirGuard::new("jinwoo_mux_dynamic_keys");
    let cfg_path = guard.0.join("config.json");
    let ep_path = guard.0.join("JinwooStream_DYN_01_1080p_DubJP_MultiSub.mkv");
    std::fs::write(&ep_path, b"dynamic-mux-key-19b").unwrap();
    let ep_size = ep_path.metadata().unwrap().len();

    // 1. Verify dynamic key discovery preserves primary -> backup -> natural sorted extras (excluding ApiBase)
    let mut cfg_disc = AppConfig::default();
    cfg_disc.set_key("MirrorUploadX", "mux_key_1");
    cfg_disc.set_key("MirrorUploadXApiBase", "https://api.mirroruploadx.com");
    cfg_disc.set_key("MirrorUploadXBackup", "mux_key_2");
    cfg_disc.set_key("MirrorUploaderXBackup_10", "mux_key_10");
    cfg_disc.set_key("MirrorUploaderXBackup_3", "mux_key_3");
    cfg_disc.set_key("MirrorUploadXBackup_2", "mux_key_2b");
    cfg_disc.set_key("FilePress", "fp_not_mux");
    let entries = derive_mux_key_entries(&cfg_disc);
    let ordered: Vec<(&str, &str, bool)> = entries
        .iter()
        .map(|e| (e.name.as_str(), e.api_key.as_str(), e.is_backup))
        .collect();
    assert_eq!(
        ordered,
        vec![
            ("MirrorUploadX", "mux_key_1", false),
            ("MirrorUploadXBackup", "mux_key_2", true),
            ("MirrorUploadXBackup_2", "mux_key_2b", true),
            ("MirrorUploaderXBackup_3", "mux_key_3", true),
            ("MirrorUploaderXBackup_10", "mux_key_10", true),
        ]
    );

    // 2. Mock server: mux_key_1 & mux_key_2 hit 409 QUOTA_EXCEEDED; mux_new_key_3 succeeds
    let seen_keys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let seen_keys_srv = Arc::clone(&seen_keys);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let sk = Arc::clone(&seen_keys_srv);
            tokio::spawn(async move {
                let (first_line, headers, body) = read_http_request(&mut stream).await;
                let key_hdr = headers
                    .lines()
                    .find_map(|l| {
                        let low = l.to_ascii_lowercase();
                        low.strip_prefix("x-api-key:").map(|v| v.trim().to_string())
                    })
                    .unwrap_or_default();
                let resp = if first_line.starts_with("POST /api/v1/upload-sessions")
                    && !first_line.contains("/chunks")
                    && !first_line.contains("/complete")
                {
                    sk.lock().unwrap().push(key_hdr.clone());
                    if key_hdr == "mux_key_1" || key_hdr == "mux_key_2" {
                        http_json(
                            "409 Conflict",
                            r#"{"success":false,"error":{"code":"QUOTA_EXCEEDED","message":"Daily limit reached","retryable":false}}"#,
                        )
                    } else if key_hdr == "mux_new_key_3" {
                        let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                        let sz = v["sizeBytes"].as_u64().unwrap_or(0);
                        http_json(
                            "201 Created",
                            &format!(
                                r#"{{"success":true,"data":{{"sessionId":"sess_dyn3","chunkSize":1024,"uploadedBytes":0,"declaredSize":{},"status":"uploading"}}}}"#,
                                sz
                            ),
                        )
                    } else {
                        http_json(
                            "401 Unauthorized",
                            r#"{"success":false,"error":{"code":"INVALID_API_KEY","message":"bad key","retryable":false}}"#,
                        )
                    }
                } else if first_line.starts_with("PATCH /api/v1/upload-sessions/sess_dyn3/chunks") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"sessionId":"sess_dyn3","uploadedBytes":19,"status":"uploading"}}"#,
                    )
                } else if first_line.starts_with("POST /api/v1/upload-sessions/sess_dyn3/complete") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"fileId":"f_dyn3","status":"completed","distribution":{"started":true,"uploadJobId":"job_dyn3","shareSlug":"DYN3"}}}"#,
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/job_dyn3") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"uploadJobId":"job_dyn3","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/DYN3","tasks":[
                            {"providerSlug":"vidara","status":"succeeded","mirrorUrl":"https://vidara.so/e/DYNVID"},
                            {"providerSlug":"streamorigin","status":"succeeded","mirrorUrl":"https://embedorigin.cc/e/DYNSO"},
                            {"providerSlug":"earnvids","status":"succeeded","mirrorUrl":"https://morencius.com/file/DYNEV"},
                            {"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1DynDriveId/view"}
                        ]}}"#,
                    )
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    // Save initial config.json with MirrorUploadX + MirrorUploadXBackup
    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    cfg.upload_settings.mux_poll_interval_secs = 1;
    cfg.upload_settings.mux_poll_timeout_secs = 10;
    cfg.set_key("MirrorUploadX", "mux_key_1");
    cfg.set_key("MirrorUploadXBackup", "mux_key_2");
    cfg.set_key("MirrorUploadXApiBase", &base);
    cfg.save_to(&cfg_path).unwrap();
    let mut cfg = AppConfig::load_from(&cfg_path).unwrap();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let mp = MultiProgress::new();
    let mut skip_prompt = false;
    let prompt_calls = Arc::new(AtomicUsize::new(0));
    let prompt_calls_cb = Arc::clone(&prompt_calls);

    // Case A: User adds MirrorUploaderXBackup_3 + mux_new_key_3 on failover -> saves to config.json & succeeds!
    let res = attempt_mux_upload_with_failover_prompt(
        &clients,
        &mut cfg,
        &mp,
        &ep_path,
        "JinwooStream_DYN_01_1080p_DubJP_MultiSub.mkv",
        ep_size,
        "MKV",
        MuxRole::Mkv,
        true,
        &mut skip_prompt,
        |_fname, tried_names, err, _sz| {
            prompt_calls_cb.fetch_add(1, Ordering::SeqCst);
            assert_eq!(tried_names, &["MirrorUploadX", "MirrorUploadXBackup"], "unexpected err: {}", err);
            MuxFailoverPromptDecision::AddAccount {
                provider_name: "MirrorUploaderXBackup_3".to_string(),
                api_key: "mux_new_key_3".to_string(),
            }
        },
    )
    .await
    .unwrap();
    assert_eq!(res.share_url, "https://mirroruploadx.com/f/DYN3");
    assert_eq!(prompt_calls.load(Ordering::SeqCst), 1);
    assert!(!skip_prompt);
    assert_eq!(
        seen_keys.lock().unwrap().clone(),
        vec![
            "mux_key_1".to_string(),
            "mux_key_2".to_string(),
            "mux_new_key_3".to_string()
        ]
    );

    // Reload config.json from disk and verify MirrorUploaderXBackup_3 persisted
    let reloaded = AppConfig::load_from(&cfg_path).unwrap();
    assert_eq!(
        reloaded.get_key("MirrorUploaderXBackup_3").as_deref(),
        Some("mux_new_key_3")
    );

    // Case B: External edit to config.json mid-queue is detected automatically by sync_mux_keys_from_path
    let mut disk_edit = reloaded.clone();
    disk_edit.save_api_key(&cfg_path, "MirrorUploaderXBackup_4", "mux_disk_4").unwrap();
    let synced = cfg.sync_mux_keys_from_disk();
    assert_eq!(synced, vec!["MirrorUploaderXBackup_4".to_string()]);
    assert_eq!(cfg.get_key("MirrorUploaderXBackup_4").as_deref(), Some("mux_disk_4"));

    // Case C: Non-interactive mode (`allow_interactive_fallback = false`) never calls prompt handler
    cfg.remove_key("MirrorUploaderXBackup_3");
    cfg.remove_key("MirrorUploaderXBackup_4");
    let non_interactive_calls = Arc::new(AtomicUsize::new(0));
    let ni_cb = Arc::clone(&non_interactive_calls);
    let err_ni = attempt_mux_upload_with_failover_prompt(
        &clients,
        &mut cfg,
        &mp,
        &ep_path,
        "JinwooStream_DYN_01_1080p_DubJP_MultiSub.mkv",
        ep_size,
        "MKV",
        MuxRole::Mkv,
        false,
        &mut skip_prompt,
        |_, _, _, _| {
            ni_cb.fetch_add(1, Ordering::SeqCst);
            MuxFailoverPromptDecision::FallbackToMirrored
        },
    )
    .await
    .unwrap_err();
    assert!(is_mux_failover_error(&err_ni));
    assert_eq!(non_interactive_calls.load(Ordering::SeqCst), 0);

    // Case D: Interactive fallback confirmed (`FallbackToMirrored`) marks skip_mux_prompt and preserves exact notice
    assert_eq!(
        MIRRORED_FALLBACK_NOTICE,
        "Sistem akan melanjutkan proses upload ke provider Mirrored.to! Pastikan setup Host Favorit Anda di Mirrored.to sudah benar!"
    );
    assert_eq!(MUX_CONNECTIONS_URL, "https://mirroruploadx.com/id/connections");
    assert_eq!(MUX_MONETIZATION_URL, "https://mirroruploadx.com/id/monetization");
    let setup_guide = format_mux_account_setup_guide();
    for expected_token in [
        MUX_CONNECTIONS_URL,
        MUX_MONETIZATION_URL,
        "Byse",
        "Vidara",
        "Stream Origin",
        "EarnVids",
        "Voe.sx",
        "Google Drive",
        "FreeDL",
        "Pixeldrain",
        "UploadG",
        "ZincDrive",
        "Mirrored.to",
        "OdinFile",
        "Dropcube",
        "Ouo.io",
    ] {
        assert!(
            setup_guide.contains(expected_token),
            "setup guide missing required token '{}':\n{}",
            expected_token,
            setup_guide
        );
    }
    let err_fb = attempt_mux_upload_with_failover_prompt(
        &clients,
        &mut cfg,
        &mp,
        &ep_path,
        "JinwooStream_DYN_01_1080p_DubJP_MultiSub.mkv",
        ep_size,
        "MKV",
        MuxRole::Mkv,
        true,
        &mut skip_prompt,
        |_, _, _, _| MuxFailoverPromptDecision::FallbackToMirrored,
    )
    .await
    .unwrap_err();
    assert!(is_mux_failover_error(&err_fb));
    assert!(skip_prompt);

    srv.abort();
}

#[tokio::test]
async fn test_mux_chunk_502_retry_parallel_lanes_and_backup_failover() {
    let guard = TempDirGuard::new("jinwoo_mux_502_parallel_backup");
    let file_path = guard.0.join("JinwooStream_RETRY502_01_1080p_DubJP_SubID.mp4");
    std::fs::write(&file_path, b"AAAABBBBCCCCDDDDEEEEFFFFGGGGHHHH").unwrap(); // 32 bytes -> 4 chunks x 8 bytes
    let fsize = file_path.metadata().unwrap().len();

    let chunk16_hits = Arc::new(AtomicUsize::new(0));
    let seen_offsets: Arc<Mutex<Vec<u64>>> = Arc::new(Mutex::new(Vec::new()));
    let backup_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let tried_hdr_keys: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let c16_s = Arc::clone(&chunk16_hits);
    let off_s = Arc::clone(&seen_offsets);
    let bm_s = Arc::clone(&backup_mode);
    let thk_s = Arc::clone(&tried_hdr_keys);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        let confirmed_chunks: Arc<Mutex<HashSet<u64>>> = Arc::new(Mutex::new(HashSet::new()));
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let c16 = Arc::clone(&c16_s);
            let offs = Arc::clone(&off_s);
            let bm = Arc::clone(&bm_s);
            let thk = Arc::clone(&thk_s);
            let conf = Arc::clone(&confirmed_chunks);
            tokio::spawn(async move {
                let (first_line, headers, _body) = read_http_request(&mut stream).await;
                let key_hdr = headers
                    .lines()
                    .find_map(|l| {
                        let low = l.to_ascii_lowercase();
                        low.strip_prefix("x-api-key:").map(|v| v.trim().to_string())
                    })
                    .unwrap_or_default();

                let resp = if first_line.starts_with("POST /api/v1/upload-sessions")
                    && !first_line.contains("/chunks")
                    && !first_line.contains("/complete")
                {
                    thk.lock().unwrap().push(key_hdr.clone());
                    conf.lock().unwrap().clear();
                    if bm.load(Ordering::SeqCst) && key_hdr == "mux_p_key" {
                        http_json(
                            "502 Bad Gateway",
                            r#"{"success":false,"error":{"code":"HTTP_502","message":"Bad Gateway","retryable":true}}"#,
                        )
                    } else {
                        http_json(
                            "201 Created",
                            r#"{"success":true,"data":{"sessionId":"s_par502","chunkSize":8,"uploadedBytes":0,"declaredSize":32,"maxChunksAhead":4,"receivedAhead":[],"status":"uploading"}}"#,
                        )
                    }
                } else if first_line.starts_with("PATCH /api/v1/upload-sessions/s_par502/chunks") {
                    let off: u64 = headers
                        .lines()
                        .find_map(|l| {
                            let low = l.to_ascii_lowercase();
                            low.strip_prefix("upload-offset:").and_then(|v| v.trim().parse().ok())
                        })
                        .unwrap_or(0);
                    offs.lock().unwrap().push(off);
                    // Simulate a transient Cloudflare 502 Bad Gateway at chunk offset 16 on attempt 1!
                    if off == 16 && c16.fetch_add(1, Ordering::SeqCst) == 0 {
                        format!(
                            "HTTP/1.1 502 Bad Gateway\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: 17\r\n\r\n<html>502</html>"
                        )
                        .into_bytes()
                    } else {
                        let mut guard = conf.lock().unwrap();
                        guard.insert(off);
                        let mut contiguous = 0u64;
                        while guard.contains(&contiguous) && contiguous < 32 {
                            contiguous += 8;
                        }
                        let ahead: Vec<u64> = guard.iter().copied().filter(|&o| o >= contiguous).collect();
                        let ahead_json = serde_json::to_string(&ahead).unwrap();
                        http_json(
                            "200 OK",
                            &format!(
                                r#"{{"success":true,"data":{{"sessionId":"s_par502","uploadedBytes":{},"maxChunksAhead":4,"receivedAhead":{},"status":"uploading"}}}}"#,
                                contiguous, ahead_json
                            ),
                        )
                    }
                } else if first_line.starts_with("GET /api/v1/upload-sessions/s_par502") {
                    let guard = conf.lock().unwrap();
                    let mut contiguous = 0u64;
                    while guard.contains(&contiguous) && contiguous < 32 {
                        contiguous += 8;
                    }
                    let ahead: Vec<u64> = guard.iter().copied().filter(|&o| o >= contiguous).collect();
                    let ahead_json = serde_json::to_string(&ahead).unwrap();
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"sessionId":"s_par502","chunkSize":8,"uploadedBytes":{},"declaredSize":32,"maxChunksAhead":4,"receivedAhead":{},"status":"in_progress"}}}}"#,
                            contiguous, ahead_json
                        ),
                    )
                } else if first_line.starts_with("POST /api/v1/upload-sessions/s_par502/complete") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"fileId":"f_par502","status":"completed","distribution":{"started":true,"uploadJobId":"j_par502","shareSlug":"PAR502"}}}"#,
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/j_par502") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"uploadJobId":"j_par502","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/PAR502","tasks":[
                            {"providerSlug":"vidara","status":"succeeded","mirrorUrl":"https://vidara.so/e/VIDP"},
                            {"providerSlug":"streamorigin","status":"succeeded","mirrorUrl":"https://embedorigin.cc/e/SOP"},
                            {"providerSlug":"voe-sx","status":"succeeded","mirrorUrl":"https://voe.sx/VOEP"},
                            {"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1ParId/view"}
                        ]}}"#,
                    )
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    // Part A: Transient 502 on chunk offset 16 recovers cleanly via retry without failing over!
    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    cfg.upload_settings.mux_poll_interval_secs = 1;
    cfg.upload_settings.mux_poll_timeout_secs = 10;
    cfg.set_key("MirrorUploadX", "mux_p_key");
    cfg.set_key("MirrorUploadXBackup", "mux_b_key");
    cfg.set_key("MirrorUploadXApiBase", &base);

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let res_ok = upload_and_mirror(&clients, &cfg, &file_path, "ep.mp4", fsize, MuxRole::Mp4, None)
        .await
        .unwrap();
    assert_eq!(res_ok.share_url, "https://mirroruploadx.com/f/PAR502");
    assert!(chunk16_hits.load(Ordering::SeqCst) >= 2, "offset 16 must have retried after HTTP 502");
    let offs = seen_offsets.lock().unwrap().clone();
    for expected in [0u64, 8, 16, 24] {
        assert!(offs.contains(&expected), "missing chunk offset {}", expected);
    }

    // Part B: If Primary keeps returning 502 after retries, automatically rotate to MirrorUploadXBackup!
    tried_hdr_keys.lock().unwrap().clear();
    backup_mode.store(true, Ordering::SeqCst);
    let res_b = upload_and_mirror(&clients, &cfg, &file_path, "ep_b.mp4", fsize, MuxRole::Mp4, None)
        .await
        .unwrap();
    assert_eq!(res_b.share_url, "https://mirroruploadx.com/f/PAR502");
    assert_eq!(res_b.api_key, "mux_b_key");
    let keys_tried = tried_hdr_keys.lock().unwrap().clone();
    assert!(keys_tried.contains(&"mux_p_key".to_string()));
    assert!(keys_tried.contains(&"mux_b_key".to_string()));

    srv.abort();
}

#[tokio::test]
async fn test_mux_dashboard_top2_duplicate_detection_and_partial_reuse() {
    let guard = TempDirGuard::new("jinwoo_mux_dash_top2");
    let hist_path = guard.0.join(HISTORY_FILE);
    let mkv_path = guard.0.join("JinwooStream_HUOWANG_04_1080p_DubCH_SubIDEN.mkv");
    let mp4_path = guard.0.join("JinwooStream_HUOWANG_04_1080p_DubCH_SubID.mp4");
    std::fs::write(&mkv_path, b"huowang04-mkv-16b").unwrap();
    std::fs::write(&mp4_path, b"huowang04-mp4-16b").unwrap();

    let mk_top = |id: &str, name: &str, slug: &str, created: &str| MuxDashboardTopEntry {
        account_name: "MirrorUploadX".to_string(),
        api_key: "mux_dash_key".to_string(),
        file: MuxDashboardFile {
            id: id.to_string(),
            name: name.to_string(),
            size_bytes: 854_561_039,
            mime_type: String::new(),
            created_at: created.to_string(),
            job_status: "completed".to_string(),
            share_slug: Some(slug.to_string()),
            mirror_count: 10,
            mirror_total: 10,
        },
    };

    // 1. Pure detection check: Case A (2 top files with same name -> BothTopSameTitle)
    let top_same = vec![
        mk_top("id_mp4", "JinwooStream_HUOWANG_04_1080p_DubCH_SubID.mp4", "slug_mp4", "2026-12-16T15:25:00Z"),
        mk_top("id_mkv", "JinwooStream_HUOWANG_04_1080p_DubCH_SubIDEN.mkv", "slug_mkv", "2026-12-16T15:17:00Z"),
    ];
    match inspect_mux_dashboard_for_job(&top_same, "JinwooStream_HUOWANG_04", true, true) {
        Some(MuxDashboardDuplicateCase::BothTopSameTitle { title, .. }) => {
            assert_eq!(title, "JinwooStream_HUOWANG_04");
        }
        other => panic!("Expected BothTopSameTitle, got {:?}", other),
    }

    // 2. Pure detection check: Case B (top 2 different titles -> check top #1 MKV -> remaining Mp4!)
    let top_diff = vec![
        mk_top("id_mkv", "JinwooStream_HUOWANG_04_1080p_DubCH_SubIDEN.mkv", "f5teaksj87ca", "2026-12-16T15:17:00Z"),
        mk_top("id_prev", "JinwooStream_HUOWANG_03_1080p_DubCH_SubID.mp4", "bkeyk7g8fcyq", "2026-12-16T15:01:00Z"),
    ];
    match inspect_mux_dashboard_for_job(&top_diff, "JinwooStream_HUOWANG_04", true, true) {
        Some(MuxDashboardDuplicateCase::TopOneMatchesTitle {
            title,
            top_format,
            remaining_format,
            ..
        }) => {
            assert_eq!(title, "JinwooStream_HUOWANG_04");
            assert_eq!(top_format, "Mkv");
            assert_eq!(remaining_format.as_deref(), Some("Mp4"));
        }
        other => panic!("Expected TopOneMatchesTitle(Mkv -> Mp4), got {:?}", other),
    }

    // Also symmetric check: top #1 Mp4 -> remaining Mkv
    let top_diff_mp4 = vec![
        mk_top("id_mp4", "JinwooStream_HUOWANG_04_1080p_DubCH_SubID.mp4", "slug_mp4", "2026-12-16T15:17:00Z"),
        mk_top("id_prev", "JinwooStream_HUOWANG_03_1080p_DubCH_SubID.mp4", "bkeyk7g8fcyq", "2026-12-16T15:01:00Z"),
    ];
    match inspect_mux_dashboard_for_job(&top_diff_mp4, "JinwooStream_HUOWANG_04", true, true) {
        Some(MuxDashboardDuplicateCase::TopOneMatchesTitle {
            top_format,
            remaining_format,
            ..
        }) => {
            assert_eq!(top_format, "Mp4");
            assert_eq!(remaining_format.as_deref(), Some("Mkv"));
        }
        other => panic!("Expected TopOneMatchesTitle(Mp4 -> Mkv), got {:?}", other),
    }

    // 3. End-to-end test: Pre-populate history for MKV (Acefile/FilePress/GDShare), mock MUX dashboard
    //    having MKV at top #1, confirm uploading MP4 only -> MKV is 100% reused (0 bytes uploaded!)
    //    while MP4 uploads normally, producing full 6-server + 2-download-group manifest!
    assert_eq!(MUX_DASHBOARD_URL, "https://mirroruploadx.com/id/dashboard");
    save_record(
        &hist_path,
        "JinwooStream_HUOWANG_04_1080p_DubCH_SubIDEN.mkv",
        17,
        "Acefile",
        "https://acefile.co/f/112555277/huowang04-mkv",
        "berhasil",
        None,
    )
    .await
    .unwrap();
    save_record(
        &hist_path,
        "JinwooStream_HUOWANG_04_1080p_DubCH_SubIDEN.mkv",
        17,
        "FilePress",
        "https://filebee.live/file/huowang04mkv",
        "berhasil",
        None,
    )
    .await
    .unwrap();
    save_record(
        &hist_path,
        "JinwooStream_HUOWANG_04_1080p_DubCH_SubIDEN.mkv",
        17,
        "GDShare",
        "https://gdshare.org/file/HUOWANG04MKV",
        "berhasil",
        None,
    )
    .await
    .unwrap();

    let uploaded_filenames: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let up_fn_srv = Arc::clone(&uploaded_filenames);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let upf = Arc::clone(&up_fn_srv);
            let _b = base_srv.clone();
            tokio::spawn(async move {
                let (first_line, _headers, body) = read_http_request(&mut stream).await;
                let resp = if first_line.starts_with("GET /api/v1/files?limit=2") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"items":[
                            {"id":"0da5065d-mkv","name":"JinwooStream_HUOWANG_04_1080p_DubCH_SubIDEN.mkv","sizeBytes":17,"createdAt":"2026-12-16T15:17:41Z","jobStatus":"completed","shareSlug":"f5teaksj87ca"},
                            {"id":"0f90b026-prev","name":"JinwooStream_HUOWANG_03_1080p_DubCH_SubID.mp4","sizeBytes":934355068,"createdAt":"2026-12-16T15:01:21Z","jobStatus":"completed","shareSlug":"bkeyk7g8fcyq"}
                        ]}}"#,
                    )
                } else if first_line.starts_with("GET /api/v1/files/0da5065d-mkv/mirrors") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"fileId":"0da5065d-mkv","jobStatus":"completed","shareSlug":"f5teaksj87ca","mirrors":[
                            {"providerSlug":"vidara","status":"succeeded","url":"https://vidara.so/v/HW4MKV"},
                            {"providerSlug":"streamorigin","status":"succeeded","url":"https://embedorigin.cc/e/HW4MKV"},
                            {"providerSlug":"voe-sx","status":"succeeded","url":"https://voe.sx/HW4VOEMKV"},
                            {"providerSlug":"google-drive","status":"succeeded","url":"https://drive.google.com/file/d/1Hw4MkvId/view"}
                        ]}}"#,
                    )
                } else if first_line.starts_with("POST /api/v1/upload-sessions")
                    && !first_line.contains("/chunks")
                    && !first_line.contains("/complete")
                {
                    let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
                    let fname = v["filename"].as_str().unwrap_or("").to_string();
                    let sz = v["sizeBytes"].as_u64().unwrap_or(0);
                    upf.lock().unwrap().push(fname);
                    http_json(
                        "201 Created",
                        &format!(
                            r#"{{"success":true,"data":{{"sessionId":"sess_hw4_mp4","chunkSize":1024,"uploadedBytes":0,"declaredSize":{},"status":"uploading"}}}}"#,
                            sz
                        ),
                    )
                } else if first_line.starts_with("PATCH /api/v1/upload-sessions/sess_hw4_mp4/chunks") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"sessionId":"sess_hw4_mp4","uploadedBytes":17,"fileId":"f_hw4_mp4","status":"completed","distribution":{"started":true,"uploadJobId":"j_hw4_mp4","shareSlug":"HW4MP4"}}}"#,
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/j_hw4_mp4") {
                    http_json(
                        "200 OK",
                        r#"{"success":true,"data":{"uploadJobId":"j_hw4_mp4","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/HW4MP4","tasks":[
                            {"providerSlug":"vidara","status":"succeeded","mirrorUrl":"https://vidara.so/v/HW4MP4"},
                            {"providerSlug":"voe-sx","status":"succeeded","mirrorUrl":"https://voe.sx/HW4VOEMP4"},
                            {"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1Hw4Mp4TestDriveId01/view"}
                        ]}}"#,
                    )
                } else if first_line.starts_with("POST /ace") {
                    http_json("200 OK", r#"{"error":0,"link":"https://acefile.co/f/hw4mp4/ok"}"#)
                } else if first_line.starts_with("POST /api/v1/file/add") {
                    http_json("200 OK", r#"{"status":true,"data":{"_id":"fpHw4","name":"mp4","size":"17"}}"#)
                } else if first_line.starts_with("POST /api/file") {
                    http_json("200 OK", r#"{"status":"ok","data":{"slug":"gdHw4","url":"https://gdshare.org/file/gdHw4"}}"#)
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.upload_settings.mux_poll_interval_secs = 1;
    cfg.upload_settings.mux_poll_timeout_secs = 10;
    cfg.set_key("MirrorUploadX", "mux_dash_key");
    cfg.set_key("MirrorUploadXApiBase", &base);
    cfg.set_key("FilePress", "fp_key");
    cfg.set_key("FilePressBaseUrl", &base);
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace", base));
    cfg.set_key("GDShareBaseUrl", &base);
    cfg.web_sessions.acefile_cookie = "ps_sess=ACE; ace_csrf=CSRF".to_string();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();

    // User chooses Yes/Enter -> Reuse MKV from dashboard & upload MP4 only!
    let plan = resolve_mux_dashboard_reuse_plan_with_prompt(
        &clients,
        &cfg,
        Some(&mkv_path),
        Some(&mp4_path),
        None,
        |case| match case {
            MuxDashboardDuplicateCase::TopOneMatchesTitle {
                top_format,
                remaining_format,
                ..
            } => {
                assert_eq!(top_format, "Mkv");
                assert_eq!(remaining_format.as_deref(), Some("Mp4"));
                MuxDashboardDuplicateDecision::UseExistingAndContinue
            }
            other => panic!("unexpected case: {:?}", other),
        },
    )
    .await;
    assert!(!plan.skip_entire_episode);
    assert!(!plan.upload_mkv);
    assert!(plan.upload_mp4);
    assert!(plan.reused_mkv.is_some());

    let res = run_episode_workflow_interactive_with_reuse(
        &clients,
        &mut cfg,
        EpisodeJobInput {
            title_override: None,
            mp4_path: Some(mp4_path.clone()),
            mkv_path: Some(mkv_path.clone()),
            allow_interactive_fallback: false,
        },
        &hist_path,
        plan,
    )
    .await
    .unwrap();

    // Verify MKV was NOT uploaded to MirrorUploadX, only MP4!
    assert_eq!(
        uploaded_filenames.lock().unwrap().clone(),
        vec!["JinwooStream_HUOWANG_04_1080p_DubCH_SubID.mp4".to_string()]
    );
    // Verify manifest contains Servers 1, 2 (from MP4 upload) and Servers 4, 5, 6 (from MKV reuse!)
    let srv_names: Vec<&str> = res
        .manifest
        .streaming_servers
        .iter()
        .map(|s| s.server.as_str())
        .collect();
    assert_eq!(srv_names, vec!["Server 1", "Server 2", "Server 4", "Server 5", "Server 6"]);
    assert_eq!(res.manifest.download_links.len(), 2);
    assert_eq!(res.manifest.download_links[0].format, "Mkv");
    assert_eq!(
        res.manifest.download_links[0].links[0].raw_url,
        format!("{}/f/f5teaksj87ca", base)
    );
    let mp4_dl_names: Vec<&str> = res.manifest.download_links[1]
        .links
        .iter()
        .map(|l| l.provider.as_str())
        .collect();
    assert_eq!(mp4_dl_names, vec!["Mirror", "Acefile", "FilePress", "GDShare"]);

    // Also verify SkipEpisode & ReuploadAll decisions
    let plan_reupload = resolve_mux_dashboard_reuse_plan_with_prompt(
        &clients,
        &cfg,
        Some(&mkv_path),
        Some(&mp4_path),
        None,
        |_| MuxDashboardDuplicateDecision::ReuploadAll,
    )
    .await;
    assert!(plan_reupload.upload_mkv && plan_reupload.upload_mp4 && !plan_reupload.skip_entire_episode);

    let plan_skip = resolve_mux_dashboard_reuse_plan_with_prompt(
        &clients,
        &cfg,
        Some(&mkv_path),
        Some(&mp4_path),
        None,
        |_| MuxDashboardDuplicateDecision::SkipEpisode,
    )
    .await;
    assert!(plan_skip.skip_entire_episode);

    srv.abort();
}

#[tokio::test]
async fn test_server_1_4_byse_mirrored_rescue_large_file_skip_and_pixeldrain_ouo() {
    use jinwoo_uploader::providers::mirrored::{
        MirrorPollOptions, MirrorPollPlan, poll_and_extract_mirror_links_with_options,
    };
    use jinwoo_uploader::providers::ouo::shorten_url_with_base;
    use std::time::{Duration, Instant};

    let guard = TempDirGuard::new("jinwoo_byse_rescue_pixeldrain");
    let uid_tag = guard
        .0
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("px")
        .replace('_', "");
    let mkv_path = guard.0.join(format!(
        "JinwooStream_BYSE_{}_01_1080p_DubJP_SubID.mkv",
        uid_tag
    ));
    let mp4_path = guard.0.join(format!(
        "JinwooStream_BYSE_{}_01_1080p_DubJP_SubID.mp4",
        uid_tag
    ));
    std::fs::write(&mkv_path, vec![0x44u8; 64]).unwrap();
    std::fs::write(&mp4_path, vec![0x55u8; 64]).unwrap();
    let hist_path = guard.0.join("hist.json");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let b = base_srv.clone();
            tokio::spawn(async move {
                let (first_line, _headers, body_bytes) = read_http_request(&mut stream).await;
                let body_str = String::from_utf8_lossy(&body_bytes);
                let resp = if first_line.starts_with("POST /api/v1/upload-sessions")
                    && !first_line.contains("/complete")
                {
                    let sid = if body_str.contains(".mkv\"") {
                        "sess_b_mkv"
                    } else {
                        "sess_b_mp4"
                    };
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"sessionId":"{}","chunkSize":5242880,"uploadedBytes":0,"maxChunksAhead":2,"receivedAhead":[],"status":"open"}}}}"#,
                            sid
                        ),
                    )
                } else if first_line.starts_with("PATCH /api/v1/upload-sessions/") {
                    http_json("200 OK", r#"{"success":true,"data":{"chunkIndex":0,"status":"uploaded"}}"#)
                } else if first_line.contains("/complete") {
                    let (fid, jid, slug) = if first_line.contains("sess_b_mkv") {
                        ("fb_mkv", "job_b_mkv", "SHBMKV")
                    } else {
                        ("fb_mp4", "job_b_mp4", "SHBMP4")
                    };
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"fileId":"{}","status":"completed","distribution":{{"started":true,"uploadJobId":"{}","shareSlug":"{}"}}}}}}"#,
                            fid, jid, slug
                        ),
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/job_b_mkv") {
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"uploadJobId":"job_b_mkv","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/BMKV","tasks":[
                                {{"providerSlug":"byse-sx","status":"failed","errorCode":"UPSTREAM_ERR"}},
                                {{"providerSlug":"vidara","status":"succeeded","mirrorUrl":"https://vidara.so/e/BMKV_VID"}},
                                {{"providerSlug":"streamorigin","status":"succeeded","mirrorUrl":"https://embedorigin.cc/e/BMKV_SO"}},
                                {{"providerSlug":"earnvids","status":"succeeded","mirrorUrl":"https://morencius.com/file/BMKV_EV"}},
                                {{"providerSlug":"pixeldrain","status":"succeeded","mirrorUrl":"https://pixeldrain.com/u/PX_MKV"}},
                                {{"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1ByseMkvDrive/view"}},
                                {{"providerSlug":"mirroredto","status":"succeeded","mirrorUrl":"{}/files/RESCUEMKV/ep.mkv_links"}}
                            ]}}}}"#,
                            b
                        ),
                    )
                } else if first_line.starts_with("GET /api/v1/mirror-tasks/job_b_mp4") {
                    http_json(
                        "200 OK",
                        &format!(
                            r#"{{"success":true,"data":{{"uploadJobId":"job_b_mp4","status":"completed","terminal":true,"shareUrl":"https://mirroruploadx.com/f/BMP4","tasks":[
                                {{"providerSlug":"byse-sx","status":"failed","errorCode":"UPSTREAM_ERR"}},
                                {{"providerSlug":"vidara","status":"succeeded","mirrorUrl":"https://vidara.so/e/BMP4_VID"}},
                                {{"providerSlug":"streamorigin","status":"succeeded","mirrorUrl":"https://embedorigin.cc/e/BMP4_SO"}},
                                {{"providerSlug":"pixeldrain","status":"succeeded","mirrorUrl":"https://pixeldrain.com/u/PX_MP4"}},
                                {{"providerSlug":"google-drive","status":"succeeded","mirrorUrl":"https://drive.google.com/file/d/1ByseMp4Drive/view"}},
                                {{"providerSlug":"mirroredto","status":"succeeded","mirrorUrl":"{}/files/RESCUEMP4B/ep.mp4_links"}}
                            ]}}}}"#,
                            b
                        ),
                    )
                } else if first_line.starts_with("GET /files/RESCUEMKV/ep.mkv_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/RESCUEMKV/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/RESCUEMKV/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=RESCUEMKV", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=RESCUEMKV") {
                    let html = r#"<div id="done">1</div><table><tbody>
                        <tr><td data-label="Host"><img alt="ByseSx"/></td><td data-label="File Link"><a href="/getlink/RESCUEMKV/1">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/RESCUEMKV/1") {
                    let html = r#"<div class="highlight"><a href="https://byse.sx/d/RESCUED_BYSE_MKV">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/RESCUEMP4B/ep.mp4_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/RESCUEMP4B/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/RESCUEMP4B/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=RESCUEMP4B", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=RESCUEMP4B") {
                    let html = r#"<div id="done">1</div><table><tbody>
                        <tr><td data-label="Host"><img alt="ByseSx"/></td><td data-label="File Link"><a href="/getlink/RESCUEMP4B/1">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/RESCUEMP4B/1") {
                    let html = r#"<div class="highlight"><a href="https://byse.sx/d/RESCUED_BYSE_MP4">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/LARGE500/large.mkv_links") {
                    let html = format!(r#"<a id="download-link" href="{}/files/LARGE500/?h=1">dl</a>"#, b);
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /files/LARGE500/?h=1") {
                    let html = r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=LARGE500", true);</script>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /mirstats.php?uid=LARGE500") {
                    // Mirrored.to still processing (`done=0`) and has NO ByseSx row (> 500 MB limit).
                    let html = r#"<div id="done">0</div><table><tbody>
                        <tr><td data-label="Host"><img alt="VidaraSo"/></td><td data-label="File Link"><a href="/getlink/LARGE500/1">dl</a></td><td data-label="Upload Status"><span class="id_Success">Success</span></td></tr>
                        <tr><td data-label="Host"><img alt="FilemoonSx"/></td><td data-label="File Link"></td><td data-label="Upload Status"><span class="id_Pending">Pending</span></td></tr>
                    </tbody></table>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("GET /getlink/LARGE500/1") {
                    let html = r#"<div class="highlight"><a href="https://vidara.so/e/LARGE_VID">Go</a></div>"#;
                    format!("HTTP/1.1 200 OK\r\nContent-Type: text/html\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", html.len(), html).into_bytes()
                } else if first_line.starts_with("POST /api/v1/file/add") {
                    http_json("200 OK", r#"{"status":true,"data":{"_id":"fpB1","name":"ep","size":"64"}}"#)
                } else if first_line.starts_with("POST /ace") {
                    http_json("200 OK", r#"{"error":0,"link":"https://acefile.co/f/b1/ok"}"#)
                } else if first_line.starts_with("POST /api/file") {
                    http_json("200 OK", r#"{"status":"ok","data":{"slug":"gdb1","url":"https://gdshare.org/file/gdb1"}}"#)
                } else if first_line.starts_with("GET /api/ouokey?s=") {
                    let body = "https://ouo.io/PX_SHORT";
                    format!("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}", body.len(), body).into_bytes()
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_test_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.upload_settings.mux_poll_interval_secs = 1;
    cfg.upload_settings.mux_poll_timeout_secs = 30;
    cfg.upload_settings.mirrored_poll_interval_secs = 1;
    cfg.upload_settings.mirrored_poll_timeout_secs = 120;
    cfg.set_key("MirrorUploadX", "mux_primary_test");
    cfg.set_key("MirrorUploadXApiBase", &base);
    cfg.set_key("MirroredBaseUrl", &base);
    cfg.set_key("FilePress", "fp_key");
    cfg.set_key("FilePressBaseUrl", &base);
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace", base));
    cfg.set_key("GDShareBaseUrl", &base);
    cfg.web_sessions.acefile_cookie = "ps_sess=ACE; ace_csrf=CSRF".to_string();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();

    // 1. Server 1 (MP4) & Server 4 (MKV) both rescue Byse from Mirrored.to + Pixeldrain sits at row #2
    let res = run_episode_workflow_interactive_with_clients(
        &clients,
        &mut cfg,
        EpisodeJobInput {
            mp4_path: Some(mp4_path),
            mkv_path: Some(mkv_path.clone()),
            title_override: None,
            allow_interactive_fallback: false,
        },
        &hist_path,
    )
    .await
    .unwrap();

    assert_eq!(res.manifest.streaming_servers.len(), 5);
    assert_eq!(res.manifest.streaming_servers[0].server, "Server 1");
    assert_eq!(res.manifest.streaming_servers[0].provider, "byse");
    assert_eq!(res.manifest.streaming_servers[0].url, "https://byselapuix.com/e/RESCUED_BYSE_MP4");
    assert_eq!(res.manifest.streaming_servers[1].server, "Server 2");
    assert_eq!(res.manifest.streaming_servers[1].provider, "vidara");
    assert_eq!(res.manifest.streaming_servers[2].server, "Server 4");
    assert_eq!(res.manifest.streaming_servers[2].provider, "byse");
    assert_eq!(res.manifest.streaming_servers[2].url, "https://byselapuix.com/e/RESCUED_BYSE_MKV");
    assert_eq!(res.manifest.streaming_servers[3].server, "Server 5");
    assert_eq!(res.manifest.streaming_servers[3].provider, "streamorigin");
    assert_eq!(res.manifest.streaming_servers[4].server, "Server 6");
    assert_eq!(res.manifest.streaming_servers[4].provider, "vidara");

    assert_eq!(res.manifest.download_links.len(), 2);
    for (idx, expected_pd) in [
        (0usize, "https://pixeldrain.com/u/PX_MKV"),
        (1usize, "https://pixeldrain.com/u/PX_MP4"),
    ] {
        let names: Vec<&str> = res.manifest.download_links[idx]
            .links
            .iter()
            .map(|l| l.provider.as_str())
            .collect();
        assert_eq!(
            names,
            vec!["Mirror", "Pixeldrain", "Acefile", "FilePress", "GDShare"]
        );
        assert_eq!(res.manifest.download_links[idx].links[1].raw_url, expected_pd);
    }

    // Verify Pixeldrain link converts cleanly through Ouo.io shortener
    let short_pd = shorten_url_with_base(
        &clients,
        &base,
        "ouokey",
        &res.manifest.download_links[0].links[1].raw_url,
    )
    .await
    .unwrap();
    assert_eq!(short_pd, "https://ouo.io/PX_SHORT");

    // 2. > 500 MB file: if Mirrored.to table loaded without Byse row while done=0,
    //    do NOT waste 120s — return immediately and fall back Server 4 to Vidara.
    let large_plan = MirrorPollPlan {
        server_priority: &["byse"],
        expected_hosts: &["byse"],
        download_host: None,
    };
    let large_opts = MirrorPollOptions {
        max_timeout_override: Some(Duration::from_secs(120)),
        poll_interval_override: Some(Duration::from_secs(1)),
        treat_absent_after_table_load_as_failed: true,
        ..MirrorPollOptions::default()
    };
    let t0 = Instant::now();
    let large_hosts = poll_and_extract_mirror_links_with_options(
        &clients,
        &cfg,
        &base,
        &format!("{}/files/LARGE500/large.mkv_links", base),
        &large_plan,
        &large_opts,
    )
    .await
    .unwrap();
    assert!(
        t0.elapsed() < Duration::from_secs(5),
        "Must stop immediately when > 500 MB Byse is absent from Mirrored.to table, took {:?}",
        t0.elapsed()
    );
    assert!(!large_hosts.contains_key("byse"));

    let mp = MultiProgress::new();
    let mut used_large = HashSet::new();
    let mut att_large = HashSet::new();
    let mut w_large = Vec::new();
    let s4_fallback = resolve_server_with_chain(
        "Server 4",
        SERVER_4_MUX_CHAIN,
        &clients,
        &cfg,
        &mp,
        &mkv_path,
        "Large.mkv",
        600 * 1024 * 1024,
        false,
        &large_hosts,
        None,
        &mut used_large,
        &mut att_large,
        &mut w_large,
    )
    .await;
    assert_eq!(
        s4_fallback.server,
        Some(("vidara".to_string(), "https://vidara.so/e/LARGE_VID".to_string()))
    );

    srv.abort();
}

#[tokio::test]
async fn test_preflight_mux_real_time_quota_and_wib_slot_display() {
    use jinwoo_uploader::orchestrator::preflight_before_auto_queue_with_clients;
    use jinwoo_uploader::providers::mirroruploadx::format_mux_quota_summary;

    let guard = TempDirGuard::new("jinwoo_preflight_quota");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let (first_line, headers, _body) = read_http_request(&mut stream).await;
                let resp = if first_line.starts_with("GET /api/v1/upload-sessions/quota") {
                    let hlow = headers.to_ascii_lowercase();
                    if hlow.contains("x-api-key: key_primary_full") {
                        http_json(
                            "200 OK",
                            r#"{"success":true,"data":{"limits":{"maxFileBytes":5368709120,"maxDailyFiles":100,"maxConcurrentUploads":10,"maxMirrorsPerFile":50},"usage":{"filesToday":100,"activeUploads":0},"remaining":{"filesToday":0,"concurrentUploads":10},"nextFileSlotAt":"2026-12-30T04:07:47.915Z"}}"#,
                        )
                    } else if hlow.contains("x-api-key: key_backup_ok") {
                        http_json(
                            "200 OK",
                            r#"{"success":true,"data":{"limits":{"maxFileBytes":5368709120,"maxDailyFiles":100,"maxConcurrentUploads":10,"maxMirrorsPerFile":50},"usage":{"filesToday":7,"activeUploads":1},"remaining":{"filesToday":92,"concurrentUploads":9},"nextFileSlotAt":null}}"#,
                        )
                    } else {
                        http_json("401 Unauthorized", r#"{"success":false,"error":{"code":"INVALID_API_KEY","message":"bad key"}}"#)
                    }
                } else if first_line.starts_with("GET /ace") {
                    http_json("200 OK", r#"{"html":"ok"}"#)
                } else if first_line.starts_with("POST /ace") {
                    http_json("200 OK", r#"{"error":0,"token":"fresh_ace_tok"}"#)
                } else {
                    http_json("404 Not Found", r#"{}"#)
                };
                let _ = stream.write_all(&resp).await;
            });
        }
    });

    let mut cfg = AppConfig::default();
    cfg.loaded_config_path = Some(guard.0.join("nonexistent_test_cfg.json"));
    cfg.upload_settings.force_ipv4 = false;
    cfg.set_key("MirrorUploadX", "key_primary_full");
    cfg.set_key("MirrorUploadXBackup", "key_backup_ok");
    cfg.set_key("MirrorUploadXApiBase", &base);
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace", base));
    cfg.web_sessions.acefile_cookie = "ps_sess=ACE; ace_csrf=CSRF".to_string();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let statuses = preflight_before_auto_queue_with_clients(&clients, &mut cfg, false)
        .await
        .unwrap();

    assert_eq!(statuses.len(), 2);
    assert_eq!(statuses[0].0, "MirrorUploadX");
    let q0 = statuses[0].1.as_ref().unwrap();
    assert_eq!(q0.remaining.files_today, 0);
    assert_eq!(
        format_mux_quota_summary(&statuses[0].0, q0),
        "MirrorUploadX: PENUH 0/100 (terpakai 100) | slot berikutnya 30 Des 11:07:47 WIB"
    );

    assert_eq!(statuses[1].0, "MirrorUploadXBackup");
    let q1 = statuses[1].1.as_ref().unwrap();
    assert_eq!(q1.remaining.files_today, 92);
    assert_eq!(
        format_mux_quota_summary(&statuses[1].0, q1),
        "MirrorUploadXBackup: sisa 92/100 (terpakai 7 + 1 aktif)"
    );

    srv.abort();
}
