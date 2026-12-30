use jinwoo_uploader::config::{AppConfig, EmbedDomains, UploadSettings};
use jinwoo_uploader::core::http::HttpClients;
use jinwoo_uploader::manifest::{DownloadGroupEntry, DownloadLinkItem, EpisodeManifest, StreamingServerEntry};
use jinwoo_uploader::parser::{format_human_size, parse_media_identifier};
use jinwoo_uploader::providers::abyss::remote_drive_with_base;
use jinwoo_uploader::providers::acefile::remote_from_gdrive_with_endpoint;
use jinwoo_uploader::providers::byse::upload_byse_with_base;
use jinwoo_uploader::providers::gdrive::{
    GDriveEndpoints, OAuthClientConfig, extract_file_id_from_url, upload_google_drive_with_endpoints,
};
use jinwoo_uploader::providers::mirrored::{
    MirrorHostStatus, extract_ajax_status_url, extract_download_links_page_url,
    is_mirror_status_done, parse_mirror_status_html,
};
use jinwoo_uploader::providers::ouo::shorten_url_with_base;
use jinwoo_uploader::providers::vidara::upload_vidara_with_base;
use jinwoo_uploader::providers::voe::upload_voe_with_base;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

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

#[tokio::test]
async fn test_gdrive_chunked_resumable_survives_503_and_resumes_at_offset() {
    // 2.5 MiB test file uploaded in 1 MiB chunks (multiple of 256 KiB).
    // Chunk 1 -> 308 (0-1048575)
    // Chunk 2 -> simulated 503 failure, followed by Content-Range: bytes */total probe -> 308 (0-1048575)
    // Chunk 2 retry -> 308 (0-2097151)
    // Chunk 3 -> 200 OK { id: "TEST_GDRIVE_ID" }
    let temp_dir = std::env::temp_dir().join(format!("jinwoo_gdrive_test_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&temp_dir).unwrap();
    let file_path = temp_dir.join("JinwooStream_Test_1080p_DubJP_SubID.mp4");

    let payload: Vec<u8> = (0..(2 * 1024 * 1024 + 512 * 1024))
        .map(|i| (i % 251) as u8)
        .collect();
    std::fs::write(&file_path, &payload).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let received = Arc::new(Mutex::new(Vec::<u8>::new()));
    let received_srv = Arc::clone(&received);
    let perm_called = Arc::new(AtomicBool::new(false));
    let perm_called_srv = Arc::clone(&perm_called);
    let total_len = payload.len();

    let server_task = tokio::spawn(async move {
        let mut failed_chunk2_once = false;

        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let (first_line, headers, body) = read_http_request(&mut sock).await;

            if first_line.starts_with("GET /drive/v3/files?") {
                let json = r#"{"files":[{"id":"FOLDER_ANIME"}]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                    json.len(),
                    json
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if first_line.starts_with("POST /upload/drive/v3/files?uploadType=resumable") {
                let loc = format!("http://{}/resumable/session123", addr);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nLocation: {}\r\nContent-Length: 0\r\n\r\n",
                    loc
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if first_line.starts_with("PUT /resumable/session123") {
                let content_range = headers
                    .lines()
                    .find(|l| l.to_ascii_lowercase().starts_with("content-range:"))
                    .unwrap_or("");
                if content_range.contains("*/") {
                    let cur = received_srv.lock().unwrap().len();
                    let range_hdr = if cur > 0 {
                        format!("Range: bytes=0-{}\r\n", cur - 1)
                    } else {
                        String::new()
                    };
                    let resp = format!(
                        "HTTP/1.1 308 Resume Incomplete\r\nConnection: close\r\n{}Content-Length: 0\r\n\r\n",
                        range_hdr
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                    continue;
                }

                // Parse `bytes start-end/total`
                let range_part = content_range.split("bytes ").nth(1).unwrap();
                let bounds = range_part.split('/').next().unwrap();
                let mut sp = bounds.split('-');
                let start: usize = sp.next().unwrap().trim().parse().unwrap();
                let end: usize = sp.next().unwrap().trim().parse().unwrap();

                if start > 0 && !failed_chunk2_once {
                    failed_chunk2_once = true;
                    let resp = "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
                    sock.write_all(resp.as_bytes()).await.unwrap();
                    continue;
                }

                {
                    let mut guard = received_srv.lock().unwrap();
                    assert_eq!(start, guard.len(), "chunk offset mismatch");
                    guard.extend_from_slice(&body);
                }

                if end + 1 >= total_len {
                    let json = r#"{"id":"TEST_GDRIVE_ID"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        json.len(),
                        json
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let resp = format!(
                        "HTTP/1.1 308 Resume Incomplete\r\nConnection: close\r\nRange: bytes=0-{}\r\nContent-Length: 0\r\n\r\n",
                        end
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            } else if first_line.starts_with("POST /drive/v3/files/TEST_GDRIVE_ID/permissions") {
                perm_called_srv.store(true, Ordering::SeqCst);
                let resp = "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}";
                sock.write_all(resp.as_bytes()).await.unwrap();
                break;
            }
        }
    });

    let mut settings = UploadSettings::default();
    settings.chunk_size_mb = 1; // 1 MiB -> 3 chunks for 2.5 MiB
    settings.force_ipv4 = false;

    let clients = HttpClients::new_no_proxy(&settings).unwrap();
    let oauth = OAuthClientConfig {
        client_id: "cid".into(),
        client_secret: "csec".into(),
        auth_uri: "http://localhost/auth".into(),
        token_uri: format!("{}/token", base),
        redirect_uris: vec!["http://localhost".into()],
    };
    let endpoints = GDriveEndpoints {
        api_base: base.clone(),
        upload_base: base.clone(),
        oauth_token_url: format!("{}/token", base),
    };

    let url = upload_google_drive_with_endpoints(
        &clients,
        &oauth,
        &endpoints,
        &settings,
        &file_path,
        "JinwooStream_Test_1080p_DubJP_SubID.mp4",
        payload.len() as u64,
        None,
        |_| async { Ok("mock_access_token".to_string()) },
    )
    .await
    .unwrap();

    server_task.await.unwrap();
    assert!(perm_called.load(Ordering::SeqCst));
    assert_eq!(url, "https://drive.google.com/file/d/TEST_GDRIVE_ID/view");
    assert_eq!(extract_file_id_from_url(&url).as_deref(), Some("TEST_GDRIVE_ID"));
    assert_eq!(*received.lock().unwrap(), payload);

    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[tokio::test]
async fn test_byse_vidara_voe_and_ouo_mock_endpoints() {
    let temp_dir = std::env::temp_dir().join(format!("jinwoo_prov_test_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&temp_dir).unwrap();
    let file_path = temp_dir.join("clip.mp4");
    std::fs::write(&file_path, b"hello_video_bytes").unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        for _ in 0..8 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let (first_line, hdrs, body) = read_http_request(&mut sock).await;
            let resp_body = if first_line.starts_with("POST /uploads") {
                assert!(hdrs.to_ascii_lowercase().contains("authorization: bearer bysekey"));
                format!(
                    r#"{{"data":{{"id":"byse_up_1","part_size":1024,"parts":1,"parts_at_once":2,"part_url":"{}/byse_part?u=byse_up_1&n={{n}}","state_url":"{}/byse_state?u=byse_up_1"}}}}"#,
                    base_str(&addr),
                    base_str(&addr)
                )
            } else if first_line.starts_with("POST /byse_part?u=byse_up_1&n=0") {
                assert_eq!(body, b"hello_video_bytes");
                r#"{"ok":true}"#.to_string()
            } else if first_line.starts_with("GET /byse_state?u=byse_up_1") {
                r#"{"state":"done","file_code":"BYSE123"}"#.to_string()
            } else if first_line.starts_with("GET /upload/server?api_key=vidkey") {
                format!(r#"{{"status":200,"result":{{"upload_server":"{}/vid_up"}}}}"#, base_str(&addr))
            } else if first_line.starts_with("POST /vid_up") {
                r#"{"status":200,"filecode":"VID456"}"#.to_string()
            } else if first_line.starts_with("GET /api/upload/server?key=voekey") {
                format!(r#"{{"success":true,"result":"{}/voe_up"}}"#, base_str(&addr))
            } else if first_line.starts_with("POST /voe_up") {
                r#"{"success":true,"file":{"file_code":"VOE789"}}"#.to_string()
            } else if first_line.starts_with("GET /api/ouokey?s=") {
                "https://ouo.io/lwdujW".to_string()
            } else {
                panic!("Unexpected request: {}", first_line);
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                resp_body.len(),
                resp_body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&settings).unwrap();
    let domains = EmbedDomains::default();

    let byse_url = upload_byse_with_base(
        &clients,
        &base,
        "bysekey",
        &domains,
        &settings,
        &file_path,
        "clip.mp4",
        17,
        None,
    )
    .await
    .unwrap();
    assert_eq!(byse_url, "https://byselapuix.com/e/BYSE123");

    let vid_url = upload_vidara_with_base(
        &clients,
        &base,
        "vidkey",
        &domains,
        &settings,
        &file_path,
        "clip.mp4",
        17,
        None,
    )
    .await
    .unwrap();
    assert_eq!(vid_url, "https://vidaraa.cc/e/VID456");

    let voe_url = upload_voe_with_base(
        &clients,
        &base,
        "voekey",
        &domains,
        &settings,
        &file_path,
        "clip.mp4",
        17,
        None,
    )
    .await
    .unwrap();
    assert_eq!(voe_url, "https://voe.sx/e/VOE789");

    let ouo_url = shorten_url_with_base(&clients, &base, "ouokey", "https://acefile.co/f/112490166/test")
        .await
        .unwrap();
    assert_eq!(ouo_url, "https://ouo.io/lwdujW");

    srv.await.unwrap();
    let _ = std::fs::remove_dir_all(&temp_dir);
}

fn base_str(addr: &std::net::SocketAddr) -> String {
    format!("http://{}", addr)
}

#[test]
fn test_mirrored_html_parser_status_detection() {
    let html = r#"
    <table>
      <tr>
        <td>Drive</td>
        <td><a href="https://drive.google.com/file/d/1PID-JhgJqDHOmsTOm0ICAWvL0eKWR05D/view">Dapatkan tautan</a></td>
        <td>Berhasil</td>
      </tr>
      <tr>
        <td>VIDARA</td>
        <td>Tidak Tersedia</td>
        <td>Gagal</td>
      </tr>
      <tr>
        <td>ByseSx</td>
        <td><a href="https://bysewihe.com/e/tv6h1unn6t3v">Dapatkan tautan</a></td>
        <td>Berhasil</td>
      </tr>
      <tr>
        <td>VoeSx</td>
        <td>Memproses</td>
        <td>Coba lagi</td>
      </tr>
    </table>
    "#;

    let map = parse_mirror_status_html(html);
    assert_eq!(map["googledrive"].status, MirrorHostStatus::Success);
    assert_eq!(map["vidara"].status, MirrorHostStatus::Failed);
    assert_eq!(map["byse"].status, MirrorHostStatus::Success);
    assert_eq!(map["voe"].status, MirrorHostStatus::Retrying);
}

#[test]
fn test_legacy_config_compat_and_manifest_serialization() {
    let legacy = r#"{ "Mirrored.to": "abc", "GoogleDrive": "secret.json", "Byse": "bkey" }"#;
    let temp = std::env::temp_dir().join("jinwoo_legacy_cfg_test.json");
    std::fs::write(&temp, legacy).unwrap();
    let cfg = AppConfig::load_from(&temp).unwrap();
    assert_eq!(cfg.get_key("mirrored.to").as_deref(), Some("abc"));
    assert_eq!(cfg.get_key("googledrive").as_deref(), Some("secret.json"));
    assert_eq!(cfg.get_key("byse").as_deref(), Some("bkey"));
    let _ = std::fs::remove_file(&temp);

    let meta_mkv = parse_media_identifier(
        "https://www.mirrored.to/files/BB64985A/JinwooStream_KILLLAKILL_Special_1080p_DubJPEN_SubIDEN.mkv_links",
    );
    let manifest = EpisodeManifest {
        mode: "episode".to_string(),
        generated_at: "2026-11-23 20:30:00".to_string(),
        title: meta_mkv.clean_title.clone(),
        streaming_servers: vec![StreamingServerEntry {
            server: "Server 2".to_string(),
            dub: meta_mkv.dub.clone(),
            sub: meta_mkv.sub.clone(),
            provider: "vidara".to_string(),
            url: "https://vidaraa.cc/e/9xrof3BMwpUEH".to_string(),
        }],
        download_links: vec![DownloadGroupEntry {
            resolution: meta_mkv.resolution,
            format: meta_mkv.format,
            size: format_human_size(264 * 1024 * 1024),
            size_bytes: 264 * 1024 * 1024,
            dub: meta_mkv.dub,
            sub: meta_mkv.sub,
            dub_sub_label: meta_mkv.download_label,
            links: vec![DownloadLinkItem {
                provider: "Mirror".to_string(),
                url: "https://ouo.io/14WlUQe".to_string(),
                raw_url: "https://www.mirrored.to/files/BB64985A/JinwooStream_KILLLAKILL_Special_1080p_DubJPEN_SubIDEN.mkv_links".to_string(),
            }],
        }],
        warnings: vec![],
    };

    let json = serde_json::to_string_pretty(&manifest).unwrap();
    assert!(json.contains("\"Dub JP EN\""));
    assert!(json.contains("\"Sub ID EN\""));
    assert!(json.contains("\"DubJPEN - SubIDEN\""));
    assert!(json.contains("\"https://ouo.io/14WlUQe\""));
}

#[test]
fn test_mirrored_real_mirstatus_html_and_done_flag() {
    let real_fragment = r#"
    <div id="done" style="visibility:hidden;position:absolute">1</div>
    <div class="col-sm">
      <table class="hoverable">
        <tbody>
          <tr>
            <td data-label="Host"><img src="https://www.mirrored.to/templates/mirrored/images/hosts/VoeSx.png" alt="VoeSx"/> <span class="stream">streamable</span></td>
            <td data-label="File Link"><a href="/getlink/BB64985A/156/?hid=ABC&tid=70cb" target=_blank><button class="get_btn">Download</button></a></td>
            <td data-label="Link Status"><div id="linkstatus156"><a href="javascript:void(0);" onclick="showStatus('XYZ&hname=voesx','156')">Check</a></div></td>
            <td data-label="Upload Status"><span><img src="https://www.mirrored.to/templates/mirrored/images/Status_Success.png" alt="Success"/></span><span class="id_Success">&nbsp;&nbsp;Success</span></td>
          </tr>
          <tr>
            <td data-label="Host"><img src="https://www.mirrored.to/templates/mirrored/images/hosts/GoogleDrive.png" alt="GoogleDrive"/> <span class="stream">streamable</span></td>
            <td data-label="File Link"><a href="/getlink/BB64985A/95/?hid=DEF&tid=70cb" target=_blank><button class="get_btn">Download</button></a></td>
            <td data-label="Link Status"><div id="linkstatus95"><a href="javascript:void(0);" onclick="showStatus('UVW&hname=googledrive','95')">Check</a></div></td>
            <td data-label="Upload Status"><span><img src="https://www.mirrored.to/templates/mirrored/images/Status_Success.png" alt="Success"/></span><span class="id_Success">&nbsp;&nbsp;Success</span></td>
          </tr>
          <tr>
            <td data-label="Host"><img src="https://www.mirrored.to/templates/mirrored/images/hosts/VidaraSo.png" alt="VidaraSo"/> <span class="stream">streamable</span></td>
            <td data-label="File Link"><span>Not Available</span></td>
            <td data-label="Link Status"><span>Not Available</span></td>
            <td data-label="Upload Status"><span><img src="https://www.mirrored.to/templates/mirrored/images/Status_Failed.png" alt="Failed"/></span><span class="id_Failed">&nbsp;&nbsp;Failed</span></td>
          </tr>
        </tbody>
      </table>
    </div>
    "#;

    assert!(is_mirror_status_done(real_fragment));
    let map = parse_mirror_status_html(real_fragment);
    assert_eq!(map["voe"].status, MirrorHostStatus::Success);
    assert_eq!(
        map["voe"].direct_or_fetch_url.as_deref(),
        Some("/getlink/BB64985A/156/?hid=ABC&tid=70cb")
    );
    assert_eq!(map["googledrive"].status, MirrorHostStatus::Success);
    assert_eq!(
        map["googledrive"].direct_or_fetch_url.as_deref(),
        Some("/getlink/BB64985A/95/?hid=DEF&tid=70cb")
    );
    assert_eq!(map["vidara"].status, MirrorHostStatus::Failed);

    let outer_script = r#"ajaxRequest.open("GET", "/mirstats.php?uid=9004FE02&tmpID=7d28&fn=test.mp4&ads=1", true);"#;
    assert_eq!(
        extract_ajax_status_url(outer_script, "https://www.mirrored.to").as_deref(),
        Some("https://www.mirrored.to/mirstats.php?uid=9004FE02&tmpID=7d28&fn=test.mp4&ads=1")
    );
    let landing = r#"<a id="download-link" href="https://www.mirrored.to/files/9004FE02/?hash=e750&dl=0"><button>Click</button></a>"#;
    assert_eq!(
        extract_download_links_page_url(landing, "https://www.mirrored.to").as_deref(),
        Some("https://www.mirrored.to/files/9004FE02/?hash=e750&dl=0")
    );
}

#[tokio::test]
async fn test_acefile_remote_real_payload_and_response() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let endpoint = format!("{}/upload/process_remote_upload", base);

    let srv = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let (first_line, headers, body) = read_http_request(&mut sock).await;
        assert!(first_line.starts_with("POST /upload/process_remote_upload"));
        let hdr_lower = headers.to_ascii_lowercase();
        assert!(hdr_lower.contains("cookie: ps_sess=demo_sess; ace_csrf=demo_csrf_123"));

        let body_str = String::from_utf8_lossy(&body);
        assert!(body_str.contains("rkey=false"));
        assert!(body_str.contains("id=1PID-JhgJqDHOmsTOm0ICAWvL0eKWR05D"));
        assert!(body_str.contains("ctoken=demo_csrf_123"));

        let resp_body = r#"{"resourceKey":"1PID-JhgJqDHOmsTOm0ICAWvL0eKWR05D","gid":"1PID-JhgJqDHOmsTOm0ICAWvL0eKWR05D","error":0,"link":"https:\/\/acefile.co\/f\/112492799\/jinwoostream_killlakill_special_1080p_dubjpen_subiden-mkv","msg":"operation success"}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            resp_body.len(),
            resp_body
        );
        sock.write_all(resp.as_bytes()).await.unwrap();
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&settings).unwrap();

    let url = remote_from_gdrive_with_endpoint(
        &clients,
        &endpoint,
        &base,
        "ps_sess=demo_sess; ace_csrf=demo_csrf_123",
        "https://drive.google.com/file/d/1PID-JhgJqDHOmsTOm0ICAWvL0eKWR05D/view?usp=drivesdk",
    )
    .await
    .unwrap();

    srv.await.unwrap();
    assert_eq!(
        url,
        "https://acefile.co/f/112492799/jinwoostream_killlakill_special_1080p_dubjpen_subiden-mkv"
    );
}

#[tokio::test]
async fn test_abyss_hydrax_remote_drive_official_api() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        let (mut sock, _) = listener.accept().await.unwrap();
        let (first_line, _headers, _body) = read_http_request(&mut sock).await;
        assert!(
            first_line.starts_with("GET /test_hydrax_key/drive/1AoUGIsQYRnnxm6eAdPng8IWWI0p-Ce3N "),
            "Unexpected request line: {}",
            first_line
        );

        let resp_body = r#"{"status":true,"slug":"5ac8581d66c11","status_video":"Ready"}"#;
        let resp = format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
            resp_body.len(),
            resp_body
        );
        sock.write_all(resp.as_bytes()).await.unwrap();
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&settings).unwrap();

    let url = remote_drive_with_base(
        &clients,
        &base,
        "test_hydrax_key",
        "https://player.abyssplayer.com",
        "https://drive.google.com/open?id=1AoUGIsQYRnnxm6eAdPng8IWWI0p-Ce3N",
    )
    .await
    .unwrap();

    srv.await.unwrap();
    assert_eq!(url, "https://player.abyssplayer.com/5ac8581d66c11");
}

#[tokio::test]
async fn test_mirrored_full_landing_to_mirstats_to_getlink_chain() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        let mut getlink_hits = 0;
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let (first_line, _hdrs, _body) = read_http_request(&mut sock).await;
            let body = if first_line.starts_with("GET /files/9004FE02/Ep08.mp4_links") {
                format!(
                    r#"<html><body><a id="download-link" href="{}/files/9004FE02/?hash=e750&dl=0">Click</a></body></html>"#,
                    base_srv
                )
            } else if first_line.starts_with("GET /files/9004FE02/?hash=e750&dl=0") {
                r#"<html><script>ajaxRequest.open("GET", "/mirstats.php?uid=9004FE02&tmpID=7d28&fn=Ep08.mp4", true);</script></html>"#.to_string()
            } else if first_line.starts_with("GET /mirstats.php?uid=9004FE02") {
                r#"
                <div id="done" style="display:none">0</div>
                <table><tbody>
                  <tr>
                    <td data-label="Host"><img alt="DoodStream"/></td>
                    <td data-label="File Link"><span>Not Available</span></td>
                    <td data-label="Upload Status"><img alt="Uploading"/><span>Uploading</span></td>
                  </tr>
                  <tr>
                    <td data-label="Host"><img alt="ByseSx"/></td>
                    <td data-label="File Link"><a href="/getlink/9004FE02/201/?hid=B1">Download</a></td>
                    <td data-label="Upload Status"><img alt="Success"/><span class="id_Success">Success</span></td>
                  </tr>
                  <tr>
                    <td data-label="Host"><img alt="VoeSx"/></td>
                    <td data-label="File Link"><span>Not Available</span></td>
                    <td data-label="Upload Status"><img alt="Uploading"/><span>Pending</span></td>
                  </tr>
                  <tr>
                    <td data-label="Host"><img alt="GoogleDrive"/></td>
                    <td data-label="File Link"><a href="/getlink/9004FE02/95/?hid=G1">Download</a></td>
                    <td data-label="Upload Status"><img alt="Success"/><span class="id_Success">Success</span></td>
                  </tr>
                  <tr>
                    <td data-label="Host"><img alt="VidaraSo"/></td>
                    <td data-label="File Link"><span>Not Available</span></td>
                    <td data-label="Upload Status"><img alt="Failed"/><span class="id_Failed">Failed</span></td>
                  </tr>
                </tbody></table>
                "#.to_string()
            } else if first_line.starts_with("GET /getlink/9004FE02/201/") {
                getlink_hits += 1;
                r#"<html><div class="highlight"><a href="https://bysewihe.com/e/BYSE999">Download</a></div></html>"#.to_string()
            } else if first_line.starts_with("GET /getlink/9004FE02/95/") {
                getlink_hits += 1;
                r#"<html><div class="highlight"><a href="https://drive.google.com/file/d/GD999/view">Download</a></div></html>"#.to_string()
            } else {
                panic!("Unexpected Mirrored request: {}", first_line);
            };

            let resp = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            if getlink_hits >= 2 {
                break;
            }
        }
    });

    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();

    let mirror_url = format!("{}/files/9004FE02/Ep08.mp4_links", base);
    let plan = jinwoo_uploader::providers::mirrored::MirrorPollPlan {
        server_priority: &["byse", "vidara", "voe"],
        expected_hosts: &["byse", "vidara", "googledrive"],
        download_host: Some("googledrive"),
    };
    let links = jinwoo_uploader::providers::mirrored::poll_and_extract_mirror_links_with_plan(
        &clients,
        &cfg,
        &base,
        &mirror_url,
        &plan,
    )
    .await
    .unwrap();

    srv.await.unwrap();
    assert_eq!(links["byse"].status, MirrorHostStatus::Success);
    assert_eq!(
        links["byse"].direct_or_fetch_url.as_deref(),
        Some("https://bysewihe.com/e/BYSE999")
    );
    assert_eq!(links["googledrive"].status, MirrorHostStatus::Success);
    assert_eq!(
        links["googledrive"].direct_or_fetch_url.as_deref(),
        Some("https://drive.google.com/file/d/GD999/view")
    );
    assert_eq!(links["vidara"].status, MirrorHostStatus::Failed);
    assert_eq!(links["voe"].status, MirrorHostStatus::Pending);
}

#[test]
fn test_mirrored_poll_plan_waits_for_voe_only_as_reserve() {
    use jinwoo_uploader::providers::mirrored::{
        MirrorHostEntry, MirrorPollPlan, is_poll_plan_satisfied,
    };
    use std::collections::HashMap;

    let mp4_plan = MirrorPollPlan {
        server_priority: &["byse", "vidara", "voe"],
        expected_hosts: &["byse", "vidara", "googledrive"],
        download_host: Some("googledrive"),
    };
    let mkv_plan = MirrorPollPlan {
        server_priority: &["vidara", "byse", "voe"],
        expected_hosts: &["vidara", "byse", "googledrive"],
        download_host: Some("googledrive"),
    };

    let make = |name: &str, status: MirrorHostStatus| {
        (
            name.to_string(),
            MirrorHostEntry {
                host_name: name.to_string(),
                status,
                direct_or_fetch_url: None,
            },
        )
    };

    // Screenshot scenario: byse & googledrive ready, voe still Pending -> done immediately!
    let mut m1 = HashMap::from([
        make("byse", MirrorHostStatus::Success),
        make("vidara", MirrorHostStatus::Success),
        make("voe", MirrorHostStatus::Pending),
        make("googledrive", MirrorHostStatus::Success),
    ]);
    assert!(is_poll_plan_satisfied(&m1, false, &mp4_plan));

    // Must still wait if primary byse is Pending even when vidara succeeded
    m1.insert("byse".into(), make("byse", MirrorHostStatus::Pending).1);
    assert!(!is_poll_plan_satisfied(&m1, false, &mp4_plan));

    // MKV: vidara Success + googledrive Success -> done immediately even if voe/byse Pending
    let mkv_ready = HashMap::from([
        make("vidara", MirrorHostStatus::Success),
        make("byse", MirrorHostStatus::Pending),
        make("voe", MirrorHostStatus::Pending),
        make("googledrive", MirrorHostStatus::Success),
    ]);
    assert!(is_poll_plan_satisfied(&mkv_ready, false, &mkv_plan));

    // Must wait for voe ONLY when both byse and vidara Failed
    let both_failed = HashMap::from([
        make("byse", MirrorHostStatus::Failed),
        make("vidara", MirrorHostStatus::Failed),
        make("voe", MirrorHostStatus::Pending),
        make("googledrive", MirrorHostStatus::Success),
    ]);
    assert!(!is_poll_plan_satisfied(&both_failed, false, &mp4_plan));
}

#[test]
fn test_dynamic_manifest_save_with_filter_json_md_and_both() {
    let manifest = EpisodeManifest {
        mode: "episode".to_string(),
        generated_at: "2026-11-23 23:40:00".to_string(),
        title: "JinwooStream_OJISANKW_08".to_string(),
        streaming_servers: vec![StreamingServerEntry {
            server: "Server 1".to_string(),
            dub: "Dub JP".to_string(),
            sub: "Sub ID".to_string(),
            provider: "byse".to_string(),
            url: "https://bysewihe.com/e/test123".to_string(),
        }],
        download_links: vec![],
        warnings: vec![],
    };

    let tmp = std::env::temp_dir().join(format!("jinwoo_save_test_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp).unwrap();

    // 1. Custom JSON path (Filter 1 without explicit extension -> appends .json)
    let p_json = tmp.join("custom_ep08");
    let saved_json = manifest.save_with_filter(&p_json, 1).unwrap();
    assert_eq!(saved_json, vec![tmp.join("custom_ep08.json")]);
    let json_txt = std::fs::read_to_string(&saved_json[0]).unwrap();
    assert!(json_txt.contains("JinwooStream_OJISANKW_08"));

    // 2. Markdown filter (Filter 2)
    let p_md = tmp.join("ringkasan_ep08");
    let saved_md = manifest.save_with_filter(&p_md, 2).unwrap();
    assert_eq!(saved_md, vec![tmp.join("ringkasan_ep08.md")]);
    let md_txt = std::fs::read_to_string(&saved_md[0]).unwrap();
    assert!(md_txt.contains("## STREAMING SERVERS"));

    // 3. Both formats (Filter 3)
    let p_both = tmp.join("paket_lengkap.json");
    let saved_both = manifest.save_with_filter(&p_both, 3).unwrap();
    assert_eq!(
        saved_both,
        vec![tmp.join("paket_lengkap.json"), tmp.join("paket_lengkap.md")]
    );
    assert!(tmp.join("paket_lengkap.json").exists());
    assert!(tmp.join("paket_lengkap.md").exists());

    // 4. JSON-only mode writers (`save_json` & `write_json_output`) never write .md
    let auto_dir = tmp.join("auto_json_only");
    let auto_json = manifest.write_json_output(&auto_dir).unwrap();
    assert!(auto_json.exists());
    assert_eq!(auto_json.extension().and_then(|e| e.to_str()), Some("json"));
    assert!(!auto_json.with_extension("md").exists());

    let manual_norm = manifest.save_json(&tmp.join("manual_ep08.md")).unwrap();
    assert_eq!(manual_norm, tmp.join("manual_ep08.json"));
    assert!(manual_norm.exists());
    assert!(!tmp.join("manual_ep08.md").exists());

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn test_full_width_progress_style_and_win32_multi_select_buffer() {
    use jinwoo_uploader::core::dialog::{parse_linux_multiline_paths, parse_win32_multi_select_buffer};
    use jinwoo_uploader::orchestrator::build_upload_progress_style;
    use std::path::{Path, PathBuf};

    // 1. Validate indicatif template syntax (full-width {wide_bar} + green percentage + cyan prefix)
    let _style = build_upload_progress_style().expect("progress bar template must be valid");

    // 2. Single file selection buffer: `D:\Anime\Ep08.mp4\0\0`
    let mut single: Vec<u16> = r"D:\Anime\Ep08.mp4".encode_utf16().collect();
    single.extend_from_slice(&[0, 0]);
    assert_eq!(
        parse_win32_multi_select_buffer(&single),
        vec![PathBuf::from(r"D:\Anime\Ep08.mp4")]
    );

    // 3. Multi-file selection buffer: `D:\Anime\0Ep07.mp4\0Ep08.mp4\0\0`
    let mut multi: Vec<u16> = Vec::new();
    multi.extend(r"D:\Anime".encode_utf16());
    multi.push(0);
    multi.extend("Ep07.mp4".encode_utf16());
    multi.push(0);
    multi.extend("Ep08.mp4".encode_utf16());
    multi.extend_from_slice(&[0, 0]);
    assert_eq!(
        parse_win32_multi_select_buffer(&multi),
        vec![
            Path::new(r"D:\Anime").join("Ep07.mp4"),
            Path::new(r"D:\Anime").join("Ep08.mp4"),
        ]
    );

    // 4. Linux zenity/kdialog multiline path parsing
    assert_eq!(
        parse_linux_multiline_paths("/home/user/Ep 07.mp4\n\n/home/user/Ep 08.mkv\n"),
        vec![
            PathBuf::from("/home/user/Ep 07.mp4"),
            PathBuf::from("/home/user/Ep 08.mkv"),
        ]
    );
}

#[test]
fn test_unlimited_mp4_mkv_episode_pairing_and_multi_drag() {
    use jinwoo_uploader::orchestrator::{expand_dragged_video_inputs, pair_episode_files};
    use std::path::Path;

    // 1. Pairing when user drags all MP4s first then all MKVs (unlimited multi-episode queue)
    let adir = if cfg!(windows) { Path::new(r"D:\Anime") } else { Path::new("/tmp/Anime") };
    let files = vec![
        adir.join("JinwooStream_OJISANKW_07_1080p_DubJP_SubID.mp4"),
        adir.join("JinwooStream_OJISANKW_08_1080p_DubJP_SubID.mp4"),
        adir.join("JinwooStream_OJISANKW_07_1080p_DubJP_MultiSub.mkv"),
        adir.join("JinwooStream_OJISANKW_08_1080p_DubJP_MultiSub.mkv"),
        adir.join("JinwooStream_OJISANKW_09_1080p_DubJP_MultiSub.mkv"),
        adir.join("JinwooStream_OJISANKW_09_1080p_DubJP_SubID.mp4"),
    ];

    let jobs = pair_episode_files(&files, false);
    assert_eq!(jobs.len(), 3);
    assert!(jobs[0].title_override.is_none());
    assert_eq!(jobs[0].mp4_path.as_ref().unwrap(), &files[0]);
    assert_eq!(jobs[0].mkv_path.as_ref().unwrap(), &files[2]);
    assert_eq!(jobs[1].mp4_path.as_ref().unwrap(), &files[1]);
    assert_eq!(jobs[1].mkv_path.as_ref().unwrap(), &files[3]);
    // Even if Ep 09 MKV was dragged before Ep 09 MP4, both pair into Ep #3 and MKV executes first.
    assert_eq!(jobs[2].mp4_path.as_ref().unwrap(), &files[5]);
    assert_eq!(jobs[2].mkv_path.as_ref().unwrap(), &files[4]);

    // 2. Multi-file quoted drag string + folder scanning
    let tmp = std::env::temp_dir().join(format!("jinwoo_drag_test_{}", uuid::Uuid::new_v4()));
    let folder = tmp.join("batch dir");
    std::fs::create_dir_all(&folder).unwrap();
    let f1 = tmp.join("Ep 01.mp4");
    let f2 = folder.join("Ep 01.mkv");
    let ignored = folder.join("notes.txt");
    std::fs::write(&f1, b"mp4").unwrap();
    std::fs::write(&f2, b"mkv").unwrap();
    std::fs::write(&ignored, b"txt").unwrap();

    let combined_drag = format!("\"{}\" \"{}\"", f1.display(), folder.display());
    let expanded = expand_dragged_video_inputs(&combined_drag);
    assert_eq!(expanded, vec![f1.clone(), f2.clone()]);

    // Also verify `file://` URI drag & drop (common on Linux file managers)
    if let (Ok(u1), Ok(u2)) = (url::Url::from_file_path(&f1), url::Url::from_file_path(&f2)) {
        let uri_drag = format!("{} {}", u1, u2);
        let uri_expanded = expand_dragged_video_inputs(&uri_drag);
        assert_eq!(uri_expanded, vec![f1, f2]);
    }

    let _ = std::fs::remove_dir_all(&tmp);
}

#[test]
fn test_mp4_server_1_fallback_priority_order() {
    use jinwoo_uploader::orchestrator::select_mirror_host_in_order;
    use jinwoo_uploader::providers::mirrored::MirrorHostEntry;
    use std::collections::HashMap;

    let domains = EmbedDomains::default();
    let mk = |name: &str, status: MirrorHostStatus, url: Option<&str>| {
        (
            name.to_string(),
            MirrorHostEntry {
                host_name: name.to_string(),
                status,
                direct_or_fetch_url: url.map(str::to_string),
            },
        )
    };

    // 1. >500 MB (byse_skipped = true) + vidara Success -> must pick Mirror Vidara (NOT direct Byse)
    let hosts_over_500 = HashMap::from([
        mk("vidara", MirrorHostStatus::Success, Some("https://vidaraa.cc/e/VID1")),
        mk("voe", MirrorHostStatus::Pending, None),
    ]);
    assert_eq!(
        select_mirror_host_in_order(&["byse", "vidara", "voe"], true, &hosts_over_500, &domains),
        Some(("vidara".to_string(), "https://vidaraa.cc/e/VID1".to_string()))
    );

    // 2. Byse Failed + Vidara Pending + Voe Success -> must pick Mirror Voe
    let hosts_voe_ready = HashMap::from([
        mk("byse", MirrorHostStatus::Failed, None),
        mk("vidara", MirrorHostStatus::Pending, None),
        mk("voe", MirrorHostStatus::Success, Some("https://voe.sx/e/VOE1")),
    ]);
    assert_eq!(
        select_mirror_host_in_order(&["byse", "vidara", "voe"], false, &hosts_voe_ready, &domains),
        Some(("voe".to_string(), "https://voe.sx/e/VOE1".to_string()))
    );

    // 3. Byse Failed + Vidara Failed + Voe Pending -> None (falls back to Direct Byse upload)
    let hosts_none_ready = HashMap::from([
        mk("byse", MirrorHostStatus::Failed, None),
        mk("vidara", MirrorHostStatus::Failed, None),
        mk("voe", MirrorHostStatus::Pending, None),
    ]);
    assert_eq!(
        select_mirror_host_in_order(&["byse", "vidara", "voe"], false, &hosts_none_ready, &domains),
        None
    );
}

#[test]
fn test_mkv_mirrored_30s_byse_fallback_rule() {
    use jinwoo_uploader::providers::mirrored::{
        MirrorHostEntry, MirrorPollPlan, is_poll_plan_satisfied_with_timing,
    };
    use std::collections::HashMap;
    use std::time::Duration;

    let mkv_plan = MirrorPollPlan {
        server_priority: &["vidara", "byse", "voe"],
        expected_hosts: &["vidara", "byse", "googledrive"],
        download_host: Some("googledrive"),
    };
    let make = |name: &str, status: MirrorHostStatus| {
        (
            name.to_string(),
            MirrorHostEntry {
                host_name: name.to_string(),
                status,
                direct_or_fetch_url: None,
            },
        )
    };
    let grace = Some(Duration::from_secs(30));

    // Vidara Pending, Byse Success, GoogleDrive Success -> < 30s still waits
    let m_ready = HashMap::from([
        make("vidara", MirrorHostStatus::Pending),
        make("byse", MirrorHostStatus::Success),
        make("voe", MirrorHostStatus::Pending),
        make("googledrive", MirrorHostStatus::Success),
    ]);
    assert!(!is_poll_plan_satisfied_with_timing(
        &m_ready,
        false,
        &mkv_plan,
        grace,
        Some(Duration::from_secs(29)),
    ));

    // >= 30s with Vidara still Pending + GoogleDrive Success -> done immediately to select Byse!
    assert!(is_poll_plan_satisfied_with_timing(
        &m_ready,
        false,
        &mkv_plan,
        grace,
        Some(Duration::from_secs(30)),
    ));

    // >= 30s when GoogleDrive is still Pending -> must keep waiting for GoogleDrive
    let mut m_gd_pending = m_ready.clone();
    m_gd_pending.insert("googledrive".into(), make("googledrive", MirrorHostStatus::Pending).1);
    assert!(!is_poll_plan_satisfied_with_timing(
        &m_gd_pending,
        false,
        &mkv_plan,
        grace,
        Some(Duration::from_secs(35)),
    ));
}

#[tokio::test]
async fn test_low_speed_upload_watchdog_aborts_and_breaks_retries() {
    use indicatif::ProgressBar;
    use jinwoo_uploader::core::http::is_provider_switch_abort;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicUsize;

    struct CleanupGuard(PathBuf);
    impl Drop for CleanupGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let temp_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("jinwoo_slow_test_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&temp_dir).unwrap();
    let _guard = CleanupGuard(temp_dir.clone());
    let file_path = temp_dir.join("slow_sample.mkv");
    // 6 MiB payload exceeds loopback socket buffer without taxing small C:\ temp volumes
    let payload = vec![0x5Au8; 6 * 1024 * 1024];
    std::fs::write(&file_path, &payload).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let upload_attempts = Arc::new(AtomicUsize::new(0));
    let upload_attempts_srv = Arc::clone(&upload_attempts);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let attempts = Arc::clone(&upload_attempts_srv);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                loop {
                    let Ok(n) = sock.read(&mut tmp).await else {
                        return;
                    };
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                }
                let header_str = String::from_utf8_lossy(&buf);
                let first_line = header_str.lines().next().unwrap_or("");
                if first_line.starts_with("GET /upload/server") {
                    let json = format!(
                        r#"{{"status":200,"result":{{"upload_server":"http://{}/slow_vid_up"}}}}"#,
                        addr
                    );
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                        json.len(),
                        json
                    );
                    let _ = sock.write_all(resp.as_bytes()).await;
                } else if first_line.starts_with("POST /slow_vid_up") {
                    attempts.fetch_add(1, Ordering::SeqCst);
                    // Hold socket open without draining body to simulate stalled/crawling upload
                    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
                }
            });
        }
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    settings.max_retries_per_chunk = 5;
    settings.stall_timeout_secs = 30;
    settings.min_upload_speed_kbps = 20_000; // 20 MiB/s threshold over 2s window
    settings.low_speed_window_secs = 2;

    let clients = HttpClients::new_no_proxy(&settings).unwrap();
    let domains = EmbedDomains::default();
    let pb = ProgressBar::hidden();
    pb.set_length(payload.len() as u64);

    let err = upload_vidara_with_base(
        &clients,
        &base,
        "vidkey",
        &domains,
        &settings,
        &file_path,
        "slow_sample.mkv",
        payload.len() as u64,
        Some(&pb),
    )
    .await
    .unwrap_err();

    assert!(
        is_provider_switch_abort(&err),
        "Expected LowSpeedAbortError / UploadStallError, got: {}",
        err
    );
    // Crucial: must break out of retry loop on attempt 1 so system immediately switches to Byse!
    assert_eq!(upload_attempts.load(Ordering::SeqCst), 1);

    srv.abort();
    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[tokio::test]
async fn test_mp4_presave_recheck_pending_gdrive_resolves_fast() {
    use jinwoo_uploader::orchestrator::recheck_pending_mirror_gdrive_with_origin;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        for _ in 0..4 {
            let (mut sock, _) = listener.accept().await.unwrap();
            let (first_line, _hdrs, _body) = read_http_request(&mut sock).await;
            let body = if first_line.starts_with("GET /files/ABCD1234/Ep12.mp4_links") {
                format!(
                    r#"<html><a id="download-link" href="{}/files/ABCD1234/?hash=111">dl</a></html>"#,
                    base_srv
                )
            } else if first_line.starts_with("GET /files/ABCD1234/?hash=111") {
                r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=ABCD1234", true);</script>"#.to_string()
            } else if first_line.starts_with("GET /mirstats.php?uid=ABCD1234") {
                r#"
                <div id="done" style="display:none">0</div>
                <table><tbody>
                  <tr>
                    <td data-label="Host"><img alt="GoogleDrive"/></td>
                    <td data-label="File Link"><a href="/getlink/ABCD1234/95/?hid=GD1">Download</a></td>
                    <td data-label="Upload Status"><span class="id_Success">Success</span></td>
                  </tr>
                </tbody></table>
                "#
                .to_string()
            } else if first_line.starts_with("GET /getlink/ABCD1234/95/") {
                r#"<div class="highlight"><a href="https://drive.google.com/file/d/PRESAVE_OK/view">Go</a></div>"#.to_string()
            } else {
                panic!("Unexpected request: {}", first_line);
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
        }
    });

    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let mirror_url = format!("{}/files/ABCD1234/Ep12.mp4_links", base);

    let resolved = recheck_pending_mirror_gdrive_with_origin(&clients, &cfg, &base, &mirror_url).await;
    srv.await.unwrap();
    assert_eq!(
        resolved.as_deref(),
        Some("https://drive.google.com/file/d/PRESAVE_OK/view")
    );
}

#[tokio::test]
async fn test_gdrive_401_on_init_triggers_force_refresh_and_succeeds() {
    use jinwoo_uploader::providers::gdrive::{TokenAuthExpiredError, is_token_auth_expired};

    assert!(is_token_auth_expired(&anyhow::Error::new(
        TokenAuthExpiredError("invalid_grant".into())
    )));

    let temp_dir = std::env::temp_dir().join(format!("jinwoo_gdrive_401_{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&temp_dir).unwrap();
    let file_path = temp_dir.join("Ep_401_Test.mp4");
    let payload = b"hello_gdrive_401_recovery".to_vec();
    std::fs::write(&file_path, &payload).unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let (first_line, headers, _body) = read_http_request(&mut sock).await;
            let auth_hdr = headers
                .lines()
                .find(|l| l.to_ascii_lowercase().starts_with("authorization:"))
                .unwrap_or("");

            if first_line.starts_with("GET /drive/v3/files?") {
                if !auth_hdr.contains("fresh_token") {
                    let body = r#"{"error":{"code":401,"message":"Invalid Credentials"}}"#;
                    let resp = format!(
                        "HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let body = r#"{"files":[{"id":"FOLDER_401"}]}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            } else if first_line.starts_with("POST /upload/drive/v3/files?uploadType=resumable") {
                let loc = format!("http://{}/resumable/s401", addr);
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nLocation: {}\r\nContent-Length: 0\r\n\r\n",
                    loc
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if first_line.starts_with("PUT /resumable/s401") {
                let body = r#"{"id":"GDRIVE_REAUTH_OK"}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if first_line.starts_with("POST /drive/v3/files/GDRIVE_REAUTH_OK/permissions") {
                sock.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\n{}")
                    .await
                    .unwrap();
                break;
            }
        }
    });

    let mut settings = UploadSettings::default();
    settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&settings).unwrap();
    let oauth = OAuthClientConfig {
        client_id: "cid".into(),
        client_secret: "csec".into(),
        auth_uri: "http://localhost/auth".into(),
        token_uri: format!("{}/token", base),
        redirect_uris: vec!["http://localhost".into()],
    };
    let endpoints = GDriveEndpoints {
        api_base: base.clone(),
        upload_base: base.clone(),
        oauth_token_url: format!("{}/token", base),
    };

    let force_called = Arc::new(AtomicBool::new(false));
    let force_called_cb = Arc::clone(&force_called);

    let url = upload_google_drive_with_endpoints(
        &clients,
        &oauth,
        &endpoints,
        &settings,
        &file_path,
        "Ep_401_Test.mp4",
        payload.len() as u64,
        None,
        move |force| {
            let fc = Arc::clone(&force_called_cb);
            async move {
                if force {
                    fc.store(true, Ordering::SeqCst);
                    Ok("fresh_token".to_string())
                } else {
                    Ok("expired_token".to_string())
                }
            }
        },
    )
    .await
    .unwrap();

    srv.await.unwrap();
    assert!(force_called.load(Ordering::SeqCst));
    assert_eq!(url, "https://drive.google.com/file/d/GDRIVE_REAUTH_OK/view");
    let _ = std::fs::remove_dir_all(&temp_dir);
}

#[test]
fn test_resolve_existing_path_handles_moved_key_drive_api_folder() {
    use jinwoo_uploader::providers::gdrive::resolve_existing_path_from;
    use std::path::PathBuf;

    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("jinwoo_reloc_test_{}", uuid::Uuid::new_v4()));
    let rust_cwd = root.join("Rust_version_1.0");
    let relocated_dir = root.join("Key Drive API");
    std::fs::create_dir_all(&rust_cwd).unwrap();
    std::fs::create_dir_all(&relocated_dir).unwrap();
    let _guard = Cleanup(root);

    let actual_file = relocated_dir.join("client_secret_demo.json");
    std::fs::write(&actual_file, b"{}").unwrap();

    // Even if config has an outdated absolute path (e.g. inside Go_version_1.0),
    // fallback locates `../Key Drive API/client_secret_demo.json` relative to Rust cwd.
    let stale_abs = r"D:\Old\Location\Key Drive API\client_secret_demo.json";
    let resolved = resolve_existing_path_from(stale_abs, &rust_cwd);
    assert!(resolved.exists(), "Expected relocated file to resolve, got {:?}", resolved);
    assert_eq!(
        std::fs::canonicalize(&resolved).unwrap(),
        std::fs::canonicalize(&actual_file).unwrap()
    );
}

#[tokio::test]
async fn test_mirrored_redriver_filename_in_row_does_not_shadow_real_hosts() {
    // Reproduces Screenshot bug: anime titles containing substring `drive` (e.g. `REDRIVER`,
    // `Overdrive`) inside landing `<div class="row">` or table cells must NEVER be mistaken for
    // `googledrive:Pending`, and polling must follow `a#download-link` -> `mirstats.php`.
    let landing_with_row_filename = r#"
    <html><body>
      <div class="row"><h3>JinwooStream_REDRIVER_21_1080p_DubJP_SubID.mp4</h3></div>
      <div class="row"><a id="download-link" href="/files/D6D9954E/?hash=abc&dl=0">Download</a></div>
    </body></html>
    "#;
    assert!(
        parse_mirror_status_html(landing_with_row_filename).is_empty(),
        "Bootstrap .row containing REDRIVER filename must not parse as GoogleDrive host"
    );

    // Even inside `mirstats.php` table rows, a hidden/form filename like FilesDLi must not trigger googledrive
    let mirstats_with_redriver_fn = r#"
    <div id="done">1</div>
    <table class="hoverable"><tbody>
      <tr>
        <td data-label="Host"><img alt="FilesDLi"/></td>
        <td data-label="File Link"><input type="hidden" name="fn" value="JinwooStream_REDRIVER_21_1080p_DubJP_SubID.mp4"/></td>
        <td data-label="Upload Status"><span class="id_Success">Success</span></td>
      </tr>
    </tbody></table>
    "#;
    assert!(
        parse_mirror_status_html(mirstats_with_redriver_fn).is_empty(),
        "FilesDLi row holding REDRIVER filename must not parse as googledrive"
    );

    // Full end-to-end chain with REDRIVER landing page -> download-link -> mirstats -> getlink
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        let mut getlink_hits = 0;
        loop {
            let (mut sock, _) = listener.accept().await.unwrap();
            let (first_line, _hdrs, _body) = read_http_request(&mut sock).await;
            let body = if first_line.starts_with("GET /files/D6D9954E/JinwooStream_REDRIVER_21") {
                format!(
                    r#"<html><body>
                      <div class="row">JinwooStream_REDRIVER_21_1080p_DubJP_SubID.mp4</div>
                      <a id="download-link" href="{}/files/D6D9954E/?hash=red1">Click</a>
                    </body></html>"#,
                    base_srv
                )
            } else if first_line.starts_with("GET /files/D6D9954E/?hash=red1") {
                r#"<script>ajaxRequest.open("GET", "/mirstats.php?uid=D6D9954E", true);</script>"#.to_string()
            } else if first_line.starts_with("GET /mirstats.php?uid=D6D9954E") {
                r#"
                <div id="done">1</div>
                <table class="hoverable"><tbody>
                  <tr>
                    <td data-label="Host"><img alt="ByseSx"/></td>
                    <td data-label="File Link"><a href="/getlink/D6D9954E/201/">Download</a></td>
                    <td data-label="Upload Status"><span class="id_Success">Success</span></td>
                  </tr>
                  <tr>
                    <td data-label="Host"><img alt="VidaraSo"/></td>
                    <td data-label="File Link"><a href="/getlink/D6D9954E/202/">Download</a></td>
                    <td data-label="Upload Status"><span class="id_Success">Success</span></td>
                  </tr>
                  <tr>
                    <td data-label="Host"><img alt="VoeSx"/></td>
                    <td data-label="File Link"><a href="/getlink/D6D9954E/156/">Download</a></td>
                    <td data-label="Upload Status"><span class="id_Success">Success</span></td>
                  </tr>
                  <tr>
                    <td data-label="Host"><img alt="GoogleDrive"/></td>
                    <td data-label="File Link"><a href="/getlink/D6D9954E/95/">Download</a></td>
                    <td data-label="Upload Status"><span class="id_Success">Success</span></td>
                  </tr>
                </tbody></table>
                "#
                .to_string()
            } else if first_line.starts_with("GET /getlink/D6D9954E/201/") {
                getlink_hits += 1;
                r#"<div class="highlight"><a href="https://bysewihe.com/e/RED_BYSE">Go</a></div>"#.to_string()
            } else if first_line.starts_with("GET /getlink/D6D9954E/202/") {
                getlink_hits += 1;
                r#"<div class="highlight"><a href="https://vidaraa.cc/e/RED_VID">Go</a></div>"#.to_string()
            } else if first_line.starts_with("GET /getlink/D6D9954E/156/") {
                getlink_hits += 1;
                r#"<div class="highlight"><a href="https://voe.sx/e/RED_VOE">Go</a></div>"#.to_string()
            } else if first_line.starts_with("GET /getlink/D6D9954E/95/") {
                getlink_hits += 1;
                r#"<div class="highlight"><a href="https://drive.google.com/file/d/RED_GD/view">Go</a></div>"#.to_string()
            } else {
                panic!("Unexpected request: {}", first_line);
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).await.unwrap();
            if getlink_hits >= 4 {
                break;
            }
        }
    });

    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let mirror_url = format!("{}/files/D6D9954E/JinwooStream_REDRIVER_21_1080p_DubJP_SubID.mp4_links", base);
    let plan = jinwoo_uploader::providers::mirrored::MirrorPollPlan {
        server_priority: &["byse", "vidara", "voe"],
        expected_hosts: &["byse", "vidara", "googledrive"],
        download_host: Some("googledrive"),
    };
    let links = jinwoo_uploader::providers::mirrored::poll_and_extract_mirror_links_with_plan(
        &clients,
        &cfg,
        &base,
        &mirror_url,
        &plan,
    )
    .await
    .unwrap();

    srv.await.unwrap();
    assert_eq!(links["byse"].direct_or_fetch_url.as_deref(), Some("https://bysewihe.com/e/RED_BYSE"));
    assert_eq!(links["vidara"].direct_or_fetch_url.as_deref(), Some("https://vidaraa.cc/e/RED_VID"));
    assert_eq!(links["voe"].direct_or_fetch_url.as_deref(), Some("https://voe.sx/e/RED_VOE"));
    assert_eq!(links["googledrive"].direct_or_fetch_url.as_deref(), Some("https://drive.google.com/file/d/RED_GD/view"));
}

#[test]
fn test_batch_rar_mp4_mkv_parsing_and_per_pair_grouping() {
    use jinwoo_uploader::orchestrator::{batch_job_label, pair_batch_files};

    // 1. Metadata parsing for `_Mp4.rar`, `_Mkv.rar`, and plain `.rar`
    let mp4_rar = parse_media_identifier("JinwooStream_DABODEKINAI_07-12_1080p_DubJP_SubID_Mp4.rar");
    assert_eq!(mp4_rar.clean_title, "JinwooStream_DABODEKINAI_07-12");
    assert_eq!(mp4_rar.format, "Mp4");
    assert_eq!(mp4_rar.resolution, "1080p");
    assert_eq!(mp4_rar.dub, "Dub JP");
    assert_eq!(mp4_rar.sub, "Sub ID");
    assert_eq!(mp4_rar.download_label, "DubJP - SubID");

    let mkv_rar = parse_media_identifier("JinwooStream_DABODEKINAI_07-12_1080p_DubJP_SubIDEN_Mkv.rar");
    assert_eq!(mkv_rar.clean_title, "JinwooStream_DABODEKINAI_07-12");
    assert_eq!(mkv_rar.format, "Mkv");
    assert_eq!(mkv_rar.resolution, "1080p");
    assert_eq!(mkv_rar.dub, "Dub JP");
    assert_eq!(mkv_rar.sub, "Sub ID EN");
    assert_eq!(mkv_rar.download_label, "DubJP - SubIDEN");

    let plain_rar = parse_media_identifier("JinwooStream_DABODEKINAI_OST_1080p.rar");
    assert_eq!(plain_rar.format, "Rar");

    // 2. Pairing batch archives per episode range (even in interleaved order)
    let bdir = if cfg!(windows) { std::path::Path::new(r"D:\Batch") } else { std::path::Path::new("/tmp/Batch") };
    let files = vec![
        bdir.join("JinwooStream_DABODEKINAI_01-06_1080p_DubJP_SubID_Mp4.rar"),
        bdir.join("JinwooStream_DABODEKINAI_07-12_1080p_DubJP_SubID_Mp4.rar"),
        bdir.join("JinwooStream_DABODEKINAI_07-12_1080p_DubJP_SubIDEN_Mkv.rar"),
        bdir.join("JinwooStream_DABODEKINAI_01-06_1080p_DubJP_SubIDEN_Mkv.rar"),
        // Hyphenated pair & standalone archive
        bdir.join("JinwooStream-OTHER-13-24-1080p-DubJP-SubID-Mp4.rar"),
        bdir.join("JinwooStream-OTHER-13-24-1080p-DubJP-SubIDEN-Mkv.rar"),
        bdir.join("JinwooStream_BONUS_SP.rar"),
    ];

    let groups = pair_batch_files(&files, true);
    assert_eq!(groups.len(), 4);

    assert_eq!(batch_job_label(&groups[0], 1), "JinwooStream_DABODEKINAI_01-06");
    assert_eq!(groups[0].mp4_path.as_ref().unwrap(), &files[0]);
    assert_eq!(groups[0].mkv_path.as_ref().unwrap(), &files[3]);
    assert!(groups[0].extra_files.is_empty());

    assert_eq!(batch_job_label(&groups[1], 2), "JinwooStream_DABODEKINAI_07-12");
    assert_eq!(groups[1].mp4_path.as_ref().unwrap(), &files[1]);
    assert_eq!(groups[1].mkv_path.as_ref().unwrap(), &files[2]);

    assert_eq!(groups[2].mp4_path.as_ref().unwrap(), &files[4]);
    assert_eq!(groups[2].mkv_path.as_ref().unwrap(), &files[5]);

    assert!(groups[3].mp4_path.is_none());
    assert!(groups[3].mkv_path.is_none());
    assert_eq!(groups[3].extra_files, vec![files[6].clone()]);
}

#[test]
fn test_folder_scan_recursive_mp4_mkv_and_metadata_inheritance() {
    use jinwoo_uploader::orchestrator::{
        FolderMediaRole, detect_folder_role, episode_job_label, expand_folder_video_inputs,
        pair_episode_files, parse_media_meta_with_folder_context,
    };
    use std::path::PathBuf;

    struct Cleanup(PathBuf);
    impl Drop for Cleanup {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("jinwoo_folder_test_{}", uuid::Uuid::new_v4()));
    let mp4_dir = root.join("JinwooStream_KKSDAN_01-06_1080p_DubJP_SubID_Mp4");
    let mkv_dir = root.join("JinwooStream_KKSDAN_01-06_1080p_DubJP_MultiSub_Mkv");
    std::fs::create_dir_all(&mp4_dir).unwrap();
    std::fs::create_dir_all(&mkv_dir).unwrap();
    let _guard = Cleanup(root.clone());

    assert_eq!(detect_folder_role(&mp4_dir), FolderMediaRole::Mp4);
    assert_eq!(detect_folder_role(&mkv_dir), FolderMediaRole::Mkv);

    // Ep 1: full filename inside tagged folder
    let mp4_1 = mp4_dir.join("JinwooStream_KKSDAN_01_1080p_DubJP_SubID.mp4");
    let mkv_1 = mkv_dir.join("JinwooStream_KKSDAN_01_1080p_DubJP_MultiSub.mkv");
    // Ep 2 & Ep 10: short filenames (`02.mp4`, `Ep 02.mkv`, `10.mp4`, `10.mkv`) testing natural sort + folder inheritance
    let mp4_2 = mp4_dir.join("02.mp4");
    let mkv_2 = mkv_dir.join("Ep 02.mkv");
    let mp4_10 = mp4_dir.join("10.mp4");
    let mkv_10 = mkv_dir.join("10.mkv");
    for p in [&mp4_1, &mkv_1, &mp4_2, &mkv_2, &mp4_10, &mkv_10] {
        std::fs::write(p, b"video").unwrap();
    }

    // Scanning parent root directory recursively finds all 6 videos in natural episode order
    let scanned = expand_folder_video_inputs(&[root.clone()]);
    assert_eq!(scanned.len(), 6);

    let jobs = pair_episode_files(&scanned, false);
    assert_eq!(jobs.len(), 3);

    // Order must be 01 -> 02 -> 10 (natural sort, not 01 -> 10 -> 02)
    assert_eq!(episode_job_label(&jobs[0], 1), "JinwooStream_KKSDAN_01");
    assert_eq!(jobs[0].mp4_path.as_ref().unwrap(), &mp4_1);
    assert_eq!(jobs[0].mkv_path.as_ref().unwrap(), &mkv_1);

    assert_eq!(episode_job_label(&jobs[1], 2), "JinwooStream_KKSDAN_02");
    assert_eq!(jobs[1].mp4_path.as_ref().unwrap(), &mp4_2);
    assert_eq!(jobs[1].mkv_path.as_ref().unwrap(), &mkv_2);

    assert_eq!(episode_job_label(&jobs[2], 3), "JinwooStream_KKSDAN_10");
    assert_eq!(jobs[2].mp4_path.as_ref().unwrap(), &mp4_10);
    assert_eq!(jobs[2].mkv_path.as_ref().unwrap(), &mkv_10);

    // Verify metadata inheritance from `_Mp4` / `_Mkv` folder names on short filenames
    let m2_mp4 = parse_media_meta_with_folder_context(&mp4_2, None);
    assert_eq!(m2_mp4.clean_title, "JinwooStream_KKSDAN_02");
    assert_eq!(m2_mp4.resolution, "1080p");
    assert_eq!(m2_mp4.dub, "Dub JP");
    assert_eq!(m2_mp4.sub, "Sub ID");
    assert_eq!(m2_mp4.download_label, "DubJP - SubID");

    let m2_mkv = parse_media_meta_with_folder_context(&mkv_2, None);
    assert_eq!(m2_mkv.clean_title, "JinwooStream_KKSDAN_02");
    assert_eq!(m2_mkv.dub, "Dub JP");
    assert_eq!(m2_mkv.sub, "Multi Sub");
    assert_eq!(m2_mkv.download_label, "DubJP - MultiSub");
}

#[tokio::test]
async fn test_acefile_cookie_expiry_detection_and_backfill_conversion() {
    use jinwoo_uploader::orchestrator::{
        PendingAcefileItem, convert_pending_acefile_for_manifest_with_history,
    };
    use jinwoo_uploader::providers::acefile::{
        is_acefile_cookie_error, looks_like_cookie_string, verify_acefile_session_with_url,
    };

    assert!(looks_like_cookie_string("ps_sess=abc; ace_csrf=xyz"));
    assert!(!looks_like_cookie_string("https://acefile.co/f/12345/demo"));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let base_srv = base.clone();

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let (first_line, headers, _body) = read_http_request(&mut sock).await;
            let hdr_low = headers.to_ascii_lowercase();

            if first_line.starts_with("GET /upload/remote") {
                if hdr_low.contains("ps_sess=valid_sess") {
                    let body = format!(r#"<form action="{}/upload/process_remote_upload"></form>"#, base_srv);
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let body = "<html><title>Just a moment...</title>Cloudflare</html>";
                    let resp = format!(
                        "HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            } else if first_line.starts_with("POST /upload/process_remote_upload") {
                if !hdr_low.contains("ps_sess=valid_sess") {
                    let body = r#"{"error":1,"msg":"Invalid CSRF token or login required"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let body = r#"{"error":0,"link":"https:\/\/acefile.co\/f\/999999\/backfilled-ep01","msg":"operation success"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            } else if first_line.starts_with("GET /ouo/api/ouokey?s=") {
                let body = "https://ouo.io/aceback";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        }
    });

    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    cfg.web_sessions.acefile_cookie = "ps_sess=stale; ace_csrf=old_csrf".to_string();
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/upload/process_remote_upload", base));
    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();

    // 1. Expired cookie fails preflight check with `AcefileCookieInvalidError`
    let preflight_err = verify_acefile_session_with_url(&clients, &cfg, &format!("{}/upload/remote", base))
        .await
        .unwrap_err();
    assert!(is_acefile_cookie_error(&preflight_err));

    // 2. Expired cookie fails POST remote upload with `AcefileCookieInvalidError`
    let remote_err = remote_from_gdrive_with_endpoint(
        &clients,
        &format!("{}/upload/process_remote_upload", base),
        &base,
        &cfg.web_sessions.acefile_cookie,
        "https://drive.google.com/file/d/1PID-JhgJqDHOmsTOm0ICAWvL0eKWR05D/view",
    )
    .await
    .unwrap_err();
    assert!(is_acefile_cookie_error(&remote_err));

    // 3. Updated cookie passes preflight AND backfills pending Google Drive links into manifest
    cfg.web_sessions.acefile_cookie = "ps_sess=valid_sess; ace_csrf=fresh_csrf".to_string();
    verify_acefile_session_with_url(&clients, &cfg, &format!("{}/upload/remote", base))
        .await
        .unwrap();

    let mut manifest = EpisodeManifest {
        mode: "episode".to_string(),
        generated_at: "2026-12-01 06:00:00".to_string(),
        title: "JinwooStream_KKSDAN_01".to_string(),
        streaming_servers: vec![],
        download_links: vec![DownloadGroupEntry {
            resolution: "1080p".to_string(),
            format: "Mp4".to_string(),
            size: "275.83 MB".to_string(),
            size_bytes: 289_228_718,
            dub: "Dub JP".to_string(),
            sub: "Sub ID".to_string(),
            dub_sub_label: "DubJP - SubID".to_string(),
            links: vec![DownloadLinkItem {
                provider: "Mirror".to_string(),
                url: "https://ouo.io/m1".to_string(),
                raw_url: "https://www.mirrored.to/files/8EC7981E/ep01.mp4_links".to_string(),
            }],
        }],
        warnings: vec!["Acefile remote otomatis dilewati/gagal untuk ep01.mp4: expired".to_string()],
    };
    let mut pending = vec![PendingAcefileItem {
        download_group_index: 0,
        file_name: "ep01.mp4".to_string(),
        file_size: 289_228_718,
        gdrive_url: "https://drive.google.com/file/d/1wNjEAmi1d3yxfKzakugVhisTw-Pl6Pxi/view".to_string(),
    }];

    // Call convert_pending_acefile_for_manifest_with_history(..., None) so test doesn't touch real upload_history.json
    let converted =
        convert_pending_acefile_for_manifest_with_history(&clients, &cfg, &mut manifest, &mut pending, None)
            .await;
    assert_eq!(converted, 1);
    assert!(pending.is_empty());
    assert_eq!(manifest.download_links[0].links.len(), 2);
    assert_eq!(manifest.download_links[0].links[1].provider, "Acefile");
    assert_eq!(
        manifest.download_links[0].links[1].raw_url,
        "https://acefile.co/f/999999/backfilled-ep01"
    );
    assert!(
        !manifest.warnings.iter().any(|w| w.contains("Acefile remote otomatis")),
        "Stale Acefile warning should be cleaned after successful backfill"
    );

    srv.abort();
}

#[tokio::test]
async fn test_acefile_altlogin_post_probe_and_config_hot_reload() {
    use jinwoo_uploader::providers::acefile::{
        is_acefile_cookie_error, remote_from_gdrive_with_endpoint,
        verify_acefile_session_with_endpoints,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let (first_line, headers, body) = read_http_request(&mut sock).await;
            let hdr_low = headers.to_ascii_lowercase();
            let body_str = String::from_utf8_lossy(&body);

            if first_line.starts_with("GET /upload/remote") {
                if hdr_low.contains("ps_sess=dead_altlogin") {
                    // Simulate Acefile redirect to HTTP 200 https://account.acefile.co/altlogin/?token=...
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://{}/altlogin/?token=abc123\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                        addr
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let html = r#"<script>var csrf_hash = "fresh_csrf_99"; $.post('/upload/process_remote_upload');</script>"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                        html.len(),
                        html
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            } else if first_line.starts_with("GET /altlogin/") {
                let html = r#"<!DOCTYPE html><html><title>AceFile</title><body><button id="gb_login_btn">LOGIN RCLONE</button></body></html>"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                    html.len(),
                    html
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if first_line.starts_with("POST /upload/process_remote_upload") {
                if hdr_low.contains("ps_sess=dead_altlogin") {
                    let resp = format!(
                        "HTTP/1.1 302 Found\r\nLocation: http://{}/altlogin/?token=abc123\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                        addr
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else if body_str.contains("ctoken=stale_csrf") {
                    let err_html = "<!DOCTYPE html><html><h1>Error</h1><p>The action you have requested is not allowed.</p></html>";
                    let resp = format!(
                        "HTTP/1.1 403 Forbidden\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                        err_html.len(),
                        err_html
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else if body_str.contains("id=jinwoo_probe_000000000") {
                    let json = r#"{"error":1,"erLev":"getInf","msg":"File not found: jinwoo_probe_000000000.","token":"fresh_csrf_99"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        json.len(),
                        json
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let json = r#"{"error":0,"link":"https:\/\/acefile.co\/f\/888777\/refreshed-ok","msg":"operation success","token":"fresh_csrf_99"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        json.len(),
                        json
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            }
        }
    });

    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    cfg.web_sessions.acefile_cookie = "ps_sess=dead_altlogin; ace_csrf=old".to_string();
    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();
    let get_url = format!("{}/upload/remote", base);
    let post_url = format!("{}/upload/process_remote_upload", base);

    // 1. /altlogin/ redirect with HTTP 200 HTML must be caught upfront by verify_acefile_session
    let alt_err = verify_acefile_session_with_endpoints(&clients, &cfg, &get_url, Some(&post_url))
        .await
        .unwrap_err();
    assert!(is_acefile_cookie_error(&alt_err), "altlogin must fail session check: {}", alt_err);

    // 2. Active session passes GET + POST probe and refreshes rotated ace_csrf
    cfg.web_sessions.acefile_cookie = "ps_sess=alive; ace_csrf=stale_csrf".to_string();
    let rotated = verify_acefile_session_with_endpoints(&clients, &cfg, &get_url, Some(&post_url))
        .await
        .unwrap();
    assert!(rotated.as_deref().unwrap_or("").contains("ace_csrf=fresh_csrf_99"));

    // 3. Stale ace_csrf with valid ps_sess auto-refreshes via GET /upload/remote and succeeds
    let link = remote_from_gdrive_with_endpoint(
        &clients,
        &post_url,
        &base,
        "ps_sess=alive; ace_csrf=stale_csrf",
        "https://drive.google.com/file/d/1wNjEAmi1d3yxfKzakugVhisTw-Pl6Pxi/view",
    )
    .await
    .unwrap();
    assert_eq!(link, "https://acefile.co/f/888777/refreshed-ok");

    // 4. Mid-run config.json hot-reload detects external cookie edits
    let tmp_dir = std::env::temp_dir().join(format!(
        "jinwoo_cfg_reload_{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&tmp_dir).unwrap();
    let cfg_path = tmp_dir.join("config.json");
    let mut running_cfg = AppConfig::default();
    running_cfg.save_acefile_cookie(&cfg_path, "ps_sess=old_cookie; ace_csrf=old").unwrap();
    assert!(!running_cfg.sync_acefile_cookie_from_path(&cfg_path));

    // Simulate user saving a new acefile_cookie in config.json during Episode 2 upload
    let mut edited = AppConfig::load_from(&cfg_path).unwrap();
    edited.web_sessions.acefile_cookie = "ps_sess=brand_new_cookie; ace_csrf=new_csrf".to_string();
    edited.save_to(&cfg_path).unwrap();

    assert!(running_cfg.sync_acefile_cookie_from_path(&cfg_path));
    assert_eq!(
        running_cfg.web_sessions.acefile_cookie,
        "ps_sess=brand_new_cookie; ace_csrf=new_csrf"
    );
    assert!(!running_cfg.sync_acefile_cookie_from_path(&cfg_path));

    let _ = std::fs::remove_dir_all(&tmp_dir);
    srv.abort();
}

#[test]
fn test_when_done_action_options_and_commands() {
    use jinwoo_uploader::core::power::{WhenDoneAction, execute_when_done};

    assert_eq!(WhenDoneAction::default(), WhenDoneAction::DoNothing);
    assert_eq!(WhenDoneAction::ALL[0], WhenDoneAction::DoNothing);
    assert_eq!(WhenDoneAction::ALL.len(), 7);
    assert_eq!(WhenDoneAction::DoNothing.label(), "Do nothing (Default)");
    assert!(!WhenDoneAction::DoNothing.skips_blocking_end_prompt());

    #[cfg(windows)]
    {
        assert_eq!(
            WhenDoneAction::Shutdown.command_spec(),
            Some(("shutdown", &["/s", "/t", "30"][..]))
        );
        assert_eq!(
            WhenDoneAction::Hibernate.command_spec(),
            Some(("shutdown", &["/h"][..]))
        );
        assert_eq!(
            WhenDoneAction::LockSystem.command_spec(),
            Some(("rundll32.exe", &["user32.dll,LockWorkStation"][..]))
        );
        assert_eq!(
            WhenDoneAction::LogOff.command_spec(),
            Some(("shutdown", &["/l"][..]))
        );
        assert_eq!(WhenDoneAction::Sleep.command_spec(), None);
    }
    #[cfg(target_os = "linux")]
    {
        assert_eq!(
            WhenDoneAction::Shutdown.command_spec(),
            Some(("systemctl", &["poweroff"][..]))
        );
        assert_eq!(
            WhenDoneAction::Sleep.command_spec(),
            Some(("systemctl", &["suspend"][..]))
        );
        assert_eq!(
            WhenDoneAction::Hibernate.command_spec(),
            Some(("systemctl", &["hibernate"][..]))
        );
        assert_eq!(
            WhenDoneAction::LockSystem.command_spec(),
            Some(("loginctl", &["lock-session"][..]))
        );
        assert_eq!(
            WhenDoneAction::LogOff.command_spec(),
            Some(("loginctl", &["terminate-session", "self"][..]))
        );
    }
    assert_eq!(WhenDoneAction::QuitApp.command_spec(), None);
    assert!(WhenDoneAction::Shutdown.skips_blocking_end_prompt());
    assert!(WhenDoneAction::QuitApp.skips_blocking_end_prompt());

    // Safe non-power execution paths
    assert!(!execute_when_done(WhenDoneAction::DoNothing).unwrap());
    assert!(execute_when_done(WhenDoneAction::QuitApp).unwrap());
}

#[tokio::test]
async fn test_acefile_outage_resilience_and_gdplayer_backfill() {
    use jinwoo_uploader::orchestrator::{
        DriveCopyProvider, PendingDriveCopyItem, convert_pending_drive_copies_for_manifest_with_history,
    };
    use jinwoo_uploader::providers::{acefile, gdplayer};

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{}", addr);
    let ace_alive = Arc::new(AtomicBool::new(false));
    let ace_alive_srv = Arc::clone(&ace_alive);

    let srv = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let is_alive = ace_alive_srv.load(Ordering::SeqCst);
            let (first_line, headers, _body) = read_http_request(&mut sock).await;
            let hdr_low = headers.to_ascii_lowercase();

            if first_line.starts_with("POST /ace/upload/process_remote_upload") {
                if !is_alive {
                    let err522 = "<html><title>Connection timed out Error code 522</title></html>";
                    let resp = format!(
                        "HTTP/1.1 522 Connection Timed Out\r\nConnection: close\r\nContent-Type: text/html\r\nContent-Length: {}\r\n\r\n{}",
                        err522.len(),
                        err522
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else if !hdr_low.contains("ps_sess=alive_ace") {
                    let j = r#"{"error":1,"msg":"Please login first"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        j.len(),
                        j
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let j = r#"{"error":0,"link":"https://acefile.co/f/recovered1/jinwoostream-mkv"}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{}",
                        j.len(),
                        j
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            } else if first_line.starts_with("GET /ace/upload/remote") {
                if !is_alive {
                    let err522 = "<html><title>Connection timed out Error code 522</title></html>";
                    let resp = format!(
                        "HTTP/1.1 522 Connection Timed Out\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                        err522.len(),
                        err522
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                } else {
                    let html = "<html><title>Acefile Remote</title></html>";
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                        html.len(),
                        html
                    );
                    sock.write_all(resp.as_bytes()).await.unwrap();
                }
            } else if first_line.starts_with("POST /api/video") {
                let err503 = "Service Unavailable";
                let resp = format!(
                    "HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    err503.len(),
                    err503
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            } else if first_line.starts_with("GET /ouo/api/ouokey?s=") {
                let body = "https://ouo.io/multiok";
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{}",
                    body.len(),
                    body
                );
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        }
    });

    let mut cfg = AppConfig::default();
    cfg.upload_settings.force_ipv4 = false;
    cfg.set_key("AcefileRemoteEndpoint", &format!("{}/ace/upload/process_remote_upload", base));
    cfg.set_key("GDPlayerBaseUrl", &base);
    cfg.set_key("Ouo.io", &format!("{}/ouo/api/ouokey", base));
    cfg.web_sessions.acefile_cookie = "ps_sess=alive_ace; ace_csrf=xyz".to_string();

    let clients = HttpClients::new_no_proxy(&cfg.upload_settings).unwrap();

    // 1. Acefile HTTP 522 outage must NOT be misclassified as cookie expiry
    let ace_err = acefile::remote_from_gdrive(&clients, &cfg, "https://drive.google.com/file/d/1ABC1234567890/view")
        .await
        .unwrap_err();
    assert!(!acefile::is_acefile_cookie_error(&ace_err));
    assert!(ace_err.to_string().contains("522"));

    // 2. GDPlayer HTTP 503 outage reports server disturbance cleanly
    let gdp_err = gdplayer::remote_from_gdrive(&clients, &cfg, "https://drive.google.com/file/d/1ABC1234567890/view")
        .await
        .unwrap_err();
    assert!(gdp_err.to_string().contains("503"));

    // 3. Acefile recovers -> backfill converts pending Acefile & places in canonical slot before FilePress
    ace_alive.store(true, Ordering::SeqCst);
    let mut manifest = EpisodeManifest {
        mode: "episode".to_string(),
        generated_at: "2026-12-08 08:00:00".to_string(),
        title: "JinwooStream_RAMPICE_10".to_string(),
        streaming_servers: vec![],
        download_links: vec![DownloadGroupEntry {
            resolution: "1080p".to_string(),
            format: "Mkv".to_string(),
            size: "250 MB".to_string(),
            size_bytes: 262_144_000,
            dub: "Dub JP".to_string(),
            sub: "Multi Sub".to_string(),
            dub_sub_label: "DubJP - MultiSub".to_string(),
            links: vec![
                DownloadLinkItem {
                    provider: "Mirror".to_string(),
                    url: "https://mirroruploadx.com/f/M0".to_string(),
                    raw_url: "https://mirroruploadx.com/f/M0".to_string(),
                },
                DownloadLinkItem {
                    provider: "FilePress".to_string(),
                    url: "https://new10.filepress.lol/file/fp0".to_string(),
                    raw_url: "https://new10.filepress.lol/file/fp0".to_string(),
                },
            ],
        }],
        warnings: vec![],
    };
    let mut pending = vec![PendingDriveCopyItem {
        provider: DriveCopyProvider::Acefile,
        download_group_index: 0,
        file_name: "ep10.mkv".to_string(),
        file_size: 262_144_000,
        gdrive_url: "https://drive.google.com/file/d/1ABC1234567890/view".to_string(),
        needs_cookie_update: true,
    }];
    let converted = convert_pending_drive_copies_for_manifest_with_history(
        &clients,
        &cfg,
        &mut manifest,
        &mut pending,
        None,
    )
    .await;
    assert_eq!(converted, 1);
    assert!(pending.is_empty());
    let providers: Vec<&str> = manifest.download_links[0]
        .links
        .iter()
        .map(|l| l.provider.as_str())
        .collect();
    assert_eq!(providers, vec!["Mirror", "Acefile", "FilePress"]);
    assert_eq!(manifest.download_links[0].links[1].raw_url, "https://acefile.co/f/recovered1/jinwoostream-mkv");

    srv.abort();
}
