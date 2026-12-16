use crate::config::UploadSettings;
use indicatif::ProgressBar;
use reqwest::{Client, RequestBuilder, Response};
use std::collections::VecDeque;
use std::net::{IpAddr, Ipv4Addr};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
#[error("Kecepatan upload terlalu rendah ({avg_kbps:.1} KiB/s < {min_kbps:.0} KiB/s selama {window_secs}s), beralih ke provider berikutnya")]
pub struct LowSpeedAbortError {
    pub avg_kbps: f64,
    pub min_kbps: f64,
    pub window_secs: u64,
}

#[derive(Debug, thiserror::Error)]
#[error("Upload socket stalled (no bytes sent for {stall_secs}s at byte {at_byte})")]
pub struct UploadStallError {
    pub stall_secs: u64,
    pub at_byte: u64,
}

pub fn is_provider_switch_abort(err: &anyhow::Error) -> bool {
    err.downcast_ref::<LowSpeedAbortError>().is_some()
        || err.downcast_ref::<UploadStallError>().is_some()
}

/// Returns `true` when a failed non-resumable single-POST upload should NOT be restarted from byte 0
/// (watchdog abort, or >= 25% / >= 16 MiB of a >= 1 MiB file has already been streamed on that attempt).
pub fn should_skip_full_reupload(
    err: &anyhow::Error,
    pb: Option<&ProgressBar>,
    file_size: u64,
) -> bool {
    if is_provider_switch_abort(err) {
        return true;
    }
    if file_size >= 1024 * 1024 {
        let sent = pb.map(|b| b.position()).unwrap_or(0);
        let threshold = (file_size / 4).min(16 * 1024 * 1024);
        if sent >= threshold {
            return true;
        }
    }
    false
}

#[derive(Clone)]
pub struct HttpClients {
    /// Used for quick API control calls (auth, token refresh, server discovery, ouo.io, finish_upload).
    pub control: Client,
    /// Used for long-running upload streams & chunks (no fixed request timeout; protected by stall detection + TCP keepalive).
    pub upload: Client,
    /// Used for endpoints where cookies are supplied explicitly per request (e.g. Acefile) so stale Set-Cookie jars never override updated session cookies.
    pub stateless: Client,
}

impl HttpClients {
    pub fn new(settings: &UploadSettings) -> anyhow::Result<Self> {
        Self::build(settings, false)
    }

    /// Builds clients bypassing system/environment HTTP proxies (useful for loopback tests).
    pub fn new_no_proxy(settings: &UploadSettings) -> anyhow::Result<Self> {
        Self::build(settings, true)
    }

    fn build(settings: &UploadSettings, no_proxy: bool) -> anyhow::Result<Self> {
        let keepalive = Some(Duration::from_secs(settings.tcp_keepalive_secs.max(10)));
        let ua = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36";

        let mut control_builder = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .timeout(Duration::from_secs(90))
            .tcp_keepalive(keepalive)
            .tcp_nodelay(true)
            .cookie_store(true)
            .user_agent(ua);

        let mut upload_builder = Client::builder()
            .connect_timeout(Duration::from_secs(30))
            .tcp_keepalive(keepalive)
            .tcp_nodelay(true)
            .pool_idle_timeout(Duration::from_secs(90))
            .cookie_store(true)
            .user_agent(ua);

        let mut stateless_builder = Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .timeout(Duration::from_secs(25))
            .tcp_keepalive(keepalive)
            .tcp_nodelay(true)
            .cookie_store(false)
            .user_agent(ua);

        if no_proxy {
            control_builder = control_builder.no_proxy();
            upload_builder = upload_builder.no_proxy();
            stateless_builder = stateless_builder.no_proxy();
        }

        if settings.force_ipv4 && has_usable_ipv4_route() {
            let v4_any = IpAddr::V4(Ipv4Addr::UNSPECIFIED);
            control_builder = control_builder.local_address(v4_any);
            upload_builder = upload_builder.local_address(v4_any);
            stateless_builder = stateless_builder.local_address(v4_any);
        }

        Ok(Self {
            control: control_builder.build()?,
            upload: upload_builder.build()?,
            stateless: stateless_builder.build()?,
        })
    }
}

fn has_usable_ipv4_route() -> bool {
    std::net::UdpSocket::bind("0.0.0.0:0")
        .and_then(|sock| {
            sock.connect("1.1.1.1:80")?;
            let addr = sock.local_addr()?;
            Ok(match addr.ip() {
                IpAddr::V4(v4) => !v4.is_link_local() && !v4.is_unspecified(),
                IpAddr::V6(_) => false,
            })
        })
        .unwrap_or(false)
}

/// Sends an upload request while watching the `ProgressBar` byte counter for stalls.
/// If `bytes_sent` stops advancing for `stall_timeout` (e.g., half-open TCP socket after ISP IP rotation)
/// before the payload finishes sending, the request future is aborted so retry/resume can kick in immediately.
pub async fn send_with_stall_watchdog(
    req: RequestBuilder,
    total_payload_bytes: u64,
    progress: Option<&ProgressBar>,
    stall_timeout: Duration,
) -> anyhow::Result<Response> {
    send_with_upload_watchdog(
        req,
        total_payload_bytes,
        progress,
        stall_timeout,
        0,
        Duration::ZERO,
    )
    .await
}

/// Sends an upload request while watching `ProgressBar` progress for both:
/// 1) complete stalls (`stall_timeout` with zero bytes sent), and
/// 2) sustained low upload throughput (`< min_speed_bps` averaged across `low_speed_window`).
/// On either failure before payload completion, returns `UploadStallError` or `LowSpeedAbortError`
/// so callers can stop retrying the degraded host and switch providers immediately.
pub async fn send_with_upload_watchdog(
    req: RequestBuilder,
    total_payload_bytes: u64,
    progress: Option<&ProgressBar>,
    stall_timeout: Duration,
    min_speed_bps: u64,
    low_speed_window: Duration,
) -> anyhow::Result<Response> {
    let start_pos = progress.map(|p| p.position()).unwrap_or(0);
    let effective_total = progress
        .and_then(|p| p.length())
        .filter(|&l| l > 0)
        .map(|l| l.min(start_pos.saturating_add(total_payload_bytes)))
        .unwrap_or_else(|| start_pos.saturating_add(total_payload_bytes));
    send_with_upload_watchdog_target(
        req,
        effective_total,
        progress,
        stall_timeout,
        min_speed_bps,
        low_speed_window,
    )
    .await
}

/// Variant of `send_with_upload_watchdog` for multi-chunk uploads whose `ProgressBar` tracks total
/// file bytes while each HTTP request transmits `chunk_file_bytes` plus multipart framing.
pub async fn send_chunk_with_upload_watchdog(
    req: RequestBuilder,
    chunk_file_bytes: u64,
    progress: Option<&ProgressBar>,
    stall_timeout: Duration,
    min_speed_bps: u64,
    low_speed_window: Duration,
) -> anyhow::Result<Response> {
    let start_pos = progress.map(|p| p.position()).unwrap_or(0);
    let target = progress
        .and_then(|p| p.length())
        .filter(|&l| l > 0)
        .map(|l| l.min(start_pos.saturating_add(chunk_file_bytes)))
        .unwrap_or_else(|| start_pos.saturating_add(chunk_file_bytes));
    send_with_upload_watchdog_target(
        req,
        target,
        progress,
        stall_timeout,
        min_speed_bps,
        low_speed_window,
    )
    .await
}

/// Monitors any upload future against a shared `ProgressBar` for both complete stalls
/// (`stall_timeout`) and sustained low aggregate throughput (`< min_speed_bps` over `low_speed_window`).
pub async fn run_future_with_upload_watchdog<T, F>(
    fut: F,
    effective_total: u64,
    progress: Option<&ProgressBar>,
    stall_timeout: Duration,
    min_speed_bps: u64,
    low_speed_window: Duration,
) -> anyhow::Result<T>
where
    F: std::future::Future<Output = anyhow::Result<T>>,
{
    let mut send_fut = Box::pin(fut);
    let mut last_pos = progress.map(|p| p.position()).unwrap_or(0);
    let mut last_progress_at = tokio::time::Instant::now();
    let mut samples: VecDeque<(tokio::time::Instant, u64)> = VecDeque::new();
    if progress.is_some() {
        samples.push_back((last_progress_at, last_pos));
    }

    let check_speed = min_speed_bps > 0 && !low_speed_window.is_zero() && progress.is_some();
    let tick_dur = if check_speed {
        Duration::from_secs(1)
            .min(low_speed_window / 2)
            .max(Duration::from_millis(200))
    } else {
        Duration::from_secs(5)
    };
    let mut tick = tokio::time::interval(tick_dur);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            res = &mut send_fut => {
                return res;
            }
            _ = tick.tick() => {
                let now = tokio::time::Instant::now();
                let current_pos = progress.map(|p| p.position()).unwrap_or(last_pos);
                if current_pos > last_pos {
                    last_pos = current_pos;
                    last_progress_at = now;
                } else if last_progress_at.elapsed() > stall_timeout {
                    // Distinguish between still uploading vs waiting for final server ACK
                    if progress.is_some() && current_pos < effective_total {
                        return Err(anyhow::Error::new(UploadStallError {
                            stall_secs: stall_timeout.as_secs(),
                            at_byte: current_pos,
                        }));
                    } else if last_progress_at.elapsed() > stall_timeout.max(Duration::from_secs(180)) {
                        anyhow::bail!(
                            "Server response timed out after payload finished ({}s)",
                            last_progress_at.elapsed().as_secs()
                        );
                    }
                }

                if check_speed && current_pos < effective_total {
                    samples.push_back((now, current_pos));
                    while samples.len() > 2 && now.duration_since(samples[1].0) >= low_speed_window {
                        samples.pop_front();
                    }
                    if let Some(&(oldest_at, oldest_pos)) = samples.front() {
                        let elapsed = now.duration_since(oldest_at);
                        if elapsed >= low_speed_window {
                            let sent_in_window = current_pos.saturating_sub(oldest_pos);
                            let avg_bps = sent_in_window as f64 / elapsed.as_secs_f64();
                            if avg_bps < min_speed_bps as f64 {
                                return Err(anyhow::Error::new(LowSpeedAbortError {
                                    avg_kbps: avg_bps / 1024.0,
                                    min_kbps: min_speed_bps as f64 / 1024.0,
                                    window_secs: elapsed.as_secs().max(1),
                                }));
                            }
                        }
                    }
                }
            }
        }
    }
}

async fn send_with_upload_watchdog_target(
    req: RequestBuilder,
    effective_total: u64,
    progress: Option<&ProgressBar>,
    stall_timeout: Duration,
    min_speed_bps: u64,
    low_speed_window: Duration,
) -> anyhow::Result<Response> {
    let req_fut = async {
        req.send()
            .await
            .map_err(|e| anyhow::anyhow!("HTTP request error: {}", e))
    };
    run_future_with_upload_watchdog(
        req_fut,
        effective_total,
        progress,
        stall_timeout,
        min_speed_bps,
        low_speed_window,
    )
    .await
}
