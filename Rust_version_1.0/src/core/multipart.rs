use bytes::{BufMut, Bytes, BytesMut};
use futures_util::{Stream, stream};
use indicatif::ProgressBar;
use reqwest::Body;
use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt};
use uuid::Uuid;

/// Exact Content-Length streaming multipart/form-data builder.
/// Streams directly from disk in 256 KiB chunks so memory usage stays constant (~O(1))
/// even for multi-gigabyte uploads, and triggers an inactivity error if the socket stalls.
pub async fn build_streaming_multipart_body(
    file_path: &Path,
    field_name: &str,
    file_name: &str,
    file_size: u64,
    extra_params: &[(String, String)],
    progress: Option<ProgressBar>,
    stall_timeout: Duration,
) -> anyhow::Result<(Body, String, u64)> {
    build_streaming_multipart_chunk_body(
        file_path,
        field_name,
        file_name,
        0,
        file_size,
        extra_params,
        progress,
        stall_timeout,
    )
    .await
}

/// Streams a bounded file slice `[offset .. offset + chunk_len)` inside a `multipart/form-data`
/// request body with exact `Content-Length` and O(1) memory usage.
#[allow(clippy::too_many_arguments)]
pub async fn build_streaming_multipart_chunk_body(
    file_path: &Path,
    field_name: &str,
    file_name: &str,
    offset: u64,
    chunk_len: u64,
    extra_params: &[(String, String)],
    progress: Option<ProgressBar>,
    stall_timeout: Duration,
) -> anyhow::Result<(Body, String, u64)> {
    let boundary = format!("----JinwooBoundary{}", Uuid::new_v4().simple());
    let content_type = format!("multipart/form-data; boundary={}", boundary);

    let mut header_buf = BytesMut::new();
    for (k, v) in extra_params {
        header_buf.put_slice(format!("--{}\r\n", boundary).as_bytes());
        header_buf.put_slice(
            format!("Content-Disposition: form-data; name=\"{}\"\r\n\r\n", escape_quotes(k))
                .as_bytes(),
        );
        header_buf.put_slice(v.as_bytes());
        header_buf.put_slice(b"\r\n");
    }

    header_buf.put_slice(format!("--{}\r\n", boundary).as_bytes());
    header_buf.put_slice(
        format!(
            "Content-Disposition: form-data; name=\"{}\"; filename=\"{}\"\r\n",
            escape_quotes(field_name),
            escape_quotes(file_name)
        )
        .as_bytes(),
    );
    header_buf.put_slice(b"Content-Type: application/octet-stream\r\n\r\n");

    let footer_bytes = Bytes::from(format!("\r\n--{}--\r\n", boundary));
    let header_bytes = header_buf.freeze();
    let total_len = header_bytes.len() as u64 + chunk_len + footer_bytes.len() as u64;

    let mut file = File::open(file_path).await?;
    if offset > 0 {
        file.seek(io::SeekFrom::Start(offset)).await?;
    }
    let stream = MultipartFileStream {
        phase: StreamPhase::Header(Some(header_bytes)),
        file,
        remaining_file: chunk_len,
        footer: Some(footer_bytes),
        progress,
        stall_timeout,
        last_activity: tokio::time::Instant::now(),
        chunk_buf: vec![0u8; 256 * 1024],
    };

    Ok((Body::wrap_stream(stream), content_type, total_len))
}

/// Builds a bounded streaming body for a byte slice `[offset .. offset + len)` of a file on disk.
/// Used for true chunked resumable uploads (Google Drive / TUS) with stall detection.
pub async fn build_file_chunk_body(
    file_path: &Path,
    offset: u64,
    chunk_len: u64,
    progress: Option<ProgressBar>,
    stall_timeout: Duration,
) -> anyhow::Result<Body> {
    let mut file = File::open(file_path).await?;
    file.seek(io::SeekFrom::Start(offset)).await?;

    let stream = futures_util::stream::unfold(
        ChunkStreamState {
            file,
            remaining: chunk_len,
            progress,
            stall_timeout,
            buf: vec![0u8; 256 * 1024],
        },
        |mut st| async move {
            if st.remaining == 0 {
                return None;
            }
            let to_read = (st.remaining as usize).min(st.buf.len());
            let read_res = tokio::time::timeout(st.stall_timeout, st.file.read(&mut st.buf[..to_read])).await;
            match read_res {
                Err(_) => Some((
                    Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "disk/stream read stalled",
                    )),
                    st,
                )),
                Ok(Err(e)) => Some((Err(e), st)),
                Ok(Ok(0)) => Some((
                    Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "unexpected EOF while streaming chunk",
                    )),
                    st,
                )),
                Ok(Ok(n)) => {
                    st.remaining -= n as u64;
                    if let Some(pb) = &st.progress {
                        pb.inc(n as u64);
                    }
                    let chunk = Bytes::copy_from_slice(&st.buf[..n]);
                    Some((Ok(chunk), st))
                }
            }
        },
    );

    Ok(Body::wrap_stream(stream))
}

struct ChunkStreamState {
    file: File,
    remaining: u64,
    progress: Option<ProgressBar>,
    stall_timeout: Duration,
    buf: Vec<u8>,
}

enum StreamPhase {
    Header(Option<Bytes>),
    File,
    Footer,
    Done,
}

struct MultipartFileStream {
    phase: StreamPhase,
    file: File,
    remaining_file: u64,
    footer: Option<Bytes>,
    progress: Option<ProgressBar>,
    stall_timeout: Duration,
    last_activity: tokio::time::Instant,
    chunk_buf: Vec<u8>,
}

impl Stream for MultipartFileStream {
    type Item = Result<Bytes, io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if this.last_activity.elapsed() > this.stall_timeout {
            return Poll::Ready(Some(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "upload stream stalled beyond inactivity timeout",
            ))));
        }

        loop {
            match &mut this.phase {
                StreamPhase::Header(opt) => {
                    if let Some(hdr) = opt.take() {
                        this.last_activity = tokio::time::Instant::now();
                        this.phase = StreamPhase::File;
                        return Poll::Ready(Some(Ok(hdr)));
                    }
                    this.phase = StreamPhase::File;
                }
                StreamPhase::File => {
                    if this.remaining_file == 0 {
                        this.phase = StreamPhase::Footer;
                        continue;
                    }
                    let max_read = (this.remaining_file as usize).min(this.chunk_buf.len());
                    let mut read_buf = tokio::io::ReadBuf::new(&mut this.chunk_buf[..max_read]);
                    match Pin::new(&mut this.file).poll_read(cx, &mut read_buf) {
                        Poll::Pending => return Poll::Pending,
                        Poll::Ready(Err(e)) => return Poll::Ready(Some(Err(e))),
                        Poll::Ready(Ok(())) => {
                            let n = read_buf.filled().len();
                            if n == 0 {
                                return Poll::Ready(Some(Err(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "file truncated before Content-Length reached",
                                ))));
                            }
                            this.remaining_file -= n as u64;
                            this.last_activity = tokio::time::Instant::now();
                            if let Some(pb) = &this.progress {
                                pb.inc(n as u64);
                            }
                            let bytes = Bytes::copy_from_slice(read_buf.filled());
                            return Poll::Ready(Some(Ok(bytes)));
                        }
                    }
                }
                StreamPhase::Footer => {
                    this.phase = StreamPhase::Done;
                    if let Some(ftr) = this.footer.take() {
                        this.last_activity = tokio::time::Instant::now();
                        return Poll::Ready(Some(Ok(ftr)));
                    }
                    return Poll::Ready(None);
                }
                StreamPhase::Done => return Poll::Ready(None),
            }
        }
    }
}

fn escape_quotes(s: &str) -> String {
    s.replace('\\', "\\\\").replace('"', "\\\"")
}

struct ChunkProgressState {
    base_bytes: u64,
    inflight: HashMap<u64, u64>,
    file_size: u64,
}

/// Shared byte-level progress tracker for bounded concurrent chunk uploads.
#[derive(Clone)]
pub struct ChunkProgressTracker {
    pb: Option<ProgressBar>,
    state: Arc<Mutex<ChunkProgressState>>,
}

impl ChunkProgressTracker {
    pub fn new(pb: Option<ProgressBar>, initial_base: u64, file_size: u64) -> Self {
        let tracker = Self {
            pb,
            state: Arc::new(Mutex::new(ChunkProgressState {
                base_bytes: initial_base,
                inflight: HashMap::new(),
                file_size,
            })),
        };
        tracker.sync_pb();
        tracker
    }

    fn sync_pb(&self) {
        if let Some(ref bar) = self.pb
            && let Ok(guard) = self.state.lock()
        {
            let inflight_sum: u64 = guard.inflight.values().copied().sum();
            let pos = guard
                .base_bytes
                .saturating_add(inflight_sum)
                .min(guard.file_size);
            bar.set_position(pos);
        }
    }

    pub fn set_lane_sent(&self, lane_id: u64, sent: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.inflight.insert(lane_id, sent);
        }
        self.sync_pb();
    }

    pub fn inc_lane_sent(&self, lane_id: u64, delta: u64) {
        if let Ok(mut guard) = self.state.lock() {
            let entry = guard.inflight.entry(lane_id).or_insert(0);
            *entry = entry.saturating_add(delta);
        }
        self.sync_pb();
    }

    pub fn finish_lane_and_set_base(&self, lane_id: u64, base_bytes: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.inflight.remove(&lane_id);
            guard.base_bytes = base_bytes;
        }
        self.sync_pb();
    }

    pub fn finish_lane_and_add_confirmed(&self, lane_id: u64, confirmed_delta: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.inflight.remove(&lane_id);
            guard.base_bytes = guard.base_bytes.saturating_add(confirmed_delta);
        }
        self.sync_pb();
    }

    pub fn reset_base(&self, base_bytes: u64) {
        if let Ok(mut guard) = self.state.lock() {
            guard.inflight.clear();
            guard.base_bytes = base_bytes;
        }
        self.sync_pb();
    }
}

/// Streams a `Bytes` slice in bounded pieces while advancing a lane's progress in `tracker`.
pub fn stream_bytes_with_tracker(
    data: Bytes,
    lane_id: u64,
    tracker: ChunkProgressTracker,
    piece_size: usize,
) -> impl Stream<Item = Result<Bytes, io::Error>> + Send {
    let total = data.len();
    stream::unfold(0usize, move |offset| {
        let buf = data.clone();
        let tr = tracker.clone();
        async move {
            if offset >= total {
                return None;
            }
            let end = (offset + piece_size).min(total);
            let slice = buf.slice(offset..end);
            tr.inc_lane_sent(lane_id, (end - offset) as u64);
            Some((Ok(slice), end))
        }
    })
}
