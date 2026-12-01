use http_body_util::{BodyExt, Full};
use hyper::body::Bytes;
use hyper::header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderValue};
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use super::{
    CliRunRequest, CliRunResponse, MAX_HEADER_BYTES, MAX_HEADERS, MAX_RESPONSE_BYTES,
    RunnerClientError, RunnerHttpClient, RunnerProvider, bounded_json, parse_rejected_response,
    prepare_wire_run_request, run_deadline, valid_headers,
};

const MAX_SSE_LINE_BYTES: usize = 256 * 1024;
const MAX_SSE_DATA_BYTES: usize = MAX_RESPONSE_BYTES;

/// Normalized live activity kind emitted by `heterarchy-runner` `POST /v1/runs/stream`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunnerActionKind {
    Search,
    Files,
    Thinking,
    Writing,
    Tool,
    Lifecycle,
}

/// Initial `started` frame emitted by `POST /v1/runs/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerRunStarted {
    pub run_id: String,
    pub provider: RunnerProvider,
    pub model_id: String,
    pub effect: String,
    #[serde(default)]
    pub workspace_bound: bool,
    #[serde(default)]
    pub web_search_enabled: bool,
}

/// Live `cli_event` frame emitted by `POST /v1/runs/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunnerLiveEvent {
    pub sequence: u64,
    pub event_type: String,
    #[serde(default)]
    pub item_type: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    pub action_kind: RunnerActionKind,
    pub action_label: String,
    #[serde(default)]
    pub detail: Option<String>,
    #[serde(default)]
    pub reasoning_summary: Option<String>,
    #[serde(default)]
    pub text_preview: Option<String>,
}

/// Incremental SSE events emitted before the terminal [`CliRunResponse`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunnerStreamEvent {
    Started(RunnerRunStarted),
    Live(RunnerLiveEvent),
}

impl RunnerHttpClient {
    /// Execute a CLI turn against `POST /v1/runs/stream`, forwarding incremental
    /// `started` and `cli_event` frames to `event_tx` and returning the final [`CliRunResponse`].
    ///
    /// Dropping the returned future before completion closes the HTTP stream to
    /// `heterarchy-runner`, which triggers Runner's stream-drop cancellation hook.
    ///
    /// # Errors
    /// Returns [`RunnerClientError`] on validation, concurrency, transport, HTTP rejection,
    /// timeout, or malformed SSE protocol responses.
    pub async fn stream_run(
        &self,
        request: &CliRunRequest,
        event_tx: mpsc::Sender<RunnerStreamEvent>,
    ) -> Result<CliRunResponse, RunnerClientError> {
        let wire_request = prepare_wire_run_request(request)?;
        let body = bounded_json(wire_request.as_ref())?;
        let permit = self
            .slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| RunnerClientError::Capacity)?;
        let timeout = run_deadline(wire_request.timeout_ms, self.run_timeout);
        tokio::time::timeout(timeout, async {
            let _permit = permit;
            self.stream_run_once(body, event_tx).await
        })
        .await
        .map_err(|_| RunnerClientError::Timeout)?
    }

    async fn stream_run_once(
        &self,
        body: Vec<u8>,
        event_tx: mpsc::Sender<RunnerStreamEvent>,
    ) -> Result<CliRunResponse, RunnerClientError> {
        let stream = tokio::net::TcpStream::connect(self.authority)
            .await
            .map_err(|_| RunnerClientError::Unavailable)?;
        let mut builder = hyper::client::conn::http1::Builder::new();
        builder
            .max_headers(MAX_HEADERS)
            .max_buf_size(MAX_HEADER_BYTES);
        let (mut sender, conn) = builder
            .handshake::<_, Full<Bytes>>(TokioIo::new(stream))
            .await
            .map_err(|_| RunnerClientError::Unavailable)?;
        let _conn_guard = AbortOnDrop(tokio::spawn(conn));

        let authority_header = self.authority.to_string();
        let req = Request::builder()
            .method(Method::POST)
            .uri("/v1/runs/stream")
            .header(hyper::header::HOST, authority_header)
            .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
            .header(ACCEPT, HeaderValue::from_static("text/event-stream"))
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| RunnerClientError::InvalidRequest)?;

        let response = sender
            .send_request(req)
            .await
            .map_err(|_| RunnerClientError::Unavailable)?;

        let status = response.status();
        let headers = response.headers().clone();
        if !valid_headers(&headers) {
            return Err(RunnerClientError::Protocol);
        }
        if !status.is_success() {
            let body_bytes = read_bounded_error_body(response.into_body()).await?;
            return Err(parse_rejected_response(status, &headers, &body_bytes));
        }
        if !is_event_stream_content_type(&headers) {
            return Err(RunnerClientError::Protocol);
        }

        consume_sse_body(response.into_body(), &event_tx).await
    }
}

struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

fn is_event_stream_content_type(headers: &HeaderMap) -> bool {
    headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|raw| {
            raw.split(';')
                .next()
                .map(str::trim)
                .is_some_and(|mime| mime.eq_ignore_ascii_case("text/event-stream"))
        })
}

async fn read_bounded_error_body(
    mut body: hyper::body::Incoming,
) -> Result<Vec<u8>, RunnerClientError> {
    let mut collected = Vec::new();
    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|_| RunnerClientError::Protocol)?;
        if let Some(chunk) = frame.data_ref() {
            if collected.len().saturating_add(chunk.len()) > MAX_RESPONSE_BYTES {
                return Err(RunnerClientError::Protocol);
            }
            collected.extend_from_slice(chunk);
        }
    }
    Ok(collected)
}

async fn consume_sse_body(
    mut body: hyper::body::Incoming,
    event_tx: &mpsc::Sender<RunnerStreamEvent>,
) -> Result<CliRunResponse, RunnerClientError> {
    let mut parser = SseLineParser::default();
    let mut final_response: Option<CliRunResponse> = None;

    while let Some(frame_res) = body.frame().await {
        let frame = frame_res.map_err(|_| RunnerClientError::Protocol)?;
        let Some(chunk) = frame.data_ref() else {
            continue;
        };
        for parsed_frame in parser.push_chunk(chunk)? {
            if let Some(done) = dispatch_sse_frame(parsed_frame, event_tx).await? {
                final_response = Some(done);
            }
        }
    }

    for trailing_frame in parser.finish()? {
        if let Some(done) = dispatch_sse_frame(trailing_frame, event_tx).await? {
            final_response = Some(done);
        }
    }

    final_response.ok_or(RunnerClientError::Protocol)
}

async fn dispatch_sse_frame(
    frame: ParsedSseFrame,
    event_tx: &mpsc::Sender<RunnerStreamEvent>,
) -> Result<Option<CliRunResponse>, RunnerClientError> {
    match frame.event.as_str() {
        "started" => {
            let started: RunnerRunStarted =
                serde_json::from_str(&frame.data).map_err(|_| RunnerClientError::Protocol)?;
            let _ = event_tx.send(RunnerStreamEvent::Started(started)).await;
            Ok(None)
        }
        "cli_event" => {
            let live: RunnerLiveEvent =
                serde_json::from_str(&frame.data).map_err(|_| RunnerClientError::Protocol)?;
            let _ = event_tx.send(RunnerStreamEvent::Live(live)).await;
            Ok(None)
        }
        "final" => {
            let terminal: CliRunResponse =
                serde_json::from_str(&frame.data).map_err(|_| RunnerClientError::Protocol)?;
            Ok(Some(terminal))
        }
        _ => Ok(None),
    }
}

#[derive(Debug, Default)]
struct SseLineParser {
    line_buf: Vec<u8>,
    event_name: String,
    data_buf: String,
}

#[derive(Debug)]
struct ParsedSseFrame {
    event: String,
    data: String,
}

impl SseLineParser {
    fn push_chunk(&mut self, chunk: &[u8]) -> Result<Vec<ParsedSseFrame>, RunnerClientError> {
        let mut frames = Vec::new();
        for &byte in chunk {
            if byte == b'\n' {
                if let Some(frame) = self.consume_line()? {
                    frames.push(frame);
                }
            } else {
                if self.line_buf.len() >= MAX_SSE_LINE_BYTES {
                    return Err(RunnerClientError::Protocol);
                }
                self.line_buf.push(byte);
            }
        }
        Ok(frames)
    }

    fn finish(&mut self) -> Result<Vec<ParsedSseFrame>, RunnerClientError> {
        let mut frames = Vec::new();
        if !self.line_buf.is_empty()
            && let Some(frame) = self.consume_line()?
        {
            frames.push(frame);
        }
        if let Some(frame) = self.flush_pending() {
            frames.push(frame);
        }
        Ok(frames)
    }

    fn consume_line(&mut self) -> Result<Option<ParsedSseFrame>, RunnerClientError> {
        if self.line_buf.last() == Some(&b'\r') {
            self.line_buf.pop();
        }
        let line = std::str::from_utf8(&self.line_buf)
            .map_err(|_| RunnerClientError::Protocol)?
            .to_owned();
        self.line_buf.clear();

        if line.is_empty() {
            return Ok(self.flush_pending());
        }
        if line.starts_with(':') {
            return Ok(None);
        }
        if let Some(rest) = line.strip_prefix("event:") {
            rest.trim().clone_into(&mut self.event_name);
            return Ok(None);
        }
        if let Some(rest) = line.strip_prefix("data:") {
            let trimmed = rest.strip_prefix(' ').unwrap_or(rest);
            let extra = usize::from(!self.data_buf.is_empty());
            if self
                .data_buf
                .len()
                .saturating_add(extra)
                .saturating_add(trimmed.len())
                > MAX_SSE_DATA_BYTES
            {
                return Err(RunnerClientError::Protocol);
            }
            if !self.data_buf.is_empty() {
                self.data_buf.push('\n');
            }
            self.data_buf.push_str(trimmed);
        }
        Ok(None)
    }

    fn flush_pending(&mut self) -> Option<ParsedSseFrame> {
        if self.event_name.is_empty() && self.data_buf.is_empty() {
            return None;
        }
        let event = if self.event_name.is_empty() {
            "message".to_owned()
        } else {
            std::mem::take(&mut self.event_name)
        };
        let data = std::mem::take(&mut self.data_buf);
        Some(ParsedSseFrame { event, data })
    }
}
