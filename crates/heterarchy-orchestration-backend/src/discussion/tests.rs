mod compaction_contracts;
mod recovery_contracts;
mod roundtable_contracts;
mod upgrade_contracts;
mod v2_contracts;

use std::error::Error;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::StatusCode;
use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenIssueRequest, McpTokenLabel, McpTokenService, McpTokenWorker,
};
use heterarchy_orchestration_runtime::{
    OrchestrationRuntime, access::OperatorPolicy, execution_supervisor::LocalProcessRunnerConfig,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::prompt::{MAX_PROMPT_BYTES, PromptBuildInput, assemble_step_prompt};
use super::store::{DiscussionStore, NewSessionRecord};
use super::wire::{
    DiscussionModelsWire, DiscussionRole, DiscussionSeatSpecWire, DiscussionSkillInstructionWire,
    DiscussionStepStatus, DiscussionStepWire, DiscussionTurnWire,
};
use crate::auth::BearerAuthorizer;
use crate::discussion_harness::{DiscussionParticipantRole, load_default_preset};
use crate::{BackendState, RealtimeHub, router};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TempDir(PathBuf);

impl TempDir {
    fn create(label: &str) -> TestResult<Self> {
        let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct NonSsdWorkspaceDir(PathBuf);

impl NonSsdWorkspaceDir {
    fn create(label: &str) -> TestResult<Self> {
        let path = PathBuf::from("/tmp").join(format!("heterarchy-ws-{label}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for NonSsdWorkspaceDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Debug)]
struct RecordedRunnerCall {
    run_id: String,
    provider: String,
    model_id: String,
    effect: String,
    approval_mode: String,
    enable_web_search: bool,
    has_privileged_env: bool,
    prompt: String,
    workspace_path: Option<String>,
    image_paths: Vec<String>,
}

fn parse_recorded_runner_call(parsed: &Value) -> RecordedRunnerCall {
    let env_ctx = &parsed["env_context"];
    let has_privileged_env = env_ctx["dag_run_id"].is_string()
        || env_ctx["dag_member_id"].is_string()
        || env_ctx["orchestration_backend_addr"].is_string()
        || env_ctx["bearer_file"].is_string();
    let image_paths = parsed["image_paths"]
        .as_array()
        .map(|items| {
            items
                .iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    RecordedRunnerCall {
        run_id: parsed["run_id"].as_str().unwrap_or_default().to_owned(),
        provider: parsed["provider"].as_str().unwrap_or_default().to_owned(),
        model_id: parsed["model_id"].as_str().unwrap_or_default().to_owned(),
        effect: parsed["effect"].as_str().unwrap_or_default().to_owned(),
        approval_mode: parsed["approval_mode"]
            .as_str()
            .unwrap_or_default()
            .to_owned(),
        enable_web_search: parsed["enable_web_search"].as_bool().unwrap_or(false),
        has_privileged_env,
        prompt: parsed["prompt"].as_str().unwrap_or_default().to_owned(),
        workspace_path: parsed["workspace_path"].as_str().map(str::to_owned),
        image_paths,
    }
}

enum MockRunnerReply {
    Immediate {
        reply: String,
        emit_live_thinking: bool,
    },
    HoldUntilCancelled {
        notify_started: Arc<Notify>,
    },
    HoldUntilReleased {
        notify_started: Arc<Notify>,
        release: Arc<Notify>,
        reply: String,
    },
    StreamTextPreviewThenFail {
        text_preview: String,
        reasoning_summary: String,
        diagnostic: String,
    },
    QuotaExhausted {
        text_preview: String,
        diagnostic: String,
    },
    TransientHttp503,
    StreamDropAfterStarted,
    EmptyReplyCompleted,
}

struct MockRunnerServer {
    addr: SocketAddr,
    calls: Arc<Mutex<Vec<RecordedRunnerCall>>>,
    cancelled_runs: Arc<Mutex<Vec<String>>>,
    shutdown: CancellationToken,
}

impl MockRunnerServer {
    async fn start<F>(handler: F) -> TestResult<Self>
    where
        F: Fn(usize, &RecordedRunnerCall) -> MockRunnerReply + Send + Sync + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let calls = Arc::new(Mutex::new(Vec::new()));
        let cancelled_runs = Arc::new(Mutex::new(Vec::new()));
        let calls_ref = Arc::clone(&calls);
        let cancel_ref = Arc::clone(&cancelled_runs);
        let handler = Arc::new(handler);
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let turn_counter = Arc::new(Mutex::new(0_usize));

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = stop.cancelled() => break,
                    accepted = listener.accept() => {
                        let Ok((socket, _)) = accepted else { break; };
                        tokio::spawn(serve_mock_runner_conn(
                            socket,
                            Arc::clone(&calls_ref),
                            Arc::clone(&cancel_ref),
                            Arc::clone(&handler),
                            Arc::clone(&turn_counter),
                        ));
                    }
                }
            }
        });

        Ok(Self {
            addr,
            calls,
            cancelled_runs,
            shutdown,
        })
    }
}

async fn serve_mock_runner_conn<F>(
    mut socket: TcpStream,
    calls_ref: Arc<Mutex<Vec<RecordedRunnerCall>>>,
    cancel_ref: Arc<Mutex<Vec<String>>>,
    handler: Arc<F>,
    turn_counter: Arc<Mutex<usize>>,
) where
    F: Fn(usize, &RecordedRunnerCall) -> MockRunnerReply + Send + Sync + 'static,
{
    let Ok((method, path, body)) = read_http_req(&mut socket).await else {
        return;
    };
    if method == "POST" && path == "/v1/runs/stream" {
        serve_mock_stream_run(&mut socket, calls_ref, handler, turn_counter, &body).await;
    } else if method == "POST" && path == "/v1/runs" {
        serve_mock_sync_run(&mut socket, calls_ref, handler, turn_counter, &body).await;
    } else if method == "POST" && path.starts_with("/v1/runs/") && path.ends_with("/cancel") {
        let run_id = path
            .trim_start_matches("/v1/runs/")
            .trim_end_matches("/cancel")
            .to_owned();
        if let Ok(mut guard) = cancel_ref.lock() {
            guard.push(run_id.clone());
        }
        let body_str = json!({ "run_id": run_id, "cancelled": true }).to_string();
        let resp = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body_str.len(),
            body_str
        );
        let _ = socket.write_all(resp.as_bytes()).await;
        let _ = socket.shutdown().await;
    }
}

async fn serve_mock_stream_run<F>(
    socket: &mut TcpStream,
    calls_ref: Arc<Mutex<Vec<RecordedRunnerCall>>>,
    handler: Arc<F>,
    turn_counter: Arc<Mutex<usize>>,
    body: &[u8],
) where
    F: Fn(usize, &RecordedRunnerCall) -> MockRunnerReply + Send + Sync + 'static,
{
    let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let call = parse_recorded_runner_call(&parsed);
    let idx = {
        let Ok(mut guard) = calls_ref.lock() else {
            return;
        };
        guard.push(call.clone());
        let Ok(mut c) = turn_counter.lock() else {
            return;
        };
        let cur = *c;
        *c += 1;
        cur
    };
    let plan = handler(idx, &call);
    write_mock_stream_completion(socket, &parsed, &call, plan).await;
}

async fn serve_mock_sync_run<F>(
    socket: &mut TcpStream,
    calls_ref: Arc<Mutex<Vec<RecordedRunnerCall>>>,
    handler: Arc<F>,
    turn_counter: Arc<Mutex<usize>>,
    body: &[u8],
) where
    F: Fn(usize, &RecordedRunnerCall) -> MockRunnerReply + Send + Sync + 'static,
{
    let Ok(parsed) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let call = parse_recorded_runner_call(&parsed);
    let idx = {
        let Ok(mut guard) = calls_ref.lock() else {
            return;
        };
        guard.push(call.clone());
        let Ok(mut c) = turn_counter.lock() else {
            return;
        };
        let cur = *c;
        *c += 1;
        cur
    };
    let plan = handler(idx, &call);
    let (status_line, json_body) = match plan {
        MockRunnerReply::Immediate { reply, .. } => (
            "HTTP/1.1 200 OK",
            json!({
                "run_id": call.run_id,
                "provider": parsed["provider"],
                "model_id": call.model_id,
                "effect": call.effect,
                "workspace_bound": call.workspace_path.is_some(),
                "execution_status": "completed",
                "error_code": null,
                "diagnostic": null,
                "exit_code": 0,
                "reply": reply,
                "reasoning_summary": null,
                "events": [],
                "latency_ms": 12,
            })
            .to_string(),
        ),
        _ => (
            "HTTP/1.1 503 Service Unavailable",
            json!({ "code": "RUNNER_UNAVAILABLE", "message": "mock unavailable" }).to_string(),
        ),
    };
    let resp = format!(
        "{status_line}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        json_body.len(),
        json_body
    );
    let _ = socket.write_all(resp.as_bytes()).await;
    let _ = socket.shutdown().await;
}

async fn write_mock_stream_completion(
    socket: &mut TcpStream,
    parsed: &Value,
    call: &RecordedRunnerCall,
    plan: MockRunnerReply,
) {
    if matches!(plan, MockRunnerReply::TransientHttp503) {
        let err_body =
            json!({ "code": "UPSTREAM_503", "message": "temporary 503 upstream failure" })
                .to_string();
        let resp = format!(
            "HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            err_body.len(),
            err_body
        );
        let _ = socket.write_all(resp.as_bytes()).await;
        let _ = socket.shutdown().await;
        return;
    }

    if !write_mock_stream_started(socket, parsed, call).await
        || matches!(plan, MockRunnerReply::StreamDropAfterStarted)
    {
        let _ = socket.shutdown().await;
        return;
    }

    match plan {
        MockRunnerReply::Immediate {
            reply,
            emit_live_thinking,
        } => {
            write_mock_stream_success(socket, parsed, call, &reply, emit_live_thinking).await;
        }
        MockRunnerReply::EmptyReplyCompleted => {
            write_mock_stream_success(socket, parsed, call, "", false).await;
        }
        MockRunnerReply::HoldUntilCancelled { notify_started } => {
            notify_started.notify_one();
            hold_mock_socket_until_closed(socket).await;
        }
        MockRunnerReply::HoldUntilReleased {
            notify_started,
            release,
            reply,
        } => {
            let released = release.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            notify_started.notify_one();
            released.await;
            write_mock_stream_success(socket, parsed, call, &reply, false).await;
        }
        MockRunnerReply::StreamTextPreviewThenFail {
            text_preview,
            reasoning_summary,
            diagnostic,
        } => {
            write_mock_stream_failure(
                socket,
                parsed,
                call,
                &text_preview,
                &reasoning_summary,
                "CLI_TIMEOUT",
                &diagnostic,
            )
            .await;
        }
        MockRunnerReply::QuotaExhausted {
            text_preview,
            diagnostic,
        } => {
            write_mock_stream_failure(
                socket,
                parsed,
                call,
                &text_preview,
                "한도 확인 중",
                "CLI_FAILED",
                &diagnostic,
            )
            .await;
        }
        MockRunnerReply::TransientHttp503 | MockRunnerReply::StreamDropAfterStarted => {}
    }
}

async fn hold_mock_socket_until_closed(socket: &mut TcpStream) {
    let mut discard = [0_u8; 64];
    loop {
        tokio::select! {
            read = socket.read(&mut discard) => {
                if matches!(read, Ok(0) | Err(_)) { break; }
            }
            () = tokio::time::sleep(Duration::from_secs(10)) => break,
        }
    }
}

async fn write_mock_stream_success(
    socket: &mut TcpStream,
    parsed: &Value,
    call: &RecordedRunnerCall,
    reply: &str,
    emit_live_thinking: bool,
) {
    if emit_live_thinking {
        let live = json!({
            "sequence": 1,
            "event_type": "item.completed",
            "item_type": "reasoning",
            "status": "completed",
            "action_kind": "thinking",
            "action_label": "핵심 쟁점 검토 중",
            "detail": null,
            "reasoning_summary": "추론 요약",
            "text_preview": null,
        });
        let _ = socket
            .write_all(format!("event: cli_event\ndata: {live}\n\n").as_bytes())
            .await;
    }
    let final_payload = json!({
        "run_id": call.run_id,
        "provider": parsed["provider"],
        "model_id": call.model_id,
        "effect": call.effect,
        "workspace_bound": call.workspace_path.is_some(),
        "execution_status": "completed",
        "error_code": null,
        "diagnostic": null,
        "exit_code": 0,
        "reply": reply,
        "reasoning_summary": if emit_live_thinking { Value::String("추론 요약".to_owned()) } else { Value::Null },
        "events": [{ "sequence": 1, "event_type": "turn.completed", "item_type": null, "status": "completed" }],
        "latency_ms": 15,
    });
    let _ = socket
        .write_all(format!("event: final\ndata: {final_payload}\n\n").as_bytes())
        .await;
    let _ = socket.shutdown().await;
}

async fn write_mock_stream_started(
    socket: &mut TcpStream,
    parsed: &Value,
    call: &RecordedRunnerCall,
) -> bool {
    let headers = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n";
    if socket.write_all(headers.as_bytes()).await.is_err() {
        return false;
    }
    let started = json!({
        "run_id": call.run_id,
        "provider": parsed["provider"],
        "model_id": call.model_id,
        "effect": call.effect,
        "workspace_bound": call.workspace_path.is_some(),
        "web_search_enabled": parsed["enable_web_search"].as_bool().unwrap_or(false),
    });
    if socket
        .write_all(format!("event: started\ndata: {started}\n\n").as_bytes())
        .await
        .is_err()
    {
        return false;
    }
    let _ = socket.flush().await;
    true
}

async fn write_mock_stream_failure(
    socket: &mut TcpStream,
    parsed: &Value,
    call: &RecordedRunnerCall,
    text_preview: &str,
    reasoning_summary: &str,
    error_code: &str,
    diagnostic: &str,
) {
    if !text_preview.is_empty() {
        let live = json!({
            "sequence": 1,
            "event_type": "step_update",
            "item_type": "agent_response",
            "status": "ACTIVE",
            "action_kind": "writing",
            "action_label": "발언 작성 중",
            "detail": null,
            "reasoning_summary": reasoning_summary,
            "text_preview": text_preview,
        });
        let _ = socket
            .write_all(format!("event: cli_event\ndata: {live}\n\n").as_bytes())
            .await;
        let _ = socket.flush().await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let final_payload = json!({
        "run_id": call.run_id,
        "provider": parsed["provider"],
        "model_id": call.model_id,
        "effect": call.effect,
        "workspace_bound": call.workspace_path.is_some(),
        "execution_status": "failed",
        "error_code": error_code,
        "diagnostic": diagnostic,
        "exit_code": 137,
        "reply": null,
        "reasoning_summary": reasoning_summary,
        "events": [],
        "latency_ms": 250,
    });
    let _ = socket
        .write_all(format!("event: final\ndata: {final_payload}\n\n").as_bytes())
        .await;
    let _ = socket.shutdown().await;
}

impl Drop for MockRunnerServer {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

async fn read_http_req(
    socket: &mut TcpStream,
) -> Result<(String, String, Vec<u8>), std::io::Error> {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 4096];
    let header_end = loop {
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "eof",
            ));
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let first = lines.next().unwrap_or_default();
    let mut parts = first.split_whitespace();
    let method = parts.next().unwrap_or_default().to_owned();
    let path = parts.next().unwrap_or_default().to_owned();
    let content_length = lines
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, v)| v.trim().parse::<usize>().ok())
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + content_length {
        let n = socket.read(&mut chunk).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    Ok((
        method,
        path,
        buf[body_start..body_start + content_length].to_vec(),
    ))
}

async fn http_json(
    addr: SocketAddr,
    method: &str,
    path: &str,
    bearer: Option<&str>,
    body: Option<&Value>,
) -> TestResult<(StatusCode, Value)> {
    let mut stream = TcpStream::connect(addr).await?;
    let body_bytes = body.map(Value::to_string).unwrap_or_default();
    let auth = bearer
        .map(|tok| format!("Authorization: Bearer {tok}\r\n"))
        .unwrap_or_default();
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body_bytes.len(),
        body_bytes
    );
    stream.write_all(req.as_bytes()).await?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).await?;
    let (head, resp_body) = raw.split_once("\r\n\r\n").ok_or("bad http")?;
    let code = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .ok_or("missing code")?;
    let parsed: Value = serde_json::from_str(resp_body)?;
    Ok((StatusCode::from_u16(code)?, parsed))
}

async fn collect_sse_until_done(
    addr: SocketAddr,
    path: &str,
    bearer: &str,
) -> TestResult<Vec<(String, Value)>> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {bearer}\r\nAccept: text/event-stream\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).await?;
    let raw = tokio::time::timeout(Duration::from_secs(10), async {
        let mut s = String::new();
        stream.read_to_string(&mut s).await?;
        Ok::<String, std::io::Error>(s)
    })
    .await??;
    let (_head, body) = raw.split_once("\r\n\r\n").ok_or("bad sse http")?;
    let mut frames = Vec::new();
    for block in body.split("\n\n") {
        let mut ev_name = None;
        let mut data_parts = Vec::new();
        for line in block.lines() {
            let trimmed = line.trim_end_matches('\r');
            if trimmed.is_empty() || trimmed.starts_with(':') {
                continue;
            }
            if let Some(rest) = trimmed.strip_prefix("event:") {
                ev_name = Some(rest.trim().to_owned());
            } else if let Some(rest) = trimmed.strip_prefix("data:") {
                data_parts.push(rest.strip_prefix(' ').unwrap_or(rest));
            }
        }
        if let Some(name) = ev_name {
            let joined = data_parts.join("\n");
            let parsed: Value = serde_json::from_str(&joined)?;
            frames.push((name, parsed));
        }
    }
    Ok(frames)
}

struct DiscussionBackendGuard {
    _worker: McpTokenWorker<McpTokenCatalog>,
    _pg_schema: heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema,
}

async fn start_backend(
    dir: &Path,
    runner_addr: Option<SocketAddr>,
) -> TestResult<(
    SocketAddr,
    String,
    BackendState,
    DiscussionBackendGuard,
    CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
)> {
    let pg_schema = heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
    let database_url =
        heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
    let catalog = McpTokenCatalog::open(&database_url)?;
    let (tokens, worker) = McpTokenWorker::start(McpTokenService::new([0x24; 32], catalog))?;
    let issued = tokens.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("discussion-tester".to_owned())?,
        TimestampMillis::new(1)?,
    ))?;
    let principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        issued.metadata().id().into_uuid(),
    ));
    let runtime = OrchestrationRuntime::open(dir, pg_schema.database_url())?
        .with_operator_policy(OperatorPolicy::new(vec![principal])?);
    let mut state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
    if let Some(addr) = runner_addr {
        let runner =
            heterarchy_orchestration_runtime::execution_supervisor::LocalProcessRunner::new(
                LocalProcessRunnerConfig::new().with_runner_addr(Some(addr)),
            );
        state = state.with_process_runner(runner);
    }
    state.discussion_manager.warm_up().await;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let app = router(state.clone(), BearerAuthorizer::new(tokens));
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });
    Ok((
        addr,
        issued.reveal().as_str().to_owned(),
        state,
        DiscussionBackendGuard {
            _worker: worker,
            _pg_schema: pg_schema,
        },
        shutdown,
        server,
    ))
}

fn sample_create_payload(goal: &str) -> Value {
    json!({
        "requestId": "req-disc-1",
        "goal": goal,
        "presetId": "standard-debate",
        "maxRounds": 3,
        "models": {
            "a": { "id": "gpt-6.2-sol", "label": "Sol", "provider": "codex", "modelId": "gpt-6.2-sol", "effect": "xhigh" },
            "moderator": { "id": "gpt-6.2-astra", "label": "Astra", "provider": "codex", "modelId": "gpt-6.2-astra", "effect": "high" },
            "b": { "id": "gemini-4-hydrogen", "label": "Hydrogen", "provider": "agy", "modelId": "gemini-4-hydrogen", "effect": "high" }
        },
        "enableWebSearch": true,
        "attachedSkills": ["code-review"],
        "skillInstructions": [{
            "id": "code-review",
            "name": "Code Review",
            "content": "검증 가능한 근거 위주로 리뷰하라."
        }],
        "workspaceId": "ws-alpha",
        "workspaceName": "Alpha",
        "workspacePath": "/tmp/ws-alpha"
    })
}

#[tokio::test]
async fn discussion_runs_adaptive_round_gate_followup_and_streams_sse_to_completion() -> TestResult
{
    let dir = TempDir::create("discussion-adaptive")?;
    let runner = MockRunnerServer::start(|call_idx, call| match call_idx {
        5 => {
            assert!(call.prompt.contains("[CONVERGENCE GATE]"));
            MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONTINUE_ROUND]\n3라운드에서 예외 복구를 검증해야 합니다."
                    .to_owned(),
                emit_live_thinking: true,
            }
        }
        8 => MockRunnerReply::Immediate {
            reply: "[DEBATE_STATUS: CONCLUDED]\n최종 3라운드 합의를 도출했습니다.".to_owned(),
            emit_live_thinking: false,
        },
        _ => MockRunnerReply::Immediate {
            reply: format!("Step {} response", call_idx + 1),
            emit_live_thinking: call_idx == 0,
        },
    })
    .await?;

    let (addr, token, state, _token_worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("토론 아키텍처 심층 분석")),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    let session_id = created["sessionId"].as_str().ok_or("missing sessionId")?;

    let sse_frames = collect_sse_until_done(
        addr,
        &format!("/v1/discussions/{session_id}/stream"),
        &token,
    )
    .await?;
    assert!(sse_frames.iter().any(|(ev, _)| ev == "snapshot"));
    assert!(sse_frames.iter().any(|(ev, _)| ev == "live_event"));
    let done = sse_frames
        .iter()
        .rfind(|(ev, _)| ev == "done")
        .ok_or("missing done event")?;
    assert_eq!(done.1["status"], "completed");

    let (get_status, fetched) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{session_id}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(fetched["status"], "completed");
    assert_eq!(fetched["roundCounter"], 3);
    assert_eq!(fetched["turns"].as_array().map(Vec::len), Some(9));
    assert_eq!(fetched["steps"].as_array().map(Vec::len), Some(9));

    {
        let recorded = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(recorded.len(), 9);
        assert!(recorded[0].prompt.contains("ATTACHED SKILL: Code Review"));
    }

    assert_followup_patch_filter_and_delete(addr, session_id, &token).await?;

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

async fn assert_followup_patch_filter_and_delete(
    addr: SocketAddr,
    session_id: &str,
    token: &str,
) -> TestResult {
    let (fu_status, fu_body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{session_id}/interventions"),
        Some(token),
        Some(&json!({ "text": "장애 복구 비용 비교도 추가해주세요." })),
    )
    .await?;
    assert_eq!(fu_status, StatusCode::OK);
    assert_eq!(fu_body["status"], "running");

    let fu_frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{session_id}/stream"), token)
            .await?;
    assert_eq!(
        fu_frames
            .iter()
            .rfind(|(ev, _)| ev == "done")
            .map(|d| d.1["status"].as_str()),
        Some(Some("completed"))
    );
    let (_, after_fu) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{session_id}"),
        Some(token),
        None,
    )
    .await?;
    assert_eq!(after_fu["turns"].as_array().map(Vec::len), Some(14));

    let (patch_status, patched) = http_json(
        addr,
        "PATCH",
        &format!("/v1/discussions/{session_id}"),
        Some(token),
        Some(&json!({ "title": "수정된 제목", "favorite": true })),
    )
    .await?;
    assert_eq!(patch_status, StatusCode::OK);
    assert_eq!(patched["title"], "수정된 제목");
    assert_eq!(patched["favorite"], true);

    let (list_ws_status, list_ws) = http_json(
        addr,
        "GET",
        "/v1/discussions?workspaceId=ws-alpha",
        Some(token),
        None,
    )
    .await?;
    assert_eq!(list_ws_status, StatusCode::OK);
    assert_eq!(list_ws["sessions"].as_array().map(Vec::len), Some(1));

    let (del_status, del_body) = http_json(
        addr,
        "DELETE",
        &format!("/v1/discussions/{session_id}"),
        Some(token),
        None,
    )
    .await?;
    assert_eq!(del_status, StatusCode::OK);
    assert_eq!(del_body["deleted"], true);
    Ok(())
}

#[tokio::test]
async fn discussion_midrun_steering_and_explicit_stop_cancels_runner() -> TestResult {
    let dir = TempDir::create("discussion-stop-steer")?;
    let step2_started = Arc::new(Notify::new());
    let step2_started_clone = Arc::clone(&step2_started);
    let (tx_steer_seen, mut rx_steer_seen) = mpsc::channel::<String>(4);

    let runner = MockRunnerServer::start(move |call_idx, call| match call_idx {
        0 => MockRunnerReply::Immediate {
            reply: "1차 A 의견".to_owned(),
            emit_live_thinking: false,
        },
        1 => MockRunnerReply::HoldUntilCancelled {
            notify_started: Arc::clone(&step2_started_clone),
        },
        _ => {
            let _ = tx_steer_seen.try_send(call.prompt.clone());
            MockRunnerReply::Immediate {
                reply: "추가 응답".to_owned(),
                emit_live_thinking: false,
            }
        }
    })
    .await?;

    let (addr, token, state, _token_worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("중지 및 개입 테스트")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    step2_started.notified().await;
    // Queue mid-run steering while step 2 is active, then stop the session!
    let (int_status, int_body) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({ "text": "보안 경계를 먼저 점검하세요." })),
    )
    .await?;
    assert_eq!(int_status, StatusCode::OK);
    assert_eq!(int_body["pendingInterventionsCount"], 1);

    let (stop_status, stopped) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/stop"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(stop_status, StatusCode::OK);
    assert_eq!(stopped["status"], "partial");
    assert_eq!(stopped["stoppedByUser"], true);
    assert_eq!(stopped["turns"].as_array().map(Vec::len), Some(1));
    assert!(rx_steer_seen.try_recv().is_err());

    {
        let cancelled = runner.cancelled_runs.lock().map_err(|_| "lock")?;
        assert_eq!(cancelled.len(), 1);
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    assert_orphaned_running_session_recovers(dir.path())
}

fn assert_orphaned_running_session_recovers(dir: &Path) -> TestResult {
    let mut raw_store = DiscussionStore::open(dir, 1_700_000_000_000)?;
    raw_store.create_session(&NewSessionRecord {
        session_id: "disc-orphaned",
        request_id: "req-orphaned",
        title: "중단 복구",
        goal: "복구 테스트",
        preset_id: "standard-debate",
        harness_version: "2026.11.1",
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &DiscussionModelsWire {
            a: DiscussionSeatSpecWire {
                id: "gpt-6.2-sol".to_owned(),
                label: None,
                provider:
                    heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
                model_id: "gpt-6.2-sol".to_owned(),
                effect: "high".to_owned(),
                attached_skills: Vec::new(),
                assistant_count: 0,
                assistant: None,
            },
            moderator: DiscussionSeatSpecWire {
                id: "gpt-6.2-astra".to_owned(),
                label: None,
                provider:
                    heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
                model_id: "gpt-6.2-astra".to_owned(),
                effect: "high".to_owned(),
                attached_skills: Vec::new(),
                assistant_count: 0,
                assistant: None,
            },
            b: DiscussionSeatSpecWire {
                id: "gemini-4-hydrogen".to_owned(),
                label: None,
                provider:
                    heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy,
                model_id: "gemini-4-hydrogen".to_owned(),
                effect: "high".to_owned(),
                attached_skills: Vec::new(),
                assistant_count: 0,
                assistant: None,
            },
            c: None,
            d: None,
            e: None,
        },
        attached_skills: &[],
        skill_instructions: &[],
        image_paths: &[],
        personas: &super::wire::DiscussionAppliedPersonasWire::default(),
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &[DiscussionStepWire {
            step_index: 0,
            round: 1,
            role: DiscussionParticipantRole::A,
            opening: true,
            blind_parallel: false,
            convergence_gate: false,
            is_steering: false,
            short_label: "r1".to_owned(),
            title: "t1".to_owned(),
            instruction: "i1".to_owned(),
            status: DiscussionStepStatus::Running,
        }],
        now_ms: 1_700_000_000_000,
    })?;
    drop(raw_store);

    let recovered_store = DiscussionStore::open(dir, 1_700_000_001_000)?;
    let orphaned = recovered_store
        .get_session("disc-orphaned")?
        .ok_or("missing orphaned")?;
    assert_eq!(
        orphaned.response.status,
        super::wire::DiscussionStatus::Unavailable
    );
    assert_eq!(
        orphaned.response.steps[0].status,
        DiscussionStepStatus::Stopped
    );
    Ok(())
}

#[tokio::test]
async fn discussion_prompt_compaction_and_unconfigured_runner_boundary() -> TestResult {
    let dir = TempDir::create("discussion-compact-unconf")?;
    let harness = load_default_preset(None)?;
    let step = DiscussionStepWire {
        step_index: 5,
        round: 2,
        role: DiscussionParticipantRole::Moderator,
        opening: false,
        blind_parallel: false,
        convergence_gate: true,
        is_steering: false,
        short_label: "수렴 게이트".to_owned(),
        title: "게이트".to_owned(),
        instruction: "판정하라".to_owned(),
        status: DiscussionStepStatus::Running,
    };
    let large_turns: Vec<DiscussionTurnWire> = (1..=12)
        .map(|idx| DiscussionTurnWire {
            turn_seq: idx,
            role: if idx % 2 == 1 {
                DiscussionRole::A
            } else {
                DiscussionRole::B
            },
            model: "gpt-6.2-sol".to_owned(),
            text: format!("Turn {idx}: {}", "근거텍스트".repeat(2_000)),
            reasoning_summary: None,
            job_id: format!("job-{idx}"),
            round_index: 1,
            step_label: Some("단계".to_owned()),
            is_steering: false,
            events: Vec::new(),
            latency_ms: Some(42),
            created_at_ms: 1_700_000_000_000,
        })
        .collect();
    let compacted_prompt = assemble_step_prompt(&PromptBuildInput {
        harness: &harness,
        step: &step,
        goal: "예산 테스트",
        workspace_name: None,
        workspace_path: None,
        participant_id: None,
        skill_instructions: &[DiscussionSkillInstructionWire {
            id: "s1".to_owned(),
            name: "Skill".to_owned(),
            content: "Rule".to_owned(),
            participant_id: None,
        }],
        personas: &super::wire::DiscussionAppliedPersonasWire::default(),
        moderator_system_prompt: None,
        fallback_persona: None,
        previous_turns: &large_turns,
        compactions: &[],
        assistant_briefs: &[],
        enable_ui_mockups: false,
        context_preset: super::wire::DiscussionContextPreset::Standard,
        delegation_max_tasks: None,
        roundtable_debaters: None,
        round_counter: 2,
        max_rounds: 4,
    });
    assert!(compacted_prompt.len() <= MAX_PROMPT_BYTES);
    assert!(compacted_prompt.contains("Turn 1"));
    assert!(compacted_prompt.contains("Turn 12"));
    assert!(compacted_prompt.contains("생략되었습니다"));

    let (
        no_runner_addr,
        no_runner_tok,
        no_runner_state,
        _no_runner_worker,
        no_runner_sd,
        no_runner_srv,
    ) = start_backend(dir.path(), None).await?;
    let (err_status, err_json) = http_json(
        no_runner_addr,
        "POST",
        "/v1/discussions",
        Some(&no_runner_tok),
        Some(&sample_create_payload("미설정 테스트")),
    )
    .await?;
    assert_eq!(err_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(err_json["code"], "RUNNER_UNAVAILABLE");
    no_runner_sd.cancel();
    no_runner_srv.await??;
    no_runner_state.stop_admission();
    no_runner_state.drain().await;
    Ok(())
}

#[tokio::test]
async fn discussion_midrun_steering_injects_human_to_moderator_step() -> TestResult {
    let dir = TempDir::create("discussion-steer-run")?;
    let step1_started = Arc::new(Notify::new());
    let release_step1 = Arc::new(Notify::new());
    let step1_notify = Arc::clone(&step1_started);
    let release_step1_clone = Arc::clone(&release_step1);

    let runner = MockRunnerServer::start(move |call_idx, _| match call_idx {
        0 => MockRunnerReply::HoldUntilReleased {
            notify_started: Arc::clone(&step1_notify),
            release: Arc::clone(&release_step1_clone),
            reply: "1차 A 의견".to_owned(),
        },
        _ => MockRunnerReply::Immediate {
            reply: format!("[DEBATE_STATUS: CONCLUDED]\n응답 {call_idx}"),
            emit_live_thinking: false,
        },
    })
    .await?;

    let (addr, token, state, _steer_worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("개입 순서 검증")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    step1_started.notified().await;
    let (int_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({ "text": "메모리 안전성을 집중 다루세요." })),
    )
    .await?;
    assert_eq!(int_status, StatusCode::OK);
    release_step1.notify_waiters();

    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, final_session) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(final_session["status"], "completed");
    assert_eq!(final_session["turns"].as_array().map(Vec::len), Some(8));
    {
        let recorded = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert!(recorded.len() >= 2);
        assert!(recorded[1].prompt.contains("human_to_moderator"));
        assert!(
            recorded[1]
                .prompt
                .contains("메모리 안전성을 집중 다루세요.")
        );
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn discussion_preserves_streamed_partial_turn_and_prompt_blocks_detached_tasks() -> TestResult
{
    let dir = TempDir::create("discussion-partial-preserve")?;
    let runner = MockRunnerServer::start(move |call_idx, _| match call_idx {
        0 => MockRunnerReply::StreamTextPreviewThenFail {
            text_preview: "### [참가자 A] 부분 분석 본문".to_owned(),
            reasoning_summary: "핵심 근거 정리".to_owned(),
            diagnostic: "agy halted on stalled background task(s) with no response after 45000ms"
                .to_owned(),
        },
        _ => MockRunnerReply::Immediate {
            reply: format!("[DEBATE_STATUS: CONCLUDED]\n후속 응답 {call_idx}"),
            emit_live_thinking: false,
        },
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload(
            "부분 스트림 보존 및 동기 탐색 지침 테스트",
        )),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    let frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    assert!(frames.iter().any(|(name, data)| {
        (name == "live_event"
            && data["event"]["textPreview"] == "### [참가자 A] 부분 분석 본문"
            && data["event"]["reasoningSummary"] == "핵심 근거 정리")
            || (name == "snapshot"
                && data["liveEvents"].as_array().is_some_and(|events| {
                    events.iter().any(|ev| {
                        ev["textPreview"]
                            .as_str()
                            .is_some_and(|text| text.contains("### [참가자 A] 부분 분석 본문"))
                    })
                }))
    }));

    let (_, session) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(session["status"], "partial");
    assert_eq!(
        session["unavailableMessage"],
        "agy halted on stalled background task(s) with no response after 45000ms"
    );
    assert_eq!(session["steps"][0]["status"], "failed");
    // Under v5, partial streamed text is retained as an attempt draft (not a duplicate confirmed turn).
    assert_eq!(session["turns"].as_array().map(Vec::len), Some(0));
    assert!(
        session["liveEvents"]
            .as_array()
            .is_some_and(|events| events.iter().any(|ev| {
                ev["eventType"] == "persisted_draft"
                    && ev["textPreview"]
                        .as_str()
                        .is_some_and(|text| text.contains("### [참가자 A] 부분 분석 본문"))
            }))
    );

    {
        let recorded = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let prompt0 = &recorded.first().ok_or("missing call 0")?.prompt;
        assert!(prompt0.contains("턴을 넘어 잔류하는 장기 작업"));
        assert!(prompt0.contains("하위 에이전트 생성"));
        // sample_create_payload binds workspacePath="/tmp/ws-alpha", so conditional local rules apply.
        assert!(prompt0.contains("target/dist/node_modules/.git"));
    }

    // Because partial output turned status into `partial` rather than `unavailable`, follow-up intervention succeeds.
    let (followup_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({ "text": "중단 지점부터 이어서 결론을 정리해 주세요." })),
    )
    .await?;
    assert_eq!(followup_status, StatusCode::OK);
    let _resumed_frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn stop_finalizes_orphaned_running_db_session_and_resume_resets_epoch_timestamps()
-> TestResult {
    let dir = TempDir::create("discussion-orphan-stop-epoch-reset")?;
    let runner = MockRunnerServer::start(|call_idx, _| MockRunnerReply::Immediate {
        reply: format!("[DEBATE_STATUS: CONCLUDED]\n재개 완료 응답 {call_idx}"),
        emit_live_thinking: false,
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // Insert an orphaned 'running' row directly in SQLite after startup warm_up so no active worker
    // exists in DiscussionManager's in-memory coordinator (the exact deadlock scenario for /stop).
    let stale_started_at_ms = 1_700_000_000_000_i64;
    let sid = "disc-orphaned-stop-r14";
    {
        let mut raw_store = DiscussionStore::open(dir.path(), stale_started_at_ms)?;
        raw_store.create_session(&NewSessionRecord {
            session_id: sid,
            request_id: "req-orphaned-stop-r14",
            title: "고아 running 세션 중지 테스트",
            goal: "중지 및 재개 타임스탬프 리셋 검증",
            preset_id: "standard-debate",
            harness_version: "2026.11.1",
            workspace_id: None,
            workspace_name: None,
            workspace_path: None,
            models: &DiscussionModelsWire {
                a: DiscussionSeatSpecWire {
                    id: "gpt-6.2-sol".to_owned(),
                    label: None,
                    provider:
                        heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
                    model_id: "gpt-6.2-sol".to_owned(),
                    effect: "high".to_owned(),
                    attached_skills: Vec::new(),
                    assistant_count: 0,
                    assistant: None,
                },
                moderator: DiscussionSeatSpecWire {
                    id: "gpt-6.2-astra".to_owned(),
                    label: None,
                    provider:
                        heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
                    model_id: "gpt-6.2-astra".to_owned(),
                    effect: "high".to_owned(),
                    attached_skills: Vec::new(),
                    assistant_count: 0,
                    assistant: None,
                },
                b: DiscussionSeatSpecWire {
                    id: "gemini-4-hydrogen".to_owned(),
                    label: None,
                    provider:
                        heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy,
                    model_id: "gemini-4-hydrogen".to_owned(),
                    effect: "high".to_owned(),
                    attached_skills: Vec::new(),
                    assistant_count: 0,
                    assistant: None,
                },
                c: None,
                d: None,
                e: None,
            },
            attached_skills: &[],
            skill_instructions: &[],
            image_paths: &[],
            personas: &super::wire::DiscussionAppliedPersonasWire::default(),
            enable_web_search: false,
            enable_ui_mockups: false,
            round_counter: 1,
            max_rounds: 2,
            round1_mode: None,
            steps: &[DiscussionStepWire {
                step_index: 0,
                round: 1,
                role: DiscussionParticipantRole::Moderator,
                opening: false,
                blind_parallel: false,
                convergence_gate: true,
                is_steering: false,
                short_label: "r1-mod".to_owned(),
                title: "최종 정리".to_owned(),
                instruction: "결론을 정리하라".to_owned(),
                status: DiscussionStepStatus::Running,
            }],
            now_ms: stale_started_at_ms,
        })?;
    }

    let (stop_status, stopped) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/stop"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(stop_status, StatusCode::OK);
    assert_eq!(stopped["status"], "unavailable");
    assert_eq!(stopped["stoppedByUser"], true);
    assert_eq!(
        stopped["unavailableMessage"],
        "사용자가 토론을 중지했습니다."
    );
    assert_eq!(stopped["steps"][0]["status"], "stopped");

    let (resume_status, resumed) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/resume"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(resume_status, StatusCode::OK);
    assert_eq!(resumed["status"], "running");
    let resumed_started = resumed["startedAtMs"]
        .as_i64()
        .ok_or("missing resumed startedAtMs")?;
    let resumed_step_started = resumed["stepStartedAtMs"]
        .as_i64()
        .ok_or("missing resumed stepStartedAtMs")?;
    assert!(resumed_started > stale_started_at_ms);
    assert!(resumed_step_started > stale_started_at_ms);

    let frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let done = frames
        .iter()
        .find(|(ev, _)| ev == "done")
        .ok_or("missing done SSE frame")?;
    assert_eq!(done.1["status"], "completed");

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn discussion_rejects_retired_models_on_write_while_reading_historical_rows_losslessly()
-> TestResult {
    let dir = TempDir::create("discussion-retired-model-boundary")?;
    let runner = MockRunnerServer::start(|call_idx, _| MockRunnerReply::Immediate {
        reply: format!("[DEBATE_STATUS: CONCLUDED]\n정상 모델 실행 {call_idx}"),
        emit_live_thinking: false,
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    for (provider, retired) in [
        ("codex", "gpt-5.6-sol"),
        ("codex", "gpt-5.6-terra"),
        ("codex", "gpt-6-sol"),
        ("agy", "gemini-3.8-flash"),
        ("agy", "gemini-3-8-flash-high"),
    ] {
        let mut payload = sample_create_payload("퇴역 모델 차단 검증");
        payload["models"]["a"]["id"] = json!(retired);
        payload["models"]["a"]["modelId"] = json!(retired);
        payload["models"]["a"]["provider"] = json!(provider);
        let (status, _) = http_json(
            addr,
            "POST",
            "/v1/discussions",
            Some(&token),
            Some(&payload),
        )
        .await?;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "retired seat model {retired} must be rejected"
        );
    }

    // Seed a historical SQLite row referencing retired models (gpt-6-sol & gemini-3.8-flash)
    // to confirm lossless readback + resume requires swapping to active models.
    let legacy_sid = "disc-historical-retired-r15";
    {
        let mut raw_store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
        raw_store.create_session(&NewSessionRecord {
            session_id: legacy_sid,
            request_id: "req-historical-retired-r15",
            title: "과거 퇴역 모델 세션",
            goal: "역사적 세션 읽기 호환성 확인",
            preset_id: "standard-debate",
            harness_version: "2026.11.1",
            workspace_id: None,
            workspace_name: None,
            workspace_path: None,
            models: &DiscussionModelsWire {
                a: DiscussionSeatSpecWire {
                    id: "gpt-6-sol".to_owned(),
                    label: None,
                    provider:
                        heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
                    model_id: "gpt-6-sol".to_owned(),
                    effect: "high".to_owned(),
                    attached_skills: Vec::new(),
                    assistant_count: 0,
                    assistant: None,
                },
                moderator: DiscussionSeatSpecWire {
                    id: "gpt-6.2-astra".to_owned(),
                    label: None,
                    provider:
                        heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
                    model_id: "gpt-6.2-astra".to_owned(),
                    effect: "high".to_owned(),
                    attached_skills: Vec::new(),
                    assistant_count: 0,
                    assistant: None,
                },
                b: DiscussionSeatSpecWire {
                    id: "gemini-3.8-flash".to_owned(),
                    label: None,
                    provider:
                        heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy,
                    model_id: "gemini-3.8-flash".to_owned(),
                    effect: "high".to_owned(),
                    attached_skills: Vec::new(),
                    assistant_count: 0,
                    assistant: None,
                },
                c: None,
                d: None,
                e: None,
            },
            attached_skills: &[],
            skill_instructions: &[],
            image_paths: &[],
            personas: &super::wire::DiscussionAppliedPersonasWire::default(),
            enable_web_search: false,
            enable_ui_mockups: false,
            round_counter: 1,
            max_rounds: 2,
            round1_mode: None,
            steps: &[DiscussionStepWire {
                step_index: 0,
                round: 1,
                role: DiscussionParticipantRole::Moderator,
                opening: false,
                blind_parallel: false,
                convergence_gate: true,
                is_steering: false,
                short_label: "r1-mod".to_owned(),
                title: "최종 정리".to_owned(),
                instruction: "결론을 정리하라".to_owned(),
                status: DiscussionStepStatus::Stopped,
            }],
            now_ms: 1_700_000_000_000,
        })?;
        // Transition to terminal unavailable so resume boundary is exercised cleanly.
        let rec = raw_store
            .get_session(legacy_sid)?
            .ok_or("missing seeded legacy session")?;
        let _ = raw_store.finish_fenced_run(
            &rec.run_fence(),
            super::wire::DiscussionStatus::Unavailable,
            Some("과거 중단"),
            None,
            false,
            1_700_000_000_500,
        )?;
    }

    let (get_status, fetched) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{legacy_sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(get_status, StatusCode::OK);
    assert_eq!(fetched["models"]["a"]["modelId"], "gpt-6-sol");
    assert_eq!(fetched["models"]["b"]["modelId"], "gemini-3.8-flash");

    // Resuming without swapping away from retired seats is rejected with 400.
    let (blocked_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{legacy_sid}/resume"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(blocked_status, StatusCode::BAD_REQUEST);

    // Swapping seats to active successors (gpt-6.1-sol & gemini-4-argon) resumes cleanly.
    let (resumed_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{legacy_sid}/resume"),
        Some(&token),
        Some(&json!({
            "models": {
                "a": { "id": "gpt-6.1-sol", "label": "Sol 6.1", "provider": "codex", "modelId": "gpt-6.1-sol", "effect": "high" },
                "moderator": { "id": "gpt-6.2-astra", "label": "Astra", "provider": "codex", "modelId": "gpt-6.2-astra", "effect": "high" },
                "b": { "id": "gemini-4-argon", "label": "Argon", "provider": "agy", "modelId": "gemini-4-argon", "effect": "high" }
            }
        })),
    )
    .await?;
    assert_eq!(resumed_status, StatusCode::OK);
    let frames = collect_sse_until_done(
        addr,
        &format!("/v1/discussions/{legacy_sid}/stream"),
        &token,
    )
    .await?;
    let done = frames
        .iter()
        .find(|(ev, _)| ev == "done")
        .ok_or("missing done frame")?;
    assert_eq!(done.1["status"], "completed");

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn discussion_assistant_allowlist_constitutions_private_scouts_and_legacy_read() -> TestResult
{
    let dir = TempDir::create("discussion-backstage-assistants")?;
    let runner = MockRunnerServer::start(|_call_idx, call| {
        if call.run_id.starts_with("disc-delegate-") && call.model_id == "claude-opus-5-5" {
            return MockRunnerReply::Immediate {
                reply: "[ASSISTANT_DISPATCH: REQUEST]\nTASK: A 근거 1 확인 || HINT: -\nTASK: A 근거 2 확인 || HINT: -".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.run_id.starts_with("disc-delegate-") && call.model_id == "gpt-6.2-sol" {
            return MockRunnerReply::Immediate {
                reply: "[ASSISTANT_DISPATCH: REQUEST]\nTASK: B 근거 1 확인 || HINT: skill:b-facts".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.run_id.starts_with("disc-assist-1-") && call.model_id == "gpt-6-luna" {
            return MockRunnerReply::Immediate {
                reply: "FACT: SECRET_BRIEF_A_1_ONLY || SRC: https://example.com/a1".to_owned(),
                emit_live_thinking: true,
            };
        }
        if call.run_id.starts_with("disc-assist-2-") && call.model_id == "gpt-6-luna" {
            return MockRunnerReply::Immediate {
                reply: "FACT: SECRET_BRIEF_A_2_ONLY || SRC: https://example.com/a2".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.run_id.starts_with("disc-assist-1-") && call.model_id == "gemini-4-neon" {
            return MockRunnerReply::Immediate {
                reply: "FACT: SECRET_BRIEF_B_1_ONLY || SRC: skill:b-facts".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.model_id == "gpt-6.2-astra" {
            return MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n중재자 단독 정리 완료".to_owned(),
                emit_live_thinking: false,
            };
        }
        MockRunnerReply::Immediate {
            reply: format!("본체 공개 발언 ({})", call.model_id),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // 1. Reject Moderator assistants (both assistantCount > 0 and non-null assistant object).
    let mut mod_count_payload = sample_create_payload("중재자 조수 금지 검증");
    mod_count_payload["models"]["moderator"]["assistantCount"] = json!(1);
    mod_count_payload["models"]["moderator"]["assistant"] = json!({
        "id": "gpt-6.1-terra", "label": "Terra", "provider": "codex", "modelId": "gpt-6.1-terra", "effect": "high"
    });
    assert_eq!(
        http_json(
            addr,
            "POST",
            "/v1/discussions",
            Some(&token),
            Some(&mod_count_payload)
        )
        .await?
        .0,
        StatusCode::BAD_REQUEST
    );
    let mut mod_obj_payload = sample_create_payload("중재자 조수 객체 금지 검증");
    mod_obj_payload["models"]["moderator"]["assistant"] = json!({
        "id": "gpt-6.1-terra", "label": "Terra", "provider": "codex", "modelId": "gpt-6.1-terra", "effect": "high"
    });
    assert_eq!(
        http_json(
            addr,
            "POST",
            "/v1/discussions",
            Some(&token),
            Some(&mod_obj_payload)
        )
        .await?
        .0,
        StatusCode::BAD_REQUEST
    );

    // 2. Reject assistantCount > 3, missing assistant spec, and disallowed/mismatched models.
    let mut too_many = sample_create_payload("조수 상한 초과");
    too_many["models"]["a"]["assistantCount"] = json!(4);
    too_many["models"]["a"]["assistant"] = json!({
        "id": "gpt-6-luna", "label": "Luna", "provider": "codex", "modelId": "gpt-6-luna", "effect": "high"
    });
    assert_eq!(
        http_json(
            addr,
            "POST",
            "/v1/discussions",
            Some(&token),
            Some(&too_many)
        )
        .await?
        .0,
        StatusCode::BAD_REQUEST
    );

    let mut missing_spec = sample_create_payload("조수 모델 누락");
    missing_spec["models"]["a"]["assistantCount"] = json!(1);
    assert_eq!(
        http_json(
            addr,
            "POST",
            "/v1/discussions",
            Some(&token),
            Some(&missing_spec)
        )
        .await?
        .0,
        StatusCode::BAD_REQUEST
    );

    for (provider, disallowed) in [
        ("codex", "gpt-6.2-sol"),
        ("codex", "gpt-6.2-astra"),
        ("codex", "gpt-6.1-sol"),
        ("codex", "gpt-6-astra"),
        ("agy", "claude-opus-5-5"),
        ("agy", "claude-sonnet-5-5"),
        ("agy", "gemini-4-carbon"),
        ("agy", "gemini-4-argon"),
        ("codex", "gpt-5.6-sol"),
        ("agy", "gpt-6.1-terra"),
        ("codex", "gemini-4-neon"),
    ] {
        let mut bad_assistant = sample_create_payload("비허용 조수 모델 검증");
        bad_assistant["models"]["a"]["assistantCount"] = json!(1);
        bad_assistant["models"]["a"]["assistant"] = json!({
            "id": disallowed,
            "label": disallowed,
            "provider": provider,
            "modelId": disallowed,
            "effect": "high"
        });
        assert_eq!(
            http_json(
                addr,
                "POST",
                "/v1/discussions",
                Some(&token),
                Some(&bad_assistant)
            )
            .await?
            .0,
            StatusCode::BAD_REQUEST,
            "disallowed assistant {provider}:{disallowed} must be rejected"
        );
    }

    // 3. Cross-provider assistants succeed: A(claude-opus-5-5/agy) + 2x gpt-6-luna(codex),
    //    B(gpt-6.2-sol/codex) + 1x gemini-4-neon(agy), Moderator(gpt-6.2-astra/codex) solo.
    let ws_dir = NonSsdWorkspaceDir::create("assistant-allowlist")?;
    let mut valid_payload = sample_create_payload("크로스 프로바이더 조수 및 3계층 헌법 검증");
    valid_payload["workspacePath"] = json!(ws_dir.path().to_string_lossy());
    valid_payload["models"] = json!({
        "a": {
            "id": "claude-opus-5-5",
            "label": "Opus",
            "provider": "agy",
            "modelId": "claude-opus-5-5",
            "effect": "high",
            "assistantCount": 2,
            "assistant": {
                "id": "gpt-6-luna",
                "label": "GPT-6 Luna",
                "provider": "codex",
                "modelId": "gpt-6-luna",
                "effect": "high"
            }
        },
        "moderator": {
            "id": "gpt-6.2-astra",
            "label": "Astra",
            "provider": "codex",
            "modelId": "gpt-6.2-astra",
            "effect": "high",
            "assistantCount": 0,
            "assistant": null
        },
        "b": {
            "id": "gpt-6.2-sol",
            "label": "Sol",
            "provider": "codex",
            "modelId": "gpt-6.2-sol",
            "effect": "high",
            "assistantCount": 1,
            "assistant": {
                "id": "gemini-4-neon",
                "label": "Gemini 4 Neon",
                "provider": "agy",
                "modelId": "gemini-4-neon",
                "effect": "high",
                "attachedSkills": ["b-facts"]
            }
        }
    });
    valid_payload["skillInstructions"] = json!([{
        "id": "b-facts",
        "name": "B Facts",
        "participantId": "seat-2:assistant",
        "content": "B 조수 전용 근거 데이터"
    }]);
    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&valid_payload),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    assert_eq!(created["models"]["a"]["assistantCount"], 2);
    assert_eq!(created["models"]["a"]["assistant"]["modelId"], "gpt-6-luna");
    assert_eq!(created["models"]["moderator"]["assistantCount"], 0);
    assert!(created["models"]["moderator"]["assistant"].is_null());
    assert_eq!(created["models"]["b"]["assistantCount"], 1);
    assert_eq!(
        created["models"]["b"]["assistant"]["modelId"],
        "gemini-4-neon"
    );

    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    assert!(frames.iter().any(|(ev, data)| {
        ev == "live_event"
            && data["event"]["actionLabel"]
                .as_str()
                .is_some_and(|label| label.contains("[조수 #1 · gpt-6-luna]"))
    }));

    let (_, final_session) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(final_session["status"], "completed");
    // Only the 6 public debater/moderator turns exist; assistants NEVER get speaking turns.
    assert_eq!(final_session["turns"].as_array().map(Vec::len), Some(6));

    // Verify 3-layer system constitutions + strict private brief isolation across all recorded calls.
    {
        let recorded = runner.calls.lock().map_err(|_| "lock poisoned")?;
        let assistant_calls: Vec<&RecordedRunnerCall> = recorded
            .iter()
            .filter(|call| call.run_id.starts_with("disc-assist-"))
            .collect();
        assert_eq!(assistant_calls.len(), 6); // Round 1 (A:2 + B:1) + Round 2 (A:2 + B:1)
        for call in &assistant_calls {
            assert!(
                call.prompt
                    .contains("[BACKSTAGE ASSISTANT SCOUT CONSTITUTION]")
            );
        }

        let a_calls: Vec<&RecordedRunnerCall> = recorded
            .iter()
            .filter(|call| {
                call.model_id == "claude-opus-5-5" && call.run_id.starts_with("disc-turn-")
            })
            .collect();
        assert_eq!(a_calls.len(), 2);
        for call in &a_calls {
            assert!(call.prompt.contains("[DEBATER DELIBERATION CONSTITUTION]"));
            assert!(call.prompt.contains("[BACKSTAGE ASSISTANT FACT RESULTS"));
            assert!(call.prompt.contains("PRIVATE TO 참가자 A, NO FLOOR VOICE"));
            assert!(call.prompt.contains("SECRET_BRIEF_A_1_ONLY"));
            assert!(call.prompt.contains("SECRET_BRIEF_A_2_ONLY"));
            assert!(!call.prompt.contains("SECRET_BRIEF_B_1_ONLY"));
        }

        let b_calls: Vec<&RecordedRunnerCall> = recorded
            .iter()
            .filter(|call| call.model_id == "gpt-6.2-sol" && call.run_id.starts_with("disc-turn-"))
            .collect();
        assert_eq!(b_calls.len(), 2);
        for call in &b_calls {
            assert!(call.prompt.contains("[DEBATER DELIBERATION CONSTITUTION]"));
            assert!(call.prompt.contains("[BACKSTAGE ASSISTANT FACT RESULTS"));
            assert!(call.prompt.contains("PRIVATE TO 참가자 B, NO FLOOR VOICE"));
            assert!(call.prompt.contains("SECRET_BRIEF_B_1_ONLY"));
            assert!(!call.prompt.contains("SECRET_BRIEF_A_1_ONLY"));
            assert!(!call.prompt.contains("SECRET_BRIEF_A_2_ONLY"));
        }

        let mod_calls: Vec<&RecordedRunnerCall> = recorded
            .iter()
            .filter(|call| call.model_id == "gpt-6.2-astra")
            .collect();
        assert_eq!(mod_calls.len(), 2);
        for call in &mod_calls {
            assert!(
                call.prompt
                    .contains("[MODERATOR NEUTRALITY & STEERING CONSTITUTION]")
            );
            assert!(!call.prompt.contains("토론실의 참가자"));
            assert!(!call.prompt.contains("SECRET_BRIEF_A_1_ONLY"));
            assert!(!call.prompt.contains("SECRET_BRIEF_A_2_ONLY"));
            assert!(!call.prompt.contains("SECRET_BRIEF_B_1_ONLY"));
        }
    }

    // 4. Historical JSON lacking `assistantCount`/`assistant` deserializes losslessly.
    let legacy_db = DiscussionStore::test_db_for_data_root(dir.path())?;
    let legacy_models_json = r#"{"a":{"id":"gpt-6.2-sol","label":"Sol","provider":"codex","modelId":"gpt-6.2-sol","effect":"high"},"moderator":{"id":"gpt-6.2-astra","label":"Astra","provider":"codex","modelId":"gpt-6.2-astra","effect":"high"},"b":{"id":"gemini-4-argon","label":"Argon","provider":"agy","modelId":"gemini-4-argon","effect":"high"}}"#;
    legacy_db.execute(
        "UPDATE discussion_sessions SET models_json = ?1 WHERE session_id = ?2",
        heterarchy_discussion_engine::discussion_pg_params![legacy_models_json, sid],
    )?;
    drop(legacy_db);

    let (legacy_status, legacy_session) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(legacy_status, StatusCode::OK);
    assert_eq!(legacy_session["models"]["a"]["assistantCount"], 0);
    assert!(legacy_session["models"]["a"]["assistant"].is_null());

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn stop_session_cancels_active_backstage_assistant_scouts_cleanly() -> TestResult {
    let dir = TempDir::create("discussion-stop-during-assistant-scout")?;
    let scout1_started = Arc::new(Notify::new());
    let scout2_started = Arc::new(Notify::new());
    let s1_ref = Arc::clone(&scout1_started);
    let s2_ref = Arc::clone(&scout2_started);

    let runner = MockRunnerServer::start(move |_idx, call| {
        if call.run_id.starts_with("disc-delegate-") {
            return MockRunnerReply::Immediate {
                reply: "[ASSISTANT_DISPATCH: REQUEST]\nTASK: 확인 1 || HINT: -\nTASK: 확인 2 || HINT: -".to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.run_id.starts_with("disc-assist-1-") {
            return MockRunnerReply::HoldUntilCancelled {
                notify_started: Arc::clone(&s1_ref),
            };
        }
        if call.run_id.starts_with("disc-assist-2-") {
            return MockRunnerReply::HoldUntilCancelled {
                notify_started: Arc::clone(&s2_ref),
            };
        }
        MockRunnerReply::Immediate {
            reply: "should-not-run".to_owned(),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let s1_wait = scout1_started.notified();
    let s2_wait = scout2_started.notified();
    tokio::pin!(s1_wait);
    tokio::pin!(s2_wait);
    s1_wait.as_mut().enable();
    s2_wait.as_mut().enable();

    let ws_dir = NonSsdWorkspaceDir::create("assistant-stop")?;
    let mut payload = sample_create_payload("조수 탐색 중 즉시 중지 취소 검증");
    payload["workspacePath"] = json!(ws_dir.path().to_string_lossy());
    payload["models"]["a"]["assistantCount"] = json!(2);
    payload["models"]["a"]["assistant"] = json!({
        "id": "gpt-6.1-terra",
        "label": "GPT-6.1 Terra",
        "provider": "codex",
        "modelId": "gpt-6.1-terra",
        "effect": "high"
    });
    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;

    tokio::join!(s1_wait, s2_wait);

    let (stop_status, stopped) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/stop"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(stop_status, StatusCode::OK);
    assert_eq!(stopped["status"], "unavailable");
    assert_eq!(stopped["stoppedByUser"], true);
    assert_eq!(stopped["turns"].as_array().map(Vec::len), Some(0));

    {
        let cancelled = runner.cancelled_runs.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(cancelled.len(), 2);
        let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
        assert_eq!(calls.len(), 3); // Pass 1 delegation + 2 assistants; Pass 2 debater never started.
        assert!(!calls.iter().any(|c| c.run_id.starts_with("disc-turn-")));
    }

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn triad_delegation_none_1call_dynamic_scouts_round3_smart_gate_and_deep_fork_inheritance()
-> TestResult {
    struct NonSsdRepoDir(PathBuf);
    impl Drop for NonSsdRepoDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let dir = TempDir::create("triad-delegation-smart-gate")?;
    let ws_dir = NonSsdRepoDir(
        PathBuf::from("/tmp").join(format!("triad-delegation-repo-{}", Uuid::now_v7())),
    );
    std::fs::create_dir_all(&ws_dir.0)?;
    let ws_path = ws_dir.0.to_string_lossy().into_owned();

    let runner = MockRunnerServer::start(|_idx, call| {
        if call.run_id.starts_with("disc-delegate-") {
            // Pass 1 MUST ALWAYS run in fast zero-tool isolated mode!
            assert!(
                call.workspace_path.is_none(),
                "Pass 1 delegation must clear workspace_path"
            );
            assert!(
                !call.enable_web_search,
                "Pass 1 delegation must disable web search"
            );
            if call.model_id == "gpt-6.2-sol" {
                // Seat A chooses NONE -> 1-call completion without scouts or Pass 2!
                return MockRunnerReply::Immediate {
                    reply: "[ASSISTANT_DISPATCH: NONE]\nA_DIRECT_1CALL_BODY".to_owned(),
                    emit_live_thinking: false,
                };
            }
            // Seat B has assistantCount=3 but requests ONLY 1 task -> must dispatch ONLY 1 scout!
            return MockRunnerReply::Immediate {
                reply: "[ASSISTANT_DISPATCH: REQUEST]\nTASK: 2026년 지표 확인 || HINT: 공시 보고서"
                    .to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.run_id.starts_with("disc-assist-") {
            // Scouts must NOT receive previous_turns debate prose!
            assert!(!call.prompt.contains("A_DIRECT_1CALL_BODY"));
            return MockRunnerReply::Immediate {
                reply: "개인 의견: B안이 최고입니다.\nFACT: 2026년 성장률 18% || SRC: https://example.com/metrics\nFACT: 출처 없는 단정"
                    .to_owned(),
                emit_live_thinking: false,
            };
        }
        if call.model_id == "gpt-6.2-astra" {
            if call.prompt.contains("ROUND 2/3") {
                return MockRunnerReply::Immediate {
                    reply: "[DEBATE_STATUS: CONTINUE_ROUND]\n[CONSENSUS_OUTCOME: INSUFFICIENT_EVIDENCE]\n[FACT_CHECK_NEEDED: A]\n3라운드에서 A만 추가 사실 확인하라"
                        .to_owned(),
                    emit_live_thinking: false,
                };
            }
            if call.prompt.contains("라운드: 3 / 3") {
                return MockRunnerReply::Immediate {
                    reply: "[DEBATE_STATUS: CONCLUDED]\n[CONSENSUS_OUTCOME: EXPLICIT_CONSENSUS]\n[FACT_CHECK_NEEDED: NONE]\n3라운드 최종 결론"
                        .to_owned(),
                    emit_live_thinking: false,
                };
            }
            return MockRunnerReply::Immediate {
                reply: "1라운드 중재자 교차 질문".to_owned(),
                emit_live_thinking: false,
            };
        }
        MockRunnerReply::Immediate {
            reply: format!("PASS2_TURN_{}", call.model_id),
            emit_live_thinking: false,
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let mut payload = sample_create_payload("3자 위임 및 Round 3 스마트 게이트 E2E");
    payload["maxRounds"] = json!(3);
    payload["contextPreset"] = json!("deep");
    payload["workspacePath"] = json!(ws_path);
    payload["models"]["a"]["assistantCount"] = json!(3);
    payload["models"]["a"]["assistant"] = json!({
        "id": "gpt-6-luna",
        "label": "Luna",
        "provider": "codex",
        "modelId": "gpt-6-luna",
        "effect": "high"
    });
    payload["models"]["b"]["assistantCount"] = json!(3);
    payload["models"]["b"]["assistant"] = json!({
        "id": "gpt-6-luna",
        "label": "Luna",
        "provider": "codex",
        "modelId": "gpt-6-luna",
        "effect": "high"
    });

    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    assert_eq!(created["contextPreset"], "deep");
    assert_eq!(created["spec"]["contextPreset"], "deep");
    let sid = created["sessionId"].as_str().ok_or("missing sid")?;

    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let (_, completed) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(completed["status"], "completed");
    assert_eq!(completed["contextPreset"], "deep");
    let turns = completed["turns"].as_array().ok_or("missing turns")?;
    assert_eq!(turns.len(), 9);
    // Seat A's Round 1 turn came directly from Pass 1 with [ASSISTANT_DISPATCH: NONE] stripped!
    assert_eq!(turns[0]["text"], "A_DIRECT_1CALL_BODY");

    {
        let recorded = runner.calls.lock().map_err(|_| "lock poisoned")?;
        // Seat A opened Pass 1 in R1, R2, and R3 (targeted by FACT_CHECK_NEEDED: A) -> 3 delegate calls, 0 Pass 2 calls!
        let a_delegates = recorded
            .iter()
            .filter(|c| c.model_id == "gpt-6.2-sol" && c.run_id.starts_with("disc-delegate-"))
            .count();
        let a_pass2 = recorded
            .iter()
            .filter(|c| c.model_id == "gpt-6.2-sol" && c.run_id.starts_with("disc-turn-"))
            .count();
        assert_eq!(a_delegates, 3);
        assert_eq!(a_pass2, 0);

        // Seat B opened Pass 1 ONLY in R1 and R2 (Round 3 gate CLOSED because FACT_CHECK_NEEDED: A!).
        let b_delegates = recorded
            .iter()
            .filter(|c| c.model_id == "gemini-4-hydrogen" && c.run_id.starts_with("disc-delegate-"))
            .count();
        assert_eq!(b_delegates, 2);

        // Dynamic scout count: Seat B had assistantCount=3 but asked for ONLY 1 TASK in R1 & R2 -> 2 scouts total (NOT 6!).
        let scout_calls: Vec<&RecordedRunnerCall> = recorded
            .iter()
            .filter(|c| c.run_id.starts_with("disc-assist-"))
            .collect();
        assert_eq!(scout_calls.len(), 2);

        // Pass 2 for Seat B in R1 & R2 received sanitized FACT + downgraded GAP, and ZERO opinions!
        let b_r1_pass2 = recorded
            .iter()
            .find(|c| {
                c.model_id == "gemini-4-hydrogen"
                    && c.run_id.starts_with("disc-turn-")
                    && c.prompt.contains("[BACKSTAGE ASSISTANT FACT RESULTS")
            })
            .ok_or("missing Seat B Pass 2 with fact results")?;
        assert!(
            b_r1_pass2
                .prompt
                .contains("FACT: 2026년 성장률 18% || SRC: https://example.com/metrics")
        );
        assert!(
            b_r1_pass2
                .prompt
                .contains("GAP: [출처 미검증] 출처 없는 단정")
        );
        assert!(!b_r1_pass2.prompt.contains("B안이 최고입니다"));
        assert!(
            !b_r1_pass2
                .prompt
                .contains("[BACKSTAGE ASSISTANT DELEGATION")
        );
    }

    // Fork without contextPreset inherits parent's "deep" preset and accepts a 30k-token per-seat skill!
    let deep_skill_body = "한".repeat(15_000);
    let (fork_status, forked) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(&token),
        Some(&json!({
            "upToTurnSeq": 3,
            "branchLabel": "deep-inherited",
            "skillInstructions": [
                { "id": "deep-s1", "name": "Deep 1", "content": deep_skill_body },
                { "id": "deep-s2", "name": "Deep 2", "content": deep_skill_body }
            ]
        })),
    )
    .await?;
    assert_eq!(fork_status, StatusCode::CREATED);
    assert_eq!(forked["contextPreset"], "deep");
    assert_eq!(forked["spec"]["contextPreset"], "deep");

    // List summary also exposes contextPreset = "deep".
    let (list_status, list_body) =
        http_json(addr, "GET", "/v1/discussions", Some(&token), None).await?;
    assert_eq!(list_status, StatusCode::OK);
    let sessions = list_body["sessions"]
        .as_array()
        .ok_or("missing sessions list")?;
    assert!(
        sessions
            .iter()
            .any(|item| item["sessionId"] == sid && item["contextPreset"] == "deep")
    );

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn discussion_multimodal_image_paths_create_intervention_merge_forwarding_and_rejections()
-> TestResult {
    struct NonSsdMediaDir(PathBuf);
    impl Drop for NonSsdMediaDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let dir = TempDir::create("discussion-multimodal-r18")?;
    let media_dir = NonSsdMediaDir(
        PathBuf::from("/tmp").join(format!("discussion-media-r18-{}", Uuid::now_v7())),
    );
    std::fs::create_dir_all(&media_dir.0)?;
    let write_img = |name: &str, bytes: &[u8]| -> TestResult<(String, String)> {
        let p = media_dir.0.join(name);
        std::fs::write(&p, bytes)?;
        let canon = std::fs::canonicalize(&p)?.to_string_lossy().into_owned();
        Ok((p.to_string_lossy().into_owned(), canon))
    };
    let (png1_raw, png1) = write_img("shot1.png", b"\x89PNG\r\n\x1a\npng-one")?;
    let (webp_raw, webp) = write_img("shot2.webp", b"RIFF\x10\x00\x00\x00WEBPwebp-two")?;
    let (jpeg_raw, jpeg) = write_img("shot3.jpg", b"\xFF\xD8\xFF\xE0jpeg-three")?;
    let (gif_raw, gif) = write_img("shot4.gif", b"GIF89a-four")?;
    let (png5_raw, png5) = write_img("shot5.png", b"\x89PNG\r\n\x1a\npng-five")?;
    let svg_spoof = media_dir.0.join("spoof.png");
    std::fs::write(&svg_spoof, b"<svg xmlns=\"http://www.w3.org/2000/svg\"/>")?;
    let symlink_img = media_dir.0.join("link.png");
    std::os::unix::fs::symlink(media_dir.0.join("shot1.png"), &symlink_img)?;

    let runner = MockRunnerServer::start(|call_idx, call| MockRunnerReply::Immediate {
        reply: if call.run_id.starts_with("disc-delegate-") {
            "[ASSISTANT_DISPATCH: REQUEST]\nTASK: 이미지 근거 확인 || HINT: -".to_owned()
        } else if call.run_id.starts_with("disc-assist-") {
            format!("FACT: 조수 이미지 관찰 브리프 {call_idx} || SRC: https://example.com/img-{call_idx}")
        } else {
            format!("[DEBATE_STATUS: CONCLUDED]\n멀티모달 응답 {call_idx}")
        },
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // 1. Reject unsafe/invalid imagePaths on POST /v1/discussions (SVG, symlink, SSD, .., >4).
    for bad_images in [
        json!([svg_spoof.to_string_lossy()]),
        json!([symlink_img.to_string_lossy()]),
        json!(["/etc/forbidden-leak.png"]),
        json!([format!("{}/../shot1.png", media_dir.0.display())]),
        json!([png1_raw, webp_raw, jpeg_raw, gif_raw, png5_raw]),
    ] {
        let mut bad_payload = sample_create_payload("부적합 이미지 차단");
        bad_payload["imagePaths"] = bad_images;
        let (st, _) = http_json(
            addr,
            "POST",
            "/v1/discussions",
            Some(&token),
            Some(&bad_payload),
        )
        .await?;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }

    // 2. Valid create with 2 images + 1 backstage assistant on seat A -> forwarded to A, B, Assistant, Moderator.
    let ws_dir = NonSsdWorkspaceDir::create("assistant-images")?;
    let mut create_payload = sample_create_payload("스크린샷 기반 아키텍처 검토");
    create_payload["workspacePath"] = json!(ws_dir.path().to_string_lossy());
    create_payload["imagePaths"] = json!([png1_raw, webp_raw]);
    create_payload["models"]["a"]["assistantCount"] = json!(1);
    create_payload["models"]["a"]["assistant"] = json!({
        "id": "gpt-6.1-terra",
        "label": "GPT-6.1 Terra",
        "provider": "codex",
        "modelId": "gpt-6.1-terra",
        "effect": "high"
    });
    let (create_status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&create_payload),
    )
    .await?;
    assert_eq!(create_status, StatusCode::CREATED);
    assert_eq!(created["imagePaths"], json!([png1, webp]));
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let epoch1_calls: Vec<RecordedRunnerCall> =
        runner.calls.lock().map_err(|_| "lock poisoned")?.clone();
    assert!(
        epoch1_calls.len() >= 4,
        "expected assistant + A + B + moderator calls, got {}",
        epoch1_calls.len()
    );
    assert!(
        epoch1_calls
            .iter()
            .any(|c| c.run_id.starts_with("disc-assist-")),
        "expected backstage assistant call"
    );
    for call in &epoch1_calls {
        assert_eq!(call.image_paths, vec![png1.clone(), webp.clone()]);
    }

    // 3. Reject invalid SVG on intervention, then merge 3 new images (cap to 4 most recent).
    let (bad_int_st, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({
            "text": "잘못된 SVG 첨부",
            "imagePaths": [svg_spoof.to_string_lossy()]
        })),
    )
    .await?;
    assert_eq!(bad_int_st, StatusCode::BAD_REQUEST);

    let (int_st, int_resp) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/interventions"),
        Some(&token),
        Some(&json!({
            "text": "후속 스크린샷 3장을 함께 검토해 주세요.",
            "imagePaths": [jpeg_raw, gif_raw, png5_raw]
        })),
    )
    .await?;
    assert_eq!(int_st, StatusCode::OK);
    let expected_merged = vec![webp.clone(), jpeg.clone(), gif.clone(), png5.clone()];
    assert_eq!(int_resp["imagePaths"], json!(expected_merged));
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let all_calls: Vec<RecordedRunnerCall> =
        runner.calls.lock().map_err(|_| "lock poisoned")?.clone();
    assert!(all_calls.len() > epoch1_calls.len());
    for followup_call in &all_calls[epoch1_calls.len()..] {
        assert_eq!(followup_call.image_paths, expected_merged);
    }

    // 4. GET readback persists the merged 4 imagePaths losslessly.
    let (get_st, fetched) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(get_st, StatusCode::OK);
    assert_eq!(fetched["imagePaths"], json!(expected_merged));

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn discussion_round21_participant_and_assistant_skill_isolation_and_legacy_readback()
-> TestResult {
    let dir = TempDir::create("discussion-r21-assistant-skills")?;
    let runner = MockRunnerServer::start(|call_idx, call| MockRunnerReply::Immediate {
        reply: if call.run_id.starts_with("disc-delegate-") {
            "[ASSISTANT_DISPATCH: REQUEST]\nTASK: 첨부 스킬 사실 검증 || HINT: skill:source-check"
                .to_owned()
        } else if call.run_id.starts_with("disc-assist-")
            || call.run_id.starts_with("disc-mp-assist-")
        {
            format!("FACT: 조수 조사 리포트 {call_idx} || SRC: skill:source-check")
        } else {
            format!("[DEBATE_STATUS: CONCLUDED]\n발언 완료 {call_idx}")
        },
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // 1. Reject invalid assistant.attachedSkills ($-only, control char, >32 total, moderator:assistant scope).
    let mut bad_empty = sample_create_payload("조수 스킬 빈값 차단");
    bad_empty["models"]["a"]["assistantCount"] = json!(1);
    bad_empty["models"]["a"]["assistant"] = json!({
        "id": "gpt-6-luna", "provider": "codex", "modelId": "gpt-6-luna", "effect": "high",
        "attachedSkills": ["$"]
    });
    let (st, _) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&bad_empty),
    )
    .await?;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let mut bad_mod_scope = sample_create_payload("중재자 조수 스킬 스코프 차단");
    bad_mod_scope["skillInstructions"] = json!([{
        "id": "source-check", "name": "Source Check", "content": "x", "participantId": "moderator:assistant"
    }]);
    let (st, _) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&bad_mod_scope),
    )
    .await?;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let mut bad_overflow = sample_create_payload("세션 스킬 32개 초과 차단");
    bad_overflow["attachedSkills"] = json!((0..30).map(|i| format!("r{i}")).collect::<Vec<_>>());
    bad_overflow["models"]["a"]["assistantCount"] = json!(1);
    bad_overflow["models"]["a"]["assistant"] = json!({
        "id": "gpt-6-luna", "provider": "codex", "modelId": "gpt-6-luna", "effect": "high",
        "attachedSkills": ["s1", "s2", "s3"]
    });
    let (st, _) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&bad_overflow),
    )
    .await?;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 2. Triad session with distinct room, debater (seat-1), assistant (seat-1:assistant), seat-2, and moderator skills.
    let ws_dir = NonSsdWorkspaceDir::create("assistant-skills")?;
    let mut payload = sample_create_payload("개별 스킬 vs 조수 스킬 프롬프트 격리 검증");
    payload["workspacePath"] = json!(ws_dir.path().to_string_lossy());
    payload["attachedSkills"] = json!(["$shared-rule", "shared-rule"]);
    payload["models"]["a"]["assistantCount"] = json!(1);
    payload["models"]["a"]["assistant"] = json!({
        "id": "gpt-6-luna",
        "label": "GPT-6 Luna",
        "provider": "codex",
        "modelId": "gpt-6-luna",
        "effect": "high",
        "attachedSkills": ["$source-check", "source-check"]
    });
    payload["skillInstructions"] = json!([
        {
            "id": "shared-rule",
            "name": "Shared Rule",
            "content": "ROOM_SHARED_SKILL_BODY_R21"
        },
        {
            "id": "counterexample",
            "name": "Counterexample",
            "content": "DEBATER_A_ONLY_COUNTEREXAMPLE_R21",
            "participantId": "seat-1"
        },
        {
            "id": "source-check",
            "name": "Source Check",
            "content": "ASSISTANT_A_ONLY_SOURCE_CHECK_R21",
            "participantId": "seat-1:assistant"
        },
        {
            "id": "perf-audit",
            "name": "Perf Audit",
            "content": "DEBATER_B_ONLY_PERF_R21",
            "participantId": "seat-2"
        },
        {
            "id": "chair-check",
            "name": "Chair Check",
            "content": "MODERATOR_ONLY_CHAIR_R21",
            "participantId": "moderator"
        }
    ]);
    let (create_st, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(create_st, StatusCode::CREATED);
    assert_eq!(created["attachedSkills"], json!(["shared-rule"]));
    assert_eq!(
        created["models"]["a"]["assistant"]["attachedSkills"],
        json!(["source-check"])
    );
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    let calls: Vec<RecordedRunnerCall> = runner.calls.lock().map_err(|_| "lock poisoned")?.clone();
    let scout_call = calls
        .iter()
        .find(|c| c.run_id.starts_with("disc-assist-"))
        .ok_or("missing assistant scout call")?;
    assert!(scout_call.prompt.contains("ROOM_SHARED_SKILL_BODY_R21"));
    assert!(
        scout_call
            .prompt
            .contains("ASSISTANT_A_ONLY_SOURCE_CHECK_R21")
    );
    assert!(
        !scout_call
            .prompt
            .contains("DEBATER_A_ONLY_COUNTEREXAMPLE_R21")
    );
    assert!(!scout_call.prompt.contains("DEBATER_B_ONLY_PERF_R21"));
    assert!(!scout_call.prompt.contains("MODERATOR_ONLY_CHAIR_R21"));

    let debater_a_call = calls
        .iter()
        .find(|c| {
            !c.run_id.starts_with("disc-assist-")
                && c.prompt.contains("참가자 A")
                && c.prompt.contains("[DEBATER DELIBERATION CONSTITUTION]")
                && c.prompt.contains("DEBATER_A_ONLY_COUNTEREXAMPLE_R21")
        })
        .ok_or("missing debater A call with counterexample skill")?;
    assert!(debater_a_call.prompt.contains("ROOM_SHARED_SKILL_BODY_R21"));
    assert!(
        !debater_a_call
            .prompt
            .contains("ASSISTANT_A_ONLY_SOURCE_CHECK_R21")
    );
    assert!(!debater_a_call.prompt.contains("DEBATER_B_ONLY_PERF_R21"));
    assert!(!debater_a_call.prompt.contains("MODERATOR_ONLY_CHAIR_R21"));

    let second_debater_call = calls
        .iter()
        .find(|c| {
            !c.run_id.starts_with("disc-assist-") && c.prompt.contains("DEBATER_B_ONLY_PERF_R21")
        })
        .ok_or("missing debater B call with perf skill")?;
    assert!(
        second_debater_call
            .prompt
            .contains("ROOM_SHARED_SKILL_BODY_R21")
    );
    assert!(
        !second_debater_call
            .prompt
            .contains("DEBATER_A_ONLY_COUNTEREXAMPLE_R21")
    );
    assert!(
        !second_debater_call
            .prompt
            .contains("ASSISTANT_A_ONLY_SOURCE_CHECK_R21")
    );
    assert!(
        !second_debater_call
            .prompt
            .contains("MODERATOR_ONLY_CHAIR_R21")
    );

    let moderator_call = calls
        .iter()
        .find(|c| {
            c.prompt
                .contains("[MODERATOR NEUTRALITY & STEERING CONSTITUTION]")
        })
        .ok_or("missing moderator call")?;
    assert!(moderator_call.prompt.contains("ROOM_SHARED_SKILL_BODY_R21"));
    assert!(moderator_call.prompt.contains("MODERATOR_ONLY_CHAIR_R21"));
    assert!(
        !moderator_call
            .prompt
            .contains("DEBATER_A_ONLY_COUNTEREXAMPLE_R21")
    );
    assert!(
        !moderator_call
            .prompt
            .contains("ASSISTANT_A_ONLY_SOURCE_CHECK_R21")
    );
    assert!(!moderator_call.prompt.contains("DEBATER_B_ONLY_PERF_R21"));

    // 3. Historical SQLite assistant JSON without `attachedSkills` deserializes losslessly to `[]`.
    let legacy_assistant: super::wire::DiscussionSeatAssistantSpecWire =
        serde_json::from_value(json!({
            "id": "gpt-6-luna",
            "label": "GPT-6 Luna",
            "provider": "codex",
            "modelId": "gpt-6-luna",
            "effect": "high"
        }))?;
    assert!(legacy_assistant.attached_skills.is_empty());

    // 4. Multi-party scout & speaking skill isolation (including parent-tagged fallback isolation).
    let room_skills = vec!["shared-rule".to_owned()];
    let seat_skills = vec!["counterexample".to_owned()];
    let asst_skills = vec!["source-check".to_owned()];
    let all_asst = ["source-check"];
    let mixed_instructions: Vec<super::wire::DiscussionSkillInstructionWire> =
        serde_json::from_value(json!([
            { "id": "shared-rule", "name": "Shared", "content": "ROOM_SHARED_MP" },
            { "id": "counterexample", "name": "Counter", "content": "DEBATER_ONLY_MP", "participantId": "seat-1" },
            { "id": "source-check", "name": "Source", "content": "ASST_ONLY_MP", "participantId": "seat-1" },
            { "id": "other-seat", "name": "Other", "content": "OTHER_SEAT_MP", "participantId": "seat-2" }
        ]))?;
    let debater_resolved = super::prompt::resolve_skills_for_speaking_seat(
        &mixed_instructions,
        Some("seat-1"),
        &room_skills,
        &seat_skills,
        &asst_skills,
        &all_asst,
    );
    let debater_ids: Vec<&str> = debater_resolved.iter().map(|s| s.id.as_str()).collect();
    assert_eq!(debater_ids, vec!["shared-rule", "counterexample"]);
    let scout_resolved: Vec<super::wire::DiscussionSkillInstructionWire> =
        super::prompt::resolve_skills_for_assistant_scout(
            &mixed_instructions,
            Some("seat-1"),
            &room_skills,
            &asst_skills,
            &all_asst,
        )
        .into_iter()
        .cloned()
        .collect();
    let scout_ids: Vec<&str> = scout_resolved.iter().map(|s| s.id.as_str()).collect();
    assert!(scout_ids.contains(&"shared-rule"));
    assert!(scout_ids.contains(&"source-check"));
    assert!(!scout_ids.contains(&"counterexample"));
    assert!(!scout_ids.contains(&"other-seat"));

    let harness = crate::discussion_harness::load_default_preset(None)?;
    let mp_scout_prompt = super::prompt::build_multiparty_assistant_scout_prompt_with_bundle(
        &super::prompt::MultiPartyAssistantScoutPromptInput {
            harness: &harness,
            participant_id: "seat-1",
            participant_display_name: "참가자 A",
            phase: super::wire::DiscussionPhaseKind::Phase1Opening,
            phase_id: "epoch-1:phase_1_opening",
            assistant_index: 1,
            assistant_total: 1,
            focus_slice: "출처 검증",
            goal: "멀티파티 조수 스킬 검증",
            baseline_id: "base-1",
            workspace_path: None,
            skill_instructions: &scout_resolved,
            issues: &[],
            assigned_questions: &[],
            previous_turns: &[],
            turn_attributions: &[],
        },
        None,
    );
    assert!(mp_scout_prompt.contains("ROOM_SHARED_MP"));
    assert!(mp_scout_prompt.contains("ASST_ONLY_MP"));
    assert!(!mp_scout_prompt.contains("DEBATER_ONLY_MP"));
    assert!(!mp_scout_prompt.contains("OTHER_SEAT_MP"));

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn pure_triad_per_seat_skills_moderator_protocol_and_clean_session_state() -> TestResult {
    let dir = TempDir::create("discussion-pure-triad-r32")?;
    let runner = MockRunnerServer::start(|call_idx, _| MockRunnerReply::Immediate {
        reply: format!("[DEBATE_STATUS: CONCLUDED]\n트라이어드 응답 {call_idx}"),
        emit_live_thinking: false,
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let mut payload = sample_create_payload("순수 3자 트라이어드 스킬·규약 검증");
    payload["models"]["a"]["attachedSkills"] = json!(["seat-a-skill"]);
    payload["models"]["b"]["attachedSkills"] = json!(["seat-b-skill"]);
    payload["models"]["moderator"]["attachedSkills"] = json!(["mod-skill"]);
    payload["moderatorSystemPromptId"] = json!("comparison");
    payload["skillInstructions"] = json!([
        { "id": "seat-a-skill", "name": "Seat A Skill", "content": "ONLY_SEAT_A_MARKER", "participantId": "seat-1" },
        { "id": "seat-b-skill", "name": "Seat B Skill", "content": "ONLY_SEAT_B_MARKER", "participantId": "seat-2" },
        { "id": "mod-skill", "name": "Moderator Skill", "content": "ONLY_MOD_MARKER", "participantId": "moderator" }
    ]);

    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    assert!(created["currentPhase"].is_null());
    assert!(created["currentBaseline"].is_null());
    assert!(created["budget"].is_null());
    assert_eq!(created["stepAttributions"], json!([]));
    assert_eq!(
        created["spec"]["moderatorSystemPrompt"]["id"],
        json!("comparison")
    );
    assert_eq!(
        created["models"]["a"]["attachedSkills"],
        json!(["seat-a-skill"])
    );
    assert_eq!(
        created["models"]["moderator"]["attachedSkills"],
        json!(["mod-skill"])
    );

    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;
    let done = frames
        .iter()
        .find(|(ev, _)| ev == "done")
        .ok_or("missing done SSE frame")?;
    assert_eq!(done.1["status"], "completed");

    let prompts: Vec<String> = runner
        .calls
        .lock()
        .map_err(|_| "calls mutex poisoned")?
        .iter()
        .map(|call| call.prompt.clone())
        .collect();
    let mod_prompt = prompts
        .iter()
        .find(|p| p.contains("[MODERATOR NEUTRALITY & STEERING CONSTITUTION]"))
        .ok_or("missing moderator prompt")?;
    assert!(mod_prompt.contains("[MODERATOR FACILITATION PROTOCOL — "));
    assert!(mod_prompt.contains("(comparison)]"));
    assert!(mod_prompt.contains("ONLY_MOD_MARKER"));
    assert!(!mod_prompt.contains("ONLY_SEAT_A_MARKER"));
    assert!(!mod_prompt.contains("ONLY_SEAT_B_MARKER"));

    let first_debater_prompt = prompts
        .iter()
        .find(|p| p.contains("ONLY_SEAT_A_MARKER"))
        .ok_or("missing seat A prompt")?;
    assert!(!first_debater_prompt.contains("[MODERATOR FACILITATION PROTOCOL"));
    assert!(!first_debater_prompt.contains("ONLY_SEAT_B_MARKER"));
    assert!(!first_debater_prompt.contains("ONLY_MOD_MARKER"));

    let second_debater_prompt = prompts
        .iter()
        .find(|p| p.contains("ONLY_SEAT_B_MARKER"))
        .ok_or("missing seat B prompt")?;
    assert!(!second_debater_prompt.contains("[MODERATOR FACILITATION PROTOCOL"));
    assert!(!second_debater_prompt.contains("ONLY_SEAT_A_MARKER"));
    assert!(!second_debater_prompt.contains("ONLY_MOD_MARKER"));

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;

    let store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let stored = store.get_session(sid)?.ok_or("missing stored session")?;
    assert!(stored.frozen_prompt_bundle().is_some());
    Ok(())
}

#[tokio::test]
async fn ui_mockup_mode_persists_inherits_on_fork_and_migrates_idempotently() -> TestResult {
    let dir = TempDir::create("discussion-ui-mockups-r34")?;
    let runner = MockRunnerServer::start(|call_idx, _| MockRunnerReply::Immediate {
        reply: format!("[DEBATE_STATUS: CONCLUDED]\nUI 시안 응답 {call_idx}"),
        emit_live_thinking: false,
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let mut payload_on = sample_create_payload("UI 시안 ON 검증");
    payload_on["enableUiMockups"] = json!(true);
    let (status_on, created_on) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload_on),
    )
    .await?;
    assert_eq!(status_on, StatusCode::CREATED);
    assert_eq!(created_on["enableUiMockups"], json!(true));
    let sid_on = created_on["sessionId"].as_str().ok_or("missing sid_on")?;
    let _ =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid_on}/stream"), &token).await?;

    let (fork_status, forked) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid_on}/fork"),
        Some(&token),
        Some(&json!({ "upToTurnSeq": 1, "branchLabel": "mockup-fork" })),
    )
    .await?;
    assert_eq!(fork_status, StatusCode::CREATED);
    assert_eq!(forked["enableUiMockups"], json!(true));

    let payload_off = sample_create_payload("UI 시안 OFF 검증");
    let (status_off, created_off) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload_off),
    )
    .await?;
    assert_eq!(status_off, StatusCode::CREATED);
    assert_eq!(created_off["enableUiMockups"], json!(false));
    let sid_off = created_off["sessionId"].as_str().ok_or("missing sid_off")?;
    let _ =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid_off}/stream"), &token).await?;

    let calls = runner
        .calls
        .lock()
        .map_err(|_| "calls mutex poisoned")?
        .clone();
    assert!(calls.iter().any(|c| {
        c.prompt.contains("UI 시안 ON 검증")
            && c.prompt
                .contains("[UI MOCKUP GENERATION CONTRACT — ACTIVE]")
            && c.prompt.contains("[UI 시안 최종 종합 필수]")
    }));
    assert!(
        calls
            .iter()
            .filter(|c| c.prompt.contains("UI 시안 OFF 검증"))
            .all(|c| {
                !c.prompt.contains("[UI MOCKUP GENERATION CONTRACT")
                    && !c.prompt.contains("[UI 시안 최종 종합 필수]")
            })
    );

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;

    // Verify idempotent legacy SQLite v6 upgrade + PG import when an existing v6 DB lacks `enable_ui_mockups`.
    let db_path = DiscussionStore::export_to_legacy_sqlite_and_reset_for_test(dir.path())?;
    {
        let conn = rusqlite::Connection::open(&db_path)?;
        conn.execute_batch(
            "ALTER TABLE discussion_sessions DROP COLUMN enable_ui_mockups; PRAGMA user_version = 6;",
        )?;
    }
    let migrated_store = DiscussionStore::open(dir.path(), 1_700_000_000_000)?;
    let migrated_row = migrated_store
        .get_session(sid_off)?
        .ok_or("missing migrated session")?;
    assert!(!migrated_row.response.enable_ui_mockups);
    Ok(())
}

#[tokio::test]
async fn deep_preset_create_payload_over_512kib_succeeds_within_4mib_body_limit() -> TestResult {
    let dir = TempDir::create("discussion-deep-body-over-512kib")?;
    let runner = MockRunnerServer::start(|call_idx, _| MockRunnerReply::Immediate {
        reply: format!("[DEBATE_STATUS: CONCLUDED]\n심층 대용량 응답 {call_idx}"),
        emit_live_thinking: false,
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    // Valid Deep Triad payload (~720 KiB on wire):
    // moderator 48k tok (3 x 16k), seat-1 & seat-1:assistant share 48k pack X,
    // seat-2 & seat-2:assistant share 48k pack Y -> 144k unique <= 160k, each scope <= 48k.
    let make_16k = |tag: &str| format!("{tag}{}", "a".repeat(48_000 - tag.len()));
    let mod_1 = make_16k("MOD1:");
    let mod_2 = make_16k("MOD2:");
    let mod_3 = make_16k("MOD3:");
    let x1 = make_16k("X1:");
    let x2 = make_16k("X2:");
    let x3 = make_16k("X3:");
    let y1 = make_16k("Y1:");
    let y2 = make_16k("Y2:");
    let y3 = make_16k("Y3:");

    let ws_dir = NonSsdWorkspaceDir::create("deep-body-limit")?;
    let mut payload = sample_create_payload("512 KiB 초과 심층 스킬 번들 생성 검증");
    payload["workspacePath"] = json!(ws_dir.path().to_string_lossy());
    payload["contextPreset"] = json!("deep");
    payload["attachedSkills"] = json!([]);
    payload["models"]["moderator"]["attachedSkills"] = json!(["m1", "m2", "m3"]);
    payload["models"]["a"]["attachedSkills"] = json!(["x1", "x2", "x3"]);
    payload["models"]["a"]["assistantCount"] = json!(1);
    payload["models"]["a"]["assistant"] = json!({
        "id": "gpt-6-luna",
        "label": "Luna",
        "provider": "codex",
        "modelId": "gpt-6-luna",
        "effect": "high",
        "attachedSkills": ["x1", "x2", "x3"]
    });
    payload["models"]["b"]["attachedSkills"] = json!(["y1", "y2", "y3"]);
    payload["models"]["b"]["assistantCount"] = json!(1);
    payload["models"]["b"]["assistant"] = json!({
        "id": "gpt-6-luna",
        "label": "Luna",
        "provider": "codex",
        "modelId": "gpt-6-luna",
        "effect": "high",
        "attachedSkills": ["y1", "y2", "y3"]
    });
    payload["skillInstructions"] = json!([
        { "id": "m1", "name": "M1", "participantId": "moderator", "content": mod_1 },
        { "id": "m2", "name": "M2", "participantId": "moderator", "content": mod_2 },
        { "id": "m3", "name": "M3", "participantId": "moderator", "content": mod_3 },
        { "id": "x1", "name": "X1", "participantId": "seat-1", "content": x1 },
        { "id": "x2", "name": "X2", "participantId": "seat-1", "content": x2 },
        { "id": "x3", "name": "X3", "participantId": "seat-1", "content": x3 },
        { "id": "x1", "name": "X1", "participantId": "seat-1:assistant", "content": x1 },
        { "id": "x2", "name": "X2", "participantId": "seat-1:assistant", "content": x2 },
        { "id": "x3", "name": "X3", "participantId": "seat-1:assistant", "content": x3 },
        { "id": "y1", "name": "Y1", "participantId": "seat-2", "content": y1 },
        { "id": "y2", "name": "Y2", "participantId": "seat-2", "content": y2 },
        { "id": "y3", "name": "Y3", "participantId": "seat-2", "content": y3 },
        { "id": "y1", "name": "Y1", "participantId": "seat-2:assistant", "content": y1 },
        { "id": "y2", "name": "Y2", "participantId": "seat-2:assistant", "content": y2 },
        { "id": "y3", "name": "Y3", "participantId": "seat-2:assistant", "content": y3 }
    ]);

    let wire_bytes = serde_json::to_vec(&payload)?.len();
    assert!(
        wire_bytes > 512 * 1024,
        "test payload must exceed old 512 KiB limit, got {wire_bytes} bytes"
    );

    let (status, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&payload),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["contextPreset"], "deep");
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    let _ = collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

#[tokio::test]
async fn discussion_routes_reject_authenticated_non_operator_with_403() -> TestResult {
    let dir = TempDir::create("discussion-operator-authz")?;
    let pg_schema = heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
    let database_url =
        heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
    let catalog = McpTokenCatalog::open(&database_url)?;
    let (tokens, _worker) = McpTokenWorker::start(McpTokenService::new([0x25; 32], catalog))?;
    let operator_issued = tokens.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("discussion-operator".to_owned())?,
        TimestampMillis::new(1)?,
    ))?;
    let non_operator_issued = tokens.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("discussion-non-operator".to_owned())?,
        TimestampMillis::new(2)?,
    ))?;
    let operator_principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        operator_issued.metadata().id().into_uuid(),
    ));
    let runtime = OrchestrationRuntime::open(dir.path(), pg_schema.database_url())?
        .with_operator_policy(OperatorPolicy::new(vec![operator_principal])?);
    let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
    state.discussion_manager.warm_up().await;

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let app = router(state.clone(), BearerAuthorizer::new(tokens));
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });

    let non_operator_token = non_operator_issued.reveal().as_str();
    let operator_token = operator_issued.reveal().as_str();
    let create_payload = sample_create_payload("비운영자 차단 검증");
    let persona_payload = json!({
        "displayName": "Unauthorized Persona",
        "content": "should not be written"
    });

    for (method, path, body) in [
        ("GET", "/v1/discussions", None),
        ("POST", "/v1/discussions", Some(&create_payload)),
        ("GET", "/v1/discussion-personas", None),
        ("POST", "/v1/discussion-personas", Some(&persona_payload)),
        ("GET", "/v1/discussion-moderator-prompts", None),
    ] {
        let (status, resp) = http_json(addr, method, path, Some(non_operator_token), body).await?;
        assert_eq!(
            status,
            StatusCode::FORBIDDEN,
            "expected 403 for non-operator on {method} {path}"
        );
        assert_eq!(resp["code"], "FORBIDDEN");
    }

    let (op_status, _) =
        http_json(addr, "GET", "/v1/discussions", Some(operator_token), None).await?;
    assert_eq!(op_status, StatusCode::OK);
    let (op_persona_status, _) = http_json(
        addr,
        "GET",
        "/v1/discussion-personas",
        Some(operator_token),
        None,
    )
    .await?;
    assert_eq!(op_persona_status, StatusCode::OK);

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}
