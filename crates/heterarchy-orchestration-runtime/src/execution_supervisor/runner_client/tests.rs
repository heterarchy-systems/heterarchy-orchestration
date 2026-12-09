use std::error::Error;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use forge_domain::{
    ActivityId, AgentAssignmentId, DagNodeId, DagRevisionNumber, GoalId, WorkspaceId,
};
use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
    ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LeaseRef,
};
use heterarchy_orchestration_sessions::{
    AgentProfileId, AgentProfileRevision, CliEngine, ExecutionPreference,
};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use uuid::Uuid;

use super::*;
use crate::execution_supervisor::{CliExecutableResolver, CliExecutionContext};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct RecordedRequest {
    request_line: String,
    body: Vec<u8>,
}

async fn start_single_response_server<F>(
    responder: F,
) -> TestResult<(
    SocketAddr,
    JoinHandle<Result<RecordedRequest, std::io::Error>>,
)>
where
    F: FnOnce(&RecordedRequest) -> Vec<u8> + Send + 'static,
{
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let handle = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await?;
        let recorded = read_http_request(&mut socket).await?;
        let response = responder(&recorded);
        socket.write_all(&response).await?;
        socket.flush().await?;
        socket.shutdown().await?;
        Ok(recorded)
    });
    Ok((addr, handle))
}

async fn read_http_request(socket: &mut TcpStream) -> Result<RecordedRequest, std::io::Error> {
    let mut buf = Vec::new();
    let mut chunk = [0_u8; 4096];
    let header_end = loop {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "EOF before HTTP headers",
            ));
        }
        buf.extend_from_slice(&chunk[..read]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
    };
    let head = String::from_utf8_lossy(&buf[..header_end]).into_owned();
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default().to_owned();
    let content_length = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
        .and_then(|(_, val)| val.trim().parse::<usize>().ok())
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + content_length {
        let read = socket.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..read]);
    }
    let body = buf[body_start..body_start + content_length].to_vec();
    Ok(RecordedRequest { request_line, body })
}

fn json_http_response(status: &str, body: &Value) -> Vec<u8> {
    let encoded = body.to_string();
    format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        encoded.len(),
        encoded
    )
    .into_bytes()
}

fn sample_run_request(run_id: &str) -> CliRunRequest {
    CliRunRequest {
        run_id: run_id.to_owned(),
        provider: RunnerProvider::Codex,
        binary_override: None,
        model_id: "gpt-6.2-astra".to_owned(),
        effect: "high".to_owned(),
        workspace_path: Some(env!("CARGO_MANIFEST_DIR").to_owned()),
        approval_mode: RunnerApprovalMode::ReadOnly,
        enable_web_search: false,
        prompt: "Inspect crate structure and summarize invariants.".to_owned(),
        image_paths: Vec::new(),
        timeout_ms: Some(15_000),
        env_context: RunnerEnvContext {
            workspace_id: Some(Uuid::from_u128(1).to_string()),
            dag_run_id: Some(Uuid::from_u128(2).to_string()),
            dag_member_id: Some(Uuid::from_u128(3).to_string()),
            orchestration_backend_addr: Some("127.0.0.1:8798".to_owned()),
            bearer_file: Some("/tmp/secret-bearer-path.tok".to_owned()),
        },
    }
}

#[test]
fn rejects_non_loopback_and_zero_port_and_redacts_debug() {
    assert_eq!(default_runner_addr().to_string(), DEFAULT_RUNNER_ADDR);
    assert!(RunnerHttpClient::new(SocketAddr::from(([127, 0, 0, 1], 8800))).is_ok());
    assert!(RunnerHttpClient::new(SocketAddr::from((Ipv6Addr::LOCALHOST, 8800))).is_ok());
    assert_eq!(
        RunnerHttpClient::new(SocketAddr::from(([0, 0, 0, 0], 8800))).err(),
        Some(RunnerClientError::Configuration)
    );
    assert_eq!(
        RunnerHttpClient::new(SocketAddr::from(([192, 0, 2, 1], 8800))).err(),
        Some(RunnerClientError::Configuration)
    );
    assert_eq!(
        RunnerHttpClient::new(SocketAddr::from(([127, 0, 0, 1], 0))).err(),
        Some(RunnerClientError::Configuration)
    );

    let req = sample_run_request("run-debug-1");
    let debug = format!("{req:?}");
    assert!(!debug.contains("Inspect crate structure"));
    assert!(!debug.contains("secret-bearer-path.tok"));
    assert!(debug.contains("[REDACTED_PATH]"));
}

#[tokio::test]
async fn validates_requests_and_rejects_oversized_or_malformed_inputs() -> TestResult {
    let client = RunnerHttpClient::new(default_runner_addr())?;
    assert_eq!(
        client.clone().with_control_timeout(Duration::ZERO).err(),
        Some(RunnerClientError::Configuration)
    );
    assert_eq!(
        client.clone().with_run_timeout(Duration::ZERO).err(),
        Some(RunnerClientError::Configuration)
    );

    let bad_config = RunnerCliConfig {
        codex_path: Some("   ".to_owned()),
        agy_path: None,
        claude_path: None,
        excluded_build_root: None,
    };
    assert_eq!(
        client.put_cli_config(&bad_config).await.err(),
        Some(RunnerClientError::InvalidRequest)
    );
    let bad_excluded_config = RunnerCliConfig {
        codex_path: None,
        agy_path: None,
        claude_path: None,
        excluded_build_root: Some("/".to_owned()),
    };
    assert_eq!(
        client.put_cli_config(&bad_excluded_config).await.err(),
        Some(RunnerClientError::InvalidRequest)
    );

    for bad_id in ["", "../escape", "run?q=1", "run with space"] {
        assert_eq!(
            client.cancel_run(bad_id).await.err(),
            Some(RunnerClientError::InvalidRequest)
        );
    }

    assert_eq!(MAX_RUNNER_PROMPT_BYTES, 768 * 1024);
    let mut at_ceiling = sample_run_request("run-at-ceiling");
    at_ceiling.prompt = "x".repeat(MAX_RUNNER_PROMPT_BYTES);
    assert!(validate_run_request(&at_ceiling).is_ok());
    assert!(bounded_json(&at_ceiling).is_ok());

    let mut oversized = sample_run_request("run-oversized");
    oversized.prompt = "x".repeat(MAX_RUNNER_PROMPT_BYTES + 1);
    assert_eq!(
        client.execute_run(&oversized).await.err(),
        Some(RunnerClientError::InvalidRequest)
    );
    Ok(())
}

#[tokio::test]
async fn healthz_and_get_cli_config_round_trip() -> TestResult {
    let (addr, server) = start_single_response_server(|req| {
        assert_eq!(req.request_line, "GET /healthz HTTP/1.1");
        json_http_response(
            "200 OK",
            &json!({
                "status": "alive",
                "service": "heterarchy-runner",
                "boot_id": "boot-abc",
                "active_runs": 1,
                "max_concurrent_runs": 8,
            }),
        )
    })
    .await?;

    let client = RunnerDaemonClient::new(addr)?;
    let health = client.healthz().await?;
    assert_eq!(health.status, "alive");
    assert_eq!(health.service, "heterarchy-runner");
    assert_eq!(health.boot_id, "boot-abc");
    assert_eq!(health.active_runs, 1);
    assert_eq!(health.max_concurrent_runs, 8);
    let _ = server.await??;

    let (addr, server) = start_single_response_server(|req| {
        assert_eq!(req.request_line, "GET /v1/cli/config HTTP/1.1");
        json_http_response(
            "200 OK",
            &json!({
                "codex_path": "/opt/homebrew/bin/codex",
                "agy_path": null,
            }),
        )
    })
    .await?;
    let fetched = RunnerHttpClient::new(addr)?.get_cli_config().await?;
    assert_eq!(
        fetched,
        RunnerCliConfig {
            codex_path: Some("/opt/homebrew/bin/codex".to_owned()),
            agy_path: None,
            claude_path: None,
            excluded_build_root: None,
        }
    );
    let _ = server.await??;
    Ok(())
}

#[tokio::test]
async fn put_cli_config_round_trip_and_rejection() -> TestResult {
    let (addr, server) = start_single_response_server(|req| {
        assert_eq!(req.request_line, "PUT /v1/cli/config HTTP/1.1");
        let parsed: Result<Value, _> = serde_json::from_slice(&req.body);
        assert_eq!(
            parsed.ok(),
            Some(json!({
                "codex_path": "/opt/homebrew/bin/codex",
                "agy_path": "/usr/local/bin/agy",
                "claude_path": "/Users/example/.local/bin/claude",
                "excluded_build_root": "/Volumes/ExternalSSD/RustBuild",
            }))
        );
        json_http_response(
            "200 OK",
            &json!({
                "codex_path": "/opt/homebrew/bin/codex",
                "agy_path": "/usr/local/bin/agy",
                "claude_path": "/Users/example/.local/bin/claude",
                "excluded_build_root": "/Volumes/ExternalSSD/RustBuild",
            }),
        )
    })
    .await?;
    let client = RunnerHttpClient::new(addr)?;
    let synced = client
        .put_cli_config(&RunnerCliConfig {
            codex_path: Some("/opt/homebrew/bin/codex".to_owned()),
            agy_path: Some("/usr/local/bin/agy".to_owned()),
            claude_path: Some("/Users/example/.local/bin/claude".to_owned()),
            excluded_build_root: Some("/Volumes/ExternalSSD/RustBuild".to_owned()),
        })
        .await?;
    assert_eq!(
        synced.codex_path.as_deref(),
        Some("/opt/homebrew/bin/codex")
    );
    assert_eq!(synced.agy_path.as_deref(), Some("/usr/local/bin/agy"));
    assert_eq!(
        synced.claude_path.as_deref(),
        Some("/Users/example/.local/bin/claude")
    );
    assert_eq!(
        synced.excluded_build_root.as_deref(),
        Some("/Volumes/ExternalSSD/RustBuild")
    );
    let _ = server.await??;

    let (addr, server) = start_single_response_server(|_| {
        json_http_response(
            "400 Bad Request",
            &json!({
                "code": "INVALID_CLI_PATH",
                "message": "path must be absolute",
            }),
        )
    })
    .await?;
    let err = RunnerHttpClient::new(addr)?
        .put_cli_config(&RunnerCliConfig {
            codex_path: Some("relative/codex".to_owned()),
            agy_path: None,
            claude_path: None,
            excluded_build_root: None,
        })
        .await
        .err();
    assert_eq!(
        err,
        Some(RunnerClientError::Rejected {
            status: 400,
            code: Some("INVALID_CLI_PATH".to_owned()),
            message: Some("path must be absolute".to_owned()),
        })
    );
    let _ = server.await??;
    Ok(())
}

#[tokio::test]
async fn execute_run_verifies_wire_contract() -> TestResult {
    let captured_body: Arc<Mutex<Option<Value>>> = Arc::new(Mutex::new(None));
    let capture_clone = Arc::clone(&captured_body);
    let (addr, server) = start_single_response_server(move |req| {
        assert_eq!(req.request_line, "POST /v1/runs HTTP/1.1");
        let parsed = serde_json::from_slice::<Value>(&req.body).ok();
        if let Ok(mut guard) = capture_clone.lock() {
            *guard = parsed;
        }
        json_http_response(
            "200 OK",
            &json!({
                "run_id": "run-123",
                "provider": "codex",
                "model_id": "gpt-6.2-astra",
                "effect": "high",
                "workspace_bound": true,
                "execution_status": "completed",
                "error_code": null,
                "diagnostic": null,
                "exit_code": 0,
                "reply": "Verification passed.",
                "reasoning_summary": "Checked workspace files.",
                "events": [
                    {
                        "sequence": 1,
                        "event_type": "item.completed",
                        "item_type": "agent_message",
                        "status": "completed"
                    }
                ],
                "pid": 4242,
                "pgid": 4242,
                "boot_id": "boot-xyz",
                "process_start_time": "Sat Nov 22 01:00:00 2026",
                "stdout_truncated": false,
                "stderr_truncated": false,
                "latency_ms": 125
            }),
        )
    })
    .await?;

    let client = RunnerHttpClient::new(addr)?;
    let req = sample_run_request("run-123");
    let resp = client.execute_run(&req).await?;
    assert_eq!(resp.run_id, "run-123");
    assert_eq!(resp.execution_status, CliRunExecutionStatus::Completed);
    assert_eq!(resp.exit_code, Some(0));
    assert_eq!(resp.reply.as_deref(), Some("Verification passed."));
    assert_eq!(resp.events.len(), 1);
    assert_eq!(resp.pid, Some(4242));
    assert_eq!(resp.pgid, Some(4242));
    assert_eq!(resp.latency_ms, 125);
    let sent = captured_body
        .lock()
        .map_err(|_| "lock poisoned")?
        .clone()
        .ok_or("missing request body")?;
    assert_eq!(sent["provider"], "codex");
    assert_eq!(sent["approval_mode"], "read-only");
    assert_eq!(
        sent["env_context"]["orchestration_backend_addr"],
        "127.0.0.1:8798"
    );
    let _ = server.await??;
    Ok(())
}

#[tokio::test]
async fn cancel_run_verifies_run_id_echo() -> TestResult {
    let (addr, server) = start_single_response_server(|req| {
        assert_eq!(req.request_line, "POST /v1/runs/run-123/cancel HTTP/1.1");
        json_http_response(
            "200 OK",
            &json!({
                "run_id": "run-123",
                "cancelled": true,
            }),
        )
    })
    .await?;
    let cancel = RunnerHttpClient::new(addr)?.cancel_run("run-123").await?;
    assert_eq!(
        cancel,
        CliRunCancelResponse {
            run_id: "run-123".to_owned(),
            cancelled: true,
        }
    );
    let _ = server.await??;

    // Mismatched run_id fails closed as Protocol.
    let (addr, server) = start_single_response_server(|_| {
        json_http_response(
            "200 OK",
            &json!({
                "run_id": "run-other",
                "cancelled": false,
            }),
        )
    })
    .await?;
    assert_eq!(
        RunnerHttpClient::new(addr)?
            .cancel_run("run-123")
            .await
            .err(),
        Some(RunnerClientError::Protocol)
    );
    let _ = server.await??;
    Ok(())
}

#[tokio::test]
async fn reports_unavailable_and_timeout_cleanly() -> TestResult {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let closed_addr = listener.local_addr()?;
    drop(listener);

    let client = RunnerHttpClient::new(closed_addr)?;
    assert_eq!(
        client.healthz().await.err(),
        Some(RunnerClientError::Unavailable)
    );

    let slow_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let slow_addr = slow_listener.local_addr()?;
    let hold = tokio::spawn(async move {
        let Ok((socket, _)) = slow_listener.accept().await else {
            return;
        };
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(socket);
    });
    let fast_client =
        RunnerHttpClient::new(slow_addr)?.with_control_timeout(Duration::from_millis(40))?;
    assert_eq!(
        fast_client.healthz().await.err(),
        Some(RunnerClientError::Timeout)
    );
    hold.abort();
    Ok(())
}

#[tokio::test]
async fn a_connection_dropped_after_the_request_is_not_reported_unavailable() -> TestResult {
    // The daemon reads the whole run request and dies before answering: the
    // run may have started, so the client must not claim it was never sent.
    let (addr, server) = start_single_response_server(|_| Vec::new()).await?;
    let outcome = RunnerHttpClient::new(addr)?
        .execute_run(&sample_run_request("run-dropped"))
        .await;
    assert_eq!(outcome.err(), Some(RunnerClientError::Disconnected));
    assert!(server.await??.request_line.starts_with("POST /v1/runs"));
    Ok(())
}

#[test]
fn builds_cli_run_request_from_snapshot_and_context() -> TestResult {
    let attempt_key = ExecutionAttemptKey::new(
        WorkspaceId::from_uuid(Uuid::from_u128(0x10)),
        GoalId::from_uuid(Uuid::from_u128(0x20)),
        DagRevisionNumber::new(1)?,
        DagNodeId::from_uuid(Uuid::from_u128(0x30)),
        AgentAssignmentId::from_uuid(Uuid::from_u128(0x40)),
        1,
    )?;
    let preference = ExecutionPreference::new(
        CliEngine::Agy,
        "gemini-4-hydrogen".to_owned(),
        Some("extra".to_owned()),
        vec![],
        None,
    )?;
    let snapshot = AssignmentExecutionSnapshot::resolve_from_profile(
        AssignmentExecutionSnapshotParts {
            snapshot_id: Uuid::from_u128(0x50),
            attempt_key,
            activity_id: ActivityId::from_uuid(Uuid::from_u128(0x60)),
            profile_id: AgentProfileId::from_uuid(Uuid::from_u128(0x70))?,
            profile_revision: AgentProfileRevision::new(1)?,
            resolved_engine: CliEngine::Agy,
            resolved_model: "gemini-4-hydrogen".to_owned(),
            resolved_reasoning: Some("extra".to_owned()),
            role_prompt_digest: None,
            worktree: ForgeWorktreeRef::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?,
            lease: LeaseRef::new(Uuid::from_u128(0x80), 1, 2_000_000_000_000)?,
            mcp_grant: None,
            permissions: ExecutionPermissions::new(true, false, false),
            timeouts: ExecutionTimeouts::new(1_000, 30_000, 500)?,
            committed_at_ms: 1_700_000_000_000,
        },
        Some(&preference),
        AgentProfileRevision::new(1)?,
    )?;
    let context = CliExecutionContext::new()
        .with_prompt("Review architecture")?
        .with_workspace_id(WorkspaceId::from_uuid(Uuid::from_u128(0x10)))?
        .with_dag_run_id(Uuid::from_u128(0x90))?
        .with_dag_member_id(Uuid::from_u128(0xA0))?
        .with_orchestration_backend_addr(SocketAddr::from(([127, 0, 0, 1], 8798)))?;
    let resolver = CliExecutableResolver::new().with_agy_binary("/usr/local/bin/agy");

    let run_req = CliRunRequest::from_snapshot("run-50", &snapshot, &context, &resolver)?;
    assert_eq!(run_req.provider, RunnerProvider::Agy);
    assert_eq!(
        run_req.binary_override.as_deref(),
        Some("/usr/local/bin/agy")
    );
    assert_eq!(run_req.approval_mode, RunnerApprovalMode::WorkspaceWrite);
    assert!(!run_req.enable_web_search);
    assert_eq!(run_req.effect, "extra");
    assert_eq!(run_req.timeout_ms, Some(30_000));
    assert_eq!(
        run_req.env_context.orchestration_backend_addr.as_deref(),
        Some("127.0.0.1:8798")
    );
    Ok(())
}

#[tokio::test]
async fn stream_run_parses_chunked_sse_frames_ignores_keepalive_and_returns_final() -> TestResult {
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let addr = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let Ok((mut socket, _)) = listener.accept().await else {
            return Err(std::io::Error::other("accept failed"));
        };
        let recorded = read_http_request(&mut socket).await?;
        assert!(recorded.request_line.starts_with("POST /v1/runs/stream "));

        let headers = concat!(
            "HTTP/1.1 200 OK\r\n",
            "Content-Type: text/event-stream; charset=utf-8\r\n",
            "Transfer-Encoding: chunked\r\n",
            "Connection: close\r\n\r\n"
        );
        socket.write_all(headers.as_bytes()).await?;

        let sse_body = concat!(
            ": keepalive\n\n",
            "event: started\n",
            "data: {\"run_id\":\"run-stream-1\",\"provider\":\"codex\",\"model_id\":\"gpt-6.2-sol\",\"effect\":\"high\",\"workspace_bound\":false,\"web_search_enabled\":true}\n\n",
            "event: cli_event\n",
            "data: {\"sequence\":1,\"event_type\":\"item.completed\",\"item_type\":\"reasoning\",\"status\":\"completed\",\"action_kind\":\"thinking\",\"action_label\":\"분석 중\",\"detail\":null,\"reasoning_summary\":\"근거 검토\",\"text_preview\":null}\n\n",
            "event: final\n",
            "data: {\"run_id\":\"run-stream-1\",\"provider\":\"codex\",\"model_id\":\"gpt-6.2-sol\",\"effect\":\"high\",\"workspace_bound\":false,\"execution_status\":\"completed\",\"error_code\":null,\"diagnostic\":null,\"exit_code\":0,\"reply\":\"최종 답변\",\"reasoning_summary\":\"근거 검토\",\"events\":[{\"sequence\":1,\"event_type\":\"item.completed\",\"item_type\":\"reasoning\",\"status\":\"completed\"}],\"latency_ms\":42}\n\n"
        );
        let bytes = sse_body.as_bytes();
        let mid = bytes.len() / 2;
        for part in [&bytes[..mid], &bytes[mid..]] {
            let chunk = format!("{:X}\r\n", part.len());
            socket.write_all(chunk.as_bytes()).await?;
            socket.write_all(part).await?;
            socket.write_all(b"\r\n").await?;
            socket.flush().await?;
        }
        socket.write_all(b"0\r\n\r\n").await?;
        socket.shutdown().await?;
        Ok(())
    });

    let client = RunnerHttpClient::new(addr)?;
    let (tx, mut rx) = tokio::sync::mpsc::channel(16);
    let request = CliRunRequest {
        run_id: "run-stream-1".to_owned(),
        provider: RunnerProvider::Codex,
        binary_override: None,
        model_id: "gpt-6.2-sol".to_owned(),
        effect: "high".to_owned(),
        workspace_path: None,
        approval_mode: RunnerApprovalMode::ReadOnly,
        enable_web_search: true,
        prompt: "토론 테스트".to_owned(),
        image_paths: Vec::new(),
        timeout_ms: Some(10_000),
        env_context: RunnerEnvContext::default(),
    };
    let terminal = client.stream_run(&request, tx).await?;
    server.await??;

    assert_eq!(terminal.run_id, "run-stream-1");
    assert_eq!(terminal.reply.as_deref(), Some("최종 답변"));
    let first = rx.recv().await.ok_or("missing started event")?;
    assert!(matches!(first, RunnerStreamEvent::Started(ref s) if s.run_id == "run-stream-1"));
    let second = rx.recv().await.ok_or("missing live event")?;
    assert!(matches!(
        second,
        RunnerStreamEvent::Live(ref ev)
            if ev.action_kind == RunnerActionKind::Thinking && ev.action_label == "분석 중"
    ));
    assert!(rx.recv().await.is_none());
    Ok(())
}

#[tokio::test]
async fn stream_run_rejects_missing_final_frame_and_wrong_content_type() -> TestResult {
    let (no_final_addr, no_final_server) = start_single_response_server(|_| {
        concat!(
            "HTTP/1.1 200 OK\r\n",
            "Content-Type: text/event-stream\r\n",
            "Content-Length: 13\r\n",
            "Connection: close\r\n\r\n",
            ": keepalive\n\n"
        )
        .as_bytes()
        .to_vec()
    })
    .await?;
    let client = RunnerHttpClient::new(no_final_addr)?;
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    let request = CliRunRequest {
        run_id: "run-stream-err".to_owned(),
        provider: RunnerProvider::Agy,
        binary_override: None,
        model_id: "gemini-4-hydrogen".to_owned(),
        effect: "high".to_owned(),
        workspace_path: None,
        approval_mode: RunnerApprovalMode::ReadOnly,
        enable_web_search: false,
        prompt: "ping".to_owned(),
        image_paths: Vec::new(),
        timeout_ms: Some(5_000),
        env_context: RunnerEnvContext::default(),
    };
    assert_eq!(
        client.stream_run(&request, tx).await.err(),
        Some(RunnerClientError::Protocol)
    );
    no_final_server.await??;

    let (wrong_ct_addr, wrong_ct_server) =
        start_single_response_server(|_| json_http_response("200 OK", &json!({ "ok": true })))
            .await?;
    let client2 = RunnerHttpClient::new(wrong_ct_addr)?;
    let (tx2, _rx2) = tokio::sync::mpsc::channel(4);
    assert_eq!(
        client2.stream_run(&request, tx2).await.err(),
        Some(RunnerClientError::Protocol)
    );
    wrong_ct_server.await??;
    Ok(())
}

#[test]
fn run_deadline_preserves_grace_at_max_timeout_ceiling() {
    assert_eq!(
        super::run_deadline(Some(86_400_000), Duration::from_hours(24)),
        Duration::from_secs(86_405)
    );
    assert_eq!(
        super::run_deadline(Some(90_000_000), Duration::from_hours(24)),
        Duration::from_secs(86_405)
    );
    assert_eq!(
        super::run_deadline(Some(3_600_000), Duration::from_hours(24)),
        Duration::from_secs(3_605)
    );
    assert_eq!(
        super::run_deadline(Some(1_800_000), Duration::from_hours(24)),
        Duration::from_secs(1_805)
    );
}

#[test]
fn from_snapshot_honors_unsandboxed_full_access_and_fails_closed_without_network() -> TestResult {
    let resolver = CliExecutableResolver::new().with_codex_binary("/usr/local/bin/codex");
    let attempt_key = ExecutionAttemptKey::new(
        WorkspaceId::from_uuid(Uuid::from_u128(0xAE01)),
        GoalId::from_uuid(Uuid::from_u128(0xAE02)),
        DagRevisionNumber::new(1)?,
        DagNodeId::from_uuid(Uuid::from_u128(0xAE03)),
        AgentAssignmentId::from_uuid(Uuid::from_u128(0xAE04)),
        1,
    )?;
    let profile_revision = AgentProfileRevision::new(1)?;
    let preference = ExecutionPreference::new(
        CliEngine::Codex,
        "gpt-6.1-sol".to_owned(),
        Some("high".to_owned()),
        vec!["verify".to_owned()],
        None,
    )?;
    let make_snap = |allow_net: bool| -> TestResult<AssignmentExecutionSnapshot> {
        let parts = AssignmentExecutionSnapshotParts {
            snapshot_id: Uuid::from_u128(if allow_net { 0xAE05 } else { 0xAE06 }),
            attempt_key,
            activity_id: ActivityId::from_uuid(Uuid::from_u128(0xAE07)),
            profile_id: AgentProfileId::from_uuid(Uuid::from_u128(0xAE08))?,
            profile_revision,
            resolved_engine: CliEngine::Codex,
            resolved_model: "gpt-6.1-sol".to_owned(),
            resolved_reasoning: Some("high".to_owned()),
            role_prompt_digest: None,
            worktree: ForgeWorktreeRef::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?,
            lease: LeaseRef::new(Uuid::from_u128(0xAE09), 1, 1_700_000_060_000)?,
            mcp_grant: None,
            permissions: ExecutionPermissions::new(false, true, allow_net),
            timeouts: ExecutionTimeouts::new(1_000, 5_000, 300)?,
            committed_at_ms: 1_700_000_003_000,
        };
        Ok(AssignmentExecutionSnapshot::resolve_from_profile(
            parts,
            Some(&preference),
            profile_revision,
        )?)
    };
    let full_ctx = CliExecutionContext::new()
        .with_prompt("verify diffs")?
        .with_unsandboxed_full_access(true);

    let full_req =
        CliRunRequest::from_snapshot("run-full", &make_snap(true)?, &full_ctx, &resolver)?;
    assert_eq!(full_req.approval_mode, RunnerApprovalMode::FullAccess);

    let clamped_req =
        CliRunRequest::from_snapshot("run-clamped", &make_snap(false)?, &full_ctx, &resolver)?;
    assert_eq!(clamped_req.approval_mode, RunnerApprovalMode::ReadOnly);
    Ok(())
}

#[tokio::test]
async fn image_paths_validated_canonicalized_and_forwarded_while_rejecting_unsafe_inputs()
-> TestResult {
    struct NonSsdDir(PathBuf);
    impl Drop for NonSsdDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    let dir = NonSsdDir(PathBuf::from("/tmp").join(format!("rc-media-{}", Uuid::now_v7())));
    std::fs::create_dir_all(&dir.0)?;
    let png_path = dir.0.join("shot.png");
    let svg_path = dir.0.join("spoof.png");
    let link_path = dir.0.join("link.png");
    std::fs::write(&png_path, b"\x89PNG\r\n\x1a\nfake-png-body")?;
    std::fs::write(&svg_path, b"<svg xmlns=\"http://www.w3.org/2000/svg\"/>")?;
    std::os::unix::fs::symlink(&png_path, &link_path)?;
    let canonical_png = std::fs::canonicalize(&png_path)?
        .to_string_lossy()
        .into_owned();

    // Empty image_paths is omitted on the wire.
    let empty_json = serde_json::to_value(sample_run_request("run-empty"))?;
    assert!(empty_json.get("image_paths").is_none());

    // Valid PNG is canonicalized and forwarded on POST /v1/runs.
    let (addr, server) = start_single_response_server(|req| {
        let parsed: Value = serde_json::from_slice(&req.body).unwrap_or_default();
        let imgs = parsed
            .get("image_paths")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        assert_eq!(imgs.len(), 1);
        assert!(imgs[0].as_str().unwrap_or("").ends_with("shot.png"));
        json_http_response(
            "200 OK",
            &json!({
                "run_id": "run-img-ok",
                "execution_status": "completed",
                "reply": "saw image"
            }),
        )
    })
    .await?;
    let client = RunnerHttpClient::new(addr)?;
    let mut ok_req = sample_run_request("run-img-ok");
    ok_req.image_paths = vec![png_path.to_string_lossy().into_owned()];
    let resp = client.execute_run(&ok_req).await?;
    server.await??;
    assert_eq!(resp.reply.as_deref(), Some("saw image"));

    // Reject spoofed SVG, symlink, >4 images, parent-dir traversal, and SSD path before connect.
    for bad in [
        vec![svg_path.to_string_lossy().into_owned()],
        vec![link_path.to_string_lossy().into_owned()],
        vec![
            canonical_png.clone(),
            canonical_png.clone(),
            canonical_png.clone(),
            canonical_png.clone(),
            canonical_png,
        ],
        vec![format!("{}/../shot.png", dir.0.display())],
        vec!["/Volumes/256.SSD/RustBuild/evil.png".to_owned()],
    ] {
        let mut req = sample_run_request("run-img-bad");
        req.image_paths = bad;
        assert_eq!(
            client.execute_run(&req).await.err(),
            Some(RunnerClientError::InvalidRequest)
        );
    }
    Ok(())
}

#[tokio::test]
async fn stream_run_returns_immediately_on_final_frame_without_waiting_for_eof() -> TestResult {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut socket, _) = listener.accept().await?;
        let mut req_buf = [0_u8; 4096];
        let _ = socket.read(&mut req_buf).await?;
        let final_payload = json!({
            "run_id": "run-stream-early-final",
            "provider": "codex",
            "model_id": "gpt-6.2-sol",
            "effect": "high",
            "workspace_bound": false,
            "execution_status": "completed",
            "error_code": null,
            "diagnostic": null,
            "exit_code": 0,
            "reply": "done without eof",
            "reasoning_summary": null,
            "events": [],
            "latency_ms": 12
        });
        let chunk = format!("event: final\ndata: {final_payload}\n\n");
        let headers = concat!(
            "HTTP/1.1 200 OK\r\n",
            "Content-Type: text/event-stream\r\n",
            "Transfer-Encoding: chunked\r\n\r\n"
        );
        socket.write_all(headers.as_bytes()).await?;
        socket
            .write_all(format!("{:x}\r\n{chunk}\r\n", chunk.len()).as_bytes())
            .await?;
        socket.flush().await?;
        // Deliberately keep TCP stream open until the client has returned `Ok(done)`.
        let _ = release_rx.await;
        Ok::<(), std::io::Error>(())
    });

    let client = RunnerHttpClient::new(addr)?;
    let (tx, _rx) = tokio::sync::mpsc::channel(4);
    let mut request = sample_run_request("run-stream-early-final");
    request.timeout_ms = Some(5_000);
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        client.stream_run(&request, tx),
    )
    .await??;
    assert_eq!(result.reply.as_deref(), Some("done without eof"));
    let _ = release_tx.send(());
    server.await??;
    Ok(())
}

#[test]
fn prepare_wire_run_request_translates_custom_catalog_effect_without_mutating_caller() -> TestResult
{
    use crate::dag_run_autonomous::model_catalog::{
        BUNDLED_MODEL_CATALOG_TOML, parse_and_validate_model_catalog,
    };

    let custom_toml = format!(
        "{BUNDLED_MODEL_CATALOG_TOML}\n[effects.deep]\ntitle = \"Deep\"\nrunner_effort = \"xhigh\"\n"
    );
    let catalog = parse_and_validate_model_catalog(&custom_toml)?;

    let mut request = sample_run_request("run-deep-effect");
    request.effect = "deep".to_owned();
    let wire = prepare_wire_run_request_in(&catalog, &request)?;
    assert_eq!(wire.effect, "xhigh");
    assert_eq!(request.effect, "deep");

    let native = sample_run_request("run-native-effect");
    let wire_native = prepare_wire_run_request_in(&catalog, &native)?;
    assert!(matches!(wire_native, Cow::Borrowed(_)));
    assert_eq!(wire_native.effect, "high");

    for bad_model in [
        "-bad",
        "agy/-bad",
        "AGY/--danger",
        "claude/-p",
        "agy/",
        "claude/",
        "gpt-6.2-sol\n--evil",
    ] {
        let mut bad_req = sample_run_request("run-bad-model");
        bad_req.model_id = bad_model.to_owned();
        assert_eq!(
            prepare_wire_run_request_in(&catalog, &bad_req).err(),
            Some(RunnerClientError::InvalidRequest),
            "expected InvalidRequest for model_id={bad_model:?}"
        );
    }
    Ok(())
}
