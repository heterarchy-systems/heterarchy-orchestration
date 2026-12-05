use std::{error::Error, path::PathBuf, sync::Arc, time::Duration};

use forge_domain::{
    ActivityId, AgentAssignmentId, AuthenticatedPrincipal, DagNodeId, DagRevisionNumber,
    DirectTokenId, GoalId, TimestampMillis, WorkspaceId,
};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenIssueRequest, McpTokenLabel, McpTokenService, McpTokenWorker,
};
use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
    ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LeaseRef,
};
use heterarchy_orchestration_runtime::{
    OrchestrationRuntime,
    access::OperatorPolicy,
    execution_supervisor::{
        CliExecutableResolver, CliExecutionContext, CommandOverride, ExecutionSupervisor,
        SupervisionOutcome,
    },
};
use heterarchy_orchestration_sessions::{
    AgentProfileId, AgentProfileRevision, CliEngine, ExecutionPreference,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::wire::{
    autonomy_loop::ExecutionSnapshotOutputResponse,
    cli_config::{CliJsonStreamEvent, SnapshotCliEventsResponse},
};
use crate::{BackendState, RealtimeHub, auth::BearerAuthorizer, current_timestamp_millis, router};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TestRoot(PathBuf);

impl Drop for TestRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn prepare_snapshot(
    runtime: &OrchestrationRuntime,
    model: &str,
    timeouts: ExecutionTimeouts,
) -> TestResult<AssignmentExecutionSnapshot> {
    let now = current_timestamp_millis().map_err(|_| "clock unavailable")?;
    let profile_revision = AgentProfileRevision::new(1)?;
    let preference =
        ExecutionPreference::new(CliEngine::Codex, model.to_owned(), None, vec![], None)?;
    let attempt_key = ExecutionAttemptKey::new(
        WorkspaceId::from_uuid(Uuid::now_v7()),
        GoalId::from_uuid(Uuid::now_v7()),
        DagRevisionNumber::new(1)?,
        DagNodeId::from_uuid(Uuid::now_v7()),
        AgentAssignmentId::from_uuid(Uuid::now_v7()),
        1,
    )?;
    let snapshot = AssignmentExecutionSnapshot::resolve_from_profile(
        AssignmentExecutionSnapshotParts {
            snapshot_id: Uuid::now_v7(),
            attempt_key,
            activity_id: ActivityId::from_uuid(Uuid::now_v7()),
            profile_id: AgentProfileId::from_uuid(Uuid::now_v7())?,
            profile_revision,
            resolved_engine: CliEngine::Codex,
            resolved_model: model.to_owned(),
            resolved_reasoning: None,
            role_prompt_digest: None,
            worktree: ForgeWorktreeRef::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?,
            lease: LeaseRef::new(Uuid::now_v7(), 1, now + 180_000)?,
            mcp_grant: None,
            permissions: ExecutionPermissions::new(false, false, false),
            timeouts,
            committed_at_ms: now,
        },
        Some(&preference),
        profile_revision,
    )?;
    runtime
        .operations_catalog()
        .lock()
        .map_err(|_| "catalog lock poisoned")?
        .commit_assignment_execution_snapshot(Uuid::now_v7(), &snapshot)?;
    Ok(snapshot)
}

async fn authenticated_get(
    address: std::net::SocketAddr,
    path: &str,
    bearer: &str,
) -> TestResult<String> {
    let mut connection = TcpStream::connect(address).await?;
    connection.write_all(format!(
        "GET {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: Bearer {bearer}\r\nConnection: close\r\n\r\n"
    ).as_bytes()).await?;
    let mut response = String::new();
    tokio::time::timeout(
        Duration::from_secs(5),
        connection.read_to_string(&mut response),
    )
    .await??;
    Ok(response)
}

async fn read_output_to_end(
    address: std::net::SocketAddr,
    path: &str,
    bearer: &str,
    snapshot_id: Uuid,
) -> TestResult<(String, usize)> {
    let mut offset = 0;
    let mut text = String::new();
    for pages in 1..=64 {
        let response =
            authenticated_get(address, &format!("{path}&fromOffset={offset}"), bearer).await?;
        assert!(response.starts_with("HTTP/1.1 200"));
        let chunk: ExecutionSnapshotOutputResponse = serde_json::from_str(
            response
                .split_once("\r\n\r\n")
                .ok_or("missing output body")?
                .1,
        )?;
        assert_eq!(chunk.snapshot_id, snapshot_id);
        assert_eq!(chunk.start_offset, offset);
        assert_eq!(chunk.offset - offset, u64::try_from(chunk.text.len())?);
        assert!(!chunk.truncated);
        text.push_str(&chunk.text);
        offset = chunk.offset;
        if chunk.closed {
            return Ok((text, pages));
        }
        assert!(
            !chunk.text.is_empty(),
            "nonterminal range must advance after process exit"
        );
    }
    Err("snapshot output did not close within the maximum range count".into())
}

async fn supervise_and_read_http(
    resolver: CliExecutableResolver,
    model: &str,
    timeouts: ExecutionTimeouts,
    context: CliExecutionContext,
) -> TestResult<(SnapshotCliEventsResponse, usize)> {
    let root = TestRoot(std::env::temp_dir().join(format!("cli-events-http-{}", Uuid::now_v7())));
    std::fs::create_dir(&root.0)?;
    let pg_schema = heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
    let database_url =
        heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
    let catalog = McpTokenCatalog::open(&database_url)?;
    let (tokens, _worker) = McpTokenWorker::start(McpTokenService::new([0x51; 32], catalog))?;
    let issued = tokens.issue(McpTokenIssueRequest::new(
        McpTokenLabel::new("cli-event-smoke".to_owned())?,
        TimestampMillis::new(1)?,
    ))?;
    let operator = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
        issued.metadata().id().into_uuid(),
    ));
    let runtime = OrchestrationRuntime::open(&root.0, pg_schema.database_url())?
        .with_operator_policy(OperatorPolicy::new(vec![operator])?);
    let snapshot = prepare_snapshot(&runtime, model, timeouts)?;
    let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
    state.process_runner.reconfigure_resolver(resolver)?;
    let supervisor =
        ExecutionSupervisor::from_runtime(&state.runtime, state.process_runner.clone());
    let key = snapshot.attempt_key();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    let app = router(state.clone(), BearerAuthorizer::new(tokens));
    let server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(stop.cancelled_owned())
            .await
    });
    let id = snapshot.snapshot_id();
    let events_path = format!("/internal/v1/execution-snapshots/{id}/cli-events");
    let output_path = format!(
        "/internal/v1/workspaces/{}/execution-snapshots/{id}/output?goalId={}&dagRevision={}&nodeId={}&assignmentId={}&attempt={}",
        key.workspace_id(),
        key.goal_id(),
        key.dag_revision().get(),
        key.node_id(),
        key.assignment_id(),
        key.attempt(),
    );
    let bearer = issued.reveal();
    let reads = async {
        let future_cursor = authenticated_get(
            address,
            &format!("{output_path}&fromOffset=1"),
            bearer.as_str(),
        )
        .await?;
        assert!(future_cursor.starts_with("HTTP/1.1 400"));
        let outcome = supervisor
            .supervise_attempt_with_context(key, context)
            .await?;
        assert!(
            matches!(outcome, SupervisionOutcome::Exited { exit_code: 0, .. }),
            "CLI execution did not exit successfully: {outcome:?}"
        );
        let events = authenticated_get(address, &events_path, bearer.as_str()).await?;
        let output = read_output_to_end(address, &output_path, bearer.as_str(), id).await?;
        Ok::<_, Box<dyn Error>>((events, output))
    }
    .await;
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), server).await???;
    state.stop_admission();
    state.drain().await;
    let (events, (output, pages)) = reads?;
    assert!(events.starts_with("HTTP/1.1 200"));
    let events: SnapshotCliEventsResponse =
        serde_json::from_str(events.split_once("\r\n\r\n").ok_or("missing event body")?.1)?;
    assert_eq!(events.snapshot_id, id);
    assert!(events.closed && !events.truncated);
    assert_eq!(output.lines().collect::<Vec<_>>(), events.lines);
    Ok((events, pages))
}

#[tokio::test]
async fn cli_config_http_reads_completed_snapshot_events_and_attempt_output() -> TestResult {
    let fixture = r#"
        printf '%s\n' '{"type":"item.completed","item":{"type":"reasoning","text":"요약"}}'
        /usr/bin/awk 'BEGIN {
            printf "{\"type\":\"item.completed\",\"item\":{\"type\":\"agent_message\",\"text\":\""
            for (i=0; i<12000; i++) printf "가"
            printf "\"}}\n"
        }'
        printf '%s\n' '{"type":"turn.completed","usage":{"reasoning_tokens":2}}'
    "#;
    let resolver = CliExecutableResolver::new()
        .with_json_stream(true)
        .with_command_override(CommandOverride::new("/bin/sh", ["-c", fixture]));
    let (events, pages) = supervise_and_read_http(
        resolver,
        "gpt-6-luna",
        ExecutionTimeouts::new(1_000, 5_000, 300)?,
        CliExecutionContext::default(),
    )
    .await?;
    assert_eq!(pages, 2);
    assert!(matches!(
        events.events.as_slice(),
        [
            CliJsonStreamEvent::Reasoning { .. },
            CliJsonStreamEvent::AgentResponse { .. },
            CliJsonStreamEvent::Completed {
                thinking_tokens: 2,
                ..
            },
        ]
    ));
    assert_eq!(
        events.lines.first().map(String::as_str),
        Some("[THINKING:codex] 요약")
    );
    Ok(())
}

#[tokio::test]
#[ignore = "requires an installed, authenticated Codex CLI and makes a live model call"]
async fn cli_config_http_reads_installed_codex_output() -> TestResult {
    let binary = std::env::var_os("HETERARCHY_SMOKE_CODEX_BIN")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute())
        .ok_or("HETERARCHY_SMOKE_CODEX_BIN must be the absolute path to Codex")?;
    let resolver = CliExecutableResolver::new()
        .with_codex_binary(binary)
        .with_json_stream(true);
    let (events, _) = supervise_and_read_http(
        resolver,
        "gpt-6.2-sol",
        ExecutionTimeouts::new(5_000, 90_000, 2_000)?,
        CliExecutionContext::new().with_prompt(
            "This is an execution check. Reply with exactly ORCHID. Do not use any tools or read files."
        )?,
    ).await?;
    assert!(events.events.iter().any(|event| matches!(
        event, CliJsonStreamEvent::AgentResponse { engine, text }
            if engine == "codex" && text.trim() == "ORCHID"
    )));
    assert!(events.events.iter().any(|event| matches!(
        event, CliJsonStreamEvent::Completed { engine, status, .. }
            if engine == "codex" && status == "SUCCESS"
    )));
    println!(
        "snapshot={} events={} reasoning={}",
        events.snapshot_id,
        events.events.len(),
        events
            .events
            .iter()
            .any(|event| matches!(event, CliJsonStreamEvent::Reasoning { .. }))
    );
    Ok(())
}
