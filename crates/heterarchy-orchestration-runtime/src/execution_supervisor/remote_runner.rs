//! Remote CLI execution supervision routed through `heterarchy-runner` over HTTP/SSE.
//!
//! Whenever [`super::LocalProcessRunnerConfig::runner_addr`] is configured (production daemon
//! mode), DAG-run and Forge DAG turns execute through `heterarchy-runner` (`POST /v1/runs/stream` and
//! `POST /v1/runs/{run_id}/cancel`) rather than spawning child CLI processes inside
//! `heterarchy-orchestration-backend`.

use std::net::SocketAddr;
use std::time::Duration;

use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, ExecutionAttemptKey, LaunchLedgerRecord, LaunchLedgerState,
    LaunchUnknownReason, ProcessOwnershipIdentity, ProviderModelCapture,
};
use tokio::sync::mpsc;

use super::runner_client::{
    CliRunExecutionStatus, CliRunRequest, CliRunResponse, RunnerActionKind, RunnerClientError,
    RunnerHttpClient, RunnerLiveEvent, RunnerStreamEvent,
};
use super::{
    CliExecutableResolver, CliExecutionContext, CliJsonStreamEvent,
    DAG_RUN_ABORT_CATALOG_POLL_INTERVAL, ExecutionCancellation, ExecutionRunner,
    ExecutionSupervisor, ExecutionSupervisorError, RemoteOutputSink, SupervisionOutcome,
    TerminationDisposition, validate_worktree_dir_with_excluded, wall_clock_ms,
};

const REMOTE_STREAM_EVENT_CAPACITY: usize = 64;
const REMOTE_CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

enum RemoteTurnSignal {
    Completed(Box<Result<CliRunResponse, RunnerClientError>>),
    Cancelled,
    TimedOut,
}

struct RemoteStreamSink {
    engine_label: String,
    sink: Option<RemoteOutputSink>,
    emitted_init: bool,
    emitted_reasoning: bool,
}

impl RemoteStreamSink {
    const fn new(engine_label: String, sink: Option<RemoteOutputSink>) -> Self {
        Self {
            engine_label,
            sink,
            emitted_init: false,
            emitted_reasoning: false,
        }
    }

    fn record_live_event(&mut self, event: RunnerStreamEvent) {
        let Some(output_sink) = self.sink.as_mut() else {
            return;
        };
        match event {
            RunnerStreamEvent::Started(started) => {
                self.emitted_init = true;
                let _ = output_sink.push_event(CliJsonStreamEvent::SessionInit {
                    engine: self.engine_label.clone(),
                    session_id: started.run_id,
                    model: Some(started.model_id),
                });
            }
            RunnerStreamEvent::Live(live) => {
                if let Some(mapped) =
                    map_live_event(&self.engine_label, &live, &mut self.emitted_reasoning)
                {
                    let _ = output_sink.push_event(mapped);
                }
            }
        }
    }

    fn record_response(
        &mut self,
        snapshot: &AssignmentExecutionSnapshot,
        response: &CliRunResponse,
    ) {
        let Some(output_sink) = self.sink.as_mut() else {
            return;
        };
        if !self.emitted_init {
            let model = response
                .model_id
                .clone()
                .unwrap_or_else(|| snapshot.resolved_model().to_owned());
            let _ = output_sink.push_event(CliJsonStreamEvent::SessionInit {
                engine: self.engine_label.clone(),
                session_id: response.run_id.clone(),
                model: Some(model),
            });
        }
        if !self.emitted_reasoning
            && let Some(summary) = response.reasoning_summary.as_deref()
            && !summary.trim().is_empty()
        {
            let _ = output_sink.push_event(CliJsonStreamEvent::Reasoning {
                engine: self.engine_label.clone(),
                text: summary.trim().to_owned(),
            });
        }
        if let Some(reply) = response.reply.as_deref()
            && !reply.trim().is_empty()
        {
            let _ = output_sink.push_event(CliJsonStreamEvent::AgentResponse {
                engine: self.engine_label.clone(),
                text: reply.to_owned(),
            });
        }
        let status_label = match response.execution_status {
            CliRunExecutionStatus::Completed => "SUCCESS",
            CliRunExecutionStatus::Failed | CliRunExecutionStatus::Unavailable => "ERROR",
        };
        let _ = output_sink.push_event(CliJsonStreamEvent::Completed {
            engine: self.engine_label.clone(),
            status: status_label.to_owned(),
            response: response.reply.clone(),
            thinking_tokens: 0,
        });
        if response.execution_status != CliRunExecutionStatus::Completed
            && let Some(diag) = response.diagnostic.as_deref()
        {
            let _ = output_sink.push_diagnostic(diag);
        }
        let _ = output_sink.mark_truncated(response.stdout_truncated, response.stderr_truncated);
        let _ = output_sink.complete();
    }

    fn record_diagnostic_and_complete(&mut self, diagnostic: &str) {
        if let Some(output_sink) = self.sink.as_mut() {
            let _ = output_sink.push_diagnostic(diagnostic);
            let _ = output_sink.complete();
        }
    }

    fn provider_model_capture(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        attempt_key: ExecutionAttemptKey,
    ) -> ProviderModelCapture {
        self.sink.as_ref().map_or_else(
            || ProviderModelCapture::new(snapshot.snapshot_id(), attempt_key, false, false, None),
            |output_sink| output_sink.provider_model_capture(snapshot.snapshot_id(), attempt_key),
        )
    }
}

impl<R: ExecutionRunner + 'static> ExecutionSupervisor<R> {
    /// Supervise one prepared execution attempt remotely via `heterarchy-runner` (`POST /v1/runs/stream`),
    /// forwarding live SSE events into [`RemoteOutputSink`] and enforcing cancellation, dag-run-abort,
    /// timeout, and durable launch-ledger invariants without holding any catalog lock across `.await`.
    pub(super) async fn supervise_attempt_remote(
        &self,
        runner_addr: SocketAddr,
        attempt_key: ExecutionAttemptKey,
        context: &CliExecutionContext,
        cancellation: &ExecutionCancellation,
    ) -> Result<SupervisionOutcome, ExecutionSupervisorError> {
        let (snapshot, prepared_revision) = self.load_prepared_snapshot(attempt_key)?;
        context.validate_against_snapshot(&snapshot, None)?;
        if cancellation.is_cancelled()
            || self.is_dag_run_context_aborted_in_catalog(attempt_key.workspace_id(), context)
        {
            return Err(ExecutionSupervisorError::CancelledBeforeSpawn);
        }

        let resolver = self
            .runner
            .remote_cli_resolver()?
            .unwrap_or_else(CliExecutableResolver::new);
        if !resolver.is_engine_enabled(snapshot.resolved_engine()) {
            return Err(ExecutionSupervisorError::CliProviderDisabled {
                engine: snapshot.resolved_engine(),
            });
        }
        validate_worktree_dir_with_excluded(
            snapshot.worktree().as_path(),
            resolver.excluded_build_root(),
        )?;

        let run_id = snapshot.snapshot_id().to_string();
        let cli_request =
            CliRunRequest::from_snapshot(run_id.clone(), &snapshot, context, &resolver).map_err(
                |err| match err {
                    RunnerClientError::InvalidRequest if context.prompt().is_none() => {
                        ExecutionSupervisorError::InvalidExecutionContext(
                            "remote runner execution requires a non-empty prompt",
                        )
                    }
                    other => ExecutionSupervisorError::RemoteRunner(other),
                },
            )?;

        let runner_client = RunnerHttpClient::new(runner_addr)?;
        let sink = self.runner.begin_remote_output_capture(
            snapshot.snapshot_id(),
            attempt_key,
            snapshot.resolved_engine(),
        )?;

        let spawned_ledger = self.record_remote_spawned(
            attempt_key,
            &snapshot,
            prepared_revision,
            runner_addr,
            &run_id,
        )?;

        let mut stream_sink =
            RemoteStreamSink::new(snapshot.resolved_engine().as_str().to_owned(), sink);
        let signal = self
            .drive_remote_stream(
                &runner_client,
                &cli_request,
                attempt_key,
                &snapshot,
                context,
                cancellation,
                &mut stream_sink,
            )
            .await;

        self.handle_remote_turn_signal(
            &runner_client,
            &run_id,
            attempt_key,
            &snapshot,
            &spawned_ledger,
            &mut stream_sink,
            signal,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn handle_remote_turn_signal(
        &self,
        runner_client: &RunnerHttpClient,
        run_id: &str,
        attempt_key: ExecutionAttemptKey,
        snapshot: &AssignmentExecutionSnapshot,
        spawned_ledger: &LaunchLedgerRecord,
        stream_sink: &mut RemoteStreamSink,
        signal: RemoteTurnSignal,
    ) -> Result<SupervisionOutcome, ExecutionSupervisorError> {
        match signal {
            RemoteTurnSignal::Cancelled => {
                best_effort_cancel_remote_run(runner_client, run_id).await;
                self.finalize_remote_unknown(
                    attempt_key,
                    snapshot,
                    spawned_ledger,
                    stream_sink,
                    LaunchUnknownReason::ForcedTermination,
                    "cancelled while executing via heterarchy-runner",
                )
            }
            RemoteTurnSignal::TimedOut => {
                best_effort_cancel_remote_run(runner_client, run_id).await;
                let outcome = self.finalize_remote_unknown(
                    attempt_key,
                    snapshot,
                    spawned_ledger,
                    stream_sink,
                    LaunchUnknownReason::ExecutionTimedOut,
                    "execution timeout exceeded while executing via heterarchy-runner",
                )?;
                Ok(SupervisionOutcome::TimedOut {
                    ledger: outcome.ledger().clone(),
                    termination: TerminationDisposition::TerminatedAfterTerm,
                })
            }
            RemoteTurnSignal::Completed(result) => match *result {
                Ok(response) => self.finalize_remote_response(
                    attempt_key,
                    snapshot,
                    spawned_ledger,
                    stream_sink,
                    &response,
                ),
                Err(RunnerClientError::Timeout) => {
                    best_effort_cancel_remote_run(runner_client, run_id).await;
                    let outcome = self.finalize_remote_unknown(
                        attempt_key,
                        snapshot,
                        spawned_ledger,
                        stream_sink,
                        LaunchUnknownReason::ExecutionTimedOut,
                        "heterarchy-runner HTTP request timed out",
                    )?;
                    Ok(SupervisionOutcome::TimedOut {
                        ledger: outcome.ledger().clone(),
                        termination: TerminationDisposition::TerminatedAfterTerm,
                    })
                }
                Err(client_err) => {
                    let diag = format!("heterarchy-runner transport error: {client_err}");
                    let _ = self.finalize_remote_unknown(
                        attempt_key,
                        snapshot,
                        spawned_ledger,
                        stream_sink,
                        LaunchUnknownReason::ForcedTermination,
                        &diag,
                    );
                    Err(ExecutionSupervisorError::RemoteRunner(client_err))
                }
            },
        }
    }

    /// Out-of-band cancellation for a remotely spawned snapshot (`POST /v1/runs/{snapshot_id}/cancel`).
    pub(super) async fn terminate_spawned_snapshot_remote(
        &self,
        runner_addr: SocketAddr,
        snapshot_id: uuid::Uuid,
    ) -> Result<Option<TerminationDisposition>, ExecutionSupervisorError> {
        let is_spawned = {
            let catalog = self.lock_catalog()?;
            matches!(
                catalog
                    .get_launch_ledger_by_snapshot_id(snapshot_id)?
                    .map(|ledger| ledger.state().clone()),
                Some(LaunchLedgerState::Spawned { .. })
            )
        };
        if !is_spawned {
            return Ok(None);
        }
        let client = RunnerHttpClient::new(runner_addr)?;
        let cancel = client.cancel_run(&snapshot_id.to_string()).await?;
        Ok(Some(if cancel.cancelled {
            TerminationDisposition::TerminatedAfterTerm
        } else {
            TerminationDisposition::AlreadyExited
        }))
    }

    fn record_remote_spawned(
        &self,
        attempt_key: ExecutionAttemptKey,
        snapshot: &AssignmentExecutionSnapshot,
        prepared_revision: u64,
        runner_addr: SocketAddr,
        run_id: &str,
    ) -> Result<LaunchLedgerRecord, ExecutionSupervisorError> {
        let pid = std::process::id().max(1);
        let ownership = ProcessOwnershipIdentity::new(
            pid,
            pid,
            format!("runner-run:{run_id}"),
            format!("runner:{runner_addr}"),
        )
        .map_err(ExecutionSupervisorError::invalid_ownership_identity)?;
        let spawned_at_ms = wall_clock_ms()?.max(snapshot.committed_at_ms());
        let mut catalog = self.lock_catalog()?;
        catalog
            .record_execution_spawned(attempt_key, prepared_revision, ownership, spawned_at_ms)
            .map_err(ExecutionSupervisorError::operations)
    }

    #[allow(clippy::too_many_arguments)]
    async fn drive_remote_stream(
        &self,
        runner_client: &RunnerHttpClient,
        cli_request: &CliRunRequest,
        attempt_key: ExecutionAttemptKey,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
        cancellation: &ExecutionCancellation,
        stream_sink: &mut RemoteStreamSink,
    ) -> RemoteTurnSignal {
        let (event_tx, mut event_rx) = mpsc::channel(REMOTE_STREAM_EVENT_CAPACITY);
        let stream_fut = runner_client.stream_run(cli_request, event_tx);
        tokio::pin!(stream_fut);

        let deadline = (!snapshot.timeouts().is_execution_unbounded()).then(|| {
            tokio::time::Instant::now()
                + Duration::from_millis(snapshot.timeouts().execution_timeout_ms())
        });
        let mut abort_poll = tokio::time::interval(DAG_RUN_ABORT_CATALOG_POLL_INTERVAL);
        abort_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        abort_poll.tick().await;

        let mut events_open = true;
        loop {
            tokio::select! {
                biased;
                () = cancellation.cancelled() => {
                    return RemoteTurnSignal::Cancelled;
                }
                () = async {
                    if let Some(instant) = deadline {
                        tokio::time::sleep_until(instant).await;
                    } else {
                        std::future::pending::<()>().await;
                    }
                } => {
                    return RemoteTurnSignal::TimedOut;
                }
                maybe_event = event_rx.recv(), if events_open => {
                    if let Some(event) = maybe_event {
                        stream_sink.record_live_event(event);
                    } else {
                        events_open = false;
                    }
                }
                _ = abort_poll.tick(), if context.dag_run_id().is_some() => {
                    if self.try_is_dag_run_context_aborted_in_catalog(attempt_key.workspace_id(), context) {
                        return RemoteTurnSignal::Cancelled;
                    }
                }
                result = &mut stream_fut => {
                    while let Ok(event) = event_rx.try_recv() {
                        stream_sink.record_live_event(event);
                    }
                    return RemoteTurnSignal::Completed(Box::new(result));
                }
            }
        }
    }

    fn finalize_remote_response(
        &self,
        attempt_key: ExecutionAttemptKey,
        snapshot: &AssignmentExecutionSnapshot,
        spawned_ledger: &LaunchLedgerRecord,
        stream_sink: &mut RemoteStreamSink,
        response: &CliRunResponse,
    ) -> Result<SupervisionOutcome, ExecutionSupervisorError> {
        stream_sink.record_response(snapshot, response);
        let provider_capture = stream_sink.provider_model_capture(snapshot, attempt_key);

        let recorded_at_ms = wall_clock_ms()?.max(spawned_ledger.updated_at_ms());
        match response.error_code.as_deref() {
            Some("CLI_TIMEOUT") => {
                let ledger = {
                    let mut catalog = self.lock_catalog()?;
                    catalog.record_execution_unknown_with_provider_capture(
                        spawned_ledger.revision(),
                        LaunchUnknownReason::ExecutionTimedOut,
                        recorded_at_ms,
                        provider_capture,
                    )?
                };
                return Ok(SupervisionOutcome::TimedOut {
                    ledger,
                    termination: TerminationDisposition::TerminatedAfterTerm,
                });
            }
            Some("CLI_CANCELLED") => {
                let ledger = {
                    let mut catalog = self.lock_catalog()?;
                    catalog.record_execution_unknown_with_provider_capture(
                        spawned_ledger.revision(),
                        LaunchUnknownReason::ForcedTermination,
                        recorded_at_ms,
                        provider_capture,
                    )?
                };
                return Ok(SupervisionOutcome::Unknown {
                    ledger,
                    reason: LaunchUnknownReason::ForcedTermination,
                });
            }
            _ => {}
        }

        let exit_code = match response.execution_status {
            CliRunExecutionStatus::Completed => response.exit_code.unwrap_or(0),
            CliRunExecutionStatus::Failed | CliRunExecutionStatus::Unavailable => {
                response.exit_code.filter(|&code| code != 0).unwrap_or(1)
            }
        };
        let ledger = {
            let mut catalog = self.lock_catalog()?;
            catalog.record_execution_exited_with_provider_capture(
                spawned_ledger.revision(),
                exit_code,
                recorded_at_ms,
                provider_capture,
            )?
        };
        Ok(SupervisionOutcome::Exited { ledger, exit_code })
    }

    fn finalize_remote_unknown(
        &self,
        attempt_key: ExecutionAttemptKey,
        snapshot: &AssignmentExecutionSnapshot,
        spawned_ledger: &LaunchLedgerRecord,
        stream_sink: &mut RemoteStreamSink,
        reason: LaunchUnknownReason,
        diagnostic: &str,
    ) -> Result<SupervisionOutcome, ExecutionSupervisorError> {
        stream_sink.record_diagnostic_and_complete(diagnostic);
        let provider_capture = stream_sink.provider_model_capture(snapshot, attempt_key);
        let recorded_at_ms = wall_clock_ms()?.max(spawned_ledger.updated_at_ms());
        let ledger = {
            let mut catalog = self.lock_catalog()?;
            catalog.record_execution_unknown_with_provider_capture(
                spawned_ledger.revision(),
                reason,
                recorded_at_ms,
                provider_capture,
            )?
        };
        Ok(SupervisionOutcome::Unknown { ledger, reason })
    }
}

async fn best_effort_cancel_remote_run(runner_client: &RunnerHttpClient, run_id: &str) {
    let _ = tokio::time::timeout(REMOTE_CANCEL_TIMEOUT, runner_client.cancel_run(run_id)).await;
}

fn map_live_event(
    engine_label: &str,
    live: &RunnerLiveEvent,
    emitted_reasoning: &mut bool,
) -> Option<CliJsonStreamEvent> {
    if let Some(summary) = live.reasoning_summary.as_deref()
        && !summary.trim().is_empty()
    {
        *emitted_reasoning = true;
        return Some(CliJsonStreamEvent::Reasoning {
            engine: engine_label.to_owned(),
            text: summary.trim().to_owned(),
        });
    }
    if live.action_kind == RunnerActionKind::Thinking {
        let text = live
            .detail
            .as_deref()
            .filter(|value| !value.trim().is_empty())
            .unwrap_or(live.action_label.as_str())
            .trim();
        if !text.is_empty() {
            *emitted_reasoning = true;
            return Some(CliJsonStreamEvent::Reasoning {
                engine: engine_label.to_owned(),
                text: text.to_owned(),
            });
        }
    }
    let detail = live
        .detail
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let label = live.action_label.trim();
    let plan_text = match (label.is_empty(), detail) {
        (false, Some(detail)) => format!("{label}: {detail}"),
        (false, None) => label.to_owned(),
        (true, Some(detail)) => detail.to_owned(),
        (true, None) => return None,
    };
    Some(CliJsonStreamEvent::Plan {
        engine: engine_label.to_owned(),
        text: plan_text,
    })
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::fs;
    use std::net::SocketAddr;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use forge_domain::{
        ActivityId, AgentAssignmentId, DagNodeId, DagRevisionNumber, GoalId, WorkspaceId,
    };
    use heterarchy_orchestration_operations::{
        AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
        ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LaunchLedgerState,
        LaunchUnknownReason, LeaseRef, OperationsCatalog,
    };
    use heterarchy_orchestration_sessions::{
        AgentProfileId, AgentProfileRevision, CliEngine, ExecutionPreference, RolePromptDigest,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::Notify;
    use uuid::Uuid;

    use crate::dag_run_autonomous::extract_clean_dag_run_turn_output;
    use crate::execution_supervisor::{
        CliExecutionContext, ExecutionCancellation, ExecutionSupervisor, LocalProcessRunner,
        LocalProcessRunnerConfig, SupervisionOutcome, TerminationDisposition,
    };

    type TestResult<T = ()> = Result<T, Box<dyn Error + Send + Sync>>;

    struct TempCatalog {
        root: PathBuf,
        catalog: Arc<Mutex<OperationsCatalog>>,
    }

    impl TempCatalog {
        fn open(label: &str) -> TestResult<Self> {
            let root =
                std::env::temp_dir().join(format!("remote-runner-{label}-{}", Uuid::now_v7()));
            fs::create_dir_all(&root)?;
            let catalog = OperationsCatalog::open(&root.join("ops.sqlite3"), Uuid::now_v7())?;
            Ok(Self {
                root,
                catalog: Arc::new(Mutex::new(catalog)),
            })
        }
    }

    impl Drop for TempCatalog {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn allowed_worktree_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
    }

    fn now_ms() -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()
            .and_then(|d| i64::try_from(d.as_millis()).ok())
            .unwrap_or(1_700_000_000_000)
    }

    fn prepare_snapshot(
        catalog: &mut OperationsCatalog,
        worktree: &Path,
        execution_timeout_ms: u64,
    ) -> TestResult<(AssignmentExecutionSnapshot, ExecutionAttemptKey)> {
        let workspace_id = WorkspaceId::from_uuid(Uuid::now_v7());
        let attempt_key = ExecutionAttemptKey::new(
            workspace_id,
            GoalId::from_uuid(Uuid::now_v7()),
            DagRevisionNumber::new(1)?,
            DagNodeId::from_uuid(Uuid::now_v7()),
            AgentAssignmentId::from_uuid(Uuid::now_v7()),
            1,
        )?;
        let committed_at_ms = now_ms();
        let profile_revision = AgentProfileRevision::new(1)?;
        let digest = RolePromptDigest::new([0xAB; 32])?;
        let preference = ExecutionPreference::new(
            CliEngine::Codex,
            "gpt-6-luna".to_owned(),
            Some("high".to_owned()),
            vec!["rust".to_owned()],
            Some(digest),
        )?;
        let parts = AssignmentExecutionSnapshotParts {
            snapshot_id: Uuid::now_v7(),
            attempt_key,
            activity_id: ActivityId::from_uuid(Uuid::now_v7()),
            profile_id: AgentProfileId::from_uuid(Uuid::now_v7())?,
            profile_revision,
            resolved_engine: CliEngine::Codex,
            resolved_model: "gpt-6-luna".to_owned(),
            resolved_reasoning: Some("high".to_owned()),
            role_prompt_digest: Some(digest),
            worktree: ForgeWorktreeRef::new(worktree.to_path_buf())?,
            lease: LeaseRef::new(Uuid::now_v7(), 1, committed_at_ms + 60_000)?,
            mcp_grant: None,
            permissions: ExecutionPermissions::new(true, true, false),
            timeouts: ExecutionTimeouts::new(5_000, execution_timeout_ms, 500)?,
            committed_at_ms,
        };
        let snapshot = AssignmentExecutionSnapshot::resolve_from_profile(
            parts,
            Some(&preference),
            profile_revision,
        )?;
        let _ = catalog.commit_assignment_execution_snapshot(Uuid::now_v7(), &snapshot)?;
        Ok((snapshot, attempt_key))
    }

    async fn read_http_request(
        socket: &mut tokio::net::TcpStream,
    ) -> TestResult<(String, String, Vec<u8>)> {
        let mut buf = Vec::new();
        let mut chunk = [0_u8; 4096];
        let header_end = loop {
            let read = socket.read(&mut chunk).await?;
            if read == 0 {
                return Err("unexpected EOF before HTTP headers".into());
            }
            buf.extend_from_slice(&chunk[..read]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let header_text = String::from_utf8(buf[..header_end].to_vec())?;
        let mut lines = header_text.lines();
        let request_line = lines.next().ok_or("missing request line")?;
        let mut parts = request_line.split_whitespace();
        let method = parts.next().ok_or("missing method")?.to_owned();
        let path = parts.next().ok_or("missing path")?.to_owned();
        let content_length = lines
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().ok())
                    .flatten()
            })
            .unwrap_or(0);
        let mut body = buf[header_end..].to_vec();
        while body.len() < content_length {
            let read = socket.read(&mut chunk).await?;
            if read == 0 {
                break;
            }
            body.extend_from_slice(&chunk[..read]);
        }
        body.truncate(content_length);
        Ok((method, path, body))
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn configured_runner_addr_routes_execution_via_http_sse_and_extracts_clean_output()
    -> TestResult {
        let worktree = allowed_worktree_dir();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let runner_addr: SocketAddr = listener.local_addr()?;
        let captured_request = Arc::new(Mutex::new(None::<serde_json::Value>));
        let captured_for_server = Arc::clone(&captured_request);

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let (method, path, body) = read_http_request(&mut socket).await?;
            assert_eq!(method, "POST");
            assert_eq!(path, "/v1/runs/stream");
            let parsed: serde_json::Value = serde_json::from_slice(&body)?;
            let run_id = parsed["run_id"]
                .as_str()
                .ok_or("missing run_id")?
                .to_owned();
            if let Ok(mut guard) = captured_for_server.lock() {
                *guard = Some(parsed);
            }
            let started = serde_json::json!({
                "run_id": run_id,
                "provider": "codex",
                "model_id": "gpt-6-luna",
                "effect": "high",
                "workspace_bound": true,
                "web_search_enabled": false,
            });
            let live = serde_json::json!({
                "sequence": 1,
                "event_type": "item.started",
                "item_type": "reasoning",
                "status": "in_progress",
                "action_kind": "thinking",
                "action_label": "Analyzing",
                "detail": "Checking runner unification",
                "reasoning_summary": "Inspecting module boundaries",
                "text_preview": null,
            });
            let final_resp = serde_json::json!({
                "run_id": run_id,
                "provider": "codex",
                "model_id": "gpt-6-luna",
                "effect": "high",
                "workspace_bound": true,
                "execution_status": "completed",
                "exit_code": 0,
                "reply": "Unified runner execution succeeded.",
                "reasoning_summary": "Inspecting module boundaries",
                "events": [],
                "pid": 4242,
                "pgid": 4242,
                "boot_id": "mock-boot",
                "process_start_time": "Thu Jan  1 00:00:00 1970",
                "stdout_truncated": false,
                "stderr_truncated": false,
                "latency_ms": 12,
            });
            let payload = format!(
                "event: started\ndata: {started}\n\nevent: cli_event\ndata: {live}\n\nevent: final\ndata: {final_resp}\n\n"
            );
            let http = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                payload.len()
            );
            socket.write_all(http.as_bytes()).await?;
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        });

        let harness = TempCatalog::open("happy")?;
        let (snapshot, attempt_key) = {
            let mut guard = harness.catalog.lock().map_err(|_| "poisoned")?;
            prepare_snapshot(&mut guard, &worktree, 30_000)?
        };
        // Point codex_binary to a nonexistent path to prove local child spawn is NEVER attempted.
        let runner = LocalProcessRunner::new(
            LocalProcessRunnerConfig::new()
                .with_codex_binary("/nonexistent/local-codex-must-not-run")
                .with_runner_addr(Some(runner_addr)),
        );
        let supervisor = ExecutionSupervisor::new(Arc::clone(&harness.catalog), runner.clone());
        let context = CliExecutionContext::new()
            .with_prompt("Run via heterarchy-runner")?
            .with_workspace_id(attempt_key.workspace_id())?;

        let outcome = supervisor
            .supervise_attempt_with_context(attempt_key, context)
            .await?;
        server.await??;

        let SupervisionOutcome::Exited { ledger, exit_code } = outcome else {
            return Err(format!("expected Exited outcome, got {outcome:?}").into());
        };
        assert_eq!(exit_code, 0);
        assert!(matches!(
            ledger.state(),
            LaunchLedgerState::Exited { exit_code: 0, .. }
        ));
        let receipt = harness
            .catalog
            .lock()
            .map_err(|_| "poisoned")?
            .get_provider_model_receipt(snapshot.snapshot_id())?
            .ok_or("expected provider model receipt")?;
        assert_eq!(receipt.observed_model(), Some("gpt-6-luna"));

        let sent = captured_request
            .lock()
            .map_err(|_| "poisoned")?
            .clone()
            .ok_or("runner did not receive request")?;
        assert_eq!(sent["run_id"], snapshot.snapshot_id().to_string());
        assert_eq!(sent["provider"], "codex");
        assert_eq!(sent["model_id"], "gpt-6-luna");
        assert_eq!(sent["effect"], "high");
        assert_eq!(sent["approval_mode"], "workspace-write");
        assert_eq!(sent["prompt"], "Run via heterarchy-runner");
        assert_eq!(sent["timeout_ms"], 30_000);
        assert_eq!(sent["workspace_path"], worktree.to_string_lossy().as_ref());

        let clean = extract_clean_dag_run_turn_output(&runner, snapshot.snapshot_id(), attempt_key);
        assert_eq!(clean, "Unified runner execution succeeded.");
        Ok(())
    }

    #[tokio::test]
    async fn remote_runner_preserves_nonzero_quota_exit_code() -> TestResult {
        let worktree = allowed_worktree_dir();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let runner_addr = listener.local_addr()?;

        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await?;
            let (_, _, body) = read_http_request(&mut socket).await?;
            let parsed: serde_json::Value = serde_json::from_slice(&body)?;
            let run_id = parsed["run_id"]
                .as_str()
                .ok_or("missing run_id")?
                .to_owned();
            let final_resp = serde_json::json!({
                "run_id": run_id,
                "provider": "codex",
                "model_id": "gpt-6-luna",
                "effect": "high",
                "workspace_bound": true,
                "execution_status": "failed",
                "error_code": "CLI_FAILED",
                "diagnostic": "quota exhausted",
                "exit_code": 75,
                "events": [],
                "stdout_truncated": false,
                "stderr_truncated": false,
                "latency_ms": 5,
            });
            let payload = format!("event: final\ndata: {final_resp}\n\n");
            let http = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
                payload.len()
            );
            socket.write_all(http.as_bytes()).await?;
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        });

        let harness = TempCatalog::open("quota")?;
        let (_, attempt_key) = {
            let mut guard = harness.catalog.lock().map_err(|_| "poisoned")?;
            prepare_snapshot(&mut guard, &worktree, 30_000)?
        };
        let runner = LocalProcessRunner::new(
            LocalProcessRunnerConfig::new().with_runner_addr(Some(runner_addr)),
        );
        let supervisor = ExecutionSupervisor::new(Arc::clone(&harness.catalog), runner);
        let context = CliExecutionContext::new().with_prompt("Trigger quota exit")?;

        let outcome = supervisor
            .supervise_attempt_with_context(attempt_key, context)
            .await?;
        server.await??;

        assert!(matches!(
            outcome,
            SupervisionOutcome::Exited { exit_code: 75, .. }
        ));
        Ok(())
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn remote_runner_cancellation_and_timeout_invoke_cancel_endpoint() -> TestResult {
        let worktree = allowed_worktree_dir();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let runner_addr = listener.local_addr()?;
        let started_notify = Arc::new(Notify::new());
        let started_for_server = Arc::clone(&started_notify);
        let cancelled_run_ids = Arc::new(Mutex::new(Vec::<String>::new()));
        let cancelled_for_server = Arc::clone(&cancelled_run_ids);

        let server = tokio::spawn(async move {
            for round in 0..2 {
                let (mut stream_sock, _) = listener.accept().await?;
                let (_, path, body) = read_http_request(&mut stream_sock).await?;
                assert_eq!(path, "/v1/runs/stream");
                let parsed: serde_json::Value = serde_json::from_slice(&body)?;
                let run_id = parsed["run_id"]
                    .as_str()
                    .ok_or("missing run_id")?
                    .to_owned();
                let started = serde_json::json!({
                    "run_id": run_id,
                    "provider": "codex",
                    "model_id": "gpt-6-luna",
                    "effect": "high",
                    "workspace_bound": true,
                    "web_search_enabled": false,
                });
                let header = "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n";
                let frame = format!("event: started\ndata: {started}\n\n");
                let chunked = format!("{:x}\r\n{frame}\r\n", frame.len());
                stream_sock.write_all(header.as_bytes()).await?;
                stream_sock.write_all(chunked.as_bytes()).await?;
                stream_sock.flush().await?;
                if round == 0 {
                    started_for_server.notify_one();
                }

                let (mut cancel_sock, _) = listener.accept().await?;
                let (cancel_method, cancel_path, _) = read_http_request(&mut cancel_sock).await?;
                assert_eq!(cancel_method, "POST");
                assert_eq!(cancel_path, format!("/v1/runs/{run_id}/cancel"));
                if let Ok(mut guard) = cancelled_for_server.lock() {
                    guard.push(run_id.clone());
                }
                let reply_json = serde_json::json!({
                    "run_id": run_id,
                    "cancelled": true,
                })
                .to_string();
                let cancel_resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{reply_json}",
                    reply_json.len()
                );
                cancel_sock.write_all(cancel_resp.as_bytes()).await?;
            }
            Ok::<_, Box<dyn Error + Send + Sync>>(())
        });

        let harness = TempCatalog::open("cancel-timeout")?;
        let runner = LocalProcessRunner::new(
            LocalProcessRunnerConfig::new().with_runner_addr(Some(runner_addr)),
        );
        let supervisor = ExecutionSupervisor::new(Arc::clone(&harness.catalog), runner);

        // Round 0: explicit cooperative cancellation.
        let (snap_cancel, key_cancel) = {
            let mut guard = harness.catalog.lock().map_err(|_| "poisoned")?;
            prepare_snapshot(&mut guard, &worktree, 30_000)?
        };
        let cancellation = ExecutionCancellation::new();
        let cancel_trigger = cancellation.clone();
        let waiter = tokio::spawn(async move {
            started_notify.notified().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
            cancel_trigger.cancel();
        });
        let outcome_cancel = supervisor
            .supervise_attempt_with_context_and_cancellation(
                key_cancel,
                CliExecutionContext::new().with_prompt("Long running turn")?,
                cancellation,
            )
            .await?;
        waiter.await?;
        assert!(matches!(
            outcome_cancel,
            SupervisionOutcome::Unknown {
                reason: LaunchUnknownReason::ForcedTermination,
                ..
            }
        ));

        // Round 1: execution timeout triggers remote cancel and records TimedOut.
        let (snap_timeout, key_timeout) = {
            let mut guard = harness.catalog.lock().map_err(|_| "poisoned")?;
            prepare_snapshot(&mut guard, &worktree, 80)?
        };
        let outcome_timeout = supervisor
            .supervise_attempt_with_context(
                key_timeout,
                CliExecutionContext::new().with_prompt("Slow turn")?,
            )
            .await?;
        server.await??;

        assert!(matches!(
            outcome_timeout,
            SupervisionOutcome::TimedOut {
                termination: TerminationDisposition::TerminatedAfterTerm,
                ..
            }
        ));
        let seen = cancelled_run_ids.lock().map_err(|_| "poisoned")?.clone();
        assert_eq!(
            seen,
            vec![
                snap_cancel.snapshot_id().to_string(),
                snap_timeout.snapshot_id().to_string(),
            ]
        );
        Ok(())
    }
}
