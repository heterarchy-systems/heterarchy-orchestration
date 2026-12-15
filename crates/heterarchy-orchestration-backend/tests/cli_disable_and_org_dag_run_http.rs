//! Integration tests covering:
//! 1. Per-CLI disable (`codexEnabled` / `agyEnabled` / `claudeEnabled`) fail-closed enforcement
//!    across `PUT /internal/v1/cli-config`, `LocalProcessRunner` / `CliExecutableResolver`,
//!    `detect_available_cli_providers`, `POST .../dag-runs/launch`, and `POST /v1/discussions`.
//! 2. Organization Team grafting onto `DagRun` (`teamId` validation, confirmed leadership check,
//!    Leader/Worker/External-Verifier 3-axis staffing, `teamId` wire projection across launch/get/list,
//!    and idempotent settlement `WorkCredit` accrual on both Team and Workspace score endpoints).

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdTcpListener};
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use heterarchy_orchestration_operations::BrokerClusterConfig;

use forge_domain::{
    ActivityId, AgentAssignmentId, AuthenticatedPrincipal, DagNodeId, DagRevisionNumber,
    DirectTokenId, GoalId, TimestampMillis, WorkspaceId,
};
use heterarchy_orchestration_auth::{
    McpTokenCatalog, McpTokenIssueRequest, McpTokenLabel, McpTokenRuntime, McpTokenService,
    McpTokenWorker,
};
use heterarchy_orchestration_backend::{
    BackendError, DagRunHostOptions, serve_with_runtime_and_dag_run_options,
};
use heterarchy_orchestration_operations::pg_db::{Connection, params};
use heterarchy_orchestration_operations::{
    AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
    ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LeaseRef,
};
use heterarchy_orchestration_runtime::access::OperatorPolicy;
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    active_model_catalog, detect_available_cli_providers, disabled_cli_provider_model_ids,
};
use heterarchy_orchestration_runtime::execution_supervisor::{
    CliExecutableResolver, CommandOverride, ExecutionRunner as _, ExecutionSupervisorError,
    LocalProcessRunner, LocalProcessRunnerConfig,
};
use heterarchy_orchestration_runtime::leadership::member_agent_id;
use heterarchy_orchestration_runtime::{AgentProfileCreateCommand, OrchestrationRuntime};
use heterarchy_orchestration_sessions::{
    AgentProfileId, AgentProfileRevision, CliEngine, ExecutionPreference,
};
use hyper::StatusCode;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const READY_DEADLINE: Duration = Duration::from_secs(10);
const RUN_DEADLINE: Duration = Duration::from_secs(30);
const POLL_INTERVAL: Duration = Duration::from_millis(40);
const TOKEN_PEPPER: [u8; 32] = [0x7D; 32];

struct NonSsdTempDir(PathBuf);

impl NonSsdTempDir {
    fn create(label: &str) -> TestResult<Self> {
        let base = std::env::var_os("HETERARCHY_TEST_WORKTREE_ROOT")
            .map(PathBuf::from)
            .filter(|path| !path.starts_with("/Volumes/256.SSD/RustBuild"))
            .unwrap_or_else(|| PathBuf::from("/tmp"));
        let raw = base.join(format!(
            "heterarchy-cli-org-{label}-{}-{}",
            std::process::id(),
            Uuid::now_v7()
        ));
        fs::create_dir_all(&raw)?;
        fs::set_permissions(&raw, fs::Permissions::from_mode(0o700))?;
        Ok(Self(raw.canonicalize()?))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for NonSsdTempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

type SessionOwners = Mutex<BTreeMap<String, (u64, String)>>;

struct FakeSingleNodeBroker {
    broker_address: SocketAddr,
    operations_address: SocketAddr,
    _ops_guard: StdTcpListener,
    accept_task: JoinHandle<()>,
}

impl FakeSingleNodeBroker {
    async fn start() -> TestResult<Self> {
        let broker_listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let broker_address = broker_listener.local_addr()?;
        let ops_guard = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let operations_address = ops_guard.local_addr()?;
        let owners: Arc<SessionOwners> = Arc::new(Mutex::new(BTreeMap::new()));
        let accept_task = tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = broker_listener.accept().await else {
                    return;
                };
                let state = Arc::clone(&owners);
                tokio::spawn(async move {
                    let _ = handle_broker_connection(socket, &state).await;
                });
            }
        });
        Ok(Self {
            broker_address,
            operations_address,
            _ops_guard: ops_guard,
            accept_task,
        })
    }

    fn cluster_config(&self) -> TestResult<BrokerClusterConfig> {
        Ok(BrokerClusterConfig::from_single_node(
            self.broker_address,
            self.operations_address,
        )?)
    }
}

impl Drop for FakeSingleNodeBroker {
    fn drop(&mut self) {
        self.accept_task.abort();
    }
}

async fn handle_broker_connection(
    socket: TcpStream,
    owners: &SessionOwners,
) -> Result<(), std::io::Error> {
    let (read_half, mut write_half) = socket.into_split();
    let mut reader = BufReader::new(read_half);
    let mut line = String::new();
    if reader.read_line(&mut line).await? == 0 {
        return Ok(());
    }
    let Ok(envelope) = serde_json::from_str::<Value>(&line) else {
        return Ok(());
    };
    let Some(reply) = evaluate_broker_frame(&envelope, owners) else {
        return Ok(());
    };
    let mut encoded = reply.to_string();
    encoded.push('\n');
    write_half.write_all(encoded.as_bytes()).await?;
    write_half.flush().await?;
    write_half.shutdown().await
}

fn evaluate_broker_frame(envelope: &Value, owners: &SessionOwners) -> Option<Value> {
    let request_id = envelope.get("request_id")?.as_str()?;
    let operation = envelope.get("operation")?.as_str()?;
    match operation {
        "acquire_command_session_owner" => {
            let session_id = envelope.get("command_session_id")?.as_str()?;
            let expected = envelope.get("expected_owner_epoch")?.as_u64()?;
            let instance_id = envelope.get("owner_instance_id")?.as_str()?;
            let mut guard = match owners.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            let next_epoch = match guard.get(session_id).cloned() {
                None => {
                    guard.insert(session_id.to_owned(), (expected, instance_id.to_owned()));
                    Some(expected)
                }
                Some((cur_epoch, cur_instance))
                    if cur_instance == instance_id && cur_epoch == expected =>
                {
                    Some(cur_epoch)
                }
                Some((cur_epoch, _)) if cur_epoch == expected => {
                    let advanced = cur_epoch.saturating_add(1);
                    guard.insert(session_id.to_owned(), (advanced, instance_id.to_owned()));
                    Some(advanced)
                }
                Some(_) => None,
            };
            drop(guard);
            Some(match next_epoch {
                Some(epoch) => json!({
                    "version": 3,
                    "request_id": request_id,
                    "ok": true,
                    "result": { "owner_epoch": epoch },
                }),
                None => json!({
                    "version": 3,
                    "request_id": request_id,
                    "ok": false,
                    "error": {
                        "code": "STALE_FENCE",
                        "message": "expected owner epoch mismatch",
                        "disposition": "rejected",
                    },
                }),
            })
        }
        "authority.record" => {
            let revision = envelope.get("revision")?.as_u64()?;
            Some(json!({
                "version": 3,
                "request_id": request_id,
                "ok": true,
                "result": { "recorded_revision": revision },
            }))
        }
        _ => None,
    }
}

struct TestHost {
    _scratch: NonSsdTempDir,
    worktree: PathBuf,
    _broker: FakeSingleNodeBroker,
    pg_schema: heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema,
    token_runtime: McpTokenRuntime,
    runtime: Arc<OrchestrationRuntime>,
    address: SocketAddr,
    bearer: String,
    cancellation: CancellationToken,
    server: JoinHandle<Result<(), BackendError>>,
}

impl TestHost {
    async fn start(label: &str, mock_cli_py: &str) -> TestResult<Self> {
        let scratch = NonSsdTempDir::create(label)?;
        let worktree = scratch.path().join("worktree");
        let runtime_root = scratch.path().join("runtime");
        fs::create_dir_all(&worktree)?;
        fs::write(worktree.join("README.md"), "baseline\n")?;
        fs::create_dir_all(&runtime_root)?;

        let broker = FakeSingleNodeBroker::start().await?;
        let pg_schema =
            heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema::create()?;
        let db_url =
            heterarchy_orchestration_auth::PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let token_catalog = McpTokenCatalog::open(&db_url)?;
        let (client, worker) =
            McpTokenWorker::start(McpTokenService::new(TOKEN_PEPPER, token_catalog))?;
        let issued = client.issue(McpTokenIssueRequest::new(
            McpTokenLabel::new("cli-org-operator".to_owned())?,
            TimestampMillis::new(1_000)?,
        ))?;
        let raw_token = issued.reveal().as_str().to_owned();
        let bearer = format!("Bearer {raw_token}");
        let operator = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
            issued.metadata().id().into_uuid(),
        ));
        let token_runtime = McpTokenRuntime::from_parts(client, worker);

        let worker_bearer_path = scratch.path().join("worker.token");
        fs::write(&worker_bearer_path, format!("{raw_token}\n"))?;
        fs::set_permissions(&worker_bearer_path, fs::Permissions::from_mode(0o600))?;
        let worker_bearer_path = worker_bearer_path.canonicalize()?;

        let runtime = Arc::new(
            OrchestrationRuntime::open_with_broker_cluster(
                &runtime_root,
                pg_schema.database_url(),
                broker.cluster_config()?,
            )?
            .with_operator_policy(OperatorPolicy::new(vec![operator])?),
        );
        let runner_cfg = LocalProcessRunnerConfig::new()
            .with_command_override(CommandOverride::new(
                "/usr/bin/python3",
                ["-c", mock_cli_py],
            ))
            .with_json_stream(true);
        let dag_run_options = DagRunHostOptions::default()
            .with_worker_bearer_file(worker_bearer_path)
            .with_process_runner_config(runner_cfg);

        let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        let address = listener.local_addr()?;
        drop(listener);
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve_with_runtime_and_dag_run_options(
            Arc::clone(&runtime),
            address,
            token_runtime.client(),
            None,
            dag_run_options,
            cancellation.clone(),
        ));
        wait_for_ready(address).await?;
        Ok(Self {
            _scratch: scratch,
            worktree,
            _broker: broker,
            pg_schema,
            token_runtime,
            runtime,
            address,
            bearer,
            cancellation,
            server,
        })
    }

    async fn shutdown(self) -> TestResult {
        self.cancellation.cancel();
        self.server.await??;
        drop(self.token_runtime);
        Ok(())
    }
}

async fn wait_for_ready(address: SocketAddr) -> TestResult {
    let deadline = Instant::now() + READY_DEADLINE;
    loop {
        if let Ok(mut stream) = TcpStream::connect(address).await {
            let req =
                format!("GET /ready HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n");
            if stream.write_all(req.as_bytes()).await.is_ok() {
                let mut raw = Vec::new();
                if stream.read_to_end(&mut raw).await.is_ok()
                    && String::from_utf8_lossy(&raw).contains("\"ready\"")
                {
                    return Ok(());
                }
            }
        }
        if Instant::now() >= deadline {
            return Err(format!("timed out waiting for /ready on {address}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn send_json_request(
    address: SocketAddr,
    method: &str,
    path: &str,
    bearer: &str,
    body: Option<&Value>,
) -> TestResult<(StatusCode, Value)> {
    let mut stream = TcpStream::connect(address).await?;
    let encoded = body.map(Value::to_string).unwrap_or_default();
    let header_block = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: {bearer}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
            encoded.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {address}\r\nAuthorization: {bearer}\r\nConnection: close\r\n\r\n"
        )
    };
    stream.write_all(header_block.as_bytes()).await?;
    if !encoded.is_empty() {
        stream.write_all(encoded.as_bytes()).await?;
    }
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or("missing HTTP header terminator")?;
    let status_line = String::from_utf8_lossy(&raw[..sep])
        .lines()
        .next()
        .unwrap_or_default()
        .to_owned();
    let status_code: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or("missing status code")?
        .parse()?;
    let payload: Value = serde_json::from_slice(&raw[sep + 4..]).unwrap_or_else(|_| json!({}));
    Ok((StatusCode::from_u16(status_code)?, payload))
}

fn sample_codex_snapshot(worktree: &Path) -> TestResult<AssignmentExecutionSnapshot> {
    let attempt_key = ExecutionAttemptKey::new(
        WorkspaceId::from_uuid(Uuid::now_v7()),
        GoalId::from_uuid(Uuid::now_v7()),
        DagRevisionNumber::new(1)?,
        DagNodeId::from_uuid(Uuid::now_v7()),
        AgentAssignmentId::from_uuid(Uuid::now_v7()),
        1,
    )?;
    let rev = AgentProfileRevision::new(1)?;
    let pref = ExecutionPreference::new(
        CliEngine::Codex,
        "gpt-6.2-astra".to_owned(),
        Some("high".to_owned()),
        Vec::new(),
        None,
    )?;
    Ok(AssignmentExecutionSnapshot::resolve_from_profile(
        AssignmentExecutionSnapshotParts {
            snapshot_id: Uuid::now_v7(),
            attempt_key,
            activity_id: ActivityId::from_uuid(Uuid::now_v7()),
            profile_id: AgentProfileId::from_uuid(Uuid::now_v7())?,
            profile_revision: rev,
            resolved_engine: CliEngine::Codex,
            resolved_model: "gpt-6.2-astra".to_owned(),
            resolved_reasoning: Some("high".to_owned()),
            role_prompt_digest: None,
            worktree: ForgeWorktreeRef::new(worktree.to_path_buf())?,
            lease: LeaseRef::new(Uuid::now_v7(), 1, 60_000)?,
            mcp_grant: None,
            permissions: ExecutionPermissions::new(false, false, false),
            timeouts: ExecutionTimeouts::new(5_000, 60_000, 2_000)?,
            committed_at_ms: 1_000,
        },
        Some(&pref),
        rev,
    )?)
}

fn assert_local_runner_blocks_disabled_codex(worktree: &Path) -> TestResult {
    let disabled_resolver = CliExecutableResolver::new()
        .with_codex_enabled(false)
        .with_command_override(CommandOverride::new("/bin/sh", ["-c", "exit 0"]));
    let available = detect_available_cli_providers(&disabled_resolver);
    assert!(!available.contains(&CliEngine::Codex));
    assert!(available.contains(&CliEngine::Agy));
    assert!(available.contains(&CliEngine::Claude));

    let catalog = active_model_catalog();
    let disabled_models = disabled_cli_provider_model_ids(&catalog, &disabled_resolver);
    assert!(disabled_models.iter().any(|m| m == "gpt-6.2-astra"));

    let runner = LocalProcessRunner::new(
        LocalProcessRunnerConfig::new()
            .with_command_override(CommandOverride::new("/bin/sh", ["-c", "exit 0"])),
    );
    runner.reconfigure_resolver(disabled_resolver)?;
    let snapshot = sample_codex_snapshot(worktree)?;
    let err = runner.spawn_prepared(&snapshot);
    assert!(matches!(
        err,
        Err(ExecutionSupervisorError::CliProviderDisabled {
            engine: CliEngine::Codex
        })
    ));
    Ok(())
}

async fn assert_cli_disable_dag_and_discussion_routes(host: &TestHost) -> TestResult {
    let workspace_id = Uuid::now_v7();
    let launch_path = format!("/v1/workspaces/{workspace_id}/dag-runs/launch");
    let wt = host.worktree.to_string_lossy().into_owned();
    let (st_coord, err_coord) = send_json_request(
        host.address,
        "POST",
        &launch_path,
        &host.bearer,
        Some(&json!({
            "requestId": Uuid::now_v7(),
            "prompt": "Verify codex coordinator rejection",
            "count": 2,
            "coordinatorProvider": "codex",
            "coordinatorModelId": "gpt-6.2-astra",
            "coordinatorEffect": "high",
            "defaultWorktreePath": wt,
            "approvalMode": "read-only"
        })),
    )
    .await?;
    assert_eq!(st_coord, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(err_coord["code"], json!("CLI_PROVIDER_DISABLED"));
    assert_eq!(err_coord["retryable"], json!(false));

    let (st_slot, err_slot) = send_json_request(
        host.address,
        "POST",
        &launch_path,
        &host.bearer,
        Some(&json!({
            "requestId": Uuid::now_v7(),
            "prompt": "Verify codex manual slot rejection",
            "count": 2,
            "coordinatorProvider": "agy",
            "coordinatorModelId": "gemini-4-hydrogen",
            "coordinatorEffect": "high",
            "agentSlots": [{
                "role": "worker",
                "provider": "codex",
                "modelId": "gpt-6.2-luna",
                "effect": "high"
            }],
            "defaultWorktreePath": wt,
            "approvalMode": "read-only"
        })),
    )
    .await?;
    assert_eq!(st_slot, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(err_slot["code"], json!("CLI_PROVIDER_DISABLED"));

    let (st_ok, launched) = send_json_request(
        host.address,
        "POST",
        &launch_path,
        &host.bearer,
        Some(&json!({
            "requestId": Uuid::now_v7(),
            "prompt": "Allowed agy launch auto-excludes disabled codex models",
            "count": 2,
            "coordinatorProvider": "agy",
            "coordinatorModelId": "gemini-4-hydrogen",
            "coordinatorEffect": "high",
            "defaultWorktreePath": wt,
            "approvalMode": "read-only"
        })),
    )
    .await?;
    assert_eq!(
        st_ok,
        StatusCode::CREATED,
        "unexpected launch response: {launched}"
    );
    let excluded = launched["run"]["excludedModels"]
        .as_array()
        .ok_or("expected excludedModels array on run")?;
    assert!(excluded.iter().any(|v| v.as_str() == Some("gpt-6.2-astra")));

    let (st_disc, err_disc) = send_json_request(
        host.address,
        "POST",
        "/v1/discussions",
        &host.bearer,
        Some(&json!({
            "requestId": Uuid::now_v7().to_string(),
            "goal": "Should reject disabled codex seat",
            "workspacePath": wt,
            "models": {
                "a": { "id": "a", "provider": "codex", "modelId": "gpt-6.2-luna", "effect": "high" },
                "moderator": { "id": "moderator", "provider": "agy", "modelId": "gemini-4-hydrogen", "effect": "high" },
                "b": { "id": "b", "provider": "claude", "modelId": "claude-sonnet-5-5", "effect": "high" }
            }
        })),
    )
    .await?;
    assert_eq!(st_disc, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(err_disc["code"], json!("CLI_PROVIDER_DISABLED"));
    Ok(())
}

#[tokio::test]
async fn cli_disable_blocks_last_toggle_dag_launch_and_discussion_fail_closed() -> TestResult {
    let host = TestHost::start("cli-disable", "print('NO_RECRUITMENT_NEEDED')").await?;
    assert_local_runner_blocks_disabled_codex(&host.worktree)?;

    let (status, cfg) = send_json_request(
        host.address,
        "PUT",
        "/internal/v1/cli-config",
        &host.bearer,
        Some(&json!({ "codexEnabled": false })),
    )
    .await?;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cfg["codexEnabled"], json!(false));
    assert_eq!(cfg["agyEnabled"], json!(true));
    assert_eq!(cfg["claudeEnabled"], json!(true));

    let (status_all_off, err_all_off) = send_json_request(
        host.address,
        "PUT",
        "/internal/v1/cli-config",
        &host.bearer,
        Some(&json!({ "agyEnabled": false, "claudeEnabled": false })),
    )
    .await?;
    assert_eq!(status_all_off, StatusCode::BAD_REQUEST);
    assert_eq!(err_all_off["code"], json!("INVALID_INPUT"));

    assert_cli_disable_dag_and_discussion_routes(&host).await?;
    host.shutdown().await
}

struct SeededOrgFixture {
    workspace: Uuid,
    active_team: Uuid,
    retired_team: Uuid,
    leader_participant: Uuid,
    leader_profile: Uuid,
    worker_participant: Uuid,
    worker_profile: Uuid,
    verifier_participant: Uuid,
    verifier_profile: Uuid,
}

fn create_test_profile(
    runtime: &OrchestrationRuntime,
    stable_name: &str,
    display_name: &str,
    engine: CliEngine,
    model_id: &str,
) -> TestResult<Uuid> {
    let pref = ExecutionPreference::new(
        engine,
        model_id.to_owned(),
        Some("high".to_owned()),
        Vec::new(),
        None,
    )?;
    let summary = runtime.create_agent_profile_with_execution_preference(
        AgentProfileCreateCommand {
            request_id: Uuid::now_v7(),
            stable_name: stable_name.to_owned(),
            display_name: display_name.to_owned(),
            preferred_model: Some(model_id.to_owned()),
            preferred_reasoning: Some("high".to_owned()),
            persona_skill_id: None,
            base_capabilities: vec!["code".to_owned()],
            created_at_ms: 1_000,
        },
        Some(pref),
    )?;
    Ok(summary.profile.profile_id)
}

#[allow(clippy::too_many_arguments)]
fn seed_ready_participant(
    conn: &Connection,
    workspace_id: Uuid,
    activity_id: Uuid,
    participant_id: Uuid,
    profile_id: Uuid,
    participation_id: Uuid,
    display_name: &str,
) -> TestResult {
    let session_id = Uuid::now_v7();
    let agent_id = member_agent_id(workspace_id, activity_id, session_id);
    conn.execute(
        "INSERT INTO ops_logical_members(workspace_id,participant_id,session_id,principal_kind,principal_id,display_name,declared_role,transport_kind,membership_revision,created_at_ms) \
         VALUES(?1,?2,?3,0,NULL,?4,'worker',1,1,1000)",
        params![
            workspace_id.as_bytes(),
            participant_id.as_bytes(),
            session_id.as_bytes(),
            display_name,
        ],
    )?;
    conn.execute(
        "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) \
         VALUES(?1,?2,?3,1000,1)",
        params![
            workspace_id.as_bytes(),
            profile_id.as_bytes(),
            participation_id.as_bytes(),
        ],
    )?;
    conn.execute(
        "INSERT INTO ops_workspace_participation_mappings(request_id,workspace_id,participation_id,agent_profile_id,profile_revision,profile_mapping_request_id,session_id,session_revision,participant_id,participant_membership_revision,mapped_at_ms) \
         VALUES(?1,?2,?3,?4,1,?5,?6,1,?7,1,1000)",
        params![
            Uuid::now_v7().as_bytes(),
            workspace_id.as_bytes(),
            participation_id.as_bytes(),
            profile_id.as_bytes(),
            Uuid::now_v7().as_bytes(),
            session_id.as_bytes(),
            participant_id.as_bytes(),
        ],
    )?;
    conn.execute(
        "INSERT INTO ops_current_effect_bindings(workspace_id,participant_id,activity_id,session_id,agent_id,source_kind,source_request_id) \
         VALUES(?1,?2,?3,?4,?5,0,?6)",
        params![
            workspace_id.as_bytes(),
            participant_id.as_bytes(),
            activity_id.as_bytes(),
            session_id.as_bytes(),
            agent_id.into_uuid().as_bytes(),
            Uuid::now_v7().as_bytes(),
        ],
    )?;
    Ok(())
}

fn seed_teams_and_members(
    conn: &Connection,
    workspace_id: Uuid,
    active_team_id: Uuid,
    retired_team_id: Uuid,
    leader_participation_id: Uuid,
    worker_participation_id: Uuid,
) -> TestResult {
    conn.execute(
        "INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_at_ms,updated_at_ms,formed_at_ms) \
         VALUES(?1,?2,'Core Platform','Own core graph runtime','ACTIVE',1,'operator','Operator',1000,1000,1000)",
        params![active_team_id.as_bytes(), workspace_id.as_bytes()],
    )?;
    conn.execute(
        "INSERT INTO ops_teams(team_id,workspace_id,name,purpose,state,revision,created_by_key,created_by_display_name,created_at_ms,updated_at_ms,formed_at_ms) \
         VALUES(?1,?2,'Archived Team','Retired','RETIRED',2,'operator','Operator',1000,1100,1000)",
        params![retired_team_id.as_bytes(), workspace_id.as_bytes()],
    )?;
    conn.execute(
        "INSERT INTO ops_team_members(workspace_id,team_id,participation_id,state,revision,joined_at_ms,left_at_ms,role) \
         VALUES(?1,?2,?3,'JOINED',1,1000,NULL,'lead')",
        params![
            workspace_id.as_bytes(),
            active_team_id.as_bytes(),
            leader_participation_id.as_bytes(),
        ],
    )?;
    conn.execute(
        "INSERT INTO ops_team_members(workspace_id,team_id,participation_id,state,revision,joined_at_ms,left_at_ms,role) \
         VALUES(?1,?2,?3,'JOINED',1,1000,NULL,'implementer')",
        params![
            workspace_id.as_bytes(),
            active_team_id.as_bytes(),
            worker_participation_id.as_bytes(),
        ],
    )?;
    Ok(())
}

fn seed_org_teams_fixture(host: &TestHost) -> TestResult<SeededOrgFixture> {
    let workspace_id = Uuid::now_v7();
    let activity_id = Uuid::now_v7();
    let active_team_id = Uuid::now_v7();
    let retired_team_id = Uuid::now_v7();

    let leader_profile_id = create_test_profile(
        &host.runtime,
        "org-leader",
        "Org Leader",
        CliEngine::Agy,
        "gemini-4-hydrogen",
    )?;
    let worker_profile_id = create_test_profile(
        &host.runtime,
        "org-worker",
        "Org Worker",
        CliEngine::Claude,
        "claude-sonnet-5-5",
    )?;
    let verifier_profile_id = create_test_profile(
        &host.runtime,
        "org-verifier",
        "Org Verifier",
        CliEngine::Agy,
        "gemini-4-carbon",
    )?;

    let (leader_participant_id, worker_participant_id, verifier_participant_id) =
        (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());
    let (leader_participation_id, worker_participation_id, verifier_participation_id) =
        (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());

    let conn = Connection::open_postgres(host.pg_schema.database_url())?;
    conn.execute(
        "INSERT INTO ops_imports(migration_id,workspace_id,destination_id,source_revision,phase,next_cursor,page_count,record_count,import_digest,verified_pages,verify_digest) \
         SELECT ?1,?2,destination_id,1,2,NULL,5,0,?3,5,?3 FROM ops_catalog_identity WHERE singleton=1",
        params![
            Uuid::now_v7().as_bytes(),
            workspace_id.as_bytes(),
            [0_u8; 32].as_slice(),
        ],
    )?;
    for (pid, prof, part, name) in [
        (
            leader_participant_id,
            leader_profile_id,
            leader_participation_id,
            "Team Leader",
        ),
        (
            worker_participant_id,
            worker_profile_id,
            worker_participation_id,
            "Team Worker",
        ),
        (
            verifier_participant_id,
            verifier_profile_id,
            verifier_participation_id,
            "External Verifier",
        ),
    ] {
        seed_ready_participant(&conn, workspace_id, activity_id, pid, prof, part, name)?;
    }
    seed_teams_and_members(
        &conn,
        workspace_id,
        active_team_id,
        retired_team_id,
        leader_participation_id,
        worker_participation_id,
    )?;
    Ok(SeededOrgFixture {
        workspace: workspace_id,
        active_team: active_team_id,
        retired_team: retired_team_id,
        leader_participant: leader_participant_id,
        leader_profile: leader_profile_id,
        worker_participant: worker_participant_id,
        worker_profile: worker_profile_id,
        verifier_participant: verifier_participant_id,
        verifier_profile: verifier_profile_id,
    })
}

const TEAM_DAG_MOCK_CLI_PY: &str = r#"import json
import os
import urllib.request

ws_id = os.environ["HETERARCHY_WORKSPACE_ID"]
run_id = os.environ["HETERARCHY_DAG_RUN_ID"]
member_id = os.environ["HETERARCHY_DAG_MEMBER_ID"]
addr = os.environ["HETERARCHY_ORCHESTRATION_BACKEND_ADDR"]
with open(os.environ["HETERARCHY_ORCHESTRATION_BEARER_FILE"], "r", encoding="utf-8") as fh:
    token = fh.read().strip()

req = urllib.request.Request(
    f"http://{addr}/v1/workspaces/{ws_id}/dag-runs/{run_id}",
    headers={"Authorization": f"Bearer {token}"},
)
with urllib.request.urlopen(req, timeout=5) as resp:
    snap = json.loads(resp.read().decode("utf-8"))

me = next(m for m in snap["members"] if m["memberId"] == member_id)
roster_name = me["rosterName"]
engine = (me.get("executionPreference") or {}).get("cliEngine", "agy")

def emit(text):
    if engine == "claude":
        print(json.dumps({"type": "assistant", "message": {"content": [{"type": "text", "text": text}]}}), flush=True)
        print(json.dumps({"type": "result", "subtype": "success", "result": text}), flush=True)
    else:
        print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": text}}), flush=True)
        print(json.dumps({"event": "result", "result": {"status": "SUCCESS"}}), flush=True)

if roster_name == "coordinator":
    emit("Team leader confirmed execution plan for worker-1 and verifier-1.")
elif roster_name == "worker-1":
    os.makedirs(os.path.join(os.getcwd(), "src"), exist_ok=True)
    with open(os.path.join(os.getcwd(), "src", "team_change.rs"), "w", encoding="utf-8") as fh:
        fh.write("pub fn org_team_settled() -> bool { true }\n")
    emit("Implemented Organization Team slice cleanly.")
elif roster_name == "verifier-1":
    emit("Independently verified src/team_change.rs. VERDICT: ACCEPTED")
else:
    emit("Done")
"#;

async fn assert_team_launch_rejections(
    host: &TestHost,
    fx: &SeededOrgFixture,
    launch_path: &str,
    wt: &str,
) -> TestResult {
    let make_body = |team_id: Uuid| {
        json!({
            "requestId": Uuid::now_v7(),
            "prompt": "Ship Team feature cleanly",
            "count": 3,
            "coordinatorProvider": "agy",
            "coordinatorModelId": "gemini-4-hydrogen",
            "coordinatorEffect": "high",
            "defaultWorktreePath": wt,
            "approvalMode": "workspace-write",
            "teamId": team_id
        })
    };

    let (st_missing, _) = send_json_request(
        host.address,
        "POST",
        launch_path,
        &host.bearer,
        Some(&make_body(Uuid::now_v7())),
    )
    .await?;
    assert_eq!(st_missing, StatusCode::NOT_FOUND);

    let (st_retired, body_retired) = send_json_request(
        host.address,
        "POST",
        launch_path,
        &host.bearer,
        Some(&make_body(fx.retired_team)),
    )
    .await?;
    assert_eq!(st_retired, StatusCode::CONFLICT);
    assert_eq!(body_retired["code"], json!("TEAM_NOT_ACTIVE"));

    let (st_no_leader, body_no_leader) = send_json_request(
        host.address,
        "POST",
        launch_path,
        &host.bearer,
        Some(&make_body(fx.active_team)),
    )
    .await?;
    assert_eq!(st_no_leader, StatusCode::CONFLICT);
    assert_eq!(body_no_leader["code"], json!("TEAM_LEADERSHIP_REQUIRED"));
    Ok(())
}

async fn wait_for_dag_run_settled(
    host: &TestHost,
    workspace_id: Uuid,
    dag_run_id: Uuid,
) -> TestResult<Value> {
    let get_path = format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}");
    let deadline = Instant::now() + RUN_DEADLINE;
    loop {
        let (st, snap) =
            send_json_request(host.address, "GET", &get_path, &host.bearer, None).await?;
        assert_eq!(st, StatusCode::OK);
        if snap["run"]["state"].as_str() == Some("SETTLED") {
            return Ok(snap);
        }
        if Instant::now() >= deadline {
            return Err(format!("DAG run did not settle in time; last snapshot={snap}").into());
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

fn seed_confirmed_team_leadership(host: &TestHost, fx: &SeededOrgFixture) -> TestResult {
    let conn = Connection::open_postgres(host.pg_schema.database_url())?;
    conn.execute(
        "INSERT INTO ops_leadership(workspace_id,scope_kind,activity_id,team_id,state,leader_participant_id,leadership_revision,stabilization_until_ms,current_election_id,updated_at_ms) \
         VALUES(?1,2,NULL,?2,'ACTIVE',?3,1,NULL,NULL,1000)",
        params![
            fx.workspace.as_bytes(),
            fx.active_team.as_bytes(),
            fx.leader_participant.as_bytes(),
        ],
    )?;
    conn.execute(
        "INSERT INTO ops_leadership_receipts(workspace_id,scope_kind,activity_id,team_id,receipt_ordinal,receipt_kind,work_assignment_id,election_id,participant_id,leadership_revision,recorded_at_ms) \
         VALUES(?1,2,?2,?3,1,'CONFIRMED',NULL,NULL,?4,1,1000)",
        params![
            fx.workspace.as_bytes(),
            [0_u8; 16].as_slice(),
            fx.active_team.as_bytes(),
            fx.leader_participant.as_bytes(),
        ],
    )?;
    Ok(())
}

fn assert_team_staffed_members(launched: &Value, fx: &SeededOrgFixture) -> TestResult {
    let members = launched["members"]
        .as_array()
        .ok_or("missing members array")?;
    assert_eq!(members.len(), 3);
    for (role, prof, part) in [
        ("COORDINATOR", fx.leader_profile, fx.leader_participant),
        ("WORKER", fx.worker_profile, fx.worker_participant),
        ("VERIFIER", fx.verifier_profile, fx.verifier_participant),
    ] {
        let member = members
            .iter()
            .find(|m| m["roleKind"] == role)
            .ok_or_else(|| format!("missing {role}"))?;
        assert_eq!(member["identity"]["profileId"], json!(prof));
        assert_eq!(member["identity"]["participantId"], json!(part));
    }
    Ok(())
}

async fn assert_settled_team_work_credits(
    host: &TestHost,
    fx: &SeededOrgFixture,
    dag_run_id: Uuid,
    team_str: &str,
) -> TestResult {
    let list_path = format!("/v1/workspaces/{}/dag-runs", fx.workspace);
    let (st_list, listed) =
        send_json_request(host.address, "GET", &list_path, &host.bearer, None).await?;
    assert_eq!(st_list, StatusCode::OK);
    let listed_run = listed["runs"]
        .as_array()
        .and_then(|arr| arr.iter().find(|r| r["dagRunId"] == json!(dag_run_id)))
        .ok_or("missing listed run")?;
    assert_eq!(listed_run["teamId"], json!(team_str));

    let team_scores_path = format!(
        "/internal/v1/workspaces/{}/work-credits/team-scores?teamId={}",
        fx.workspace, fx.active_team
    );
    let (st_team_wc, team_wc) =
        send_json_request(host.address, "GET", &team_scores_path, &host.bearer, None).await?;
    assert_eq!(st_team_wc, StatusCode::OK);
    assert_eq!(team_wc["totalCredits"], json!(5));
    assert_eq!(team_wc["perSubject"].as_array().map(Vec::len), Some(3));

    let ws_scores_path = format!(
        "/internal/v1/workspaces/{}/work-credits/scores",
        fx.workspace
    );
    let (st_ws_wc, ws_wc) =
        send_json_request(host.address, "GET", &ws_scores_path, &host.bearer, None).await?;
    assert_eq!(st_ws_wc, StatusCode::OK);
    assert_eq!(ws_wc["totalCredits"], json!(5));

    let replay_award = host.runtime.award_dag_run_settlement_work_credits(
        WorkspaceId::from_uuid(fx.workspace),
        dag_run_id,
        2_000,
    )?;
    assert_eq!(replay_award.inserted_count, 0);
    assert_eq!(replay_award.total_credits_awarded, 0);
    Ok(())
}

#[tokio::test]
async fn team_bound_dag_run_staffs_members_persists_team_id_and_awards_work_credit() -> TestResult {
    let host = TestHost::start("org-team-dag", TEAM_DAG_MOCK_CLI_PY).await?;
    let fx = seed_org_teams_fixture(&host)?;
    let launch_path = format!("/v1/workspaces/{}/dag-runs/launch", fx.workspace);
    let wt = host.worktree.to_string_lossy().into_owned();

    assert_team_launch_rejections(&host, &fx, &launch_path, &wt).await?;
    seed_confirmed_team_leadership(&host, &fx)?;

    let (st_launch, launched) = send_json_request(
        host.address,
        "POST",
        &launch_path,
        &host.bearer,
        Some(&json!({
            "requestId": Uuid::now_v7(),
            "prompt": "Implement Organization Team DAG run feature",
            "count": 3,
            "coordinatorProvider": "agy",
            "coordinatorModelId": "gemini-4-hydrogen",
            "coordinatorEffect": "high",
            "defaultWorktreePath": wt,
            "approvalMode": "workspace-write",
            "teamId": fx.active_team
        })),
    )
    .await?;
    assert_eq!(
        st_launch,
        StatusCode::CREATED,
        "unexpected launch response: {launched}"
    );
    let team_str = fx.active_team.to_string();
    assert_eq!(launched["run"]["teamId"], json!(team_str));
    assert_team_staffed_members(&launched, &fx)?;

    let dag_run_id: Uuid = launched["run"]["dagRunId"]
        .as_str()
        .ok_or("missing dagRunId")?
        .parse()?;
    let settled_snap = wait_for_dag_run_settled(&host, fx.workspace, dag_run_id).await?;
    assert_eq!(settled_snap["run"]["teamId"], json!(team_str));

    assert_settled_team_work_credits(&host, &fx, dag_run_id, &team_str).await?;
    host.shutdown().await
}
